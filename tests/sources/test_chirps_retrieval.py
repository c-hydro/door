"""Tests for CHIRPS COG and staged-TIFF acquisition."""

from pathlib import Path

import pytest
import xarray as xr
from d3tools.spatial import BoundingBox

from door.core import AssetNotPublished, DataValidationError, PublicationState
from door.sources.chirps import _read_asset, _retrieve_data


class _FTPTransport:
    def __init__(self, content=b"raster"):
        self.content = content
        self.calls = []

    def download(self, remote_path, destination):
        destination = Path(destination)
        self.calls.append((remote_path, destination))
        destination.write_bytes(self.content)
        return destination


def test_read_asset_opens_remote_cog_without_ftp_download(monkeypatch, tmp_path):
    ftp = _FTPTransport()
    bounds = BoundingBox(10, 20, 30, 40)
    expected = xr.DataArray([1])
    calls = []

    def open_file(source, **kwargs):
        calls.append((source, kwargs))
        return expected

    monkeypatch.setattr("door.sources.chirps.open_raster", open_file)

    result = _read_asset(
        "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/data.cog",
        bounds,
        workspace=tmp_path,
        ftp=ftp,
    )

    assert result is expected
    assert ftp.calls == []
    assert calls == [
        (
            "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/data.cog",
            {"bounds": bounds, "source_name": "CHIRPS"},
        )
    ]


def test_read_asset_downloads_tiff_then_opens_local_file(monkeypatch, tmp_path):
    ftp = _FTPTransport()
    bounds = BoundingBox(10, 20, 30, 40)
    expected = xr.DataArray([1])
    opened_paths = []

    def open_file(source, **kwargs):
        source = Path(source)
        assert source.read_bytes() == b"raster"
        opened_paths.append(source)
        assert kwargs == {"bounds": bounds, "source_name": "CHIRPS"}
        return expected

    monkeypatch.setattr("door.sources.chirps.open_raster", open_file)

    result = _read_asset(
        "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/prelim/data.tif",
        bounds,
        workspace=tmp_path,
        ftp=ftp,
    )

    assert result is expected
    assert ftp.calls[0][0] == "/products/CHIRPS/v3.0/prelim/data.tif"
    assert ftp.calls[0][1].name == "data.tif"
    assert not opened_paths[0].exists()
    assert list(tmp_path.iterdir()) == []


def test_read_asset_removes_staged_tiff_when_opening_fails(monkeypatch, tmp_path):
    ftp = _FTPTransport()
    staged_paths = []

    def fail(source, **kwargs):
        staged_paths.append(Path(source))
        raise DataValidationError("invalid raster")

    monkeypatch.setattr("door.sources.chirps.open_raster", fail)

    with pytest.raises(DataValidationError, match="invalid raster"):
        _read_asset(
            "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/prelim/data.tif",
            BoundingBox(10, 20, 30, 40),
            workspace=tmp_path,
            ftp=ftp,
        )

    assert not staged_paths[0].exists()
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize(
    "url",
    [
        "https://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/data.cog",
        "ftp://other.example/products/CHIRPS/v3.0/data.cog",
        "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/data.zip",
    ],
)
def test_read_asset_rejects_non_chirps_or_unsupported_urls(tmp_path, url):
    with pytest.raises(DataValidationError):
        _read_asset(
            url,
            BoundingBox(10, 20, 30, 40),
            workspace=tmp_path,
            ftp=_FTPTransport(),
        )


def test_retrieve_data_returns_first_available_cog(monkeypatch, tmp_path):
    expected = xr.DataArray([1.0])
    calls = []

    def read_asset(url, bounds, **kwargs):
        calls.append(url)
        return expected

    monkeypatch.setattr("door.sources.chirps._read_asset", read_asset)

    result = _retrieve_data(
        _FTPTransport(),
        (
            (PublicationState.FINAL, ("final.cog",)),
            (PublicationState.PRELIMINARY, ("preliminary.tif",)),
        ),
        BoundingBox(10, 20, 30, 40),
        tmp_path,
    )

    assert result is not None
    data, publication_state, urls = result
    xr.testing.assert_identical(data, expected)
    assert publication_state is PublicationState.FINAL
    assert urls == ("final.cog",)
    assert calls == ["final.cog"]


def test_retrieve_data_falls_back_atomically_and_sums_preliminary_pentads(
    monkeypatch, tmp_path
):
    calls = []

    def read_asset(url, bounds, **kwargs):
        calls.append(url)
        if url == "final-2.cog":
            raise AssetNotPublished(url)
        values = {
            "final-1.cog": [100.0],
            "preliminary-1.tif": [2.0],
            "preliminary-2.tif": [3.0],
        }
        return xr.DataArray(values[url], dims=("x",), coords={"x": [0]})

    monkeypatch.setattr("door.sources.chirps._read_asset", read_asset)

    result = _retrieve_data(
        _FTPTransport(),
        (
            (PublicationState.FINAL, ("final-1.cog", "final-2.cog")),
            (
                PublicationState.PRELIMINARY,
                ("preliminary-1.tif", "preliminary-2.tif"),
            ),
        ),
        BoundingBox(10, 20, 30, 40),
        tmp_path,
    )

    assert result is not None
    data, publication_state, urls = result
    assert data.item() == 5.0
    assert publication_state is PublicationState.PRELIMINARY
    assert urls == ("preliminary-1.tif", "preliminary-2.tif")
    assert calls == [
        "final-1.cog",
        "final-2.cog",
        "preliminary-1.tif",
        "preliminary-2.tif",
    ]


def test_retrieve_data_returns_none_when_no_complete_group_exists(
    monkeypatch, tmp_path
):
    def missing(url, bounds, **kwargs):
        raise AssetNotPublished(url)

    monkeypatch.setattr("door.sources.chirps._read_asset", missing)

    result = _retrieve_data(
        _FTPTransport(),
        ((PublicationState.FINAL, ("missing.cog",)),),
        BoundingBox(10, 20, 30, 40),
        tmp_path,
    )

    assert result is None
