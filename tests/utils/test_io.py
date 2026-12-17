"""Tests for shared raster I/O and error translation."""

from pathlib import Path

import numpy as np
import pytest
import requests
import rioxarray
import xarray as xr
from d3tools.spatial import BoundingBox
from rasterio.errors import RasterioIOError
from rioxarray.exceptions import NoDataInBounds, RioXarrayError

from door.core import (
    AssetNotPublished,
    DataValidationError,
    DecodeError,
    TransportError,
)
from door.utils.io import open_netcdf, open_raster, set_raster_nodata


def test_open_netcdf_returns_caller_owned_dataset(monkeypatch):
    expected = xr.Dataset({"value": ("x", [1.0])})
    calls = []

    def open_dataset(source, *, engine, **kwargs):
        calls.append((source, engine, kwargs))
        return expected

    monkeypatch.setattr(xr, "open_dataset", open_dataset)

    result = open_netcdf("dap2://provider.example/data.nc", engine="pydap")

    assert result is expected
    assert calls == [("dap2://provider.example/data.nc", "pydap", {})]


@pytest.mark.parametrize(
    ("error", "expected_error"),
    [
        (requests.HTTPError(response=requests.Response()), TransportError),
        (requests.ConnectionError("offline"), TransportError),
        (ValueError("invalid"), DecodeError),
    ],
)
def test_open_netcdf_translates_backend_errors(monkeypatch, error, expected_error):
    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(xr, "open_dataset", fail)

    with pytest.raises(expected_error, match="JRA asset"):
        open_netcdf(
            "dap2://provider.example/data.nc",
            engine="pydap",
            source_name="JRA",
        )


def test_open_netcdf_translates_not_found(monkeypatch):
    response = requests.Response()
    response.status_code = 404

    def fail(*args, **kwargs):
        raise requests.HTTPError(response=response)

    monkeypatch.setattr(xr, "open_dataset", fail)

    with pytest.raises(AssetNotPublished):
        open_netcdf("dap2://provider.example/missing.nc", engine="pydap")


def _write_raster(path: Path) -> xr.DataArray:
    data = xr.DataArray(
        np.arange(16, dtype=np.float32).reshape(1, 4, 4),
        dims=("band", "y", "x"),
        coords={
            "band": [1],
            "x": [0.5, 1.5, 2.5, 3.5],
            "y": [3.5, 2.5, 1.5, 0.5],
        },
    ).rio.write_crs("EPSG:4326")
    data.rio.to_raster(path)
    return data


def test_open_raster_loads_local_file_before_closing_source(tmp_path):
    path = tmp_path / "data.tif"
    expected = _write_raster(path)

    result = open_raster(path)

    np.testing.assert_array_equal(result.values, expected.values)
    path.unlink()
    np.testing.assert_array_equal(result.values, expected.values)


def test_open_raster_crops_to_requested_bounds(tmp_path):
    path = tmp_path / "data.tif"
    _write_raster(path)

    result = open_raster(path, bounds=BoundingBox(0, 0, 2, 2))

    assert result.sizes == {"band": 1, "y": 2, "x": 2}
    assert result.rio.bounds() == pytest.approx((0.0, 0.0, 2.0, 2.0))


@pytest.mark.parametrize(
    ("message", "expected_error"),
    [
        ("FTP response: 550 file unavailable", AssetNotPublished),
        ("No such file or directory", AssetNotPublished),
        ("not recognized as a supported file format", DecodeError),
        ("connection timed out", TransportError),
    ],
)
def test_open_raster_translates_rasterio_errors(
    monkeypatch, message, expected_error
):
    def fail(*args, **kwargs):
        raise RasterioIOError(message)

    monkeypatch.setattr(rioxarray, "open_rasterio", fail)

    with pytest.raises(expected_error):
        open_raster("https://provider.example/data.tif")


@pytest.mark.parametrize(
    ("error", "expected_error"),
    [
        (NoDataInBounds("outside"), DataValidationError),
        (RioXarrayError("invalid raster"), DecodeError),
    ],
)
def test_open_raster_translates_crop_errors(
    monkeypatch, tmp_path, error, expected_error
):
    path = tmp_path / "data.tif"
    _write_raster(path)

    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr("door.utils.io.crop_to_bb", fail)

    with pytest.raises(expected_error, match="CHIRPS asset"):
        open_raster(
            path,
            bounds=BoundingBox(20, 20, 21, 21),
            source_name="CHIRPS",
        )


def test_set_raster_nodata_replaces_sentinel_with_nan_without_mutating_input():
    source = xr.DataArray(
        [1.0, -9999.0, 3.0],
        dims=("x",),
        coords={"x": [0, 1, 2]},
    ).rio.write_crs("EPSG:4326")

    result = set_raster_nodata(source, -9999.0)

    np.testing.assert_array_equal(source.values, [1.0, -9999.0, 3.0])
    np.testing.assert_allclose(result.values, [1.0, np.nan, 3.0], equal_nan=True)
    assert np.isnan(result.rio.nodata)
    assert result.rio.crs == source.rio.crs


def test_set_raster_nodata_accepts_custom_replacement_value():
    source = xr.DataArray([0, 255, 1], dims=("x",)).rio.write_crs("EPSG:4326")

    result = set_raster_nodata(source, 255, new_nodata_value=-1)

    np.testing.assert_array_equal(result.values, [0, -1, 1])
    assert result.rio.nodata == -1
