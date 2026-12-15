"""Tests for shared raster I/O and error translation."""

from pathlib import Path

import numpy as np
import pytest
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
from door.utils.io import open_raster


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
