"""Characterize CHIRPS behavior that the new data-source contract must preserve."""

from __future__ import annotations

import numpy as np
import pytest
import rioxarray
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Dekad

from door.legacy_sources.chirps import chirps_downloader
from door.legacy_sources.chirps.chirps_downloader import CHIRPSDownloader


def _pentad(value: float, *, nodata: bool = False) -> xr.DataArray:
    """Return a minimal georeferenced raster resembling one CHIRPS pentad."""
    values = np.array([[[value, -9999.0 if nodata else value + 1]]])
    raster = xr.DataArray(
        values,
        dims=("band", "y", "x"),
        coords={"band": [1], "y": [0.0], "x": [0.0, 1.0]},
    )
    return raster.rio.write_crs("EPSG:4326").rio.write_transform()


def _run_dekad(
    monkeypatch,
    tmp_path,
    *,
    get_prelim: bool,
    final_available: bool,
):
    """Run the legacy v3 dekad path against two synthetic pentads."""
    downloader = CHIRPSDownloader("CHIRPSv3-dekads")
    downloader.set_options({"get_prelim": get_prelim})
    calls = []

    def download(blank_path, destination, **kwargs):
        calls.append((blank_path, kwargs["pentad_of_month"], kwargs.get("prelim", False)))
        return final_available if "prelim" not in kwargs else True

    source_rasters = iter((_pentad(1.0), _pentad(2.0, nodata=True)))
    open_rasterio = rioxarray.open_rasterio

    def open_provider_or_generated(path):
        if str(path).endswith(("_3.tif", "_4.tif")):
            return next(source_rasters)
        return open_rasterio(path)

    monkeypatch.setattr(downloader, "download", download)
    monkeypatch.setattr(chirps_downloader.rxr, "open_rasterio", open_provider_or_generated)
    monkeypatch.setattr(chirps_downloader, "decompress_gz", lambda path: path)
    monkeypatch.setattr(
        chirps_downloader,
        "crop_to_bb",
        lambda path, _bounds: open_rasterio(path),
    )

    items = list(
        downloader._get_data_ts(
            Dekad(2026, 2),
            BoundingBox(-180, -60, 180, 60),
            str(tmp_path),
        )
    )
    return items, calls


class TestCHIRPSLegacyConfiguration:
    """Capture configuration behavior retained during the CHIRPS migration."""

    def test_preliminary_fallback_is_enabled_by_default(self):
        downloader = CHIRPSDownloader("CHIRPSv3-dekads")

        downloader.set_options()

        assert downloader.get_prelim is True

    @pytest.mark.parametrize(
        ("product", "frequency"),
        [
            ("CHIRPSv3-daily", 365),
            ("CHIRPSv3-dekads", 36),
            ("CHIRPSv3-monthly", 12),
        ],
    )
    def test_v3_legacy_products_select_their_temporal_frequency(
        self,
        product,
        frequency,
    ):
        downloader = CHIRPSDownloader(product)

        assert downloader.ts_per_year == frequency
        assert "/CHIRPS/v3.0/" in downloader.url_blank


class TestCHIRPSLegacyDekads:
    """Capture the intentional construction of dekads from provider pentads."""

    def test_dekad_sums_two_pentads_and_propagates_nodata(self, monkeypatch, tmp_path):
        items, calls = _run_dekad(
            monkeypatch,
            tmp_path,
            get_prelim=False,
            final_available=True,
        )

        assert [(pentad, preliminary) for _, pentad, preliminary in calls] == [
            (3, False),
            (4, False),
        ]
        assert len(items) == 1
        data, tags = items[0]
        np.testing.assert_allclose(data.values[0, 0, 0], 3.0)
        assert np.isnan(data.values[0, 0, 1])
        assert tags == {}
        assert "PRELIMINARY" not in data.attrs

    def test_missing_final_pentad_falls_back_to_preliminary_pair(
        self,
        monkeypatch,
        tmp_path,
    ):
        items, calls = _run_dekad(
            monkeypatch,
            tmp_path,
            get_prelim=True,
            final_available=False,
        )

        assert [(pentad, preliminary) for _, pentad, preliminary in calls] == [
            (3, False),
            (3, True),
            (4, True),
        ]
        assert len(items) == 1
        data, _ = items[0]
        assert data.attrs["PRELIMINARY"] == "True"

    def test_preliminary_data_is_not_tried_when_disabled(self, monkeypatch, tmp_path):
        items, calls = _run_dekad(
            monkeypatch,
            tmp_path,
            get_prelim=False,
            final_available=False,
        )

        assert [(pentad, preliminary) for _, pentad, preliminary in calls] == [
            (3, False),
        ]
        assert items == []
