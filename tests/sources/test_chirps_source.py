"""Contract tests for CHIRPS planning and source-level fetching."""

import datetime as dt

import numpy as np
import pytest
import rioxarray  # noqa: F401 - register the xarray ``rio`` accessor
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Month, TimeRange

from door.core import (
    AbsenceReason,
    DataValidationError,
    DownloadRequest,
    PublicationState,
    RequestValidationError,
)
from door.sources.chirps import CHIRPSDataSource, _last_daily_day, _plan_assets


def _request(*, frequency, start, end=None, qualifiers=None, options=None):
    return DownloadRequest(
        variables=("precipitation",),
        time=TimeRange(start, start if end is None else end),
        bounds=BoundingBox(8, 38.5, 10, 41.5),
        temporal_frequency=frequency,
        qualifiers={} if qualifiers is None else qualifiers,
        options={} if options is None else options,
    )


def test_daily_plan_prefers_final_cog_then_satellite_preliminary_tiff():
    plan = _plan_assets(
        _request(frequency="daily", start=dt.datetime(2023, 1, 2)),
        Day(2023, 2),
    )

    assert plan == (
        (
            PublicationState.FINAL,
            (
                "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/daily/final/sat/"
                "cogs/2023/chirps-v3.0.sat.2023.01.02.cog",
            ),
        ),
        (
            PublicationState.PRELIMINARY,
            (
                "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/daily/prelim/sat/"
                "2023/chirps-v3.0.prelim.2023.01.02.tif",
            ),
        ),
    )


def test_rnl_daily_plan_has_no_preliminary_fallback():
    plan = _plan_assets(
        _request(
            frequency="daily",
            start=dt.datetime(2023, 1, 2),
            qualifiers={"daily_disaggregation": "rnl"},
        ),
        Day(2023, 2),
    )

    assert len(plan) == 1
    assert "/daily/final/rnl/" in plan[0][1][0]


def test_dekadal_plan_uses_atomic_final_and_preliminary_pentad_pairs():
    plan = _plan_assets(
        _request(frequency="dekads", start=dt.datetime(2023, 1, 11)),
        Dekad(2023, 2),
    )

    assert plan[0] == (
        PublicationState.FINAL,
        (
            "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/pentads/global/cogs/"
            "chirps-v3.0.2023.01.3.cog",
            "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/pentads/global/cogs/"
            "chirps-v3.0.2023.01.4.cog",
        ),
    )
    assert plan[1][0] is PublicationState.PRELIMINARY
    assert all("/prelim/pentads/global/tifs/" in url for url in plan[1][1])


def test_monthly_plan_can_disable_preliminary_fallback():
    plan = _plan_assets(
        _request(
            frequency="monthly",
            start=dt.datetime(2023, 1, 1),
            options={"get_prelim": False},
        ),
        Month(2023, 1),
    )

    assert plan == (
        (
            PublicationState.FINAL,
            (
                "ftp://ftp.chc.ucsb.edu/products/CHIRPS/v3.0/monthly/global/cogs/"
                "chirps-v3.0.2023.01.cog",
            ),
        ),
    )


def test_fetch_reuses_one_transport_and_builds_items(monkeypatch):
    transports = []

    class FakeTransport:
        def __init__(self, host):
            self.host = host
            self.closed = False
            transports.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.closed = True

    calls = []

    def retrieve(ftp, candidates, bounds, workspace):
        calls.append((ftp, candidates, bounds, workspace))
        value = xr.DataArray(
            [[[1.0, -9999.0]]],
            dims=("band", "y", "x"),
            coords={"band": [1], "y": [40.0], "x": [9.0, 9.5]},
        ).rio.write_crs("EPSG:4326")
        return value, PublicationState.FINAL, candidates[0][1]

    monkeypatch.setattr("door.sources.chirps.FTPTransport", FakeTransport)
    monkeypatch.setattr("door.sources.chirps._retrieve_data", retrieve)
    request = _request(
        frequency="daily",
        start=dt.datetime(2023, 1, 1),
        end=dt.datetime(2023, 1, 2),
    )

    result = CHIRPSDataSource().fetch(request)
    with result:
        items = list(result)
        nodata_is_nan = np.isnan(items[0].payload.values[0, 0, 1])
        provider_url = items[0].metadata["provider_url"][0]

    assert len(transports) == 1
    assert transports[0].closed
    assert len(calls) == 2
    assert all(call[0] is transports[0] for call in calls)
    assert len(items) == 2
    assert items[0].identity.source == "CHIRPS"
    assert items[0].identity.variables == ("precipitation",)
    assert items[0].identity.publication_state is PublicationState.FINAL
    assert items[0].identity.qualifiers == {"daily_disaggregation": "sat"}
    assert nodata_is_nan
    assert provider_url.endswith("2023.01.01.cog")


def test_fetch_records_not_published_without_hiding_other_timesteps(monkeypatch):
    class FakeTransport:
        def __init__(self, host):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr("door.sources.chirps.FTPTransport", FakeTransport)
    monkeypatch.setattr("door.sources.chirps._retrieve_data", lambda *args: None)
    result = CHIRPSDataSource().fetch(
        _request(frequency="daily", start=dt.datetime(2023, 1, 1))
    )

    with result:
        assert list(result) == []

    assert result.summary.absence_events == 1
    assert result.events[0].reason is AbsenceReason.NOT_PUBLISHED
    assert result.events[0].scope["valid_time"] == Day(2023, 1)


def test_fetch_propagates_unexpected_retrieval_failures(monkeypatch):
    class FakeTransport:
        def __init__(self, host):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

    monkeypatch.setattr("door.sources.chirps.FTPTransport", FakeTransport)

    def fail(*args):
        raise RuntimeError("programming failure")

    monkeypatch.setattr("door.sources.chirps._retrieve_data", fail)
    result = CHIRPSDataSource().fetch(
        _request(frequency="daily", start=dt.datetime(2023, 1, 1))
    )

    with pytest.raises(RuntimeError, match="programming failure"):
        with result:
            list(result)


def test_last_daily_day_uses_newest_valid_preliminary_file_in_newest_year():
    class FakeTransport:
        def list_names(self, directory):
            listings = {
                "/products/CHIRPS/v3.0/daily/prelim/sat": (
                    "/products/CHIRPS/v3.0/daily/prelim/sat/netcdf",
                    "/products/CHIRPS/v3.0/daily/prelim/sat/2025",
                    "/products/CHIRPS/v3.0/daily/prelim/sat/2026",
                ),
                "/products/CHIRPS/v3.0/daily/prelim/sat/2026": (
                    "README.txt",
                    "chirps-v3.0.prelim.2026.12.09.tif",
                    "chirps-v3.0.prelim.2026.12.10.tif",
                    "chirps-v3.0.prelim.2026.13.01.tif",
                ),
            }
            return listings[directory]

    assert _last_daily_day(FakeTransport(), preliminary=True) == Day.from_date(
        dt.datetime(2026, 12, 10)
    )


@pytest.mark.parametrize(
    ("options", "preliminary"),
    [(None, True), ({}, True), ({"get_prelim": True}, True), ({"get_prelim": False}, False)],
)
def test_get_last_published_ts_honors_options_and_closes_transport(
    monkeypatch, options, preliminary
):
    transports = []

    class FakeTransport:
        def __init__(self, host):
            self.host = host
            self.closed = False
            transports.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.closed = True

    expected = Day.from_date(dt.datetime(2026, 12, 10))
    monkeypatch.setattr("door.sources.chirps.FTPTransport", FakeTransport)
    calls = []

    def last_daily_day(ftp, *, preliminary):
        calls.append((ftp, preliminary))
        return expected

    monkeypatch.setattr("door.sources.chirps._last_daily_day", last_daily_day)

    assert CHIRPSDataSource().get_last_published_ts(options=options) == expected
    assert len(transports) == 1
    assert transports[0].host == "ftp.chc.ucsb.edu"
    assert transports[0].closed
    assert calls == [(transports[0], preliminary)]


def test_last_daily_day_rejects_unrecognizable_listing():
    class FakeTransport:
        def list_names(self, directory):
            if directory.endswith("sat"):
                return ("/products/CHIRPS/v3.0/daily/prelim/sat/2026",)
            return ("README.txt", "unexpected-name.tif")

    with pytest.raises(DataValidationError, match="contains no recognizable raster assets"):
        _last_daily_day(FakeTransport(), preliminary=True)


def test_get_last_published_ts_rejects_invalid_get_prelim_option():
    with pytest.raises(RequestValidationError, match="must have type: bool"):
        CHIRPSDataSource().get_last_published_ts(options={"get_prelim": "yes"})


def test_get_last_published_ts_rejects_non_mapping_options():
    with pytest.raises(RequestValidationError, match="must be a mapping"):
        CHIRPSDataSource().get_last_published_ts(options=["get_prelim"])
