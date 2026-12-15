"""Live CHIRPS provider health checks, excluded from ordinary test runs."""

import datetime as dt
import os
import re

import numpy as np
import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Month, TimeRange

from door.core import DownloadRequest, PublicationState
from door.sources.chirps import CHIRPSDataSource
from door.utils import FTPTransport

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)

_BOUNDS = BoundingBox(36.8, -1.4, 37.0, -1.2)
_PENTAD_DIRECTORY = "/products/CHIRPS/v3.0/prelim/pentads/global/tifs"
_MONTH_DIRECTORY = "/products/CHIRPS/v3.0/prelim/monthly/global/tifs"
_PENTAD_PATTERN = re.compile(r"chirps-v3\.0\.(\d{4})\.(\d{2})\.(\d)\.tif$")
_MONTH_PATTERN = re.compile(r"chirps-v3\.0\.(\d{4})\.(\d{2})\.tif$")


def _request(timestep, frequency, *, qualifiers=None, get_prelim):
    return DownloadRequest(
        variables=("precipitation",),
        time=TimeRange(timestep.start, timestep.end),
        bounds=_BOUNDS,
        temporal_frequency=frequency,
        qualifiers={} if qualifiers is None else qualifiers,
        options={"get_prelim": get_prelim},
    )


def _assert_fetch(request, expected_state):
    result = CHIRPSDataSource().fetch(request)
    with result:
        items = list(result)
        assert len(items) == 1
        item = items[0]
        data = item.payload
        assert item.identity.publication_state is expected_state
        assert data.rio.crs.to_epsg() == 4326
        requested_left, _, requested_right, _ = request.bounds.bbox
        assert data.rio.bounds()[0] >= requested_left - 0.05
        assert data.rio.bounds()[2] <= requested_right + 0.05
        assert data.size > 0
        assert np.isfinite(data.values).any()
        provider_urls = item.metadata["provider_url"]
    assert result.events == ()
    return provider_urls


@pytest.mark.parametrize(
    ("timestep", "frequency", "qualifiers", "asset_count"),
    [
        (Day.from_date(dt.datetime(2023, 1, 1)), "daily", {}, 1),
        (
            Day.from_date(dt.datetime(2023, 1, 1)),
            "daily",
            {"daily_disaggregation": "rnl"},
            1,
        ),
        (Dekad.from_date(dt.datetime(2023, 1, 1)), "dekads", {}, 2),
        (Month.from_date(dt.datetime(2023, 1, 1)), "monthly", {}, 1),
    ],
)
def test_final_datasets_are_reachable_and_decodable(
    timestep, frequency, qualifiers, asset_count
):
    """Check both daily products, final pentads, and the final monthly COG."""
    urls = _assert_fetch(
        _request(
            timestep,
            frequency,
            qualifiers=qualifiers,
            get_prelim=False,
        ),
        PublicationState.FINAL,
    )

    assert len(urls) == asset_count
    assert all(url.endswith(".cog") for url in urls)


def test_latest_daily_preliminary_is_discoverable_and_decodable():
    source = CHIRPSDataSource()
    latest = source.get_last_published_ts(options={"get_prelim": True})

    urls = _assert_fetch(
        _request(latest, "daily", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert urls[0].endswith(f"chirps-v3.0.prelim.{latest.start:%Y.%m.%d}.tif")


def test_final_only_availability_discovery_returns_a_decodable_final_day():
    source = CHIRPSDataSource()
    latest = source.get_last_published_ts(options={"get_prelim": False})

    urls = _assert_fetch(
        _request(latest, "daily", get_prelim=False),
        PublicationState.FINAL,
    )

    assert urls[0].endswith(f"chirps-v3.0.sat.{latest.start:%Y.%m.%d}.cog")


def test_latest_complete_preliminary_pentad_pair_is_decodable():
    with FTPTransport("ftp.chc.ucsb.edu") as ftp:
        available = set()
        for name in ftp.list_names(_PENTAD_DIRECTORY):
            match = _PENTAD_PATTERN.search(name)
            if match is not None:
                available.add(tuple(int(value) for value in match.groups()))

    complete_dekads = []
    for year, month, pentad in available:
        if pentad % 2 == 1 and (year, month, pentad + 1) in available:
            day = 1 + ((pentad - 1) // 2) * 10
            complete_dekads.append(Dekad.from_date(dt.datetime(year, month, day)))
    latest = max(complete_dekads)

    urls = _assert_fetch(
        _request(latest, "dekads", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert len(urls) == 2
    assert all("/prelim/pentads/global/tifs/" in url for url in urls)


def test_latest_preliminary_month_is_decodable():
    with FTPTransport("ftp.chc.ucsb.edu") as ftp:
        available = []
        for name in ftp.list_names(_MONTH_DIRECTORY):
            match = _MONTH_PATTERN.search(name)
            if match is not None:
                year, month = (int(value) for value in match.groups())
                available.append(Month.from_date(dt.datetime(year, month, 1)))
    latest = max(available)

    urls = _assert_fetch(
        _request(latest, "monthly", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert len(urls) == 1
    assert "/prelim/monthly/global/tifs/" in urls[0]
