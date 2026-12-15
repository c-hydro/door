"""Live CHIRPS provider health checks, excluded from ordinary test runs."""

import datetime as dt
import os

import numpy as np
import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Month, TimeRange

from door.core import DownloadRequest, PublicationState
from door.sources.chirps import CHIRPSDataSource

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)

_BOUNDS = BoundingBox(36.8, -1.4, 37.0, -1.2)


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


def _last_published(frequency, *, qualifiers=None, get_prelim):
    source = CHIRPSDataSource()
    reference = source.resolve_request(
        _request(
            Day.from_date(dt.datetime(2026, 1, 1)),
            frequency,
            qualifiers=qualifiers,
            get_prelim=get_prelim,
        )
    )
    return source.get_last_published_ts(reference)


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
    latest = _last_published("daily", get_prelim=True)

    urls = _assert_fetch(
        _request(latest, "daily", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert urls[0].endswith(f"chirps-v3.0.prelim.{latest.start:%Y.%m.%d}.tif")


@pytest.mark.parametrize(
    ("frequency", "expected_type"),
    [("daily", Day), ("dekads", Dekad), ("monthly", Month)],
)
def test_final_only_availability_discovery_returns_a_decodable_timestep(
    frequency, expected_type
):
    latest = _last_published(frequency, get_prelim=False)
    assert isinstance(latest, expected_type)

    urls = _assert_fetch(
        _request(latest, frequency, get_prelim=False),
        PublicationState.FINAL,
    )

    assert all(url.endswith(".cog") for url in urls)


def test_latest_complete_preliminary_pentad_pair_is_decodable():
    latest = _last_published("dekads", get_prelim=True)
    assert isinstance(latest, Dekad)

    urls = _assert_fetch(
        _request(latest, "dekads", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert len(urls) == 2
    assert all("/prelim/pentads/global/tifs/" in url for url in urls)


def test_latest_preliminary_month_is_decodable():
    latest = _last_published("monthly", get_prelim=True)
    assert isinstance(latest, Month)

    urls = _assert_fetch(
        _request(latest, "monthly", get_prelim=True),
        PublicationState.PRELIMINARY,
    )

    assert len(urls) == 1
    assert "/prelim/monthly/global/tifs/" in urls[0]
