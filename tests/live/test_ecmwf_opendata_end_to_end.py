"""Genuine live facade-to-direct-fetch coverage for ECMWF Open Data."""

import datetime as dt
import os

import numpy as np
import pytest
from d3tools.timestepping import TimeRange

from door import DOORDownloader

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def test_latest_issue_runs_through_the_supported_public_facade():
    options = {
        "source": "ecmwf-opendata",
        "product": "ifs-control",
        "variables": ["temperature_2m"],
        "bounds": [8.0, 38.5, 10.0, 41.5],
        "options": {"max_lead_hours": 3},
        "resolution": 0.25,
        "representation": "dataset",
    }
    downloader = DOORDownloader.from_options(options)
    source = downloader._resolve_data_source()
    reference = dt.datetime.now().replace(microsecond=0)
    request = downloader.build_request(
        TimeRange(reference, reference + dt.timedelta(hours=6))
    )
    latest = source.get_last_published_ts(source.resolve_request(request))

    result = downloader.fetch(TimeRange(latest.start, latest.end))
    with result:
        items = list(result)
        assert len(items) == 1
        item = items[0]
        variables = tuple(item.payload.data_vars)
        dimensions = tuple(array.dims for array in item.payload.values())
        coordinate_systems = tuple(
            array.rio.crs.to_epsg() for array in item.payload.values()
        )
        has_finite_values = tuple(
            np.isfinite(array.values).any() for array in item.payload.values()
        )

    assert item.identity.issue_time == latest.start
    assert item.identity.variables == tuple(options["variables"])
    assert item.identity.lead_time == dt.timedelta(hours=3)
    assert item.identity.resolution == 0.25
    assert variables == item.identity.variables
    assert all(dims == ("time", "lat", "lon") for dims in dimensions)
    assert all(crs == 4326 for crs in coordinate_systems)
    assert all(has_finite_values)
