"""Live JRA-3Q provider health checks, excluded from ordinary test runs."""

import datetime as dt
import os
from contextlib import closing

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Month, TimeRange

from door.core import DownloadRequest
from door.sources import jra
from door.sources.jra import JRADataSource

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def _request(variable):
    placeholder = Month.from_date(dt.datetime(2023, 1, 1))
    return DownloadRequest(
        product="jra-3q",
        variables=(variable,),
        time=TimeRange(placeholder.start, placeholder.end),
        bounds=BoundingBox(-180, -90, 180, 90),
        temporal_frequency="monthly",
    )


@pytest.mark.parametrize("variable", ["precipitation", "temperature"])
def test_latest_monthly_asset_is_discoverable_and_accessible(variable):
    """Open the newest advertised monthly asset for each provider stream."""
    source = JRADataSource()
    latest = source.get_last_published_ts(_request(variable))
    specification = jra._VARIABLES[variable]
    url = jra._monthly_url(specification, latest)

    with closing(jra._open_month_dataset(url)) as dataset:
        assert specification.array_name in dataset
        assert "time" in dataset[specification.array_name].dims
        assert dataset[specification.array_name].sizes["time"] > 0
