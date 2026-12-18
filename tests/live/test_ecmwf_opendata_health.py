"""Live ECMWF Open Data health check, excluded from ordinary test runs."""

import datetime as dt
import os

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import DownloadRequest
from door.sources.ecmwf_opendata import ECMWFOpenDataSource

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def _request(time_range):
    return DownloadRequest(
        product="ifs-control",
        variables=(
            "precipitation",
            "temperature_2m",
            "solar_radiation_downwards",
            "relative_humidity_2m",
            "windspeed_10m",
            "windspeed_10m_x",
            "windspeed_10m_y",
        ),
        time=time_range,
        bounds=BoundingBox(8, 38.5, 10, 41.5),
        options={"max_lead_hours": 3},
    )


def test_latest_issue_retrieves_and_decodes_every_variable_family():
    """Verify current availability, indexed GRIB retrieval, and decoded structure."""
    source = ECMWFOpenDataSource()
    placeholder = TimeRange(
        dt.datetime.now().replace(minute=0, second=0, microsecond=0),
        dt.datetime.now().replace(minute=0, second=0, microsecond=0)
        + dt.timedelta(hours=6),
    )
    latest = source.get_last_published_ts(_request(placeholder))
    result = source.fetch(_request(TimeRange(latest.start, latest.start)))

    with result:
        items = list(result)
        observations = [
            (
                item.identity.variables,
                item.payload.dims,
                item.payload.sizes["time"],
                item.payload.attrs.get("units"),
            )
            for item in items
        ]

    assert observations == [
        (("precipitation",), ("time", "lat", "lon"), 1, "mm"),
        (("temperature_2m",), ("time", "lat", "lon"), 1, "C"),
        (("solar_radiation_downwards",), ("time", "lat", "lon"), 1, "W m-2"),
        (("relative_humidity_2m",), ("time", "lat", "lon"), 1, "%"),
        (("windspeed_10m",), ("time", "lat", "lon"), 1, "m s-1"),
        (("windspeed_10m_x",), ("time", "lat", "lon"), 1, "m s**-1"),
        (("windspeed_10m_y",), ("time", "lat", "lon"), 1, "m s**-1"),
    ]
