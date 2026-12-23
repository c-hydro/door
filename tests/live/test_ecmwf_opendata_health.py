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


def _request(time_range, provider="ecmwf", variables=None):
    return DownloadRequest(
        product="ifs-control",
        variables=variables or (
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
        options={"max_lead_hours": 3, "providers": [provider]},
    )


def _recent_window():
    now = dt.datetime.now(dt.UTC).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    return TimeRange(now, now + dt.timedelta(hours=6))


def test_latest_issue_retrieves_and_decodes_every_variable_family():
    """Verify current availability, indexed GRIB retrieval, and decoded structure."""
    source = ECMWFOpenDataSource()
    latest = source.get_last_published_ts(_request(_recent_window()))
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


@pytest.mark.parametrize("provider", ["aws", "google", "azure"])
def test_cloud_mirror_discovers_and_decodes_one_surface_field(provider):
    variables = ("temperature_2m",)
    source = ECMWFOpenDataSource()
    latest = source.get_last_published_ts(_request(_recent_window(), provider, variables))
    result = source.fetch(_request(TimeRange(latest.start, latest.start), provider, variables))

    with result:
        (item,) = list(result)
        assert item.identity.issue_time == latest.start
        assert item.metadata["provider"] == provider
        assert item.payload.dims == ("time", "lat", "lon")
        assert item.payload.sizes["time"] == 1
        assert item.payload.attrs["units"] == "C"
