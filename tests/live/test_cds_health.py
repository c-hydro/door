"""Live CDS ERA5 health checks, excluded from ordinary test runs."""

import datetime as dt
import os
from pathlib import Path

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import DownloadRequest
from door.sources.cds import CDSDataSource

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
        reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
    ),
    pytest.mark.skipif(
        not Path.home().joinpath(".cdsapirc").is_file(),
        reason="live CDS checks require provider-native .cdsapirc credentials",
    ),
]


def _request(product, time_range):
    return DownloadRequest(
        product=product,
        variables=("precipitation", "temperature_2m"),
        time=time_range,
        bounds=BoundingBox(8, 41, 8.25, 41.25),
        temporal_frequency="hourly",
    )


@pytest.mark.parametrize("product", ["era5", "era5-land"])
def test_current_hour_retrieves_and_decodes_each_era5_product(product):
    """Verify provider-native access and minimal GRIB structure for each product."""
    source = CDSDataSource()
    placeholder_time = dt.datetime.now().replace(minute=0, second=0, microsecond=0)
    latest = source.get_last_published_ts(
        _request(product, TimeRange(placeholder_time, placeholder_time))
    )
    result = source.fetch(_request(product, TimeRange(latest.start, latest.start)))

    with result:
        items = list(result)
        observations = [
            (
                item.identity.variables,
                item.payload.dims,
                item.payload.attrs.get("units"),
            )
            for item in items
        ]

    assert observations == [
        (("precipitation",), ("lat", "lon"), "mm"),
        (("temperature_2m",), ("lat", "lon"), "C"),
    ]
