"""Live CHIRPS provider health checks, excluded from ordinary test runs."""

import datetime as dt
import os

import numpy as np
import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import DownloadRequest, PublicationState
from door.sources.chirps import CHIRPSDataSource

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def test_chirps_ftp_serves_a_decodable_final_cog():
    """Verify provider reachability and the raster contract used by CHIRPS."""
    request = DownloadRequest(
        variables=("precipitation",),
        time=TimeRange(dt.datetime(2023, 1, 1), dt.datetime(2023, 1, 1)),
        bounds=BoundingBox(36.8, -1.4, 37.0, -1.2),
        temporal_frequency="daily",
        options={"get_prelim": False},
    )

    result = CHIRPSDataSource().fetch(request)
    with result:
        items = list(result)
        assert len(items) == 1
        item = items[0]
        data = item.payload
        assert item.identity.publication_state is PublicationState.FINAL
        assert item.identity.valid_time.start == dt.datetime(2023, 1, 1)
        assert item.metadata["provider_url"][0].endswith("2023.01.01.cog")
        assert data.rio.crs.to_epsg() == 4326
        requested_left, _, requested_right, _ = request.bounds.bbox
        assert data.rio.bounds()[0] >= requested_left - 0.05
        assert data.rio.bounds()[2] <= requested_right + 0.05
        assert data.size > 0
        assert np.isfinite(data.values).any()

    assert result.events == ()
