"""Tests for provider-independent destination completeness cases."""

import datetime as dt

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import (
    DownloadRequest,
    PublicationState,
    destination_cases,
)


class _Destination:
    tile_names = ("west", "east")


def test_cases_cover_variables_aggregations_tiles_state_and_identity():
    request = DownloadRequest(
        product="analysis",
        variables=("rain", "temperature"),
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2)),
        bounds=BoundingBox(-180, -90, 180, 90),
        temporal_frequency="daily",
        resolution=0.25,
        aggregations={"rain": "sum", "temperature": ("min", "max", "mean")},
        qualifiers={"version": "v2"},
    )

    cases = destination_cases(
        request,
        _Destination(),
        publication_states=(PublicationState.PRELIMINARY, PublicationState.FINAL),
    )

    assert len(cases) == 16
    assert cases[0] == {
        "version": "v2",
        "product": "analysis",
        "temporal_frequency": "d",
        "resolution": 0.25,
        "variable": "rain",
        "agg_method": "sum",
        "tile": "west",
        "publication_state": "preliminary",
    }
    assert cases[-1]["variable"] == "temperature"
    assert [
        case["agg_method"]
        for case in cases
        if case["variable"] == "temperature"
    ] == ["min"] * 4 + ["max"] * 4 + ["mean"] * 4
    assert cases[-1]["agg_method"] == "mean"
    assert cases[-1]["tile"] == "east"
    assert cases[-1]["publication_state"] == "final"


def test_cases_use_placeholders_for_unspecified_aggregation_and_tiles():
    request = DownloadRequest(
        product=None,
        variables=("rain",),
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2)),
        bounds=BoundingBox(-180, -90, 180, 90),
    )

    cases = destination_cases(request, object())

    assert cases == (
        {
            "variable": "rain",
            "agg_method": "__agg_method__",
            "tile": "__tile__",
            "publication_state": "final",
        },
    )
