"""Tests for provider-independent destination completeness cases."""

import datetime as dt

from d3tools.timestepping import TimeRange

from door.core import (
    DeliveryRepresentation,
    DownloadRequest,
    PublicationState,
    destination_cases,
)


class _Destination:
    tile_names = ("west", "east")


def test_cases_cover_variables_reductions_tiles_state_and_identity():
    request = DownloadRequest(
        product="analysis",
        variables=("rain", "temperature"),
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2)),
        representation=DeliveryRepresentation(
            name="daily",
            temporal_frequency="daily",
            reductions={"rain": "sum", "temperature": "mean"},
            partitioning="provider-tiles",
        ),
        qualifiers={"version": "v2"},
    )

    cases = destination_cases(
        request,
        _Destination(),
        publication_states=(PublicationState.PRELIMINARY, PublicationState.FINAL),
    )

    assert len(cases) == 8
    assert cases[0] == {
        "version": "v2",
        "product": "analysis",
        "representation": "daily",
        "temporal_frequency": "daily",
        "partitioning": "provider-tiles",
        "variable": "rain",
        "agg_method": "sum",
        "tile": "west",
        "publication_state": "preliminary",
    }
    assert cases[-1]["variable"] == "temperature"
    assert cases[-1]["agg_method"] == "mean"
    assert cases[-1]["tile"] == "east"
    assert cases[-1]["publication_state"] == "final"


def test_cases_use_placeholders_for_unspecified_aggregation_and_tiles():
    request = DownloadRequest(
        product=None,
        variables=("rain",),
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2)),
    )

    cases = destination_cases(request, object())

    assert cases == (
        {
            "representation": "native",
            "variable": "rain",
            "agg_method": "__agg_method__",
            "tile": "__tile__",
            "publication_state": "final",
        },
    )
