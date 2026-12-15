"""Tests for immutable provider-independent download requests."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import DownloadRequest, RequestValidationError


def _request(**overrides):
    values = {
        "variables": ("rain",),
        "time": TimeRange(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)),
        "bounds": BoundingBox(-180, -90, 180, 90),
    }
    values.update(overrides)
    return DownloadRequest(**values)


class TestDownloadRequest:
    """Test request validation and defensive copying."""

    def test_defaults_are_semantically_empty(self):
        request = _request()

        assert request.product is None
        assert request.bounds.bbox == (-180, -90, 180, 90)
        assert request.temporal_frequency is None
        assert request.aggregations == {}
        assert request.qualifiers == {}
        assert request.options == {}

    def test_normalizes_temporal_and_spatial_selectors(self):
        request = _request(
            temporal_frequency=" daily ",
            aggregations={"rain": " sum "},
        )

        assert request.temporal_frequency == "daily"
        assert request.aggregations == {"rain": "sum"}

    def test_copies_nested_mappings_and_bounds(self):
        qualifiers = {"levels": ["surface"]}
        options = {"retry": {"attempts": 2}}
        bounds = BoundingBox(1, 2, 3, 4)

        request = _request(qualifiers=qualifiers, options=options, bounds=bounds)
        qualifiers["levels"].append("height")
        options["retry"]["attempts"] = 9

        assert request.qualifiers == {"levels": ("surface",)}
        assert request.options == {"retry": {"attempts": 2}}
        assert request.bounds.bbox == (1, 2, 3, 4)
        assert request.bounds is not bounds

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("temporal_frequency", ""),
            ("temporal_frequency", 1),
        ],
    )
    def test_rejects_invalid_named_selectors(self, field, value):
        with pytest.raises(RequestValidationError, match=field):
            _request(**{field: value})

    @pytest.mark.parametrize(
        "aggregations",
        ["sum", {"rain": ""}, {"rain": 1}],
    )
    def test_rejects_invalid_aggregations(self, aggregations):
        with pytest.raises(RequestValidationError, match="aggregations"):
            _request(aggregations=aggregations)

    def test_rejects_invalid_time_type(self):
        with pytest.raises(RequestValidationError, match="d3tools TimeRange"):
            _request(time=(dt.datetime(2026, 1, 1),))

    def test_rejects_invalid_bounds_type(self):
        with pytest.raises(RequestValidationError, match="BoundingBox"):
            _request(bounds=[1, 2, 3, 4])

    def test_requires_bounds(self):
        with pytest.raises(TypeError, match="bounds"):
            DownloadRequest(
                variables=("rain",),
                time=TimeRange(
                    dt.datetime(2026, 1, 1),
                    dt.datetime(2026, 1, 2),
                ),
            )
