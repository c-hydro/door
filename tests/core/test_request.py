"""Tests for immutable provider-independent download requests."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, TimeRange

from door.core import DataRepresentation, DownloadRequest, RequestValidationError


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
        assert request.resolution is None
        assert request.temporal_frequency is None
        assert request.aggregations == {}
        assert request.qualifiers == {}
        assert request.options == {}
        assert request.representation is DataRepresentation.SEPARATE

    def test_normalizes_string_representation(self):
        assert _request(representation="dataset").representation is DataRepresentation.DATASET

    def test_rejects_unknown_representation(self):
        with pytest.raises(RequestValidationError, match="representation"):
            _request(representation="archive")

    def test_normalizes_temporal_and_spatial_selectors(self):
        request = _request(
            resolution=" native ",
            temporal_frequency=" daily ",
            aggregations={"rain": " sum "},
        )

        assert request.temporal_frequency == "d"
        assert request.resolution == "native"
        assert request.aggregations == {"rain": ("sum",)}

    def test_normalizes_multiple_aggregation_methods_in_requested_order(self):
        request = _request(aggregations={"rain": [" min ", "max", "mean"]})

        assert request.aggregations == {"rain": ("min", "max", "mean")}

    @pytest.mark.parametrize("frequency", ["d", "day", "days", "daily", " DAILY "])
    def test_normalizes_equivalent_frequency_aliases(self, frequency):
        assert _request(temporal_frequency=frequency).temporal_frequency == "d"

    def test_exposes_aligned_timesteps_for_resolved_frequency(self):
        request = _request(
            time=TimeRange(
                dt.datetime(2026, 1, 1, 12),
                dt.datetime(2026, 1, 2, 12),
            ),
            temporal_frequency="daily",
        )

        assert request.timesteps == (Day(2026, 1), Day(2026, 2))

    def test_timesteps_require_a_resolved_frequency(self):
        with pytest.raises(RequestValidationError, match="must be resolved"):
            _request().timesteps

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
            ("resolution", ""),
            ("resolution", True),
            ("resolution", object()),
        ],
    )
    def test_rejects_invalid_named_selectors(self, field, value):
        with pytest.raises(RequestValidationError, match=field):
            _request(**{field: value})

    @pytest.mark.parametrize("frequency", ["fortnightly", "weekly"])
    def test_rejects_frequency_without_supported_timestep_generation(self, frequency):
        with pytest.raises(RequestValidationError, match="temporal frequency"):
            _request(temporal_frequency=frequency)

    @pytest.mark.parametrize(
        "aggregations",
        [
            "sum",
            {"rain": ""},
            {"rain": 1},
            {"rain": []},
            {"rain": ["sum", "sum"]},
        ],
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
