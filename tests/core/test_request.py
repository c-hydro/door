"""Tests for provider-independent download requests."""

import datetime as dt

import pytest

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange
from door.core import (
    DeliveryRepresentation,
    DownloadRequest,
    RequestValidationError,
)


def _time_range() -> TimeRange:
    """Return a small range used by request tests."""
    return TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 3))


def _request(**overrides) -> DownloadRequest:
    """Build a valid request with selected fields replaced."""
    values = {
        "source": "example",
        "product": "analysis",
        "variables": ("rain",),
        "time": _time_range(),
    }
    values.update(overrides)
    return DownloadRequest(**values)


class TestDeliveryRepresentation:
    """Test validation and immutability of delivery representations."""

    def test_defaults_to_native_without_transformations(self):
        representation = DeliveryRepresentation()

        assert representation.name == "native"
        assert representation.temporal_frequency is None
        assert representation.reductions == {}
        assert representation.partitioning is None

    def test_copies_reductions_and_strips_names(self):
        reductions = {"rain": " sum "}

        representation = DeliveryRepresentation(
            name=" daily ",
            temporal_frequency=" daily ",
            reductions=reductions,
            partitioning=" tiles ",
        )
        reductions["rain"] = "mean"

        assert representation.name == "daily"
        assert representation.temporal_frequency == "daily"
        assert representation.reductions == {"rain": "sum"}
        assert representation.partitioning == "tiles"

    def test_reductions_are_immutable(self):
        representation = DeliveryRepresentation(reductions={"rain": "sum"})

        with pytest.raises(TypeError):
            representation.reductions["rain"] = "mean"

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("name", ""),
            ("name", None),
            ("temporal_frequency", ""),
            ("partitioning", 1),
        ],
    )
    def test_invalid_names_are_rejected(self, field, value):
        with pytest.raises(RequestValidationError, match=field):
            DeliveryRepresentation(**{field: value})

    @pytest.mark.parametrize(
        "reductions",
        [[], {"": "sum"}, {"rain": ""}, {"rain": 1}],
    )
    def test_invalid_reductions_are_rejected(self, reductions):
        with pytest.raises(RequestValidationError, match="reductions"):
            DeliveryRepresentation(reductions=reductions)


class TestDownloadRequest:
    """Test generic request validation and defensive copies."""

    def test_normalizes_names_and_defaults(self):
        request = _request(source=" example ", product=" analysis ", variables=[" rain "])

        assert request.source == "example"
        assert request.product == "analysis"
        assert request.variables == ("rain",)
        assert request.bounds is None
        assert request.representation == DeliveryRepresentation()
        assert request.qualifiers == {}
        assert request.options == {}

    def test_product_may_be_omitted(self):
        assert _request(product=None).product is None

    @pytest.mark.parametrize("source", ["", "  ", None, 1])
    def test_invalid_source_is_rejected(self, source):
        with pytest.raises(RequestValidationError, match="source"):
            _request(source=source)

    @pytest.mark.parametrize("product", ["", "  ", 1])
    def test_invalid_product_is_rejected(self, product):
        with pytest.raises(RequestValidationError, match="product"):
            _request(product=product)

    @pytest.mark.parametrize(
        "variables",
        ["rain", [], [""], ["rain", 1], ["rain", "rain"]],
    )
    def test_invalid_variables_are_rejected(self, variables):
        with pytest.raises(RequestValidationError, match="variables"):
            _request(variables=variables)

    def test_requires_d3tools_time_range(self):
        with pytest.raises(RequestValidationError, match="TimeRange"):
            _request(time=object())

    def test_rejects_reversed_time_range(self):
        time = TimeRange(dt.datetime(2024, 1, 3), dt.datetime(2024, 1, 1))

        with pytest.raises(RequestValidationError, match="start"):
            _request(time=time)

    def test_copies_time_range(self):
        time = _time_range()
        request = _request(time=time)

        time.start = dt.datetime(2030, 1, 1)

        assert request.time.start == dt.datetime(2024, 1, 1)
        assert request.time is not time

    def test_copies_bounds_with_crs(self):
        bounds = BoundingBox(1, 2, 3, 4, datum="EPSG:3857")
        request = _request(bounds=bounds)

        bounds.bbox = (5, 6, 7, 8)

        assert request.bounds.bbox == (1, 2, 3, 4)
        assert request.bounds.crs == bounds.crs
        assert request.bounds is not bounds

    def test_rejects_invalid_bounds(self):
        with pytest.raises(RequestValidationError, match="BoundingBox"):
            _request(bounds=(1, 2, 3, 4))

    def test_rejects_invalid_representation(self):
        with pytest.raises(RequestValidationError, match="DeliveryRepresentation"):
            _request(representation="daily")

    def test_recursively_copies_qualifiers_and_options(self):
        qualifiers = {"version": ["v1", "v2"]}
        options = {"retry": {"statuses": [429, 503]}}

        request = _request(qualifiers=qualifiers, options=options)
        qualifiers["version"].append("v3")
        options["retry"]["statuses"].append(504)

        assert request.qualifiers["version"] == ("v1", "v2")
        assert request.options["retry"]["statuses"] == (429, 503)
        with pytest.raises(TypeError):
            request.options["new"] = True

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("qualifiers", []),
            ("qualifiers", {"": "value"}),
            ("options", []),
            ("options", {1: "value"}),
        ],
    )
    def test_invalid_mappings_are_rejected(self, field, value):
        with pytest.raises(RequestValidationError, match=field):
            _request(**{field: value})
