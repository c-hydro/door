"""Tests for the JRA-3Q static support boundary."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import (
    CredentialMechanism,
    DataRepresentation,
    DownloadRequest,
    SupportStatus,
    UnsupportedSelectionError,
)
from door.sources.jra import JRADataSource


def _request(**overrides):
    values = {
        "product": "jra-3q",
        "variables": ("precipitation", "temperature"),
        "time": TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 31)),
        "bounds": BoundingBox(-10, -10, 10, 10),
    }
    values.update(overrides)
    return DownloadRequest(**values)


def test_capabilities_describe_experimental_public_jra_stream():
    capabilities = JRADataSource.source_capabilities()
    product = capabilities.products[0]

    assert capabilities.source == "JRA"
    assert capabilities.status is SupportStatus.EXPERIMENTAL
    assert capabilities.credential_mechanisms == (CredentialMechanism.NONE,)
    assert capabilities.optional_dependency_group == "netcdf"
    assert product.name == "jra-3q"
    assert product.default
    assert product.variables == ("precipitation", "temperature")
    assert product.representations == (
        DataRepresentation.SEPARATE,
        DataRepresentation.DATASET,
    )
    assert product.spatial.coverage.bbox == (-180, -90, 180, 90)
    assert product.spatial.coordinate_reference_systems == ("EPSG:4326",)
    assert product.spatial.resolutions == (0.375,)


def test_defaults_and_multiple_temperature_aggregations_are_resolved():
    source = JRADataSource()

    defaulted = source.resolve_request(_request())
    multiple = source.resolve_request(
        _request(aggregations={"temperature": ("min", "max", "mean")})
    )

    assert defaulted.temporal_frequency == "m"
    assert defaulted.aggregations == {
        "precipitation": ("sum",),
        "temperature": ("mean",),
    }
    assert multiple.aggregations == {
        "precipitation": ("sum",),
        "temperature": ("min", "max", "mean"),
    }


@pytest.mark.parametrize("frequency", ["daily", "dekads", "monthly"])
def test_supported_frequencies_validate(frequency):
    JRADataSource().resolve_request(_request(temporal_frequency=frequency))


@pytest.mark.parametrize(
    ("variable", "method"),
    [("precipitation", "mean"), ("temperature", "sum")],
)
def test_unsupported_variable_aggregations_are_rejected(variable, method):
    with pytest.raises(UnsupportedSelectionError, match="unsupported aggregation"):
        JRADataSource().resolve_request(_request(aggregations={variable: method}))
