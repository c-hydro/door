"""Tests for deterministic facade request construction."""

import datetime as dt
from copy import deepcopy

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import (
    DataRepresentation,
    DataSource,
    DataSourceRegistry,
    ProductCapabilities,
    RequestValidationError,
    SourceCapabilities,
    SpatialCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)
from door.core.downloader import DOORDownloader


class _SyntheticSource(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.MONITORING,
        products=(
            ProductCapabilities(
                name="analysis",
                default=True,
                variables=("rain", "temperature"),
                temporal=TemporalCapabilities(
                    frequencies=("hourly", "daily"),
                    default_frequency="hourly",
                    aggregations={"rain": ("sum",)},
                ),
                spatial=SpatialCapabilities(),
            ),
        ),
    )

    def _fetch_data(self, request, context):
        return ()


@pytest.fixture
def facade():
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: _SyntheticSource)
    return DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        product="analysis",
        variables=["rain"],
        bounds=BoundingBox(0, 1, 2, 3),
        resolution=0.25,
        temporal_frequency="hourly",
        qualifiers={"version": "v1"},
        options={"retry": 2, "headers": {"accept": "netcdf"}},
    )


def _time_range():
    return TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))


def test_defaults_build_a_fresh_immutable_request(facade):
    first = facade.build_request(_time_range())
    second = facade.build_request(_time_range())

    assert first is not second
    assert first.product == "analysis"
    assert first.variables == ("rain",)
    assert first.bounds.bbox == (0, 1, 2, 3)
    assert first.resolution == 0.25
    assert first.temporal_frequency == "h"
    assert first.qualifiers == {"version": "v1"}
    assert first.options == {"retry": 2, "headers": {"accept": "netcdf"}}
    assert first.representation is DataRepresentation.SEPARATE


def test_representation_default_can_be_overridden_per_call(facade):
    request = facade.build_request(_time_range(), representation="dataset")

    assert request.representation is DataRepresentation.DATASET


def test_call_overrides_replace_scalars_and_merge_mappings(facade):
    qualifiers = {"version": "v2", "level": "surface"}
    options = {"retry": 5, "timeout": 30}
    request = facade.build_request(
        _time_range(),
        BoundingBox(10, 11, 12, 13),
        product=None,
        variables=["temperature"],
        resolution=0.1,
        temporal_frequency="daily",
        aggregations={"rain": "sum"},
        qualifiers=qualifiers,
        options=options,
    )

    assert request.product is None
    assert request.variables == ("temperature",)
    assert request.bounds.bbox == (10, 11, 12, 13)
    assert request.resolution == 0.1
    assert request.temporal_frequency == "d"
    assert request.aggregations == {"rain": ("sum",)}
    assert request.qualifiers == {"version": "v2", "level": "surface"}
    assert request.options == {
        "retry": 5,
        "headers": {"accept": "netcdf"},
        "timeout": 30,
    }
    assert facade.bounds.bbox == (0, 1, 2, 3)


def test_retained_request_defaults_include_and_update_bounds(facade):
    assert facade._request_defaults["bounds"].bbox == (0, 1, 2, 3)

    facade.set_bounds(BoundingBox(4, 5, 6, 7))

    assert facade.bounds.bbox == (4, 5, 6, 7)
    assert facade._request_defaults["bounds"].bbox == (4, 5, 6, 7)
    assert facade.build_request(_time_range()).bounds.bbox == (4, 5, 6, 7)


def test_caller_mappings_and_retained_defaults_are_isolated(facade):
    original_defaults = deepcopy(facade._request_defaults)
    qualifiers = {"level": ["surface"]}
    options = {"headers": {"accept": ["json"]}}

    request = facade.build_request(_time_range(), qualifiers=qualifiers, options=options)
    qualifiers["level"].append("height")
    options["headers"]["accept"].append("xml")

    assert request.qualifiers["level"] == ("surface",)
    assert request.options["headers"]["accept"] == ("json",)
    assert facade._request_defaults["bounds"].bbox == original_defaults["bounds"].bbox
    assert {key: value for key, value in facade._request_defaults.items() if key != "bounds"} == {
        key: value for key, value in original_defaults.items() if key != "bounds"
    }


def test_failed_validation_does_not_change_later_requests(facade):
    with pytest.raises(RequestValidationError, match="variables"):
        facade.build_request(_time_range(), variables=[])

    assert facade.build_request(_time_range()).variables == ("rain",)


def test_omitted_variables_default_to_every_variable_in_default_product():
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: _SyntheticSource)
    facade = DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        bounds=BoundingBox(0, 1, 2, 3),
    )

    request = facade.build_request(_time_range())

    assert request.product is None
    assert request.variables == ("rain", "temperature")


def test_direct_facade_construction_requires_a_registered_source():
    with pytest.raises(TypeError, match="source"):
        DOORDownloader()
