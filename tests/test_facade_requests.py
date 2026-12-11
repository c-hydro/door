"""Tests for deterministic facade request construction."""

import datetime as dt
from copy import deepcopy

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.base_downloaders import DOORDownloader
from door.core import (
    DataSource,
    DataSourceRegistry,
    DeliveryRepresentation,
    DownloadResult,
    ProductCapabilities,
    RepresentationCapabilities,
    RequestValidationError,
    SourceCapabilities,
    SupportStatus,
    TimeModel,
)


class _SyntheticSource(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        products=(
            ProductCapabilities(
                name="analysis",
                default=True,
                variables=("rain", "temperature"),
                representations=(
                    RepresentationCapabilities(name="native"),
                    RepresentationCapabilities(
                        name="daily",
                        temporal_frequencies=("daily",),
                        reductions={"rain": ("sum",)},
                    ),
                ),
                supports_spatial_subset=True,
            ),
        ),
    )

    def _fetch(self, request):
        return DownloadResult(lambda context: ())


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
        representation={"name": "native"},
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
    assert first.representation == DeliveryRepresentation(name="native")
    assert first.qualifiers == {"version": "v1"}
    assert first.options == {"retry": 2, "headers": {"accept": "netcdf"}}


def test_call_overrides_replace_scalars_and_merge_mappings(facade):
    qualifiers = {"version": "v2", "level": "surface"}
    options = {"retry": 5, "timeout": 30}
    representation = {
        "name": "daily",
        "temporal_frequency": "daily",
        "reductions": {"rain": "sum"},
    }

    request = facade.build_request(
        _time_range(),
        BoundingBox(10, 11, 12, 13),
        product=None,
        variables=["temperature"],
        representation=representation,
        qualifiers=qualifiers,
        options=options,
    )

    assert request.product is None
    assert request.variables == ("temperature",)
    assert request.bounds.bbox == (10, 11, 12, 13)
    assert request.qualifiers == {"version": "v2", "level": "surface"}
    assert request.options == {
        "retry": 5,
        "headers": {"accept": "netcdf"},
        "timeout": 30,
    }
    assert facade.bounds.bbox == (0, 1, 2, 3)


def test_caller_mappings_and_retained_defaults_are_isolated(facade):
    original_defaults = deepcopy(facade._request_defaults)
    qualifiers = {"level": ["surface"]}
    options = {"headers": {"accept": ["json"]}}

    request = facade.build_request(
        _time_range(), qualifiers=qualifiers, options=options
    )
    qualifiers["level"].append("height")
    options["headers"]["accept"].append("xml")

    assert request.qualifiers["level"] == ("surface",)
    assert request.options["headers"]["accept"] == ("json",)
    assert facade._request_defaults == original_defaults


def test_failed_validation_does_not_change_later_requests(facade):
    with pytest.raises(RequestValidationError, match="variables"):
        facade.build_request(_time_range(), variables=[])

    assert facade.build_request(_time_range()).variables == ("rain",)


def test_variables_must_be_configured():
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: _SyntheticSource)
    facade = DOORDownloader(source="SYNTHETIC", source_registry=registry)

    with pytest.raises(RequestValidationError, match="configured"):
        facade.build_request(_time_range())


def test_legacy_downloader_cannot_build_core_request():
    downloader = DOORDownloader()

    with pytest.raises(TypeError, match="composed facade"):
        downloader.build_request(_time_range())
