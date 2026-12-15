"""Tests for standalone fetching through the public facade."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import (
    DataSource,
    DataSourceRegistry,
    DownloadResult,
    OptionCapability,
    ProductCapabilities,
    ProviderError,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)
from door.core.downloader import DOORDownloader


class _RecordingSource(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        options=(OptionCapability(name="timeout", value_type=int, default=30),),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("rain",),
                temporal=TemporalCapabilities(frequencies=()),
            ),
        ),
    )

    def __init__(self):
        self.requests = []

    def _resolve_request(self, request):
        self.requests.append(request)
        return request

    def _fetch_items(self, request, context):
        return ()


def _facade(source_type=_RecordingSource, **kwargs):
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: source_type)
    return DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        variables=("rain",),
        bounds=BoundingBox(-180, -90, 180, 90),
        **kwargs,
    )


def _time_range():
    return TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))


def test_fetch_passes_request_unchanged_when_all_defaults_are_present(monkeypatch):
    facade = _facade()
    expected = facade.build_request(_time_range(), options={"timeout": 30})
    monkeypatch.setattr(facade, "build_request", lambda *args, **kwargs: expected)

    result = facade.fetch(_time_range(), options={"timeout": 30})
    source = facade._resolve_data_source()

    assert len(source.requests) == 1
    assert source.requests[0].temporal_frequency is None
    assert source.requests[0].variables == expected.variables
    assert source.requests[0].options == expected.options
    assert source.requests[0] is expected
    assert isinstance(result, DownloadResult)


def test_fetch_returns_open_result_owned_by_the_caller():
    facade = _facade()

    result = facade.fetch(_time_range())

    assert not result.closed
    with result:
        assert list(result) == []
    assert result.closed


def test_fetch_does_not_require_or_create_a_destination(monkeypatch):
    facade = _facade()
    monkeypatch.setattr(
        facade,
        "set_destination",
        lambda value: pytest.fail("destination should not be touched"),
    )

    result = facade.fetch(_time_range())

    result.close()
    assert not hasattr(facade, "destination")


def test_provider_failure_propagates_without_result_ownership_transfer():
    class FailingSource(_RecordingSource):
        def _fetch_items(self, request, context):
            raise ProviderError("provider unavailable")
            yield

    facade = _facade(FailingSource)
    result = facade.fetch(_time_range())

    with pytest.raises(ProviderError, match="provider unavailable"):
        with result:
            list(result)


def test_direct_facade_construction_cannot_create_a_legacy_downloader():
    with pytest.raises(TypeError, match="source"):
        DOORDownloader()
