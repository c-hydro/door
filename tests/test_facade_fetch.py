"""Tests for standalone fetching through the public facade."""

import datetime as dt

import pytest
from d3tools.timestepping import TimeRange

from door.base_downloaders import DOORDownloader
from door.core import (
    DataSource,
    DataSourceRegistry,
    DownloadResult,
    ProductCapabilities,
    ProviderError,
    RepresentationCapabilities,
    SourceCapabilities,
    SupportStatus,
    TimeModel,
)


class _RecordingSource(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("rain",),
                representations=(RepresentationCapabilities(name="native"),),
            ),
        ),
    )

    def __init__(self):
        self.requests = []

    def _fetch(self, request):
        self.requests.append(request)
        return DownloadResult(lambda context: ())


def _facade(source_type=_RecordingSource, **kwargs):
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: source_type)
    return DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        variables=("rain",),
        **kwargs,
    )


def _time_range():
    return TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))


def test_fetch_passes_the_exact_built_request_to_selected_source(monkeypatch):
    facade = _facade()
    expected = facade.build_request(_time_range(), options={"timeout": 30})
    monkeypatch.setattr(facade, "build_request", lambda *args, **kwargs: expected)

    result = facade.fetch(_time_range(), options={"timeout": 30})
    source = facade._resolve_data_source()

    assert source.requests == [expected]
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
        def _fetch(self, request):
            raise ProviderError("provider unavailable")

    facade = _facade(FailingSource)

    with pytest.raises(ProviderError, match="provider unavailable"):
        facade.fetch(_time_range())


def test_legacy_downloader_cannot_fetch_through_core_contract():
    with pytest.raises(TypeError, match="composed facade"):
        DOORDownloader().fetch(_time_range(), variables=("rain",))
