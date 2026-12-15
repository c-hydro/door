"""Tests for d3tools persistence through the public facade."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, TimeRange

from door.base_downloaders import DOORDownloader
from door.core import (
    AbsenceEvent,
    AbsenceReason,
    DataSource,
    DataSourceRegistry,
    DownloadResult,
    MonitoringDataItem,
    MonitoringIdentity,
    PersistenceError,
    ProductCapabilities,
    ProviderError,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)


class _Destination:
    def __init__(self, write_error=None):
        self.write_error = write_error
        self.writes = []

    def write_data(self, data, **kwargs):
        self.writes.append((data, kwargs))
        if self.write_error is not None:
            raise self.write_error


class _Source(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("rain",),
                temporal=TemporalCapabilities(frequencies=()),
            ),
        ),
    )
    result_factory = staticmethod(lambda: DownloadResult(lambda context: ()))

    def _fetch(self, request):
        return self.result_factory()


def _facade(source_type=_Source, destination=None, mapper=None):
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: source_type)
    facade = DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        variables=("rain",),
        bounds=BoundingBox(-180, -90, 180, 90),
        mapper=mapper,
    )
    if destination is not None:
        facade.destination = destination
    return facade


def _time_range():
    return TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))


def test_get_data_uses_fetch_result_and_returns_none(monkeypatch):
    destination = _Destination()
    facade = _facade(destination=destination)
    result = DownloadResult(lambda context: ())
    calls = []
    monkeypatch.setattr(facade, "fetch", lambda *args, **kwargs: result)
    monkeypatch.setattr(
        "door.base_downloaders.save_to_d3dataset",
        lambda value, target, mapper: calls.append((value, target, mapper)),
    )

    returned = facade.get_data(_time_range())

    assert returned is None
    assert calls == [(result, destination, None)]


def test_absence_only_result_makes_no_writes():
    destination = _Destination()

    def absent_items(context):
        context.emit(
            AbsenceEvent(
                reason=AbsenceReason.NOT_PUBLISHED,
                message="not published",
            )
        )
        return
        yield

    class AbsentSource(_Source):
        result_factory = staticmethod(lambda: DownloadResult(absent_items))

    facade = _facade(AbsentSource, destination)

    assert facade.get_data(_time_range()) is None
    assert destination.writes == []


def test_provider_failure_propagates_unchanged():
    class FailingSource(_Source):
        def _fetch(self, request):
            raise ProviderError("provider unavailable")

    facade = _facade(FailingSource, _Destination())

    with pytest.raises(ProviderError, match="provider unavailable"):
        facade.get_data(_time_range())


def test_persistence_failure_retains_partial_report():
    payload = _Payload()
    item = MonitoringDataItem(
        MonitoringIdentity(
            source="SYNTHETIC",
            product=None,
            variables=("rain",),
            valid_time=Day.from_date(dt.datetime(2024, 1, 1)),
        ),
        payload,
    )

    class ItemSource(_Source):
        result_factory = staticmethod(lambda: DownloadResult(lambda context: (item,)))

    destination = _Destination(write_error=OSError("disk full"))
    facade = _facade(
        ItemSource,
        destination,
        mapper=lambda value: {"time": dt.datetime(2024, 1, 1)},
    )

    with pytest.raises(PersistenceError) as error:
        facade.get_data(_time_range())

    assert error.value.report.attempted_items == 1
    assert error.value.report.written_items == 0
    assert payload.closed


def test_call_destination_does_not_replace_retained_destination(monkeypatch):
    retained = _Destination()
    override = _Destination()
    facade = _facade(destination=retained)
    monkeypatch.setattr(
        "door.base_downloaders.save_to_d3dataset",
        lambda result, destination, mapper: result.close(),
    )
    monkeypatch.setattr(facade, "_coerce_destination", lambda value: value)

    facade.get_data(_time_range(), destination=override)

    assert facade.destination is retained


def test_get_data_requires_destination_before_fetch(monkeypatch):
    facade = _facade()
    monkeypatch.setattr(
        facade,
        "fetch",
        lambda *args, **kwargs: pytest.fail("fetch should not run"),
    )

    with pytest.raises(ValueError, match="No destination"):
        facade.get_data(_time_range())


class _Payload:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True
