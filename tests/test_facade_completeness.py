"""Tests for source and destination completeness through the facade."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day

from door.core import (
    DataSource,
    DataSourceRegistry,
    OptionCapability,
    ProductCapabilities,
    ProviderError,
    QualifierCapability,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)
from door.core.downloader import DOORDownloader


class _AvailableSource(DataSource):
    availability_options = []
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        options=(OptionCapability(name="get_prelim", value_type=bool, default=True),),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("rain", "temperature"),
                temporal=TemporalCapabilities(
                    frequencies=("month",), default_frequency="month"
                ),
                qualifiers=(QualifierCapability(name="version", values=("v1",)),),
            ),
        ),
    )

    def _fetch_data(self, request, context):
        return ()

    def get_last_published_ts(self, request):
        self.availability_options.append(request)
        return Day.from_date(dt.datetime(2024, 1, 5))


class _Destination:
    tile_names = ("west", "east")

    def __init__(self, outputs):
        self.outputs = outputs
        self.calls = []

    def get_last_ts(self, **case):
        self.calls.append(case)
        return self.outputs.get((case["variable"], case["tile"]))


def _facade(
    destination,
    source_type=_AvailableSource,
    *,
    temporal_frequency=None,
    qualifiers=None,
    options=None,
):
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: source_type)
    facade = DOORDownloader(
        source="SYNTHETIC",
        source_registry=registry,
        variables=("rain", "temperature"),
        bounds=BoundingBox(-180, -90, 180, 90),
        temporal_frequency=temporal_frequency,
        qualifiers=qualifiers,
        options=options,
    )
    facade.destination = destination
    return facade


def _day(day):
    return Day.from_date(dt.datetime(2024, 1, day))


def test_completeness_is_earliest_output_across_every_case():
    destination = _Destination(
        {
            ("rain", "west"): _day(4),
            ("rain", "east"): _day(3),
            ("temperature", "west"): _day(2),
            ("temperature", "east"): _day(4),
        }
    )

    source_last, destination_last = _facade(destination).get_last_ts()

    assert source_last == _day(5)
    assert destination_last == _day(2)
    assert len(destination.calls) == 4
    assert all(call["publication_state"] == "final" for call in destination.calls)


def test_any_absent_required_case_makes_destination_incomplete():
    destination = _Destination(
        {
            ("rain", "west"): _day(4),
            ("rain", "east"): _day(3),
            ("temperature", "west"): None,
            ("temperature", "east"): _day(4),
        }
    )

    assert _facade(destination).get_last_ts() == (_day(5), None)
    assert len(destination.calls) == 4


def test_provider_lookup_failure_propagates():
    class FailingSource(_AvailableSource):
        def get_last_published_ts(self, request):
            raise ProviderError("catalogue unavailable")

    facade = _facade(_Destination({}), FailingSource)

    with pytest.raises(ProviderError, match="catalogue unavailable"):
        facade.get_last_ts()


def test_availability_discovery_receives_configured_operational_options():
    _AvailableSource.availability_options = []
    facade = _facade(
        _Destination({}),
        temporal_frequency="monthly",
        qualifiers={"version": "v1"},
        options={"get_prelim": False},
    )

    facade.get_last_ts()

    request = _AvailableSource.availability_options[0]
    assert request.temporal_frequency == "m"
    assert request.qualifiers == {"version": "v1"}
    assert request.options == {"get_prelim": False}
    assert request.variables == ("rain", "temperature")
    assert request.bounds.bbox == (-180, -90, 180, 90)
