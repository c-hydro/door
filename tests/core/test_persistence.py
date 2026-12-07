"""Tests for the d3tools persistence boundary and partial progress reports."""

import datetime as dt

import pytest

from d3tools.timestepping import TimeRange
from door.core import (
    AbsenceEvent,
    AbsenceReason,
    ConfigurationError,
    D3toolsDatasetPersistenceAdapter,
    DeliveryRepresentation,
    DownloadResult,
    EnsembleIdentity,
    ForecastDataItem,
    ForecastIdentity,
    ItemWritePlan,
    MonitoringDataItem,
    MonitoringIdentity,
    PersistenceError,
    PublicationState,
    TransportError,
    default_item_write_plan,
)


class _Payload:
    """Closable payload used by persistence lifecycle tests."""

    def __init__(self, value, close_error=None):
        self.value = value
        self.close_calls = 0
        self.close_error = close_error

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


class _Destination:
    """d3tools-compatible destination recording or rejecting writes."""

    def __init__(self, error=None):
        self.error = error
        self.writes = []

    def write_data(self, data, time=None, metadata=None, **tags):
        self.writes.append(
            {
                "data": data,
                "time": time,
                "metadata": metadata,
                "tags": tags,
            }
        )
        if self.error is not None:
            raise self.error


def _monitoring_item(payload=None, **identity_overrides) -> MonitoringDataItem:
    """Build one monitoring item with representative persistence identity."""
    values = {
        "source": "example",
        "product": "analysis",
        "variables": ("rain",),
        "valid_time": TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 1, 23, 59),
        ),
        "publication_state": PublicationState.PRELIMINARY,
        "representation": DeliveryRepresentation(
            name="daily",
            temporal_frequency="daily",
            reductions={"rain": "sum"},
        ),
        "partition": "west",
        "qualifiers": {"version": "v1"},
    }
    values.update(identity_overrides)
    return MonitoringDataItem(
        MonitoringIdentity(**values),
        payload or _Payload("monitoring"),
        metadata={"quality": "checked"},
    )


def _forecast_item(payload=None) -> ForecastDataItem:
    """Build one deterministic run-cube item."""
    issue_time = dt.datetime(2024, 1, 1)
    return ForecastDataItem(
        ForecastIdentity(
            source="forecast",
            product="run",
            variables=("rain",),
            valid_time=TimeRange(
                issue_time + dt.timedelta(hours=6),
                issue_time + dt.timedelta(hours=12),
            ),
            issue_time=issue_time,
            lead_time=dt.timedelta(hours=6),
            ensemble=EnsembleIdentity(),
            representation=DeliveryRepresentation(name="run-cube"),
        ),
        payload or _Payload("forecast"),
    )


class TestDefaultItemWritePlan:
    """Test common identity mapping onto d3tools write arguments."""

    def test_monitoring_plan_uses_valid_start_and_identity_tags(self):
        item = _monitoring_item()

        plan = default_item_write_plan(item)

        assert plan.time == dt.datetime(2024, 1, 1)
        assert plan.tags == {
            "version": "v1",
            "product": "analysis",
            "variable": "rain",
            "agg_method": "sum",
            "partition": "west",
            "publication_state": "preliminary",
            "representation": "daily",
            "temporal_frequency": "daily",
        }
        assert plan.metadata == {"quality": "checked"}

    def test_forecast_plan_uses_issue_time_and_preserves_valid_axes(self):
        item = _forecast_item()

        plan = default_item_write_plan(item)

        assert plan.time == dt.datetime(2024, 1, 1)
        assert plan.tags["issue_time"] == dt.datetime(2024, 1, 1)
        assert plan.tags["valid_start"] == dt.datetime(2024, 1, 1, 6)
        assert plan.tags["valid_end"] == dt.datetime(2024, 1, 1, 12)
        assert plan.tags["lead_seconds"] == 6 * 60 * 60
        assert plan.tags["member"] == "deterministic"

    def test_multi_variable_item_has_no_ambiguous_singular_tag(self):
        item = _monitoring_item(variables=("rain", "temperature"))

        plan = default_item_write_plan(item)

        assert "variable" not in plan.tags
        assert "agg_method" not in plan.tags

    def test_plan_values_are_immutable_and_validated(self):
        tags = {"variable": ["rain"]}
        plan = ItemWritePlan(time=None, tags=tags)
        tags["variable"].append("temperature")

        assert plan.tags["variable"] == ("rain",)
        with pytest.raises(TypeError):
            plan.tags["new"] = "value"

        with pytest.raises(ConfigurationError, match="time"):
            ItemWritePlan(time="2024-01-01")


class TestD3toolsPersistenceAdapter:
    """Test item closure, failure separation, and progress reporting."""

    def test_successfully_writes_and_closes_items(self):
        first_payload = _Payload("first")
        second_payload = _Payload("second")
        items = [_monitoring_item(first_payload), _monitoring_item(second_payload)]
        destination = _Destination()
        adapter = D3toolsDatasetPersistenceAdapter(destination)
        result = DownloadResult(lambda context: items)

        with result:
            report = adapter.persist(result)

        assert len(destination.writes) == 2
        assert destination.writes[0]["data"] is first_payload
        assert destination.writes[0]["metadata"] == {"quality": "checked"}
        assert first_payload.close_calls == 1
        assert second_payload.close_calls == 1
        assert report.attempted_items == 2
        assert report.written_items == 2
        assert report.result_completed
        assert not report.result_failed
        assert adapter.last_report is report

    def test_result_events_are_counted_without_becoming_writes(self):
        event = AbsenceEvent(
            reason=AbsenceReason.NOT_PUBLISHED,
            message="Not published",
        )
        result = DownloadResult(lambda context: [], events=(event,))
        adapter = D3toolsDatasetPersistenceAdapter(_Destination())

        with result:
            report = adapter.persist(result)

        assert report.attempted_items == 0
        assert report.written_items == 0
        assert report.result_events == 1

    def test_write_failure_closes_item_and_raises_persistence_error(self):
        payload = _Payload("data")
        destination_error = OSError("disk full")
        result = DownloadResult(lambda context: [_monitoring_item(payload)])
        adapter = D3toolsDatasetPersistenceAdapter(
            _Destination(error=destination_error)
        )

        with result:
            with pytest.raises(PersistenceError, match="persist") as error:
                adapter.persist(result)

        assert error.value.__cause__ is destination_error
        assert error.value.report.attempted_items == 1
        assert error.value.report.written_items == 0
        assert payload.close_calls == 1

    def test_mapper_failure_is_a_persistence_failure(self):
        payload = _Payload("data")

        def mapper(item):
            raise ValueError("cannot map")

        result = DownloadResult(lambda context: [_monitoring_item(payload)])
        adapter = D3toolsDatasetPersistenceAdapter(_Destination(), mapper=mapper)

        with result:
            with pytest.raises(PersistenceError) as error:
                adapter.persist(result)

        assert isinstance(error.value.__cause__, ValueError)
        assert payload.close_calls == 1

    def test_invalid_mapper_return_is_a_persistence_failure(self):
        result = DownloadResult(lambda context: [_monitoring_item()])
        adapter = D3toolsDatasetPersistenceAdapter(
            _Destination(),
            mapper=lambda item: {},
        )

        with result:
            with pytest.raises(PersistenceError) as error:
                adapter.persist(result)

        assert isinstance(error.value.__cause__, TypeError)

    def test_cleanup_failure_after_write_reports_successful_write(self):
        payload = _Payload("data", close_error=RuntimeError("close failed"))
        result = DownloadResult(lambda context: [_monitoring_item(payload)])
        adapter = D3toolsDatasetPersistenceAdapter(_Destination())

        with pytest.raises(PersistenceError, match="written") as error:
            with result:
                adapter.persist(result)

        assert error.value.report.attempted_items == 1
        assert error.value.report.written_items == 1

    def test_provider_error_propagates_with_last_persistence_report(self):
        payload = _Payload("first")

        def items(context):
            yield _monitoring_item(payload)
            raise TransportError("provider stopped")

        result = DownloadResult(items)
        adapter = D3toolsDatasetPersistenceAdapter(_Destination())

        with pytest.raises(TransportError, match="provider stopped"):
            with result:
                adapter.persist(result)

        assert adapter.last_report.attempted_items == 1
        assert adapter.last_report.written_items == 1
        assert adapter.last_report.result_failed
        assert payload.close_calls == 1

    def test_custom_mapper_supports_exploded_forecast_time(self):
        item = _forecast_item()

        def exploded_mapper(value):
            return ItemWritePlan(
                time=value.identity.valid_time.start,
                tags={"issue_time": value.identity.issue_time},
            )

        destination = _Destination()
        adapter = D3toolsDatasetPersistenceAdapter(
            destination,
            mapper=exploded_mapper,
        )
        result = DownloadResult(lambda context: [item])

        with result:
            adapter.persist(result)

        assert destination.writes[0]["time"] == dt.datetime(2024, 1, 1, 6)
        assert destination.writes[0]["tags"]["issue_time"] == dt.datetime(
            2024, 1, 1
        )

    @pytest.mark.parametrize(
        ("destination", "mapper", "message"),
        [
            (object(), None, "write_data"),
            (_Destination(), "mapper", "mapper"),
        ],
    )
    def test_invalid_adapter_configuration_is_rejected(
        self,
        destination,
        mapper,
        message,
    ):
        with pytest.raises(ConfigurationError, match=message):
            D3toolsDatasetPersistenceAdapter(destination, mapper=mapper)

    def test_result_type_is_validated(self):
        adapter = D3toolsDatasetPersistenceAdapter(_Destination())

        with pytest.raises(TypeError, match="DownloadResult"):
            adapter.persist([])
