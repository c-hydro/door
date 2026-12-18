"""Tests for saving core results through d3tools datasets."""

import datetime as dt

import pytest
from d3tools.timestepping import Day, TimeRange

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    ConfigurationError,
    DataIdentity,
    DataItem,
    DataRepresentation,
    DownloadResult,
    EnsembleIdentity,
    ForecastDataItem,
    ForecastIdentity,
    MonitoringDataItem,
    MonitoringIdentity,
    PersistenceError,
    PublicationState,
    TransportError,
    default_dataset_mapping,
    save_to_d3dataset,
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


class _Dataset:
    """d3tools-compatible dataset recording or rejecting writes."""

    def __init__(self, error=None):
        self.error = error
        self.writes = []

    def write_data(self, data, **options):
        self.writes.append({"data": data, **options})
        if self.error is not None:
            raise self.error


def _monitoring_item(payload=None, **identity_overrides) -> MonitoringDataItem:
    """Build one monitoring item with representative dataset identity."""
    values = {
        "source": "example",
        "product": "analysis",
        "variables": ("rain",),
        "valid_time": Day.from_date(dt.datetime(2024, 1, 1)),
        "publication_state": PublicationState.PRELIMINARY,
        "temporal_frequency": "daily",
        "aggregations": {"rain": "sum"},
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
        ),
        payload or _Payload("forecast"),
    )


class TestDefaultDatasetMapping:
    """Test identity mapping onto d3tools write keyword arguments."""

    def test_monitoring_mapping_preserves_timestep_for_dataset_signature(self):
        item = _monitoring_item()

        options = default_dataset_mapping(item)

        assert isinstance(options["time"], Day)
        assert options["time"] == item.identity.valid_time
        assert options["version"] == "v1"
        assert options["product"] == "analysis"
        assert options["variable"] == "rain"
        assert options["agg_method"] == "sum"
        assert options["partition"] == "west"
        assert options["publication_state"] == "preliminary"
        assert options["temporal_frequency"] == "d"

    def test_forecast_mapping_uses_issue_time_and_preserves_valid_axes(self):
        item = _forecast_item()

        options = default_dataset_mapping(item)

        assert options["time"] == dt.datetime(2024, 1, 1)
        assert options["issue_time"] == dt.datetime(2024, 1, 1)
        assert options["valid_start"] == dt.datetime(2024, 1, 1, 6)
        assert options["valid_end"] == dt.datetime(2024, 1, 1, 12)
        assert options["lead_seconds"] == 6 * 60 * 60
        assert options["member"] == "deterministic"

    def test_multi_variable_item_has_no_ambiguous_singular_tag(self):
        item = _monitoring_item(variables=("rain", "temperature"))

        options = default_dataset_mapping(item)

        assert "variable" not in options
        assert "agg_method" not in options

    def test_generic_range_identity_requires_explicit_mapping(self):
        period = TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2))
        item = DataItem(
            DataIdentity(
                source="generic",
                variables=("rain",),
                valid_time=period,
            ),
            b"data",
        )

        with pytest.raises(ConfigurationError, match="custom dataset mapping"):
            default_dataset_mapping(item)


class TestSaveToD3Dataset:
    """Test item closure, failure separation, and progress reporting."""

    def test_successfully_writes_and_closes_items(self):
        first_payload = _Payload("first")
        second_payload = _Payload("second")
        first = _monitoring_item(first_payload)
        second = _monitoring_item(second_payload)
        destination = _Dataset()
        result = DownloadResult(lambda context: [first, second])

        report = save_to_d3dataset(result, destination)

        assert len(destination.writes) == 2
        assert destination.writes[0]["data"] is first_payload
        assert destination.writes[0]["time"] is first.identity.valid_time
        assert destination.writes[0]["metadata"] == {"quality": "checked"}
        assert first_payload.close_calls == 1
        assert second_payload.close_calls == 1
        assert report.attempted_items == 2
        assert report.written_items == 2
        assert report.result_completed
        assert not report.result_failed
        assert result.closed

    def test_result_events_are_counted_without_becoming_writes(self):
        event = AbsenceEvent(
            reason=AbsenceReason.NOT_PUBLISHED,
            message="Not published",
        )
        result = DownloadResult(lambda context: [], events=(event,))
        destination = _Dataset()

        report = save_to_d3dataset(result, destination)

        assert destination.writes == []
        assert report.attempted_items == 0
        assert report.written_items == 0
        assert report.result_events == 1

    def test_write_failure_closes_item_and_raises_persistence_error(self):
        payload = _Payload("data")
        destination_error = OSError("disk full")
        result = DownloadResult(lambda context: [_monitoring_item(payload)])

        with pytest.raises(PersistenceError, match="persist") as error:
            save_to_d3dataset(result, _Dataset(error=destination_error))

        assert error.value.__cause__ is destination_error
        assert error.value.report.attempted_items == 1
        assert error.value.report.written_items == 0
        assert payload.close_calls == 1

    def test_mapping_failure_is_a_persistence_failure(self):
        payload = _Payload("data")

        def map_item(item):
            raise ValueError("cannot map")

        result = DownloadResult(lambda context: [_monitoring_item(payload)])

        with pytest.raises(PersistenceError) as error:
            save_to_d3dataset(result, _Dataset(), map_item)

        assert isinstance(error.value.__cause__, ValueError)
        assert payload.close_calls == 1

    def test_invalid_mapping_return_is_a_persistence_failure(self):
        result = DownloadResult(lambda context: [_monitoring_item()])

        with pytest.raises(PersistenceError) as error:
            save_to_d3dataset(result, _Dataset(), lambda item: [])

        assert isinstance(error.value.__cause__, TypeError)

    def test_mapping_cannot_replace_payload(self):
        result = DownloadResult(lambda context: [_monitoring_item()])

        with pytest.raises(PersistenceError) as error:
            save_to_d3dataset(
                result,
                _Dataset(),
                lambda item: {"data": b"replacement"},
            )

        assert isinstance(error.value.__cause__, ConfigurationError)

    def test_cleanup_failure_after_write_reports_successful_write(self):
        payload = _Payload("data", close_error=RuntimeError("close failed"))
        result = DownloadResult(lambda context: [_monitoring_item(payload)])

        with pytest.raises(PersistenceError, match="written") as error:
            save_to_d3dataset(result, _Dataset())

        assert error.value.report.attempted_items == 1
        assert error.value.report.written_items == 1

    def test_provider_error_propagates_with_result_summary(self):
        payload = _Payload("first")

        def items(context):
            yield _monitoring_item(payload)
            raise TransportError("provider stopped")

        result = DownloadResult(items)
        destination = _Dataset()

        with pytest.raises(TransportError, match="provider stopped"):
            save_to_d3dataset(result, destination)

        assert len(destination.writes) == 1
        assert result.summary.yielded_items == 1
        assert result.summary.failed
        assert payload.close_calls == 1

    def test_custom_mapping_supports_exploded_forecast_time(self):
        item = _forecast_item()

        def exploded_mapping(value):
            return {
                "time": value.identity.valid_time.start,
                "issue_time": value.identity.issue_time,
            }

        destination = _Dataset()
        result = DownloadResult(lambda context: [item])

        save_to_d3dataset(result, destination, exploded_mapping)

        assert destination.writes[0]["time"] == dt.datetime(2024, 1, 1, 6)
        assert destination.writes[0]["issue_time"] == dt.datetime(2024, 1, 1)

    def test_custom_mapping_may_override_metadata(self):
        result = DownloadResult(lambda context: [_monitoring_item()])
        destination = _Dataset()

        save_to_d3dataset(
            result,
            destination,
            lambda item: {"time": item.identity.valid_time, "metadata": {"x": 1}},
        )

        assert destination.writes[0]["metadata"] == {"x": 1}

    @pytest.mark.parametrize(
        ("result", "destination", "map_item", "error", "message"),
        [
            ([], _Dataset(), None, TypeError, "DownloadResult"),
            (DownloadResult(lambda context: []), object(), None, ConfigurationError, "Dataset"),
            (
                DownloadResult(lambda context: []),
                _Dataset(),
                "mapper",
                ConfigurationError,
                "map_item",
            ),
        ],
    )
    def test_invalid_arguments_are_rejected(
        self,
        result,
        destination,
        map_item,
        error,
        message,
    ):
        with pytest.raises(error, match=message):
            save_to_d3dataset(result, destination, map_item)

    def test_dataset_representation_is_rejected_before_iteration(self):
        started = []
        result = DownloadResult(lambda context: started.append(True) or ())
        result._resolved_request = type(
            "ResolvedRequest",
            (),
            {"representation": DataRepresentation.DATASET},
        )()

        with pytest.raises(ConfigurationError, match="not supported"):
            save_to_d3dataset(result, _Dataset())

        assert started == []
