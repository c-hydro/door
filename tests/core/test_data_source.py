"""Synthetic contract tests for monitoring and forecast data sources."""

import datetime as dt
import logging

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, TimeRange

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    ConfigurationError,
    CredentialMechanism,
    DataSource,
    DataValidationError,
    DownloadRequest,
    EnsembleIdentity,
    ForecastDataItem,
    MonitoringIdentity,
    ProductCapabilities,
    PublicationState,
    RequestValidationError,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
    TransportError,
)

_MONITORING_CAPABILITIES = SourceCapabilities(
    source="synthetic-monitoring",
    aliases=("synthetic",),
    status=SupportStatus.EXPERIMENTAL,
    time_model=TimeModel.MONITORING,
    products=(
        ProductCapabilities(
            name="analysis",
            default=True,
            variables=("rain",),
            temporal=TemporalCapabilities(frequencies=()),
            publication_states=(
                PublicationState.FINAL,
                PublicationState.PRELIMINARY,
            ),
        ),
    ),
    credential_mechanisms=(CredentialMechanism.NONE,),
)


_FORECAST_CAPABILITIES = SourceCapabilities(
    source="synthetic-forecast",
    status=SupportStatus.EXPERIMENTAL,
    time_model=TimeModel.FORECAST,
    products=(
        ProductCapabilities(
            name="run",
            default=True,
            variables=("rain",),
            temporal=TemporalCapabilities(frequencies=()),
            supports_ensemble=True,
        ),
    ),
)


class _SyntheticMonitoringSource(DataSource):
    """Monitoring source whose operations are fully observable in tests."""

    capabilities = _MONITORING_CAPABILITIES

    def __init__(self, *, missing: bool = False, error=None):
        self.missing = missing
        self.error = error
        self.operations = []

    def _fetch_data(self, request, context):
        self.operations.append("provider-operation")
        if self.error is not None:
            raise self.error
        if self.missing:
            context.emit(
                AbsenceEvent(
                    reason=AbsenceReason.NOT_PUBLISHED,
                    message="Synthetic item is not published",
                    scope={"valid_time": request.time.start},
                )
            )
            return

        payload_path = context.workspace / "monitoring.bin"
        payload_path.write_bytes(b"monitoring")
        yield payload_path, {
            "valid_time": request.time.days[0],
            "publication_state": PublicationState.FINAL,
            "provider": "synthetic",
        }


class _Destination:
    """d3tools-compatible destination recording compatibility writes."""

    def __init__(self):
        self.writes = []

    def write_data(self, data, time=None, metadata=None, **tags):
        self.writes.append((data.read_bytes(), time, metadata, tags))


class _SyntheticForecastSource(DataSource):
    """Forecast source yielding one complete deterministic run identity."""

    capabilities = _FORECAST_CAPABILITIES

    def _fetch_data(self, request, context):
        del context
        issue_time = request.time.start
        valid_time = TimeRange(
            issue_time + dt.timedelta(hours=6),
            issue_time + dt.timedelta(hours=12),
        )
        yield b"forecast-run", {
            "valid_time": valid_time,
            "issue_time": issue_time,
            "lead_time": dt.timedelta(hours=6),
            "ensemble": EnsembleIdentity(),
        }


def _monitoring_request(**overrides) -> DownloadRequest:
    """Build a valid synthetic monitoring request."""
    values = {
        "product": None,
        "variables": ("rain",),
        "time": TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 2),
        ),
        "bounds": BoundingBox(-180, -90, 180, 90),
    }
    values.update(overrides)
    return DownloadRequest(**values)


def _forecast_request() -> DownloadRequest:
    """Build a valid synthetic forecast-run request."""
    issue_time = dt.datetime(2024, 1, 1)
    return DownloadRequest(
        product=None,
        variables=("rain",),
        time=TimeRange(issue_time, issue_time),
        bounds=BoundingBox(-180, -90, 180, 90),
    )


class TestDataSourceBoundary:
    """Test common validation and provider lifecycle behavior."""

    def test_get_data_logs_resolved_request_and_saved_item(self, caplog):
        caplog.set_level(logging.INFO, logger="door.synthetic-monitoring")
        source = _SyntheticMonitoringSource()

        assert source.get_data(_monitoring_request(), _Destination()) is None

        assert "Getting data:\n  source: synthetic-monitoring" in caplog.text
        assert "  product: analysis" in caplog.text
        assert "  variables: ('rain',)" in caplog.text
        assert "Data for 2024-01-01 [publication_state=final] saved" in caplog.text

    def test_direct_fetch_remains_silent(self, caplog):
        caplog.set_level(logging.DEBUG, logger="door.synthetic-monitoring")
        result = _SyntheticMonitoringSource().fetch(_monitoring_request())

        with result:
            list(result)

        assert caplog.records == []

    def test_get_data_logs_provider_failure_and_preserves_exception(self, caplog):
        caplog.set_level(logging.DEBUG, logger="door.synthetic-monitoring")
        source = _SyntheticMonitoringSource(
            error=TransportError("failed https://user:pass@example.test/a?token=hidden")
        )

        with pytest.raises(TransportError, match="failed"):
            source.get_data(_monitoring_request(), _Destination())

        assert "Could not get requested data" in caplog.text
        assert "TransportError" in caplog.text
        assert "user:pass" not in caplog.text
        assert "hidden" not in caplog.text

    def test_capabilities_are_available_without_adapter_construction(self):
        assert (
            _SyntheticMonitoringSource.source_capabilities()
            is _MONITORING_CAPABILITIES
        )

    def test_missing_static_capabilities_are_rejected(self):
        class MissingCapabilities(DataSource):
            def _fetch_data(self, request, context):
                return ()

        with pytest.raises(ConfigurationError, match="class level"):
            MissingCapabilities.source_capabilities()

    def test_static_validation_precedes_adapter_fetch(self):
        adapter = _SyntheticMonitoringSource()
        request = _monitoring_request(variables=("temperature",))

        with pytest.raises(RequestValidationError, match="unsupported variables"):
            adapter.fetch(request)

        assert adapter.operations == []

    def test_fetch_builds_result_without_running_provider_operation(self):
        adapter = _SyntheticMonitoringSource()

        result = adapter.fetch(_monitoring_request())

        assert adapter.operations == []
        assert not result.closed

    def test_provider_work_runs_through_result_stream(self):
        adapter = _SyntheticMonitoringSource()
        result = adapter.fetch(_monitoring_request())

        with result:
            item = next(iter(result))
            assert item.payload.read_bytes() == b"monitoring"
            assert item.identity.source == "synthetic-monitoring"
            assert item.identity.variables == ("rain",)
            assert item.metadata["provider"] == "synthetic"

        assert adapter.operations == ["provider-operation"]

    def test_early_result_close_closes_nested_provider_iterator(self):
        closed = []

        class ResourceSource(_SyntheticMonitoringSource):
            def _fetch_data(self, request, context):
                try:
                    for day in (1, 2):
                        yield b"payload", {
                            "valid_time": Day.from_date(dt.datetime(2024, 1, day)),
                            "publication_state": PublicationState.FINAL,
                        }
                finally:
                    closed.append(True)

        result = ResourceSource().fetch(_monitoring_request())
        with result:
            first = next(iter(result))
            assert first.identity.valid_time == Day(2024, 1)

        assert closed == [True]

    def test_expected_absence_is_an_event_not_an_item_or_exception(self):
        adapter = _SyntheticMonitoringSource(missing=True)
        result = adapter.fetch(_monitoring_request())

        with result:
            assert list(result) == []

        assert len(result.events) == 1
        assert isinstance(result.events[0], AbsenceEvent)
        assert result.events[0].reason is AbsenceReason.NOT_PUBLISHED
        assert result.summary.completed
        assert not result.summary.failed

    def test_provider_error_propagates_and_marks_result_failed(self):
        adapter = _SyntheticMonitoringSource(
            error=TransportError("synthetic transport failure")
        )
        result = adapter.fetch(_monitoring_request())

        with pytest.raises(TransportError, match="transport failure"):
            with result:
                list(result)

        assert result.summary.failed
        assert not result.summary.completed

    @pytest.mark.parametrize(
        ("attributes", "missing_field"),
        [
            ({"publication_state": PublicationState.FINAL}, "valid_time"),
            ({"valid_time": Day.from_date(dt.datetime(2024, 1, 1))}, "publication_state"),
        ],
    )
    def test_monitoring_output_requires_identity_not_fixed_by_request_or_capabilities(
        self,
        attributes,
        missing_field,
    ):
        class IncompleteSource(_SyntheticMonitoringSource):
            def _fetch_data(self, request, context):
                yield b"payload", attributes

        result = IncompleteSource().fetch(_monitoring_request())

        with pytest.raises(DataValidationError, match=missing_field):
            with result:
                list(result)

    def test_output_identity_values_override_request_and_other_values_become_metadata(
        self,
    ):
        override_bounds = BoundingBox(0, 1, 2, 3)

        class OverrideSource(_SyntheticMonitoringSource):
            def _fetch_data(self, request, context):
                yield b"payload", {
                    "valid_time": Day.from_date(dt.datetime(2024, 1, 2)),
                    "publication_state": PublicationState.PRELIMINARY,
                    "bounds": override_bounds,
                    "provider_url": "https://provider.example/data",
                }

        result = OverrideSource().fetch(_monitoring_request())

        with result:
            item = next(iter(result))

        assert item.identity.bounds.bbox == override_bounds.bbox
        assert item.identity.publication_state is PublicationState.PRELIMINARY
        assert item.metadata == {"provider_url": "https://provider.example/data"}

    def test_multi_aggregation_outputs_require_one_concrete_method_identity(self):
        multi_capabilities = SourceCapabilities(
            source="multi-aggregation",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(
                ProductCapabilities(
                    name=None,
                    default=True,
                    variables=("rain",),
                    temporal=TemporalCapabilities(
                        frequencies=(),
                        aggregations={"rain": ("sum", "max")},
                    ),
                ),
            ),
        )

        class AmbiguousSource(DataSource):
            capabilities = multi_capabilities

            def _fetch_data(self, request, context):
                yield b"payload", {"valid_time": request.time.days[0]}

        request = _monitoring_request(
            product=None,
            aggregations={"rain": ("sum", "max")},
        )
        result = AmbiguousSource().fetch(request)

        with pytest.raises(DataValidationError, match="one requested aggregation"):
            with result:
                list(result)

    def test_multi_aggregation_outputs_may_reuse_one_request_for_separate_items(self):
        multi_capabilities = SourceCapabilities(
            source="multi-aggregation",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(
                ProductCapabilities(
                    name=None,
                    default=True,
                    variables=("rain",),
                    temporal=TemporalCapabilities(
                        frequencies=(),
                        aggregations={"rain": ("sum", "max")},
                    ),
                ),
            ),
        )

        class ConcreteSource(DataSource):
            capabilities = multi_capabilities

            def _fetch_data(self, request, context):
                for method in request.aggregations["rain"]:
                    yield method, {
                        "valid_time": request.time.days[0],
                        "aggregations": {"rain": method},
                    }

        request = _monitoring_request(
            product=None,
            aggregations={"rain": ("sum", "max")},
        )
        result = ConcreteSource().fetch(request)

        with result:
            items = list(result)
            payloads = [item.payload for item in items]

        assert payloads == ["sum", "max"]
        assert [item.identity.aggregations for item in items] == [
            {"rain": "sum"},
            {"rain": "max"},
        ]

    def test_output_attributes_must_be_a_string_keyed_mapping(self):
        class InvalidOutputSource(_SyntheticMonitoringSource):
            def _fetch_data(self, request, context):
                yield b"payload", {1: "not a valid key"}

        result = InvalidOutputSource().fetch(_monitoring_request())

        with pytest.raises(DataValidationError, match="string-keyed mapping"):
            with result:
                list(result)

    def test_source_specific_resolution_is_revalidated(self):
        class InvalidResolver(_SyntheticMonitoringSource):
            def _resolve_request(self, request):
                return DownloadRequest(
                    product=request.product,
                    variables=("temperature",),
                    time=request.time,
                    bounds=request.bounds,
                    temporal_frequency=request.temporal_frequency,
                    aggregations=request.aggregations,
                    qualifiers=request.qualifiers,
                    options=request.options,
                )

        with pytest.raises(RequestValidationError, match="unsupported variables"):
            InvalidResolver().fetch(_monitoring_request())

    def test_source_adapter_is_a_compatibility_alias(self):
        from door.core import SourceAdapter

        assert SourceAdapter is DataSource

    def test_fetch_requires_download_request(self):
        with pytest.raises(RequestValidationError, match="DownloadRequest"):
            _SyntheticMonitoringSource().fetch(object())

    def test_get_data_composes_fetch_and_persistence_and_returns_none(self):
        adapter = _SyntheticMonitoringSource()
        destination = _Destination()

        returned = adapter.get_data(_monitoring_request(), destination)

        assert returned is None
        assert adapter.operations == ["provider-operation"]
        assert len(destination.writes) == 1
        payload, time, metadata, tags = destination.writes[0]
        assert payload == b"monitoring"
        assert isinstance(time, Day)
        assert time.start == dt.datetime(2024, 1, 1)
        assert metadata == {"provider": "synthetic"}
        assert tags["variable"] == "rain"

    def test_get_data_missing_event_performs_no_write(self):
        adapter = _SyntheticMonitoringSource(missing=True)
        destination = _Destination()

        returned = adapter.get_data(_monitoring_request(), destination)

        assert returned is None
        assert destination.writes == []

    def test_get_data_provider_failure_is_not_a_persistence_failure(self):
        adapter = _SyntheticMonitoringSource(
            error=TransportError("synthetic transport failure")
        )

        with pytest.raises(TransportError, match="transport failure"):
            adapter.get_data(_monitoring_request(), _Destination())


class TestSyntheticForecastContract:
    """Prove forecast items preserve all approved temporal dimensions."""

    def test_forecast_result_has_issue_valid_lead_and_ensemble_identity(self):
        adapter = _SyntheticForecastSource()
        result = adapter.fetch(_forecast_request())

        with result:
            item = next(iter(result))

            assert isinstance(item, ForecastDataItem)
            assert item.identity.issue_time == dt.datetime(2024, 1, 1)
            assert item.identity.valid_time.start == dt.datetime(2024, 1, 1, 6)
            assert item.identity.valid_time.end == dt.datetime(2024, 1, 1, 12)
            assert item.identity.lead_time == dt.timedelta(hours=6)
            assert item.identity.ensemble.members == ("deterministic",)
            assert item.identity.publication_state is PublicationState.FINAL
            assert item.payload == b"forecast-run"

    def test_monitoring_identity_cannot_replace_forecast_identity(self):
        request = _forecast_request()

        with pytest.raises(DataValidationError, match="ForecastIdentity"):
            ForecastDataItem(
                MonitoringIdentity(
                    source="synthetic-forecast",
                    product="run",
                    variables=("rain",),
                    valid_time=request.time.days[0],
                ),
                b"forecast-run",
            )
