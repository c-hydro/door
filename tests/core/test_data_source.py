"""Synthetic contract tests for monitoring and forecast data sources."""

import datetime as dt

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
    ForecastIdentity,
    MonitoringDataItem,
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
    time_models=(TimeModel.MONITORING,),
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
    time_models=(TimeModel.FORECAST,),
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

    def _fetch_items(self, request, context):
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
        yield MonitoringDataItem(
            MonitoringIdentity(
                source=self.capabilities.source,
                product="analysis",
                variables=request.variables,
                valid_time=request.time.days[0],
                publication_state=PublicationState.FINAL,
                temporal_frequency=request.temporal_frequency,
                aggregations=request.aggregations,
                qualifiers=request.qualifiers,
            ),
            payload_path,
            metadata={"provider": "synthetic"},
        )


class _Destination:
    """d3tools-compatible destination recording compatibility writes."""

    def __init__(self):
        self.writes = []

    def write_data(self, data, time=None, metadata=None, **tags):
        self.writes.append((data.read_bytes(), time, metadata, tags))


class _SyntheticForecastSource(DataSource):
    """Forecast source yielding one complete deterministic run identity."""

    capabilities = _FORECAST_CAPABILITIES

    def _fetch_items(self, request, context):
        del context
        issue_time = request.time.start
        valid_time = TimeRange(
            issue_time + dt.timedelta(hours=6),
            issue_time + dt.timedelta(hours=12),
        )
        yield ForecastDataItem(
            ForecastIdentity(
                source=self.capabilities.source,
                product="run",
                variables=request.variables,
                valid_time=valid_time,
                issue_time=issue_time,
                lead_time=dt.timedelta(hours=6),
                ensemble=EnsembleIdentity(),
                temporal_frequency=request.temporal_frequency,
                aggregations=request.aggregations,
            ),
            b"forecast-run",
        )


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

    def test_capabilities_are_available_without_adapter_construction(self):
        assert (
            _SyntheticMonitoringSource.source_capabilities()
            is _MONITORING_CAPABILITIES
        )

    def test_missing_static_capabilities_are_rejected(self):
        class MissingCapabilities(DataSource):
            def _fetch_items(self, request, context):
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
