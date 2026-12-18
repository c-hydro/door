"""Operational logging tests for compatibility download entry points."""

import datetime as dt
import logging

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, TimeRange

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    DownloadRequest,
    DownloadResult,
    OptionCapability,
    ProductCapabilities,
    ProgressEvent,
    PublicationState,
    QualifierCapability,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
    WarningEvent,
)
from door.core._download_logging import DownloadLogObserver, log_request


def _capabilities(*, variables=("rain",), publication_states=(PublicationState.FINAL,)):
    return SourceCapabilities(
        source="synthetic",
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.MONITORING,
        options=(
            OptionCapability(name="timeout", value_type=int, default=30),
            OptionCapability(name="api_token", value_type=str, default=""),
            OptionCapability(name="catalogue", value_type=str, default=""),
        ),
        products=(
            ProductCapabilities(
                name="analysis",
                default=True,
                variables=variables,
                temporal=TemporalCapabilities(
                    frequencies=("daily",),
                    default_frequency="daily",
                    aggregations={
                        variable: ("min", "max", "sum") for variable in variables
                    },
                ),
                qualifiers=(QualifierCapability(name="version", values=("v1",)),),
                publication_states=publication_states,
            ),
        ),
    )


def _request(*, variables=("rain",), aggregations=None, qualifiers=None, options=None):
    return DownloadRequest(
        product="analysis",
        variables=variables,
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 2)),
        bounds=BoundingBox(10, 20, 30, 40),
        temporal_frequency="daily",
        aggregations=aggregations or {},
        qualifiers=qualifiers or {},
        options=options or {"timeout": 30},
    )


class _Destination:
    def __init__(self, error=None):
        self.error = error
        self.writes = []

    def write_data(self, data, **options):
        self.writes.append((data, options))
        if self.error is not None:
            raise self.error
        return "written"


def _observer(destination, result, request, capabilities):
    observer = DownloadLogObserver(
        destination,
        request,
        capabilities,
        logging.getLogger("door.test"),
    )
    result.add_event_observer(observer)
    return observer


def test_request_log_is_multiline_complete_and_redacts_secrets(caplog):
    caplog.set_level(logging.INFO, logger="door.test")
    request = _request(
        aggregations={"rain": ("sum",)},
        qualifiers={"version": "v1"},
        options={
            "timeout": 30,
            "api_token": "do-not-log",
            "catalogue": "https://user:pass@example.test/data?token=hidden&page=2",
        },
    )

    log_request(
        logging.getLogger("door.test"),
        request,
        capabilities=_capabilities(),
    )

    assert "Getting data:\n  source: synthetic" in caplog.text
    assert "  product: analysis" in caplog.text
    assert "  variables: ('rain',)" in caplog.text
    assert "'rain': ('sum',)" in caplog.text
    assert "'api_token': '<redacted>'" in caplog.text
    assert "user:pass" not in caplog.text
    assert "hidden" not in caplog.text
    assert "do-not-log" not in caplog.text


@pytest.mark.parametrize(
    ("variables", "aggregations", "write_options", "expected", "unexpected"),
    [
        (
            ("rain",),
            {"rain": ("sum",)},
            {"time": Day(2024, 1), "variable": "rain", "agg_method": "sum"},
            "Data for 2024-01-01 saved",
            "variable=rain",
        ),
        (
            ("rain", "temperature"),
            {},
            {"time": Day(2024, 1), "variable": "temperature"},
            "[variable=temperature] saved",
            "aggregation=",
        ),
        (
            ("rain",),
            {"rain": ("min", "max")},
            {"time": Day(2024, 1), "variable": "rain", "agg_method": "max"},
            "[aggregation=max] saved",
            "variable=rain",
        ),
    ],
)
def test_saved_message_only_repeats_ambiguous_identity(
    caplog,
    variables,
    aggregations,
    write_options,
    expected,
    unexpected,
):
    caplog.set_level(logging.INFO, logger="door.test")
    capabilities = _capabilities(variables=variables)
    request = _request(variables=variables, aggregations=aggregations)
    request = capabilities.resolve_request(request)
    observer = _observer(
        _Destination(),
        DownloadResult(lambda context: ()),
        request,
        capabilities,
    )

    assert observer.write_data(b"data", **write_options) == "written"

    assert expected in caplog.text
    assert unexpected not in caplog.text


def test_events_are_contextual_detailed_and_logged_once(caplog):
    caplog.set_level(logging.DEBUG, logger="door.test")
    capabilities = _capabilities()
    request = capabilities.resolve_request(
        _request(aggregations={"rain": ("sum",)})
    )
    events = (
        ProgressEvent(
            code="asset_downloaded",
            message="asset downloaded",
            scope={"valid_time": Day(2024, 1)},
        ),
        AbsenceEvent(
            reason=AbsenceReason.NOT_PUBLISHED,
            message="file missing",
            scope={
                "valid_time": Day(2024, 1),
                "source_path": "https://example.test/a?token=secret",
            },
        ),
        WarningEvent(
            code="preliminary",
            message="preliminary input used",
            scope={"valid_time": Day(2024, 2)},
        ),
    )
    result = DownloadResult(lambda context: (), events=events)
    _observer(_Destination(), result, request, capabilities)

    assert caplog.text.count("asset downloaded") == 1
    assert "Provider progress" in caplog.text
    assert caplog.text.count("file missing") == 1
    assert "reason=not_published" in caplog.text
    assert "time=2024-01-01" in caplog.text
    assert "variable=rain" not in caplog.text
    assert "aggregation=sum" not in caplog.text
    assert "code=preliminary" in caplog.text
    assert "source_path" in caplog.text
    assert "secret" not in caplog.text


def test_asset_progress_does_not_invent_aggregation(caplog):
    caplog.set_level(logging.INFO, logger="door.test")
    capabilities = _capabilities()
    request = capabilities.resolve_request(
        _request(aggregations={"rain": ("min", "max", "sum")})
    )
    result = DownloadResult(
        lambda context: (),
        events=(
            ProgressEvent(
                code="assets_retrieved",
                message="Retrieved remote asset",
                scope={
                    "variable": "rain",
                    "valid_time": Day(2024, 1),
                    "elapsed_seconds": 12.5,
                },
            ),
        ),
    )

    _observer(_Destination(), result, request, capabilities)

    assert "elapsed_seconds=12.5" in caplog.text
    assert "aggregation=unknown" not in caplog.text


def test_failed_write_is_not_reported_as_saved_and_keeps_item_context(caplog):
    caplog.set_level(logging.DEBUG, logger="door.test")
    capabilities = _capabilities(variables=("rain", "temperature"))
    request = capabilities.resolve_request(
        _request(variables=("rain", "temperature"))
    )
    observer = _observer(
        _Destination(OSError("failed /tmp/source-file")),
        DownloadResult(lambda context: ()),
        request,
        capabilities,
    )

    with pytest.raises(OSError, match="source-file"):
        observer.write_data(
            b"data",
            time=Day(2024, 1),
            variable="temperature",
        )

    assert "Could not save data for 2024-01-01 [variable=temperature]" in caplog.text
    assert "saved" not in caplog.text
    assert "source-file" in caplog.text
