"""Tests for streaming download results, events, and resource ownership."""

import datetime as dt
from pathlib import Path

import pytest
from d3tools.timestepping import Day

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    DataValidationError,
    DownloadResult,
    MonitoringDataItem,
    MonitoringIdentity,
    ProgressEvent,
    ResultClosedError,
    ResultEvent,
    ResultStateError,
    TransportError,
    WarningEvent,
)


class _Payload:
    """Payload optionally backed by a result workspace path."""

    def __init__(self, path: Path | None = None, close_error=None):
        self.path = path
        self.close_calls = 0
        self.close_error = close_error

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


def _identity() -> MonitoringIdentity:
    """Build a monitoring identity for result tests."""
    instant = dt.datetime(2024, 1, 1)
    return MonitoringIdentity(
        source="example",
        variables=("rain",),
        valid_time=Day.from_date(instant),
    )


def _item(payload=None) -> MonitoringDataItem:
    """Build one monitoring item with an optional payload."""
    return MonitoringDataItem(_identity(), payload or _Payload())


class TestResultEvents:
    """Test immutable expected-absence and warning events."""

    def test_absence_event_copies_scope(self):
        scope = {"variable": ["rain"]}
        event = AbsenceEvent(
            reason=AbsenceReason.NOT_PUBLISHED,
            message=" No publication ",
            scope=scope,
        )
        scope["variable"].append("temperature")

        assert event.message == "No publication"
        assert event.scope["variable"] == ("rain",)

    def test_warning_event_normalizes_code(self):
        event = WarningEvent(code=" fallback ", message="Used fallback")

        assert event.code == "fallback"

    @pytest.mark.parametrize(
        "event",
        [
            lambda: AbsenceEvent(reason="missing", message="Missing"),
            lambda: WarningEvent(code="", message="Warning"),
            lambda: ProgressEvent(code="", message="Progress"),
            lambda: WarningEvent(code="warning", message=""),
            lambda: WarningEvent(code="warning", message="Warning", scope=[]),
        ],
    )
    def test_invalid_events_are_rejected(self, event):
        with pytest.raises(DataValidationError):
            event()


class TestDownloadResultLifecycle:
    """Test single-pass streaming, summaries, and deterministic cleanup."""

    def test_requires_context_before_iteration(self):
        result = DownloadResult(lambda context: [])

        with pytest.raises(ResultClosedError, match="active context"):
            iter(result)

    def test_factory_and_stream_are_consumed_once(self):
        calls = []
        payload = _Payload()

        def factory(context):
            calls.append(context.workspace)
            return [_item(payload)]

        result = DownloadResult(factory)
        with result:
            assert list(result)[0].payload is payload
            with pytest.raises(ResultStateError, match="single-pass"):
                iter(result)

        assert len(calls) == 1
        assert result.summary.yielded_items == 1
        assert result.summary.completed
        assert not result.summary.failed
        assert payload.close_calls == 1

    def test_result_owns_workspace_until_context_exit(self):
        captured = {}

        def factory(context):
            path = context.workspace / "payload.bin"
            path.write_bytes(b"data")
            captured["context"] = context
            captured["workspace"] = context.workspace
            captured["payload"] = _Payload(path)
            return [_item(captured["payload"])]

        result = DownloadResult(factory)
        with result:
            item = next(iter(result))
            assert item.payload.path.read_bytes() == b"data"
            assert captured["workspace"].is_dir()

        assert not captured["workspace"].exists()
        assert captured["payload"].close_calls == 1
        with pytest.raises(ResultClosedError, match="closed"):
            _ = captured["context"].workspace

    def test_context_emits_events_and_summary_counts_types(self):
        def factory(context):
            context.emit(
                AbsenceEvent(
                    reason=AbsenceReason.NO_SPATIAL_OVERLAP,
                    message="No overlap",
                )
            )
            context.emit(WarningEvent(code="fallback", message="Used fallback"))
            context.emit(ProgressEvent(code="downloaded", message="Downloaded"))
            return []

        result = DownloadResult(factory)
        with result:
            assert list(result) == []

        assert len(result.events) == 3
        assert result.summary.absence_events == 1
        assert result.summary.warning_events == 1
        assert result.summary.progress_events == 1
        assert result.summary.completed

    def test_initial_events_are_preserved(self):
        event = WarningEvent(code="configured", message="Configured warning")
        result = DownloadResult(lambda context: [], events=(event,))

        assert result.events == (event,)

    def test_observers_replay_and_receive_retained_events_in_order(self):
        initial = ProgressEvent(code="configured", message="Configured")
        dynamic = WarningEvent(code="fallback", message="Fallback")
        observed = []
        retention = []

        def factory(context):
            context.emit(dynamic)
            return []

        result = DownloadResult(factory, events=(initial,))

        def first(event):
            retention.append(event in result.events)
            observed.append(("first", event))

        def second(event):
            observed.append(("second", event))

        result.add_event_observer(first)
        result.add_event_observer(second)
        with result:
            assert list(result) == []

        assert observed == [
            ("first", initial),
            ("second", initial),
            ("first", dynamic),
            ("second", dynamic),
        ]
        assert retention == [True, True]

    def test_rejects_duplicate_and_late_observer_registration(self):
        result = DownloadResult(lambda context: [])

        def observer(event):
            pass

        result.add_event_observer(observer)

        with pytest.raises(ResultStateError, match="already registered"):
            result.add_event_observer(observer)
        with result:
            with pytest.raises(ResultStateError, match="before result consumption"):
                result.add_event_observer(lambda event: None)

    def test_observer_failure_retains_event_marks_failed_and_closes(self):
        event = ProgressEvent(code="downloaded", message="Downloaded")
        captured = {}

        def factory(context):
            captured["context"] = context
            context.emit(event)
            return []

        def fail(observed):
            assert observed in result.events
            raise RuntimeError("observer failed")

        result = DownloadResult(factory)
        result.add_event_observer(fail)

        with pytest.raises(RuntimeError, match="observer failed"):
            result.__enter__()

        assert result.events == (event,)
        assert result.summary.failed
        assert result.closed
        with pytest.raises(ResultClosedError):
            _ = captured["context"].workspace

    def test_initial_event_replay_failure_makes_result_unusable(self):
        event = ProgressEvent(code="configured", message="Configured")
        result = DownloadResult(lambda context: [], events=(event,))

        def fail(observed):
            raise RuntimeError("observer failed")

        with pytest.raises(RuntimeError, match="observer failed"):
            result.add_event_observer(fail)

        assert result.summary.failed
        assert result.closed
        with pytest.raises(ResultStateError, match="before result consumption"):
            result.add_event_observer(lambda observed: None)

    def test_rejects_generic_or_non_event_values(self):
        with pytest.raises(DataValidationError, match="AbsenceEvent"):
            DownloadResult(
                lambda context: [],
                events=(ResultEvent(message="generic"),),
            )

        result = DownloadResult(lambda context: [])
        with result:
            with pytest.raises(DataValidationError, match="AbsenceEvent"):
                result._context.emit("missing")

    def test_non_item_yield_marks_result_failed(self):
        result = DownloadResult(lambda context: ["not an item"])

        with result:
            with pytest.raises(DataValidationError, match="DataItem"):
                list(result)
            assert result.summary.failed

        assert not result.summary.completed

    def test_provider_failure_propagates_with_partial_progress(self):
        payload = _Payload()

        def factory(context):
            yield _item(payload)
            raise TransportError("provider unavailable")

        result = DownloadResult(factory)
        with pytest.raises(TransportError, match="unavailable"):
            with result:
                iterator = iter(result)
                next(iterator)
                next(iterator)

        assert result.summary.yielded_items == 1
        assert result.summary.failed
        assert not result.summary.completed
        assert payload.close_calls == 1

    def test_consumer_failure_does_not_mark_provider_failed(self):
        result = DownloadResult(lambda context: [_item()])

        with pytest.raises(RuntimeError, match="consumer"):
            with result:
                next(iter(result))
                raise RuntimeError("consumer failed")

        assert not result.summary.failed
        assert not result.summary.completed

    def test_context_exit_closes_partially_consumed_generator(self):
        finalized = []
        first = _Payload()
        second = _Payload()

        def factory(context):
            try:
                yield _item(first)
                yield _item(second)
            finally:
                finalized.append(True)

        result = DownloadResult(factory)
        with result:
            next(iter(result))

        assert finalized == [True]
        assert first.close_calls == 1
        assert second.close_calls == 0

    def test_result_cannot_be_entered_twice(self):
        result = DownloadResult(lambda context: [])
        with result:
            pass

        with pytest.raises(ResultStateError, match="entered once"):
            with result:
                pass

    def test_close_is_idempotent(self):
        result = DownloadResult(lambda context: [])
        with result:
            pass

        result.close()
        result.close()
        assert result.closed

    def test_factory_failure_marks_result_failed_and_cleans_workspace(self):
        captured = {}

        def factory(context):
            captured["workspace"] = context.workspace
            raise TransportError("cannot prepare")

        result = DownloadResult(factory)
        with pytest.raises(TransportError, match="prepare"):
            with result:
                pass

        assert result.closed
        assert result.summary.failed
        assert not captured["workspace"].exists()

    def test_cleanup_failure_does_not_hide_context_exception(self):
        payload = _Payload(close_error=RuntimeError("close failed"))
        result = DownloadResult(lambda context: [_item(payload)])

        with pytest.raises(TransportError, match="provider failed") as error:
            with result:
                next(iter(result))
                raise TransportError("provider failed")

        assert any("cleanup failure" in note for note in error.value.__notes__)

    def test_cleanup_failure_propagates_without_other_exception(self):
        payload = _Payload(close_error=RuntimeError("close failed"))
        result = DownloadResult(lambda context: [_item(payload)])

        with pytest.raises(RuntimeError, match="close failed"):
            with result:
                next(iter(result))
