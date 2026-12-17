"""Single-pass download results with events and deterministic resource ownership."""

from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Protocol

from ._values import freeze_mapping
from .errors import (
    DataValidationError,
    RequestValidationError,
    ResultClosedError,
    ResultStateError,
)
from .items import DataItem


class AbsenceReason(StrEnum):
    """Expected reasons why a request scope produced no data item."""

    NOT_PUBLISHED = "not_published"
    OUTSIDE_TEMPORAL_COVERAGE = "outside_temporal_coverage"
    NO_SPATIAL_OVERLAP = "no_spatial_overlap"
    NOT_YET_AVAILABLE = "not_yet_available"
    FILTERED = "filtered"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True, kw_only=True)
class ResultEvent:
    """Describe a non-fatal observation made while fetching data.

    Attributes:
        message: Human-readable explanation suitable for logs.
        scope: Immutable identifying details for the affected request portion.

    Raises:
        DataValidationError: If the message is empty or scope is not a valid
            string-keyed mapping.
    """

    message: str
    scope: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate the message and isolate scope from caller mutation."""
        if not isinstance(self.message, str) or not self.message.strip():
            raise DataValidationError("'message' must be a non-empty string")
        object.__setattr__(self, "message", self.message.strip())
        try:
            scope = freeze_mapping(self.scope, "scope")
        except RequestValidationError as error:
            raise DataValidationError(str(error)) from error
        object.__setattr__(self, "scope", scope)


@dataclass(frozen=True, slots=True, kw_only=True)
class AbsenceEvent(ResultEvent):
    """Record an expected reason why no item exists for a request scope.

    Attributes:
        reason: Machine-readable expected-absence category.

    Raises:
        DataValidationError: If `reason` is not an `AbsenceReason`.
    """

    reason: AbsenceReason

    def __post_init__(self) -> None:
        """Validate common event fields and the absence category."""
        ResultEvent.__post_init__(self)
        if not isinstance(self.reason, AbsenceReason):
            raise DataValidationError("'reason' must be an AbsenceReason")


@dataclass(frozen=True, slots=True, kw_only=True)
class WarningEvent(ResultEvent):
    """Record a non-fatal provider warning without changing item availability.

    Attributes:
        code: Stable source or core warning identifier.

    Raises:
        DataValidationError: If `code` is not a non-empty string.
    """

    code: str

    def __post_init__(self) -> None:
        """Validate common event fields and normalize the warning code."""
        ResultEvent.__post_init__(self)
        if not isinstance(self.code, str) or not self.code.strip():
            raise DataValidationError("'code' must be a non-empty string")
        object.__setattr__(self, "code", self.code.strip())


@dataclass(frozen=True, slots=True, kw_only=True)
class ProgressEvent(ResultEvent):
    """Record non-fatal operational progress from a source.

    Attributes:
        code: Stable source or core progress identifier.

    Raises:
        DataValidationError: If `code` is not a non-empty string.
    """

    code: str

    def __post_init__(self) -> None:
        """Validate common event fields and normalize the progress code."""
        ResultEvent.__post_init__(self)
        if not isinstance(self.code, str) or not self.code.strip():
            raise DataValidationError("'code' must be a non-empty string")
        object.__setattr__(self, "code", self.code.strip())


class ResultEventObserver(Protocol):
    """Receive retained result events synchronously during result consumption."""

    def __call__(self, event: ResultEvent) -> None:
        """Observe one event after it has been retained by its result.

        Args:
            event: Validated event retained in `DownloadResult.events`.
        """
        ...


@dataclass(frozen=True, slots=True)
class DownloadSummary:
    """Snapshot of observable progress through a download result.

    Attributes:
        yielded_items: Number of items yielded to the consumer.
        absence_events: Number of expected-absence events recorded.
        warning_events: Number of warning events recorded.
        completed: Whether the provider item stream reached normal exhaustion.
        failed: Whether provider iteration or item validation raised an exception.
        progress_events: Number of operational-progress events recorded.
    """

    yielded_items: int
    absence_events: int
    warning_events: int
    completed: bool
    failed: bool
    progress_events: int = 0


class DownloadContext:
    """Restricted staging and event interface supplied to an item factory.

    Source adapters receive this context when result iteration is prepared. The
    workspace exists until the owning result closes. Events may be emitted while the
    result is active; operational failures must instead raise typed exceptions.
    """

    def __init__(
        self,
        workspace: Path,
        emit_event: Callable[[ResultEvent], None],
    ) -> None:
        self._workspace = workspace
        self._emit_event = emit_event
        self._active = True

    @property
    def workspace(self) -> Path:
        """Return the active result-owned staging directory.

        Raises:
            ResultClosedError: If the owning result has closed.
        """
        if not self._active:
            raise ResultClosedError("download result is closed")
        return self._workspace

    def emit(self, event: ResultEvent) -> None:
        """Append a structured non-fatal event to the owning result.

        Args:
            event: Absence or warning event discovered by the adapter.

        Raises:
            DataValidationError: If `event` is not an absence or warning event.
            ResultClosedError: If the owning result has closed.
        """
        if not self._active:
            raise ResultClosedError("download result is closed")
        self._emit_event(event)

    def _close(self) -> None:
        """Invalidate access after the owning result releases staging resources."""
        self._active = False


ItemFactory = Callable[[DownloadContext], Iterable[DataItem[Any]]]


class DownloadResult:
    """Own and expose one context-managed, single-pass provider item stream.

    Args:
        item_factory: Callable receiving a result-owned `DownloadContext` and
            returning the provider's item iterable. The callable runs once on context
            entry; downloads normally proceed lazily during iteration.
        events: Non-fatal events known before iteration begins.
        temporary_parent: Optional parent directory for result-owned staging.

    Raises:
        DataValidationError: If initial events or yielded values have invalid types.
        ResultStateError: If entered or iterated more than once, or iterated without
            entering its context.

    Note:
        Exiting the context closes the provider iterator, all yielded items, and the
        staging directory. Items therefore cannot retain lazy access to result-owned
        files after exit. Provider exceptions propagate and mark the summary failed;
        already yielded items remain observable as partial progress.
    """

    def __init__(
        self,
        item_factory: ItemFactory,
        *,
        events: Iterable[ResultEvent] = (),
        temporary_parent: str | Path | None = None,
    ) -> None:
        if not callable(item_factory):
            raise DataValidationError("'item_factory' must be callable")
        self._item_factory = item_factory
        self._temporary_parent = temporary_parent
        self._state = "new"
        self._events: list[ResultEvent] = []
        self._event_observers: list[ResultEventObserver] = []
        for event in events:
            self._append_event(event)

        self._iterator_started = False
        self._iterator: Iterator[DataItem[Any]] | None = None
        self._temporary_directory: TemporaryDirectory[str] | None = None
        self._context: DownloadContext | None = None
        self._yielded_items: list[DataItem[Any]] = []
        self._yielded_count = 0
        self._completed = False
        self._failed = False

    @property
    def events(self) -> tuple[ResultEvent, ...]:
        """Return an immutable snapshot of events recorded so far."""
        return tuple(self._events)

    @property
    def summary(self) -> DownloadSummary:
        """Return a snapshot of streaming progress and completion state."""
        return DownloadSummary(
            yielded_items=self._yielded_count,
            absence_events=sum(
                isinstance(event, AbsenceEvent) for event in self._events
            ),
            warning_events=sum(
                isinstance(event, WarningEvent) for event in self._events
            ),
            progress_events=sum(
                isinstance(event, ProgressEvent) for event in self._events
            ),
            completed=self._completed,
            failed=self._failed,
        )

    @property
    def closed(self) -> bool:
        """Return whether result-owned payload and staging lifecycles have ended."""
        return self._state == "closed"

    def add_event_observer(self, observer: ResultEventObserver) -> None:
        """Register an observer and replay events already retained by this result.

        Registration is allowed only before the result is entered. Existing events are
        delivered synchronously in their original order. An observer exception marks
        the result failed and unusable, then propagates unchanged.

        Args:
            observer: Callable that receives one retained event at a time.

        Raises:
            DataValidationError: If `observer` is not callable.
            ResultStateError: If consumption has begun, the result is closed, or the
                same observer object is already registered.
            Exception: Any exception raised by the observer while replaying events.
        """
        if not callable(observer):
            raise DataValidationError("'observer' must be callable")
        if self._state != "new" or self._failed:
            raise ResultStateError(
                "event observers can only be added before result consumption"
            )
        if any(registered is observer for registered in self._event_observers):
            raise ResultStateError("event observer is already registered")
        self._event_observers.append(observer)
        try:
            for event in self._events:
                observer(event)
        except Exception:
            self._failed = True
            self._close_resources()
            raise

    def __enter__(self) -> "DownloadResult":
        """Create staging and prepare the provider iterable exactly once.

        Returns:
            This active result.

        Raises:
            ResultStateError: If this result was already entered or closed.
            Exception: Any exception raised by the provider item factory.
        """
        if self._state != "new":
            raise ResultStateError("download result can only be entered once")

        self._state = "active"
        try:
            self._temporary_directory = TemporaryDirectory(
                dir=self._temporary_parent,
                ignore_cleanup_errors=True,
            )
            self._context = DownloadContext(
                Path(self._temporary_directory.name),
                self._append_event,
            )
            items = self._item_factory(self._context)
            self._iterator = iter(items)
        except Exception:
            self._failed = True
            self._close_resources()
            raise
        return self

    def __iter__(self) -> Iterator[DataItem[Any]]:
        """Yield each provider item once in source-defined order.

        Yields:
            Validated data items from the provider iterable.

        Raises:
            ResultClosedError: If the result is not in an active context.
            ResultStateError: If iteration has already started.
            DataValidationError: If the provider yields a non-`DataItem` value.
            Exception: Any provider exception raised while advancing the iterable.
        """
        if self._state != "active":
            raise ResultClosedError(
                "download result must be used inside its active context"
            )
        if self._iterator_started:
            raise ResultStateError("download result is single-pass")
        self._iterator_started = True
        return self._iterate()

    def _iterate(self) -> Iterator[DataItem[Any]]:
        """Advance the provider iterator while tracking only provider failures."""
        assert self._iterator is not None
        while True:
            try:
                item = next(self._iterator)
            except StopIteration:
                self._completed = True
                return
            except Exception:
                self._failed = True
                raise

            if not isinstance(item, DataItem):
                self._failed = True
                raise DataValidationError(
                    "provider item iterable must yield DataItem instances"
                )
            self._yielded_items.append(item)
            self._yielded_count += 1
            yield item

    def close(self) -> None:
        """Close the provider iterator, yielded items, and staging resources.

        Repeated calls are harmless. If cleanup operations fail, all remaining
        resources are still given a close attempt and the first failure is raised.
        """
        if self._state == "closed":
            return
        errors = self._close_resources()
        if errors:
            raise errors[0]

    def _close_resources(self) -> list[Exception]:
        """Release every owned resource and return cleanup errors."""
        errors: list[Exception] = []

        if self._iterator is not None:
            close_iterator = getattr(self._iterator, "close", None)
            if callable(close_iterator):
                try:
                    close_iterator()
                except Exception as error:
                    errors.append(error)

        for item in self._yielded_items:
            try:
                item.close()
            except Exception as error:
                errors.append(error)

        if self._context is not None:
            self._context._close()
        if self._temporary_directory is not None:
            try:
                self._temporary_directory.cleanup()
            except Exception as error:
                errors.append(error)

        self._state = "closed"
        return errors

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Release resources without hiding an exception from the context body."""
        errors = self._close_resources()
        if not errors:
            return
        if exc_value is not None:
            for error in errors:
                exc_value.add_note(f"additional result cleanup failure: {error!r}")
            return
        raise errors[0]

    def _append_event(self, event: ResultEvent) -> None:
        """Validate, retain, and synchronously notify observers of one event."""
        if not isinstance(event, (AbsenceEvent, WarningEvent, ProgressEvent)):
            raise DataValidationError(
                "result events must be AbsenceEvent, WarningEvent, or ProgressEvent "
                "instances"
            )
        if self._state == "closed":
            raise ResultClosedError("download result is closed")
        self._events.append(event)
        try:
            for observer in self._event_observers:
                observer(event)
        except Exception:
            self._failed = True
            raise
