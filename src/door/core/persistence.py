"""Persistence boundary between provider results and d3tools datasets."""

import datetime as dt
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from d3tools.timestepping import TimeStep

from ._values import freeze_mapping
from .errors import (
    ConfigurationError,
    PersistenceError,
    RequestValidationError,
)
from .items import DataItem, ForecastIdentity
from .result import DownloadResult


@dataclass(frozen=True, slots=True, kw_only=True)
class ItemWritePlan:
    """Map one data item onto a d3tools destination write.

    Attributes:
        time: Datetime or d3tools timestep used to render the destination key.
        tags: Destination tags and format options passed to `Dataset.write_data()`.
        metadata: Metadata mapping passed separately to `Dataset.write_data()`.

    Raises:
        ConfigurationError: If time has an unsupported type or tags and metadata are
            not valid string-keyed mappings.
    """

    time: dt.datetime | TimeStep | None
    tags: Mapping[str, Any] = field(default_factory=dict)
    metadata: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate and isolate destination write arguments."""
        if self.time is not None and not isinstance(self.time, (dt.datetime, TimeStep)):
            raise ConfigurationError(
                "'time' must be a datetime, d3tools TimeStep, or None"
            )
        try:
            tags = freeze_mapping(self.tags, "tags")
            metadata = freeze_mapping(self.metadata, "metadata")
        except RequestValidationError as error:
            raise ConfigurationError(str(error)) from error
        object.__setattr__(self, "tags", tags)
        object.__setattr__(self, "metadata", metadata)


@dataclass(frozen=True, slots=True)
class PersistenceReport:
    """Snapshot of destination progress for one result consumption.

    Attributes:
        attempted_items: Items for which destination mapping began.
        written_items: Items whose destination write completed successfully.
        result_events: Non-fatal provider events observed so far.
        result_completed: Whether the provider stream reached normal exhaustion.
        result_failed: Whether provider iteration or item validation failed.
    """

    attempted_items: int
    written_items: int
    result_events: int
    result_completed: bool
    result_failed: bool


ItemMapper = Callable[[DataItem[Any]], ItemWritePlan]


class D3toolsDatasetPersistenceAdapter:
    """Write core data items through a d3tools-compatible dataset.

    Args:
        destination: Object exposing the d3tools `Dataset.write_data()` signature.
        mapper: Optional item-to-write mapping. The default uses valid-period start for
            monitoring data and issue time for forecast run cubes.

    Raises:
        ConfigurationError: If destination has no callable `write_data()` method or
            mapper is not callable.

    Note:
        `persist()` consumes an already-entered `DownloadResult`; it does not own the
        result context. Each item is closed after its write attempt. Provider exceptions
        propagate unchanged, while mapping, write, and item-close failures raise
        `PersistenceError` with a partial report.
    """

    def __init__(
        self,
        destination: Any,
        *,
        mapper: ItemMapper | None = None,
    ) -> None:
        if not callable(getattr(destination, "write_data", None)):
            raise ConfigurationError(
                "'destination' must expose a callable write_data() method"
            )
        if mapper is not None and not callable(mapper):
            raise ConfigurationError("'mapper' must be callable or None")
        self.destination = destination
        self.mapper = mapper or default_item_write_plan
        self._last_report: PersistenceReport | None = None

    @property
    def last_report(self) -> PersistenceReport | None:
        """Return the latest progress snapshot, including after provider failure."""
        return self._last_report

    def persist(self, result: DownloadResult) -> PersistenceReport:
        """Consume an active result and write every yielded item.

        Args:
            result: Active, not-yet-consumed download result.

        Returns:
            Final persistence and provider-result progress report.

        Raises:
            TypeError: If `result` is not a `DownloadResult`.
            PersistenceError: If mapping, writing, or payload closure fails. The error's
                `report` contains progress through the failed item.
            ProviderError: Any provider failure encountered while advancing the result;
                it propagates unchanged. `last_report` retains persistence progress.
            ResultStateError: If the result is closed, inactive, or already consumed.
        """
        if not isinstance(result, DownloadResult):
            raise TypeError("'result' must be a DownloadResult")

        attempted = 0
        written = 0
        self._last_report = self._report(result, attempted, written)
        try:
            for item in result:
                attempted += 1
                self._last_report = self._report(result, attempted, written)
                try:
                    plan = self.mapper(item)
                    if not isinstance(plan, ItemWritePlan):
                        raise TypeError("item mapper must return ItemWritePlan")
                    self.destination.write_data(
                        item.payload,
                        time=plan.time,
                        metadata=dict(plan.metadata),
                        **dict(plan.tags),
                    )
                    written += 1
                    self._last_report = self._report(result, attempted, written)
                except Exception as error:
                    close_error = _close_item(item)
                    report = self._report(result, attempted, written)
                    self._last_report = report
                    if close_error is not None:
                        error.add_note(
                            f"additional item cleanup failure: {close_error!r}"
                        )
                    raise PersistenceError(
                        "could not persist data item",
                        report=report,
                    ) from error

                close_error = _close_item(item)
                if close_error is not None:
                    report = self._report(result, attempted, written)
                    self._last_report = report
                    raise PersistenceError(
                        "data item was written but payload cleanup failed",
                        report=report,
                    ) from close_error
        except PersistenceError:
            raise
        except Exception:
            self._last_report = self._report(result, attempted, written)
            raise

        self._last_report = self._report(result, attempted, written)
        return self._last_report

    @staticmethod
    def _report(
        result: DownloadResult,
        attempted: int,
        written: int,
    ) -> PersistenceReport:
        """Build a progress snapshot from result and destination counters."""
        summary = result.summary
        return PersistenceReport(
            attempted_items=attempted,
            written_items=written,
            result_events=len(result.events),
            result_completed=summary.completed,
            result_failed=summary.failed,
        )


def default_item_write_plan(item: DataItem[Any]) -> ItemWritePlan:
    """Map common item identity onto default d3tools time and tags.

    Monitoring data is keyed by valid-period start. Forecast data is keyed by issue
    time, matching canonical run-cube persistence; exploded valid-time persistence must
    supply a custom mapper. A single variable is exposed as the conventional
    ``variable`` tag. Multi-variable payloads do not receive that singular tag and may
    require a destination-specific mapper.

    Args:
        item: Open data item to map.

    Returns:
        Immutable destination time, tags, and item metadata.

    Raises:
        TypeError: If `item` is not a `DataItem`.
    """
    if not isinstance(item, DataItem):
        raise TypeError("'item' must be a DataItem")
    identity = item.identity
    tags: dict[str, Any] = dict(identity.qualifiers)
    if identity.product is not None:
        tags["product"] = identity.product
    if len(identity.variables) == 1:
        variable = identity.variables[0]
        tags["variable"] = variable
        reduction = identity.representation.reductions.get(variable)
        if reduction is not None:
            tags["agg_method"] = reduction
    if identity.partition is not None:
        tags["partition"] = identity.partition
    tags["publication_state"] = identity.publication_state.value
    tags["representation"] = identity.representation.name
    if identity.representation.temporal_frequency is not None:
        tags["temporal_frequency"] = identity.representation.temporal_frequency

    time: dt.datetime = identity.valid_time.start
    if isinstance(identity, ForecastIdentity):
        time = identity.issue_time
        tags["issue_time"] = identity.issue_time
        tags["valid_start"] = identity.valid_time.start
        tags["valid_end"] = identity.valid_time.end
        tags["lead_seconds"] = int(identity.lead_time.total_seconds())
        if len(identity.ensemble.members) == 1:
            tags["member"] = identity.ensemble.members[0]

    return ItemWritePlan(
        time=time,
        tags=MappingProxyType(tags),
        metadata=item.metadata,
    )


def _close_item(item: DataItem[Any]) -> Exception | None:
    """Close one item and return rather than raise a cleanup error."""
    try:
        item.close()
    except Exception as error:
        return error
    return None
