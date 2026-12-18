"""Functions that persist provider results through d3tools datasets."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from d3tools.data import Dataset
from d3tools.timestepping import TimeStep

from .errors import ConfigurationError, PersistenceError
from .items import DataItem, ForecastIdentity, MonitoringIdentity
from .representation import DataRepresentation
from .result import DownloadResult


@dataclass(frozen=True, slots=True)
class PersistenceReport:
    """Snapshot of destination progress for one result consumption.

    Attributes:
        attempted_items: Items for which destination mapping began.
        written_items: Items whose destination write completed successfully.
        result_events: Non-fatal provider events observed during consumption.
        result_completed: Whether the provider stream reached normal exhaustion.
        result_failed: Whether provider iteration or item validation failed.
    """

    attempted_items: int
    written_items: int
    result_events: int
    result_completed: bool
    result_failed: bool


DatasetItemMapper = Callable[[DataItem[Any]], Mapping[str, Any]]


def save_to_d3dataset(
    result: DownloadResult,
    destination: Dataset,
    map_item: DatasetItemMapper | None = None,
) -> PersistenceReport:
    """Consume a result and save every item through a d3tools dataset.

    The function owns the result context. Provider failures propagate unchanged so
    callers can distinguish retrieval from persistence; the result summary remains
    available after such a failure. Mapping, destination-write, and item-cleanup
    failures raise `PersistenceError` with a partial report.

    Args:
        result: New, not-yet-entered single-pass download result.
        destination: d3tools dataset receiving every mapped item.
        map_item: Optional function returning keyword arguments for
            `Dataset.write_data()`. The default preserves monitoring timesteps so the
            destination applies its configured `time_signature`, and keys canonical
            forecast run cubes by issue time.

    Returns:
        Final persistence and provider-result progress report.

    Raises:
        TypeError: If `result` is not a `DownloadResult`.
        ConfigurationError: If destination or mapping configuration is invalid, or
            the result uses the direct-fetch-only dataset representation.
        PersistenceError: If mapping, writing, or payload closure fails. The error's
            `report` contains progress through the failed item.
        ProviderError: Any provider failure encountered while advancing the result.
        ResultStateError: If the result was already entered, consumed, or closed.
    """
    if not isinstance(result, DownloadResult):
        raise TypeError("'result' must be a DownloadResult")
    resolved_request = getattr(result, "_resolved_request", None)
    if (
        resolved_request is not None
        and resolved_request.representation is DataRepresentation.DATASET
    ):
        raise ConfigurationError(
            "dataset representation is available through fetch() but is not "
            "supported by d3tools persistence"
        )
    if not callable(getattr(destination, "write_data", None)):
        raise ConfigurationError("'destination' must be a d3tools Dataset exposing write_data()")
    if map_item is not None and not callable(map_item):
        raise ConfigurationError("'map_item' must be callable or None")
    mapper = map_item or default_dataset_mapping

    attempted = 0
    written = 0
    with result:
        for item in result:
            attempted += 1
            try:
                write_options = mapper(item)
                if not isinstance(write_options, Mapping):
                    raise TypeError("item mapping must return a mapping")
                write_options = dict(write_options)
                if "data" in write_options:
                    raise ConfigurationError("item mapping cannot replace the data payload")
                write_options.setdefault("metadata", dict(item.metadata))
                destination.write_data(item.payload, **write_options)
                written += 1
            except Exception as error:
                close_error = _close_item(item)
                report = _persistence_report(result, attempted, written)
                if close_error is not None:
                    error.add_note(f"additional item cleanup failure: {close_error!r}")
                raise PersistenceError(
                    "could not persist data item",
                    report=report,
                ) from error

            close_error = _close_item(item)
            if close_error is not None:
                report = _persistence_report(result, attempted, written)
                raise PersistenceError(
                    "data item was written but payload cleanup failed",
                    report=report,
                ) from close_error

    return _persistence_report(result, attempted, written)


def default_dataset_mapping(item: DataItem[Any]) -> Mapping[str, Any]:
    """Map common item identity to `Dataset.write_data()` keyword arguments.

    Monitoring items pass their concrete d3tools timestep unchanged, leaving filename
    anchoring to the destination's `time_signature`. Forecast items use issue time for
    canonical run-cube storage and retain valid-time, lead-time, and member identity as
    tags. Exploded forecast persistence must provide a custom mapping.

    Args:
        item: Open data item to map.

    Returns:
        Immutable mapping containing destination time and identity tags.

    Raises:
        TypeError: If `item` is not a `DataItem`.
        ConfigurationError: If a generic item has no unambiguous default dataset time.
    """
    if not isinstance(item, DataItem):
        raise TypeError("'item' must be a DataItem")
    identity = item.identity
    options: dict[str, Any] = dict(identity.qualifiers)
    if identity.product is not None:
        options["product"] = identity.product
    if len(identity.variables) == 1:
        variable = identity.variables[0]
        options["variable"] = variable
        aggregation = identity.aggregations.get(variable)
        if aggregation is not None:
            options["agg_method"] = aggregation
    if identity.partition is not None:
        options["partition"] = identity.partition
    options["publication_state"] = identity.publication_state.value
    if identity.temporal_frequency is not None:
        options["temporal_frequency"] = identity.temporal_frequency

    if isinstance(identity, MonitoringIdentity):
        options["time"] = identity.valid_time
    elif isinstance(identity, ForecastIdentity):
        options["time"] = identity.issue_time
        options["issue_time"] = identity.issue_time
        options["valid_start"] = identity.valid_time.start
        options["valid_end"] = identity.valid_time.end
        options["lead_seconds"] = int(identity.lead_time.total_seconds())
        if len(identity.ensemble.members) == 1:
            options["member"] = identity.ensemble.members[0]
    elif isinstance(identity.valid_time, TimeStep):
        options["time"] = identity.valid_time
    else:
        raise ConfigurationError("generic range identity requires a custom dataset mapping")

    return MappingProxyType(options)


def _persistence_report(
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


def _close_item(item: DataItem[Any]) -> Exception | None:
    """Close one item and return rather than raise a cleanup error."""
    try:
        item.close()
    except Exception as error:
        return error
    return None
