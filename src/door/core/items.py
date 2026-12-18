"""Data item identity and payload lifecycle models."""

import datetime as dt
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Generic, TypeVar

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange, TimeStep, find_unit_of_time

from ._values import freeze_mapping, normalize_names
from .errors import DataValidationError, RequestValidationError, ResultClosedError


class PublicationState(StrEnum):
    """Provider publication state carried by an available item."""

    FINAL = "final"
    PRELIMINARY = "preliminary"


class EnsembleKind(StrEnum):
    """Whether forecast data represents a deterministic or ensemble product."""

    DETERMINISTIC = "deterministic"
    ENSEMBLE = "ensemble"


@dataclass(frozen=True, slots=True, kw_only=True)
class EnsembleIdentity:
    """Identify forecast members contained in one payload.

    Attributes:
        kind: Deterministic or ensemble forecast classification.
        members: Member identifiers contained in the payload. Deterministic data uses
            the canonical single member ``"deterministic"``. An ensemble run cube may
            list all members, while an exploded item normally lists one.

    Raises:
        DataValidationError: If the kind is invalid or members are empty, duplicated,
            malformed, or inconsistent with deterministic data.
    """

    kind: EnsembleKind = EnsembleKind.DETERMINISTIC
    members: Sequence[str | int] = ("deterministic",)

    def __post_init__(self) -> None:
        """Validate member identity and store it as an immutable tuple."""
        if not isinstance(self.kind, EnsembleKind):
            raise DataValidationError("'kind' must be an EnsembleKind")
        if isinstance(self.members, (str, bytes)):
            raise DataValidationError("'members' must be a sequence")
        try:
            members = tuple(self.members)
        except TypeError as error:
            raise DataValidationError("'members' must be a sequence") from error
        if not members:
            raise DataValidationError("'members' cannot be empty")

        normalized: list[str | int] = []
        for member in members:
            if isinstance(member, bool) or not isinstance(member, (str, int)):
                raise DataValidationError(
                    "'members' must contain only non-empty strings or integers"
                )
            if isinstance(member, str):
                member = member.strip()
                if not member:
                    raise DataValidationError(
                        "'members' must contain only non-empty strings or integers"
                    )
            normalized.append(member)

        if len(set(normalized)) != len(normalized):
            raise DataValidationError("'members' cannot contain duplicates")
        if self.kind is EnsembleKind.DETERMINISTIC and normalized != ["deterministic"]:
            raise DataValidationError(
                "deterministic data must use the canonical 'deterministic' member"
            )
        object.__setattr__(self, "members", tuple(normalized))


@dataclass(frozen=True, slots=True, kw_only=True)
class DataIdentity:
    """Identify the meaning and uniqueness of a delivered payload.

    Attributes:
        source: Canonical provider adapter key.
        variables: One or more variables held coherently in the payload.
        valid_time: d3tools `TimeStep` or `TimeRange` for which the data is valid.
            Concrete timestep subclasses are preserved.
        publication_state: Provider publication state for the available data.
        temporal_frequency: Optional temporal frequency represented by the payload,
            normalized to a canonical d3tools unit code.
        aggregations: Variables mapped to one concrete temporal aggregation or an
            ordered tuple of concrete aggregations used for a combined payload.
        product: Optional source-defined dataset family or collection.
        bounds: Optional spatial extent covered by the payload.
        resolution: Optional output grid resolution identifier or numeric cell size.
        partition: Optional independent spatial partition identifier. Internal request
            chunks that are mosaicked before delivery do not belong here.
        qualifiers: Additional validated dimensions affecting identity or destination
            selection.

    Raises:
        DataValidationError: If required names, temporal or spatial types,
            publication state, temporal selectors, or qualifiers are invalid.

    Note:
        Time, bounds, variables, and qualifier containers are defensively copied.
    """

    source: str
    variables: Sequence[str]
    valid_time: TimeStep | TimeRange
    publication_state: PublicationState = PublicationState.FINAL
    temporal_frequency: str | None = None
    aggregations: Mapping[str, str | Sequence[str]] = field(default_factory=dict)
    product: str | None = None
    bounds: BoundingBox | None = None
    resolution: str | int | float | None = None
    partition: str | None = None
    qualifiers: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate identity fields and detach them from mutable caller values."""
        object.__setattr__(self, "source", _identity_name(self.source, "source"))
        object.__setattr__(
            self,
            "product",
            _identity_name(self.product, "product", allow_none=True),
        )
        object.__setattr__(
            self,
            "partition",
            _identity_name(self.partition, "partition", allow_none=True),
        )
        try:
            variables = normalize_names(self.variables, "variables")
        except RequestValidationError as error:
            raise DataValidationError(str(error)) from error
        object.__setattr__(self, "variables", variables)

        if not isinstance(self.valid_time, (TimeStep, TimeRange)):
            raise DataValidationError("'valid_time' must be a d3tools TimeStep or TimeRange")
        if self.valid_time.start > self.valid_time.end:
            raise DataValidationError("'valid_time' start must not be after its end")
        object.__setattr__(
            self,
            "valid_time",
            deepcopy(self.valid_time),
        )

        if not isinstance(self.publication_state, PublicationState):
            raise DataValidationError("'publication_state' must be a PublicationState")
        if self.temporal_frequency is not None and (
            not isinstance(self.temporal_frequency, str) or not self.temporal_frequency.strip()
        ):
            raise DataValidationError("'temporal_frequency' must be a non-empty string or None")
        if self.temporal_frequency is not None:
            try:
                temporal_frequency = find_unit_of_time(self.temporal_frequency)
            except (KeyError, TypeError, ValueError) as error:
                raise DataValidationError(
                    f"unsupported temporal frequency: {self.temporal_frequency!r}"
                ) from error
            if temporal_frequency == "w":
                raise DataValidationError(
                    "weekly temporal frequency is not supported by d3tools timestep generation"
                )
            object.__setattr__(self, "temporal_frequency", temporal_frequency)
        try:
            aggregations = freeze_mapping(self.aggregations, "aggregations")
        except RequestValidationError as error:
            raise DataValidationError(str(error)) from error
        normalized_aggregations = {}
        for variable, value in aggregations.items():
            methods = (value,) if isinstance(value, str) else value
            if isinstance(methods, (bytes, bytearray)):
                methods = ()
            try:
                methods = tuple(methods)
            except TypeError as error:
                raise DataValidationError(
                    "'aggregations' values must be strings or sequences of strings"
                ) from error
            if not methods or any(
                not isinstance(method, str) or not method.strip() for method in methods
            ):
                raise DataValidationError("'aggregations' values must contain non-empty strings")
            methods = tuple(method.strip() for method in methods)
            if len(set(methods)) != len(methods):
                raise DataValidationError("'aggregations' values cannot contain duplicates")
            normalized_aggregations[variable] = methods[0] if len(methods) == 1 else methods
        object.__setattr__(
            self,
            "aggregations",
            freeze_mapping(
                normalized_aggregations,
                "aggregations",
            ),
        )

        if self.bounds is not None:
            if not isinstance(self.bounds, BoundingBox):
                raise DataValidationError("'bounds' must be a d3tools BoundingBox or None")
            object.__setattr__(
                self,
                "bounds",
                BoundingBox(*self.bounds.bbox, datum=self.bounds.crs),
            )

        if isinstance(self.resolution, bool) or (
            self.resolution is not None and not isinstance(self.resolution, (str, int, float))
        ):
            raise DataValidationError("'resolution' must be a non-empty string, a number, or None")
        if isinstance(self.resolution, str):
            resolution = self.resolution.strip()
            if not resolution:
                raise DataValidationError(
                    "'resolution' must be a non-empty string, a number, or None"
                )
            object.__setattr__(self, "resolution", resolution)

        try:
            qualifiers = freeze_mapping(self.qualifiers, "qualifiers")
        except RequestValidationError as error:
            raise DataValidationError(str(error)) from error
        object.__setattr__(self, "qualifiers", qualifiers)


@dataclass(frozen=True, slots=True, kw_only=True)
class MonitoringIdentity(DataIdentity):
    """Identity for monitoring, observation, and reanalysis data.

    Raises:
        DataValidationError: If `valid_time` is not a concrete d3tools `TimeStep`.
    """

    def __post_init__(self) -> None:
        """Validate common fields and preserve a concrete destination timestep."""
        DataIdentity.__post_init__(self)
        if not isinstance(self.valid_time, TimeStep):
            raise DataValidationError("monitoring 'valid_time' must be a d3tools TimeStep")


@dataclass(frozen=True, slots=True, kw_only=True)
class ForecastIdentity(DataIdentity):
    """Identity for a forecast payload with explicit run and ensemble dimensions.

    Attributes:
        issue_time: Time at which the forecast run was issued.
        lead_time: Offset from issue time to the start of the valid period.
        ensemble: Deterministic or ensemble members contained in the payload.

    Raises:
        DataValidationError: If forecast-only fields have invalid types, lead time is
            negative, or issue time plus lead time differs from valid-period start.
    """

    issue_time: dt.datetime
    lead_time: dt.timedelta
    ensemble: EnsembleIdentity

    def __post_init__(self) -> None:
        """Validate common and forecast-specific identity fields."""
        DataIdentity.__post_init__(self)
        if not isinstance(self.issue_time, dt.datetime):
            raise DataValidationError("'issue_time' must be a datetime")
        if not isinstance(self.lead_time, dt.timedelta):
            raise DataValidationError("'lead_time' must be a timedelta")
        if self.lead_time < dt.timedelta(0):
            raise DataValidationError("'lead_time' cannot be negative")
        if self.issue_time + self.lead_time != self.valid_time.start:
            raise DataValidationError("'issue_time' plus 'lead_time' must equal valid-time start")
        if not isinstance(self.ensemble, EnsembleIdentity):
            raise DataValidationError("'ensemble' must be an EnsembleIdentity")


PayloadT = TypeVar("PayloadT")


class DataItem(Generic[PayloadT]):
    """Own one delivered payload and its identity for a bounded lifecycle.

    Args:
        identity: Identity describing the payload's meaning and uniqueness.
        payload: Decoded data object. ``None`` is not an available data item; expected
            absence is represented by a result event instead.
        metadata: Optional non-identifying provider details, quality summaries, and
            provenance. Nested containers are copied into immutable values.

    Raises:
        DataValidationError: If identity has the wrong type, payload is ``None``, or
            metadata is not a valid string-keyed mapping.

    Note:
        Closing an item calls its payload's ``close()`` method when one exists. Access
        to ``payload`` after closure raises `ResultClosedError`.
    """

    identity_type = DataIdentity

    def __init__(
        self,
        identity: DataIdentity,
        payload: PayloadT,
        metadata: Mapping[str, Any] | None = None,
    ) -> None:
        if not isinstance(identity, self.identity_type):
            raise DataValidationError(f"'identity' must be a {self.identity_type.__name__}")
        if payload is None:
            raise DataValidationError("'payload' cannot be None")
        try:
            frozen_metadata = freeze_mapping(
                {} if metadata is None else metadata,
                "metadata",
            )
        except RequestValidationError as error:
            raise DataValidationError(str(error)) from error

        self.identity = identity
        self._payload = payload
        self.metadata = frozen_metadata
        self._closed = False

    @property
    def payload(self) -> PayloadT:
        """Return the payload while the item remains open.

        Raises:
            ResultClosedError: If the item has already been closed.
        """
        if self._closed:
            raise ResultClosedError("data item is closed")
        return self._payload

    @property
    def closed(self) -> bool:
        """Return whether payload ownership has ended."""
        return self._closed

    def close(self) -> None:
        """Close the payload once and make further payload access invalid.

        The item becomes closed even if the payload's own ``close()`` method raises.
        Repeated calls after the first attempt do nothing.
        """
        if self._closed:
            return
        self._closed = True
        close = getattr(self._payload, "close", None)
        if callable(close):
            close()

    def __enter__(self) -> "DataItem[PayloadT]":
        """Return this open item for context-managed consumption.

        Raises:
            ResultClosedError: If the item was already closed.
        """
        if self._closed:
            raise ResultClosedError("data item is closed")
        return self

    def __exit__(self, exc_type, exc_value, traceback) -> None:
        """Close the payload when leaving a context."""
        self.close()


class MonitoringDataItem(DataItem[PayloadT]):
    """Data item requiring a monitoring identity."""

    identity_type = MonitoringIdentity


class ForecastDataItem(DataItem[PayloadT]):
    """Data item requiring an explicit forecast identity."""

    identity_type = ForecastIdentity


def _identity_name(
    value: object,
    name: str,
    *,
    allow_none: bool = False,
) -> str | None:
    """Validate and strip a required or optional identity name."""
    if value is None and allow_none:
        return None
    if not isinstance(value, str) or not value.strip():
        suffix = " or None" if allow_none else ""
        raise DataValidationError(f"'{name}' must be a non-empty string{suffix}")
    return value.strip()
