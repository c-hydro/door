"""Immutable request models for provider-independent data retrieval."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from ._values import freeze_mapping, normalize_names
from .errors import RequestValidationError


@dataclass(frozen=True, slots=True)
class DeliveryRepresentation:
    """Describe the requested form of delivered data.

    Attributes:
        name: Source capability name for the representation. ``"native"`` requests
            decoded data without a semantic temporal reduction.
        temporal_frequency: Optional output frequency such as ``"daily"`` or
            ``"dekadal"``.
        reductions: Variable names mapped to reduction methods such as ``"sum"``
            or ``"mean"``. Source capabilities determine which combinations are
            supported.
        partitioning: Optional source capability name for independently returned
            spatial partitions. Provider request chunks that are mosaicked before an
            item is yielded are not represented here.

    Raises:
        RequestValidationError: If a name, frequency, partitioning value, variable,
            or reduction method is empty or has an invalid type.
    """

    name: str = "native"
    temporal_frequency: str | None = None
    reductions: Mapping[str, str] = field(default_factory=dict)
    partitioning: str | None = None

    def __post_init__(self) -> None:
        """Validate and defensively copy representation values."""
        object.__setattr__(self, "name", _optional_name(self.name, "name", False))
        object.__setattr__(
            self,
            "temporal_frequency",
            _optional_name(self.temporal_frequency, "temporal_frequency", True),
        )
        object.__setattr__(
            self,
            "partitioning",
            _optional_name(self.partitioning, "partitioning", True),
        )

        reductions = freeze_mapping(self.reductions, "reductions")
        if any(not isinstance(method, str) or not method.strip() for method in reductions.values()):
            raise RequestValidationError(
                "'reductions' values must be non-empty strings"
            )
        normalized_reductions = {
            key: method.strip() for key, method in reductions.items()
        }
        object.__setattr__(
            self,
            "reductions",
            freeze_mapping(normalized_reductions, "reductions"),
        )


@dataclass(frozen=True, slots=True)
class DownloadRequest:
    """Select desired outputs independently of provider request cardinality.

    A request may cover a complete time range and produce multiple temporal or
    spatial items. The source adapter decides how many provider calls are needed and
    may retrieve additional input periods to construct the requested outputs.

    Attributes:
        source: Registered source key or alias.
        product: Optional source-defined dataset family or collection.
        variables: One or more requested variable names.
        time: Desired output range expressed with the public d3tools time model.
        bounds: Optional requested spatial extent. The request stores a defensive
            copy, including its coordinate reference system.
        representation: Requested delivery representation.
        qualifiers: Identity-affecting source dimensions such as resolution,
            processing version, consolidation level, or t-value.
        options: Source-specific operational options that do not form output
            identity. Nested containers are defensively copied into immutable values.

    Raises:
        RequestValidationError: If required names are empty or duplicated, the time
            range or bounds use unsupported types, the range is reversed, or mapping
            keys are invalid.

    Note:
        The request stores defensive copies of the d3tools time range and bounding
        box. Later mutation of caller-owned objects does not change the selection.
    """

    source: str
    variables: Sequence[str]
    time: TimeRange
    product: str | None = None
    bounds: BoundingBox | None = None
    representation: DeliveryRepresentation = field(
        default_factory=DeliveryRepresentation
    )
    qualifiers: Mapping[str, Any] = field(default_factory=dict)
    options: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate the selection and detach it from caller-owned mutable values."""
        object.__setattr__(self, "source", _optional_name(self.source, "source", False))
        object.__setattr__(
            self, "product", _optional_name(self.product, "product", True)
        )
        object.__setattr__(
            self, "variables", normalize_names(self.variables, "variables")
        )

        if not isinstance(self.time, TimeRange):
            raise RequestValidationError("'time' must be a d3tools TimeRange")
        if self.time.start > self.time.end:
            raise RequestValidationError("'time' start must not be after its end")
        object.__setattr__(self, "time", TimeRange(self.time.start, self.time.end))

        if self.bounds is not None:
            if not isinstance(self.bounds, BoundingBox):
                raise RequestValidationError(
                    "'bounds' must be a d3tools BoundingBox or None"
                )
            object.__setattr__(
                self,
                "bounds",
                BoundingBox(*self.bounds.bbox, datum=self.bounds.crs),
            )

        if not isinstance(self.representation, DeliveryRepresentation):
            raise RequestValidationError(
                "'representation' must be a DeliveryRepresentation"
            )
        object.__setattr__(
            self, "qualifiers", freeze_mapping(self.qualifiers, "qualifiers")
        )
        object.__setattr__(self, "options", freeze_mapping(self.options, "options"))


def _optional_name(value: object, name: str, allow_none: bool) -> str | None:
    """Validate and strip a required or optional public name."""
    if value is None and allow_none:
        return None
    if not isinstance(value, str) or not value.strip():
        suffix = " or None" if allow_none else ""
        raise RequestValidationError(
            f"'{name}' must be a non-empty string{suffix}"
        )
    return value.strip()
