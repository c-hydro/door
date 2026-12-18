"""Immutable request model for provider-independent data retrieval."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange, TimeStep, find_unit_of_time

from ._values import freeze_mapping, normalize_names
from .errors import RequestValidationError
from .representation import DataRepresentation


@dataclass(frozen=True, slots=True)
class DownloadRequest:
    """Select desired outputs independently of provider request cardinality.

    A request may cover a complete time range and produce multiple temporal or
    spatial items. The source decides how many provider calls and source periods are
    needed to construct those outputs.

    Attributes:
        variables: One or more requested variable names.
        time: Desired output range expressed with the public d3tools time model.
        bounds: Required requested spatial extent.
        resolution: Optional output grid resolution identifier or numeric cell size.
        product: Optional source-defined dataset family or collection.
        temporal_frequency: Optional output frequency accepted by d3tools and stored
            as its canonical unit code, such as ``"d"`` or ``"t"``.
        aggregations: Variables mapped to one or more explicitly requested temporal
            aggregation methods. A source may reuse one provider retrieval to produce
            every selected method. Sources with fixed temporal semantics need not
            expose a choice.
        representation: Whether concrete outputs are yielded separately or grouped
            into one dataset for each logical timestep or issue.
        qualifiers: Source-specific identity dimensions such as processing version or
            daily disaggregation input.
        options: Operational controls that do not form output identity.

    Raises:
        RequestValidationError: If required names, temporal or spatial selectors,
            mappings, or the requested range are invalid.

    Note:
        Mutable inputs and public d3tools value objects are defensively copied.
    """

    variables: Sequence[str]
    time: TimeRange
    bounds: BoundingBox
    resolution: str | int | float | None = None
    product: str | None = None
    temporal_frequency: str | None = None
    aggregations: Mapping[str, str | Sequence[str]] = field(default_factory=dict)
    representation: DataRepresentation | str = DataRepresentation.SEPARATE
    qualifiers: Mapping[str, Any] = field(default_factory=dict)
    options: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Validate the selection and detach it from caller-owned values."""
        object.__setattr__(
            self,
            "product",
            _optional_name(self.product, "product", allow_none=True),
        )
        object.__setattr__(
            self,
            "variables",
            normalize_names(self.variables, "variables"),
        )

        if not isinstance(self.time, TimeRange):
            raise RequestValidationError("'time' must be a d3tools TimeRange")
        if self.time.start > self.time.end:
            raise RequestValidationError("'time' start must not be after its end")
        object.__setattr__(self, "time", TimeRange(self.time.start, self.time.end))

        if not isinstance(self.bounds, BoundingBox):
            raise RequestValidationError("'bounds' must be a d3tools BoundingBox")
        object.__setattr__(
            self,
            "bounds",
            BoundingBox(*self.bounds.bbox, datum=self.bounds.crs),
        )
        object.__setattr__(self, "resolution", _optional_resolution(self.resolution))
        try:
            representation = DataRepresentation(self.representation)
        except (TypeError, ValueError) as error:
            raise RequestValidationError(
                f"unsupported data representation: {self.representation!r}"
            ) from error
        object.__setattr__(self, "representation", representation)

        object.__setattr__(
            self,
            "temporal_frequency",
            _optional_time_unit(self.temporal_frequency),
        )
        aggregations = freeze_mapping(self.aggregations, "aggregations")
        normalized_aggregations = {
            variable: _aggregation_methods(methods, variable)
            for variable, methods in aggregations.items()
        }
        object.__setattr__(
            self,
            "aggregations",
            freeze_mapping(
                normalized_aggregations,
                "aggregations",
            ),
        )
        object.__setattr__(
            self,
            "qualifiers",
            freeze_mapping(self.qualifiers, "qualifiers"),
        )
        object.__setattr__(self, "options", freeze_mapping(self.options, "options"))

    @property
    def timesteps(self) -> tuple[TimeStep, ...]:
        """Return aligned output timesteps for the resolved temporal frequency.

        Returns:
            Whole d3tools timesteps intersecting `time`, aligned to their natural
            calendar or fixed-frequency boundaries.

        Raises:
            RequestValidationError: If no temporal frequency has been selected or
                resolved.
        """
        if self.temporal_frequency is None:
            raise RequestValidationError(
                "'temporal_frequency' must be resolved before generating timesteps"
            )
        return tuple(self.time.get_timesteps(self.temporal_frequency))


def _optional_name(
    value: object,
    name: str,
    *,
    allow_none: bool,
) -> str | None:
    """Validate and strip a required or optional public name."""
    if value is None and allow_none:
        return None
    if not isinstance(value, str) or not value.strip():
        suffix = " or None" if allow_none else ""
        raise RequestValidationError(f"'{name}' must be a non-empty string{suffix}")
    return value.strip()


def _optional_time_unit(value: object) -> str | None:
    """Normalize an optional d3tools temporal-frequency selector."""
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise RequestValidationError("'temporal_frequency' must be a non-empty string or None")
    try:
        unit = find_unit_of_time(value)
    except (KeyError, TypeError, ValueError) as error:
        raise RequestValidationError(f"unsupported temporal frequency: {value!r}") from error
    if unit == "w":
        raise RequestValidationError(
            "weekly temporal frequency is not supported by d3tools timestep generation"
        )
    return unit


def _optional_resolution(value: object) -> str | int | float | None:
    """Normalize an optional spatial-resolution selector."""
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise RequestValidationError("'resolution' must be a non-empty string, a number, or None")
    if isinstance(value, str):
        value = value.strip()
        if not value:
            raise RequestValidationError(
                "'resolution' must be a non-empty string, a number, or None"
            )
    return value


def _aggregation_methods(value: object, variable: str) -> tuple[str, ...]:
    """Normalize one variable's aggregation selection to unique method names."""
    values = (value,) if isinstance(value, str) else value
    if isinstance(values, (bytes, bytearray)):
        values = ()
    try:
        methods = tuple(values)
    except TypeError as error:
        raise RequestValidationError(
            f"'aggregations.{variable}' must be a string or sequence of strings"
        ) from error
    if not methods or any(not isinstance(method, str) or not method.strip() for method in methods):
        raise RequestValidationError(f"'aggregations.{variable}' must contain non-empty strings")
    normalized = tuple(method.strip() for method in methods)
    if len(set(normalized)) != len(normalized):
        raise RequestValidationError(f"'aggregations.{variable}' cannot contain duplicates")
    return normalized
