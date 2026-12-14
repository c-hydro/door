"""Immutable request model for provider-independent data retrieval."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from ._values import freeze_mapping, normalize_names
from .errors import RequestValidationError


@dataclass(frozen=True, slots=True)
class DownloadRequest:
    """Select desired outputs independently of provider request cardinality.

    A request may cover a complete time range and produce multiple temporal or
    spatial items. The source decides how many provider calls and source periods are
    needed to construct those outputs.

    Attributes:
        variables: One or more requested variable names.
        time: Desired output range expressed with the public d3tools time model.
        product: Optional source-defined dataset family or collection.
        bounds: Optional requested spatial extent.
        temporal_frequency: Optional output frequency such as ``"daily"`` or
            ``"dekadal"``.
        aggregations: Variables mapped to explicitly requested temporal aggregation
            methods. Sources with fixed temporal semantics need not expose a choice.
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
    product: str | None = None
    bounds: BoundingBox | None = None
    temporal_frequency: str | None = None
    aggregations: Mapping[str, str] = field(default_factory=dict)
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

        object.__setattr__(
            self,
            "temporal_frequency",
            _optional_name(
                self.temporal_frequency,
                "temporal_frequency",
                allow_none=True,
            ),
        )
        aggregations = freeze_mapping(self.aggregations, "aggregations")
        if any(
            not isinstance(method, str) or not method.strip()
            for method in aggregations.values()
        ):
            raise RequestValidationError(
                "'aggregations' values must be non-empty strings"
            )
        object.__setattr__(
            self,
            "aggregations",
            freeze_mapping(
                {key: method.strip() for key, method in aggregations.items()},
                "aggregations",
            ),
        )
        object.__setattr__(
            self,
            "qualifiers",
            freeze_mapping(self.qualifiers, "qualifiers"),
        )
        object.__setattr__(self, "options", freeze_mapping(self.options, "options"))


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
        raise RequestValidationError(
            f"'{name}' must be a non-empty string{suffix}"
        )
    return value.strip()
