"""Static source capability models and request validation."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from .errors import (
    ConfigurationError,
    RequestValidationError,
    UnsupportedSelectionError,
)
from .items import PublicationState
from .request import DownloadRequest


class SupportStatus(StrEnum):
    """Maintenance and release status advertised for a source."""

    STABLE = "stable"
    EXPERIMENTAL = "experimental"
    LEGACY_ONLY = "legacy-only"
    RETIRED = "retired"


class TimeModel(StrEnum):
    """Temporal identity model supported by a source."""

    MONITORING = "monitoring"
    FORECAST = "forecast"


class CredentialMechanism(StrEnum):
    """Credential lookup mechanism supported by a source adapter."""

    NONE = "none"
    ENVIRONMENT = "environment"
    NETRC = "netrc"
    PROVIDER_NATIVE = "provider-native"


@dataclass(frozen=True, slots=True, kw_only=True)
class QualifierCapability:
    """Declare one identity qualifier accepted by a product.

    Attributes:
        name: Qualifier key used in requests and item identity.
        values: Optional finite set of static values. ``None`` means values are
            validated dynamically by the adapter or are not enumerable.
        required: Whether every request for the product must provide the qualifier.

    Raises:
        ConfigurationError: If the name is empty, finite values are empty, or finite
            values contain duplicates.
    """

    name: str
    values: Sequence[Any] | None = None
    required: bool = False

    def __post_init__(self) -> None:
        """Normalize the qualifier name and finite allowed values."""
        object.__setattr__(self, "name", _configuration_name(self.name, "name"))
        if not isinstance(self.required, bool):
            raise ConfigurationError("'required' must be a boolean")
        if self.values is None:
            return
        if isinstance(self.values, (str, bytes)):
            raise ConfigurationError("'values' must be a sequence or None")
        try:
            values = tuple(self.values)
        except TypeError as error:
            raise ConfigurationError("'values' must be a sequence or None") from error
        if not values:
            raise ConfigurationError("finite qualifier 'values' cannot be empty")
        if _contains_duplicates(values):
            raise ConfigurationError("qualifier 'values' cannot contain duplicates")
        object.__setattr__(self, "values", values)


@dataclass(frozen=True, slots=True, kw_only=True)
class TemporalCapabilities:
    """Declare temporal outputs supported by a product.

    Attributes:
        frequencies: Finite output frequencies the source can deliver.
        default_frequency: Frequency selected when a request omits one. ``None``
            requires an explicit selection when multiple frequencies are supported.
        aggregations: Variables mapped to supported temporal aggregation methods.
        coverage: Optional known static temporal coverage.

    Raises:
        ConfigurationError: If values are malformed or the default is unsupported.
    """

    frequencies: Sequence[str]
    default_frequency: str | None = None
    aggregations: Mapping[str, Sequence[str]] = field(default_factory=dict)
    coverage: TimeRange | None = None

    def __post_init__(self) -> None:
        """Normalize temporal capability values into immutable collections."""
        object.__setattr__(
            self,
            "frequencies",
            _configuration_names(self.frequencies, "frequencies", allow_empty=True),
        )
        if self.default_frequency is not None:
            default = _configuration_name(self.default_frequency, "default_frequency")
            if default not in self.frequencies:
                raise ConfigurationError(
                    "'default_frequency' must be one of the supported frequencies"
                )
            object.__setattr__(self, "default_frequency", default)
        if not isinstance(self.aggregations, Mapping):
            raise ConfigurationError("'aggregations' must be a mapping")
        aggregations = {}
        for variable, methods in self.aggregations.items():
            variable = _configuration_name(variable, "aggregation variable")
            aggregations[variable] = _configuration_names(
                methods,
                f"aggregations.{variable}",
            )
        object.__setattr__(self, "aggregations", MappingProxyType(aggregations))
        if self.coverage is not None:
            if not isinstance(self.coverage, TimeRange):
                raise ConfigurationError(
                    "'coverage' must be a d3tools TimeRange or None"
                )
            if self.coverage.start > self.coverage.end:
                raise ConfigurationError("'coverage' start must not be after its end")
            object.__setattr__(
                self,
                "coverage",
                TimeRange(self.coverage.start, self.coverage.end),
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class SpatialCapabilities:
    """Declare spatial coverage and output selection supported by a product.

    Attributes:
        coverage: Optional known static spatial extent.
        coordinate_reference_systems: CRS identifiers exposed by the product.
        resolutions: Resolution identifiers or numeric cell sizes.
        supports_subset: Whether request bounds may select a spatial subset.

    Raises:
        ConfigurationError: If values have invalid types or duplicate names.
    """

    coverage: BoundingBox | None = None
    coordinate_reference_systems: Sequence[str] = ()
    resolutions: Sequence[str | int | float] = ()
    supports_subset: bool = False

    def __post_init__(self) -> None:
        """Validate and defensively copy spatial capability values."""
        if self.coverage is not None:
            if not isinstance(self.coverage, BoundingBox):
                raise ConfigurationError(
                    "'coverage' must be a d3tools BoundingBox or None"
                )
            object.__setattr__(
                self,
                "coverage",
                BoundingBox(*self.coverage.bbox, datum=self.coverage.crs),
            )
        object.__setattr__(
            self,
            "coordinate_reference_systems",
            _configuration_names(
                self.coordinate_reference_systems,
                "coordinate_reference_systems",
                allow_empty=True,
            ),
        )
        object.__setattr__(
            self,
            "resolutions",
            _configuration_resolutions(self.resolutions),
        )
        if not isinstance(self.supports_subset, bool):
            raise ConfigurationError("'supports_subset' must be a boolean")


@dataclass(frozen=True, slots=True, kw_only=True)
class ProductCapabilities:
    """Describe static selection and delivery capabilities for one product.

    Attributes:
        name: Source-defined product or collection name. ``None`` means the source
            has no meaningful public product dimension.
        variables: Variables available for direct selection.
        temporal: Supported temporal outputs and aggregations.
        spatial: Spatial coverage and selection capabilities.
        default: Whether an omitted request product selects this product.
        qualifiers: Additional source-specific identity dimensions.
        publication_states: Publication states the product may yield.
        supports_ensemble: Whether forecast items may contain ensemble members.

    Raises:
        ConfigurationError: If required values have invalid types or duplicates.
    """

    name: str | None
    variables: Sequence[str]
    temporal: TemporalCapabilities
    spatial: SpatialCapabilities = field(default_factory=SpatialCapabilities)
    default: bool = False
    qualifiers: Sequence[QualifierCapability] = ()
    publication_states: Sequence[PublicationState] = (PublicationState.FINAL,)
    supports_ensemble: bool = False

    def __post_init__(self) -> None:
        """Validate and defensively copy product capability metadata."""
        if self.name is not None:
            object.__setattr__(self, "name", _configuration_name(self.name, "name"))
        object.__setattr__(
            self,
            "variables",
            _configuration_names(self.variables, "variables"),
        )
        if not isinstance(self.temporal, TemporalCapabilities):
            raise ConfigurationError("'temporal' must be TemporalCapabilities")
        if not isinstance(self.spatial, SpatialCapabilities):
            raise ConfigurationError("'spatial' must be SpatialCapabilities")
        if not isinstance(self.default, bool):
            raise ConfigurationError("'default' must be a boolean")
        object.__setattr__(
            self,
            "qualifiers",
            _unique_typed_values(
                self.qualifiers,
                QualifierCapability,
                "qualifiers",
                key=lambda value: value.name,
                allow_empty=True,
            ),
        )
        if not isinstance(self.supports_ensemble, bool):
            raise ConfigurationError("'supports_ensemble' must be a boolean")
        object.__setattr__(
            self,
            "publication_states",
            _unique_typed_values(
                self.publication_states,
                PublicationState,
                "publication_states",
                key=lambda value: value.value,
            ),
        )

    def validate_request(self, request: DownloadRequest) -> None:
        """Validate product-level, temporal, and spatial selectors.

        Args:
            request: Request already selected for this product.

        Raises:
            RequestValidationError: If variables, qualifiers, or required temporal
                selection are invalid.
            UnsupportedSelectionError: If frequency or aggregation is unsupported.
        """
        unknown_variables = set(request.variables).difference(self.variables)
        if unknown_variables:
            names = ", ".join(sorted(unknown_variables))
            raise RequestValidationError(f"unsupported variables: {names}")

        qualifier_specs = {value.name: value for value in self.qualifiers}
        unknown_qualifiers = set(request.qualifiers).difference(qualifier_specs)
        if unknown_qualifiers:
            names = ", ".join(sorted(unknown_qualifiers))
            raise RequestValidationError(f"unsupported qualifiers: {names}")
        missing_qualifiers = {
            name
            for name, value in qualifier_specs.items()
            if value.required and name not in request.qualifiers
        }
        if missing_qualifiers:
            names = ", ".join(sorted(missing_qualifiers))
            raise RequestValidationError(f"missing required qualifiers: {names}")
        for name, value in request.qualifiers.items():
            allowed = qualifier_specs[name].values
            if allowed is not None and value not in allowed:
                raise RequestValidationError(
                    f"unsupported value for qualifier '{name}': {value!r}"
                )

        frequency = request.temporal_frequency or self.temporal.default_frequency
        if frequency is None and len(self.temporal.frequencies) > 1:
            raise RequestValidationError("temporal frequency must be selected")
        if frequency is not None and frequency not in self.temporal.frequencies:
            raise UnsupportedSelectionError(
                f"unsupported temporal frequency: {frequency}"
            )
        for variable, method in request.aggregations.items():
            if variable not in request.variables:
                raise RequestValidationError(
                    f"aggregation variable '{variable}' is not requested"
                )
            if method not in self.temporal.aggregations.get(variable, ()):
                raise UnsupportedSelectionError(
                    f"unsupported aggregation for '{variable}': {method}"
                )


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceCapabilities:
    """Describe a source without importing or contacting its provider.

    Attributes:
        source: Canonical public source key.
        status: Maintenance and release status.
        time_models: Monitoring and/or forecast identity models.
        products: Static product capability records.
        aliases: Case-insensitive public compatibility aliases.
        credential_mechanisms: Supported credential lookup mechanisms.
        optional_dependency_group: Installation extra required by the adapter, if any.

    Raises:
        ConfigurationError: If required collections are empty, identifiers are
            duplicated, more than one product is default, or enum values are invalid.
    """

    source: str
    status: SupportStatus
    time_models: Sequence[TimeModel]
    products: Sequence[ProductCapabilities]
    aliases: Sequence[str] = ()
    credential_mechanisms: Sequence[CredentialMechanism] = (
        CredentialMechanism.NONE,
    )
    optional_dependency_group: str | None = None

    def __post_init__(self) -> None:
        """Validate and normalize static source metadata."""
        object.__setattr__(self, "source", _configuration_name(self.source, "source"))
        if not isinstance(self.status, SupportStatus):
            raise ConfigurationError("'status' must be a SupportStatus")
        object.__setattr__(
            self,
            "time_models",
            _unique_typed_values(
                self.time_models,
                TimeModel,
                "time_models",
                key=lambda value: value.value,
            ),
        )
        products = _unique_typed_values(
            self.products,
            ProductCapabilities,
            "products",
            key=lambda value: None if value.name is None else value.name.casefold(),
        )
        if sum(product.default for product in products) > 1:
            raise ConfigurationError("only one product may be the default")
        object.__setattr__(self, "products", products)

        aliases = _configuration_names(self.aliases, "aliases", allow_empty=True)
        source_names = [self.source.casefold(), *(alias.casefold() for alias in aliases)]
        if len(set(source_names)) != len(source_names):
            raise ConfigurationError("source and aliases must be unique")
        object.__setattr__(self, "aliases", aliases)

        object.__setattr__(
            self,
            "credential_mechanisms",
            _unique_typed_values(
                self.credential_mechanisms,
                CredentialMechanism,
                "credential_mechanisms",
                key=lambda value: value.value,
            ),
        )
        if self.optional_dependency_group is not None:
            object.__setattr__(
                self,
                "optional_dependency_group",
                _configuration_name(
                    self.optional_dependency_group,
                    "optional_dependency_group",
                ),
            )

    def validate_request(self, request: DownloadRequest) -> ProductCapabilities:
        """Validate a request using only static source metadata.

        Args:
            request: Provider-independent request to validate.

        Returns:
            The selected product capability record.

        Raises:
            RequestValidationError: If the product, variables, or qualifiers are
                unsupported or ambiguous.
            UnsupportedSelectionError: If temporal or spatial selectors are
                unsupported.
        """
        if not isinstance(request, DownloadRequest):
            raise RequestValidationError("'request' must be a DownloadRequest")
        if request.product is None:
            defaults = [product for product in self.products if product.default]
            if not defaults:
                raise RequestValidationError(
                    f"source '{self.source}' requires an explicit product"
                )
            product = defaults[0]
        else:
            matches = [
                product
                for product in self.products
                if product.name is not None
                and product.name.casefold() == request.product.casefold()
            ]
            if not matches:
                raise RequestValidationError(
                    f"unsupported product for '{self.source}': {request.product}"
                )
            product = matches[0]

        product.validate_request(request)
        return product

    def resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        """Validate a request and materialize source-defined selector defaults.

        Args:
            request: Provider-bound request to validate and resolve.

        Returns:
            The original request when no defaults are needed, otherwise a new request
            containing the selected product's default temporal frequency.

        Raises:
            RequestValidationError: If product, variable, qualifier, or required
                temporal selection is invalid.
            UnsupportedSelectionError: If temporal or spatial selectors are
                unsupported.
        """
        product = self.validate_request(request)
        if (
            request.temporal_frequency is None
            and product.temporal.default_frequency is not None
        ):
            return replace(
                request,
                temporal_frequency=product.temporal.default_frequency,
            )
        return request


def _configuration_name(value: object, name: str) -> str:
    """Validate and strip one required configuration name."""
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"'{name}' must be a non-empty string")
    return value.strip()


def _configuration_names(
    values: object,
    name: str,
    *,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    """Normalize a sequence of unique configuration names."""
    if isinstance(values, (str, bytes)):
        raise ConfigurationError(f"'{name}' must be a sequence of strings")
    try:
        names = tuple(_configuration_name(value, name) for value in values)
    except TypeError as error:
        raise ConfigurationError(
            f"'{name}' must be a sequence of strings"
        ) from error
    if not names and not allow_empty:
        raise ConfigurationError(f"'{name}' cannot be empty")
    if len({value.casefold() for value in names}) != len(names):
        raise ConfigurationError(f"'{name}' cannot contain duplicates")
    return names


def _unique_typed_values(
    values: object,
    expected_type: type,
    name: str,
    *,
    key: Any,
    allow_empty: bool = False,
) -> tuple[Any, ...]:
    """Validate a non-string sequence by type and a caller-provided unique key."""
    if isinstance(values, (str, bytes)):
        raise ConfigurationError(f"'{name}' must be a sequence")
    try:
        normalized = tuple(values)
    except TypeError as error:
        raise ConfigurationError(f"'{name}' must be a sequence") from error
    if not normalized and not allow_empty:
        raise ConfigurationError(f"'{name}' cannot be empty")
    if any(not isinstance(value, expected_type) for value in normalized):
        raise ConfigurationError(
            f"'{name}' must contain only {expected_type.__name__} values"
        )
    keys = [key(value) for value in normalized]
    if len(set(keys)) != len(keys):
        raise ConfigurationError(f"'{name}' cannot contain duplicates")
    return normalized


def _configuration_resolutions(values: object) -> tuple[str | int | float, ...]:
    """Normalize unique static resolution identifiers."""
    if isinstance(values, (str, bytes)):
        raise ConfigurationError("'resolutions' must be a sequence")
    try:
        resolutions = tuple(values)
    except TypeError as error:
        raise ConfigurationError("'resolutions' must be a sequence") from error
    if any(
        isinstance(value, bool) or not isinstance(value, (str, int, float))
        for value in resolutions
    ):
        raise ConfigurationError(
            "'resolutions' must contain only strings or numeric values"
        )
    if _contains_duplicates(resolutions):
        raise ConfigurationError("'resolutions' cannot contain duplicates")
    return resolutions


def _contains_duplicates(values: Sequence[Any]) -> bool:
    """Return whether equality reveals duplicate values, including unhashable ones."""
    return any(
        value == previous
        for index, value in enumerate(values)
        for previous in values[:index]
    )
