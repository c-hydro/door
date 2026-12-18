"""Static source capability models and request validation."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import find_unit_of_time

from ._values import freeze_value
from .errors import (
    ConfigurationError,
    RequestValidationError,
    UnsupportedSelectionError,
)
from .items import PublicationState
from .representation import DataRepresentation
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
class OptionCapability:
    """Declare one operational option accepted by a source.

    Attributes:
        name: Option key used in `DownloadRequest.options`.
        value_type: Accepted runtime type or non-empty tuple of accepted types.
        default: Value materialized before provider code receives the request.

    Raises:
        ConfigurationError: If the name or accepted types are invalid, or the default
            does not have an accepted type.
    """

    name: str
    value_type: type | tuple[type, ...]
    default: Any

    def __post_init__(self) -> None:
        """Validate the option declaration and freeze its default value."""
        object.__setattr__(self, "name", _configuration_name(self.name, "name"))
        value_types = self.value_type if isinstance(self.value_type, tuple) else (self.value_type,)
        if not value_types or any(not isinstance(value, type) for value in value_types):
            raise ConfigurationError("'value_type' must be a type or non-empty tuple of types")
        if len(set(value_types)) != len(value_types):
            raise ConfigurationError("'value_type' cannot contain duplicates")
        if not isinstance(self.default, value_types):
            raise ConfigurationError(f"default for option '{self.name}' must have an accepted type")
        object.__setattr__(self, "value_type", value_types)
        try:
            default = freeze_value(self.default, self.name)
        except RequestValidationError as error:
            raise ConfigurationError(str(error)) from error
        object.__setattr__(self, "default", default)


@dataclass(frozen=True, slots=True, kw_only=True)
class TemporalCapabilities:
    """Declare temporal outputs supported by a product.

    Attributes:
        frequencies: Finite output frequencies the source can deliver. Accepted
            d3tools aliases are stored as canonical single-character unit codes.
        default_frequency: Frequency selected when a request omits one. Accepted
            aliases are canonicalized; ``None`` requires an explicit selection when
            multiple frequencies are supported.
        aggregations: Variables mapped to supported temporal aggregation methods.
        default_aggregations: Variables mapped to the aggregation method selected when
            a request omits one.

    Raises:
        ConfigurationError: If values are malformed or the default is unsupported.
    """

    frequencies: Sequence[str]
    default_frequency: str | None = None
    aggregations: Mapping[str, Sequence[str]] = field(default_factory=dict)
    default_aggregations: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        """Normalize temporal capability values into immutable collections."""
        frequency_names = _configuration_names(
            self.frequencies,
            "frequencies",
            allow_empty=True,
        )
        try:
            frequencies = tuple(find_unit_of_time(value) for value in frequency_names)
        except (KeyError, TypeError, ValueError) as error:
            raise ConfigurationError(f"invalid temporal frequency: {error}") from error
        if "w" in frequencies:
            raise ConfigurationError(
                "weekly frequency is not supported by d3tools timestep generation"
            )
        if len(set(frequencies)) != len(frequencies):
            raise ConfigurationError("'frequencies' cannot contain equivalent time-unit aliases")
        object.__setattr__(self, "frequencies", frequencies)
        if self.default_frequency is not None:
            configured_default = _configuration_name(
                self.default_frequency,
                "default_frequency",
            )
            try:
                default = find_unit_of_time(configured_default)
            except (KeyError, TypeError, ValueError) as error:
                raise ConfigurationError(f"invalid default temporal frequency: {error}") from error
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
        if not isinstance(self.default_aggregations, Mapping):
            raise ConfigurationError("'default_aggregations' must be a mapping")
        default_aggregations = {}
        for variable, method in self.default_aggregations.items():
            variable = _configuration_name(variable, "default aggregation variable")
            method = _configuration_name(
                method,
                f"default_aggregations.{variable}",
            )
            if method not in aggregations.get(variable, ()):
                raise ConfigurationError(f"default aggregation for '{variable}' must be supported")
            default_aggregations[variable] = method
        object.__setattr__(
            self,
            "default_aggregations",
            MappingProxyType(default_aggregations),
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class SpatialCapabilities:
    """Declare spatial coverage and output selection supported by a product.

    Attributes:
        coverage: Optional known static spatial extent.
        coordinate_reference_systems: CRS identifiers exposed by the product.
        resolutions: Resolution identifiers or numeric cell sizes.
        default_resolution: Resolution selected when a request omits one.

    Raises:
        ConfigurationError: If values have invalid types or duplicate names.
    """

    coverage: BoundingBox | None = None
    coordinate_reference_systems: Sequence[str] = ()
    resolutions: Sequence[str | int | float] = ()
    default_resolution: str | int | float | None = None

    def __post_init__(self) -> None:
        """Validate and defensively copy spatial capability values."""
        if self.coverage is not None:
            if not isinstance(self.coverage, BoundingBox):
                raise ConfigurationError("'coverage' must be a d3tools BoundingBox or None")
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
        if self.default_resolution is not None and self.default_resolution not in self.resolutions:
            raise ConfigurationError("'default_resolution' must be one of 'resolutions'")


@dataclass(frozen=True, slots=True, kw_only=True)
class ProductCapabilities:
    """Describe static selection and delivery capabilities for one product.

    Attributes:
        name: Source-defined product or collection name. ``None`` means the source
            has no meaningful public product dimension.
        variables: Variables available for direct selection.
        temporal: Supported temporal outputs and aggregations.
        spatial: Spatial coverage and selection capabilities.
        representations: Result representations supported by this product.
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
    representations: Sequence[DataRepresentation] = (DataRepresentation.SEPARATE,)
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
        object.__setattr__(
            self,
            "representations",
            _unique_typed_values(
                self.representations,
                DataRepresentation,
                "representations",
                key=lambda value: value.value,
            ),
        )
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
        if request.representation not in self.representations:
            raise UnsupportedSelectionError(
                f"unsupported data representation: {request.representation.value}"
            )

        if request.resolution is not None:
            if not self.spatial.resolutions:
                raise UnsupportedSelectionError(
                    f"resolution is not selectable for product {self.name!r}"
                )
            if request.resolution not in self.spatial.resolutions:
                raise UnsupportedSelectionError(
                    f"unsupported spatial resolution: {request.resolution!r}"
                )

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
                raise RequestValidationError(f"unsupported value for qualifier '{name}': {value!r}")

        frequency = request.temporal_frequency or self.temporal.default_frequency
        if frequency is None and len(self.temporal.frequencies) > 1:
            raise RequestValidationError("temporal frequency must be selected")
        if frequency is not None and frequency not in self.temporal.frequencies:
            raise UnsupportedSelectionError(f"unsupported temporal frequency: {frequency}")
        for variable, methods in request.aggregations.items():
            if variable not in request.variables:
                raise RequestValidationError(f"aggregation variable '{variable}' is not requested")
            supported = self.temporal.aggregations.get(variable, ())
            for method in methods:
                if method not in supported:
                    raise UnsupportedSelectionError(
                        f"unsupported aggregation for '{variable}': {method}"
                    )


@dataclass(frozen=True, slots=True, kw_only=True)
class SourceCapabilities:
    """Describe a source without importing or contacting its provider.

    Attributes:
        source: Canonical public source key.
        status: Maintenance and release status.
        time_model: Monitoring or forecast identity model.
        products: Static product capability records.
        options: Operational options accepted by this source.
        aliases: Case-insensitive public compatibility aliases.
        credential_mechanisms: Supported credential lookup mechanisms.
        optional_dependency_group: Installation extra required by the adapter, if any.

    Raises:
        ConfigurationError: If required collections are empty, identifiers are
            duplicated, more than one product is default, or enum values are invalid.
    """

    source: str
    status: SupportStatus
    time_model: TimeModel
    products: Sequence[ProductCapabilities]
    options: Sequence[OptionCapability] = ()
    aliases: Sequence[str] = ()
    credential_mechanisms: Sequence[CredentialMechanism] = (CredentialMechanism.NONE,)
    optional_dependency_group: str | None = None

    def __post_init__(self) -> None:
        """Validate and normalize static source metadata."""
        object.__setattr__(self, "source", _configuration_name(self.source, "source"))
        if not isinstance(self.status, SupportStatus):
            raise ConfigurationError("'status' must be a SupportStatus")
        if not isinstance(self.time_model, TimeModel):
            raise ConfigurationError("'time_model' must be a TimeModel")
        products = _unique_typed_values(
            self.products,
            ProductCapabilities,
            "products",
            key=lambda value: None if value.name is None else value.name.casefold(),
        )
        if sum(product.default for product in products) > 1:
            raise ConfigurationError("only one product may be the default")
        object.__setattr__(self, "products", products)
        object.__setattr__(
            self,
            "options",
            _unique_typed_values(
                self.options,
                OptionCapability,
                "options",
                key=lambda value: value.name,
                allow_empty=True,
            ),
        )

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
            RequestValidationError: If the product, variables, qualifiers, or options
                are unsupported, ambiguous, or incorrectly typed.
            UnsupportedSelectionError: If temporal or spatial selectors are
                unsupported.
        """
        if not isinstance(request, DownloadRequest):
            raise RequestValidationError("'request' must be a DownloadRequest")
        option_specs = {option.name: option for option in self.options}
        unknown_options = set(request.options).difference(option_specs)
        if unknown_options:
            names = ", ".join(sorted(unknown_options))
            raise RequestValidationError(f"unsupported options: {names}")
        for name, value in request.options.items():
            if not isinstance(value, option_specs[name].value_type):
                expected = ", ".join(
                    value_type.__name__ for value_type in option_specs[name].value_type
                )
                raise RequestValidationError(f"option '{name}' must have type: {expected}")
        if request.product is None:
            defaults = [product for product in self.products if product.default]
            if not defaults:
                raise RequestValidationError(f"source '{self.source}' requires an explicit product")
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
            containing declared resolution, option, temporal-frequency, and aggregation
            defaults.

        Raises:
            RequestValidationError: If product, variable, qualifier, or required
                temporal selection is invalid.
            UnsupportedSelectionError: If temporal or spatial selectors are
                unsupported.
        """
        product = self.validate_request(request)
        temporal_frequency = request.temporal_frequency
        if temporal_frequency is None:
            temporal_frequency = product.temporal.default_frequency
        resolution = request.resolution
        if resolution is None:
            resolution = product.spatial.default_resolution
        aggregations = dict(request.aggregations)
        for variable in request.variables:
            default_aggregation = product.temporal.default_aggregations.get(variable)
            if default_aggregation is not None:
                aggregations.setdefault(variable, (default_aggregation,))
        options = {option.name: option.default for option in self.options}
        options.update(request.options)
        if (
            temporal_frequency == request.temporal_frequency
            and resolution == request.resolution
            and aggregations == request.aggregations
            and options == request.options
        ):
            return request
        return replace(
            request,
            resolution=resolution,
            temporal_frequency=temporal_frequency,
            aggregations=aggregations,
            options=options,
        )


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
        raise ConfigurationError(f"'{name}' must be a sequence of strings") from error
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
        raise ConfigurationError(f"'{name}' must contain only {expected_type.__name__} values")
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
        isinstance(value, bool) or not isinstance(value, (str, int, float)) for value in resolutions
    ):
        raise ConfigurationError("'resolutions' must contain only strings or numeric values")
    if _contains_duplicates(resolutions):
        raise ConfigurationError("'resolutions' cannot contain duplicates")
    return resolutions


def _contains_duplicates(values: Sequence[Any]) -> bool:
    """Return whether equality reveals duplicate values, including unhashable ones."""
    return any(
        value == previous for index, value in enumerate(values) for previous in values[:index]
    )
