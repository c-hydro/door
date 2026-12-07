"""Static source capability models and request validation."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from .errors import (
    ConfigurationError,
    RequestValidationError,
    UnsupportedRepresentationError,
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
class RepresentationCapabilities:
    """Declare one delivery representation supported by a product.

    Attributes:
        name: Representation name accepted by `DeliveryRepresentation`.
        temporal_frequencies: Optional finite output frequencies.
        reductions: Variable names mapped to supported temporal reduction methods.
        partitioning: Optional finite names for independently returned spatial
            partition schemes.

    Raises:
        ConfigurationError: If names are empty, duplicated, or malformed.
    """

    name: str
    temporal_frequencies: Sequence[str] = ()
    reductions: Mapping[str, Sequence[str]] = field(default_factory=dict)
    partitioning: Sequence[str] = ()

    def __post_init__(self) -> None:
        """Normalize representation dimensions into immutable collections."""
        object.__setattr__(self, "name", _configuration_name(self.name, "name"))
        object.__setattr__(
            self,
            "temporal_frequencies",
            _configuration_names(
                self.temporal_frequencies,
                "temporal_frequencies",
                allow_empty=True,
            ),
        )
        object.__setattr__(
            self,
            "partitioning",
            _configuration_names(
                self.partitioning,
                "partitioning",
                allow_empty=True,
            ),
        )
        if not isinstance(self.reductions, Mapping):
            raise ConfigurationError("'reductions' must be a mapping")
        reductions = {}
        for variable, methods in self.reductions.items():
            variable = _configuration_name(variable, "reduction variable")
            reductions[variable] = _configuration_names(
                methods,
                f"reductions.{variable}",
            )
        object.__setattr__(self, "reductions", MappingProxyType(reductions))


@dataclass(frozen=True, slots=True, kw_only=True)
class ProductCapabilities:
    """Describe static selection and delivery capabilities for one product.

    Attributes:
        name: Source-defined product or collection name. ``None`` represents a source
            whose public selection has no meaningful product dimension.
        variables: Variables available for direct selection.
        representations: Supported delivery representations.
        default: Whether an omitted request product selects this product.
        qualifiers: Additional identity dimensions accepted by the product.
        temporal_frequencies: Static provider publication frequencies.
        temporal_coverage: Optional known static coverage period.
        spatial_coverage: Optional known static spatial extent.
        coordinate_reference_systems: Static CRS identifiers exposed by the product.
        resolutions: Static resolution identifiers or numeric cell sizes.
        supports_spatial_subset: Whether request bounds may select a subset.
        publication_states: Publication states the product may yield.
        supports_ensemble: Whether forecast items may contain ensemble members.

    Raises:
        ConfigurationError: If required collections are empty, values have invalid
            types, or names are duplicated.
    """

    name: str | None
    variables: Sequence[str]
    representations: Sequence[RepresentationCapabilities]
    default: bool = False
    qualifiers: Sequence[QualifierCapability] = ()
    temporal_frequencies: Sequence[str] = ()
    temporal_coverage: TimeRange | None = None
    spatial_coverage: BoundingBox | None = None
    coordinate_reference_systems: Sequence[str] = ()
    resolutions: Sequence[str | int | float] = ()
    supports_spatial_subset: bool = False
    publication_states: Sequence[PublicationState] = (PublicationState.FINAL,)
    supports_ensemble: bool = False

    def __post_init__(self) -> None:
        """Validate and defensively copy product capability metadata."""
        if self.name is not None:
            object.__setattr__(
                self,
                "name",
                _configuration_name(self.name, "name"),
            )
        object.__setattr__(
            self,
            "variables",
            _configuration_names(self.variables, "variables"),
        )
        object.__setattr__(
            self,
            "representations",
            _unique_typed_values(
                self.representations,
                RepresentationCapabilities,
                "representations",
                key=lambda value: value.name.casefold(),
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
        object.__setattr__(
            self,
            "temporal_frequencies",
            _configuration_names(
                self.temporal_frequencies,
                "temporal_frequencies",
                allow_empty=True,
            ),
        )

        if self.temporal_coverage is not None:
            if not isinstance(self.temporal_coverage, TimeRange):
                raise ConfigurationError(
                    "'temporal_coverage' must be a d3tools TimeRange or None"
                )
            if self.temporal_coverage.start > self.temporal_coverage.end:
                raise ConfigurationError(
                    "'temporal_coverage' start must not be after its end"
                )
            object.__setattr__(
                self,
                "temporal_coverage",
                TimeRange(
                    self.temporal_coverage.start,
                    self.temporal_coverage.end,
                ),
            )

        if self.spatial_coverage is not None:
            if not isinstance(self.spatial_coverage, BoundingBox):
                raise ConfigurationError(
                    "'spatial_coverage' must be a d3tools BoundingBox or None"
                )
            object.__setattr__(
                self,
                "spatial_coverage",
                BoundingBox(
                    *self.spatial_coverage.bbox,
                    datum=self.spatial_coverage.crs,
                ),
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
        if not isinstance(self.supports_spatial_subset, bool):
            raise ConfigurationError("'supports_spatial_subset' must be a boolean")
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
        """Validate product-level selectors and delivery representation.

        Args:
            request: Request already selected for this product.

        Raises:
            RequestValidationError: If variables or qualifiers are unsupported,
                required qualifiers are missing, or finite qualifier values are
                invalid.
            UnsupportedRepresentationError: If representation, frequency, reduction,
                or partitioning is unsupported.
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

        representations = {
            value.name.casefold(): value for value in self.representations
        }
        try:
            representation = representations[request.representation.name.casefold()]
        except KeyError as error:
            raise UnsupportedRepresentationError(
                f"unsupported representation: {request.representation.name}"
            ) from error

        frequency = request.representation.temporal_frequency
        if frequency is not None and frequency not in representation.temporal_frequencies:
            raise UnsupportedRepresentationError(
                f"unsupported temporal frequency: {frequency}"
            )
        partitioning = request.representation.partitioning
        if partitioning is not None and partitioning not in representation.partitioning:
            raise UnsupportedRepresentationError(
                f"unsupported partitioning: {partitioning}"
            )
        for variable, method in request.representation.reductions.items():
            if variable not in request.variables:
                raise RequestValidationError(
                    f"reduction variable '{variable}' is not requested"
                )
            if method not in representation.reductions.get(variable, ()):
                raise UnsupportedRepresentationError(
                    f"unsupported reduction for '{variable}': {method}"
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
            RequestValidationError: If the source, product, variables, or qualifiers
                are unsupported or ambiguous.
            UnsupportedRepresentationError: If the requested delivery representation
                is unsupported.
        """
        if not isinstance(request, DownloadRequest):
            raise RequestValidationError("'request' must be a DownloadRequest")
        accepted_sources = {
            self.source.casefold(),
            *(alias.casefold() for alias in self.aliases),
        }
        if request.source.casefold() not in accepted_sources:
            raise RequestValidationError(
                f"request source '{request.source}' does not match '{self.source}'"
            )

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
