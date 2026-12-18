"""Data-source boundary for the core download contract."""

import logging
from abc import ABC, abstractmethod
from collections.abc import Iterable, Mapping
from typing import Any, ClassVar

from d3tools.data import Dataset
from d3tools.timestepping import TimeRange, TimeStep

from ._download_logging import DownloadLogObserver, log_request
from .capabilities import SourceCapabilities, TimeModel
from .errors import ConfigurationError, DataValidationError
from .items import (
    DataIdentity,
    DataItem,
    ForecastDataItem,
    ForecastIdentity,
    MonitoringDataItem,
    MonitoringIdentity,
)
from .persistence import DatasetItemMapper, save_to_d3dataset
from .request import DownloadRequest
from .result import DownloadContext, DownloadResult


class DataSource(ABC):
    """Base class for side-effect-free provider source construction.

    Subclasses publish static `capabilities` at class level and implement
    `_fetch_data()` as a lazy payload-and-attributes iterable. The base class validates
    and resolves requests and constructs identities, items, and `DownloadResult`.
    Authentication, provider connections, filesystem discovery, and downloads belong
    inside `_fetch_data()` rather than
    module import, source construction, or `fetch()`.

    Attributes:
        capabilities: Provider-independent source metadata usable without creating an
            operational adapter.
    """

    capabilities: ClassVar[SourceCapabilities]

    @classmethod
    def source_capabilities(cls) -> SourceCapabilities:
        """Return static source metadata without constructing the adapter.

        Returns:
            The subclass's static capability record.

        Raises:
            ConfigurationError: If the subclass does not define valid capabilities.
        """
        capabilities = getattr(cls, "capabilities", None)
        if not isinstance(capabilities, SourceCapabilities):
            raise ConfigurationError(
                f"{cls.__name__} must define SourceCapabilities at class level"
            )
        return capabilities

    def fetch(self, request: DownloadRequest) -> DownloadResult:
        """Validate a request and construct its lazy single-pass result.

        Args:
            request: Complete provider-independent selection and delivery request.

        Returns:
            Context-managed result backed by this source's provider implementation.

        Raises:
            ConfigurationError: If subclass capabilities are missing or malformed.
            RequestValidationError: If static capabilities reject request selectors.
            UnsupportedSelectionError: If an output selection is unsupported.

        Note:
            Provider work is lazy. Provider and content failures are raised later when
            the returned result is entered and iterated.
        """
        resolved_request = self.resolve_request(request)
        result = DownloadResult(lambda context: self._build_items(resolved_request, context))
        result._resolved_request = resolved_request
        return result

    def resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        """Materialize source defaults and validate a request.

        Args:
            request: Request built from caller or downloader defaults.

        Returns:
            Request after capability defaults and source-specific resolution.

        Raises:
            RequestValidationError: If request selectors are invalid.
            UnsupportedSelectionError: If the requested output is unsupported.
        """
        capabilities = self.source_capabilities()
        request = capabilities.resolve_request(request)
        request = self._resolve_request(request)
        capabilities.validate_request(request)
        return request

    def get_data(
        self,
        request: DownloadRequest,
        destination: Dataset,
        *,
        mapper: DatasetItemMapper | None = None,
    ) -> None:
        """Fetch and persist a request through the shared provider implementation.

        This method is the compatibility convenience for workflow-facing callers. It
        deliberately returns ``None`` like the existing downloader API. Direct Python
        callers that need items or structured events should use `fetch()`; callers that
        need a persistence report should compose `fetch()` with
        `save_to_d3dataset()` explicitly.

        Args:
            request: Complete provider-independent selection and delivery request.
            destination: d3tools dataset receiving the downloaded items.
            mapper: Optional destination-specific item mapping, including exploded
                forecast valid-time persistence.

        Raises:
            ConfigurationError: If capabilities or persistence configuration are
                invalid.
            RequestValidationError: If static capabilities reject request selectors.
            UnsupportedSelectionError: If an output selection is unsupported.
            ProviderError: If provider access, transport, or content processing fails.
            PersistenceError: If item mapping, writing, or payload cleanup fails.
        """
        capabilities = self.source_capabilities()
        logger = logging.getLogger(f"door.{capabilities.source}")
        result = self.fetch(request)
        resolved_request = getattr(result, "_resolved_request", None)
        if resolved_request is None:
            resolved_request = self.resolve_request(request)
        log_request(logger, resolved_request, capabilities=capabilities)
        observer = DownloadLogObserver(
            destination,
            resolved_request,
            capabilities,
            logger,
        )
        result.add_event_observer(observer)
        try:
            save_to_d3dataset(result, observer, mapper)
        except Exception as error:
            observer.log_failure(error)
            raise
        return None

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep | TimeRange:
        """Discover the most recent output currently available from the provider.

        Args:
            request: Fully resolved request selecting the provider stream. Its time
                range is a placeholder for availability discovery unless a source
                explicitly documents time-bounded behavior.

        Returns:
            The provider's most recent published timestep or range.

        Raises:
            NotImplementedError: If the adapter does not implement live availability
                discovery.
            ProviderError: If provider discovery fails.

        Note:
            This is a live discovery operation, not static capability metadata.
        """
        del request
        raise NotImplementedError(
            f"{type(self).__name__} does not implement availability discovery"
        )

    @abstractmethod
    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[Any, Mapping[str, Any]]]:
        """Yield provider payloads and item-specific attributes lazily.

        Provider connections and temporary resources opened by this generator must
        be released when it closes. `DownloadResult` closes the iterator on normal
        completion, failure, and early result closure.

        Args:
            request: Request after capability and source-specific resolution.
            context: Result-owned event and temporary-workspace interface.

        Returns:
            Pairs containing a payload and a string-keyed mapping. Identity field
            names override values derived from the request; other keys become item
            metadata. The separate representation yields one concrete output per
            pair; supported dataset representations group all concrete outputs for
            one logical timestep or issue. When a request selects multiple
            aggregations for a variable,
            each output containing that variable must override `aggregations` with
            one concrete selected method. Monitoring outputs must provide `valid_time`
            and must provide `publication_state` when the selected product supports
            more than one.

        Raises:
            ProviderError: If provider access or content processing fails.
        """
        raise NotImplementedError

    def _build_items(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[DataItem[Any]]:
        """Convert source payload outputs into validated data items."""
        capabilities = self.source_capabilities()
        product = capabilities.validate_request(request)
        time_model = capabilities.time_model
        if time_model is TimeModel.MONITORING:
            identity_type = MonitoringIdentity
            item_type = MonitoringDataItem
            required_fields = {"valid_time"}
        else:
            identity_type = ForecastIdentity
            item_type = ForecastDataItem
            required_fields = {"valid_time", "issue_time", "lead_time", "ensemble"}

        common_identity: dict[str, Any] = {
            "source": capabilities.source,
            "product": request.product,
            "variables": request.variables,
            "temporal_frequency": request.temporal_frequency,
            "aggregations": {
                variable: methods[0]
                for variable, methods in request.aggregations.items()
                if len(methods) == 1
            },
            "bounds": request.bounds,
            "resolution": request.resolution,
            "qualifiers": request.qualifiers,
        }
        if len(product.publication_states) == 1:
            common_identity["publication_state"] = product.publication_states[0]
        else:
            required_fields.add("publication_state")

        identity_fields = set(DataIdentity.__dataclass_fields__)
        identity_fields.update(identity_type.__dataclass_fields__)

        provider_outputs = iter(self._fetch_data(request, context))
        try:
            yield from self._validated_items(
                provider_outputs,
                request=request,
                identity_type=identity_type,
                item_type=item_type,
                required_fields=required_fields,
                common_identity=common_identity,
                identity_fields=identity_fields,
            )
        finally:
            close = getattr(provider_outputs, "close", None)
            if close is not None:
                close()

    def _validated_items(
        self,
        outputs: Iterable[tuple[Any, Mapping[str, Any]]],
        *,
        request: DownloadRequest,
        identity_type: type[MonitoringIdentity] | type[ForecastIdentity],
        item_type: type[MonitoringDataItem] | type[ForecastDataItem],
        required_fields: set[str],
        common_identity: Mapping[str, Any],
        identity_fields: set[str],
    ) -> Iterable[DataItem[Any]]:
        """Convert an active provider iterator to validated items."""
        for output in outputs:
            try:
                payload, attributes = output
            except (TypeError, ValueError) as error:
                raise DataValidationError(
                    "source outputs must be (payload, attributes) pairs"
                ) from error
            if not isinstance(attributes, Mapping) or any(
                not isinstance(key, str) for key in attributes
            ):
                raise DataValidationError("source output attributes must be a string-keyed mapping")

            identity_values = dict(common_identity)
            identity_values.update(
                {key: value for key, value in attributes.items() if key in identity_fields}
            )
            missing = required_fields.difference(identity_values)
            if missing:
                names = ", ".join(sorted(missing))
                raise DataValidationError(
                    f"source output is missing required identity fields: {names}"
                )
            item_variables = identity_values["variables"]
            item_aggregations = identity_values["aggregations"]
            for variable in item_variables:
                requested_methods = request.aggregations.get(variable, ())
                selected_methods = item_aggregations.get(variable)
                selected_methods = (
                    (selected_methods,)
                    if isinstance(selected_methods, str)
                    else tuple(selected_methods or ())
                )
                if len(requested_methods) > 1 and (
                    not selected_methods
                    or any(method not in requested_methods for method in selected_methods)
                ):
                    raise DataValidationError(
                        "source output must identify one requested aggregation for "
                        f"multi-aggregation variable '{variable}'"
                    )
            metadata = {
                key: value for key, value in attributes.items() if key not in identity_fields
            }
            yield item_type(
                identity_type(**identity_values),
                payload,
                metadata=metadata,
            )

    def _resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        """Apply source-specific request defaults and conditional validation.

        Static capability defaults have already been applied. The returned request is
        validated against the capabilities again before result construction.

        Args:
            request: Request resolved through `SourceCapabilities.resolve_request()`.

        Returns:
            The source-resolved request. The default implementation returns it
            unchanged.

        Raises:
            RequestValidationError: If source-specific selector relationships are
                invalid.
        """
        return request


# Compatibility name retained while pre-release internal users migrate.
SourceAdapter = DataSource
