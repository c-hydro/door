"""Data-source boundary for the core download contract."""

from abc import ABC, abstractmethod
from collections.abc import Iterable
from typing import Any, ClassVar

from d3tools.data import Dataset
from d3tools.timestepping import TimeRange, TimeStep

from .capabilities import SourceCapabilities
from .errors import ConfigurationError
from .items import DataItem
from .persistence import DatasetItemMapper, save_to_d3dataset
from .request import DownloadRequest
from .result import DownloadContext, DownloadResult


class DataSource(ABC):
    """Base class for side-effect-free provider source construction.

    Subclasses publish static `capabilities` at class level and implement
    `_fetch_items()` as a lazy item iterable. The base class validates and resolves
    requests and constructs `DownloadResult`. Authentication, provider connections,
    filesystem discovery, and downloads belong inside `_fetch_items()` rather than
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
        capabilities = self.source_capabilities()

        request = capabilities.resolve_request(request)
        request = self._resolve_request(request)
        capabilities.validate_request(request)

        return DownloadResult(lambda context: self._fetch_items(request, context))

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
        result = self.fetch(request)
        save_to_d3dataset(result, destination, mapper)
        return None

    def get_last_published_ts(self) -> TimeStep | TimeRange:
        """Discover the most recent output currently available from the provider.

        Returns:
            The provider's most recent published timestep or range.

        Raises:
            NotImplementedError: If the adapter does not implement live availability
                discovery.
            ProviderError: If provider discovery fails.

        Note:
            This is a live discovery operation, not static capability metadata.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not implement availability discovery"
        )

    @abstractmethod
    def _fetch_items(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[DataItem[Any]]:
        """Yield provider items lazily for a fully resolved, validated request.

        Provider connections and temporary resources opened by this generator must
        be released when it closes. `DownloadResult` closes the iterator on normal
        completion, failure, and early result closure.

        Args:
            request: Request after capability and source-specific resolution.
            context: Result-owned event and temporary-workspace interface.

        Returns:
            A lazy iterable of data items owned by the result.

        Raises:
            ProviderError: If provider access or content processing fails.
        """
        raise NotImplementedError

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
