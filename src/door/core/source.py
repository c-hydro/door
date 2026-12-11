"""Data-source boundary for the core download contract."""

from abc import ABC, abstractmethod
from typing import ClassVar

from d3tools.data import Dataset
from d3tools.timestepping import TimeRange, TimeStep

from .capabilities import SourceCapabilities
from .errors import ConfigurationError
from .persistence import DatasetItemMapper, save_to_d3dataset
from .request import DownloadRequest
from .result import DownloadResult


class DataSource(ABC):
    """Base class for side-effect-free provider source construction.

    Subclasses publish static `capabilities` at class level and implement
    `_fetch()` by constructing a `DownloadResult`. Authentication, provider
    connections, filesystem discovery, and downloads belong inside explicit result
    operations rather than module import or source construction.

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
            UnsupportedRepresentationError: If delivery representation is unsupported.
            TypeError: If the subclass returns something other than `DownloadResult`.
            ProviderError: Any provider failure raised while the subclass prepares the
                result. Provider work should normally occur later during result use.
        """
        self.source_capabilities().validate_request(request)
        result = self._fetch(request)
        if not isinstance(result, DownloadResult):
            raise TypeError(
                f"{type(self).__name__}._fetch() must return DownloadResult"
            )
        return result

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
            UnsupportedRepresentationError: If delivery representation is unsupported.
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
    def _fetch(self, request: DownloadRequest) -> DownloadResult:
        """Construct the lazy result for an already validated request."""
        raise NotImplementedError


# Compatibility name retained while pre-release internal users migrate.
SourceAdapter = DataSource
