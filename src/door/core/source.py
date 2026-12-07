"""Provider adapter boundary for the core download contract."""

from abc import ABC, abstractmethod
from typing import ClassVar

from .capabilities import SourceCapabilities
from .errors import ConfigurationError
from .persistence import (
    D3toolsDatasetPersistenceAdapter,
    ItemMapper,
)
from .request import DownloadRequest
from .result import DownloadResult


class SourceAdapter(ABC):
    """Base class for side-effect-free provider adapter construction.

    Subclasses publish static `capabilities` at class level and implement
    `_fetch()` by constructing a `DownloadResult`. Authentication, provider
    connections, filesystem discovery, and downloads belong inside explicit result
    operations rather than module import or adapter construction.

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
            Context-managed result backed by this adapter's provider implementation.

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
        destination: object,
        *,
        mapper: ItemMapper | None = None,
    ) -> None:
        """Fetch and persist a request through the shared provider implementation.

        This method is the compatibility convenience for workflow-facing callers. It
        deliberately returns ``None`` like the existing downloader API. Direct Python
        callers that need items or structured events should use `fetch()`; callers that
        need a persistence report should compose `fetch()` with
        `D3toolsDatasetPersistenceAdapter` explicitly.

        Args:
            request: Complete provider-independent selection and delivery request.
            destination: d3tools-compatible object exposing `write_data()`.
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
        persistence = D3toolsDatasetPersistenceAdapter(
            destination,
            mapper=mapper,
        )
        with result:
            persistence.persist(result)
        return None

    @abstractmethod
    def _fetch(self, request: DownloadRequest) -> DownloadResult:
        """Construct the lazy result for an already validated request."""
        raise NotImplementedError
