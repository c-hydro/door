"""Provider adapter boundary for the core download contract."""

from abc import ABC, abstractmethod
from typing import ClassVar

from .capabilities import SourceCapabilities
from .errors import ConfigurationError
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

    @abstractmethod
    def _fetch(self, request: DownloadRequest) -> DownloadResult:
        """Construct the lazy result for an already validated request."""
        raise NotImplementedError
