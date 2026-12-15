"""Typed errors raised by the provider-independent download contract."""


class DOORError(Exception):
    """Base class for errors intentionally exposed by DOOR."""


class ConfigurationError(DOORError):
    """Raised when downloader construction or static configuration is invalid."""


class RequestValidationError(DOORError):
    """Raised when a download request is invalid for the selected source."""


class UnsupportedSelectionError(RequestValidationError):
    """Raised when a source cannot produce a requested output selection."""


# Compatibility alias retained while pre-release callers adopt the clearer name.
UnsupportedRepresentationError = UnsupportedSelectionError


class ProviderError(DOORError):
    """Base class for failures encountered while accessing provider data."""


class AuthenticationError(ProviderError):
    """Raised when credentials are missing, invalid, or rejected."""


class AuthorizationError(ProviderError):
    """Raised when valid credentials lack permission for requested data."""


class TransportError(ProviderError):
    """Raised when provider communication fails after the retry policy is exhausted."""


class ExternalToolError(ProviderError):
    """Raised when a required external command is unavailable or fails."""


class DataContentError(ProviderError):
    """Base class for provider content that cannot become a valid data item."""


class AssetNotPublished(ProviderError):
    """Signal that one planned provider asset does not exist."""


class DecodeError(DataContentError):
    """Raised when retrieved provider content cannot be decoded."""


class DataValidationError(DataContentError):
    """Raised when decoded provider content violates the expected contract."""


class PersistenceError(DOORError):
    """Raised when result persistence cannot map, write, or close an item.

    Args:
        message: Human-readable persistence failure description.
        report: Optional partial persistence report produced before failure.

    Attributes:
        report: Partial persistence progress at the failure, if available.
    """

    def __init__(self, message: str, *, report: object | None = None) -> None:
        super().__init__(message)
        self.report = report


class ResultStateError(DOORError, RuntimeError):
    """Raised when a result operation is invalid for its current lifecycle state."""


class ResultClosedError(ResultStateError):
    """Raised when a caller uses a result or lazy item after its lifecycle ends."""
