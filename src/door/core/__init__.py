"""Provider-independent contracts for retrieving and delivering data."""

from .errors import (
    AuthenticationError,
    AuthorizationError,
    ConfigurationError,
    DataContentError,
    DataValidationError,
    DecodeError,
    DOORError,
    PersistenceError,
    ProviderError,
    RequestValidationError,
    ResultClosedError,
    TransportError,
    UnsupportedRepresentationError,
)

__all__ = [
    "AuthenticationError",
    "AuthorizationError",
    "ConfigurationError",
    "DataContentError",
    "DataValidationError",
    "DecodeError",
    "DOORError",
    "PersistenceError",
    "ProviderError",
    "RequestValidationError",
    "ResultClosedError",
    "TransportError",
    "UnsupportedRepresentationError",
]
