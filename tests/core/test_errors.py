"""Tests for the core typed-error hierarchy."""

import pytest

from door.core import (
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
    ResultStateError,
    TransportError,
    UnsupportedRepresentationError,
    UnsupportedSelectionError,
)


@pytest.mark.parametrize(
    "error_type",
    [
        AuthenticationError,
        AuthorizationError,
        ConfigurationError,
        DataValidationError,
        DecodeError,
        PersistenceError,
        RequestValidationError,
        ResultClosedError,
        ResultStateError,
        TransportError,
        UnsupportedRepresentationError,
        UnsupportedSelectionError,
    ],
)
def test_all_public_contract_errors_share_door_base(error_type):
    """Every intentional contract failure can be caught as a DOOR error."""
    assert issubclass(error_type, DOORError)


@pytest.mark.parametrize(
    "error_type",
    [
        AuthenticationError,
        AuthorizationError,
        DataValidationError,
        DecodeError,
        TransportError,
    ],
)
def test_provider_operation_errors_share_provider_base(error_type):
    """Provider failures remain distinct from request and persistence failures."""
    assert issubclass(error_type, ProviderError)


@pytest.mark.parametrize("error_type", [DataValidationError, DecodeError])
def test_content_errors_share_content_base(error_type):
    """Decode and validation failures can be handled as content failures."""
    assert issubclass(error_type, DataContentError)


def test_unsupported_selection_is_a_request_validation_error():
    """An unsupported output selection is invalid before retrieval."""
    assert issubclass(UnsupportedSelectionError, RequestValidationError)
    assert issubclass(UnsupportedRepresentationError, RequestValidationError)
    assert UnsupportedRepresentationError is UnsupportedSelectionError


def test_closed_result_error_is_also_a_runtime_error():
    """Lifecycle misuse retains the conventional runtime-error category."""
    assert issubclass(ResultClosedError, RuntimeError)


def test_closed_result_error_is_a_result_state_error():
    """Closed-resource misuse belongs to the broader result-state category."""
    assert issubclass(ResultClosedError, ResultStateError)


def test_persistence_error_retains_partial_report():
    """Persistence failures expose adapter progress without changing their cause."""
    report = object()
    error = PersistenceError("write failed", report=report)

    assert str(error) == "write failed"
    assert error.report is report
