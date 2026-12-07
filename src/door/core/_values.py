"""Validation and immutable-copy helpers for core contract values."""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

from .errors import RequestValidationError


def freeze_mapping(value: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    """Validate string keys and recursively copy a mapping into immutable values."""
    if not isinstance(value, Mapping):
        raise RequestValidationError(f"'{name}' must be a mapping")

    frozen = {}
    for key, item in value.items():
        if not isinstance(key, str) or not key.strip():
            raise RequestValidationError(
                f"'{name}' keys must be non-empty strings"
            )
        frozen[key] = freeze_value(item, f"{name}.{key}")
    return MappingProxyType(frozen)


def freeze_value(value: Any, name: str) -> Any:
    """Recursively copy common container values into immutable equivalents."""
    if isinstance(value, Mapping):
        return freeze_mapping(value, name)
    if isinstance(value, (list, tuple)):
        return tuple(freeze_value(item, name) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(freeze_value(item, name) for item in value)
    return value


def normalize_names(value: object, name: str) -> tuple[str, ...]:
    """Return a non-empty tuple of unique, non-empty string names."""
    if isinstance(value, (str, bytes)):
        raise RequestValidationError(f"'{name}' must be a sequence of strings")
    try:
        names = tuple(value)  # type: ignore[arg-type]
    except TypeError as error:
        raise RequestValidationError(
            f"'{name}' must be a sequence of strings"
        ) from error

    if not names:
        raise RequestValidationError(f"'{name}' cannot be empty")
    if any(not isinstance(item, str) or not item.strip() for item in names):
        raise RequestValidationError(
            f"'{name}' must contain only non-empty strings"
        )

    normalized = tuple(item.strip() for item in names)
    if len(set(normalized)) != len(normalized):
        raise RequestValidationError(f"'{name}' cannot contain duplicates")
    return normalized
