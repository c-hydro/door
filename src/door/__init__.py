"""Public interfaces for DOOR data retrieval."""

from .base_downloaders import LegacyDownloader
from .core.downloader import DOORDownloader, Downloader
from .core.registry import data_source_registry
from .core.representation import DataRepresentation
from .legacy_sources.registry import (
    SOURCE_CLASS_NAMES,
    load_export,
)
from .legacy_sources.registry import (
    available_sources as _legacy_available_sources,
)
from .sources import register_builtin_sources as _register_builtin_sources

_register_builtin_sources()


def available_sources() -> tuple[str, ...]:
    """Return every migrated and legacy built-in source key."""
    migrated = data_source_registry.available_sources()
    return migrated + tuple(
        source for source in _legacy_available_sources() if source not in migrated
    )


__all__ = [
    "DOORDownloader",
    "DataRepresentation",
    "Downloader",
    "LegacyDownloader",
    "available_sources",
    *SOURCE_CLASS_NAMES,
]


def __getattr__(name: str):
    """Load legacy downloader class exports on first access."""
    value = load_export(name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Return module attributes including lazy compatibility exports."""
    return sorted(set(globals()) | set(__all__))
