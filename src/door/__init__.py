"""Public interfaces for DOOR data retrieval."""

from .base_downloaders import LegacyDownloader
from .core.downloader import DOORDownloader, Downloader
from .legacy_sources.registry import SOURCE_CLASS_NAMES, available_sources, load_export

__all__ = [
    "DOORDownloader",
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
