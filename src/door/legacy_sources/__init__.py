"""Built-in data sources loaded only when selected or imported explicitly."""

from .registry import SOURCE_CLASS_NAMES, available_sources, load_export, load_source

__all__ = [*SOURCE_CLASS_NAMES, "available_sources", "load_source"]


def __getattr__(name: str):
    """Load legacy downloader class exports on first access."""
    value = load_export(name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    """Return module attributes including lazy compatibility exports."""
    return sorted(set(globals()) | set(__all__))
