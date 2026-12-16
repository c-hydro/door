from door.core import data_source_registry


def _load_chirps():
    from .chirps import CHIRPSDataSource

    return CHIRPSDataSource


def register_builtin_sources() -> None:
    """Register built-in migrated sources without importing provider modules."""
    if "CHIRPS" in data_source_registry.available_sources():
        return
    data_source_registry.register(
        "CHIRPS",
        _load_chirps,
    )
