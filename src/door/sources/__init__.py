from door.core import data_source_registry


def _load_chirps():
    from .chirps import CHIRPSDataSource

    return CHIRPSDataSource


def _load_jra():
    from .jra import JRADataSource

    return JRADataSource


def _load_ecmwf_opendata():
    from .ecmwf_opendata import ECMWFOpenDataSource

    return ECMWFOpenDataSource


def _load_cds():
    from .cds import CDSDataSource

    return CDSDataSource


def register_builtin_sources() -> None:
    """Register built-in migrated sources without importing provider modules."""
    available = data_source_registry.available_sources()
    if "CHIRPS" not in available:
        data_source_registry.register(
            "CHIRPS",
            _load_chirps,
        )
    if "JRA" not in available:
        data_source_registry.register(
            "JRA",
            _load_jra,
        )
    if "ecmwf-opendata" not in available:
        data_source_registry.register(
            "ecmwf-opendata",
            _load_ecmwf_opendata,
        )
    if "CDS" not in available:
        data_source_registry.register(
            "CDS",
            _load_cds,
            aliases=("ERA5",),
        )
