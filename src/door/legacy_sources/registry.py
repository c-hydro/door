"""Lazy registry for built-in DOOR data sources."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from door.base_downloaders import LegacyDownloader


@dataclass(frozen=True)
class _SourceSpec:
    module: str
    class_name: str
    extra: str


_SOURCE_SPECS = {
    "CDSE": _SourceSpec("door.legacy_sources.cdse.cdse_downloader", "CDSEDownloader", "cdse"),
    "CDSE-S3": _SourceSpec(
        "door.legacy_sources.cdse.cdses3_downloader", "CDSES3Downloader", "cdse-s3"
    ),
    "CHIRPS": _SourceSpec(
        "door.legacy_sources.chirps.chirps_downloader", "CHIRPSDownloader", "raster"
    ),
    "CHRS": _SourceSpec(
        "door.legacy_sources.persiann.chrs_downloader", "CHRSDownloader", "raster"
    ),
    "DROPS2": _SourceSpec(
        "door.legacy_sources.drops2.drops2_downloader", "DROPS2Downloader", "drops"
    ),
    "E-OBS": _SourceSpec(
        "door.legacy_sources.eobs.eobs_downloader", "EOBSDownloader", "netcdf"
    ),
    "EDOGDO": _SourceSpec(
        "door.legacy_sources.edogdo.edogdo_downloader", "EDOGDODownloader", "raster"
    ),
    "ERA5": _SourceSpec(
        "door.legacy_sources.cds.era5_downloader", "ERA5Downloader", "cds"
    ),
    "GLOFAS": _SourceSpec(
        "door.legacy_sources.cds.glofas_downloader", "GLOFASDownloader", "cds"
    ),
    "GRACE": _SourceSpec(
        "door.legacy_sources.earthdata.grace_downloader", "GRACEDownloader", "earthdata"
    ),
    "HSAF": _SourceSpec(
        "door.legacy_sources.hsaf.hsaf_downloader", "HSAFDownloader", "raster"
    ),
    "ICON": _SourceSpec(
        "door.legacy_sources.dwd.icon_downloader", "ICONDownloader", "forecast-grib"
    ),
    "JAXA": _SourceSpec(
        "door.legacy_sources.jaxa.gsmap_downloader", "GSMAPDownloader", "raster"
    ),
    "JRA": _SourceSpec(
        "door.legacy_sources.jra.jra_downloader", "JRADownloader", "netcdf"
    ),
    "LSA-SAF": _SourceSpec(
        "door.legacy_sources.lsa_saf.lsasaf_downloader", "LSASAFDownloader", "netcdf"
    ),
    "MERRA2": _SourceSpec(
        "door.legacy_sources.earthdata.merra2_downloader", "MERRA2Downloader", "earthdata"
    ),
    "MODIS": _SourceSpec(
        "door.legacy_sources.earthdata.viirsmodis_downloader", "MODISDownloader", "earthdata-hdf"
    ),
    "NOAA": _SourceSpec(
        "door.legacy_sources.noaa.noaa_downloader", "NOAADownloader", "netcdf"
    ),
    "VIIRS": _SourceSpec(
        "door.legacy_sources.earthdata.viirsmodis_downloader", "VIIRSDownloader", "earthdata-hdf"
    ),
    "ecmwf-opendata": _SourceSpec(
        "door.legacy_sources.ecmwf_opendata.ecmwf_opendata_downloader",
        "ECMWFOpenDataDownloader",
        "forecast-grib",
    ),
}

_SOURCE_NAMES = {name.casefold(): name for name in _SOURCE_SPECS}
_EXPORT_SOURCES = {spec.class_name: name for name, spec in _SOURCE_SPECS.items()}


def available_sources() -> tuple[str, ...]:
    """Return the canonical keys of the built-in legacy sources."""
    return tuple(_SOURCE_SPECS)


def canonical_source(source: str) -> str:
    """Return the canonical key for a case-insensitive source name.

    Args:
        source: Source key to normalise.

    Returns:
        The canonical registry key.

    Raises:
        TypeError: If `source` is not a string.
        ValueError: If `source` is not a built-in source key.
    """
    if not isinstance(source, str):
        raise TypeError("'source' must be a string")
    try:
        return _SOURCE_NAMES[source.casefold()]
    except KeyError as error:
        raise ValueError(f"Invalid data source: {source}") from error


def load_source(source: str) -> type[LegacyDownloader]:
    """Import and return a built-in downloader class on demand.

    Args:
        source: Case-insensitive source key.

    Returns:
        The registered downloader class.

    Raises:
        TypeError: If `source` is not a string.
        ValueError: If the source key is unknown.
        ModuleNotFoundError: If a dependency required by the selected source is absent.
    """
    canonical = canonical_source(source)
    spec = _SOURCE_SPECS[canonical]
    try:
        module = import_module(spec.module)
    except ModuleNotFoundError as error:
        message = (
            f"Source {canonical!r} requires optional dependencies that are not installed. "
            f"Install them with 'pip install cima-door[{spec.extra}]'."
        )
        raise ModuleNotFoundError(message, name=error.name) from error
    return getattr(module, spec.class_name)


def load_export(name: str) -> type[LegacyDownloader]:
    """Resolve a compatibility class export without importing other sources."""
    try:
        source = _EXPORT_SOURCES[name]
    except KeyError as error:
        raise AttributeError(name) from error
    return load_source(source)


SOURCE_CLASS_NAMES = tuple(_EXPORT_SOURCES)

