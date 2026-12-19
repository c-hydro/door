"""Compatibility file helpers backed by the shared safe transport utilities."""

import logging
import os
import shutil
from pathlib import Path

import requests
import xarray as xr
from d3tools.parse.parse_utils import format_dict
from d3tools.spatial import BoundingBox, crop_to_bb

from door.core.errors import (
    AssetNotPublished,
    DataValidationError,
    DecodeError,
    TransportError,
)
from door.utils import (
    HTTPTransport,
    decompress_gzip,
    safe_extract_tar,
)
from door.utils import (
    decompress_bz2 as _decompress_bz2,
)

logger = logging.getLogger(__name__)


def open_netcdf(
    source: str | Path,
    *,
    engine: str | None = None,
    source_name: str | None = None,
    **kwargs,
) -> xr.Dataset:
    """Open a local or remote NetCDF dataset with shared error translation.

    The returned dataset retains its underlying file or network resources. Callers
    must close it, normally by using it as a context manager or with
    :func:`contextlib.closing`.

    Args:
        source: Local path or remote dataset URL.
        engine: Optional xarray backend engine.
        source_name: Optional provider name included in error messages.
        **kwargs: Additional keyword arguments forwarded to
            `xarray.open_dataset()`.

    Returns:
        An open, caller-owned xarray dataset.

    Raises:
        AssetNotPublished: If a remote provider reports that the asset is absent.
        TransportError: If the asset cannot be reached or read.
        DecodeError: If xarray or its backend cannot decode the asset.
        ModuleNotFoundError: If the selected backend dependency is not installed.
    """
    source_label = f"{source_name} " if source_name is not None else ""
    source_value = str(source)
    try:
        return xr.open_dataset(source_value, engine=engine, **kwargs)
    except ModuleNotFoundError:
        raise
    except requests.HTTPError as error:
        if error.response is not None and error.response.status_code == 404:
            raise AssetNotPublished(
                f"{source_label}asset is not published: {source_value}"
            ) from error
        raise TransportError(
            f"unable to access {source_label}asset: {source_value}"
        ) from error
    except (requests.RequestException, OSError) as error:
        raise TransportError(
            f"unable to access {source_label}asset: {source_value}"
        ) from error
    except Exception as error:
        raise DecodeError(
            f"unable to decode {source_label}asset: {source_value}"
        ) from error


def open_grib(source: str | Path, *, source_name: str | None = None) -> xr.Dataset:
    """Open and merge compatible groups from a GRIB asset without an index file.

    The returned dataset owns every backend group and must be closed by the caller.

    Args:
        source: Local GRIB path.
        source_name: Optional provider name included in decode errors.

    Returns:
        One caller-owned dataset containing compatible decoded fields.

    Raises:
        DecodeError: If cfgrib cannot decode or merge the asset.
        ModuleNotFoundError: If the GRIB dependency is not installed.
    """
    label = f"{source_name} " if source_name is not None else ""
    path = Path(source)
    try:
        import cfgrib

        datasets = cfgrib.open_datasets(path, backend_kwargs={"indexpath": ""})
    except ModuleNotFoundError:
        raise
    except Exception as error:
        raise DecodeError(f"unable to decode {label}GRIB: {path.name}") from error

    try:
        decoded = xr.merge(
            [
                dataset.drop_vars(
                    ["heightAboveGround", "surface"],
                    errors="ignore",
                )
                for dataset in datasets
            ],
            compat="no_conflicts",
            join="exact",
            combine_attrs="drop_conflicts",
        )
    except Exception as error:
        for dataset in datasets:
            dataset.close()
        raise DecodeError(f"unable to decode {label}GRIB: {path.name}") from error

    def close() -> None:
        for dataset in datasets:
            dataset.close()

    decoded.set_close(close)
    return decoded


def open_raster(
    source: str | Path,
    *,
    bounds: BoundingBox | None = None,
    source_name: str | None = None,
):
    """Open, optionally crop, and load a local raster or remote COG.

    Args:
        source: Local path or GDAL-compatible remote raster URL.
        bounds: Optional spatial extent to load.
        source_name: Optional provider name included in error messages.

    Returns:
        A fully loaded raster detached from the closed source handle.

    Raises:
        AssetNotPublished: If the provider reports that the asset does not exist.
        DecodeError: If GDAL or rioxarray cannot decode the asset.
        DataValidationError: If the raster does not overlap `bounds`.
        TransportError: If the raster cannot be read for another operational reason.
    """
    import rioxarray
    from rasterio.errors import RasterioIOError
    from rioxarray.exceptions import NoDataInBounds, RioXarrayError

    source_label = f"{source_name} " if source_name is not None else ""
    opened = None
    selected = None
    try:
        opened = rioxarray.open_rasterio(source, masked=True)
        selected = opened if bounds is None else crop_to_bb(opened, bounds)
        return selected.load()
    except RasterioIOError as error:
        message = str(error).casefold()
        if any(
            marker in message
            for marker in ("550", "not found", "no such file", "does not exist")
        ):
            raise AssetNotPublished(source) from error
        if any(
            marker in message
            for marker in ("not recognized as a supported file format", "unsupported")
        ):
            raise DecodeError(
                f"{source_label}asset cannot be decoded: {source}"
            ) from error
        raise TransportError(
            f"could not read {source_label}asset: {source}"
        ) from error
    except NoDataInBounds as error:
        raise DataValidationError(
            f"{source_label}asset does not overlap requested bounds: {source}"
        ) from error
    except RioXarrayError as error:
        raise DecodeError(
            f"{source_label}asset cannot be decoded: {source}"
        ) from error
    finally:
        if selected is not None and selected is not opened:
            selected.close()
        if opened is not None:
            opened.close()


def set_raster_nodata(
    data: xr.DataArray,
    old_nodata_value,
    new_nodata_value=float("nan"),
) -> xr.DataArray:
    """Replace a raster nodata sentinel and record the new nodata value.

    Args:
        data: Raster-aware array whose values should be normalized.
        old_nodata_value: Existing value representing missing cells.
        new_nodata_value: Replacement value and raster nodata metadata. Defaults to
            NaN.

    Returns:
        A new array with matching cells replaced and its raster nodata value updated.
    """
    data = data.where(data != old_nodata_value, new_nodata_value)
    data.rio.write_nodata(new_nodata_value, inplace=True)
    return data


# LEGACY ARCHIVE HANDLING

def move_to_root_folder(folder):
    """Move nested regular files to an archive extraction root."""
    base = Path(folder)
    for file_path in tuple(base.rglob("*")):
        if file_path.is_file() and file_path.parent != base:
            destination = base / file_path.name
            if destination.exists():
                raise FileExistsError(f"Archive contains duplicate filename: {file_path.name}")
            shutil.move(file_path, destination)
    for directory in sorted(
        (path for path in base.rglob("*") if path.is_dir()), reverse=True
    ):
        directory.rmdir()


def untar_file(file_name, out_folder=None, mode="r:bz2", move_to_root=False):
    """Safely extract and then remove a legacy tar archive.

    The `mode` argument is retained for compatibility; archive compression is detected
    automatically.
    """
    del mode
    source = Path(file_name)
    destination = source.parent if out_folder is None else Path(out_folder)
    safe_extract_tar(source, destination)
    source.unlink()
    if move_to_root:
        move_to_root_folder(destination)


def decompress_bz2(filepath):
    """Decompress a `.bz2` file and return its output path as a string."""
    return str(_decompress_bz2(filepath))


def decompress_gz(filename: str):
    """Decompress a `.gz` file and return its output path as a string."""
    if not filename.endswith(".gz"):
        return filename
    return str(decompress_gzip(filename))


def download_http(url, destination, auth=None):
    """Download an HTTP object with bounded retries and an atomic local write."""
    with HTTPTransport() as transport:
        transport.download(url, destination, auth=auth)


def check_download(
    destination: str,
    min_size: float | None = None,
    missing_action: str = "error",
) -> tuple[int, str]:
    """Report whether a local download exists and meets an optional minimum size."""
    del missing_action
    if not os.path.isfile(destination):
        return 1, f"File {destination} not found"
    if min_size is not None and os.path.getsize(destination) < min_size:
        return 2, f"File {destination} is smaller than {min_size} bytes"
    return 0, f"File {destination} downloaded correctly"


def handle_missing(level: str, specs: dict | None = None):
    """Apply the legacy error, warning, or ignore missing-data policy."""
    options = format_dict({} if specs is None else specs)
    if level.lower() in ["e", "error"]:
        logger.error("data not available: %s", options)
        raise FileNotFoundError()
    if level.lower() in ["w", "warn", "warning"]:
        logger.warning("data not available: %s", options)
    elif level.lower() not in ["i", "ignore"]:
        raise ValueError(f"Invalid missing data error level: {level}")
