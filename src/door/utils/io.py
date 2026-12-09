"""Compatibility file helpers backed by the shared safe transport utilities."""

import logging
import os
import shutil
from pathlib import Path

from d3tools.parse.parse_utils import format_dict

from door.transport import (
    HTTPTransport,
    decompress_gzip,
    safe_extract_tar,
)
from door.transport import (
    decompress_bz2 as _decompress_bz2,
)

logger = logging.getLogger(__name__)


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
