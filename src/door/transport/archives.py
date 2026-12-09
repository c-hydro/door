"""Safe archive extraction and atomic single-file decompression."""

import bz2
import gzip
import os
import shutil
import tarfile
import zipfile
from pathlib import Path

from door.core.errors import DataContentError


def _safe_member_path(destination: Path, member_name: str) -> Path:
    target = (destination / member_name).resolve()
    try:
        target.relative_to(destination.resolve())
    except ValueError as error:
        raise DataContentError(f"Archive member escapes destination: {member_name}") from error
    return target


def safe_extract_tar(source: str | Path, destination: str | Path) -> tuple[Path, ...]:
    """Extract a tar archive without permitting path traversal or unsafe links."""
    source_path = Path(source)
    destination_path = Path(destination)
    destination_path.mkdir(parents=True, exist_ok=True)
    try:
        with tarfile.open(source_path, "r:*") as archive:
            members = archive.getmembers()
            for member in members:
                _safe_member_path(destination_path, member.name)
                if member.issym() or member.islnk():
                    raise DataContentError(
                        f"Archive links are not accepted: {member.name}"
                    )
            archive.extractall(destination_path, members=members, filter="data")
    except (tarfile.TarError, OSError) as error:
        raise DataContentError(f"Could not extract tar archive {source_path}") from error
    return tuple(destination_path / member.name for member in members)


def safe_extract_zip(source: str | Path, destination: str | Path) -> tuple[Path, ...]:
    """Extract a zip archive without permitting path traversal."""
    source_path = Path(source)
    destination_path = Path(destination)
    destination_path.mkdir(parents=True, exist_ok=True)
    try:
        with zipfile.ZipFile(source_path) as archive:
            members = archive.infolist()
            for member in members:
                _safe_member_path(destination_path, member.filename)
            archive.extractall(destination_path, members=members)
    except (zipfile.BadZipFile, OSError) as error:
        raise DataContentError(f"Could not extract zip archive {source_path}") from error
    return tuple(destination_path / member.filename for member in members)


def decompress_gzip(source: str | Path, destination: str | Path | None = None) -> Path:
    """Decompress a gzip file to an atomically replaced destination."""
    source_path = Path(source)
    if destination is None:
        if source_path.suffix != ".gz":
            raise ValueError("A destination is required when the source does not end in .gz")
        destination = source_path.with_suffix("")
    return _decompress(source_path, Path(destination), gzip.open)


def decompress_bz2(source: str | Path, destination: str | Path | None = None) -> Path:
    """Decompress a bzip2 file to an atomically replaced destination."""
    source_path = Path(source)
    if destination is None:
        if source_path.suffix != ".bz2":
            raise ValueError("A destination is required when the source does not end in .bz2")
        destination = source_path.with_suffix("")
    return _decompress(source_path, Path(destination), bz2.open)


def _decompress(source: Path, destination: Path, opener) -> Path:
    partial = destination.with_name(f".{destination.name}.part")
    destination.parent.mkdir(parents=True, exist_ok=True)
    try:
        with opener(source, "rb") as input_stream, partial.open("wb") as output_stream:
            shutil.copyfileobj(input_stream, output_stream)
            output_stream.flush()
            os.fsync(output_stream.fileno())
        os.replace(partial, destination)
    except (OSError, EOFError) as error:
        partial.unlink(missing_ok=True)
        raise DataContentError(f"Could not decompress {source}") from error
    return destination
