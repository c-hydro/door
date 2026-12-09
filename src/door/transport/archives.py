"""Compatibility aliases for :mod:`door.utils.archives`."""

from door.utils.archives import (
    decompress_bz2,
    decompress_gzip,
    safe_extract_tar,
    safe_extract_zip,
)

__all__ = ["decompress_bz2", "decompress_gzip", "safe_extract_tar", "safe_extract_zip"]
