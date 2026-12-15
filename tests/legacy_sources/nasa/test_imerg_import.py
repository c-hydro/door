"""Tests for side-effect-free NASA source imports."""

import importlib
import os
import sys


def test_nasa_package_import_does_not_scan_filesystem(monkeypatch):
    """Import the experimental adapter without running operational scans."""

    original_isfile = os.path.isfile

    def reject_operational_scan(path):
        if "CAMBOGIA_LAOS" in str(path):
            raise AssertionError(f"unexpected import-time filesystem scan: {path}")
        return original_isfile(path)

    monkeypatch.setattr("os.path.isfile", reject_operational_scan)
    sys.modules.pop("door.legacy_sources.nasa.imerg_downloader", None)
    sys.modules.pop("door.legacy_sources.nasa", None)

    nasa = importlib.import_module("door.legacy_sources.nasa")

    assert nasa.__all__ == ["IMERGDownloader"]
    assert nasa.IMERGDownloader.__name__ == "IMERGDownloader"
