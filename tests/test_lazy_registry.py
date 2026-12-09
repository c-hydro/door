"""Tests for lazy built-in source registration and compatibility exports."""

from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys

import pytest

from door.base_downloaders import DOORDownloader
from door.data_sources import available_sources
from door.data_sources import registry


EXPECTED_SOURCES = (
    "CDSE",
    "CDSE-S3",
    "CHIRPS",
    "CHRS",
    "DROPS2",
    "E-OBS",
    "EDOGDO",
    "ERA5",
    "GLOFAS",
    "GRACE",
    "HSAF",
    "ICON",
    "JAXA",
    "JRA",
    "LSA-SAF",
    "MERRA2",
    "MODIS",
    "NOAA",
    "VIIRS",
    "ecmwf-opendata",
)


def test_import_door_does_not_import_provider_modules():
    """A base import must not import any concrete provider module."""
    repository = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(repository / "src")
    command = [
        sys.executable,
        "-c",
        (
            "import sys; import door; "
            "print(any(name.endswith('_downloader') "
            "for name in sys.modules if name.startswith('door.data_sources.')))"
        ),
    ]

    completed = subprocess.run(
        command,
        cwd=repository,
        env=environment,
        check=True,
        capture_output=True,
        text=True,
    )

    assert completed.stdout.strip() == "False"


def test_registry_preserves_all_legacy_source_keys():
    assert available_sources() == EXPECTED_SOURCES


def test_factory_loads_known_source_case_insensitively():
    downloader_class = DOORDownloader.get_subclass("chirps")

    assert downloader_class.__name__ == "CHIRPSDownloader"
    assert DOORDownloader.subclasses["CHIRPS"] is downloader_class


def test_data_sources_module_preserves_lazy_class_export():
    from door.data_sources import NOAADownloader

    assert NOAADownloader.source == "NOAA"


def test_missing_source_dependency_has_actionable_extra(monkeypatch):
    def missing_dependency(_module_name):
        raise ModuleNotFoundError("No module named 'cdsapi'", name="cdsapi")

    monkeypatch.setattr(registry, "import_module", missing_dependency)

    with pytest.raises(ModuleNotFoundError, match=r"pip install door\[cds\]"):
        registry.load_source("ERA5")


@pytest.mark.parametrize("source", ["", "not-a-source"])
def test_unknown_source_is_rejected(source):
    with pytest.raises(ValueError, match="Invalid data source"):
        registry.load_source(source)
