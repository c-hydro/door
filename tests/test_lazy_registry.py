"""Tests for lazy built-in source registration and compatibility exports."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from door.base_downloaders import LegacyDownloader
from door.legacy_sources import available_sources, registry

EXPECTED_SOURCES = (
    "CDSE",
    "CDSE-S3",
    "CHRS",
    "DROPS2",
    "E-OBS",
    "EDOGDO",
    "GLOFAS",
    "GRACE",
    "HSAF",
    "ICON",
    "JAXA",
    "LSA-SAF",
    "MERRA2",
    "MODIS",
    "NOAA",
    "VIIRS",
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
            "for name in sys.modules if name.startswith('door.legacy_sources.')))"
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


def test_import_door_keeps_ecmwf_adapter_and_optional_sdk_lazy():
    repository = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(repository / "src")
    command = [
        sys.executable,
        "-c",
        (
            "import sys; import door; "
            "print('door.sources.ecmwf_opendata' in sys.modules, "
            "'ecmwf.opendata' in sys.modules)"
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

    assert completed.stdout.strip() == "False False"


def test_import_door_keeps_cds_adapter_and_optional_sdk_lazy():
    repository = Path(__file__).resolve().parents[1]
    environment = os.environ.copy()
    environment["PYTHONPATH"] = str(repository / "src")
    command = [
        sys.executable,
        "-c",
        (
            "import sys; import door; "
            "print('door.sources.cds' in sys.modules, 'cdsapi' in sys.modules)"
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

    assert completed.stdout.strip() == "False False"


def test_registry_preserves_all_legacy_source_keys():
    assert available_sources() == EXPECTED_SOURCES


def test_package_exports_are_explicit_and_keep_downloader_alias():
    import door

    assert door.Downloader is door.DOORDownloader
    assert door.__all__ == [
        "DOORDownloader",
        "DataRepresentation",
        "Downloader",
        "LegacyDownloader",
        "available_sources",
        *registry.SOURCE_CLASS_NAMES,
    ]


def test_factory_loads_known_legacy_source_case_insensitively():
    downloader_class = LegacyDownloader.get_subclass("noaa")

    assert downloader_class.__name__ == "NOAADownloader"
    assert LegacyDownloader.subclasses["NOAA"] is downloader_class


def test_package_source_discovery_includes_migrated_and_legacy_sources():
    import door

    assert door.available_sources()[0] == "CHIRPS"
    assert set(door.available_sources()) == {
        "CHIRPS",
        "JRA",
        "CDS",
        "ecmwf-opendata",
        *EXPECTED_SOURCES,
    }


def test_legacy_sources_module_preserves_lazy_class_export():
    from door.legacy_sources import NOAADownloader

    assert NOAADownloader.source == "NOAA"


def test_missing_source_dependency_has_actionable_extra(monkeypatch):
    def missing_dependency(_module_name):
        raise ModuleNotFoundError("No module named 'cdsapi'", name="cdsapi")

    monkeypatch.setattr(registry, "import_module", missing_dependency)

    with pytest.raises(ModuleNotFoundError, match=r"pip install cima-door\[cds\]"):
        registry.load_source("GLOFAS")


@pytest.mark.parametrize("source", ["", "not-a-source"])
def test_unknown_source_is_rejected(source):
    with pytest.raises(ValueError, match="Invalid data source"):
        registry.load_source(source)
