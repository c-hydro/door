"""Tests for routing CHIRPS through the migrated-source registry."""

import datetime as dt
import json
from pathlib import Path

from door import DOORDownloader
from door.core import data_source_registry
from door.legacy_sources.registry import available_sources as legacy_sources
from door.sources.chirps import CHIRPSDataSource


def test_chirps_is_registered_only_in_the_new_contract_registry():
    assert data_source_registry.canonical_source("chirps") == "CHIRPS"
    assert "CHIRPS" not in legacy_sources()
    assert isinstance(data_source_registry.create("CHIRPS"), CHIRPSDataSource)


def test_workflow_example_builds_new_facade_and_defaults_all_variables():
    example = Path("workflow_examples/option_files/chirps3_example.json")
    configuration = json.loads(example.read_text())["DOOR_DOWNLOADER"]
    configuration["destination"] = {"path": "/tmp", "filename": "chirps.tif"}

    downloader = DOORDownloader.from_options(configuration)
    request = downloader.build_request([dt.datetime(2023, 1, 1)])

    assert type(downloader) is DOORDownloader
    assert downloader._contract_source == "CHIRPS"
    assert request.variables == ("precipitation",)
    assert request.temporal_frequency == "d"
