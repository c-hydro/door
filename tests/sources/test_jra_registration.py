"""Tests for JRA registration and legacy configuration translation."""

import datetime as dt
import json
from pathlib import Path

import pytest

from door import DOORDownloader
from door.core import data_source_registry
from door.legacy_sources.registry import available_sources as legacy_sources
from door.sources.jra import JRADataSource, translate_legacy_configuration


def test_jra_is_registered_only_in_the_new_contract_registry():
    assert data_source_registry.canonical_source("jra") == "JRA"
    assert "JRA" not in legacy_sources()
    assert isinstance(data_source_registry.create("JRA"), JRADataSource)


def test_legacy_workflow_example_builds_multi_aggregation_request():
    example = Path("workflow_examples/option_files/jra-3Q_example.json")
    configuration = json.loads(example.read_text())["DOOR_DOWNLOADER"]
    configuration["source"] = "JRA"
    configuration["product"] = "jra-3q"
    configuration["destination"] = {"path": "/tmp", "filename": "jra.tif"}

    downloader = DOORDownloader.from_options(configuration)
    request = downloader.build_request([dt.datetime(2024, 1, 1)])

    assert type(downloader) is DOORDownloader
    assert request.product == "jra-3q"
    assert request.variables == ("precipitation", "temperature")
    assert request.temporal_frequency == "d"
    assert request.aggregations == {
        "precipitation": ("sum",),
        "temperature": ("min", "max", "mean"),
    }


def test_legacy_translation_rejects_other_resolutions():
    with pytest.raises(ValueError, match="only 0.375"):
        translate_legacy_configuration({"options": {"resolution": 1.25}})


def test_legacy_translation_preserves_unrelated_operational_options():
    translated = translate_legacy_configuration(
        {"options": {"resolution": 0.375, "timeout_hint": 20}}
    )

    assert translated == {"options": {"timeout_hint": 20}}
