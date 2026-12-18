"""Tests for routing ECMWF Open Data through the migrated registry."""

import datetime as dt

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door import DOORDownloader
from door.core import data_source_registry
from door.legacy_sources.registry import available_sources as legacy_sources
from door.sources.ecmwf_opendata import ECMWFOpenDataSource


def test_ecmwf_is_registered_only_in_the_new_contract_registry():
    assert (
        data_source_registry.canonical_source("ECMWF-OPENDATA")
        == "ecmwf-opendata"
    )
    assert "ecmwf-opendata" not in legacy_sources()
    assert isinstance(
        data_source_registry.create("ecmwf-opendata"), ECMWFOpenDataSource
    )


def test_facade_defaults_all_variables_without_constructing_legacy_downloader():
    downloader = DOORDownloader.from_options(
        {
            "source": "ecmwf-opendata",
            "product": "ifs-control",
            "bounds": [-1, -1, 1, 1],
        }
    )
    request = downloader.build_request(
        TimeRange(dt.datetime(2026, 12, 17), dt.datetime(2026, 12, 17, 6))
    )

    assert type(downloader) is DOORDownloader
    assert request.variables == (
        "precipitation",
        "temperature_2m",
        "solar_radiation_downwards",
        "relative_humidity_2m",
        "windspeed_10m",
        "windspeed_10m_x",
        "windspeed_10m_y",
    )
    assert request.bounds.bbox == BoundingBox(-1, -1, 1, 1).bbox


def test_import_door_keeps_ecmwf_provider_module_lazy():
    loader = data_source_registry._registrations["ecmwf-opendata"].loader

    assert loader.__module__ == "door.sources"
