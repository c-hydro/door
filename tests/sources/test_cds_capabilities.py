"""Static and compatibility tests for the migrated CDS ERA5 source."""

import datetime as dt
import json
from pathlib import Path

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door import DOORDownloader
from door.core import (
    CredentialMechanism,
    DataRepresentation,
    DownloadRequest,
    SupportStatus,
    UnsupportedSelectionError,
    data_source_registry,
)
from door.legacy_sources.registry import available_sources as legacy_sources
from door.sources.cds import CDSDataSource, translate_legacy_configuration


def _request(**overrides):
    values = {
        "product": "era5",
        "variables": ("precipitation", "temperature_2m"),
        "time": TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 1, 23, 59)),
        "bounds": BoundingBox(-10, -10, 10, 10),
    }
    values.update(overrides)
    return DownloadRequest(**values)


def test_capabilities_describe_both_experimental_era5_products():
    capabilities = CDSDataSource.source_capabilities()
    era5, era5_land = capabilities.products

    assert capabilities.source == "CDS"
    assert capabilities.aliases == ("ERA5",)
    assert capabilities.status is SupportStatus.EXPERIMENTAL
    assert capabilities.credential_mechanisms == (
        CredentialMechanism.PROVIDER_NATIVE,
    )
    assert capabilities.optional_dependency_group == "cds"
    assert era5.name == "era5"
    assert era5.default
    assert era5_land.name == "era5-land"
    assert not era5_land.default
    assert era5.spatial.resolutions == (0.25,)
    assert era5_land.spatial.resolutions == (0.1,)
    assert era5.variables == (
        "precipitation",
        "temperature_2m",
        "solar_radiation_downwards",
        "relative_humidity_2m",
        "windspeed_10m",
        "windspeed_10m_x",
        "windspeed_10m_y",
    )
    assert era5.representations == (
        DataRepresentation.SEPARATE,
        DataRepresentation.DATASET,
    )


@pytest.mark.parametrize("frequency", ["hourly", "daily", "dekads", "monthly"])
def test_all_agreed_frequencies_validate(frequency):
    CDSDataSource().resolve_request(_request(temporal_frequency=frequency))


def test_defaults_and_multiple_aggregations_are_resolved():
    source = CDSDataSource()

    defaulted = source.resolve_request(_request())
    multiple = source.resolve_request(
        _request(aggregations={"temperature_2m": ("min", "max", "mean")})
    )

    assert defaulted.temporal_frequency == "m"
    assert defaulted.aggregations == {
        "precipitation": ("sum",),
        "temperature_2m": ("mean",),
    }
    assert multiple.aggregations["temperature_2m"] == ("min", "max", "mean")


def test_unsupported_precipitation_mean_is_rejected():
    with pytest.raises(UnsupportedSelectionError, match="unsupported aggregation"):
        CDSDataSource().resolve_request(
            _request(aggregations={"precipitation": "mean"})
        )


def test_cds_is_registered_with_era5_alias_only_on_new_path():
    assert data_source_registry.canonical_source("cds") == "CDS"
    assert data_source_registry.canonical_source("era5") == "CDS"
    assert "ERA5" not in legacy_sources()
    assert isinstance(data_source_registry.create("ERA5"), CDSDataSource)


def test_legacy_configuration_translation_maps_product_variables_and_frequency():
    translated = translate_legacy_configuration(
        {
            "product": "reanalysis-era5-single-levels",
            "options": {
                "variables": ["total_precipitation", "2m_temperature"],
                "agg_method": ["sum", ["mean", "min", "max"]],
                "ts_per_year": 12,
                "ts_per_year_agg": 365,
                "interp": False,
            },
        }
    )

    assert translated == {
        "product": "era5",
        "variables": ("precipitation", "temperature_2m"),
        "aggregations": {
            "precipitation": "sum",
            "temperature_2m": ["mean", "min", "max"],
        },
        "temporal_frequency": "d",
    }


def test_legacy_translation_rejects_ambiguous_frequency():
    with pytest.raises(ValueError, match="8760, 365, 36, or 12"):
        translate_legacy_configuration({"options": {"ts_per_year_agg": 52}})


def test_workflow_example_builds_modern_daily_request():
    example = Path("workflow_examples/option_files/era5_example.json")
    configuration = json.loads(example.read_text())["DOOR_DOWNLOADER"]
    configuration["product"] = "era5"
    configuration["destination"] = {"path": "/tmp", "filename": "era5.tif"}

    downloader = DOORDownloader.from_options(configuration)
    request = downloader.build_request([dt.datetime(2024, 1, 1)])

    assert type(downloader) is DOORDownloader
    assert request.product == "era5"
    assert request.variables == ("temperature_2m",)
    assert request.temporal_frequency == "d"
    assert request.aggregations == {
        "temperature_2m": ("mean", "max", "min")
    }
