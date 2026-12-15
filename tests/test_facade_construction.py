"""Tests for the provider-independent DOORDownloader construction seam."""

from door.base_downloaders import LegacyDownloader
from door.core import (
    DataSource,
    DataSourceRegistry,
    DownloadResult,
    ProductCapabilities,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)
from door.core.downloader import DOORDownloader


class _SyntheticSource(DataSource):
    capabilities = SourceCapabilities(
        source="SYNTHETIC",
        aliases=("synthetic-alias",),
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("rain",),
                temporal=TemporalCapabilities(frequencies=()),
            ),
        ),
    )

    def _fetch(self, request):
        return DownloadResult(lambda context: ())


def _registry(constructions):
    class RecordingSource(_SyntheticSource):
        def __init__(self):
            constructions.append("constructed")

    registry = DataSourceRegistry()
    registry.register(
        "SYNTHETIC",
        lambda: RecordingSource,
        aliases=("synthetic-alias",),
    )
    return registry


def test_direct_facade_construction_defers_source_creation_and_copies_defaults():
    constructions = []
    registry = _registry(constructions)
    variables = ["rain"]
    options = {"retry": {"attempts": 2}}

    downloader = DOORDownloader(
        source="synthetic-alias",
        source_registry=registry,
        variables=variables,
        options=options,
    )
    variables.append("temperature")
    options["retry"]["attempts"] = 5

    assert downloader._contract_source == "SYNTHETIC"
    assert downloader._request_defaults["variables"] == ["rain"]
    assert downloader._request_defaults["options"] == {"retry": {"attempts": 2}}
    assert constructions == []

    first = downloader._resolve_data_source()
    second = downloader._resolve_data_source()

    assert isinstance(first, _SyntheticSource)
    assert second is first
    assert constructions == ["constructed"]


def test_from_options_uses_new_contract_registry_without_legacy_subclass(monkeypatch):
    constructions = []
    registry = _registry(constructions)
    monkeypatch.setattr(DOORDownloader, "_new_contract_registry", registry)
    configuration = {
        "source": "SYNTHETIC",
        "product": None,
        "variables": ["rain"],
        "options": {"timeout": 30},
    }

    downloader = DOORDownloader.from_options(configuration)

    assert type(downloader) is DOORDownloader
    assert downloader._contract_source == "SYNTHETIC"
    assert downloader._request_defaults["variables"] == ["rain"]
    assert downloader._request_defaults["options"] == {"timeout": 30}
    assert constructions == []


def test_unregistered_source_still_uses_legacy_factory(monkeypatch):
    registry = DataSourceRegistry()
    monkeypatch.setattr(DOORDownloader, "_new_contract_registry", registry)

    downloader = DOORDownloader.from_options("LEGACY")

    assert isinstance(downloader, _LegacySource)
    assert not isinstance(downloader, DOORDownloader)


def test_facade_and_legacy_bases_expose_distinct_protocols():
    assert not hasattr(DOORDownloader, "_get_data_ts")
    assert not hasattr(DOORDownloader, "_loop_timesteps_and_save_data")
    assert not hasattr(LegacyDownloader, "fetch")
    assert not issubclass(LegacyDownloader, DOORDownloader)
    assert not issubclass(DOORDownloader, LegacyDownloader)


class _LegacySource(LegacyDownloader):
    source = "LEGACY"

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return ()
