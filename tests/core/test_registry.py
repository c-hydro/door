"""Tests for lazy provider-independent source registration."""

import pytest

from door.core import (
    ConfigurationError,
    DataSource,
    DataSourceRegistry,
    DownloadResult,
    ProductCapabilities,
    SourceCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)


def _capabilities(source="SYNTHETIC", aliases=("synthetic-alias",)):
    return SourceCapabilities(
        source=source,
        aliases=aliases,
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


class _SyntheticSource(DataSource):
    capabilities = _capabilities()

    def _fetch(self, request):
        return DownloadResult(lambda context: ())


def test_registration_resolves_canonical_key_and_alias_without_construction():
    registry = DataSourceRegistry()
    constructions = []

    class RecordingSource(_SyntheticSource):
        def __init__(self):
            constructions.append("constructed")

    registry.register(
        "SYNTHETIC",
        lambda: RecordingSource,
        aliases=("synthetic-alias",),
    )

    assert registry.canonical_source("synthetic-alias") == "SYNTHETIC"
    assert registry.available_sources() == ("SYNTHETIC",)
    assert constructions == []


def test_create_loads_only_the_selected_source_and_returns_a_fresh_adapter():
    registry = DataSourceRegistry()
    loads = []

    def load_source():
        loads.append("loaded")
        return _SyntheticSource

    registry.register(
        "SYNTHETIC",
        load_source,
        aliases=("synthetic-alias",),
    )

    first = registry.create("synthetic-alias")
    second = registry.create("SYNTHETIC")

    assert isinstance(first, _SyntheticSource)
    assert isinstance(second, _SyntheticSource)
    assert first is not second
    assert loads == ["loaded", "loaded"]


def test_registration_rejects_alias_collisions():
    registry = DataSourceRegistry()
    registry.register(
        "SYNTHETIC",
        lambda: _SyntheticSource,
        aliases=("synthetic-alias",),
    )

    class ConflictingSource(_SyntheticSource):
        capabilities = _capabilities("OTHER", ("synthetic",))

    with pytest.raises(ConfigurationError, match="already registered"):
        registry.register("OTHER", lambda: ConflictingSource, aliases=("synthetic",))


def test_registration_rejects_invalid_loader():
    registry = DataSourceRegistry()

    with pytest.raises(ConfigurationError, match="loader"):
        registry.register("SYNTHETIC", None)


def test_create_rejects_loader_that_does_not_return_a_data_source():
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: object)

    with pytest.raises(TypeError, match="factory"):
        registry.create("SYNTHETIC")


def test_unknown_source_is_rejected_without_calling_registered_loader():
    registry = DataSourceRegistry()
    registry.register("SYNTHETIC", lambda: _SyntheticSource)

    with pytest.raises(ValueError, match="Invalid data source"):
        registry.create("unknown")


def test_source_owned_configuration_translation_is_lazy_and_detached():
    registry = DataSourceRegistry()
    calls = []

    def translate(configuration):
        calls.append(dict(configuration))
        return {**configuration, "variables": ["rain"]}

    registry.register(
        "SYNTHETIC",
        lambda: _SyntheticSource,
        configuration_translator=translate,
    )
    original = {"options": {"retry": True}}

    translated = registry.translate_configuration("synthetic", original)

    assert translated == {
        "options": {"retry": True},
        "variables": ["rain"],
    }
    assert original == {"options": {"retry": True}}
    assert calls == [original]
