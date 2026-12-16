"""Release gate requiring end-to-end coverage for stable migrated sources."""

from pathlib import Path

from door.core import DataSource, SupportStatus, data_source_registry

END_TO_END_TESTS = {
    "CHIRPS": Path(__file__).with_name("test_chirps_workflow.py"),
}
LIVE_HEALTH_TESTS = {
    "CHIRPS": Path(__file__).parents[1] / "live" / "test_chirps_health.py",
}


def _stable_sources():
    sources = {
        source: data_source_registry.create(source)
        for source in data_source_registry.available_sources()
    }
    return {
        name: adapter
        for name, adapter in sources.items()
        if adapter.source_capabilities().status is SupportStatus.STABLE
    }


def test_every_stable_source_has_an_end_to_end_test():
    stable_sources = _stable_sources()

    assert stable_sources.keys() <= END_TO_END_TESTS.keys()
    assert all(END_TO_END_TESTS[source].is_file() for source in stable_sources)


def test_every_stable_source_has_live_availability_discovery_and_health_test():
    stable_sources = _stable_sources()

    assert stable_sources.keys() <= LIVE_HEALTH_TESTS.keys()
    assert all(LIVE_HEALTH_TESTS[source].is_file() for source in stable_sources)
    assert all(
        type(source).get_last_published_ts is not DataSource.get_last_published_ts
        for source in stable_sources.values()
    )
