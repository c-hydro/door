"""Coverage gates for every provider-independent migrated source."""

from pathlib import Path

from door.core import DataSource, SupportStatus, data_source_registry

_TESTS = Path(__file__).parent
_LIVE_TESTS = _TESTS.parent / "live"

OFFLINE_COMPLETE_PATH_TESTS = {
    "CHIRPS": _TESTS / "test_chirps_workflow.py",
    "JRA": _TESTS / "test_jra_workflow.py",
    "ecmwf-opendata": _TESTS / "test_ecmwf_opendata_direct.py",
    "CDS": _TESTS / "test_cds_era5_workflow.py",
}
LIVE_END_TO_END_TESTS = {
    "CHIRPS": _LIVE_TESTS / "test_chirps_end_to_end.py",
    "JRA": _LIVE_TESTS / "test_jra_end_to_end.py",
    "ecmwf-opendata": _LIVE_TESTS / "test_ecmwf_opendata_end_to_end.py",
    "CDS": _LIVE_TESTS / "test_cds_end_to_end.py",
}
LIVE_HEALTH_TESTS = {
    "CHIRPS": _LIVE_TESTS / "test_chirps_health.py",
    "JRA": _LIVE_TESTS / "test_jra_health.py",
    "ecmwf-opendata": _LIVE_TESTS / "test_ecmwf_opendata_health.py",
    "CDS": _LIVE_TESTS / "test_cds_health.py",
}


def _migrated_sources():
    return {
        source: data_source_registry.create(source)
        for source in data_source_registry.available_sources()
    }


def test_every_migrated_source_has_offline_and_live_complete_path_tests():
    migrated_sources = _migrated_sources()

    assert migrated_sources.keys() == OFFLINE_COMPLETE_PATH_TESTS.keys()
    assert migrated_sources.keys() == LIVE_END_TO_END_TESTS.keys()
    assert all(path.is_file() for path in OFFLINE_COMPLETE_PATH_TESTS.values())
    assert all(path.is_file() for path in LIVE_END_TO_END_TESTS.values())


def test_every_stable_source_has_live_availability_discovery_and_health_test():
    stable_sources = {
        name: source
        for name, source in _migrated_sources().items()
        if source.source_capabilities().status is SupportStatus.STABLE
    }

    assert stable_sources.keys() <= LIVE_HEALTH_TESTS.keys()
    assert all(LIVE_HEALTH_TESTS[source].is_file() for source in stable_sources)
    assert all(
        type(source).get_last_published_ts is not DataSource.get_last_published_ts
        for source in stable_sources.values()
    )
