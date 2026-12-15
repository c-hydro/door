"""Release gate requiring end-to-end coverage for stable migrated sources."""

from pathlib import Path

from door.core import SupportStatus, data_source_registry

END_TO_END_TESTS = {
    "CHIRPS": Path(__file__).with_name("test_chirps_workflow.py"),
}


def test_every_stable_source_has_an_end_to_end_test():
    stable_sources = {
        source
        for source in data_source_registry.available_sources()
        if data_source_registry.create(source).source_capabilities().status
        is SupportStatus.STABLE
    }

    assert stable_sources <= END_TO_END_TESTS.keys()
    assert all(END_TO_END_TESTS[source].is_file() for source in stable_sources)
