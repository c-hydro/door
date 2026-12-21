"""Genuine live JSON-to-persistence coverage for JRA-3Q."""

import os

import pytest

from tests.live.workflow_support import assert_valid_geotiffs, run_latest_workflow

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def test_latest_jra_timestep_runs_from_json_to_saved_geotiffs(tmp_path):
    latest, outputs = run_latest_workflow("jra-3Q_example.json", tmp_path)

    assert_valid_geotiffs(outputs, expected_count=4)
    assert {output.parent.parent.name for output in outputs} == {
        "precipitation",
        "temperature",
    }
    assert {output.stem.rsplit("_", 2)[-2] for output in outputs} == {
        "sum",
        "min",
        "max",
        "mean",
    }
    assert all(output.name.endswith(f"{latest.start:%Y%m%d}.tif") for output in outputs)
