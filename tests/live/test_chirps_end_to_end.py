"""Genuine live JSON-to-persistence coverage for CHIRPS."""

import os

import pytest

from tests.live.workflow_support import assert_valid_geotiffs, run_latest_workflow

pytestmark = pytest.mark.skipif(
    os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
    reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
)


def test_latest_chirps_timestep_runs_from_json_to_saved_geotiff(tmp_path):
    latest, outputs = run_latest_workflow("chirps3_example.json", tmp_path)

    assert_valid_geotiffs(outputs, expected_count=1)
    assert outputs[0].name.endswith(f"{latest.start:%Y%m%d}.tif")
