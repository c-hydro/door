"""Genuine live JSON-to-persistence coverage for CDS ERA5."""

import os
from pathlib import Path

import pytest

from tests.live.workflow_support import assert_valid_geotiffs, run_latest_workflow

pytestmark = [
    pytest.mark.skipif(
        os.environ.get("DOOR_LIVE_SOURCE_TESTS") != "1",
        reason="set DOOR_LIVE_SOURCE_TESTS=1 to contact live providers",
    ),
    pytest.mark.skipif(
        not Path.home().joinpath(".cdsapirc").is_file(),
        reason="live CDS checks require provider-native .cdsapirc credentials",
    ),
]


def test_latest_era5_day_runs_from_json_to_saved_geotiffs(tmp_path):
    latest, outputs = run_latest_workflow("era5_example.json", tmp_path)

    assert_valid_geotiffs(outputs, expected_count=3)
    assert {output.parent.name for output in outputs} == {"Tmean", "Tmax", "Tmin"}
    assert all(output.name.endswith(f"{latest.start:%Y%m%d}.tif") for output in outputs)
