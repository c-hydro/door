"""Helpers for genuine JSON-to-provider-to-persistence live tests."""

import datetime as dt
import json
from pathlib import Path

import numpy as np
import rioxarray
from d3tools import WorkflowDefinition
from d3tools.timestepping import TimeRange


def load_example_workflow(example_name, output_root):
    """Load a maintained example while replacing only its output root."""
    example = Path("workflow_examples/option_files") / example_name
    configuration = json.loads(example.read_text())
    destination = configuration["DATASETS"]["destination"]
    destination["path"] = str(output_root / destination["path"])
    return WorkflowDefinition(configuration)


def discover_latest_timestep(workflow):
    """Resolve provider availability through the example's configured facade."""
    downloader = workflow.workflow_sections[0].value
    source = downloader._resolve_data_source()
    reference = dt.datetime.now().replace(microsecond=0)
    request = downloader.build_request(TimeRange(reference, reference))
    return source.get_last_published_ts(source.resolve_request(request))


def run_latest_workflow(example_name, output_root):
    """Discover and persist the newest provider timestep for one JSON example."""
    workflow = load_example_workflow(example_name, output_root)
    latest = discover_latest_timestep(workflow)
    workflow.run(start=latest.start, end=latest.end)
    return latest, sorted(output_root.rglob("*.tif"))


def assert_valid_geotiffs(outputs, expected_count):
    """Verify live workflow outputs contain usable geographic raster data."""
    assert len(outputs) == expected_count
    for output in outputs:
        assert output.is_file()
        with rioxarray.open_rasterio(output, masked=True) as written:
            assert written.rio.crs.to_epsg() == 4326
            assert written.dims == ("band", "y", "x")
            assert written.size > 0
            assert np.isfinite(written.values).any()
