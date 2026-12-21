"""Offline workflow-to-persistence coverage for migrated CHIRPS."""

import json
from pathlib import Path

import numpy as np
import rioxarray
import xarray as xr
from d3tools import WorkflowDefinition

from door.core import PublicationState


def test_chirps_example_runs_through_fetch_and_persistence(monkeypatch, tmp_path):
    example = Path("workflow_examples/option_files/chirps3_example.json")
    configuration = json.loads(example.read_text())
    destination = configuration["DATASETS"]["destination"]
    destination["path"] = str(tmp_path / "%Y")

    provider_calls = []

    def retrieve(ftp, candidate_assets, bounds, workspace):
        provider_calls.append((ftp, candidate_assets, bounds, workspace))
        data = xr.DataArray(
            [[[1.0, -9999.0], [3.0, 4.0]]],
            dims=("band", "y", "x"),
            coords={"band": [1], "y": [41.25, 40.75], "x": [8.25, 8.75]},
        )
        data.rio.set_spatial_dims(x_dim="x", y_dim="y", inplace=True)
        data.rio.write_crs("EPSG:4326", inplace=True)
        return data, PublicationState.FINAL, candidate_assets[0][1]

    monkeypatch.setattr("door.sources.chirps._retrieve_data", retrieve)

    workflow = WorkflowDefinition(configuration)
    workflow.run(start="2023-01-01", end="2023-01-01")

    output = tmp_path / "2023" / "CHIRPS-precip1d_sample_20230101.tif"
    assert output.is_file()
    assert len(provider_calls) == 1
    with rioxarray.open_rasterio(output, masked=True) as written:
        assert written.rio.crs.to_epsg() == 4326
        assert np.isnan(written.rio.nodata)
        np.testing.assert_allclose(
            written.values,
            [[[1.0, np.nan], [3.0, 4.0]]],
            equal_nan=True,
        )
