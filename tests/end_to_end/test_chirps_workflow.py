"""End-to-end coverage for the migrated CHIRPS d3tools workflow."""

import json
import logging
from pathlib import Path

import numpy as np
import pytest
import rioxarray
import xarray as xr
from d3tools import WorkflowDefinition

from door.core import PublicationState


@pytest.fixture(autouse=True)
def _restore_logging_configuration():
    root_state = (list(logging.root.handlers), logging.root.level)
    logger_states = {
        name: (list(logger.handlers), logger.level, logger.propagate, logger.disabled)
        for name, logger in logging.root.manager.loggerDict.items()
        if isinstance(logger, logging.Logger)
    }
    yield
    logging.root.handlers = root_state[0]
    logging.root.setLevel(root_state[1])
    for name, logger in logging.root.manager.loggerDict.items():
        if isinstance(logger, logging.Logger) and name not in logger_states:
            logger.handlers = []
            logger.setLevel(logging.NOTSET)
            logger.propagate = True
            logger.disabled = False
    for name, state in logger_states.items():
        logger = logging.getLogger(name)
        logger.handlers = state[0]
        logger.setLevel(state[1])
        logger.propagate = state[2]
        logger.disabled = state[3]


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
