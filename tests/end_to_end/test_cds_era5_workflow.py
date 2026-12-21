"""End-to-end coverage for CDS ERA5 retrieval and GeoTIFF persistence."""

import datetime as dt
import json
import logging
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import rioxarray
import xarray as xr
from d3tools import WorkflowDefinition

from door.sources import cds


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


def test_era5_example_persists_each_daily_temperature_aggregation(
    monkeypatch,
    tmp_path,
):
    example = Path("workflow_examples/option_files/era5_example.json")
    configuration = json.loads(example.read_text())
    destination = configuration["DATASETS"]["destination"]
    destination["path"] = str(
        tmp_path / "{source}" / "{product}" / "%Y" / "T{agg_method}"
    )

    monkeypatch.setattr(
        cds,
        "_make_client",
        lambda product: SimpleNamespace(session=SimpleNamespace(close=lambda: None)),
    )

    def retrieve(_client, _dataset, _request, target):
        target.write_bytes(b"GRIB")

    monkeypatch.setattr(cds, "_retrieve", retrieve)

    times = [dt.datetime(2025, 1, 1, hour) for hour in range(24)]
    temperatures = np.arange(24, dtype=float).reshape(24, 1, 1) + 273.15
    provider = xr.Dataset(
        {
            "t2m": xr.DataArray(
                np.broadcast_to(temperatures, (24, 2, 2)).copy(),
                dims=("time", "latitude", "longitude"),
                coords={
                    "time": times,
                    "latitude": [41.5, 38.5],
                    "longitude": [8.0, 10.0],
                },
                attrs={"units": "K"},
            )
        }
    )
    monkeypatch.setattr(
        cds,
        "open_grib",
        lambda *_args, **_kwargs: provider.copy(deep=True),
    )

    WorkflowDefinition(configuration).run(start="2025-01-01", end="2025-01-01")

    expected = {"mean": 11.5, "max": 23.0, "min": 0.0}
    for aggregation, value in expected.items():
        output = (
            tmp_path
            / "CDS"
            / "era5"
            / "2025"
            / f"T{aggregation}"
            / f"ERA5-T{aggregation}_sample_20250101.tif"
        )
        assert output.is_file()
        with rioxarray.open_rasterio(output, masked=True) as written:
            assert written.rio.crs.to_epsg() == 4326
            assert written.dims == ("band", "y", "x")
            np.testing.assert_allclose(written.values, value)

