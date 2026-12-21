"""Offline workflow-to-persistence coverage for migrated JRA-3Q."""

import json
from pathlib import Path

import numpy as np
import rioxarray
import xarray as xr
from d3tools import WorkflowDefinition

from door.sources import jra


def _monthly_dataset(variable, values):
    values = np.asarray(values, dtype=float).reshape(24, 1, 1)
    data = xr.DataArray(
        np.broadcast_to(values, (24, 2, 2)).copy(),
        dims=("time", "y", "x"),
        coords={
            "time": xr.date_range("2024-01-01", periods=24, freq="h"),
            "y": [38.5, 41.5],
            "x": [8.0, 10.0],
        },
        name=variable,
    ).rio.write_crs("EPSG:4326")
    return data.to_dataset()


def test_jra_example_persists_every_daily_variable_and_aggregation(
    monkeypatch,
    tmp_path,
):
    example = Path("workflow_examples/option_files/jra-3Q_example.json")
    configuration = json.loads(example.read_text())
    destination = configuration["DATASETS"]["destination"]
    destination["path"] = str(
        tmp_path / "{source}" / "{product}" / "{variable}" / "%Y"
    )

    def open_month(url):
        if "fcst_phy2m" in url:
            return _monthly_dataset("tprate1have-sfc-fc-gauss", np.ones(24))
        return _monthly_dataset(
            "tmp2m-hgt-fc-gauss",
            np.arange(24, dtype=float) + 273.15,
        )

    monkeypatch.setattr(jra, "_open_month_dataset", open_month)

    WorkflowDefinition(configuration).run(start="2024-01-01", end="2024-01-01")

    expected = {
        ("precipitation", "sum"): 86400.0,
        ("temperature", "min"): 0.0,
        ("temperature", "max"): 23.0,
        ("temperature", "mean"): 11.5,
    }
    for (variable, aggregation), value in expected.items():
        output = (
            tmp_path
            / "JRA"
            / "jra-3q"
            / variable
            / "2024"
            / f"jra-3q_{variable}_{aggregation}_20240101.tif"
        )
        assert output.is_file()
        with rioxarray.open_rasterio(output, masked=True) as written:
            assert written.rio.crs.to_epsg() == 4326
            assert written.dims == ("band", "y", "x")
            np.testing.assert_allclose(written.values, value)
