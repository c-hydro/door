"""Offline facade-to-direct-fetch coverage for ECMWF Open Data."""

import datetime as dt
from types import SimpleNamespace

import numpy as np
import xarray as xr
from d3tools.timestepping import TimeRange

from door import DOORDownloader
from door.sources import ecmwf_opendata


def _decoded_run(issue_time):
    steps = np.array([3, 6], dtype="timedelta64[h]")
    coordinates = {
        "step": steps,
        "latitude": [41.5, 40.0, 38.5],
        "longitude": [8.0, 9.0, 10.0],
        "valid_time": (
            "step",
            np.array(
                [issue_time + dt.timedelta(hours=3), issue_time + dt.timedelta(hours=6)],
                dtype="datetime64[ns]",
            ),
        ),
    }
    shape = (2, 3, 3)
    return xr.Dataset(
        {
            "tp": xr.DataArray(
                np.array([0.001, 0.003]).reshape(2, 1, 1) * np.ones(shape),
                dims=("step", "latitude", "longitude"),
                coords=coordinates,
                attrs={"units": "m"},
            ),
            "t2m": xr.DataArray(
                np.full(shape, 293.15),
                dims=("step", "latitude", "longitude"),
                coords=coordinates,
                attrs={"units": "K"},
            ),
            "u10": xr.DataArray(
                np.full(shape, 3.0),
                dims=("step", "latitude", "longitude"),
                coords=coordinates,
                attrs={"units": "m s**-1"},
            ),
            "v10": xr.DataArray(
                np.full(shape, 4.0),
                dims=("step", "latitude", "longitude"),
                coords=coordinates,
                attrs={"units": "m s**-1"},
            ),
        }
    )


def test_documented_facade_request_retrieves_one_normalized_forecast_run(
    monkeypatch,
):
    request_options = {
        "source": "ecmwf-opendata",
        "product": "ifs-control",
        "variables": ["precipitation", "temperature_2m", "windspeed_10m"],
        "bounds": [8.0, 38.5, 10.0, 41.5],
        "options": {"max_lead_hours": 6},
        "resolution": 0.1,
        "representation": "dataset",
    }
    issue_time = dt.datetime(2026, 12, 17)
    client = SimpleNamespace(session=SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda: client)

    def retrieve(_client, _provider_request, target):
        target.write_bytes(b"GRIB")
        return SimpleNamespace(urls=("https://data.example/run.grib2",), size=4)

    monkeypatch.setattr(ecmwf_opendata, "_retrieve_issue", retrieve)
    monkeypatch.setattr(ecmwf_opendata, "_open_grib", lambda _path: _decoded_run(issue_time))

    downloader = DOORDownloader.from_options(request_options)
    result = downloader.fetch(TimeRange(issue_time, issue_time))
    with result:
        items = list(result)
        assert len(items) == 1
        item = items[0]
        payload_variables = tuple(item.payload.data_vars)
        payload_dimensions = tuple(array.dims for array in item.payload.values())
        payload_crs = tuple(
            array.rio.crs.to_epsg() for array in item.payload.values()
        )
        payload_is_finite = np.isfinite(item.payload.to_array().values).all()

    assert item.identity.issue_time == issue_time
    assert item.identity.variables == (
        "precipitation",
        "temperature_2m",
        "windspeed_10m",
    )
    assert item.identity.lead_time == dt.timedelta(hours=3)
    assert item.identity.resolution == 0.1
    assert payload_variables == item.identity.variables
    assert all(dims == ("time", "lat", "lon") for dims in payload_dimensions)
    assert all(crs == 4326 for crs in payload_crs)
    assert payload_is_finite
