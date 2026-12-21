"""Mocked retrieval and normalization tests for CDS ERA5 products."""

import datetime as dt
from types import SimpleNamespace

import numpy as np
import pytest
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import AbsenceReason, DownloadContext, DownloadRequest
from door.sources import cds
from door.sources.cds import CDSDataSource


def _request(**overrides):
    values = {
        "product": "era5",
        "variables": ("precipitation", "temperature_2m"),
        "time": TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 1)),
        "bounds": BoundingBox(-1, -1, 1, 1),
        "temporal_frequency": "hourly",
    }
    values.update(overrides)
    return DownloadRequest(**values)


def _field(values, times, units):
    values = np.asarray(values, dtype=float).reshape(len(times), 1, 1)
    return xr.DataArray(
        np.broadcast_to(values, (len(times), 3, 3)).copy(),
        dims=("time", "latitude", "longitude"),
        coords={
            "time": times,
            "latitude": [1.0, 0.0, -1.0],
            "longitude": [359.0, 0.0, 1.0],
        },
        attrs={"units": units},
    )


def test_provider_dependencies_are_ordered_and_deduplicated():
    assert cds._provider_fields(
        ("relative_humidity_2m", "temperature_2m", "windspeed_10m", "windspeed_10m_x")
    ) == (
        "2m_temperature",
        "2m_dewpoint_temperature",
        "10m_u_component_of_wind",
        "10m_v_component_of_wind",
    )


def test_provider_request_uses_dataset_fields_area_and_boundary_hour():
    request = CDSDataSource().resolve_request(_request())
    month, timesteps = cds._group_timesteps_by_month(request.timesteps)[0]

    provider_request = cds._provider_request(request, month, timesteps)

    assert provider_request["variable"] == [
        "total_precipitation",
        "2m_temperature",
    ]
    assert provider_request["area"] == [1, -1, -1, 1]
    assert provider_request["time"] == ["00:00", "01:00"]


def test_monthly_accumulation_boundary_is_a_separate_exact_request():
    request = CDSDataSource().resolve_request(
        _request(
            time=TimeRange(
                dt.datetime(2024, 1, 1),
                dt.datetime(2024, 1, 31, 23, 59),
            ),
            temporal_frequency="monthly",
            variables=("precipitation",),
        )
    )
    month, timesteps = cds._group_timesteps_by_month(request.timesteps)[0]

    provider_requests = cds._provider_requests(request, month, timesteps)

    assert len(provider_requests) == 2
    assert provider_requests[0]["month"] == ["01"]
    assert provider_requests[0]["day"][0] == "01"
    assert provider_requests[0]["day"][-1] == "31"
    assert len(provider_requests[0]["time"]) == 24
    assert provider_requests[1]["month"] == ["02"]
    assert provider_requests[1]["day"] == ["01"]
    assert provider_requests[1]["time"] == ["00:00"]


def test_fetch_is_lazy_uses_native_hour_and_closes_client(monkeypatch):
    operations = []
    client = SimpleNamespace(session=SimpleNamespace(close=lambda: operations.append("close")))
    monkeypatch.setattr(
        cds,
        "_make_client",
        lambda product: operations.append(("client", product)) or client,
    )

    def retrieve(_client, dataset, request, target):
        operations.append((dataset, request, target.name))

    monkeypatch.setattr(cds, "_retrieve", retrieve)
    provider = xr.Dataset(
        {
            "tp": _field(
                [0.001, 0.002],
                [dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 1, 1)],
                "m",
            ),
            "t2m": _field(
                [273.15, 274.15],
                [dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 1, 1)],
                "K",
            ),
        }
    )
    monkeypatch.setattr(cds, "open_grib", lambda *args, **kwargs: provider)
    result = CDSDataSource().fetch(_request())

    assert operations == []
    with result:
        items = list(result)
        values = [float(item.payload.mean()) for item in items]
        units = [item.payload.attrs["units"] for item in items]

    assert operations[0] == ("client", "era5")
    assert operations[1][0] == "reanalysis-era5-single-levels"
    assert operations[-1] == "close"
    assert [item.identity.variables for item in items] == [
        ("precipitation",),
        ("temperature_2m",),
    ]
    assert values == pytest.approx([2.0, 0.0])
    assert units == ["mm", "C"]
    assert items[0].identity.source == "CDS"


def test_derived_fields_match_agreed_units_and_values():
    times = [dt.datetime(2024, 1, 1)]
    provider = xr.Dataset(
        {
            "t2m": _field([293.15], times, "K"),
            "d2m": _field([283.15], times, "K"),
            "u10": _field([3.0], times, "m s**-1"),
            "v10": _field([4.0], times, "m s**-1"),
            "ssrd": _field([3600.0], times, "J m**-2"),
        }
    )

    arrays = cds._normalize_dataset(
        provider,
        (
            "relative_humidity_2m",
            "windspeed_10m",
            "solar_radiation_downwards",
        ),
        BoundingBox(-1, -1, 1, 1),
        "EPSG:4326",
    )

    assert float(arrays["windspeed_10m"].mean()) == pytest.approx(5.0)
    assert arrays["windspeed_10m"].attrs["units"] == "m s-1"
    assert float(arrays["solar_radiation_downwards"].mean()) == pytest.approx(1.0)
    assert arrays["solar_radiation_downwards"].attrs["units"] == "W m-2"
    assert 0 < float(arrays["relative_humidity_2m"].mean()) < 100


def test_complete_daily_precipitation_sums_24_native_intervals(tmp_path):
    times = xr.date_range("2024-01-01", periods=24, freq="h")
    normalized = {
        "precipitation": _field(np.ones(24), times, "mm")
        .rename({"latitude": "lat", "longitude": "lon"})
        .rename("precipitation")
    }
    request = CDSDataSource().resolve_request(
        _request(
            variables=("precipitation",),
            time=TimeRange(
                dt.datetime(2024, 1, 1),
                dt.datetime(2024, 1, 1, 23, 59),
            ),
            temporal_frequency="daily",
        )
    )
    events = []
    context = DownloadContext(workspace=tmp_path, emit_event=events.append)

    outputs = list(
        cds._aggregate_outputs(normalized, request, request.timesteps, context)
    )

    assert len(outputs) == 1
    assert float(outputs[0][0].mean()) == pytest.approx(24.0)
    assert outputs[0][1]["aggregations"] == {"precipitation": "sum"}
    assert events == []


def test_incomplete_period_emits_absence_instead_of_partial_output(tmp_path):
    times = xr.date_range("2024-01-01", periods=23, freq="h")
    normalized = {
        "temperature_2m": _field(np.ones(23), times, "C")
        .rename({"latitude": "lat", "longitude": "lon"})
        .rename("temperature_2m")
    }
    request = CDSDataSource().resolve_request(
        _request(
            variables=("temperature_2m",),
            time=TimeRange(
                dt.datetime(2024, 1, 1),
                dt.datetime(2024, 1, 1, 23, 59),
            ),
            temporal_frequency="daily",
        )
    )
    events = []
    context = DownloadContext(workspace=tmp_path, emit_event=events.append)

    outputs = list(
        cds._aggregate_outputs(normalized, request, request.timesteps, context)
    )

    assert outputs == []
    assert len(events) == 1
    assert events[0].reason is AbsenceReason.NOT_PUBLISHED


@pytest.mark.parametrize("product", ["era5", "era5-land"])
def test_client_uses_product_api_url_and_provider_native_credentials(
    monkeypatch, product
):
    calls = []

    class Client:
        def __init__(self, **kwargs):
            calls.append(kwargs)

    monkeypatch.setattr("cdsapi.Client", Client)

    cds._make_client(product)

    assert calls == [
        {
            "url": "https://cds.climate.copernicus.eu/api",
            "quiet": True,
            "debug": False,
        }
    ]
