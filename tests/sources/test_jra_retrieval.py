"""Mocked retrieval and availability tests for JRA-3Q."""

import datetime as dt
import warnings

import numpy as np
import pytest
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Month, TimeRange

from door.core import (
    AbsenceReason,
    AssetNotPublished,
    DecodeError,
    DownloadRequest,
    ProgressEvent,
    TransportError,
)
from door.sources import jra
from door.sources.jra import JRADataSource


def _request(
    *,
    variables=("temperature",),
    aggregations=None,
    end_day=2,
    representation="separate",
):
    return DownloadRequest(
        product="jra-3q",
        variables=variables,
        time=TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, end_day, 23, 59, 59),
        ),
        bounds=BoundingBox(-2, -2, 2, 2),
        temporal_frequency="daily",
        aggregations={} if aggregations is None else aggregations,
        representation=representation,
    )


def _dataset(variable, values, *, hours=48, closed=None):
    values = np.asarray(values).reshape(hours, 1, 1)
    values = np.broadcast_to(values, (hours, 2, 2)).copy()
    data = xr.DataArray(
        values,
        dims=("time", "y", "x"),
        coords={
            "time": xr.date_range("2024-01-01", periods=hours, freq="h"),
            "y": [-1.0, 1.0],
            "x": [-1.0, 1.0],
        },
        name=variable,
    ).rio.write_crs("EPSG:4326")
    dataset = data.to_dataset()
    if closed is not None:
        dataset.set_close(lambda: closed.append(True))
    return dataset


def test_temperature_methods_share_one_monthly_open_and_close(monkeypatch):
    closed = []
    values = np.repeat([274.15, 275.15], 24)
    dataset = _dataset("tmp2m-hgt-fc-gauss", values, closed=closed)
    opened = []

    def open_month(url):
        opened.append(url)
        return dataset

    monkeypatch.setattr(jra, "_open_month_dataset", open_month)
    request = _request(aggregations={"temperature": ("min", "max", "mean")})

    result = JRADataSource().fetch(request)
    with result:
        items = list(result)
        payloads = [float(item.payload.mean()) for item in items]

    assert len(opened) == 1
    assert closed == [True]
    assert payloads == pytest.approx([1.0, 1.0, 1.0, 2.0, 2.0, 2.0])
    assert [item.identity.aggregations for item in items] == [
        {"temperature": "min"},
        {"temperature": "max"},
        {"temperature": "mean"},
        {"temperature": "min"},
        {"temperature": "max"},
        {"temperature": "mean"},
    ]
    assert all(item.identity.resolution == 0.375 for item in items)
    assert [event.code for event in result.events] == [
        "asset_retrieval_started",
        "assets_retrieved",
    ]
    event = result.events[1]
    assert isinstance(event, ProgressEvent)
    assert event.scope["variable"] == "temperature"
    assert event.scope["valid_time"] == Month(2024, 1)
    assert event.scope["provider_url"] == opened[0]
    assert event.scope["elapsed_seconds"] >= 0


def test_early_result_close_releases_open_monthly_dataset(monkeypatch):
    closed = []
    values = np.repeat([274.15, 275.15], 24)
    dataset = _dataset("tmp2m-hgt-fc-gauss", values, closed=closed)
    monkeypatch.setattr(jra, "_open_month_dataset", lambda url: dataset)
    request = _request(aggregations={"temperature": ("min", "max", "mean")})

    result = JRADataSource().fetch(request)
    with result:
        first = next(iter(result))
        assert first.identity.aggregations == {"temperature": "min"}

    assert closed == [True]
    assert [event.code for event in result.events] == [
        "asset_retrieval_started",
        "assets_retrieved",
    ]


def test_precipitation_keeps_legacy_hourly_rate_conversion(monkeypatch):
    dataset = _dataset("tprate1have-sfc-fc-gauss", np.ones(24), hours=24)
    monkeypatch.setattr(jra, "_open_month_dataset", lambda url: dataset)

    result = JRADataSource().fetch(_request(variables=("precipitation",), end_day=1))
    with result:
        item = next(iter(result))
        value = float(item.payload.mean())

    assert value == pytest.approx(24 * 3600)
    assert item.identity.variables == ("precipitation",)
    assert item.identity.aggregations == {"precipitation": "sum"}


def test_dataset_representation_groups_variables_and_aggregations(monkeypatch):
    def open_month(url):
        if "fcst_phy2m" in url:
            return _dataset("tprate1have-sfc-fc-gauss", np.ones(24), hours=24)
        values = np.arange(24, dtype=float) + 273.15
        return _dataset("tmp2m-hgt-fc-gauss", values, hours=24)

    monkeypatch.setattr(jra, "_open_month_dataset", open_month)
    result = JRADataSource().fetch(
        _request(
            variables=("precipitation", "temperature"),
            aggregations={
                "precipitation": "sum",
                "temperature": ("min", "max", "mean"),
            },
            end_day=1,
            representation="dataset",
        )
    )

    with result:
        items = list(result)
        field_names = list(items[0].payload.data_vars)

    assert len(items) == 1
    assert field_names == [
        "precipitation",
        "temperature_min",
        "temperature_max",
        "temperature_mean",
    ]
    assert items[0].identity.variables == ("precipitation", "temperature")
    assert items[0].identity.aggregations == {
        "precipitation": "sum",
        "temperature": ("min", "max", "mean"),
    }


def test_dataset_field_name_uses_available_not_requested_aggregations(monkeypatch):
    values = np.arange(24, dtype=float) + 273.15
    monkeypatch.setattr(
        jra,
        "_open_month_dataset",
        lambda url: _dataset("tmp2m-hgt-fc-gauss", values, hours=24),
    )
    result = JRADataSource().fetch(
        _request(
            aggregations={"temperature": "min"},
            end_day=1,
            representation="dataset",
        )
    )
    with result:
        item = next(iter(result))
        field_names = list(item.payload.data_vars)

    assert field_names == ["temperature_min"]


def test_dataset_representation_does_not_yield_partial_timestep(monkeypatch):
    def open_month(url):
        if "fcst_surf" in url:
            raise AssetNotPublished(url)
        return _dataset("tprate1have-sfc-fc-gauss", np.ones(24), hours=24)

    monkeypatch.setattr(jra, "_open_month_dataset", open_month)
    result = JRADataSource().fetch(
        _request(
            variables=("precipitation", "temperature"),
            end_day=1,
            representation="dataset",
        )
    )

    with result:
        assert list(result) == []

    assert len(result.events) == 4
    assert isinstance(result.events[0], ProgressEvent)
    assert result.events[0].code == "asset_retrieval_started"
    assert result.events[0].scope["variable"] == "precipitation"
    assert result.events[1].code == "assets_retrieved"
    assert result.events[2].code == "asset_retrieval_started"
    assert result.events[3].reason is AbsenceReason.NOT_PUBLISHED
    assert result.events[3].scope["variable"] == "temperature"


def test_incomplete_hourly_timestep_emits_absence(monkeypatch):
    dataset = _dataset("tmp2m-hgt-fc-gauss", np.ones(23), hours=23)
    monkeypatch.setattr(jra, "_open_month_dataset", lambda url: dataset)

    result = JRADataSource().fetch(_request(end_day=1))
    with result:
        assert list(result) == []

    assert len(result.events) == 3
    assert result.events[0].code == "asset_retrieval_started"
    assert result.events[1].reason is AbsenceReason.NOT_PUBLISHED
    assert result.events[1].scope["variable"] == "temperature"
    assert isinstance(result.events[2], ProgressEvent)
    assert result.events[2].code == "assets_retrieved"


def test_missing_month_emits_one_absence_per_requested_timestep(monkeypatch):
    def missing(url):
        raise AssetNotPublished(url)

    monkeypatch.setattr(jra, "_open_month_dataset", missing)

    result = JRADataSource().fetch(_request())
    with result:
        assert list(result) == []

    assert len(result.events) == 3
    assert result.events[0].code == "asset_retrieval_started"
    assert {event.scope["valid_time"] for event in result.events[1:]} == {
        Day(2024, 1),
        Day(2024, 2),
    }


@pytest.mark.parametrize(
    ("variable", "dataset", "filename"),
    [
        (
            "precipitation",
            "fcst_phy2m",
            "jra3q.fcst_phy2m.0_1_52.tprate1have-sfc-fc-gauss.2024020100_2024022923.nc",
        ),
        (
            "temperature",
            "fcst_surf",
            "jra3q.fcst_surf.0_0_0.tmp2m-hgt-fc-gauss.2024020100_2024022923.nc",
        ),
    ],
)
def test_monthly_urls_separate_catalog_and_advertised_access_paths(variable, dataset, filename):
    specification = jra._VARIABLES[variable]
    month = Month(2024, 2)

    assert jra._monthly_catalog_url(specification, month) == (
        f"https://tds.gdex.ucar.edu/thredds/catalog/files/g/d640000/{dataset}/202402/catalog.xml"
    )
    assert jra._monthly_url(specification, month) == (
        f"https://tds.gdex.ucar.edu/thredds/dodsC/files/d640000/{dataset}/202402/{filename}"
    )


def test_open_month_suppresses_only_pydap_protocol_warning(monkeypatch):
    expected = xr.Dataset()

    def open_with_warnings(*args, **kwargs):
        warnings.warn_explicit(
            "PyDAP was unable to determine the DAP protocol defaulting to DAP2.",
            UserWarning,
            "dap.py",
            1,
            module="pydap.handlers.dap",
        )
        warnings.warn("another warning", UserWarning)
        return expected

    monkeypatch.setattr(jra, "open_netcdf", open_with_warnings)

    with pytest.warns(UserWarning, match="another warning") as recorded:
        result = jra._open_month_dataset("https://provider.example/data.nc")

    assert result is expected
    assert len(recorded) == 1


class _Response:
    def __init__(self, text):
        self.text = text
        self.closed = False

    def close(self):
        self.closed = True


def test_availability_uses_latest_complete_month_common_to_variables(monkeypatch):
    responses = []

    class Transport:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def request(self, method, url):
            latest = "202402" if "fcst_phy2m" in url else "202401"
            response = _Response(
                f'<a href="202312/catalog.html">old</a><a href="{latest}/catalog.html">latest</a>'
            )
            responses.append(response)
            return response

    monkeypatch.setattr(jra, "HTTPTransport", Transport)

    published = JRADataSource().get_last_published_ts(_request())

    assert published == Day(2024, 31)
    assert len(responses) == 1
    assert all(response.closed for response in responses)


def test_availability_for_two_variables_uses_older_stream(monkeypatch):
    class Transport:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def request(self, method, url):
            latest = "202402" if "fcst_phy2m" in url else "202401"
            return _Response(f'<a href="{latest}/catalog.html">latest</a>')

    monkeypatch.setattr(jra, "HTTPTransport", Transport)
    request = _request(variables=("precipitation", "temperature"), end_day=1)

    published = JRADataSource().get_last_published_ts(request)

    assert published == Day(2024, 31)


def test_open_month_translates_not_found_and_transport_failures(monkeypatch):
    def raise_not_found(*args, **kwargs):
        raise AssetNotPublished("missing")

    monkeypatch.setattr(jra, "open_netcdf", raise_not_found)

    with pytest.raises(AssetNotPublished):
        jra._open_month_dataset("https://provider.example/missing.nc")

    def raise_offline(*args, **kwargs):
        raise TransportError("offline")

    monkeypatch.setattr(jra, "open_netcdf", raise_offline)
    with pytest.raises(TransportError, match="offline"):
        jra._open_month_dataset("https://provider.example/offline.nc")


def test_open_month_translates_invalid_content(monkeypatch):
    def raise_invalid(*args, **kwargs):
        raise DecodeError("invalid")

    monkeypatch.setattr(jra, "open_netcdf", raise_invalid)

    with pytest.raises(DecodeError, match="invalid"):
        jra._open_month_dataset("https://provider.example/invalid.nc")


def test_availability_rejects_catalog_without_months():
    response = _Response("<html>no monthly links</html>")

    class Transport:
        def request(self, method, url):
            return response

    with pytest.raises(jra.DataValidationError, match="no recognizable"):
        jra._latest_catalog_month(Transport(), "anl_surf")

    assert response.closed
