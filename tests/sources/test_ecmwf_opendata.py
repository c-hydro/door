"""Offline contract tests for the ECMWF Open Data forecast source."""

import datetime as dt
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pytest
import requests
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Hour, TimeRange

from door import DOORDownloader
from door.core import (
    AbsenceReason,
    AssetNotPublished,
    CredentialMechanism,
    DataRepresentation,
    DataValidationError,
    DecodeError,
    DownloadRequest,
    ForecastDataItem,
    ProgressEvent,
    RequestValidationError,
    SupportStatus,
    TimeModel,
    TransportError,
)
from door.sources import ecmwf_opendata
from door.sources.ecmwf_opendata import ECMWFOpenDataSource


def _request(**overrides):
    values = {
        "product": "ifs-control",
        "variables": ("windspeed_10m_x", "windspeed_10m_y"),
        "time": TimeRange(
            dt.datetime(2026, 12, 17),
            dt.datetime(2026, 12, 17, 6),
        ),
        "bounds": BoundingBox(-1, -1, 1, 1),
    }
    values.update(overrides)
    return DownloadRequest(**values)


def _decoded_dataset(issue_time, steps, *, include_y=True, include_derived=False):
    valid_times = np.array(
        [issue_time + dt.timedelta(hours=step) for step in steps],
        dtype="datetime64[ns]",
    )
    coordinates = {
        "step": np.array(steps, dtype="timedelta64[h]"),
        "latitude": [1.0, 0.0, -1.0],
        "longitude": [359.0, 0.0, 1.0],
        "valid_time": ("step", valid_times),
    }
    shape = (len(steps), 3, 3)
    fields = {
        "u10": xr.DataArray(
            np.arange(np.prod(shape), dtype=float).reshape(shape),
            dims=("step", "latitude", "longitude"),
            coords=coordinates,
            attrs={"units": "m s**-1"},
        )
    }
    if include_y:
        fields["v10"] = xr.DataArray(
            np.ones(shape),
            dims=("step", "latitude", "longitude"),
            coords=coordinates,
            attrs={"units": "m s**-1"},
        )
    if include_derived:
        cumulative = np.arange(1, len(steps) + 1, dtype=float).reshape(-1, 1, 1)
        fields.update(
            {
                "tp": xr.DataArray(
                    cumulative * np.ones(shape) / 1000.0,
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
                "d2m": xr.DataArray(
                    np.full(shape, 283.15),
                    dims=("step", "latitude", "longitude"),
                    coords=coordinates,
                    attrs={"units": "K"},
                ),
                "ssrd": xr.DataArray(
                    cumulative * np.ones(shape) * 10800.0,
                    dims=("step", "latitude", "longitude"),
                    coords=coordinates,
                    attrs={"units": "J m**-2"},
                ),
            }
        )
    return xr.Dataset(fields)


def _write_grib_fixture(path):
    """Write a tiny mixed-level, two-step GRIB2 run with ecCodes."""
    import eccodes

    with path.open("wb") as stream:
        for parameter in ("10u", "10v", "2t", "tp", "ssrd"):
            for step in (3, 6):
                message = eccodes.codes_grib_new_from_samples("regular_ll_sfc_grib2")
                try:
                    settings = {
                        "Ni": 3,
                        "Nj": 3,
                        "latitudeOfFirstGridPointInDegrees": 1,
                        "longitudeOfFirstGridPointInDegrees": 359,
                        "latitudeOfLastGridPointInDegrees": -1,
                        "longitudeOfLastGridPointInDegrees": 1,
                        "iDirectionIncrementInDegrees": 1,
                        "jDirectionIncrementInDegrees": 1,
                        "dataDate": 20261217,
                        "dataTime": 0,
                        "step": step,
                        "shortName": parameter,
                    }
                    for key, value in settings.items():
                        eccodes.codes_set(message, key, value)
                    if parameter in {"tp", "ssrd"}:
                        eccodes.codes_set(message, "stepRange", f"0-{step}")
                        eccodes.codes_set(message, "packingType", "grid_ccsds")
                        eccodes.codes_set(message, "bitsPerValue", 12)
                    values = (
                        [0.0, 0.0001, 0.0002, 0.0003, 0.0004, 0.0005, 0.0006, 0.0007, 0.5]
                        if parameter in {"tp", "ssrd"}
                        else [float(step)] * 9
                    )
                    eccodes.codes_set_values(message, values)
                    eccodes.codes_write(message, stream)
                finally:
                    eccodes.codes_release(message)


def test_capabilities_describe_fixed_experimental_ifs_control_product():
    capabilities = ECMWFOpenDataSource.source_capabilities()
    product = capabilities.products[0]

    assert capabilities.source == "ecmwf-opendata"
    assert capabilities.status is SupportStatus.EXPERIMENTAL
    assert capabilities.time_model is TimeModel.FORECAST
    assert capabilities.credential_mechanisms == (CredentialMechanism.NONE,)
    assert capabilities.optional_dependency_group == "forecast-grib"
    assert capabilities.options[0].name == "max_lead_hours"
    assert capabilities.options[0].default == 144
    assert product.name == "ifs-control"
    assert product.default
    assert product.representations == (
        DataRepresentation.SEPARATE,
        DataRepresentation.DATASET,
    )
    assert product.variables == (
        "precipitation",
        "temperature_2m",
        "solar_radiation_downwards",
        "relative_humidity_2m",
        "windspeed_10m",
        "windspeed_10m_x",
        "windspeed_10m_y",
    )
    assert product.spatial.coverage.bbox == (-180, -90, 180, 90)
    assert product.spatial.coordinate_reference_systems == ("EPSG:4326",)
    assert product.spatial.resolutions == (0.1, 0.25)
    assert product.spatial.default_resolution == 0.25


def test_resolve_request_materializes_default_and_selects_inclusive_issues():
    resolved = ECMWFOpenDataSource().resolve_request(
        _request(
            time=TimeRange(
                dt.datetime(2026, 12, 17, 5),
                dt.datetime(2026, 12, 17, 13),
            )
        )
    )

    assert resolved.options == {
        "max_lead_hours": 144,
        "providers": ("ecmwf", "aws", "google", "azure"),
    }
    assert resolved.resolution == 0.25
    assert ecmwf_opendata._issue_times(resolved.time) == (
        dt.datetime(2026, 12, 17, 6),
        dt.datetime(2026, 12, 17, 12),
    )


@pytest.mark.parametrize("value", [True, 0, -3, 4, 147])
def test_resolve_request_rejects_invalid_max_lead_hours(value):
    with pytest.raises(RequestValidationError, match="positive multiple of 3"):
        ECMWFOpenDataSource().resolve_request(_request(options={"max_lead_hours": value}))


@pytest.mark.parametrize("providers", [[], ["aws", "aws"], ["unknown"], ["aws", 1], "aws"])
def test_invalid_providers_are_rejected_before_io(providers):
    with pytest.raises(RequestValidationError, match="providers"):
        ECMWFOpenDataSource().fetch(_request(options={"providers": providers}))


def test_resolve_request_rejects_range_without_issue():
    with pytest.raises(RequestValidationError, match="contains no ECMWF"):
        ECMWFOpenDataSource().resolve_request(
            _request(
                time=TimeRange(
                    dt.datetime(2026, 12, 17, 1),
                    dt.datetime(2026, 12, 17, 2),
                )
            )
        )


def test_resolve_request_rejects_timezone_aware_issue_range():
    with pytest.raises(RequestValidationError, match="timezone-naive UTC"):
        ECMWFOpenDataSource().resolve_request(
            _request(
                time=TimeRange(
                    dt.datetime(2026, 12, 17, tzinfo=dt.UTC),
                    dt.datetime(2026, 12, 17, 6, tzinfo=dt.UTC),
                )
            )
        )


def test_issue_leads_apply_long_and_short_cycle_caps():
    assert ecmwf_opendata._lead_hours(dt.datetime(2026, 12, 17), 144)[-1] == 144
    assert ecmwf_opendata._lead_hours(dt.datetime(2026, 12, 17, 6), 144)[-1] == 90
    assert ecmwf_opendata._lead_hours(dt.datetime(2026, 12, 17, 12), 12) == (
        3,
        6,
        9,
        12,
    )


def test_facade_defaults_to_every_declared_variable():
    downloader = DOORDownloader(
        source="ecmwf-opendata",
        product="ifs-control",
        bounds=BoundingBox(-1, -1, 1, 1),
    )

    request = downloader.build_request(
        TimeRange(dt.datetime(2026, 12, 17), dt.datetime(2026, 12, 17))
    )

    assert request.variables == tuple(ecmwf_opendata._VARIABLES)


def test_provider_parameters_are_ordered_and_deduplicated():
    variables = (
        "relative_humidity_2m",
        "temperature_2m",
        "windspeed_10m",
        "windspeed_10m_x",
        "precipitation",
    )

    assert ecmwf_opendata._provider_parameters(variables) == (
        "2t",
        "2d",
        "10u",
        "10v",
        "tp",
    )


def test_fetch_is_lazy_groups_each_issue_and_yields_per_variable(monkeypatch):
    operations = []

    class Client:
        session = SimpleNamespace(close=lambda: operations.append("close"))

    client = Client()
    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: client)

    def retrieve(_client, provider_request, target):
        operations.append((provider_request, target.name))
        target.write_bytes(b"GRIB")
        return SimpleNamespace(urls=("https://data.example/run.grib2",), size=123)

    monkeypatch.setattr(ecmwf_opendata, "_retrieve_issue", retrieve)

    def open_grib(path):
        issue = dt.datetime.strptime(path.stem.removeprefix("ifs-control-"), "%Y%m%d%H")
        steps = (3, 6)
        return _decoded_dataset(issue, steps)

    monkeypatch.setattr(ecmwf_opendata, "_open_grib", open_grib)
    source = ECMWFOpenDataSource()
    result = source.fetch(_request(options={"max_lead_hours": 6}))

    assert operations == []
    with result:
        items = list(result)
        payload_details = [
            (
                item.payload.dims,
                item.payload.name,
                item.payload.attrs["units"],
                item.payload.rio.crs.to_epsg(),
                item.payload.attrs.get("crs"),
                item.payload.lon.values.tolist(),
                item.payload.lat.values.tolist(),
            )
            for item in items
        ]

    assert len(operations) == 3
    assert operations[-1] == "close"
    retrievals = operations[:-1]
    assert len(retrievals) == 2
    assert all(call[0]["param"] == ["10u", "10v"] for call in retrievals)
    assert all(call[0]["step"] == [3, 6] for call in retrievals)
    assert all(call[0]["resol"] == "0p25" for call in retrievals)
    assert all(call[0]["levtype"] == "sfc" for call in retrievals)
    assert [item.identity.issue_time.hour for item in items] == [0, 0, 6, 6]
    assert [item.identity.variables for item in items] == [
        ("windspeed_10m_x",),
        ("windspeed_10m_y",),
        ("windspeed_10m_x",),
        ("windspeed_10m_y",),
    ]
    assert all(isinstance(item, ForecastDataItem) for item in items)
    assert all(item.identity.lead_time == dt.timedelta(hours=3) for item in items)
    assert all(item.identity.ensemble.members == ("deterministic",) for item in items)
    for item, details in zip(items, payload_details, strict=True):
        dims, name, units, epsg, crs_attribute, longitude, latitude = details
        assert dims == ("time", "lat", "lon")
        assert name == item.identity.variables[0]
        assert units == "m s**-1"
        assert epsg == 4326
        assert crs_attribute is None
        assert longitude == [-1.0, 0.0, 1.0]
        assert latitude == [-1.0, 0.0, 1.0]
        assert item.metadata["provider_parameter"] in {"10u", "10v"}
        assert item.identity.resolution == 0.25
        assert item.metadata["provider_resolution"] == "0p25"
    assert [event.code for event in result.events] == [
        "asset_retrieval_started",
        "assets_retrieved",
        "asset_retrieval_started",
        "assets_retrieved",
    ]
    assert all(isinstance(event, ProgressEvent) for event in result.events)
    event = result.events[1]
    assert event.scope["issue_time"] == dt.datetime(2026, 12, 17)
    assert event.scope["variables"] == ("windspeed_10m_x", "windspeed_10m_y")
    assert event.scope["provider_resolution"] == "0p25"
    assert event.scope["lead_hours"] == (3, 6)
    assert event.scope["provider_urls"] == ("https://data.example/run.grib2",)
    assert event.scope["download_size"] == 123
    assert event.scope["elapsed_seconds"] >= 0


def test_normalize_array_removes_singleton_issue_dimension_before_renaming_step():
    issue_time = dt.datetime(2026, 12, 17)
    steps = (3, 6)
    valid_times = np.array(
        [[issue_time + dt.timedelta(hours=step) for step in steps]],
        dtype="datetime64[ns]",
    )
    array = xr.DataArray(
        np.ones((1, 2, 3, 3)),
        dims=("time", "step", "latitude", "longitude"),
        coords={
            "time": [issue_time],
            "step": np.array(steps, dtype="timedelta64[h]"),
            "latitude": [41.5, 40.0, 38.5],
            "longitude": [8.0, 9.0, 10.0],
            "valid_time": (("time", "step"), valid_times),
        },
        attrs={"units": "K"},
    )

    normalized = ecmwf_opendata._normalize_array(
        array,
        "t2m",
        tuple(issue_time + dt.timedelta(hours=step) for step in steps),
        BoundingBox(8.0, 38.5, 10.0, 41.5),
        "EPSG:4326",
    )

    assert normalized.dims == ("time", "lat", "lon")
    assert normalized.sizes == {"time": 2, "lat": 3, "lon": 3}
    assert normalized.rio.crs.to_epsg() == 4326


def test_normalize_array_promotes_single_lead_cfgrib_coordinates():
    issue_time = dt.datetime(2026, 12, 17)
    valid_time = issue_time + dt.timedelta(hours=3)
    array = xr.DataArray(
        np.ones((3, 3)),
        dims=("latitude", "longitude"),
        coords={
            "time": issue_time,
            "step": np.timedelta64(3, "h"),
            "latitude": [41.5, 40.0, 38.5],
            "longitude": [8.0, 9.0, 10.0],
            "valid_time": np.datetime64(valid_time),
        },
        attrs={"units": "K"},
    )

    normalized = ecmwf_opendata._normalize_array(
        array,
        "t2m",
        (valid_time,),
        BoundingBox(8.0, 38.5, 10.0, 41.5),
        "EPSG:4326",
    )

    assert normalized.dims == ("time", "lat", "lon")
    assert normalized.sizes == {"time": 1, "lat": 3, "lon": 3}
    assert normalized.rio.crs.to_epsg() == 4326


def test_dataset_representation_yields_one_ordered_dataset_per_issue(monkeypatch):
    class Client:
        session = SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())
    monkeypatch.setattr(
        ecmwf_opendata,
        "_retrieve_issue",
        lambda client, request, target: SimpleNamespace(urls=()),
    )
    monkeypatch.setattr(
        ecmwf_opendata,
        "_open_grib",
        lambda path: _decoded_dataset(
            dt.datetime.strptime(path.stem.removeprefix("ifs-control-"), "%Y%m%d%H"),
            (3, 6),
        ),
    )
    result = ECMWFOpenDataSource().fetch(
        _request(
            representation="dataset",
            options={"max_lead_hours": 6},
        )
    )

    with result:
        items = list(result)
        field_names = [list(item.payload.data_vars) for item in items]

    assert len(items) == 2
    assert field_names == [
        ["windspeed_10m_x", "windspeed_10m_y"],
        ["windspeed_10m_x", "windspeed_10m_y"],
    ]
    assert all(item.identity.variables == ("windspeed_10m_x", "windspeed_10m_y") for item in items)


def test_fetch_translates_point_one_degree_resolution(monkeypatch):
    requests = []

    class Client:
        session = SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())

    def retrieve(_client, provider_request, target):
        requests.append(provider_request)
        target.write_bytes(b"GRIB")
        return SimpleNamespace(urls=())

    monkeypatch.setattr(ecmwf_opendata, "_retrieve_issue", retrieve)
    monkeypatch.setattr(
        ecmwf_opendata,
        "_open_grib",
        lambda _path: _decoded_dataset(dt.datetime(2026, 12, 17), (3,)),
    )

    result = ECMWFOpenDataSource().fetch(
        _request(
            resolution=0.1,
            time=TimeRange(
                dt.datetime(2026, 12, 17),
                dt.datetime(2026, 12, 17),
            ),
            options={"max_lead_hours": 3},
        )
    )
    with result:
        items = list(result)

    assert requests[0]["resol"] == "0p1"
    assert requests[0]["levtype"] == "sfc"
    assert all(item.identity.resolution == 0.1 for item in items)
    assert all(item.metadata["provider_resolution"] == "0p1" for item in items)


def test_fetch_plans_derived_dependencies_and_records_provenance(monkeypatch):
    requests = []

    class Client:
        session = SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())

    def retrieve(_client, provider_request, target):
        requests.append(provider_request)
        target.write_bytes(b"GRIB")
        return SimpleNamespace(urls=())

    monkeypatch.setattr(ecmwf_opendata, "_retrieve_issue", retrieve)
    monkeypatch.setattr(
        ecmwf_opendata,
        "_open_grib",
        lambda _path: _decoded_dataset(dt.datetime(2026, 12, 17), (3, 6), include_derived=True),
    )
    variables = (
        "relative_humidity_2m",
        "temperature_2m",
        "windspeed_10m",
        "windspeed_10m_x",
    )
    result = ECMWFOpenDataSource().fetch(
        _request(
            variables=variables,
            time=TimeRange(dt.datetime(2026, 12, 17), dt.datetime(2026, 12, 17)),
            options={"max_lead_hours": 6},
        )
    )

    with result:
        items = list(result)

    assert requests[0]["param"] == ["2t", "2d", "10u", "10v"]
    assert [item.identity.variables[0] for item in items] == list(variables)
    assert items[0].metadata["provider_parameters"] == ("2t", "2d")
    assert items[0].metadata["decoded_fields"] == ("t2m", "d2m")
    assert "provider_parameter" not in items[0].metadata
    assert items[1].metadata["provider_parameter"] == "2t"
    assert items[1].metadata["decoded_field"] == "t2m"
    assert items[1].metadata["provider_parameters"] == ("2t",)


def test_unpublished_issue_emits_one_event_and_continues(monkeypatch):
    class Client:
        session = SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())
    calls = 0

    def retrieve(_client, _provider_request, _target):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise AssetNotPublished("missing")
        return SimpleNamespace(urls=())

    monkeypatch.setattr(ecmwf_opendata, "_retrieve_issue", retrieve)
    monkeypatch.setattr(
        ecmwf_opendata,
        "_open_grib",
        lambda _path: _decoded_dataset(dt.datetime(2026, 12, 17, 6), (3,)),
    )
    result = ECMWFOpenDataSource().fetch(
        _request(
            variables=("windspeed_10m_x",),
            options={"max_lead_hours": 3, "providers": ["ecmwf"]},
        )
    )

    with result:
        items = list(result)

    assert len(items) == 1
    assert items[0].identity.issue_time == dt.datetime(2026, 12, 17, 6)
    assert len(result.events) == 4
    assert result.events[0].code == "asset_retrieval_started"
    assert result.events[1].reason is AbsenceReason.NOT_PUBLISHED
    assert result.events[1].scope["issue_time"] == dt.datetime(2026, 12, 17)
    assert result.events[2].code == "asset_retrieval_started"
    assert isinstance(result.events[3], ProgressEvent)
    assert result.events[3].code == "assets_retrieved"


def _http_error(status):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError(response=response)


def test_default_mirrors_fall_back_in_order_and_restart_for_each_issue(monkeypatch):
    attempts = []
    closed = []
    paths = []
    grib = b"GRIB" + bytes(12) + b"7777"

    def make_client(provider):
        def retrieve(*, request, target):
            path = Path(target)
            attempts.append((request["time"], provider))
            paths.append(path)
            if request["time"] == 0:
                if provider == "ecmwf":
                    raise _http_error(404)
                if provider == "aws":
                    path.with_suffix(".download").write_bytes(b"partial")
                    raise requests.Timeout()
                if provider == "google":
                    path.write_bytes(grib[:-4])
                    return SimpleNamespace(size=len(grib))
            path.write_bytes(grib)
            url = "https://data.example/run.grib2?sig=example"
            return SimpleNamespace(urls=((url, ((0, len(grib)),)),), size=len(grib))

        return SimpleNamespace(
            retrieve=retrieve,
            session=SimpleNamespace(close=lambda: closed.append(provider)),
        )

    monkeypatch.setattr(ecmwf_opendata, "_make_client", make_client)

    def open_grib(path):
        issue = dt.datetime.strptime(path.stem.removeprefix("ifs-control-"), "%Y%m%d%H")
        return _decoded_dataset(issue, (3,))

    monkeypatch.setattr(ecmwf_opendata, "_open_grib", open_grib)
    result = ECMWFOpenDataSource().fetch(
        _request(variables=("windspeed_10m_x",), options={"max_lead_hours": 3})
    )
    with result:
        items = list(result)
        assert all(not path.parent.exists() for path in paths)

    assert attempts == [(0, "ecmwf"), (0, "aws"), (0, "google"), (0, "azure"), (6, "ecmwf")]
    assert closed == ["azure", "google", "aws", "ecmwf"]
    assert [item.metadata["provider"] for item in items] == ["azure", "ecmwf"]
    assert all(
        item.metadata["provider_urls"] == ("https://data.example/run.grib2",) for item in items
    )
    assert [event.scope["provider"] for event in result.events if "provider" in event.scope] == [
        "azure", "ecmwf",
    ]
    assert "sig=" not in repr(result.events)


@pytest.mark.parametrize("aws_error", [404, 503])
def test_mirror_exhaustion_distinguishes_absence_from_transport_error(monkeypatch, aws_error):
    def make_client(provider):
        def retrieve(**_kwargs):
            raise _http_error(aws_error if provider == "aws" else 404)

        return SimpleNamespace(retrieve=retrieve)

    monkeypatch.setattr(ecmwf_opendata, "_make_client", make_client)
    issue = dt.datetime(2026, 12, 17)
    result = ECMWFOpenDataSource().fetch(
        _request(
            time=TimeRange(issue, issue),
            options={"providers": ["aws", "google"]},
        )
    )
    if aws_error == 404:
        with result:
            assert list(result) == []
        assert result.events[-1].reason is AbsenceReason.NOT_PUBLISHED
    else:
        with result, pytest.raises(TransportError, match="technical failures: aws"):
            list(result)
        assert all(not hasattr(event, "reason") for event in result.events)


@pytest.mark.parametrize(
    ("failure", "expected"),
    [(PermissionError, TransportError), (ValueError, DataValidationError),
     (DecodeError, DecodeError)],
)
def test_local_staging_and_content_errors_stop_fallback(monkeypatch, failure, expected):
    attempts = []
    grib = b"GRIB" + bytes(12) + b"7777"

    def make_client(provider):
        attempts.append(provider)

        def retrieve(*, request, target):
            if failure is not DecodeError:
                raise failure("failed")
            Path(target).write_bytes(grib)
            return SimpleNamespace(size=len(grib))

        return SimpleNamespace(retrieve=retrieve)

    def open_grib(_path):
        raise DecodeError("failed")

    monkeypatch.setattr(ecmwf_opendata, "_make_client", make_client)
    monkeypatch.setattr(ecmwf_opendata, "_open_grib", open_grib)
    result = ECMWFOpenDataSource().fetch(_request())
    with result, pytest.raises(expected):
        list(result)
    assert attempts == ["ecmwf"]


def test_azure_client_bounds_and_scopes_token_requests(monkeypatch):
    calls = []

    def request(_session, method, url, **kwargs):
        calls.append((method, url, kwargs))
        response = requests.Response()
        response.status_code = 200
        response._content = b'{"token": "sig=example"}'
        return response

    monkeypatch.setattr(requests.Session, "request", request)
    client = ecmwf_opendata._make_client("azure")
    with client.session as session:
        session.head(client.url + "/run.grib2", timeout=None)
        session.get("https://data.example/public")
    assert [method for method, _, _ in calls] == ["GET", "HEAD", "GET"]
    assert all(kwargs["timeout"] == 60 for _, _, kwargs in calls)
    assert calls[0][1].startswith("https://planetarycomputer.microsoft.com/")
    assert calls[1][2]["params"] == "sig=example"
    assert all("params" not in calls[index][2] for index in (0, 2))
    assert "sig=" not in client.url


def test_ecmwf_logging_is_suppressed_without_affecting_other_loggers(caplog):
    sdk_logger = logging.getLogger("ecmwf.opendata.client")
    package_logger = logging.getLogger("ecmwf.opendata")
    unrelated_logger = logging.getLogger("door.test.unrelated")
    original_level = package_logger.level
    original_sdk_level = sdk_logger.level
    try:
        package_logger.setLevel(logging.NOTSET)
        sdk_logger.setLevel(logging.WARNING)
        with caplog.at_level(logging.WARNING):
            with ecmwf_opendata._silence_ecmwf_logging():
                sdk_logger.warning("sdk message")
                unrelated_logger.warning("unrelated message")
    finally:
        package_logger.setLevel(original_level)
        sdk_logger.setLevel(original_sdk_level)

    assert "sdk message" not in caplog.messages
    assert "unrelated message" in caplog.messages


def test_ecmwf_logging_state_is_restored_after_failure():
    logger = logging.getLogger("ecmwf.opendata")
    original_state = (
        logger.level,
        logger.disabled,
        tuple(logger.handlers),
        tuple(logger.filters),
        logger.propagate,
    )
    handler = logging.NullHandler()
    filter_ = logging.Filter("ecmwf.opendata.client")
    try:
        logger.setLevel(logging.DEBUG)
        logger.disabled = False
        logger.handlers[:] = [handler]
        logger.filters[:] = [filter_]
        logger.propagate = False
        expected_state = (
            logger.level,
            logger.disabled,
            tuple(logger.handlers),
            tuple(logger.filters),
            logger.propagate,
        )

        with pytest.raises(RuntimeError, match="boom"):
            with ecmwf_opendata._silence_ecmwf_logging():
                raise RuntimeError("boom")

        assert (
            logger.level,
            logger.disabled,
            tuple(logger.handlers),
            tuple(logger.filters),
            logger.propagate,
        ) == expected_state
    finally:
        logger.setLevel(original_state[0])
        logger.disabled = original_state[1]
        logger.handlers[:] = original_state[2]
        logger.filters[:] = original_state[3]
        logger.propagate = original_state[4]


def test_early_result_close_releases_client(monkeypatch):
    closed = []

    class Client:
        session = SimpleNamespace(close=lambda: closed.append(True))

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())
    monkeypatch.setattr(
        ecmwf_opendata,
        "_retrieve_issue",
        lambda _client, _provider_request, _target: SimpleNamespace(urls=()),
    )
    monkeypatch.setattr(
        ecmwf_opendata,
        "_open_grib",
        lambda _path: _decoded_dataset(dt.datetime(2026, 12, 17), (3,)),
    )
    result = ECMWFOpenDataSource().fetch(_request(options={"max_lead_hours": 3}))

    with result:
        next(iter(result))

    assert closed == [True]


def test_normalization_rejects_missing_requested_variable():
    dataset = _decoded_dataset(dt.datetime(2026, 12, 17), (3,), include_y=False)

    with pytest.raises(DataValidationError, match="missing decoded field 'v10'"):
        ecmwf_opendata._normalize_run(
            dataset,
            ("windspeed_10m_y",),
            dt.datetime(2026, 12, 17),
            (3,),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
        )


def test_normalization_transforms_all_new_variables():
    issue = dt.datetime(2026, 12, 17)
    variables = tuple(ecmwf_opendata._VARIABLES)
    arrays = ecmwf_opendata._normalize_run(
        _decoded_dataset(issue, (3, 6), include_derived=True),
        variables,
        issue,
        (3, 6),
        BoundingBox(-1, -1, 1, 1),
        "EPSG:4326",
        accumulation_metadata={
            "tp": ((0, 3, 0.0), (0, 6, 0.0)),
            "ssrd": ((0, 3, 0.0), (0, 6, 0.0)),
        },
    )

    assert tuple(arrays) == variables
    assert arrays["precipitation"].attrs["units"] == "mm"
    assert arrays["precipitation"][:, 0, 0].values.tolist() == pytest.approx([1, 1])
    assert arrays["temperature_2m"].attrs["units"] == "C"
    assert arrays["temperature_2m"][:, 0, 0].values.tolist() == pytest.approx([20, 20])
    assert arrays["solar_radiation_downwards"].attrs["units"] == "W m-2"
    assert arrays["solar_radiation_downwards"][:, 0, 0].values.tolist() == pytest.approx([1, 1])
    assert arrays["relative_humidity_2m"].attrs["units"] == "%"
    assert arrays["relative_humidity_2m"][0, 0, 0].item() == pytest.approx(52.5116545)
    expected_speed = np.hypot(arrays["windspeed_10m_x"], arrays["windspeed_10m_y"])
    xr.testing.assert_allclose(arrays["windspeed_10m"], expected_speed)
    assert arrays["windspeed_10m"].attrs["units"] == "m s-1"


@pytest.mark.parametrize(
    ("cumulative_metres", "packing_errors", "expected"),
    [
        ([-0.00001, 0.00099], [0.00001, 0.00001], [0.0, 1.0]),
        ([0.001, 0.00092], [0.00004, 0.00004], [1.0, 0.0]),
        (
            [0.00042724609375, 0.0003662109375],
            [0.000030517578125, 0.00006103515625],
            [0.42724609375, 0.0],
        ),
    ],
)
def test_precipitation_normalizes_negative_increments_through_tolerance(
    cumulative_metres, packing_errors, expected
):
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6), include_derived=True)
    dataset["tp"][:] = np.asarray(cumulative_metres).reshape(2, 1, 1)

    arrays = ecmwf_opendata._normalize_run(
        dataset,
        ("precipitation",),
        issue,
        (3, 6),
        BoundingBox(-1, -1, 1, 1),
        "EPSG:4326",
        accumulation_metadata={
            "tp": (
                (0, 3, packing_errors[0]),
                (0, 6, packing_errors[1]),
            )
        },
    )

    assert arrays["precipitation"][:, 0, 0].values.tolist() == pytest.approx(expected)


def test_precipitation_rejects_negative_increment_below_tolerance():
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6), include_derived=True)
    dataset["tp"][:] = np.asarray([0.001, 0.000919]).reshape(2, 1, 1)

    with pytest.raises(DataValidationError, match="negative increment"):
        ecmwf_opendata._normalize_run(
            dataset,
            ("precipitation",),
            issue,
            (3, 6),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
            accumulation_metadata={
                "tp": ((0, 3, 0.00004), (0, 6, 0.00004))
            },
        )


@pytest.mark.parametrize("packing_errors", [(16384.0, 16384.0), (16384.0, 32768.0)])
def test_solar_radiation_normalizes_cumulative_packing_artifact(packing_errors):
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6), include_derived=True)
    dataset["ssrd"][:] = np.asarray([100000.0, 67232.0]).reshape(2, 1, 1)

    arrays = ecmwf_opendata._normalize_run(
        dataset,
        ("solar_radiation_downwards",),
        issue,
        (3, 6),
        BoundingBox(-1, -1, 1, 1),
        "EPSG:4326",
        accumulation_metadata={
            "ssrd": ((0, 3, packing_errors[0]), (0, 6, packing_errors[1]))
        },
    )

    assert arrays["solar_radiation_downwards"][:, 0, 0].values.tolist() == pytest.approx(
        [9.2592592593, 0.0]
    )


def test_solar_radiation_rejects_decrement_beyond_packing_uncertainty():
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6), include_derived=True)
    dataset["ssrd"][:] = np.asarray([100000.0, 67231.0]).reshape(2, 1, 1)

    with pytest.raises(DataValidationError, match="negative increment"):
        ecmwf_opendata._normalize_run(
            dataset,
            ("solar_radiation_downwards",),
            issue,
            (3, 6),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
            accumulation_metadata={
                "ssrd": ((0, 3, 16384.0), (0, 6, 16384.0))
            },
        )


def test_solar_radiation_uses_fixed_interval_accumulations_without_subtracting():
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6), include_derived=True)
    dataset["ssrd"][:] = np.asarray([10800.0, 21600.0]).reshape(2, 1, 1)

    arrays = ecmwf_opendata._normalize_run(
        dataset,
        ("solar_radiation_downwards",),
        issue,
        (3, 6),
        BoundingBox(-1, -1, 1, 1),
        "EPSG:4326",
        accumulation_metadata={"ssrd": ((0, 3, 0.0), (3, 6, 0.0))},
    )

    assert arrays["solar_radiation_downwards"][:, 0, 0].values.tolist() == pytest.approx(
        [1.0, 2.0]
    )


def test_solar_radiation_rejects_mixed_accumulation_conventions():
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3, 6, 9), include_derived=True)

    with pytest.raises(DataValidationError, match="inconsistent accumulation intervals"):
        ecmwf_opendata._normalize_run(
            dataset,
            ("solar_radiation_downwards",),
            issue,
            (3, 6, 9),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
            accumulation_metadata={
                "ssrd": ((0, 3, 0.0), (0, 6, 0.0), (6, 9, 0.0))
            },
        )


def test_transformation_rejects_unsupported_provider_units():
    issue = dt.datetime(2026, 12, 17)
    dataset = _decoded_dataset(issue, (3,), include_derived=True)
    dataset["t2m"].attrs["units"] = "degF"

    with pytest.raises(DataValidationError, match="unsupported units 'degF'"):
        ecmwf_opendata._normalize_run(
            dataset,
            ("temperature_2m",),
            issue,
            (3,),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
        )


def test_real_cfgrib_fixture_decodes_and_normalizes(tmp_path):
    path = tmp_path / "run.grib2"
    _write_grib_fixture(path)
    accumulation_metadata = ecmwf_opendata._accumulation_metadata(
        path,
        ("tp", "ssrd"),
        (3, 6),
    )

    with ecmwf_opendata._open_grib(path) as dataset:
        arrays = ecmwf_opendata._normalize_run(
            dataset,
            (
                "windspeed_10m_x",
                "windspeed_10m_y",
                "temperature_2m",
                "precipitation",
                "solar_radiation_downwards",
            ),
            dt.datetime(2026, 12, 17),
            (3, 6),
            BoundingBox(-1, -1, 1, 1),
            "EPSG:4326",
            accumulation_metadata=accumulation_metadata,
        )

    assert tuple(arrays) == (
        "windspeed_10m_x",
        "windspeed_10m_y",
        "temperature_2m",
        "precipitation",
        "solar_radiation_downwards",
    )
    assert arrays["windspeed_10m_x"].dims == ("time", "lat", "lon")
    assert arrays["windspeed_10m_x"].shape == (2, 3, 3)
    assert arrays["windspeed_10m_x"].attrs["units"] == "m s**-1"
    assert arrays["windspeed_10m_y"].isel(time=1).values.tolist() == [
        [6.0, 6.0, 6.0],
        [6.0, 6.0, 6.0],
        [6.0, 6.0, 6.0],
    ]
    assert arrays["temperature_2m"].attrs["units"] == "C"
    assert arrays["temperature_2m"].isel(time=0, lat=0, lon=0).item() == pytest.approx(
        -270.15
    )
    assert arrays["precipitation"].attrs["units"] == "mm"
    np.testing.assert_allclose(
        accumulation_metadata["tp"],
        ((0, 3, 0.0001220703125), (0, 6, 0.0001220703125)),
    )
    np.testing.assert_allclose(
        accumulation_metadata["ssrd"],
        ((0, 3, 0.0001220703125), (0, 6, 0.0001220703125)),
    )
    assert (arrays["precipitation"].isel(time=0).values >= 0).all()
    assert (arrays["precipitation"].isel(time=1).values == 0).all()
    assert (arrays["solar_radiation_downwards"].isel(time=0).values >= 0).all()
    assert (arrays["solar_radiation_downwards"].isel(time=1).values == 0).all()


def test_open_grib_closes_every_group_when_merge_fails(monkeypatch, tmp_path):
    closed = []
    first = xr.Dataset({"a": ("x", [1])}, coords={"x": [0]})
    second = xr.Dataset({"b": ("x", [2])}, coords={"x": [1]})
    first.set_close(lambda: closed.append("first"))
    second.set_close(lambda: closed.append("second"))
    monkeypatch.setitem(
        sys.modules,
        "cfgrib",
        SimpleNamespace(open_datasets=lambda *args, **kwargs: [first, second]),
    )

    with pytest.raises(ecmwf_opendata.DecodeError, match="unable to decode"):
        ecmwf_opendata._open_grib(tmp_path / "run.grib2")

    assert closed == ["first", "second"]


def test_open_grib_closes_every_group_on_normal_completion(monkeypatch, tmp_path):
    closed = []
    first = xr.Dataset({"a": ("x", [1])}, coords={"x": [0]})
    second = xr.Dataset({"b": ("x", [2])}, coords={"x": [0]})
    first.set_close(lambda: closed.append("first"))
    second.set_close(lambda: closed.append("second"))
    monkeypatch.setitem(
        sys.modules,
        "cfgrib",
        SimpleNamespace(open_datasets=lambda *args, **kwargs: [first, second]),
    )

    with ecmwf_opendata._open_grib(tmp_path / "run.grib2") as dataset:
        assert tuple(dataset.data_vars) == ("a", "b")

    assert closed == ["first", "second"]


@pytest.mark.parametrize(
    ("resolution", "provider_resolution"),
    [(0.25, "0p25"), (0.1, "0p1")],
)
def test_latest_discovery_checks_each_cycle_with_effective_horizon(
    monkeypatch, resolution, provider_resolution
):
    calls = []

    class Client:
        session = SimpleNamespace(close=lambda: None)

        def latest(self, *, request):
            calls.append(request)
            return dt.datetime(2026, 12, 17, request["time"])

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())

    latest = ECMWFOpenDataSource().get_last_published_ts(_request(resolution=resolution))

    assert isinstance(latest, Hour)
    assert latest.start == dt.datetime(2026, 12, 17, 18)
    assert [(call["time"], call["step"]) for call in calls] == [
        (0, 144),
        (6, 90),
        (12, 144),
        (18, 90),
    ]
    assert all(call["param"] == ["10u", "10v"] for call in calls)
    assert all(call["resol"] == provider_resolution for call in calls)
    assert all(call["levtype"] == "sfc" for call in calls)


def test_latest_discovery_deduplicates_derived_dependencies(monkeypatch):
    calls = []

    class Client:
        session = SimpleNamespace(close=lambda: None)

        def latest(self, *, request):
            calls.append(request)
            return dt.datetime(2026, 12, 17, request["time"])

    monkeypatch.setattr(ecmwf_opendata, "_make_client", lambda _provider: Client())

    ECMWFOpenDataSource().get_last_published_ts(
        _request(
            variables=(
                "relative_humidity_2m",
                "temperature_2m",
                "windspeed_10m",
                "windspeed_10m_x",
            )
        )
    )

    assert all(call["param"] == ["2t", "2d", "10u", "10v"] for call in calls)


def test_latest_discovery_uses_ordered_subset_for_each_cycle(monkeypatch):
    calls = []
    closed = []

    def make_client(provider):
        def latest(*, request):
            hour = request["time"]
            calls.append((provider, hour))
            if provider == "google" and hour == 12:
                raise requests.Timeout()
            if hour == 18:
                raise ValueError("Cannot establish latest date for cycle")
            return dt.datetime(2026, 12, 17, hour)

        return SimpleNamespace(
            latest=latest,
            session=SimpleNamespace(close=lambda: closed.append(provider)),
        )

    monkeypatch.setattr(ecmwf_opendata, "_make_client", make_client)
    request = _request(options={"providers": ["google", "aws"]})
    assert ECMWFOpenDataSource().get_last_published_ts(request).start == dt.datetime(
        2026, 12, 17, 12
    )
    assert calls == [
        ("google", 0), ("google", 6), ("google", 12), ("aws", 12),
        ("google", 18), ("aws", 18),
    ]
    assert closed == ["aws", "google"]
