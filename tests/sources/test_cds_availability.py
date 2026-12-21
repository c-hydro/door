"""Mocked availability tests for CDS ERA5 products."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Hour, Month, TimeRange

from door.core import DataValidationError, DownloadRequest, TransportError
from door.sources import cds
from door.sources.cds import CDSDataSource


def _request(*, product="era5", frequency="daily"):
    return DownloadRequest(
        product=product,
        variables=("temperature_2m",),
        time=TimeRange(dt.datetime(2024, 1, 1), dt.datetime(2024, 1, 1, 23, 59)),
        bounds=BoundingBox(-10, -10, 10, 10),
        temporal_frequency=frequency,
    )


class _Response:
    def __init__(self, payload=None, *, json_error=None):
        self.payload = payload
        self.json_error = json_error
        self.closed = False

    def json(self):
        if self.json_error is not None:
            raise self.json_error
        return self.payload

    def close(self):
        self.closed = True


def _install_transport(monkeypatch, response=None, *, request_error=None):
    calls = []
    transports = []

    class Transport:
        def __init__(self):
            self.closed = False
            transports.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.closed = True

        def request(self, method, url):
            calls.append((method, url))
            if request_error is not None:
                raise request_error
            return response

    monkeypatch.setattr(cds, "HTTPTransport", Transport)
    return calls, transports


def _catalogue_payload(upper):
    return {
        "extent": {
            "temporal": {
                "interval": [["1940-01-01T00:00:00+00:00", upper]],
            }
        }
    }


@pytest.mark.parametrize(
    ("product", "dataset"),
    [
        ("era5", "reanalysis-era5-single-levels"),
        ("era5-land", "reanalysis-era5-land"),
    ],
)
def test_availability_queries_selected_product_catalogue(monkeypatch, product, dataset):
    response = _Response(_catalogue_payload("2026-12-15T00:00:00+00:00"))
    calls, transports = _install_transport(monkeypatch, response)

    published = CDSDataSource().get_last_published_ts(_request(product=product, frequency="daily"))

    assert published == Day.from_date(dt.datetime(2026, 12, 15))
    assert calls == [
        (
            "GET",
            f"https://cds.climate.copernicus.eu/api/catalogue/v1/collections/{dataset}",
        )
    ]
    assert response.closed
    assert transports[0].closed


@pytest.mark.parametrize(
    ("frequency", "expected"),
    [
        ("hourly", Hour.from_date(dt.datetime(2026, 12, 15, 23))),
        ("daily", Day.from_date(dt.datetime(2026, 12, 15))),
        ("dekads", Dekad.from_date(dt.datetime(2026, 12, 10))),
        ("monthly", Month.from_date(dt.datetime(2026, 11, 30))),
    ],
)
def test_availability_returns_latest_period_completed_by_catalogue_date(
    monkeypatch, frequency, expected
):
    response = _Response(_catalogue_payload("2026-12-15T00:00:00Z"))
    _install_transport(monkeypatch, response)

    published = CDSDataSource().get_last_published_ts(_request(frequency=frequency))

    assert published == expected


@pytest.mark.parametrize(
    ("upper", "frequency", "expected"),
    [
        ("2026-12-10T00:00:00Z", "dekads", Dekad.from_date("2026-12-10")),
        ("2026-12-20T00:00:00Z", "dekads", Dekad.from_date("2026-12-20")),
        ("2026-12-31T00:00:00Z", "dekads", Dekad.from_date("2026-12-31")),
        ("2026-01-01T00:00:00Z", "dekads", Dekad.from_date("2025-12-31")),
        ("2024-02-29T00:00:00Z", "monthly", Month.from_date("2024-02-29")),
        ("2025-01-01T00:00:00Z", "monthly", Month.from_date("2024-12-31")),
    ],
)
def test_availability_honors_completed_period_boundaries(monkeypatch, upper, frequency, expected):
    response = _Response(_catalogue_payload(upper))
    _install_transport(monkeypatch, response)

    published = CDSDataSource().get_last_published_ts(_request(frequency=frequency))

    assert published == expected


def test_availability_normalizes_catalogue_timestamp_to_utc(monkeypatch):
    response = _Response(_catalogue_payload("2026-12-16T00:30:00+02:00"))
    _install_transport(monkeypatch, response)

    published = CDSDataSource().get_last_published_ts(_request(frequency="daily"))

    assert published == Day.from_date("2026-12-15")


def test_availability_propagates_transport_failure_and_closes_transport(monkeypatch):
    calls, transports = _install_transport(monkeypatch, request_error=TransportError("offline"))

    with pytest.raises(TransportError, match="offline"):
        CDSDataSource().get_last_published_ts(_request())

    assert len(calls) == 1
    assert transports[0].closed


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"extent": {"temporal": {"interval": []}}},
        {"extent": {"temporal": {"interval": "invalid"}}},
        {"extent": {"temporal": {"interval": [["1940-01-01", None]]}}},
        _catalogue_payload("not-a-timestamp"),
        _catalogue_payload("2026-12-15T00:00:00"),
    ],
)
def test_availability_rejects_invalid_catalogue_metadata(monkeypatch, payload):
    response = _Response(payload)
    _install_transport(monkeypatch, response)

    with pytest.raises(DataValidationError, match="temporal extent"):
        CDSDataSource().get_last_published_ts(_request())

    assert response.closed


def test_availability_rejects_invalid_json_and_closes_response(monkeypatch):
    response = _Response(json_error=ValueError("invalid JSON"))
    _, transports = _install_transport(monkeypatch, response)

    with pytest.raises(DataValidationError, match="valid JSON"):
        CDSDataSource().get_last_published_ts(_request())

    assert response.closed
    assert transports[0].closed
