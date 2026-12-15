"""Tests for bounded JRA catalogue retrieval."""

import datetime as dt

from door.legacy_sources.jra.jra_downloader import JRADownloader


class _Response:
    text = '<a href="202401/catalog.html">January</a>'

    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _Transport:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def request(self, method, url):
        self.calls.append((method, url))
        return self.response


def test_last_published_date_uses_shared_transport():
    response = _Response()
    transport = _Transport(response)
    downloader = JRADownloader.__new__(JRADownloader)
    downloader.variables = {"precipitation": {"dataset": "fcst_phy2m"}}
    downloader.data_list = "https://provider.example/{dataset}/catalog.html"
    downloader._http_transport = transport

    published = downloader.get_last_published_date()

    assert published == dt.datetime(2024, 1, 31)
    assert transport.calls == [
        ("GET", "https://provider.example/fcst_phy2m/catalog.html")
    ]
    assert response.closed
