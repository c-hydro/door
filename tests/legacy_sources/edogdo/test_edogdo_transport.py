"""Tests for bounded EDOGDO directory retrieval."""

from door.legacy_sources.edogdo import edogdo_downloader


class _Response:
    text = '<a href="ver1-2-3/">version</a>'

    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _Transport:
    instances = []

    def __init__(self):
        self.response = _Response()
        self.calls = []
        self.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def request(self, method, url):
        self.calls.append((method, url))
        return self.response


def test_listing_uses_shared_transport_and_closes_response(monkeypatch):
    monkeypatch.setattr(edogdo_downloader, "HTTPTransport", _Transport)

    listing = edogdo_downloader.EDOGDODownloader._get_listing(
        "https://provider.example/data/"
    )

    transport = _Transport.instances[-1]
    assert listing == _Response.text
    assert transport.calls == [("GET", "https://provider.example/data/")]
    assert transport.response.closed
