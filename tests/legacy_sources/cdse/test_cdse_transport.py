"""Tests for bounded CDSE token retrieval."""

from door.legacy_sources.cdse import cdse_downloader


class _Response:
    def __init__(self):
        self.closed = False

    def json(self):
        return {"access_token": "access", "refresh_token": "refresh"}

    def close(self):
        self.closed = True


class _Transport:
    instance = None

    def __init__(self):
        self.response = _Response()
        self.calls = []
        type(self).instance = self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return None

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.response


def test_access_token_uses_shared_transport(monkeypatch):
    monkeypatch.setattr(cdse_downloader, "HTTPTransport", _Transport)
    downloader = cdse_downloader.CDSEDownloader.__new__(cdse_downloader.CDSEDownloader)
    downloader.credentials = "username:password"
    downloader.refresh_token = None

    token = downloader._get_access_token()

    transport = _Transport.instance
    assert token == "access"
    assert downloader.refresh_token == "refresh"
    assert transport.calls == [
        (
            "POST",
            downloader.TOKEN_URL,
            {
                "data": {
                    "client_id": "cdse-public",
                    "grant_type": "password",
                    "username": "username",
                    "password": "password",
                },
                "allow_redirects": False,
            },
        )
    ]
    assert transport.response.closed
