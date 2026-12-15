"""Tests for verified, paginated CMR catalogue transport."""

import datetime as dt

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.legacy_sources.earthdata import cmr_downloader
from door.legacy_sources.earthdata.cmr_downloader import CMRDownloader


class _CMRDownloader(CMRDownloader):
    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return ()


class _Response:
    def __init__(self, payload, search_after=None):
        self._payload = payload
        self.headers = {}
        if search_after is not None:
            self.headers["CMR-Search-After"] = search_after
        self.closed = False

    def json(self):
        return self._payload

    def close(self):
        self.closed = True


class _Transport:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        return None

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        return self.responses.pop(0)


def _page(url):
    return {
        "feed": {
            "entry": [
                {
                    "links": [
                        {
                            "href": url,
                            "rel": "http://esipfed.org/ns/fedsearch/1.1/data#",
                        }
                    ]
                }
            ]
        }
    }


def test_cmr_search_processes_final_page_with_verified_shared_transport(monkeypatch):
    first = _Response(_page("https://data.example/first.h5"), search_after="next")
    final = _Response(_page("https://data.example/final.h5"))
    transport = _Transport([first, final])
    monkeypatch.setattr(cmr_downloader, "HTTPTransport", lambda: transport)
    downloader = object.__new__(_CMRDownloader)
    downloader.file_ext = [".h5"]
    downloader.build_cmr_query = lambda *_args: "https://cmr.example/query"

    urls = downloader.cmr_search(
        TimeRange(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)),
        BoundingBox(-10, -5, 10, 5),
    )

    assert urls == [
        "https://data.example/first.h5",
        "https://data.example/final.h5",
    ]
    assert transport.calls[0][2]["headers"] == {}
    assert transport.calls[1][2]["headers"] == {"CMR-Search-After": "next"}
    assert first.closed and final.closed
