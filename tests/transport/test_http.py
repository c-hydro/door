"""Tests for bounded HTTP operations and atomic downloads."""

import pytest
import requests

from door.core import AuthenticationError, TransportError
from door.transport import HTTPTransport, RetryPolicy


class _Response:
    def __init__(self, status_code=200, chunks=()):
        self.status_code = status_code
        self._chunks = chunks
        self.closed = False

    def iter_content(self, _chunk_size):
        yield from self._chunks

    def close(self):
        self.closed = True


class _Session:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = []
        self.closed = False

    def request(self, method, url, **kwargs):
        self.calls.append((method, url, kwargs))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def close(self):
        self.closed = True


def test_request_enforces_timeout_and_tls_verification():
    response = _Response()
    session = _Session([response])
    transport = HTTPTransport(session=session, timeout=(3, 9))

    assert transport.request("GET", "https://provider.example") is response
    assert session.calls == [
        (
            "GET",
            "https://provider.example",
            {"timeout": (3, 9), "verify": True},
        )
    ]


def test_request_retries_transient_status_and_connection_failure():
    first = _Response(503)
    final = _Response(200)
    session = _Session([first, requests.ConnectionError("offline"), final])
    delays = []
    transport = HTTPTransport(
        session=session,
        retry=RetryPolicy(max_attempts=3, backoff_base=0, jitter=0),
        sleep=delays.append,
    )

    assert transport.request("GET", "https://provider.example") is final
    assert first.closed
    assert delays == [0, 0]


def test_request_raises_typed_authentication_error():
    response = _Response(401)
    transport = HTTPTransport(session=_Session([response]))

    with pytest.raises(AuthenticationError, match="provider.example"):
        transport.request("GET", "https://provider.example")

    assert response.closed


def test_request_stops_after_bounded_attempts():
    session = _Session([requests.Timeout("slow"), requests.Timeout("still slow")])
    transport = HTTPTransport(
        session=session,
        retry=RetryPolicy(max_attempts=2, backoff_base=0, jitter=0),
        sleep=lambda _delay: None,
    )

    with pytest.raises(TransportError, match="after 2 attempts"):
        transport.request("GET", "https://provider.example")

    assert len(session.calls) == 2


def test_download_streams_and_atomically_replaces_destination(tmp_path):
    response = _Response(chunks=[b"abc", b"", b"def"])
    destination = tmp_path / "nested" / "data.bin"
    destination.parent.mkdir()
    destination.write_bytes(b"old")
    transport = HTTPTransport(session=_Session([response]))

    result = transport.download("https://provider.example/data", destination)

    assert result == destination
    assert destination.read_bytes() == b"abcdef"
    assert not list(destination.parent.glob(".data.bin.*.part"))
    assert response.closed


def test_failed_download_removes_partial_and_preserves_destination(tmp_path):
    response = _Response(chunks=[b"short"])
    destination = tmp_path / "data.bin"
    destination.write_bytes(b"old")
    transport = HTTPTransport(session=_Session([response]))

    with pytest.raises(TransportError, match="expected at least"):
        transport.download("https://provider.example/data", destination, min_size=100)

    assert destination.read_bytes() == b"old"
    assert not list(tmp_path.glob(".data.bin.*.part"))
