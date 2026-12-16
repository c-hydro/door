"""Tests for bounded FTP downloads."""

import ftplib

import pytest

from door.core import AssetNotPublished, AuthenticationError, TransportError
from door.utils import FTPTransport, RetryPolicy


class _FTPClient:
    def __init__(self, outcomes=(), listings=()):
        self.outcomes = list(outcomes)
        self.listings = list(listings)
        self.connect_calls = []
        self.login_calls = []
        self.retrieve_calls = []
        self.list_calls = []
        self.quit_calls = 0
        self.close_calls = 0

    def connect(self, host, port, timeout):
        self.connect_calls.append((host, port, timeout))

    def login(self, user, passwd):
        self.login_calls.append((user, passwd))

    def retrbinary(self, command, callback, blocksize):
        self.retrieve_calls.append((command, blocksize))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        for chunk in outcome:
            callback(chunk)

    def nlst(self, directory):
        self.list_calls.append(directory)
        outcome = self.listings.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def quit(self):
        self.quit_calls += 1

    def close(self):
        self.close_calls += 1


class _ClientFactory:
    def __init__(self, clients):
        self.clients = list(clients)
        self.calls = 0

    def __call__(self):
        self.calls += 1
        return self.clients.pop(0)


def test_download_connects_lazily_and_reuses_connection(tmp_path):
    client = _FTPClient([(b"first",), (b"second",)])
    factory = _ClientFactory([client])
    transport = FTPTransport(
        "ftp.example",
        username="user",
        password="secret",
        timeout=12,
        client_factory=factory,
    )

    assert factory.calls == 0
    first = transport.download("/one.tif", tmp_path / "one.tif")
    second = transport.download("/two.tif", tmp_path / "two.tif")

    assert first.read_bytes() == b"first"
    assert second.read_bytes() == b"second"
    assert factory.calls == 1
    assert client.connect_calls == [("ftp.example", 21, 12)]
    assert client.login_calls == [("user", "secret")]
    assert client.retrieve_calls == [
        ("RETR /one.tif", 1024 * 1024),
        ("RETR /two.tif", 1024 * 1024),
    ]


def test_download_atomically_replaces_destination(tmp_path):
    client = _FTPClient([(b"new", b"-data")])
    destination = tmp_path / "nested" / "data.tif"
    destination.parent.mkdir()
    destination.write_bytes(b"old")
    transport = FTPTransport("ftp.example", client_factory=lambda: client)

    result = transport.download("/data.tif", destination)

    assert result == destination
    assert destination.read_bytes() == b"new-data"
    assert not list(destination.parent.glob(".data.tif.*.part"))


def test_missing_asset_removes_partial_and_preserves_destination(tmp_path):
    client = _FTPClient([ftplib.error_perm("550 file unavailable")])
    destination = tmp_path / "data.tif"
    destination.write_bytes(b"old")
    transport = FTPTransport("ftp.example", client_factory=lambda: client)

    with pytest.raises(AssetNotPublished, match="/missing.tif"):
        transport.download("/missing.tif", destination)

    assert destination.read_bytes() == b"old"
    assert not list(tmp_path.glob(".data.tif.*.part"))


def test_login_rejection_raises_authentication_error(tmp_path):
    client = _FTPClient()

    def reject_login(user, passwd):
        raise ftplib.error_perm("530 login incorrect")

    client.login = reject_login
    transport = FTPTransport("ftp.example", client_factory=lambda: client)

    with pytest.raises(AuthenticationError, match="ftp.example"):
        transport.download("/data.tif", tmp_path / "data.tif")

    assert client.close_calls == 1


def test_transient_failure_reconnects_and_retries(tmp_path):
    first = _FTPClient([ftplib.error_temp("421 service unavailable")])
    second = _FTPClient([(b"complete",)])
    factory = _ClientFactory([first, second])
    delays = []
    transport = FTPTransport(
        "ftp.example",
        retry=RetryPolicy(max_attempts=2, backoff_base=0, jitter=0),
        sleep=delays.append,
        client_factory=factory,
    )

    result = transport.download("/data.tif", tmp_path / "data.tif")

    assert result.read_bytes() == b"complete"
    assert first.close_calls == 1
    assert factory.calls == 2
    assert delays == [0]


def test_failed_size_check_removes_partial_and_preserves_destination(tmp_path):
    clients = [_FTPClient([(b"short",)]), _FTPClient([(b"short",)])]
    destination = tmp_path / "data.tif"
    destination.write_bytes(b"old")
    transport = FTPTransport(
        "ftp.example",
        retry=RetryPolicy(max_attempts=2, backoff_base=0, jitter=0),
        sleep=lambda _delay: None,
        client_factory=_ClientFactory(clients),
    )

    with pytest.raises(TransportError, match="after 2 attempts"):
        transport.download("/data.tif", destination, min_size=100)

    assert destination.read_bytes() == b"old"
    assert not list(tmp_path.glob(".data.tif.*.part"))


def test_context_manager_closes_reused_connection(tmp_path):
    client = _FTPClient([(b"data",)])

    with FTPTransport("ftp.example", client_factory=lambda: client) as transport:
        transport.download("/data.tif", tmp_path / "data.tif")

    assert client.quit_calls == 1


def test_list_names_connects_lazily_and_reuses_connection():
    client = _FTPClient(listings=[("one.tif", "two.tif"), ("three.tif",)])
    transport = FTPTransport("ftp.example", client_factory=lambda: client)

    assert transport.list_names("/first") == ("one.tif", "two.tif")
    assert transport.list_names("/second") == ("three.tif",)

    assert client.connect_calls == [("ftp.example", 21, 60.0)]
    assert client.list_calls == ["/first", "/second"]


def test_list_names_maps_missing_directory():
    client = _FTPClient(listings=[ftplib.error_perm("550 unavailable")])
    transport = FTPTransport("ftp.example", client_factory=lambda: client)

    with pytest.raises(AssetNotPublished, match="/missing"):
        transport.list_names("/missing")


def test_list_names_reconnects_after_transient_failure():
    first = _FTPClient(listings=[ftplib.error_temp("421 unavailable")])
    second = _FTPClient(listings=[("available.tif",)])
    transport = FTPTransport(
        "ftp.example",
        retry=RetryPolicy(max_attempts=2, backoff_base=0, jitter=0),
        sleep=lambda _delay: None,
        client_factory=_ClientFactory([first, second]),
    )

    assert transport.list_names("/data") == ("available.tif",)
    assert first.close_calls == 1
