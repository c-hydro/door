"""Tests for legacy helpers delegated to the Phase 1C safety layer."""

import gzip
from pathlib import Path

from door.base_downloaders import URLDownloader
from door.utils.auth import get_credentials
from door.utils.io import decompress_gz


class _URLDownloader(URLDownloader):
    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return ()


class _Transport:
    def __init__(self):
        self.calls = []

    def download(self, url, destination, **kwargs):
        self.calls.append((url, Path(destination), kwargs))
        Path(destination).write_bytes(b"downloaded")


def test_url_downloader_uses_injected_atomic_transport(tmp_path):
    transport = _Transport()
    downloader = _URLDownloader(
        "https://provider.example/{name}", transport=transport
    )
    destination = tmp_path / "data.bin"

    success = downloader.download(destination, name="data", auth=("user", "secret"))

    assert success
    assert destination.read_bytes() == b"downloaded"
    assert transport.calls == [
        (
            "https://provider.example/data",
            destination,
            {"auth": ("user", "secret"), "min_size": None},
        )
    ]


def test_legacy_credentials_delegate_to_redacted_resolver(monkeypatch):
    monkeypatch.setenv("SOURCE_USER", "alice")
    monkeypatch.setenv("SOURCE_PASSWORD", "secret")

    credentials = get_credentials(
        env_variables={"username": "SOURCE_USER", "password": "SOURCE_PASSWORD"},
        encode=False,
    )

    assert credentials == "alice:secret"


def test_legacy_gzip_helper_uses_atomic_decompression(tmp_path):
    source = tmp_path / "data.txt.gz"
    with gzip.open(source, "wb") as stream:
        stream.write(b"content")

    output = decompress_gz(str(source))

    assert output == str(tmp_path / "data.txt")
    assert Path(output).read_bytes() == b"content"
