"""Regression tests for side-effect-free legacy downloader construction."""

from door.base_downloaders import FTPDownloader
from door.legacy_sources.cds.cds_downloader import CDSDownloader
from door.legacy_sources.cdse.cdse_downloader import CDSEDownloader
from door.legacy_sources.cdse.cdses3_downloader import CDSES3Downloader
from door.legacy_sources.ecmwf_opendata.ecmwf_opendata_downloader import (
    ECMWFOpenDataDownloader,
)
from door.legacy_sources.hsaf.hsaf_downloader import HSAFDownloader
from door.legacy_sources.jaxa.gsmap_downloader import GSMAPDownloader


class _FTPDownloader(FTPDownloader):
    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return ()


def _unexpected_side_effect(*_args, **_kwargs):
    raise AssertionError("constructor attempted authentication or a remote connection")


def test_ftp_constructor_does_not_connect(monkeypatch):
    monkeypatch.setattr("door.base_downloaders.ftplib.FTP", _unexpected_side_effect)

    downloader = _FTPDownloader("example.test")

    assert downloader.client is None


def test_ftp_connect_and_close_are_explicit(monkeypatch):
    calls = []

    class FakeFTP:
        def connect(self, host, port):
            calls.append(("connect", host, port))

        def login(self, user, password):
            calls.append(("login", user, password))

        def close(self):
            calls.append(("close",))

    monkeypatch.setattr("door.base_downloaders.ftplib.FTP", FakeFTP)
    downloader = _FTPDownloader("example.test", user="user", password="secret")

    downloader.connect()
    downloader.close()

    assert calls == [
        ("connect", "example.test", 21),
        ("login", "user", "secret"),
        ("close",),
    ]
    assert downloader.client is None


def test_cds_constructor_does_not_create_client(monkeypatch):
    monkeypatch.setattr(
        "door.legacy_sources.cds.cds_downloader.cdsapi.Client", _unexpected_side_effect
    )

    downloader = CDSDownloader("example-dataset")

    assert downloader._client is None


def test_ecmwf_constructor_does_not_create_client(monkeypatch):
    monkeypatch.setattr(
        "door.legacy_sources.ecmwf_opendata.ecmwf_opendata_downloader.Client",
        _unexpected_side_effect,
    )

    downloader = ECMWFOpenDataDownloader("HRES")

    assert downloader._client is None


def test_cdse_constructor_does_not_authenticate(monkeypatch):
    monkeypatch.setattr(CDSEDownloader, "_make_session", _unexpected_side_effect)
    monkeypatch.setattr(CDSEDownloader, "_get_access_token", _unexpected_side_effect)

    downloader = CDSEDownloader("fapar")

    assert downloader.session is None
    assert downloader.token is None


def test_cdse_s3_constructor_does_not_authenticate(monkeypatch):
    monkeypatch.setattr(CDSES3Downloader, "_make_client", _unexpected_side_effect)

    downloader = CDSES3Downloader("fapar")

    assert downloader.s3_client is None


def test_hsaf_constructor_does_not_resolve_credentials(monkeypatch):
    monkeypatch.setattr(
        "door.legacy_sources.hsaf.hsaf_downloader.get_credentials", _unexpected_side_effect
    )
    product = next(iter(HSAFDownloader.available_products))

    downloader = HSAFDownloader(product)

    assert downloader.client is None


def test_jaxa_constructor_does_not_read_netrc(monkeypatch):
    monkeypatch.setattr(GSMAPDownloader, "read_netrc_credentials", _unexpected_side_effect)
    product = next(iter(GSMAPDownloader.available_products))

    downloader = GSMAPDownloader(product)

    assert downloader.client is None
