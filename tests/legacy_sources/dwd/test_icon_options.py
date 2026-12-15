"""Tests for ICON options and shared transport use."""

from pathlib import Path

from door.legacy_sources.dwd import icon_downloader
from door.legacy_sources.dwd.icon_downloader import ICONDownloader


class TestIconDownloaderOptions:
    """Test ICON-specific handling layered over base option isolation."""

    def test_defaults_are_returned_without_input(self):
        downloader = ICONDownloader("ICON0p125")

        checked = downloader.check_options()

        assert checked == ICONDownloader.default_options
        assert checked is not ICONDownloader.default_options

    def test_forecast_horizon_is_limited_without_mutating_input(self):
        downloader = ICONDownloader("ICON0p125")
        supplied = {"frc_max_step": 240}

        checked = downloader.check_options(supplied)

        assert checked["frc_max_step"] == 180
        assert supplied == {"frc_max_step": 240}

    def test_ancillary_download_uses_shared_transport(self, monkeypatch, tmp_path):
        downloader = ICONDownloader("ICON0p125")
        calls = []
        extracted = []

        class Transport:
            def download(self, url, destination):
                calls.append((url, Path(destination)))
                Path(destination).write_bytes(b"archive")

        downloader._http_transport = Transport()
        monkeypatch.setattr(
            icon_downloader,
            "untar_file",
            lambda path, move_to_root: extracted.append((Path(path), move_to_root)),
        )

        downloader._ensure_ancillary_files(str(tmp_path))

        archive = tmp_path / "binary_grids.tar.bz2"
        assert calls == [
            (
                downloader.ancillary_remote_path + downloader.ancillary_remote_file,
                archive,
            )
        ]
        assert extracted == [(archive, True)]
