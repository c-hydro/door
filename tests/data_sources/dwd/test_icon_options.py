"""Tests for ICON downloader option validation."""

from door.data_sources.dwd.icon_downloader import ICONDownloader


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
