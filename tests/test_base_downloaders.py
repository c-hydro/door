"""Tests for shared downloader runtime behavior."""

import datetime as dt
from types import SimpleNamespace

import pytest

from d3tools import timestepping as ts
from door.base_downloaders import DOORDownloader


class _TimeDownloader(DOORDownloader):
    """Minimal downloader used to exercise base time handling."""

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return []


class _NoTimestepsDownloader(_TimeDownloader):
    """Downloader whose valid range contains no source issue or data timestep."""

    def _get_timesteps(self, time_range):
        return []


def _configured_downloader(downloader_class=_TimeDownloader):
    downloader = downloader_class()
    downloader.bounds = SimpleNamespace(bbox=(0.0, 0.0, 1.0, 1.0))
    downloader.destination = object()
    return downloader


class TestDoorDownloaderTimeRangeValidation:
    """Test normalisation and rejection of downloader time inputs."""

    def test_time_range_is_returned_unchanged(self):
        downloader = _configured_downloader()
        time_range = ts.TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 2),
        )

        checked = downloader._check_get_data_args(time_range)

        assert checked is time_range

    def test_datetime_sequence_is_sorted_without_mutating_input(self):
        downloader = _configured_downloader()
        times = [
            dt.datetime(2024, 1, 3),
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 2),
        ]
        original = times.copy()

        checked = downloader._check_get_data_args(times)

        assert checked.start == dt.datetime(2024, 1, 1)
        assert checked.end == dt.datetime(2024, 1, 3)
        assert times == original

    def test_single_datetime_creates_zero_length_range(self):
        downloader = _configured_downloader()
        timestamp = dt.datetime(2024, 1, 1, 12)

        checked = downloader._check_get_data_args([timestamp])

        assert checked.start == timestamp
        assert checked.end == timestamp

    def test_empty_sequence_is_rejected(self):
        downloader = _configured_downloader()

        with pytest.raises(ValueError, match="sequence cannot be empty"):
            downloader._check_get_data_args([])

    @pytest.mark.parametrize(
        "value",
        ["2024-01-01", b"2024-01-01", 1, None],
    )
    def test_non_range_values_are_rejected(self, value):
        downloader = _configured_downloader()

        with pytest.raises(TypeError, match="must be a TimeRange"):
            downloader._check_get_data_args(value)

    @pytest.mark.parametrize(
        "values",
        [
            ["2024-01-01", "2024-01-02"],
            [dt.datetime(2024, 1, 1), "2024-01-02"],
        ],
    )
    def test_sequences_with_non_datetime_values_are_rejected(self, values):
        downloader = _configured_downloader()

        with pytest.raises(TypeError, match="must contain only datetimes"):
            downloader._check_get_data_args(values)


class TestDoorDownloaderEmptyTimesteps:
    """Test valid ranges for which a source returns no timesteps."""

    def test_get_data_logs_and_returns_without_looping(self, caplog, monkeypatch):
        downloader = _configured_downloader(_NoTimestepsDownloader)
        time_range = ts.TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 2),
        )

        def fail_if_called(timesteps):
            raise AssertionError("download loop should not run")

        monkeypatch.setattr(downloader, "_loop_timesteps_and_save_data", fail_if_called)

        result = downloader.get_data(time_range)

        assert result is None
        assert "No timesteps found" in caplog.text
