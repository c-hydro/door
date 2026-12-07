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


class _ItemDownloader(DOORDownloader):
    """Downloader returning a configurable per-timestep result."""

    def __init__(self, items):
        super().__init__()
        self.items = items

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return self.items


class _Payload:
    """Closable payload used to verify the write lifecycle."""

    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _Destination:
    """In-memory destination recording writes and rendered keys."""

    def __init__(self, write_error=None):
        self.write_error = write_error
        self.writes = []

    def write_data(self, data, timestep, **tags):
        self.writes.append((data, timestep, tags))
        if self.write_error is not None:
            raise self.write_error

    def get_key(self, timestep, **tags):
        return f"output/{timestep}/{tags.get('variable', 'data')}"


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


class TestDoorDownloaderItemWriteLifecycle:
    """Test item-local tags, timestep selection, and payload closure."""

    def test_item_timestep_does_not_leak_or_mutate_tags(self):
        source_timestep = "source-timestep"
        override_timestep = "override-timestep"
        first_payload = _Payload()
        second_payload = _Payload()
        first_tags = {"timestep": override_timestep, "variable": "first"}
        second_tags = {"variable": "second"}
        downloader = _ItemDownloader(
            [
                (first_payload, first_tags),
                (second_payload, second_tags),
            ]
        )
        downloader.bounds = object()
        downloader.destination = _Destination()

        downloader._get_and_save_data_ts(source_timestep, "/tmp")

        assert downloader.destination.writes == [
            (first_payload, override_timestep, {"variable": "first"}),
            (second_payload, source_timestep, {"variable": "second"}),
        ]
        assert first_tags == {
            "timestep": override_timestep,
            "variable": "first",
        }
        assert second_tags == {"variable": "second"}
        assert first_payload.closed is True
        assert second_payload.closed is True

    def test_none_tags_are_treated_as_empty(self):
        payload = _Payload()
        downloader = _ItemDownloader([(payload, None)])
        downloader.bounds = object()
        downloader.destination = _Destination()

        downloader._get_and_save_data_ts("source-timestep", "/tmp")

        assert downloader.destination.writes == [
            (payload, "source-timestep", {}),
        ]
        assert payload.closed is True

    @pytest.mark.parametrize(
        "items",
        [None, [], iter(())],
        ids=["none", "empty-list", "empty-iterator"],
    )
    def test_missing_or_empty_results_are_logged(self, items, caplog):
        downloader = _ItemDownloader(items)
        downloader.bounds = object()
        downloader.destination = _Destination()

        downloader._get_and_save_data_ts("source-timestep", "/tmp")

        assert downloader.destination.writes == []
        assert "No data found for timestep source-timestep" in caplog.text

    def test_payload_is_closed_when_destination_write_fails(self):
        payload = _Payload()
        tags = {"timestep": "override-timestep", "variable": "test"}
        downloader = _ItemDownloader([(payload, tags)])
        downloader.bounds = object()
        downloader.destination = _Destination(RuntimeError("write failed"))

        with pytest.raises(RuntimeError, match="write failed"):
            downloader._get_and_save_data_ts("source-timestep", "/tmp")

        assert payload.closed is True
        assert tags == {
            "timestep": "override-timestep",
            "variable": "test",
        }
