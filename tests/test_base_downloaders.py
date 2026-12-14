"""Tests for shared downloader runtime behavior."""

import datetime as dt
import os
from types import SimpleNamespace

import pytest
from d3tools import spatial as sp
from d3tools import timestepping as ts
from d3tools.data import Dataset

from door.base_downloaders import LegacyDownloader


class _TimeDownloader(LegacyDownloader):
    """Minimal downloader used to exercise base time handling."""

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return []


class _NoTimestepsDownloader(_TimeDownloader):
    """Downloader whose valid range contains no source issue or data timestep."""

    def _get_timesteps(self, time_range):
        return []


class _ItemDownloader(LegacyDownloader):
    """Downloader returning a configurable per-timestep result."""

    def __init__(self, items):
        super().__init__()
        self.items = items

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        return self.items


class _CatalogDownloader(_TimeDownloader):
    """Downloader with product and variable metadata for selection tests."""

    available_products = {
        "first": {"metadata": {"values": []}, "frequency": "daily"},
        "second": {"metadata": {"values": ["second"]}, "frequency": "monthly"},
    }
    available_variables = {
        "first": {
            "rain": {"source_name": "precipitation", "attributes": {}},
            "temperature": {"source_name": "temperature", "attributes": {}},
        },
        "second": {
            "wind": {"source_name": "wind", "attributes": {}},
        },
    }


class _PathRecordingDownloader(LegacyDownloader):
    """Downloader recording temporary paths received during processing."""

    def __init__(self, error=None):
        super().__init__()
        self.error = error
        self.paths = []

    def _get_data_ts(self, timestep, space_bounds, tmp_path):
        self.paths.append((tmp_path, os.path.isdir(tmp_path)))
        if self.error is not None:
            raise self.error
        return []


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


class _CatalogueDestination:
    """Destination returning configured last timesteps by output case."""

    def __init__(self, outputs, tile_names=None):
        self.outputs = outputs
        self.tile_names = tile_names
        self.calls = []

    def get_last_ts(self, **case):
        self.calls.append(case)
        key = (case["variable"], case["tile"], case["agg_method"])
        return self.outputs.get(key)


def _configured_downloader(downloader_class=_TimeDownloader):
    downloader = downloader_class()
    downloader.bounds = SimpleNamespace(bbox=(0.0, 0.0, 1.0, 1.0))
    downloader.destination = object()
    return downloader


def _day(day):
    """Build one d3tools daily timestep for completeness tests."""
    date = dt.datetime(2024, 1, day)
    return ts.TimeRange(date, date).days[0]


class TestDoorDownloaderSpatialConfiguration:
    """Test supported spatial-bound forms and configuration reuse."""

    def test_existing_bounding_box_is_retained(self):
        downloader = _TimeDownloader()
        bounds = sp.BoundingBox(1, 2, 3, 4)

        downloader.set_bounds(bounds)

        assert downloader.bounds is bounds

    @pytest.mark.parametrize("coordinates", [[1, 2, 3, 4], (1, 2, 3, 4)])
    def test_coordinate_sequence_creates_bounding_box(self, coordinates):
        downloader = _TimeDownloader()

        downloader.set_bounds(coordinates)

        assert downloader.bounds.bbox == (1.0, 2.0, 3.0, 4.0)

    def test_raster_path_uses_bounding_box_factory(self, monkeypatch):
        downloader = _TimeDownloader()
        expected = sp.BoundingBox(1, 2, 3, 4)
        received = []

        def from_file(path):
            received.append(path)
            return expected

        monkeypatch.setattr(sp.BoundingBox, "from_file", staticmethod(from_file))

        downloader.set_bounds("bounds.tif")

        assert received == ["bounds.tif"]
        assert downloader.bounds is expected

    def test_dataset_uses_bounding_box_factory(self, monkeypatch):
        downloader = _TimeDownloader()
        dataset = Dataset.from_options({"path": "/tmp", "filename": "data.tif"})
        expected = sp.BoundingBox(1, 2, 3, 4)
        received = []

        def from_dataset(value):
            received.append(value)
            return expected

        monkeypatch.setattr(sp.BoundingBox, "from_dataset", staticmethod(from_dataset))

        downloader.set_bounds(dataset)

        assert received == [dataset]
        assert downloader.bounds is expected

    def test_dataset_conversion_error_is_chained(self, monkeypatch):
        downloader = _TimeDownloader()
        dataset = Dataset.from_options({"path": "/tmp", "filename": "data.tif"})

        def from_dataset(value):
            raise RuntimeError("cannot inspect dataset")

        monkeypatch.setattr(sp.BoundingBox, "from_dataset", staticmethod(from_dataset))

        with pytest.raises(ValueError, match="derive bounds") as error:
            downloader.set_bounds(dataset)

        assert isinstance(error.value.__cause__, RuntimeError)

    def test_none_retains_preconfigured_bounds(self):
        downloader = _TimeDownloader()
        expected = sp.BoundingBox(1, 2, 3, 4)
        downloader.bounds = expected

        downloader.set_bounds(None)

        assert downloader.bounds is expected

    def test_malformed_coordinate_sequence_is_rejected(self):
        downloader = _TimeDownloader()

        with pytest.raises(ValueError, match="exactly four"):
            downloader.set_bounds([1, 2, 3])

    def test_unsupported_bounds_are_rejected(self):
        downloader = _TimeDownloader()

        with pytest.raises(TypeError, match="must be a BoundingBox"):
            downloader.set_bounds(object())


class TestDoorDownloaderDestinationConfiguration:
    """Test supported destination forms and configuration reuse."""

    def test_existing_dataset_is_retained(self):
        downloader = _TimeDownloader()
        destination = Dataset.from_options(
            {"path": "/tmp", "filename": "output.tif"}
        )

        downloader.set_destination(destination)

        assert downloader.destination is destination

    def test_path_is_split_into_dataset_options(self, monkeypatch):
        downloader = _TimeDownloader()
        expected = object()
        received = []

        def from_options(options):
            received.append(options)
            return expected

        monkeypatch.setattr(Dataset, "from_options", staticmethod(from_options))

        downloader.set_destination("output/data.tif")

        assert received == [{"path": "output", "filename": "data.tif"}]
        assert downloader.destination is expected

    def test_mapping_is_copied_before_dataset_creation(self, monkeypatch):
        downloader = _TimeDownloader()
        options = {"path": "output", "filename": "data.tif"}
        expected = object()
        received = []

        def from_options(value):
            received.append(value)
            value["filename"] = "changed.tif"
            return expected

        monkeypatch.setattr(Dataset, "from_options", staticmethod(from_options))

        downloader.set_destination(options)

        assert received == [{"path": "output", "filename": "changed.tif"}]
        assert options == {"path": "output", "filename": "data.tif"}
        assert downloader.destination is expected

    def test_none_retains_preconfigured_destination(self):
        downloader = _TimeDownloader()
        expected = object()
        downloader.destination = expected

        downloader.set_destination(None)

        assert downloader.destination is expected

    def test_unsupported_destination_is_rejected(self):
        downloader = _TimeDownloader()

        with pytest.raises(TypeError, match="must be a d3tools Dataset"):
            downloader.set_destination(object())


class TestDoorDownloaderCatalogueSelection:
    """Test product and variable validation and catalogue isolation."""

    def test_product_is_normalized_and_metadata_is_copied(self):
        downloader = _CatalogDownloader()

        downloader.set_product("FIRST")
        downloader.metadata["values"].append("runtime")

        assert downloader.product == "first"
        assert downloader.frequency == "daily"
        assert _CatalogDownloader.available_products["first"]["metadata"] == {
            "values": []
        }

    def test_invalid_product_does_not_replace_existing_state(self):
        downloader = _CatalogDownloader()
        downloader.set_product("first")

        with pytest.raises(ValueError, match="Product missing not available"):
            downloader.set_product("missing")

        assert downloader.product == "first"
        assert downloader.frequency == "daily"

    def test_product_must_be_a_string(self):
        downloader = _CatalogDownloader()

        with pytest.raises(TypeError, match="must be a string"):
            downloader.set_product(1)

    def test_none_selects_independent_copies_of_all_product_variables(self):
        downloader = _CatalogDownloader()
        downloader.set_product("first")

        downloader.set_variables(None)
        downloader.variables["rain"]["attributes"]["units"] = "mm"

        assert list(downloader.variables) == ["rain", "temperature"]
        assert _CatalogDownloader.available_variables["first"]["rain"] == {
            "source_name": "precipitation",
            "attributes": {},
        }

    @pytest.mark.parametrize("variables", ["rain", ["rain"], ("rain",)])
    def test_supported_variable_input_forms_are_normalized(self, variables):
        downloader = _CatalogDownloader()
        downloader.set_product("first")

        downloader.set_variables(variables)

        assert list(downloader.variables) == ["rain"]

    def test_unavailable_variable_is_rejected_without_replacing_state(self):
        downloader = _CatalogDownloader()
        downloader.set_product("first")
        downloader.set_variables("rain")

        with pytest.raises(ValueError, match="Variables not available: missing"):
            downloader.set_variables(["temperature", "missing"])

        assert list(downloader.variables) == ["rain"]

    @pytest.mark.parametrize("variables", [[], (), 1, {"rain"}, b"rain"])
    def test_invalid_variable_collections_are_rejected(self, variables):
        downloader = _CatalogDownloader()
        downloader.set_product("first")

        error = ValueError if variables in ([], ()) else TypeError
        with pytest.raises(error):
            downloader.set_variables(variables)

    def test_variable_collection_must_contain_only_strings(self):
        downloader = _CatalogDownloader()
        downloader.set_product("first")

        with pytest.raises(TypeError, match="contain only strings"):
            downloader.set_variables(["rain", 1])


class TestDoorDownloaderTemporaryDirectories:
    """Test temporary-directory sharing and deterministic cleanup."""

    def test_separate_directory_is_used_and_cleaned_for_each_timestep(self):
        downloader = _PathRecordingDownloader()
        downloader.bounds = object()
        downloader.destination = object()

        downloader._loop_timesteps_and_save_data(["first", "second"])

        paths = [path for path, existed_during_call in downloader.paths]
        assert all(existed_during_call for path, existed_during_call in downloader.paths)
        assert len(set(paths)) == 2
        assert all(not os.path.exists(path) for path in paths)

    def test_single_directory_is_shared_and_cleaned(self):
        downloader = _PathRecordingDownloader()
        downloader.single_temp_folder = True
        downloader.bounds = object()
        downloader.destination = object()

        downloader._loop_timesteps_and_save_data(["first", "second"])

        paths = [path for path, existed_during_call in downloader.paths]
        assert all(existed_during_call for path, existed_during_call in downloader.paths)
        assert len(set(paths)) == 1
        assert not os.path.exists(paths[0])

    def test_directory_is_cleaned_when_processing_raises(self):
        downloader = _PathRecordingDownloader(RuntimeError("processing failed"))
        downloader.bounds = object()
        downloader.destination = object()

        with pytest.raises(RuntimeError, match="processing failed"):
            downloader._loop_timesteps_and_save_data(["first"])

        assert len(downloader.paths) == 1
        path, existed_during_call = downloader.paths[0]
        assert existed_during_call is True
        assert not os.path.exists(path)


class TestDoorDownloaderOutputCompleteness:
    """Test destination completeness across variables and tiles."""

    def test_last_output_is_earliest_complete_case(self, monkeypatch):
        downloader = _TimeDownloader()
        downloader.variables = {"rain": {}, "temperature": {}}
        downloader.destination = _CatalogueDestination(
            {
                ("rain", "west", "__agg_method__"): _day(4),
                ("rain", "east", "__agg_method__"): _day(3),
                ("temperature", "west", "__agg_method__"): _day(2),
                ("temperature", "east", "__agg_method__"): _day(3),
            },
            tile_names=["west", "east"],
        )
        published = _day(5)
        source_calls = []

        def get_last_published_ts(**kwargs):
            source_calls.append(kwargs)
            return published

        monkeypatch.setattr(
            downloader,
            "get_last_published_ts",
            get_last_published_ts,
        )

        last_input, last_output = downloader.get_last_ts(product="daily")

        assert last_input is published
        assert last_output == _day(2)
        assert all(call["product"] == "daily" for call in downloader.destination.calls)
        assert source_calls == [{}]

    def test_missing_case_makes_destination_incomplete(self, monkeypatch):
        downloader = _TimeDownloader()
        downloader.variables = {"rain": {}, "temperature": {}}
        downloader.destination = _CatalogueDestination(
            {
                ("rain", "west", "__agg_method__"): _day(4),
                ("rain", "east", "__agg_method__"): _day(3),
                ("temperature", "east", "__agg_method__"): _day(4),
            },
            tile_names=["west", "east"],
        )
        published = _day(5)
        monkeypatch.setattr(
            downloader,
            "get_last_published_ts",
            lambda **kwargs: published,
        )

        last_input, last_output = downloader.get_last_ts()

        assert last_input is published
        assert last_output is None
        assert [call["variable"] for call in downloader.destination.calls] == [
            "rain",
            "rain",
            "temperature",
        ]

    def test_unconfigured_tiles_are_treated_as_one_output_case(self, monkeypatch):
        downloader = _TimeDownloader()
        downloader.destination = _CatalogueDestination(
            {("__var__", "__tile__", "__agg_method__"): _day(3)}
        )
        published = _day(4)
        monkeypatch.setattr(
            downloader,
            "get_last_published_ts",
            lambda **kwargs: published,
        )

        last_input, last_output = downloader.get_last_ts()

        assert last_input is published
        assert last_output == _day(3)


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
