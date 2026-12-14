"""Tests for LegacyDownloader factory and option behavior."""

from copy import deepcopy

import pytest

from door.base_downloaders import LegacyDownloader


class _TestDownloader(LegacyDownloader):
    source = "__test_source__"
    default_options = {}

    def __init__(self, required_arg: str, extra: str | None = None):
        super().__init__()
        self.required_arg = required_arg
        self.extra = extra

    def _get_data_ts(self, time_range, space_bounds, tmp_path):
        return []


class _OptionsDownloader(LegacyDownloader):
    source = "__options_test_source__"
    default_options = {
        "nested": {"values": []},
        "labels": ["default"],
        "workflow_object": None,
    }

    def _get_data_ts(self, time_range, space_bounds, tmp_path):
        return []


class _WorkflowObject:
    def get_key(self):
        return "test-key"


class TestDoorDownloaderFromOptions:
    """Test DOOR downloader object construction from options payloads."""

    def test_from_options_with_mapping_builds_downloader(self, monkeypatch):
        source_cfg = {
            "source": "__test_source__",
            "required_arg": "A",
            "extra": "from_mapping",
            "bounds": [1.0, 2.0, 3.0, 4.0],
            "destination": "/tmp/file.tif",
            "options": {"x": 1},
        }
        original_cfg = source_cfg.copy()
        original_cfg["options"] = source_cfg["options"].copy()

        calls = {}

        monkeypatch.setattr(
            LegacyDownloader,
            "set_bounds",
            lambda self, bounds: calls.setdefault("bounds", bounds),
        )
        monkeypatch.setattr(
            LegacyDownloader,
            "set_destination",
            lambda self, destination: calls.setdefault("destination", destination),
        )
        monkeypatch.setattr(
            LegacyDownloader,
            "set_options",
            lambda self, options: calls.setdefault("options", options),
        )

        downloader = LegacyDownloader.from_options(source_cfg)

        assert isinstance(downloader, _TestDownloader)
        assert downloader.required_arg == "A"
        assert downloader.extra == "from_mapping"
        assert calls["bounds"] == [1.0, 2.0, 3.0, 4.0]
        assert calls["destination"] == "/tmp/file.tif"
        assert calls["options"] == {"x": 1}
        assert source_cfg == original_cfg

    def test_from_options_with_source_string_and_kwargs(self, monkeypatch):
        calls = {}

        monkeypatch.setattr(
            LegacyDownloader,
            "set_bounds",
            lambda self, bounds: calls.setdefault("bounds", bounds),
        )
        monkeypatch.setattr(
            LegacyDownloader,
            "set_destination",
            lambda self, destination: calls.setdefault("destination", destination),
        )
        monkeypatch.setattr(
            LegacyDownloader,
            "set_options",
            lambda self, options: calls.setdefault("options", options),
        )

        downloader = LegacyDownloader.from_options(
            "__test_source__",
            required_arg="A",
            extra="from_kwargs",
            options={"foo": "bar"},
        )

        assert isinstance(downloader, _TestDownloader)
        assert downloader.required_arg == "A"
        assert downloader.extra == "from_kwargs"
        assert calls["bounds"] is None
        assert calls["destination"] is None
        assert calls["options"] == {"foo": "bar"}

    def test_from_options_allows_none_options(self, monkeypatch):
        calls = {}

        monkeypatch.setattr(LegacyDownloader, "set_bounds", lambda self, bounds: None)
        monkeypatch.setattr(LegacyDownloader, "set_destination", lambda self, destination: None)
        monkeypatch.setattr(
            LegacyDownloader,
            "set_options",
            lambda self, options: calls.setdefault("options", options),
        )

        LegacyDownloader.from_options(
            "__test_source__",
            required_arg="A",
            options=None,
        )

        assert calls["options"] == {}

    def test_from_options_rejects_invalid_source_type(self):
        with pytest.raises(TypeError, match="'source' must be a mapping, a string, or None"):
            LegacyDownloader.from_options(123, required_arg="A")

    def test_from_options_requires_source_on_base_factory(self):
        with pytest.raises(ValueError, match="No data source specified in downloader options"):
            LegacyDownloader.from_options({}, required_arg="A")

    def test_from_options_rejects_unknown_source(self):
        with pytest.raises(ValueError, match="Invalid data source: unknown-source"):
            LegacyDownloader.from_options("unknown-source", required_arg="A")

    def test_from_options_rejects_non_mapping_options(self):
        with pytest.raises(TypeError, match="'options' must be a mapping"):
            LegacyDownloader.from_options(
                "__test_source__",
                required_arg="A",
                options="invalid",
            )

    def test_from_options_does_not_mutate_nested_options(self):
        source_cfg = {
            "source": "__options_test_source__",
            "options": {
                "nested": {"values": ["configured"]},
                "labels": ["custom"],
            },
        }
        original_cfg = deepcopy(source_cfg)

        downloader = LegacyDownloader.from_options(source_cfg)
        downloader.nested["values"].append("runtime")
        downloader.labels.append("runtime")

        assert source_cfg == original_cfg


class TestDoorDownloaderOptions:
    """Test deterministic option validation and instance isolation."""

    def test_none_returns_fresh_nested_defaults(self):
        downloader = _OptionsDownloader()

        first = downloader.check_options()
        second = downloader.check_options()
        first["nested"]["values"].append("changed")
        first["labels"].append("changed")

        assert second == _OptionsDownloader.default_options
        assert _OptionsDownloader.default_options["nested"]["values"] == []
        assert _OptionsDownloader.default_options["labels"] == ["default"]

    def test_overrides_do_not_mutate_caller_mapping(self):
        downloader = _OptionsDownloader()
        supplied = {
            "nested": {"values": ["configured"]},
            "labels": ["custom"],
        }
        original = deepcopy(supplied)

        checked = downloader.check_options(supplied)
        checked["nested"]["values"].append("runtime")
        checked["labels"].append("runtime")

        assert supplied == original

    def test_set_options_keeps_instance_state_independent(self):
        supplied = {"nested": {"values": ["configured"]}}
        first = _OptionsDownloader()
        second = _OptionsDownloader()

        first.set_options(supplied)
        second.set_options(None)
        first.nested["values"].append("runtime")

        assert supplied == {"nested": {"values": ["configured"]}}
        assert second.nested["values"] == []
        assert _OptionsDownloader.default_options["nested"]["values"] == []

    def test_unknown_options_are_warned_and_ignored(self, caplog):
        downloader = _OptionsDownloader()

        checked = downloader.check_options({"unknown": "value"})

        assert "unknown" not in checked
        assert "Unknown option unknown will be ignored" in caplog.text

    @pytest.mark.parametrize("options", ["invalid", ["invalid"], 1])
    def test_check_options_rejects_non_mapping_values(self, options):
        with pytest.raises(TypeError, match="'options' must be a mapping or None"):
            _OptionsDownloader().check_options(options)

    def test_dataset_like_workflow_objects_retain_identity(self):
        workflow_object = _WorkflowObject()
        downloader = _OptionsDownloader()

        checked = downloader.check_options({"workflow_object": workflow_object})

        assert checked["workflow_object"] is workflow_object
