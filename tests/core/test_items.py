"""Tests for data item identity and payload ownership."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Hour, TimeRange

from door.core import (
    DataIdentity,
    DataItem,
    DataValidationError,
    EnsembleIdentity,
    EnsembleKind,
    ForecastDataItem,
    ForecastIdentity,
    MonitoringDataItem,
    MonitoringIdentity,
    PublicationState,
    ResultClosedError,
)


class _Payload:
    """Payload recording close calls for lifecycle tests."""

    def __init__(self, close_error=None):
        self.close_calls = 0
        self.close_error = close_error

    def close(self):
        self.close_calls += 1
        if self.close_error is not None:
            raise self.close_error


def _valid_time(hour: int = 6) -> TimeRange:
    """Return one forecast-valid instant represented as a range."""
    value = dt.datetime(2024, 1, 1, hour)
    return TimeRange(value, value)


def _monitoring_time(hour: int = 6) -> Hour:
    """Return one concrete hourly timestep for monitoring identity tests."""
    return Hour.from_date(dt.datetime(2024, 1, 1, hour))


def _monitoring_identity(**overrides) -> MonitoringIdentity:
    """Build a valid monitoring identity with selected fields replaced."""
    values = {
        "source": "example",
        "product": "analysis",
        "variables": ("rain",),
        "valid_time": _monitoring_time(),
    }
    values.update(overrides)
    return MonitoringIdentity(**values)


def _forecast_identity(**overrides) -> ForecastIdentity:
    """Build a valid deterministic forecast identity."""
    values = {
        "source": "example-forecast",
        "product": "operational",
        "variables": ("rain",),
        "valid_time": _valid_time(),
        "issue_time": dt.datetime(2024, 1, 1),
        "lead_time": dt.timedelta(hours=6),
        "ensemble": EnsembleIdentity(),
    }
    values.update(overrides)
    return ForecastIdentity(**values)


class TestEnsembleIdentity:
    """Test explicit deterministic and ensemble member identity."""

    def test_default_is_explicitly_deterministic(self):
        identity = EnsembleIdentity()

        assert identity.kind is EnsembleKind.DETERMINISTIC
        assert identity.members == ("deterministic",)

    def test_ensemble_accepts_integer_and_named_members(self):
        identity = EnsembleIdentity(
            kind=EnsembleKind.ENSEMBLE,
            members=[0, 1, " control "],
        )

        assert identity.members == (0, 1, "control")

    @pytest.mark.parametrize(
        "members",
        [[], "member", [""], [True], [1.5], [1, 1]],
    )
    def test_invalid_members_are_rejected(self, members):
        with pytest.raises(DataValidationError, match="members"):
            EnsembleIdentity(kind=EnsembleKind.ENSEMBLE, members=members)

    def test_deterministic_identity_uses_canonical_member(self):
        with pytest.raises(DataValidationError, match="canonical"):
            EnsembleIdentity(members=(0,))

    def test_kind_must_be_explicit_enum(self):
        with pytest.raises(DataValidationError, match="EnsembleKind"):
            EnsembleIdentity(kind="ensemble", members=(0,))


class TestDataIdentity:
    """Test common monitoring identity and defensive copies."""

    def test_normalizes_common_identity(self):
        identity = _monitoring_identity(
            source=" example ",
            product=" analysis ",
            variables=[" rain ", " temperature "],
            partition=" west ",
            publication_state=PublicationState.PRELIMINARY,
            temporal_frequency="daily",
            resolution=" native ",
        )

        assert identity.source == "example"
        assert identity.product == "analysis"
        assert identity.variables == ("rain", "temperature")
        assert identity.partition == "west"
        assert identity.publication_state is PublicationState.PRELIMINARY
        assert identity.temporal_frequency == "d"
        assert identity.resolution == "native"

    def test_product_and_partition_may_be_omitted(self):
        identity = _monitoring_identity(product=None, partition=None)

        assert identity.product is None
        assert identity.partition is None

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("source", ""),
            ("product", ""),
            ("partition", ""),
            ("variables", []),
            ("variables", ["rain", "rain"]),
            ("resolution", True),
        ],
    )
    def test_invalid_names_are_rejected(self, field, value):
        with pytest.raises(DataValidationError, match=field):
            _monitoring_identity(**{field: value})

    def test_requires_d3tools_valid_time(self):
        with pytest.raises(DataValidationError, match="TimeStep or TimeRange"):
            _monitoring_identity(valid_time=object())

    def test_monitoring_identity_requires_concrete_timestep(self):
        with pytest.raises(DataValidationError, match="TimeStep"):
            _monitoring_identity(valid_time=_valid_time())

    def test_rejects_reversed_valid_time(self):
        valid_time = TimeRange(
            dt.datetime(2024, 1, 2),
            dt.datetime(2024, 1, 1),
        )

        with pytest.raises(DataValidationError, match="start"):
            _monitoring_identity(valid_time=valid_time)

    def test_copies_temporal_spatial_and_qualifier_values(self):
        valid_time = _monitoring_time()
        bounds = BoundingBox(1, 2, 3, 4, datum="EPSG:3857")
        qualifiers = {"version": ["v1"]}

        identity = _monitoring_identity(
            valid_time=valid_time,
            bounds=bounds,
            qualifiers=qualifiers,
        )
        valid_time.start = dt.datetime(2030, 1, 1)
        bounds.bbox = (5, 6, 7, 8)
        qualifiers["version"].append("v2")

        assert identity.valid_time.start == dt.datetime(2024, 1, 1, 6)
        assert isinstance(identity.valid_time, Hour)
        assert identity.bounds.bbox == (1, 2, 3, 4)
        assert identity.bounds.crs == bounds.crs
        assert identity.qualifiers["version"] == ("v1",)

    @pytest.mark.parametrize(
        ("field", "value", "message"),
        [
            ("publication_state", "final", "PublicationState"),
            ("temporal_frequency", 1, "temporal_frequency"),
            ("bounds", (1, 2, 3, 4), "BoundingBox"),
            ("qualifiers", [], "qualifiers"),
        ],
    )
    def test_invalid_typed_fields_are_rejected(self, field, value, message):
        with pytest.raises(DataValidationError, match=message):
            _monitoring_identity(**{field: value})


class TestForecastIdentity:
    """Test required run, lead, and ensemble forecast identity."""

    def test_preserves_distinct_forecast_axes(self):
        ensemble = EnsembleIdentity(
            kind=EnsembleKind.ENSEMBLE,
            members=(0, 1, 2),
        )

        identity = _forecast_identity(ensemble=ensemble)

        assert identity.issue_time == dt.datetime(2024, 1, 1)
        assert identity.valid_time.start == dt.datetime(2024, 1, 1, 6)
        assert identity.lead_time == dt.timedelta(hours=6)
        assert identity.ensemble is ensemble

    @pytest.mark.parametrize(
        ("field", "value", "message"),
        [
            ("issue_time", "2024-01-01", "datetime"),
            ("lead_time", 6, "timedelta"),
            ("lead_time", dt.timedelta(hours=-1), "negative"),
            ("ensemble", "deterministic", "EnsembleIdentity"),
        ],
    )
    def test_invalid_forecast_fields_are_rejected(self, field, value, message):
        with pytest.raises(DataValidationError, match=message):
            _forecast_identity(**{field: value})

    def test_issue_plus_lead_must_equal_valid_time(self):
        with pytest.raises(DataValidationError, match="must equal"):
            _forecast_identity(lead_time=dt.timedelta(hours=3))


class TestDataItemLifecycle:
    """Test specialised items and deterministic payload closure."""

    def test_monitoring_item_exposes_identity_payload_and_metadata(self):
        payload = _Payload()
        metadata = {"quality": {"flags": [1, 2]}}
        item = MonitoringDataItem(_monitoring_identity(), payload, metadata)
        metadata["quality"]["flags"].append(3)

        assert item.payload is payload
        assert item.metadata["quality"]["flags"] == (1, 2)
        assert not item.closed

    def test_forecast_item_requires_forecast_identity(self):
        item = ForecastDataItem(_forecast_identity(), b"data")

        assert isinstance(item.identity, ForecastIdentity)
        assert item.payload == b"data"

        with pytest.raises(DataValidationError, match="ForecastIdentity"):
            ForecastDataItem(_monitoring_identity(), b"data")

    def test_monitoring_item_rejects_forecast_identity(self):
        with pytest.raises(DataValidationError, match="MonitoringIdentity"):
            MonitoringDataItem(_forecast_identity(), b"data")

    def test_base_item_accepts_common_identity(self):
        identity = DataIdentity(
            source="example",
            variables=("rain",),
            valid_time=_valid_time(),
        )

        assert DataItem(identity, b"data").identity is identity

    def test_none_payload_represents_no_item_and_is_rejected(self):
        with pytest.raises(DataValidationError, match="payload"):
            MonitoringDataItem(_monitoring_identity(), None)

    def test_close_is_idempotent_and_invalidates_payload_access(self):
        payload = _Payload()
        item = MonitoringDataItem(_monitoring_identity(), payload)

        item.close()
        item.close()

        assert item.closed
        assert payload.close_calls == 1
        with pytest.raises(ResultClosedError, match="closed"):
            _ = item.payload

    def test_payload_without_close_is_supported(self):
        item = MonitoringDataItem(_monitoring_identity(), b"data")

        item.close()

        assert item.closed

    def test_context_manager_closes_payload(self):
        payload = _Payload()
        item = MonitoringDataItem(_monitoring_identity(), payload)

        with item as entered:
            assert entered is item
            assert entered.payload is payload

        assert item.closed
        assert payload.close_calls == 1

    def test_closed_item_cannot_reenter_context(self):
        item = MonitoringDataItem(_monitoring_identity(), b"data")
        item.close()

        with pytest.raises(ResultClosedError, match="closed"):
            with item:
                pass

    def test_item_stays_closed_when_payload_close_raises(self):
        payload = _Payload(close_error=RuntimeError("close failed"))
        item = MonitoringDataItem(_monitoring_identity(), payload)

        with pytest.raises(RuntimeError, match="close failed"):
            item.close()

        assert item.closed
        item.close()

    def test_invalid_metadata_is_rejected(self):
        with pytest.raises(DataValidationError, match="metadata"):
            MonitoringDataItem(_monitoring_identity(), b"data", metadata=[])
