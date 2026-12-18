"""Tests for source, product, temporal, and spatial capabilities."""

import datetime as dt

import pytest
from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange

from door.core import (
    ConfigurationError,
    DataRepresentation,
    DownloadRequest,
    OptionCapability,
    ProductCapabilities,
    PublicationState,
    QualifierCapability,
    RequestValidationError,
    SourceCapabilities,
    SpatialCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
    UnsupportedSelectionError,
)


def _request(**overrides):
    values = {
        "variables": ("rain",),
        "time": TimeRange(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 2)),
        "bounds": BoundingBox(-180, -90, 180, 90),
        "temporal_frequency": "daily",
    }
    values.update(overrides)
    return DownloadRequest(**values)


def _product(**overrides):
    values = {
        "name": "analysis",
        "default": True,
        "variables": ("rain", "temperature"),
        "temporal": TemporalCapabilities(
            frequencies=("hourly", "daily"),
            default_frequency="daily",
            aggregations={"rain": ("sum",), "temperature": ("mean",)},
        ),
        "spatial": SpatialCapabilities(
            coverage=BoundingBox(-180, -90, 180, 90),
            coordinate_reference_systems=("EPSG:4326",),
            resolutions=(0.25, "native"),
        ),
        "qualifiers": (QualifierCapability(name="version", values=("v1", "v2"), required=True),),
        "publication_states": (
            PublicationState.FINAL,
            PublicationState.PRELIMINARY,
        ),
    }
    values.update(overrides)
    return ProductCapabilities(**values)


class TestTemporalCapabilities:
    """Test temporal capability normalization and defaults."""

    def test_normalizes_values_and_aggregations(self):
        temporal = TemporalCapabilities(
            frequencies=("hourly", "daily"),
            default_frequency="daily",
            aggregations={"rain": ["sum"]},
            default_aggregations={"rain": "sum"},
        )

        assert temporal.frequencies == ("h", "d")
        assert temporal.default_frequency == "d"
        assert temporal.aggregations == {"rain": ("sum",)}
        assert temporal.default_aggregations == {"rain": "sum"}

    def test_rejects_equivalent_frequency_aliases(self):
        with pytest.raises(ConfigurationError, match="equivalent"):
            TemporalCapabilities(frequencies=("daily", "d"))

    def test_default_must_be_supported(self):
        with pytest.raises(ConfigurationError, match="default_frequency"):
            TemporalCapabilities(
                frequencies=("daily",),
                default_frequency="monthly",
            )

    def test_default_aggregation_must_be_supported(self):
        with pytest.raises(ConfigurationError, match="default aggregation"):
            TemporalCapabilities(
                frequencies=("daily",),
                aggregations={"rain": ("sum",)},
                default_aggregations={"rain": "mean"},
            )

    @pytest.mark.parametrize("frequencies", [("daily", "DAILY"), "daily"])
    def test_rejects_invalid_frequencies(self, frequencies):
        with pytest.raises(ConfigurationError, match="frequencies"):
            TemporalCapabilities(frequencies=frequencies)


class TestOptionCapability:
    """Test operational option declarations and defaults."""

    def test_normalizes_type_and_preserves_default(self):
        option = OptionCapability(name=" enabled ", value_type=bool, default=True)

        assert option.name == "enabled"
        assert option.value_type == (bool,)
        assert option.default is True

    @pytest.mark.parametrize(
        "values",
        [
            {"name": "", "value_type": bool, "default": True},
            {"name": "enabled", "value_type": (), "default": True},
            {"name": "enabled", "value_type": "bool", "default": True},
            {"name": "enabled", "value_type": bool, "default": 1},
        ],
    )
    def test_rejects_invalid_declarations(self, values):
        with pytest.raises(ConfigurationError):
            OptionCapability(**values)


class TestSpatialCapabilities:
    """Test grouped spatial capability validation and copying."""

    def test_copies_coverage_and_normalizes_collections(self):
        bounds = BoundingBox(1, 2, 3, 4)
        spatial = SpatialCapabilities(
            coverage=bounds,
            coordinate_reference_systems=("EPSG:4326",),
            resolutions=(0.25, "native"),
            default_resolution=0.25,
        )

        assert spatial.coverage.bbox == (1, 2, 3, 4)
        assert spatial.coverage is not bounds
        assert spatial.coordinate_reference_systems == ("EPSG:4326",)
        assert spatial.resolutions == (0.25, "native")
        assert spatial.default_resolution == 0.25

    @pytest.mark.parametrize(
        "overrides",
        [
            {"coverage": [1, 2, 3, 4]},
            {"resolutions": (0.25, 0.25)},
            {"resolutions": (0.25,), "default_resolution": 0.1},
        ],
    )
    def test_rejects_invalid_spatial_values(self, overrides):
        with pytest.raises(ConfigurationError):
            SpatialCapabilities(**overrides)


class TestProductCapabilities:
    """Test product selection and request validation."""

    def test_requires_structured_temporal_and_spatial_capabilities(self):
        with pytest.raises(ConfigurationError, match="temporal"):
            _product(temporal="daily")
        with pytest.raises(ConfigurationError, match="spatial"):
            _product(spatial={})

    def test_valid_request_selectors_are_accepted(self):
        product = _product()
        request = _request(
            variables=("rain",),
            aggregations={"rain": "sum"},
            qualifiers={"version": "v2"},
        )

        product.validate_request(request)

    def test_validates_spatial_resolution_selection(self):
        product = _product()

        product.validate_request(_request(resolution=0.25, qualifiers={"version": "v1"}))
        with pytest.raises(UnsupportedSelectionError, match="spatial resolution"):
            product.validate_request(_request(resolution=0.1, qualifiers={"version": "v1"}))
        with pytest.raises(UnsupportedSelectionError, match="not selectable"):
            _product(spatial=SpatialCapabilities()).validate_request(
                _request(resolution=0.25, qualifiers={"version": "v1"})
            )

    def test_default_frequency_allows_omission(self):
        product = _product()
        product.validate_request(_request(temporal_frequency=None, qualifiers={"version": "v1"}))

    def test_multiple_frequencies_without_default_require_selection(self):
        product = _product(temporal=TemporalCapabilities(frequencies=("hourly", "daily")))

        with pytest.raises(RequestValidationError, match="frequency must be selected"):
            product.validate_request(
                _request(temporal_frequency=None, qualifiers={"version": "v1"})
            )

    @pytest.mark.parametrize(
        ("selection", "message"),
        [
            (_request(variables=("wind",)), "variables"),
            (_request(qualifiers={}), "required qualifiers"),
            (_request(qualifiers={"version": "v3"}), "qualifier"),
            (
                _request(temporal_frequency="monthly", qualifiers={"version": "v1"}),
                "temporal frequency",
            ),
            (
                _request(
                    aggregations={"rain": "mean"},
                    qualifiers={"version": "v1"},
                ),
                "aggregation",
            ),
        ],
    )
    def test_invalid_requests_are_rejected(self, selection, message):
        error = RequestValidationError
        if message in {"temporal frequency", "aggregation"}:
            error = UnsupportedSelectionError
        with pytest.raises(error, match=message):
            _product().validate_request(selection)


class TestSourceCapabilities:
    """Test source-level product selection."""

    def test_requires_one_time_model(self):
        with pytest.raises(ConfigurationError, match="time_model"):
            SourceCapabilities(
                source="synthetic",
                status=SupportStatus.EXPERIMENTAL,
                time_model=(TimeModel.MONITORING,),
                products=(_product(),),
            )

    def test_selects_default_product(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(_product(),),
        )

        selected = capabilities.validate_request(_request(qualifiers={"version": "v1"}))

        assert selected.name == "analysis"

    def test_resolves_default_frequency_into_request(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(_product(),),
        )

        resolved = capabilities.resolve_request(
            _request(temporal_frequency=None, qualifiers={"version": "v1"})
        )

        assert resolved.temporal_frequency == "d"

    def test_resolves_default_resolution_into_request(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(
                _product(
                    spatial=SpatialCapabilities(
                        resolutions=(0.1, 0.25),
                        default_resolution=0.25,
                    )
                ),
            ),
        )

        resolved = capabilities.resolve_request(_request(qualifiers={"version": "v1"}))

        assert resolved.resolution == 0.25

    def test_resolves_default_aggregations_and_preserves_overrides(self):
        product = _product(
            temporal=TemporalCapabilities(
                frequencies=("daily",),
                aggregations={"rain": ("sum", "mean"), "temperature": ("mean",)},
                default_aggregations={"rain": "sum", "temperature": "mean"},
            )
        )
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(product,),
        )

        defaulted = capabilities.resolve_request(_request(qualifiers={"version": "v1"}))
        overridden = capabilities.resolve_request(
            _request(
                aggregations={"rain": "mean"},
                qualifiers={"version": "v1"},
            )
        )

        assert defaulted.aggregations == {"rain": ("sum",)}
        assert overridden.aggregations == {"rain": ("mean",)}

    def test_accepts_multiple_supported_aggregations_for_one_variable(self):
        product = _product(
            temporal=TemporalCapabilities(
                frequencies=("daily",),
                aggregations={"rain": ("sum", "mean", "max")},
            )
        )
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(product,),
        )

        selected = capabilities.validate_request(
            _request(
                aggregations={"rain": ("max", "mean")},
                qualifiers={"version": "v1"},
            )
        )

        assert selected is product

    def test_rejects_unknown_explicit_product(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(_product(),),
        )

        with pytest.raises(RequestValidationError, match="unsupported product"):
            capabilities.validate_request(_request(product="unknown", qualifiers={"version": "v1"}))

    def test_validates_operational_options(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(_product(),),
            options=(OptionCapability(name="enabled", value_type=bool, default=True),),
        )

        capabilities.validate_request(
            _request(
                qualifiers={"version": "v1"},
                options={"enabled": False},
            )
        )
        with pytest.raises(RequestValidationError, match="unsupported options"):
            capabilities.validate_request(
                _request(qualifiers={"version": "v1"}, options={"unknown": True})
            )
        with pytest.raises(RequestValidationError, match="must have type: bool"):
            capabilities.validate_request(
                _request(qualifiers={"version": "v1"}, options={"enabled": 1})
            )

    def test_resolves_option_defaults_and_preserves_overrides(self):
        capabilities = SourceCapabilities(
            source="synthetic",
            status=SupportStatus.EXPERIMENTAL,
            time_model=TimeModel.MONITORING,
            products=(_product(),),
            options=(OptionCapability(name="enabled", value_type=bool, default=True),),
        )

        defaulted = capabilities.resolve_request(_request(qualifiers={"version": "v1"}))
        overridden = capabilities.resolve_request(
            _request(
                qualifiers={"version": "v1"},
                options={"enabled": False},
            )
        )

        assert defaulted.options == {"enabled": True}
        assert overridden.options == {"enabled": False}

    def test_representation_defaults_to_separate_and_validates_selection(self):
        product = _product()
        assert product.representations == (DataRepresentation.SEPARATE,)

        with pytest.raises(UnsupportedSelectionError, match="representation"):
            product.validate_request(
                _request(
                    representation="dataset",
                    qualifiers={"version": "v1"},
                )
            )

    def test_accepts_declared_dataset_representation(self):
        product = _product(
            representations=(
                DataRepresentation.SEPARATE,
                DataRepresentation.DATASET,
            )
        )
        product.validate_request(_request(representation="dataset", qualifiers={"version": "v1"}))
