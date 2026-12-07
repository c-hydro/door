"""Tests for static source capability metadata and request validation."""

import datetime as dt

import pytest

from d3tools.spatial import BoundingBox
from d3tools.timestepping import TimeRange
from door.core import (
    ConfigurationError,
    CredentialMechanism,
    DeliveryRepresentation,
    DownloadRequest,
    ProductCapabilities,
    PublicationState,
    QualifierCapability,
    RepresentationCapabilities,
    RequestValidationError,
    SourceCapabilities,
    SupportStatus,
    TimeModel,
    UnsupportedRepresentationError,
)


def _representation(**overrides) -> RepresentationCapabilities:
    """Build representative daily-delivery capabilities."""
    values = {
        "name": "daily",
        "temporal_frequencies": ("daily", "dekadal"),
        "reductions": {
            "rain": ("sum",),
            "temperature": ("mean", "min", "max"),
        },
        "partitioning": ("tiles",),
    }
    values.update(overrides)
    return RepresentationCapabilities(**values)


def _product(**overrides) -> ProductCapabilities:
    """Build representative product capabilities."""
    values = {
        "name": "analysis",
        "variables": ("rain", "temperature"),
        "representations": (
            RepresentationCapabilities(name="native"),
            _representation(),
        ),
        "default": True,
        "qualifiers": (
            QualifierCapability(name="version", values=("v1", "v2")),
            QualifierCapability(name="level", required=True),
        ),
        "temporal_frequencies": ("hourly",),
        "temporal_coverage": TimeRange(
            dt.datetime(2000, 1, 1),
            dt.datetime(2024, 12, 31),
        ),
        "spatial_coverage": BoundingBox(-180, -90, 180, 90),
        "coordinate_reference_systems": ("EPSG:4326",),
        "resolutions": (0.25, "native"),
        "supports_spatial_subset": True,
        "publication_states": (
            PublicationState.FINAL,
            PublicationState.PRELIMINARY,
        ),
    }
    values.update(overrides)
    return ProductCapabilities(**values)


def _capabilities(**overrides) -> SourceCapabilities:
    """Build representative monitoring source capabilities."""
    values = {
        "source": "EXAMPLE",
        "aliases": ("example-legacy",),
        "status": SupportStatus.EXPERIMENTAL,
        "time_models": (TimeModel.MONITORING,),
        "products": (_product(),),
        "credential_mechanisms": (
            CredentialMechanism.ENVIRONMENT,
            CredentialMechanism.NETRC,
        ),
        "optional_dependency_group": "example",
    }
    values.update(overrides)
    return SourceCapabilities(**values)


def _request(**overrides) -> DownloadRequest:
    """Build a request valid for representative capabilities."""
    values = {
        "source": "example",
        "product": None,
        "variables": ("rain",),
        "time": TimeRange(
            dt.datetime(2024, 1, 1),
            dt.datetime(2024, 1, 2),
        ),
        "qualifiers": {"version": "v1", "level": "surface"},
        "representation": DeliveryRepresentation(
            name="daily",
            temporal_frequency="daily",
            reductions={"rain": "sum"},
            partitioning="tiles",
        ),
    }
    values.update(overrides)
    return DownloadRequest(**values)


class TestCapabilityDefinitions:
    """Test normalization and validation of static metadata definitions."""

    def test_source_metadata_is_normalized(self):
        capabilities = _capabilities(source=" EXAMPLE ", aliases=[" legacy "])

        assert capabilities.source == "EXAMPLE"
        assert capabilities.aliases == ("legacy",)
        assert capabilities.time_models == (TimeModel.MONITORING,)
        assert capabilities.optional_dependency_group == "example"

    def test_product_metadata_is_defensively_copied(self):
        coverage = TimeRange(
            dt.datetime(2000, 1, 1),
            dt.datetime(2020, 1, 1),
        )
        bounds = BoundingBox(1, 2, 3, 4)
        variables = ["rain"]

        product = _product(
            variables=variables,
            temporal_coverage=coverage,
            spatial_coverage=bounds,
        )
        variables.append("temperature")
        coverage.start = dt.datetime(2030, 1, 1)
        bounds.bbox = (5, 6, 7, 8)

        assert product.variables == ("rain",)
        assert product.temporal_coverage.start == dt.datetime(2000, 1, 1)
        assert product.spatial_coverage.bbox == (1, 2, 3, 4)

    def test_product_without_public_product_dimension_is_supported(self):
        product = _product(name=None)

        assert product.name is None

    @pytest.mark.parametrize(
        "qualifier",
        [
            {"name": ""},
            {"name": "version", "values": []},
            {"name": "version", "values": ["v1", "v1"]},
            {"name": "version", "required": "yes"},
        ],
    )
    def test_invalid_qualifier_capability_is_rejected(self, qualifier):
        with pytest.raises(ConfigurationError):
            QualifierCapability(**qualifier)

    @pytest.mark.parametrize(
        "overrides",
        [
            {"name": ""},
            {"temporal_frequencies": ["daily", "DAILY"]},
            {"reductions": []},
            {"reductions": {"rain": []}},
            {"partitioning": ["tiles", "TILES"]},
        ],
    )
    def test_invalid_representation_capability_is_rejected(self, overrides):
        with pytest.raises(ConfigurationError):
            _representation(**overrides)

    @pytest.mark.parametrize(
        "overrides",
        [
            {"variables": []},
            {"variables": ["rain", "RAIN"]},
            {"representations": []},
            {
                "representations": [
                    RepresentationCapabilities(name="native"),
                    RepresentationCapabilities(name="NATIVE"),
                ]
            },
            {
                "qualifiers": [
                    QualifierCapability(name="version"),
                    QualifierCapability(name="version"),
                ]
            },
            {"publication_states": []},
            {"resolutions": [0.25, 0.25]},
        ],
    )
    def test_invalid_product_capability_is_rejected(self, overrides):
        with pytest.raises(ConfigurationError):
            _product(**overrides)

    def test_source_requires_unique_keys_products_and_one_default(self):
        with pytest.raises(ConfigurationError, match="aliases"):
            _capabilities(aliases=("EXAMPLE",))

        with pytest.raises(ConfigurationError, match="products"):
            _capabilities(products=(_product(), _product(name="ANALYSIS")))

        with pytest.raises(ConfigurationError, match="one product"):
            _capabilities(
                products=(
                    _product(name="first", default=True),
                    _product(name="second", default=True),
                )
            )


class TestCapabilityRequestValidation:
    """Test provider-free request validation against static metadata."""

    def test_valid_request_selects_default_product_and_alias(self):
        product = _capabilities().validate_request(_request(source="EXAMPLE-LEGACY"))

        assert product.name == "analysis"

    def test_explicit_product_is_case_insensitive(self):
        product = _capabilities().validate_request(_request(product="ANALYSIS"))

        assert product.name == "analysis"

    def test_requires_explicit_product_without_default(self):
        capabilities = _capabilities(products=(_product(default=False),))

        with pytest.raises(RequestValidationError, match="explicit product"):
            capabilities.validate_request(_request(product=None))

    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"source": "other"}, "does not match"),
            ({"product": "other"}, "unsupported product"),
            ({"variables": ("wind",)}, "unsupported variables"),
            ({"qualifiers": {"level": "surface", "other": 1}}, "unsupported qualifiers"),
            ({"qualifiers": {"version": "v1"}}, "missing required qualifiers"),
            (
                {"qualifiers": {"version": "v3", "level": "surface"}},
                "unsupported value",
            ),
        ],
    )
    def test_invalid_selection_is_rejected(self, overrides, message):
        with pytest.raises(RequestValidationError, match=message):
            _capabilities().validate_request(_request(**overrides))

    @pytest.mark.parametrize(
        ("representation", "message"),
        [
            (DeliveryRepresentation(name="monthly"), "representation"),
            (
                DeliveryRepresentation(
                    name="daily",
                    temporal_frequency="monthly",
                ),
                "frequency",
            ),
            (
                DeliveryRepresentation(name="daily", partitioning="mosaic"),
                "partitioning",
            ),
            (
                DeliveryRepresentation(
                    name="daily",
                    reductions={"rain": "mean"},
                ),
                "reduction",
            ),
        ],
    )
    def test_unsupported_representation_dimensions_are_rejected(
        self,
        representation,
        message,
    ):
        with pytest.raises(UnsupportedRepresentationError, match=message):
            _capabilities().validate_request(
                _request(representation=representation)
            )

    def test_reduction_must_apply_to_requested_variable(self):
        representation = DeliveryRepresentation(
            name="daily",
            reductions={"temperature": "mean"},
        )

        with pytest.raises(RequestValidationError, match="not requested"):
            _capabilities().validate_request(
                _request(representation=representation)
            )

    def test_dynamic_qualifier_accepts_unenumerated_value(self):
        product = _product(
            qualifiers=(QualifierCapability(name="version", required=True),)
        )
        capabilities = _capabilities(products=(product,))
        request = _request(qualifiers={"version": "provider-current"})

        assert capabilities.validate_request(request) is product

    def test_request_object_is_required(self):
        with pytest.raises(RequestValidationError, match="DownloadRequest"):
            _capabilities().validate_request(object())
