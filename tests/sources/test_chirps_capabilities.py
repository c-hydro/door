"""Tests for the provider-independent CHIRPS v3 capability declaration."""

import datetime as dt
import inspect

import pytest
from d3tools.timestepping import TimeRange

from door.core import (
    CredentialMechanism,
    DownloadRequest,
    PublicationState,
    RequestValidationError,
    SupportStatus,
    UnsupportedSelectionError,
)
from door.sources.chirps import CHIRPSDataSource, _validate_request


def _request(
    *,
    frequency="pentadal",
    product=None,
    variables=("precipitation",),
    qualifiers=None,
    aggregations=None,
    options=None,
):
    """Build one provider-bound request for static capability validation."""
    return DownloadRequest(
        product=product,
        variables=variables,
        time=TimeRange(dt.datetime(2026, 1, 1), dt.datetime(2026, 1, 31)),
        temporal_frequency=frequency,
        aggregations={} if aggregations is None else aggregations,
        qualifiers={} if qualifiers is None else qualifiers,
        options={} if options is None else options,
    )


class TestCHIRPSCapabilities:
    """Verify the agreed static identity and support boundary for CHIRPS v3."""

    def test_source_is_experimental_and_requires_no_credentials(self):
        capabilities = CHIRPSDataSource.source_capabilities()

        assert capabilities.source == "CHIRPS"
        assert capabilities.status is SupportStatus.EXPERIMENTAL
        assert capabilities.credential_mechanisms == (CredentialMechanism.NONE,)
        assert capabilities.optional_dependency_group == "raster"
        assert capabilities.options[0].name == "get_prelim"
        assert capabilities.options[0].value_type == (bool,)
        assert capabilities.options[0].default is True

    def test_source_has_one_default_product_and_one_variable(self):
        product = CHIRPSDataSource.source_capabilities().products[0]

        assert len(CHIRPSDataSource.source_capabilities().products) == 1
        assert product.name is None
        assert product.default is True
        assert product.variables == ("precipitation",)
        assert product.spatial.resolutions == (0.05,)
        assert product.spatial.coverage.bbox == (-180, -60, 180, 60)
        assert product.spatial.coordinate_reference_systems == ("EPSG:4326",)
        assert product.publication_states == (
            PublicationState.FINAL,
            PublicationState.PRELIMINARY,
        )

    def test_temporal_capabilities_support_agreed_frequencies_without_aggregations(self):
        temporal = CHIRPSDataSource.source_capabilities().products[0].temporal

        assert temporal.frequencies == (
            "daily",
            "pentadal",
            "dekadal",
            "monthly",
        )
        assert temporal.default_frequency == "monthly"
        assert dict(temporal.aggregations) == {}

    @pytest.mark.parametrize("frequency", ["daily", "pentadal", "dekadal", "monthly"])
    def test_supported_frequencies_validate(self, frequency):
        request = _request(
            frequency=frequency,
            qualifiers={"daily_disaggregation": "sat"} if frequency == "daily" else {},
        )

        selected = CHIRPSDataSource.source_capabilities().validate_request(request)

        assert selected.name is None

    @pytest.mark.parametrize("method", ["sum", "mean"])
    def test_aggregations_are_not_user_selectable(self, method):
        request = _request(aggregations={"precipitation": method})

        with pytest.raises(
            UnsupportedSelectionError,
            match="unsupported aggregation for 'precipitation'",
        ):
            CHIRPSDataSource.source_capabilities().validate_request(request)

    def test_v2_product_names_are_not_supported(self):
        request = _request(product="CHIRPSp05-dekads")

        with pytest.raises(RequestValidationError, match="unsupported product"):
            CHIRPSDataSource.source_capabilities().validate_request(request)

    def test_daily_disaggregation_has_only_the_agreed_values(self):
        request = _request(
            frequency="daily",
            qualifiers={"daily_disaggregation": "CFSv2"},
        )

        with pytest.raises(
            RequestValidationError,
            match="unsupported value for qualifier 'daily_disaggregation'",
        ):
            CHIRPSDataSource.source_capabilities().validate_request(request)

    def test_source_remains_abstract_until_retrieval_is_implemented(self):
        assert inspect.isabstract(CHIRPSDataSource)


class TestCHIRPSRequestValidation:
    """Verify conditional selectors and operational options specific to CHIRPS."""

    @pytest.mark.parametrize("disaggregation", [None, "rnl", "sat"])
    def test_daily_disaggregation_is_optional_and_validated(self, disaggregation):
        qualifiers = (
            {}
            if disaggregation is None
            else {"daily_disaggregation": disaggregation}
        )

        assert _validate_request(
            _request(frequency="daily", qualifiers=qualifiers)
        ) is None

    @pytest.mark.parametrize("frequency", ["pentadal", "dekadal", "monthly"])
    def test_daily_disaggregation_is_rejected_for_other_frequencies(self, frequency):
        request = _request(
            frequency=frequency,
            qualifiers={"daily_disaggregation": "sat"},
        )

        with pytest.raises(RequestValidationError, match="only for daily"):
            _validate_request(request)

    @pytest.mark.parametrize("get_prelim", [True, False])
    def test_get_prelim_accepts_only_boolean_values(self, get_prelim):
        assert _validate_request(
            _request(options={"get_prelim": get_prelim})
        ) is None

    def test_get_prelim_default_is_materialized_by_source_capabilities(self):
        resolved = CHIRPSDataSource.source_capabilities().resolve_request(_request())

        assert resolved.options == {"get_prelim": True}

    @pytest.mark.parametrize("get_prelim", [1, 0, "true", None])
    def test_get_prelim_rejects_non_boolean_values(self, get_prelim):
        with pytest.raises(RequestValidationError, match="must have type: bool"):
            _validate_request(_request(options={"get_prelim": get_prelim}))

    def test_unknown_operational_options_are_rejected(self):
        with pytest.raises(RequestValidationError, match="unsupported options"):
            _validate_request(_request(options={"timeout": 30}))
