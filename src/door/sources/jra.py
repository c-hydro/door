"""JRA-3Q reanalysis source."""

from __future__ import annotations

import re
import time
import warnings
from collections import defaultdict
from collections.abc import Iterable, Mapping
from contextlib import closing
from dataclasses import dataclass
from typing import Any

import xarray as xr
from d3tools.spatial import BoundingBox, crop_to_bb
from d3tools.timestepping import Day, Dekad, Month, TimeStep

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    AssetNotPublished,
    CredentialMechanism,
    DataRepresentation,
    DataSource,
    DataValidationError,
    DownloadContext,
    DownloadRequest,
    ProductCapabilities,
    ProgressEvent,
    SourceCapabilities,
    SpatialCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
)
from door.utils import HTTPTransport
from door.utils.io import open_netcdf

_THREDDS_HOST = "tds.gdex.ucar.edu"
_THREDDS_ROOT = f"https://{_THREDDS_HOST}/thredds"
_CATALOG_DATASET_ROOT = "files/g/d640000"
_ACCESS_DATASET_ROOT = "files/d640000"
_PRODUCT = "jra-3q"
_GRID_CODE = "gauss"
_RESOLUTION = 0.375
_CATALOG_MONTH_PATTERN = re.compile(r'href="(\d{4})(\d{2})/catalog\.html"')


@dataclass(frozen=True, slots=True)
class _Variable:
    """Describe one provider variable and its normalization."""

    dataset: str
    code: str
    provider_name: str
    end_hour: int
    scale: float = 1.0
    offset: float = 0.0

    @property
    def array_name(self) -> str:
        """Return the provider array name for the fixed JRA Gaussian grid."""
        return f"{self.provider_name}-{_GRID_CODE}"


_VARIABLES = {
    "precipitation": _Variable(
        dataset="fcst_phy2m",
        code="0_1_52",
        provider_name="tprate1have-sfc-fc",
        end_hour=23,
        scale=3600.0,
    ),
    "temperature": _Variable(
        dataset="fcst_surf",
        code="0_0_0",
        provider_name="tmp2m-hgt-fc",
        end_hour=23,
        offset=-273.15,
    ),
}


def _dataset_field_name(variable: str, aggregation: str) -> str:
    """Return the stable dataset field name for one concrete JRA output."""
    methods = JRADataSource.capabilities.products[0].temporal.aggregations[variable]
    return variable if len(methods) == 1 else f"{variable}_{aggregation}"


class JRADataSource(DataSource):
    """Retrieve and aggregate JRA-3Q precipitation and temperature fields."""

    capabilities = SourceCapabilities(
        source="JRA",
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.MONITORING,
        credential_mechanisms=(CredentialMechanism.NONE,),
        optional_dependency_group="netcdf",
        products=(
            ProductCapabilities(
                name=_PRODUCT,
                default=True,
                variables=tuple(_VARIABLES),
                representations=(
                    DataRepresentation.SEPARATE,
                    DataRepresentation.DATASET,
                ),
                temporal=TemporalCapabilities(
                    frequencies=("day", "dekad", "month"),
                    default_frequency="month",
                    aggregations={
                        "precipitation": ("sum",),
                        "temperature": ("mean", "min", "max"),
                    },
                    default_aggregations={
                        "precipitation": "sum",
                        "temperature": "mean",
                    },
                ),
                spatial=SpatialCapabilities(
                    coverage=BoundingBox(-180, -90, 180, 90),
                    coordinate_reference_systems=("EPSG:4326",),
                    resolutions=(_RESOLUTION,),
                ),
            ),
        ),
    )

    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray | xr.Dataset, Mapping[str, Any]]]:
        """Yield outputs separately or grouped by logical timestep."""
        outputs = self._fetch_separate_data(request, context)
        if request.representation is DataRepresentation.SEPARATE:
            yield from outputs
            return

        grouped: dict[tuple[Any, Any], dict[str, tuple[xr.DataArray, str]]] = {}
        timesteps: dict[tuple[Any, Any], TimeStep] = {}
        for array, attributes in outputs:
            timestep = attributes["valid_time"]
            key = (timestep.start, timestep.end)
            variable = attributes["variables"][0]
            method = attributes["aggregations"][variable]
            field_name = _dataset_field_name(variable, method)
            grouped.setdefault(key, {})[field_name] = (
                array,
                attributes["provider_url"],
            )
            timesteps[key] = timestep

        expected_fields = tuple(
            _dataset_field_name(variable, method)
            for variable in request.variables
            for method in request.aggregations[variable]
        )
        aggregations = {
            variable: (methods[0] if len(methods) == 1 else tuple(methods))
            for variable, methods in request.aggregations.items()
        }
        for timestep in request.timesteps:
            key = (timestep.start, timestep.end)
            fields = grouped.get(key, {})
            if any(field not in fields for field in expected_fields):
                continue
            arrays = {}
            provider_urls = {}
            for field in expected_fields:
                array, url = fields[field]
                array = array.copy(deep=False)
                array.attrs = {**array.attrs, "provider_url": url}
                arrays[field] = array
                provider_urls[field] = url
            yield (
                xr.Dataset(arrays),
                {
                    "variables": request.variables,
                    "aggregations": aggregations,
                    "valid_time": timesteps[key],
                    "provider_urls": provider_urls,
                    "resolution": _RESOLUTION,
                },
            )

    def _fetch_separate_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray, Mapping[str, Any]]]:
        """Yield one detached array for each timestep, variable, and aggregation.

        Each monthly provider dataset is opened once and reused for all requested
        output periods and aggregation methods that it contains. Provider data is
        cropped after retrieval because the public OPeNDAP endpoint does not expose
        the authenticated spatial-filtering service.

        Args:
            request: Resolved JRA-3Q request.
            context: Result-owned event and temporary-workspace interface.

        Yields:
            Loaded arrays with concrete variable, aggregation, and valid-time
            identity plus provider URL provenance.

        Raises:
            TransportError: If a monthly dataset cannot be reached.
            DecodeError: If provider content cannot be opened or decoded.
            DataValidationError: If expected coordinates or variables are absent.
        """
        grouped_timesteps = _group_timesteps_by_month(request.timesteps)
        for month, timesteps in grouped_timesteps:
            for variable in request.variables:
                specification = _VARIABLES[variable]
                url = _monthly_url(specification, month)
                event_scope = {
                    "variable": variable,
                    "valid_time": month,
                    "provider_url": url,
                }
                context.emit(
                    ProgressEvent(
                        code="asset_retrieval_started",
                        message="Opening JRA-3Q remote asset",
                        scope=event_scope,
                    )
                )
                started_at = time.monotonic()
                try:
                    dataset = _open_month_dataset(url)
                except AssetNotPublished:
                    _emit_month_absences(context, variable, timesteps)
                    continue

                retrieved_outputs: list[
                    tuple[xr.DataArray, Mapping[str, Any]]
                ] = []
                with closing(dataset):
                    monthly_data = _normalized_month_data(
                        dataset,
                        specification,
                        request.bounds,
                    )
                    for timestep in timesteps:
                        selected = _select_complete_hours(monthly_data, timestep)
                        if selected is None:
                            context.emit(
                                AbsenceEvent(
                                    reason=AbsenceReason.NOT_PUBLISHED,
                                    message=(
                                        "JRA-3Q does not contain every hourly sample "
                                        "for the requested timestep"
                                    ),
                                    scope={
                                        "variable": variable,
                                        "valid_time": timestep,
                                    },
                                )
                            )
                            continue
                        for method in request.aggregations[variable]:
                            aggregated = _aggregate(selected, method).load()
                            retrieved_outputs.append(
                                (
                                    aggregated,
                                    {
                                        "variables": (variable,),
                                        "aggregations": {variable: method},
                                        "valid_time": timestep,
                                        "provider_url": url,
                                        "resolution": _RESOLUTION,
                                    },
                                )
                            )
                context.emit(
                    ProgressEvent(
                        code="assets_retrieved",
                        message="Retrieved JRA-3Q monthly source asset",
                        scope={
                            **event_scope,
                            "elapsed_seconds": round(time.monotonic() - started_at, 3),
                        },
                    )
                )
                yield from retrieved_outputs

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep:
        """Return the newest complete timestep common to selected JRA streams.

        The provider publishes complete monthly assets. Availability is therefore
        the oldest latest month among all requested variables, converted to the
        resolved daily, dekadal, or monthly output frequency.

        Args:
            request: JRA-3Q request selecting variables and output frequency. Request
                time is ignored after validation and default resolution.

        Returns:
            Latest complete `Day`, `Dekad`, or `Month` shared by all variables.

        Raises:
            TransportError: If a provider catalog cannot be retrieved.
            DataValidationError: If a catalog contains no recognizable month.
        """
        request = self.resolve_request(request)
        with HTTPTransport() as transport:
            latest_month = min(
                _latest_catalog_month(transport, _VARIABLES[variable].dataset)
                for variable in request.variables
            )
        frequency_types = {"d": Day, "t": Dekad, "m": Month}
        return frequency_types[request.temporal_frequency].from_date(latest_month.end)


def translate_legacy_configuration(
    configuration: Mapping[str, object],
) -> Mapping[str, object]:
    """Translate legacy JRA facade options to the provider-independent contract.

    Args:
        configuration: Facade configuration excluding the source key.

    Returns:
        Detached configuration using `temporal_frequency`, `variables`, and the
        variable-to-methods `aggregations` mapping.

    Raises:
        TypeError: If legacy options have unsupported container types.
        ValueError: If the legacy resolution or aggregation cardinality is invalid.
    """
    translated = dict(configuration)
    product = translated.get("product")
    if isinstance(product, str) and product.casefold() == "jra-3q":
        translated["product"] = _PRODUCT

    raw_options = translated.pop("options", {})
    if not isinstance(raw_options, Mapping):
        raise TypeError("JRA 'options' must be a mapping")
    options = dict(raw_options)

    frequency = options.pop("freq", None)
    if frequency is not None:
        _set_compatible_value(translated, "temporal_frequency", frequency)

    variables = options.pop("variables", None)
    if variables is not None:
        _set_compatible_value(translated, "variables", variables)

    resolution = options.pop("resolution", _RESOLUTION)
    if resolution != _RESOLUTION:
        raise ValueError(f"JRA supports only {_RESOLUTION}-degree output")

    aggregation_methods = options.pop("agg_method", None)
    if aggregation_methods is not None:
        selected_variables = translated.get("variables")
        if selected_variables is None:
            selected_variables = tuple(_VARIABLES)
        if isinstance(selected_variables, str):
            selected_variables = (selected_variables,)
        if not isinstance(selected_variables, (list, tuple)):
            raise TypeError("JRA legacy 'variables' must be a string or sequence")
        aggregations = _legacy_aggregations(selected_variables, aggregation_methods)
        _set_compatible_value(translated, "aggregations", aggregations)

    if options:
        translated["options"] = options
    return translated


def _set_compatible_value(
    configuration: dict[str, object],
    name: str,
    legacy_value: object,
) -> None:
    """Set a translated value unless a conflicting modern value is present."""
    if name in configuration and configuration[name] != legacy_value:
        raise ValueError(f"conflicting legacy and modern JRA values for '{name}'")
    configuration[name] = legacy_value


def _legacy_aggregations(
    variables: Iterable[object],
    methods: object,
) -> dict[str, object]:
    """Map positional legacy aggregation selections to variable names."""
    variable_names = tuple(variables)
    method_values = methods if isinstance(methods, (list, tuple)) else (methods,)
    if len(method_values) != len(variable_names):
        raise ValueError("legacy JRA 'agg_method' must contain one entry per selected variable")
    return dict(zip(variable_names, method_values, strict=True))


def _group_timesteps_by_month(
    timesteps: Iterable[TimeStep],
) -> tuple[tuple[Month, tuple[TimeStep, ...]], ...]:
    """Group aligned output timesteps by provider month in request order."""
    grouped: dict[tuple[int, int], list[TimeStep]] = defaultdict(list)
    for timestep in timesteps:
        grouped[(timestep.year, timestep.month)].append(timestep)
    return tuple((Month(year, month), tuple(values)) for (year, month), values in grouped.items())


def _monthly_url(variable: _Variable, month: Month) -> str:
    """Build the OPeNDAP URL for one monthly variable asset."""
    start = month.start
    end = month.end
    filename = (
        f"jra3q.{variable.dataset}.{variable.code}.{variable.provider_name}-"
        f"{_GRID_CODE}.{start:%Y%m%d}00_{end:%Y%m%d}{variable.end_hour:02d}.nc"
    )
    return (
        f"{_THREDDS_ROOT}/dodsC/{_ACCESS_DATASET_ROOT}/{variable.dataset}/{start:%Y%m}/{filename}"
    )


def _catalog_url(dataset: str) -> str:
    """Build the THREDDS catalog URL for one provider dataset stream."""
    return f"{_THREDDS_ROOT}/catalog/{_CATALOG_DATASET_ROOT}/{dataset}/catalog.html"


def _monthly_catalog_url(variable: _Variable, month: Month) -> str:
    """Build the THREDDS XML catalog URL containing one monthly asset."""
    return (
        f"{_THREDDS_ROOT}/catalog/{_CATALOG_DATASET_ROOT}/{variable.dataset}/"
        f"{month.start:%Y%m}/catalog.xml"
    )


def _open_month_dataset(url: str) -> xr.Dataset:
    """Open one remote monthly dataset and translate provider failures."""
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings(
                "ignore",
                message="PyDAP was unable to determine the DAP protocol.*",
                category=UserWarning,
                module=r"pydap\.handlers\.dap",
            )
            return open_netcdf(url, engine="pydap", source_name="JRA-3Q")
    except ModuleNotFoundError as error:
        raise ModuleNotFoundError(
            "JRA requires the optional NetCDF dependencies; install "
            "with 'pip install cima-door[netcdf]'"
        ) from error


def _normalized_month_data(
    dataset: xr.Dataset,
    variable: _Variable,
    bounds: BoundingBox,
) -> xr.DataArray:
    """Select, crop, normalize, and materialize one monthly provider variable."""
    if variable.array_name not in dataset:
        raise DataValidationError(f"JRA-3Q asset does not contain variable '{variable.array_name}'")
    data = dataset[variable.array_name]
    if "time" not in data.dims:
        raise DataValidationError("JRA-3Q variable does not contain a time dimension")
    try:
        cropped = crop_to_bb(data, bounds)
        return (cropped * variable.scale + variable.offset).load()
    except DataValidationError:
        raise
    except Exception as error:
        raise DataValidationError("Unable to crop or normalize JRA-3Q data") from error


def _select_complete_hours(
    data: xr.DataArray,
    timestep: TimeStep,
) -> xr.DataArray | None:
    """Return a timestep's data only when every expected hourly sample exists."""
    selected = data.sel(time=slice(timestep.start, timestep.end))
    expected = ((timestep.end.date() - timestep.start.date()).days + 1) * 24
    if selected.sizes.get("time", 0) != expected:
        return None
    times = selected.indexes.get("time")
    if times is None or len(times.unique()) != expected:
        return None
    expected_times = xr.date_range(timestep.start, periods=expected, freq="h")
    if not times.equals(expected_times):
        return None
    return selected


def _aggregate(data: xr.DataArray, method: str) -> xr.DataArray:
    """Aggregate a complete hourly selection over its time dimension."""
    functions = {
        "sum": data.sum,
        "mean": data.mean,
        "min": data.min,
        "max": data.max,
    }
    try:
        return functions[method](dim="time")
    except KeyError as error:
        raise DataValidationError(f"Unsupported JRA aggregation: {method}") from error


def _emit_month_absences(
    context: DownloadContext,
    variable: str,
    timesteps: Iterable[TimeStep],
) -> None:
    """Record every requested output affected by a missing monthly asset."""
    for timestep in timesteps:
        context.emit(
            AbsenceEvent(
                reason=AbsenceReason.NOT_PUBLISHED,
                message="JRA-3Q monthly asset is not published",
                scope={"variable": variable, "valid_time": timestep},
            )
        )


def _latest_catalog_month(transport: HTTPTransport, dataset: str) -> Month:
    """Return the newest month advertised by one THREDDS dataset catalog."""
    url = _catalog_url(dataset)
    response = transport.request("GET", url)
    try:
        matches = _CATALOG_MONTH_PATTERN.findall(response.text)
    finally:
        response.close()
    if not matches:
        raise DataValidationError(f"JRA-3Q catalog contains no recognizable monthly assets: {url}")
    year, month = max((int(year), int(month)) for year, month in matches)
    return Month(year, month)
