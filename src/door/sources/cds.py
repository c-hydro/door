"""Copernicus Climate Data Store ERA5 products."""

from __future__ import annotations

import datetime as dt
import time
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import requests
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Hour, Month, TimeStep

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    AssetNotPublished,
    AuthenticationError,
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
    TransportError,
)
from door.utils import HTTPTransport
from door.utils.io import open_grib
from door.utils.logging import silence_package_logging
from door.utils.meteorology import relative_humidity_from_dewpoint
from door.utils.planning import ordered_dependencies
from door.utils.spatial import encode_geographic_metadata

_ERA5 = "era5"
_ERA5_LAND = "era5-land"
_DATASETS = {
    _ERA5: "reanalysis-era5-single-levels",
    _ERA5_LAND: "reanalysis-era5-land",
}
_RESOLUTIONS = {_ERA5: 0.25, _ERA5_LAND: 0.1}
_API_URL = {
    _ERA5: "https://cds.climate.copernicus.eu/api",
    _ERA5_LAND: "https://cds.climate.copernicus.eu/api",
}

@dataclass(frozen=True, slots=True)
class _Variable:
    """Describe one public output and its CDS dependencies."""

    provider_fields: tuple[str, ...]
    decoded_fields: tuple[str, ...]
    transformation: str = "direct"
    accumulated: bool = False


_VARIABLES = {
    "precipitation": _Variable(
        ("total_precipitation",), ("tp",), "precipitation", True
    ),
    "temperature_2m": _Variable(
        ("2m_temperature",), ("t2m",), "temperature"
    ),
    "solar_radiation_downwards": _Variable(
        ("surface_solar_radiation_downwards",), ("ssrd",), "radiation", True
    ),
    "relative_humidity_2m": _Variable(
        ("2m_temperature", "2m_dewpoint_temperature"),
        ("t2m", "d2m"),
        "relative_humidity",
    ),
    "windspeed_10m": _Variable(
        ("10m_u_component_of_wind", "10m_v_component_of_wind"),
        ("u10", "v10"),
        "wind_speed",
    ),
    "windspeed_10m_x": _Variable(
        ("10m_u_component_of_wind",), ("u10",)
    ),
    "windspeed_10m_y": _Variable(
        ("10m_v_component_of_wind",), ("v10",)
    ),
}

_AGGREGATIONS = {
    variable: (("sum",) if variable == "precipitation" else ("mean", "min", "max"))
    for variable in _VARIABLES
}
_DEFAULT_AGGREGATIONS = {
    variable: ("sum" if variable == "precipitation" else "mean")
    for variable in _VARIABLES
}


def _latest_catalogue_date(product: str) -> dt.date:
    """Return the latest fully available UTC calendar date for one product."""
    dataset = _DATASETS[product]
    url = f"{_API_URL[product]}/catalogue/v1/collections/{dataset}"
    with HTTPTransport() as transport:
        response = transport.request("GET", url)
        try:
            try:
                payload = response.json()
            except ValueError as error:
                raise DataValidationError(
                    f"CDS catalogue did not return valid JSON: {url}"
                ) from error
        finally:
            response.close()

    try:
        upper = payload["extent"]["temporal"]["interval"][0][1]
        if not isinstance(upper, str):
            raise TypeError("temporal upper bound is not a string")
        timestamp = dt.datetime.fromisoformat(upper)
        if timestamp.tzinfo is None or timestamp.utcoffset() is None:
            raise ValueError("temporal upper bound has no UTC offset")
    except (IndexError, KeyError, TypeError, ValueError) as error:
        raise DataValidationError(
            f"CDS catalogue contains no valid temporal extent: {url}"
        ) from error
    return timestamp.astimezone(dt.UTC).date()


def _product(name: str, *, default: bool = False) -> ProductCapabilities:
    """Build static capabilities for one ERA5 family product."""
    resolution = _RESOLUTIONS[name]
    return ProductCapabilities(
        name=name,
        default=default,
        variables=tuple(_VARIABLES),
        representations=(DataRepresentation.SEPARATE, DataRepresentation.DATASET),
        temporal=TemporalCapabilities(
            frequencies=("hour", "day", "dekad", "month"),
            default_frequency="month",
            aggregations=_AGGREGATIONS,
            default_aggregations=_DEFAULT_AGGREGATIONS,
        ),
        spatial=SpatialCapabilities(
            coverage=BoundingBox(-180, -90, 180, 90),
            coordinate_reference_systems=("EPSG:4326",),
            resolutions=(resolution,),
            default_resolution=resolution,
        ),
    )


class CDSDataSource(DataSource):
    """Retrieve normalized ERA5 and ERA5-Land monitoring fields from CDS."""

    capabilities = SourceCapabilities(
        source="CDS",
        aliases=("ERA5",),
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.MONITORING,
        credential_mechanisms=(CredentialMechanism.PROVIDER_NATIVE,),
        optional_dependency_group="cds",
        products=(_product(_ERA5, default=True), _product(_ERA5_LAND)),
    )

    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray | xr.Dataset, Mapping[str, Any]]]:
        """Yield normalized outputs from monthly CDS retrieval units.

        Args:
            request: Resolved CDS request.
            context: Result-owned event and temporary-workspace interface.

        Yields:
            Loaded arrays or datasets with concrete monitoring identity.
        """
        outputs = self._fetch_separate_data(request, context)
        if request.representation is DataRepresentation.SEPARATE:
            yield from outputs
            return

        grouped: dict[tuple[Any, Any], dict[str, tuple[xr.DataArray, Mapping[str, Any]]]] = {}
        timesteps: dict[tuple[Any, Any], TimeStep] = {}
        for array, attributes in outputs:
            timestep = attributes["valid_time"]
            key = (timestep.start, timestep.end)
            variable = attributes["variables"][0]
            method = attributes["aggregations"][variable]
            field = _dataset_field_name(variable, method)
            grouped.setdefault(key, {})[field] = (array, attributes)
            timesteps[key] = timestep

        expected = tuple(
            _dataset_field_name(variable, method)
            for variable in request.variables
            for method in request.aggregations[variable]
        )
        identity_aggregations = {
            variable: methods[0] if len(methods) == 1 else tuple(methods)
            for variable, methods in request.aggregations.items()
        }
        for timestep in request.timesteps:
            key = (timestep.start, timestep.end)
            fields = grouped.get(key, {})
            if any(field not in fields for field in expected):
                continue
            arrays = {field: fields[field][0] for field in expected}
            yield xr.Dataset(arrays), {
                "variables": request.variables,
                "aggregations": identity_aggregations,
                "valid_time": timesteps[key],
                "provider_dataset": _DATASETS[request.product],
                "provider_fields": {
                    field: fields[field][1]["provider_fields"] for field in expected
                },
                "resolution": request.resolution,
            }

    def _fetch_separate_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray, Mapping[str, Any]]]:
        """Retrieve each calendar-month unit once and yield concrete aggregates."""
        client = _make_client(request.product)
        output_crs = self.capabilities.validate_request(
            request
        ).spatial.coordinate_reference_systems[0]
        try:
            for month, timesteps in _group_timesteps_by_month(request.timesteps):
                provider_requests = _provider_requests(request, month, timesteps)
                scope = {
                    "product": request.product,
                    "valid_time": month,
                    "variables": request.variables,
                }
                context.emit(
                    ProgressEvent(
                        code="asset_retrieval_started",
                        message="Retrieving CDS ERA5 monthly source asset",
                        scope=scope,
                    )
                )
                started = time.monotonic()
                try:
                    targets = []
                    for index, provider_request in enumerate(provider_requests):
                        target = context.workspace / (
                            f"{request.product}-{month.start:%Y%m}-{index}.grib"
                        )
                        _retrieve(
                            client,
                            _DATASETS[request.product],
                            provider_request,
                            target,
                        )
                        targets.append(target)
                except AssetNotPublished:
                    _emit_absences(context, request.variables, timesteps)
                    continue

                with ExitStack() as stack:
                    datasets = [
                        stack.enter_context(open_grib(target, source_name="CDS ERA5"))
                        for target in targets
                    ]
                    dataset = (
                        datasets[0]
                        if len(datasets) == 1
                        else xr.combine_by_coords(
                            datasets,
                            combine_attrs="drop_conflicts",
                        )
                    )
                    normalized = _normalize_dataset(
                        dataset,
                        request.variables,
                        request.bounds,
                        output_crs,
                    )
                    retrieved = list(
                        _aggregate_outputs(normalized, request, timesteps, context)
                    )
                context.emit(
                    ProgressEvent(
                        code="assets_retrieved",
                        message="Retrieved CDS ERA5 monthly source asset",
                        scope={
                            **scope,
                            "elapsed_seconds": round(time.monotonic() - started, 3),
                        },
                    )
                )
                for array, attributes in retrieved:
                    yield array, {
                        **attributes,
                        "provider_dataset": _DATASETS[request.product],
                        "resolution": request.resolution,
                    }
        finally:
            _close_client(client)

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep:
        """Discover the newest complete output timestep for an ERA5 product.

        The CDS catalogue publishes a product-specific temporal upper bound as a UTC
        calendar date. The result is the latest requested period completed by that
        date, so aggregate periods containing only partial data are excluded.

        Args:
            request: Resolved ERA5 or ERA5-Land request.

        Returns:
            Latest complete hourly, daily, dekadal, or monthly timestep.

        Raises:
            TransportError: If the CDS catalogue cannot be retrieved.
            DataValidationError: If its temporal extent is absent or invalid.
        """
        request = self.resolve_request(request)
        available_date = _latest_catalogue_date(request.product)
        completion_boundary = dt.datetime.combine(
            available_date + dt.timedelta(days=1), dt.time()
        )
        timestep_types = {"h": Hour, "d": Day, "t": Dekad, "m": Month}
        return timestep_types[request.temporal_frequency].from_date(
            completion_boundary
        ) - 1


def translate_legacy_configuration(
    configuration: Mapping[str, object],
) -> Mapping[str, object]:
    """Translate supported legacy ERA5 facade options to the CDS contract.

    Args:
        configuration: Facade configuration excluding the source key.

    Returns:
        Detached configuration using canonical products, variables, frequency, and
        variable-keyed aggregations.

    Raises:
        TypeError: If a legacy option uses an unsupported container type.
        ValueError: If legacy and modern values conflict or frequency is ambiguous.
    """
    translated = dict(configuration)
    product_aliases = {
        "reanalysis-era5-single-levels": _ERA5,
        "reanalysis-era5-land": _ERA5_LAND,
    }
    product = translated.get("product")
    if isinstance(product, str):
        translated["product"] = product_aliases.get(product.casefold(), product)

    raw_options = translated.pop("options", {})
    if not isinstance(raw_options, Mapping):
        raise TypeError("ERA5 'options' must be a mapping")
    options = dict(raw_options)
    variable_aliases = {
        "total_precipitation": "precipitation",
        "2m_temperature": "temperature_2m",
    }
    variables = options.pop("variables", None)
    if variables is not None:
        selected = (variables,) if isinstance(variables, str) else tuple(variables)
        canonical = tuple(variable_aliases.get(value, value) for value in selected)
        _set_compatible_value(translated, "variables", canonical)
    else:
        canonical = tuple(translated.get("variables", ()))

    methods = options.pop("agg_method", None)
    if methods is not None:
        if not canonical:
            canonical = tuple(_VARIABLES)
        method_values = methods if isinstance(methods, (list, tuple)) else (methods,)
        if len(method_values) != len(canonical):
            raise ValueError(
                "legacy ERA5 'agg_method' must contain one entry per selected variable"
            )
        _set_compatible_value(
            translated,
            "aggregations",
            dict(zip(canonical, method_values, strict=True)),
        )

    ts_per_year_agg = options.pop("ts_per_year_agg", None)
    if ts_per_year_agg is not None:
        frequencies = {8760: "h", 365: "d", 36: "t", 12: "m"}
        try:
            frequency = frequencies[ts_per_year_agg]
        except KeyError as error:
            raise ValueError(
                "legacy ERA5 'ts_per_year_agg' must be one of 8760, 365, 36, or 12"
            ) from error
        _set_compatible_value(translated, "temporal_frequency", frequency)
    options.pop("ts_per_year", None)
    options.pop("interp", None)
    if options:
        translated["options"] = options
    return translated


def _set_compatible_value(
    configuration: dict[str, object], name: str, legacy_value: object
) -> None:
    """Set a translated value unless a conflicting modern value is present."""
    if name in configuration and configuration[name] != legacy_value:
        raise ValueError(f"conflicting legacy and modern CDS values for '{name}'")
    configuration[name] = legacy_value


def _make_client(product: str):
    """Construct the optional CDS client with provider-native credentials."""
    with silence_package_logging("cdsapi"):
        try:
            import cdsapi
        except ModuleNotFoundError as error:
            raise ModuleNotFoundError(
                "CDS support requires 'pip install cima-door[cds]'",
                name=error.name,
            ) from error
        return cdsapi.Client(url = _API_URL[product], quiet=True, debug=False)


def _close_client(client: object) -> None:
    """Close a CDS client's HTTP session when exposed by its SDK version."""
    session = getattr(client, "session", None)
    close = getattr(session, "close", None)
    if close is not None:
        close()


def _retrieve(client: object, dataset: str, request: Mapping[str, Any], target: Path) -> None:
    """Retrieve one CDS asset and translate common operational failures."""
    try:
        with silence_package_logging("cdsapi"):
            client.retrieve(dataset, dict(request), str(target))
    except requests.HTTPError as error:
        status = error.response.status_code if error.response is not None else None
        if status == 404:
            raise AssetNotPublished(dataset) from error
        if status in {401, 403}:
            raise AuthenticationError("CDS credentials were rejected") from error
        raise TransportError("unable to retrieve CDS ERA5 asset") from error
    except requests.RequestException as error:
        raise TransportError("unable to retrieve CDS ERA5 asset") from error
    except OSError as error:
        raise TransportError("unable to stage CDS ERA5 asset") from error


def _provider_fields(variables: Sequence[str]) -> tuple[str, ...]:
    """Return ordered CDS field dependencies without duplicates."""
    return ordered_dependencies(
        variables, lambda variable: _VARIABLES[variable].provider_fields
    )


def _provider_request(
    request: DownloadRequest,
    month: Month,
    timesteps: Sequence[TimeStep],
) -> Mapping[str, Any]:
    """Build one CDS request when the selected hours share one daily pattern.

    This compatibility seam is primarily useful for focused request-planning tests.
    Retrieval uses :func:`_provider_requests` because a following-month accumulation
    boundary requires a separate exact CDS request.
    """
    requests = _provider_requests(request, month, timesteps)
    if len(requests) != 1:
        raise DataValidationError("selected CDS period requires multiple exact requests")
    return requests[0]


def _provider_requests(
    request: DownloadRequest,
    month: Month,
    timesteps: Sequence[TimeStep],
) -> tuple[Mapping[str, Any], ...]:
    """Build exact CDS requests grouped by month and common daily hour selection."""
    start = min(timestep.start for timestep in timesteps)
    end = max(_logical_end(timestep) for timestep in timesteps)
    if any(_VARIABLES[variable].accumulated for variable in request.variables):
        end += dt.timedelta(hours=1)
    hours = tuple(_hour_range(start, end))
    hours_by_date: dict[dt.date, list[int]] = defaultdict(list)
    for value in hours:
        hours_by_date[value.date()].append(value.hour)
    grouped_dates: dict[tuple[int, int, tuple[int, ...]], list[dt.date]] = defaultdict(list)
    for date, selected_hours in hours_by_date.items():
        grouped_dates[(date.year, date.month, tuple(selected_hours))].append(date)
    west, south, east, north = request.bounds.bbox
    return tuple(
        {
            "product_type": "reanalysis",
            "data_format": "grib",
            "download_format": "unarchived",
            "variable": list(_provider_fields(request.variables)),
            "year": [f"{year:04d}"],
            "month": [f"{month_number:02d}"],
            "day": [f"{date.day:02d}" for date in dates],
            "time": [f"{hour:02d}:00" for hour in selected_hours],
            "area": [north, west, south, east],
        }
        for (year, month_number, selected_hours), dates in grouped_dates.items()
    )


def _logical_end(timestep: TimeStep) -> dt.datetime:
    """Return the last logical hourly label contained in a timestep."""
    if isinstance(timestep, Hour):
        return timestep.start
    return dt.datetime.combine(timestep.end.date(), dt.time(23))


def _hour_range(start: dt.datetime, end: dt.datetime) -> Iterable[dt.datetime]:
    """Yield inclusive whole-hour values between two datetimes."""
    current = start.replace(minute=0, second=0, microsecond=0)
    while current <= end:
        yield current
        current += dt.timedelta(hours=1)


def _group_timesteps_by_month(
    timesteps: Iterable[TimeStep],
) -> tuple[tuple[Month, tuple[TimeStep, ...]], ...]:
    """Group output timesteps by their start month in request order."""
    grouped: dict[tuple[int, int], list[TimeStep]] = defaultdict(list)
    for timestep in timesteps:
        grouped[(timestep.start.year, timestep.start.month)].append(timestep)
    return tuple(
        (Month(year, month), tuple(values))
        for (year, month), values in grouped.items()
    )


def _normalize_dataset(
    dataset: xr.Dataset,
    variables: Sequence[str],
    bounds: BoundingBox,
    output_crs: str,
) -> dict[str, xr.DataArray]:
    """Normalize provider fields and derive every selected public variable."""
    decoded_names = ordered_dependencies(
        variables, lambda variable: _VARIABLES[variable].decoded_fields
    )
    decoded = {}
    for name in decoded_names:
        if name not in dataset:
            raise DataValidationError(f"CDS ERA5 asset is missing decoded field '{name}'")
        decoded[name] = _normalize_array(dataset[name], bounds, output_crs)
    return {
        variable: _transform_variable(
            variable,
            _VARIABLES[variable],
            decoded,
            output_crs,
        )
        for variable in variables
    }


def _normalize_array(
    array: xr.DataArray,
    bounds: BoundingBox,
    output_crs: str,
) -> xr.DataArray:
    """Normalize a cfgrib field to time, latitude, and longitude dimensions."""
    if "step" in array.dims and "valid_time" in array.coords:
        array = array.assign_coords(time=array.valid_time).swap_dims({"step": "time"})
    rename = {
        name: canonical
        for name, canonical in {"latitude": "lat", "longitude": "lon"}.items()
        if name in array.dims or name in array.coords
    }
    array = array.rename(rename)
    missing = {"time", "lat", "lon"}.difference(array.dims)
    if missing:
        raise DataValidationError(
            f"CDS ERA5 field is missing dimensions: {', '.join(sorted(missing))}"
        )
    array = array.drop_vars(
        [
            name
            for name in ("valid_time", "step", "surface", "heightAboveGround")
            if name in array.coords
        ],
        errors="ignore",
    )
    longitude = xr.where(array.lon > 180, array.lon - 360, array.lon)
    array = array.assign_coords(lon=longitude).sortby("lon").sortby("lat")
    left, bottom, right, top = bounds.bbox
    array = array.where(
        (array.lon >= left)
        & (array.lon <= right)
        & (array.lat >= bottom)
        & (array.lat <= top),
        drop=True,
    )
    if array.sizes["lat"] == 0 or array.sizes["lon"] == 0:
        raise DataValidationError("CDS ERA5 field does not overlap requested bounds")
    array = array.transpose("time", "lat", "lon")
    return encode_geographic_metadata(
        array.where(array.notnull()).load(),
        output_crs,
    )


def _transform_variable(
    variable: str,
    specification: _Variable,
    decoded: Mapping[str, xr.DataArray],
    output_crs: str,
) -> xr.DataArray:
    """Build one normalized public variable from decoded provider fields."""
    fields = [decoded[name] for name in specification.decoded_fields]
    if specification.transformation == "direct":
        output = fields[0].copy(deep=False)
    elif specification.transformation == "temperature":
        _require_units(fields[0], {"K"}, variable)
        output = fields[0] - 273.15
        output.attrs["units"] = "C"
    elif specification.transformation == "relative_humidity":
        _require_units(fields[0], {"K"}, variable)
        _require_units(fields[1], {"K"}, variable)
        output = relative_humidity_from_dewpoint(fields[0] - 273.15, fields[1] - 273.15)
        output.attrs["units"] = "%"
    elif specification.transformation == "wind_speed":
        _require_units(fields[0], {"m s**-1", "m s-1"}, variable)
        _require_units(fields[1], {"m s**-1", "m s-1"}, variable)
        output = np.hypot(fields[0], fields[1])
        output.attrs["units"] = "m s-1"
    elif specification.transformation == "precipitation":
        _require_units(fields[0], {"m"}, variable)
        output = fields[0] * 1000.0
        output.attrs["units"] = "mm"
    elif specification.transformation == "radiation":
        _require_units(fields[0], {"J m**-2", "J m-2"}, variable)
        output = fields[0] / 3600.0
        output.attrs["units"] = "W m-2"
    else:  # pragma: no cover - module-owned specifications
        raise RuntimeError(f"unknown CDS ERA5 transformation: {specification.transformation}")
    if specification.accumulated:
        output = output.assign_coords(time=output.time - np.timedelta64(1, "h"))
    output = output.rename(variable)
    return encode_geographic_metadata(output.load(), output_crs)


def _require_units(array: xr.DataArray, expected: set[str], variable: str) -> None:
    """Reject provider units that do not match a transformation."""
    units = array.attrs.get("units")
    if units not in expected:
        raise DataValidationError(
            f"CDS ERA5 field for '{variable}' has unsupported units {units!r}"
        )


def _aggregate_outputs(
    normalized: Mapping[str, xr.DataArray],
    request: DownloadRequest,
    timesteps: Sequence[TimeStep],
    context: DownloadContext,
) -> Iterable[tuple[xr.DataArray, Mapping[str, Any]]]:
    """Yield complete aggregates for every timestep, variable, and method."""
    for timestep in timesteps:
        expected = tuple(_hour_range(timestep.start, _logical_end(timestep)))
        for variable in request.variables:
            selected = normalized[variable].sel(
                time=slice(expected[0], expected[-1])
            )
            actual = tuple(
                value.astype("datetime64[us]").astype(dt.datetime)
                for value in selected.time.values
            )
            if actual != expected:
                context.emit(
                    AbsenceEvent(
                        reason=AbsenceReason.NOT_PUBLISHED,
                        message=(
                            "CDS ERA5 asset does not contain every hourly sample "
                            "for the requested timestep"
                        ),
                        scope={"variable": variable, "valid_time": timestep},
                    )
                )
                continue
            for method in request.aggregations[variable]:
                aggregated = _aggregate(selected, method).load()
                yield aggregated, {
                    "variables": (variable,),
                    "aggregations": {variable: method},
                    "valid_time": timestep,
                    "provider_fields": _VARIABLES[variable].provider_fields,
                    "decoded_fields": _VARIABLES[variable].decoded_fields,
                }


def _aggregate(data: xr.DataArray, method: str) -> xr.DataArray:
    """Aggregate a complete hourly selection."""
    functions = {"sum": data.sum, "mean": data.mean, "min": data.min, "max": data.max}
    try:
        return functions[method](dim="time")
    except KeyError as error:  # pragma: no cover - capabilities validate methods
        raise DataValidationError(f"unsupported CDS ERA5 aggregation: {method}") from error


def _dataset_field_name(variable: str, aggregation: str) -> str:
    """Return a stable dataset field name for one concrete output."""
    methods = _AGGREGATIONS[variable]
    return variable if len(methods) == 1 else f"{variable}_{aggregation}"


def _emit_absences(
    context: DownloadContext,
    variables: Sequence[str],
    timesteps: Sequence[TimeStep],
) -> None:
    """Emit one absence for every affected public output period."""
    for timestep in timesteps:
        context.emit(
            AbsenceEvent(
                reason=AbsenceReason.NOT_PUBLISHED,
                message="CDS ERA5 source asset is not published",
                scope={"variables": tuple(variables), "valid_time": timestep},
            )
        )
