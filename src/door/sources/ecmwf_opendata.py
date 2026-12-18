"""ECMWF Open Data IFS control forecast source."""

from __future__ import annotations

import datetime as dt
import logging
import time
from collections.abc import Iterable, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import requests
import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Hour, TimeRange, TimeStep

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    AssetNotPublished,
    CredentialMechanism,
    DataRepresentation,
    DataSource,
    DataValidationError,
    DecodeError,
    DownloadContext,
    DownloadRequest,
    EnsembleIdentity,
    OptionCapability,
    ProductCapabilities,
    ProgressEvent,
    RequestValidationError,
    SourceCapabilities,
    SpatialCapabilities,
    SupportStatus,
    TemporalCapabilities,
    TimeModel,
    TransportError,
)
from door.utils.forecast import (
    decumulate,
    lead_interval_hours,
    relative_humidity_from_dewpoint,
)

_PRODUCT = "ifs-control"
_MODEL = "ifs"
_DEFAULT_RESOLUTION = 0.25
_PROVIDER_RESOLUTIONS = {0.1: "0p1", 0.25: "0p25"}
_STREAM = "oper"
_FORECAST_TYPE = "fc"
_ISSUE_HOURS = (0, 6, 12, 18)
_STEP_HOURS = 3
_DEFAULT_MAX_LEAD_HOURS = 144
_SHORT_CYCLE_MAX_LEAD_HOURS = 90
_CLIENT_MAXIMUM_RETRIES = 3
_CLIENT_RETRY_AFTER_SECONDS = 5
_HTTP_TIMEOUT_SECONDS = 60
_NEGATIVE_INCREMENT_TOLERANCE = 0.01


@dataclass(frozen=True, slots=True)
class _Variable:
    """Describe one public variable and its decoded dependencies."""

    parameters: tuple[str, ...]
    decoded_fields: tuple[str, ...]
    transformation: str = "direct"


_VARIABLES = {
    "precipitation": _Variable(("tp",), ("tp",), "precipitation"),
    "temperature_2m": _Variable(("2t",), ("t2m",), "temperature"),
    "solar_radiation_downwards": _Variable(("ssrd",), ("ssrd",), "radiation"),
    "relative_humidity_2m": _Variable(("2t", "2d"), ("t2m", "d2m"), "relative_humidity"),
    "windspeed_10m": _Variable(("10u", "10v"), ("u10", "v10"), "wind_speed"),
    "windspeed_10m_x": _Variable(("10u",), ("u10",)),
    "windspeed_10m_y": _Variable(("10v",), ("v10",)),
}


class ECMWFOpenDataSource(DataSource):
    """Retrieve deterministic IFS control runs from ECMWF Open Data.

    The supported result contract is direct :meth:`fetch` consumption. Separate
    output contains one requested variable per item; dataset output groups selected
    variables for an issue. Both contain all three-hourly valid times for the issue.
    Forecast persistence through :meth:`get_data` is not supported.
    """

    capabilities = SourceCapabilities(
        source="ecmwf-opendata",
        status=SupportStatus.EXPERIMENTAL,
        time_model=TimeModel.FORECAST,
        credential_mechanisms=(CredentialMechanism.NONE,),
        optional_dependency_group="forecast-grib",
        options=(
            OptionCapability(
                name="max_lead_hours",
                value_type=int,
                default=_DEFAULT_MAX_LEAD_HOURS,
            ),
        ),
        products=(
            ProductCapabilities(
                name=_PRODUCT,
                default=True,
                variables=tuple(_VARIABLES),
                representations=(
                    DataRepresentation.SEPARATE,
                    DataRepresentation.DATASET,
                ),
                temporal=TemporalCapabilities(frequencies=()),
                spatial=SpatialCapabilities(
                    coverage=BoundingBox(-180, -90, 180, 90),
                    coordinate_reference_systems=("EPSG:4326",),
                    resolutions=tuple(_PROVIDER_RESOLUTIONS),
                    default_resolution=_DEFAULT_RESOLUTION,
                ),
            ),
        ),
    )

    def _resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        """Validate ECMWF issue selection and forecast-horizon controls."""
        if request.time.start.tzinfo is not None or request.time.end.tzinfo is not None:
            raise RequestValidationError("ECMWF issue times must be timezone-naive UTC datetimes")
        max_lead_hours = request.options["max_lead_hours"]
        if (
            type(max_lead_hours) is not int
            or max_lead_hours <= 0
            or max_lead_hours > _DEFAULT_MAX_LEAD_HOURS
            or max_lead_hours % _STEP_HOURS
        ):
            raise RequestValidationError(
                "'max_lead_hours' must be a positive multiple of 3 no greater than 144"
            )
        if not _issue_times(request.time):
            raise RequestValidationError(
                "requested time range contains no ECMWF 00/06/12/18 UTC issue"
            )
        return request

    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray | xr.Dataset, Mapping[str, Any]]]:
        """Yield separate arrays or one combined dataset per forecast issue.

        Args:
            request: Resolved IFS control request whose time selects issue cycles.
            context: Result-owned event and workspace interface.

        Yields:
            Loaded arrays with complete forecast identity and ECMWF provenance.

        Raises:
            TransportError: If ECMWF cannot be reached after bounded retries.
            DecodeError: If a staged GRIB cannot be decoded.
            DataValidationError: If decoded content is incomplete or malformed.
        """
        client = _make_client()
        try:
            for issue_time in _issue_times(request.time):
                steps = _lead_hours(issue_time, request.options["max_lead_hours"])
                target = context.workspace / f"ifs-control-{issue_time:%Y%m%d%H}.grib2"
                provider_request = _provider_request(
                    request.variables,
                    issue_time,
                    steps,
                    request.resolution,
                )
                retrieval_scope = {
                    "issue_time": issue_time,
                    "variables": request.variables,
                    "provider_resolution": _PROVIDER_RESOLUTIONS[request.resolution],
                    "lead_hours": (steps[0], steps[-1]),
                }
                context.emit(
                    ProgressEvent(
                        code="asset_retrieval_started",
                        message="Retrieving ECMWF Open Data forecast issue",
                        scope=retrieval_scope,
                    )
                )
                started_at = time.monotonic()
                try:
                    retrieval = _retrieve_issue(client, provider_request, target)
                except AssetNotPublished:
                    context.emit(
                        AbsenceEvent(
                            reason=AbsenceReason.NOT_PUBLISHED,
                            message="ECMWF issue is not available from the rolling archive",
                            scope={
                                "issue_time": issue_time,
                                "variables": request.variables,
                            },
                        )
                    )
                    continue

                event_scope = {
                    **retrieval_scope,
                    "provider_urls": _retrieval_urls(retrieval),
                    "elapsed_seconds": round(time.monotonic() - started_at, 3),
                }
                download_size = getattr(retrieval, "size", None)
                if download_size is not None:
                    event_scope["download_size"] = download_size
                context.emit(
                    ProgressEvent(
                        code="assets_retrieved",
                        message="Retrieved ECMWF Open Data forecast issue",
                        scope=event_scope,
                    )
                )

                dataset = _open_grib(target)
                with closing(dataset):
                    arrays = _normalize_run(
                        dataset,
                        request.variables,
                        issue_time,
                        steps,
                        request.bounds,
                    )
                provider_urls = _retrieval_urls(retrieval)
                common_metadata = {
                    "valid_time": TimeRange(
                        issue_time + dt.timedelta(hours=steps[0]),
                        issue_time + dt.timedelta(hours=steps[-1]),
                    ),
                    "issue_time": issue_time,
                    "lead_time": dt.timedelta(hours=steps[0]),
                    "ensemble": EnsembleIdentity(),
                    "provider_model": _MODEL,
                    "provider_stream": _STREAM,
                    "provider_type": _FORECAST_TYPE,
                    "provider_resolution": _PROVIDER_RESOLUTIONS[request.resolution],
                    "provider_urls": provider_urls,
                }
                if request.representation is DataRepresentation.DATASET:
                    provenance = {
                        variable: {
                            "provider_parameters": _VARIABLES[variable].parameters,
                            "decoded_fields": _VARIABLES[variable].decoded_fields,
                        }
                        for variable in request.variables
                    }
                    yield (
                        xr.Dataset({variable: arrays[variable] for variable in request.variables}),
                        {
                            **common_metadata,
                            "variables": request.variables,
                            "variable_provenance": provenance,
                        },
                    )
                    continue
                for variable in request.variables:
                    specification = _VARIABLES[variable]
                    metadata = {
                        **common_metadata,
                        "variables": (variable,),
                        "provider_parameters": specification.parameters,
                        "decoded_fields": specification.decoded_fields,
                    }
                    if len(specification.parameters) == 1:
                        metadata["provider_parameter"] = specification.parameters[0]
                        metadata["decoded_field"] = specification.decoded_fields[0]
                    yield arrays[variable], metadata
        finally:
            _close_client(client)

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep:
        """Return the newest complete issue across long and short IFS cycles.

        Args:
            request: IFS control request selecting variables and maximum lead.

        Returns:
            Hour containing the newest complete 00/06/12/18 UTC issue.

        Raises:
            TransportError: If availability cannot be established.
        """
        request = self.resolve_request(request)
        client = _make_client()
        try:
            candidates = [
                _latest_issue(
                    client,
                    request.variables,
                    issue_hour,
                    min(
                        request.options["max_lead_hours"],
                        _cycle_max_lead_hours(issue_hour),
                    ),
                    request.resolution,
                )
                for issue_hour in _ISSUE_HOURS
            ]
        finally:
            _close_client(client)
        return Hour.from_date(max(candidates))


class _TimeoutSession(requests.Session):
    """Requests session that applies a timeout when the SDK omits one."""

    def request(self, method, url, **kwargs):
        """Send one request with the ECMWF adapter's default timeout."""
        kwargs.setdefault("timeout", _HTTP_TIMEOUT_SECONDS)
        return super().request(method, url, **kwargs)


def _make_client():
    """Construct the optional ECMWF client only when provider I/O begins."""
    with _silence_ecmwf_logging():
        try:
            from ecmwf.opendata import Client
        except ModuleNotFoundError as error:
            raise ModuleNotFoundError(
                "ECMWF Open Data support requires 'pip install cima-door[forecast-grib]'",
                name=error.name,
            ) from error

        client = Client(
            source="ecmwf",
            model=_MODEL,
            preserve_request_order=False,
            infer_stream_keyword=False,
            maximum_retries=_CLIENT_MAXIMUM_RETRIES,
            retry_after=_CLIENT_RETRY_AFTER_SECONDS,
        )
    old_session = client.session
    client.session = _TimeoutSession()
    old_session.close()
    return client


@contextmanager
def _silence_ecmwf_logging():
    """Temporarily suppress SDK records without changing unrelated loggers."""
    package_name = "ecmwf.opendata"
    package_logger = logging.getLogger(package_name)
    loggers = [
        package_logger,
        *(
            logger
            for name, logger in logging.Logger.manager.loggerDict.items()
            if name.startswith(f"{package_name}.") and isinstance(logger, logging.Logger)
        ),
    ]
    states = {
        logger: (
            logger.level,
            logger.disabled,
            tuple(logger.handlers),
            tuple(logger.filters),
            logger.propagate,
        )
        for logger in loggers
    }
    package_logger.setLevel(logging.CRITICAL + 1)
    for logger in loggers[1:]:
        logger.disabled = True
    try:
        yield
    finally:
        for logger, state in states.items():
            logger.setLevel(state[0])
            logger.disabled = state[1]
            logger.handlers[:] = state[2]
            logger.filters[:] = state[3]
            logger.propagate = state[4]


def _close_client(client) -> None:
    """Close the SDK HTTP session when present."""
    session = getattr(client, "session", None)
    close = getattr(session, "close", None)
    if close is not None:
        close()


def _issue_times(time_range: TimeRange) -> tuple[dt.datetime, ...]:
    """Return supported issue datetimes within an inclusive range."""
    current_date = time_range.start.date()
    final_date = time_range.end.date()
    issues = []
    while current_date <= final_date:
        for hour in _ISSUE_HOURS:
            issue = dt.datetime.combine(current_date, dt.time(hour))
            if time_range.start <= issue <= time_range.end:
                issues.append(issue)
        current_date += dt.timedelta(days=1)
    return tuple(issues)


def _cycle_max_lead_hours(issue_hour: int) -> int:
    """Return the supported initial horizon for one IFS issue hour."""
    return _DEFAULT_MAX_LEAD_HOURS if issue_hour in (0, 12) else _SHORT_CYCLE_MAX_LEAD_HOURS


def _lead_hours(issue_time: dt.datetime, requested_max: int) -> tuple[int, ...]:
    """Return the complete three-hour lead sequence for one issue."""
    maximum = min(requested_max, _cycle_max_lead_hours(issue_time.hour))
    return tuple(range(_STEP_HOURS, maximum + 1, _STEP_HOURS))


def _provider_request(
    variables: Sequence[str],
    issue_time: dt.datetime,
    steps: Sequence[int],
    resolution: str | int | float,
) -> Mapping[str, Any]:
    """Build the ECMWF SDK request for one issue retrieval unit."""
    return {
        "date": issue_time.strftime("%Y%m%d"),
        "time": issue_time.hour,
        "stream": _STREAM,
        "type": _FORECAST_TYPE,
        "resol": _PROVIDER_RESOLUTIONS[resolution],
        "levtype": "sfc",
        "step": list(steps),
        "param": list(_provider_parameters(variables)),
    }


def _provider_parameters(variables: Sequence[str]) -> tuple[str, ...]:
    """Return ordered provider dependencies without duplicates."""
    return tuple(
        dict.fromkeys(
            parameter for variable in variables for parameter in _VARIABLES[variable].parameters
        )
    )


def _retrieve_issue(client, request: Mapping[str, Any], target: Path):
    """Retrieve one issue and translate SDK transport failures."""
    try:
        with _silence_ecmwf_logging():
            return client.retrieve(request=request, target=str(target))
    except requests.HTTPError as error:
        if error.response is not None and error.response.status_code == 404:
            raise AssetNotPublished("ECMWF issue is not published") from error
        raise TransportError("unable to retrieve ECMWF issue") from error
    except requests.RequestException as error:
        raise TransportError("unable to retrieve ECMWF issue") from error
    except OSError as error:
        raise TransportError("unable to stage ECMWF issue") from error
    except ValueError as error:
        raise DataValidationError("ECMWF request did not match expected fields") from error


def _open_grib(path: Path) -> xr.Dataset:
    """Open and combine compatible groups from one staged GRIB."""
    try:
        import cfgrib

        datasets = cfgrib.open_datasets(
            path,
            backend_kwargs={"indexpath": ""},
        )
    except ModuleNotFoundError:
        raise
    except Exception as error:
        raise DecodeError(f"unable to decode ECMWF GRIB: {path.name}") from error

    try:
        decoded = xr.merge(
            [
                dataset.drop_vars(
                    ["heightAboveGround", "surface"],
                    errors="ignore",
                )
                for dataset in datasets
            ],
            compat="no_conflicts",
            join="exact",
            combine_attrs="drop_conflicts",
        )
    except Exception as error:
        for dataset in datasets:
            dataset.close()
        raise DecodeError(f"unable to decode ECMWF GRIB: {path.name}") from error

    def close() -> None:
        for dataset in datasets:
            dataset.close()

    decoded.set_close(close)
    return decoded


def _normalize_run(
    dataset: xr.Dataset,
    variables: Sequence[str],
    issue_time: dt.datetime,
    steps: Sequence[int],
    bounds: BoundingBox,
) -> dict[str, xr.DataArray]:
    """Validate and detach every requested variable from a decoded run."""
    expected_times = tuple(issue_time + dt.timedelta(hours=step) for step in steps)
    decoded_fields = tuple(
        dict.fromkeys(
            field for variable in variables for field in _VARIABLES[variable].decoded_fields
        )
    )
    decoded = {}
    for field in decoded_fields:
        if field not in dataset:
            raise DataValidationError(f"ECMWF run is missing decoded field '{field}'")
        decoded[field] = _normalize_array(
            dataset[field],
            field,
            expected_times,
            bounds,
        )
    return {
        variable: _transform_variable(
            variable,
            _VARIABLES[variable],
            decoded,
            issue_time,
        )
        for variable in variables
    }


def _transform_variable(
    variable: str,
    specification: _Variable,
    decoded: Mapping[str, xr.DataArray],
    issue_time: dt.datetime,
) -> xr.DataArray:
    """Build one public output from normalized decoded fields."""
    fields = [decoded[name] for name in specification.decoded_fields]
    transformation = specification.transformation
    if transformation == "direct":
        output = fields[0].copy(deep=False)
    elif transformation == "temperature":
        _require_units(fields[0], {"K"}, variable)
        output = fields[0] - 273.15
        output.attrs["units"] = "C"
    elif transformation == "relative_humidity":
        _require_units(fields[0], {"K"}, variable)
        _require_units(fields[1], {"K"}, variable)
        output = relative_humidity_from_dewpoint(
            fields[0] - 273.15,
            fields[1] - 273.15,
        )
        output.attrs["units"] = "%"
    elif transformation == "wind_speed":
        _require_units(fields[0], {"m s**-1", "m s-1"}, variable)
        _require_units(fields[1], {"m s**-1", "m s-1"}, variable)
        output = np.hypot(fields[0], fields[1])
        output.attrs["units"] = "m s-1"
    elif transformation == "precipitation":
        _require_units(fields[0], {"m"}, variable)
        output = _validate_increments(decumulate(fields[0]), variable) * 1000.0
        output.attrs["units"] = "mm"
    elif transformation == "radiation":
        _require_units(fields[0], {"J m**-2", "J m-2"}, variable)
        intervals = xr.DataArray(
            lead_interval_hours(fields[0].time.values, issue_time) * 3600.0,
            coords={"time": fields[0].time},
            dims=("time",),
        )
        output = _validate_increments(decumulate(fields[0]), variable) / intervals
        output.attrs["units"] = "W m-2"
    else:  # pragma: no cover - specifications are module-owned constants
        raise RuntimeError(f"unknown ECMWF transformation: {transformation}")
    output = output.rename(variable)
    output.attrs["crs"] = "EPSG:4326"
    return output.load()


def _require_units(
    array: xr.DataArray,
    expected: set[str],
    variable: str,
) -> None:
    """Reject units that do not match a variable transformation."""
    units = array.attrs.get("units")
    if units not in expected:
        raise DataValidationError(f"ECMWF field for '{variable}' has unsupported units {units!r}")


def _validate_increments(array: xr.DataArray, variable: str) -> xr.DataArray:
    """Normalize rounding noise and reject material negative increments."""
    at_boundary = np.isclose(
        array,
        -_NEGATIVE_INCREMENT_TOLERANCE,
        rtol=0,
        atol=1e-12,
    )
    if bool(((array < -_NEGATIVE_INCREMENT_TOLERANCE) & ~at_boundary).any()):
        raise DataValidationError(
            f"ECMWF cumulative field for '{variable}' has a negative increment"
        )
    return array.where(array >= 0, 0)


def _normalize_array(
    array: xr.DataArray,
    variable: str,
    expected_times: Sequence[dt.datetime],
    bounds: BoundingBox,
) -> xr.DataArray:
    """Normalize one cfgrib field into the public array contract."""
    if "step" in array.dims and "time" in array.coords:
        array = array.drop_vars("time")
    rename = {
        name: canonical
        for name, canonical in {
            "step": "time",
            "latitude": "lat",
            "longitude": "lon",
        }.items()
        if name in array.dims or name in array.coords
    }
    array = array.rename(rename)
    missing_dimensions = {"time", "lat", "lon"}.difference(array.dims)
    if missing_dimensions:
        names = ", ".join(sorted(missing_dimensions))
        raise DataValidationError(f"ECMWF field is missing dimensions: {names}")
    if array.sizes["time"] != len(expected_times):
        raise DataValidationError("ECMWF field does not contain every requested lead")

    decoded_times = array.coords.get("valid_time")
    if decoded_times is not None:
        actual = tuple(
            value.astype("datetime64[us]").astype(dt.datetime) for value in decoded_times.values
        )
        if actual != tuple(expected_times):
            raise DataValidationError("ECMWF valid times do not match requested leads")

    array = array.drop_vars(
        [name for name in ("valid_time", "surface", "heightAboveGround") if name in array.coords],
        errors="ignore",
    )
    array = array.assign_coords(time=list(expected_times))
    longitude = xr.where(array.lon > 180, array.lon - 360, array.lon)
    array = array.assign_coords(lon=longitude).sortby("lon").sortby("lat")
    left, bottom, right, top = bounds.bbox
    array = array.where(
        (array.lon >= left) & (array.lon <= right) & (array.lat >= bottom) & (array.lat <= top),
        drop=True,
    )
    if array.sizes["lat"] == 0 or array.sizes["lon"] == 0:
        raise DataValidationError("ECMWF field does not overlap requested bounds")
    array = array.transpose("time", "lat", "lon").rename(variable)
    array.attrs = dict(array.attrs)
    array.attrs["crs"] = "EPSG:4326"
    return array.where(array.notnull()).load()


def _retrieval_urls(retrieval: object) -> tuple[str, ...]:
    """Extract public provider URLs from an SDK result when available."""
    urls = getattr(retrieval, "urls", ())
    return tuple(value[0] if isinstance(value, tuple) else value for value in urls)


def _latest_issue(
    client,
    variables: Sequence[str],
    issue_hour: int,
    maximum_lead: int,
    resolution: str | int | float,
) -> dt.datetime:
    """Discover the newest complete issue for one issue-hour family."""
    request = {
        "time": issue_hour,
        "stream": _STREAM,
        "type": _FORECAST_TYPE,
        "resol": _PROVIDER_RESOLUTIONS[resolution],
        "levtype": "sfc",
        "step": maximum_lead,
        "param": list(_provider_parameters(variables)),
    }
    try:
        with _silence_ecmwf_logging():
            latest = client.latest(request=request)
    except (requests.RequestException, OSError, ValueError) as error:
        raise TransportError(
            f"unable to discover latest ECMWF {issue_hour:02d} UTC issue"
        ) from error
    if not isinstance(latest, dt.datetime):
        raise DataValidationError("ECMWF latest issue is not a datetime")
    return latest.replace(tzinfo=None)
