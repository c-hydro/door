"""ECMWF Open Data IFS control forecast source."""

from __future__ import annotations

import datetime as dt
import os
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import urlsplit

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
from door.utils.io import open_grib
from door.utils.logging import silence_package_logging
from door.utils.meteorology import (
    decumulate,
    relative_humidity_from_dewpoint,
)
from door.utils.planning import ordered_dependencies
from door.utils.spatial import encode_geographic_metadata

__all__ = ["DecodeError", "ECMWFOpenDataSource"]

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
_PROVIDERS = ("ecmwf", "aws", "google", "azure")
_CLIENT_MAXIMUM_RETRIES = 3
_CLIENT_RETRY_AFTER_SECONDS = 5
_HTTP_TIMEOUT_SECONDS = 60
_AZURE_HOST = "ai4edataeuwest.blob.core.windows.net"
_AZURE_TOKEN_URL = (
    "https://planetarycomputer.microsoft.com/api/sas/v1/token/ai4edataeuwest/ecmwf"
)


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
    The `providers` request option sets the mirror order for retrieval and discovery.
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
            OptionCapability(name="providers", value_type=tuple, default=_PROVIDERS),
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
        """Validate ECMWF issue selection, forecast horizon, and mirror order."""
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
        providers = request.options["providers"]
        if not providers:
            raise RequestValidationError("'providers' cannot be empty")
        if any(provider not in _PROVIDERS for provider in providers):
            raise RequestValidationError(
                "'providers' entries must be one of: " + ", ".join(_PROVIDERS)
            )
        if len(set(providers)) != len(providers):
            raise RequestValidationError("'providers' cannot contain duplicates")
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
            TransportError: If retrieval fails across the selected mirrors or staging fails.
            DecodeError: If a staged GRIB cannot be decoded.
            DataValidationError: If decoded content is incomplete or malformed.
        """
        providers = request.options["providers"]
        output_crs = self.capabilities.validate_request(
            request
        ).spatial.coordinate_reference_systems[0]
        with _provider_clients() as get_client:
            for issue_time in _issue_times(request.time):
                steps = _lead_hours(issue_time, request.options["max_lead_hours"])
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
                    "providers": providers,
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
                with ExitStack() as issue_files:
                    def retrieve(provider):
                        client = get_client(provider)
                        with ExitStack() as attempt_files:
                            directory = attempt_files.enter_context(
                                TemporaryDirectory(dir=context.workspace)
                            )
                            target = Path(directory) / f"ifs-control-{issue_time:%Y%m%d%H}.grib2"
                            retrieval = _retrieve_issue(client, provider_request, target)
                            issue_files.enter_context(attempt_files.pop_all())
                            return target, retrieval

                    try:
                        provider, (target, retrieval) = _try_providers(providers, retrieve)
                    except AssetNotPublished:
                        context.emit(
                            AbsenceEvent(
                                reason=AbsenceReason.NOT_PUBLISHED,
                                message="ECMWF issue is not published on the selected mirrors",
                                scope=retrieval_scope,
                            )
                        )
                        continue

                    provider_urls = _retrieval_urls(retrieval)
                    event_scope = {
                        **retrieval_scope,
                        "provider": provider,
                        "provider_urls": provider_urls,
                        "elapsed_seconds": round(time.monotonic() - started_at, 3),
                    }
                    download_size = getattr(retrieval, "size", None)
                    if download_size is not None:
                        event_scope["download_size"] = download_size
                    context.emit(
                        ProgressEvent(
                            code="assets_retrieved",
                            message=f"Retrieved ECMWF Open Data forecast issue from {provider}",
                            scope=event_scope,
                        )
                    )

                    accumulated_fields = tuple(
                        dict.fromkeys(
                            _VARIABLES[variable].decoded_fields[0]
                            for variable in request.variables
                            if _VARIABLES[variable].transformation
                            in {"precipitation", "radiation"}
                        )
                    )
                    accumulation_metadata = (
                        _accumulation_metadata(target, accumulated_fields, steps)
                        if accumulated_fields
                        else {}
                    )
                    with closing(_open_grib(target)) as dataset:
                        arrays = _normalize_run(
                            dataset,
                            request.variables,
                            issue_time,
                            steps,
                            request.bounds,
                            output_crs,
                            accumulation_metadata=accumulation_metadata,
                        )
                common_metadata = {
                    "valid_time": TimeRange(
                        issue_time + dt.timedelta(hours=steps[0]),
                        issue_time + dt.timedelta(hours=steps[-1]),
                    ),
                    "issue_time": issue_time,
                    "lead_time": dt.timedelta(hours=steps[0]),
                    "ensemble": EnsembleIdentity(),
                    "provider": provider,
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

    def get_last_published_ts(self, request: DownloadRequest) -> TimeStep:
        """Return the newest issue advertised by the first available mirror per cycle.

        Args:
            request: IFS control request selecting variables, maximum lead, and mirrors.

        Returns:
            Hour containing the newest complete 00/06/12/18 UTC issue.

        Raises:
            TransportError: If no issue is found or mirror failures prevent discovery.
            RequestValidationError: If the request is invalid.
            DataValidationError: If the SDK returns an invalid discovery result.
        """
        request = self.resolve_request(request)
        candidates = []
        with _provider_clients() as get_client:
            for issue_hour in _ISSUE_HOURS:
                maximum_lead = min(
                    request.options["max_lead_hours"], _cycle_max_lead_hours(issue_hour)
                )
                try:
                    _, latest = _try_providers(
                        request.options["providers"],
                        lambda provider: _latest_issue(
                            get_client(provider),
                            request.variables,
                            issue_hour,
                            maximum_lead,
                            request.resolution,
                        ),
                    )
                except AssetNotPublished:
                    continue
                candidates.append(latest)
        if not candidates:
            raise TransportError("no recent ECMWF issue found on the selected mirrors")
        return Hour.from_date(max(candidates))


class _MirrorTransportError(TransportError):
    """Signal a mirror-specific failure that can be retried on another mirror."""


def _try_providers[T](
    providers: Sequence[str], operation: Callable[[str], T]
) -> tuple[str, T]:
    """Return the first success, preserving the distinction between outage and absence."""
    failures = []
    for provider in providers:
        try:
            return provider, operation(provider)
        except AssetNotPublished:
            continue
        except _MirrorTransportError:
            failures.append(provider)
    if failures:
        raise TransportError(
            "ECMWF operation failed on the selected mirrors "
            f"(technical failures: {', '.join(failures)})"
        )
    raise AssetNotPublished("ECMWF issue is not published on the selected mirrors")


class _TimeoutSession(requests.Session):
    """Bound SDK requests and attach the Azure token only to its blob host."""

    azure_token: str | None = None

    def request(self, method, url, **kwargs):
        """Bound requests including those for which multiurl passes timeout=None."""
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = _HTTP_TIMEOUT_SECONDS
        if self.azure_token is not None:
            endpoint = urlsplit(url)
            if endpoint.scheme == "https" and endpoint.netloc == _AZURE_HOST:
                kwargs["params"] = self.azure_token
        return super().request(method, url, **kwargs)

    def head(self, url, **kwargs):
        """Let the SDK scan past a 404 and propagate other HTTP failures."""
        response = super().head(url, **kwargs)
        if response.status_code >= 400 and response.status_code != 404:
            with response:
                response.raise_for_status()
        return response


def _make_client(provider: str):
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
            source=provider,
            model=_MODEL,
            preserve_request_order=False,
            infer_stream_keyword=False,
            use_sas_token=False,
            maximum_retries=_CLIENT_MAXIMUM_RETRIES,
            retry_after=_CLIENT_RETRY_AFTER_SECONDS,
            use_server_retry_after=False,
        )
    client.session.close()
    session = _TimeoutSession()
    with ExitStack() as cleanup:
        cleanup.callback(session.close)
        if provider == "azure":
            # The SDK normally obtains the token before a bounded session can be installed.
            with _silence_ecmwf_logging():
                session.azure_token = _azure_token(session)
        client.session = session
        cleanup.pop_all()
    return client


def _azure_token(session: _TimeoutSession) -> str:
    """Request Azure's short-lived access token without exposing its response."""
    try:
        with session.get(_AZURE_TOKEN_URL) as response:
            response.raise_for_status()
            payload = response.json()
    except (requests.RequestException, ValueError):
        raise _MirrorTransportError("unable to obtain ECMWF Azure access token") from None
    token = payload.get("token") if isinstance(payload, dict) else None
    if not isinstance(token, str) or not token.strip():
        raise _MirrorTransportError("ECMWF Azure token endpoint returned no token")
    return token.strip().removeprefix("?")


@contextmanager
def _silence_ecmwf_logging():
    """Suppress SDK and transport logs that could include signed URLs or responses."""
    with (
        silence_package_logging("ecmwf.opendata"),
        silence_package_logging("multiurl"),
        silence_package_logging("urllib3"),
    ):
        yield


@contextmanager
def _provider_clients():
    """Create one client per used mirror and close all sessions when finished."""
    clients = {}
    with ExitStack() as cleanup:
        def get_client(provider):
            if provider not in clients:
                client = _make_client(provider)
                clients[provider] = client
                cleanup.callback(_close_client, client)
            return clients[provider]

        yield get_client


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
    return ordered_dependencies(
        variables,
        lambda variable: _VARIABLES[variable].parameters,
    )


def _retrieve_issue(client, request: Mapping[str, Any], target: Path):
    """Retrieve one issue and translate SDK transport failures."""
    try:
        with _silence_ecmwf_logging():
            retrieval = client.retrieve(request=request, target=str(target))
    except requests.HTTPError as error:
        if error.response is not None and error.response.status_code == 404:
            raise AssetNotPublished("ECMWF issue is not published") from None
        raise _MirrorTransportError("unable to retrieve ECMWF issue") from None
    except requests.RequestException:
        raise _MirrorTransportError("unable to retrieve ECMWF issue") from None
    except OSError as error:
        raise TransportError("unable to stage ECMWF issue") from error
    except ValueError:
        raise DataValidationError("ECMWF request did not match expected fields") from None
    except AssertionError as error:
        # multiurl raises this assertion for a trusted remote size mismatch.
        if not str(error).startswith("File size mismatch "):
            raise
        raise _MirrorTransportError("ECMWF mirror returned an incomplete download") from None
    _validate_staged_grib(target, getattr(retrieval, "size", None))
    return retrieval


def _validate_staged_grib(target: Path, expected_size: int | None) -> None:
    """Check that the staged transfer has the expected size and GRIB markers."""
    try:
        with target.open("rb") as stream:
            size = os.fstat(stream.fileno()).st_size
            if size < 20 or (expected_size is not None and size != expected_size):
                raise _MirrorTransportError("ECMWF mirror returned an incomplete download")
            starts_with_grib = stream.read(4) == b"GRIB"
            stream.seek(-4, os.SEEK_END)
            if not starts_with_grib or stream.read(4) != b"7777":
                raise _MirrorTransportError("ECMWF mirror returned invalid GRIB framing")
    except FileNotFoundError:
        raise _MirrorTransportError("ECMWF mirror returned no GRIB file") from None
    except OSError as error:
        raise TransportError("unable to read staged ECMWF issue") from error


def _open_grib(path: Path) -> xr.Dataset:
    """Open one staged GRIB through the compatibility test seam."""
    return open_grib(path, source_name="ECMWF")


def _accumulation_metadata(
    path: Path,
    fields: Sequence[str],
    steps: Sequence[int],
) -> dict[str, tuple[tuple[int, int, float], ...]]:
    """Read temporal bounds and packing errors for accumulated fields."""
    try:
        import eccodes

        requested = set(fields)
        metadata: dict[str, dict[int, tuple[int, int, float]]] = {
            field: {} for field in fields
        }
        with path.open("rb") as stream:
            while message := eccodes.codes_grib_new_from_file(stream):
                try:
                    field = eccodes.codes_get(message, "shortName")
                    if field not in requested:
                        continue
                    if eccodes.codes_get(message, "stepType") != "accum":
                        raise DecodeError(
                            f"ECMWF GRIB field '{field}' is not accumulated"
                        )
                    start_step = eccodes.codes_get_long(message, "startStep")
                    end_step = eccodes.codes_get_long(message, "endStep")
                    if end_step not in steps:
                        continue
                    if end_step in metadata[field]:
                        raise DecodeError(
                            f"ECMWF GRIB contains duplicate '{field}' lead {end_step}"
                        )
                    packing_error = eccodes.codes_get_double(message, "packingError")
                    if (
                        start_step < 0
                        or end_step <= start_step
                        or not np.isfinite(packing_error)
                        or packing_error < 0
                    ):
                        raise DecodeError(
                            f"ECMWF GRIB has invalid '{field}' accumulation metadata "
                            f"at lead {end_step}"
                        )
                    metadata[field][end_step] = (
                        start_step,
                        end_step,
                        packing_error,
                    )
                finally:
                    eccodes.codes_release(message)
    except ModuleNotFoundError:
        raise
    except DecodeError:
        raise
    except Exception as error:
        raise DecodeError(
            f"unable to decode ECMWF accumulation metadata: {path.name}"
        ) from error

    result = {}
    for field in fields:
        missing = [step for step in steps if step not in metadata[field]]
        if missing:
            values = ", ".join(str(step) for step in missing)
            raise DecodeError(f"ECMWF GRIB field '{field}' is missing leads: {values}")
        result[field] = tuple(metadata[field][step] for step in steps)
    return result


def _normalize_run(
    dataset: xr.Dataset,
    variables: Sequence[str],
    issue_time: dt.datetime,
    steps: Sequence[int],
    bounds: BoundingBox,
    output_crs: str,
    *,
    accumulation_metadata: Mapping[
        str,
        Sequence[tuple[int, int, float]],
    ] | None = None,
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
            output_crs,
        )
    return {
        variable: _transform_variable(
            variable,
            _VARIABLES[variable],
            decoded,
            output_crs,
            accumulation_metadata,
        )
        for variable in variables
    }


def _transform_variable(
    variable: str,
    specification: _Variable,
    decoded: Mapping[str, xr.DataArray],
    output_crs: str,
    accumulation_metadata: Mapping[
        str,
        Sequence[tuple[int, int, float]],
    ] | None,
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
        output = _normalize_accumulated_field(
            fields[0],
            variable,
            _field_accumulation_metadata(
                accumulation_metadata,
                specification.decoded_fields[0],
                variable,
            ),
            scale=1000.0,
        )
        output.attrs["units"] = "mm"
    elif transformation == "radiation":
        _require_units(fields[0], {"J m**-2", "J m-2"}, variable)
        output = _normalize_accumulated_field(
            fields[0],
            variable,
            _field_accumulation_metadata(
                accumulation_metadata,
                specification.decoded_fields[0],
                variable,
            ),
            as_rate=True,
        )
        output.attrs["units"] = "W m-2"
    else:  # pragma: no cover - specifications are module-owned constants
        raise RuntimeError(f"unknown ECMWF transformation: {transformation}")
    output = output.rename(variable)
    return encode_geographic_metadata(output.load(), output_crs)


def _require_units(
    array: xr.DataArray,
    expected: set[str],
    variable: str,
) -> None:
    """Reject units that do not match a variable transformation."""
    units = array.attrs.get("units")
    if units not in expected:
        raise DataValidationError(f"ECMWF field for '{variable}' has unsupported units {units!r}")


def _field_accumulation_metadata(
    metadata: Mapping[str, Sequence[tuple[int, int, float]]] | None,
    field: str,
    variable: str,
) -> Sequence[tuple[int, int, float]]:
    """Return required accumulation metadata for one decoded field."""
    if metadata is None or field not in metadata:
        raise DataValidationError(
            f"ECMWF accumulation metadata is missing for '{variable}'"
        )
    return metadata[field]


def _normalize_accumulated_field(
    array: xr.DataArray,
    variable: str,
    metadata: Sequence[tuple[int, int, float]],
    *,
    scale: float = 1.0,
    as_rate: bool = False,
) -> xr.DataArray:
    """Normalize one accumulated field using its encoded temporal bounds."""
    if len(metadata) != array.sizes["time"]:
        raise DataValidationError(
            f"ECMWF accumulation metadata does not match '{variable}' leads"
        )
    values = np.asarray(metadata, dtype=float)
    starts, ends, packing_errors = values.T
    if (
        not np.isfinite(values).all()
        or np.any(starts < 0)
        or np.any(ends <= starts)
        or np.any(packing_errors < 0)
    ):
        raise DataValidationError(
            f"ECMWF accumulation metadata is invalid for '{variable}'"
        )

    if np.all(starts == 0):
        increments = decumulate(array)
        previous_errors = np.concatenate(([0.0], packing_errors[:-1]))
        increment_errors = packing_errors + previous_errors
        durations = np.diff(np.concatenate(([0.0], ends)))
    elif starts[0] == 0 and np.array_equal(starts[1:], ends[:-1]):
        increments = array.copy(deep=False)
        increment_errors = packing_errors
        durations = ends - starts
    else:
        raise DataValidationError(
            f"ECMWF has inconsistent accumulation intervals for '{variable}'"
        )
    if np.any(durations <= 0):
        raise DataValidationError(
            f"ECMWF accumulation intervals are invalid for '{variable}'"
        )

    conversion = np.full(len(metadata), scale, dtype=float)
    if as_rate:
        conversion /= durations * 3600.0
    conversion_array = xr.DataArray(
        conversion,
        coords={"time": array.time},
        dims=("time",),
    )
    tolerance = xr.DataArray(
        increment_errors * np.abs(conversion),
        coords={"time": array.time},
        dims=("time",),
    )
    return _validate_increments(
        increments * conversion_array,
        variable,
        tolerance,
    )


def _validate_increments(
    array: xr.DataArray,
    variable: str,
    tolerance: float | xr.DataArray,
) -> xr.DataArray:
    """Normalize rounding noise and reject material negative increments."""
    at_boundary = abs(array + tolerance) <= 1e-12
    if bool(((array < -tolerance) & ~at_boundary).any()):
        raise DataValidationError(
            f"ECMWF cumulative field for '{variable}' has a negative increment"
        )
    return array.where(array >= 0, 0)


def _normalize_array(
    array: xr.DataArray,
    variable: str,
    expected_times: Sequence[dt.datetime],
    bounds: BoundingBox,
    output_crs: str,
) -> xr.DataArray:
    """Normalize one cfgrib field into the public array contract."""
    if "step" in array.coords and "step" not in array.dims:
        array = array.expand_dims("step")
    if "step" in array.dims and "time" in array.dims:
        if array.sizes["time"] != 1:
            raise DataValidationError(
                "ECMWF field contains more than one issue-time coordinate"
            )
        array = array.isel(time=0, drop=True)
    elif "step" in array.dims and "time" in array.coords:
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
            value.astype("datetime64[us]").astype(dt.datetime)
            for value in np.atleast_1d(decoded_times.values)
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
    return encode_geographic_metadata(
        array.where(array.notnull()).load(),
        output_crs,
    )


def _retrieval_urls(retrieval: object) -> tuple[str, ...]:
    """Extract public provider URLs from an SDK result when available."""
    urls = getattr(retrieval, "urls", ())
    public = []
    for value in urls:
        url = urlsplit(value[0] if isinstance(value, tuple) else value)
        public_url = url._replace(netloc=url.netloc.rsplit("@", 1)[-1], query="", fragment="")
        public.append(public_url.geturl())
    return tuple(public)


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
    except requests.RequestException:
        raise _MirrorTransportError(
            f"unable to discover latest ECMWF {issue_hour:02d} UTC issue"
        ) from None
    except ValueError as error:
        if str(error).startswith("Cannot establish latest date"):
            raise AssetNotPublished("no recent ECMWF issue for the requested cycle") from None
        raise DataValidationError("ECMWF discovery request did not match expected fields") from None
    if not isinstance(latest, dt.datetime):
        raise DataValidationError("ECMWF latest issue is not a datetime")
    return latest.replace(tzinfo=None)
