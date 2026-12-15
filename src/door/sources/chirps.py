"""CHIRPS v3 precipitation source."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from urllib.parse import unquote, urlsplit

import xarray as xr
from d3tools.spatial import BoundingBox
from d3tools.timestepping import Day, Dekad, Month

from door.core import (
    AbsenceEvent,
    AbsenceReason,
    AssetNotPublished,
    CredentialMechanism,
    DataSource,
    DataValidationError,
    DownloadContext,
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
)
from door.utils import FTPTransport
from door.utils.io import open_raster, set_raster_nodata

_FTP_HOST = "ftp.chc.ucsb.edu"
_FTP_ROOT = f"ftp://{_FTP_HOST}/products/CHIRPS/v3.0"


class CHIRPSDataSource(DataSource):
    """Retrieve and normalize CHIRPS v3 precipitation rasters."""

    capabilities = SourceCapabilities(
        source="CHIRPS",
        status=SupportStatus.EXPERIMENTAL,
        time_models=(TimeModel.MONITORING,),
        credential_mechanisms=(CredentialMechanism.NONE,),
        optional_dependency_group="raster",
        options=(
            OptionCapability(name="get_prelim", value_type=bool, default=True),
        ),
        products=(
            ProductCapabilities(
                name=None,
                default=True,
                variables=("precipitation",),
                temporal=TemporalCapabilities(
                    frequencies=("day", "dekad", "month"),
                    default_frequency="month",
                ),
                qualifiers=(
                    QualifierCapability(
                        name="daily_disaggregation",
                        values=("rnl", "sat"),
                    ),
                ),
                spatial=SpatialCapabilities(
                    coverage=BoundingBox(-180, -60, 180, 60),
                    coordinate_reference_systems=("EPSG:4326",),
                    resolutions=(0.05,),
                ),
                publication_states=(
                    PublicationState.FINAL,
                    PublicationState.PRELIMINARY,
                ),
            ),
        ),
    )

    def _resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        """Apply CHIRPS defaults that depend on another selector.

        Daily requests default to satellite disaggregation. The daily-only
        qualifier is rejected for coarser output frequencies.
        """
        qualifiers = dict(request.qualifiers)
        if request.temporal_frequency == "d":
            qualifiers.setdefault("daily_disaggregation", "sat")
        elif "daily_disaggregation" in qualifiers:
            raise RequestValidationError(
                "'daily_disaggregation' is supported only for daily CHIRPS requests"
            )
        return replace(request, qualifiers=qualifiers)

    def _fetch_data(
        self,
        request: DownloadRequest,
        context: DownloadContext,
    ) -> Iterable[tuple[xr.DataArray, Mapping[str, Any]]]:
        """Yield one normalized raster and attributes per published timestep.

        A single FTP connection is reused throughout the request. Final COGs are read
        remotely; preliminary TIFFs are downloaded into result-owned temporary
        storage. Missing candidate groups produce `AbsenceEvent` entries, while
        transport and content failures propagate.
        """

        with FTPTransport(_FTP_HOST) as ftp:
            for timestep in request.timesteps:

                candidate_assets = _plan_assets(request, timestep)
                retrieved = _retrieve_data(
                    ftp,
                    candidate_assets,
                    request.bounds,
                    context.workspace,
                )
                if retrieved is None:
                    context.emit(
                        AbsenceEvent(
                            reason=AbsenceReason.NOT_PUBLISHED,
                            message="CHIRPS data is not published for the requested timestep",
                            scope={"valid_time": timestep},
                        )
                    )
                    continue
                data, publication_state, urls = retrieved
                metadata = {
                    "valid_time": timestep,
                    "publication_state": publication_state,
                    "provider_url": urls,
                }

                yield set_raster_nodata(data, old_nodata_value=-9999), metadata


_AssetGroup = tuple[PublicationState, tuple[str, ...]]
_AssetPlan = tuple[_AssetGroup, ...]


def _plan_assets(request: DownloadRequest, timestep: Day | Dekad | Month) -> _AssetPlan:
    """Plan ordered final and preliminary CHIRPS assets without performing I/O.

    Each returned group contains a publication state and all provider assets needed
    to produce one output. Dekadal groups contain two pentadal assets; all other
    groups contain one asset. Preliminary groups follow final groups and are omitted
    when ``get_prelim`` is false or the requested product has no preliminary form.

    Args:
        request: CHIRPS request to resolve and validate.
        timestep: Output timestep for which provider assets are required.

    Returns:
        Ordered candidate groups, with final assets first and any allowed preliminary
        fallback second.

    Raises:
        RequestValidationError: If the request is unsupported by CHIRPS.
    """
    request = CHIRPSDataSource.source_capabilities().resolve_request(request)

    date = timestep.start
    year = date.year
    month = date.month
    day = date.day
    frequency = request.temporal_frequency
    get_prelim = request.options["get_prelim"]

    if frequency == "d":
        disaggregation = request.qualifiers.get("daily_disaggregation", "sat")
        final = (
            f"{_FTP_ROOT}/daily/final/{disaggregation}/cogs/{year}/"
            f"chirps-v3.0.{disaggregation}.{year:04d}.{month:02d}.{day:02d}.cog"
        )
        candidates: _AssetPlan = ((PublicationState.FINAL, (final,)),)
        if get_prelim and disaggregation == "sat":
            preliminary = (
                f"{_FTP_ROOT}/daily/prelim/sat/{year}/"
                f"chirps-v3.0.sat.{year:04d}.{month:02d}.{day:02d}.tif"
            )
            candidates += ((PublicationState.PRELIMINARY, (preliminary,)),)
        return candidates

    if frequency == "t":
        first_pentad = (min((day - 1) // 10 + 1, 3) * 2) - 1
        pentads = (first_pentad, first_pentad + 1)
        candidates = (
            (
                PublicationState.FINAL,
                tuple(
                    _pentad_url(year, month, pentad, preliminary=False)
                    for pentad in pentads
                ),
            ),
        )
        if get_prelim:
            candidates += (
                (
                    PublicationState.PRELIMINARY,
                    tuple(
                        _pentad_url(year, month, pentad, preliminary=True)
                        for pentad in pentads
                    ),
                ),
            )
        return candidates

    # Monthly frequency (default)
    final = (
        f"{_FTP_ROOT}/monthly/global/cogs/"
        f"chirps-v3.0.{year:04d}.{month:02d}.cog"
    )
    candidates = ((PublicationState.FINAL, (final,)),)
    if get_prelim:
        preliminary = (
            f"{_FTP_ROOT}/prelim/monthly/global/tifs/"
            f"chirps-v3.0.{year:04d}.{month:02d}.tif"
        )
        candidates += ((PublicationState.PRELIMINARY, (preliminary,)),)
    return candidates


def _pentad_url(
    year: int,
    month: int,
    pentad: int,
    *,
    preliminary: bool,
) -> str:
    """Build one final COG or preliminary TIFF pentad URL."""
    directory = "prelim/pentads/global/tifs" if preliminary else "pentads/global/cogs"
    extension = "tif" if preliminary else "cog"
    return (
        f"{_FTP_ROOT}/{directory}/"
        f"chirps-v3.0.{year:04d}.{month:02d}.{pentad}.{extension}"
    )


def _read_asset(
    url: str,
    bounds: BoundingBox,
    *,
    workspace: Path,
    ftp: FTPTransport,
) -> xr.DataArray:
    """Read a remote COG directly or download and read a CHIRPS TIFF."""
    parsed = urlsplit(url)
    if parsed.scheme != "ftp" or parsed.hostname != _FTP_HOST:
        raise DataValidationError(f"invalid CHIRPS asset URL: {url}")

    if parsed.path.endswith(".cog"):
        return open_raster(url, bounds=bounds, source_name="CHIRPS")

    filename = Path(unquote(parsed.path)).name
    if not filename or not parsed.path.endswith(".tif"):
        raise DataValidationError(f"unsupported CHIRPS asset URL: {url}")

    with TemporaryDirectory(dir=workspace, prefix="chirps-") as temporary:
        local_path = Path(temporary) / filename
        ftp.download(unquote(parsed.path), local_path)
        return open_raster(local_path, bounds=bounds, source_name="CHIRPS")


def _retrieve_data(
    ftp: FTPTransport,
    candidate_assets: _AssetPlan,
    bounds: BoundingBox,
    workspace: Path,
) -> tuple[xr.DataArray, PublicationState] | None:
    """Return the first complete CHIRPS candidate group.

    Final COG groups are attempted before preliminary TIFF groups. A missing asset
    rejects its complete group, so a dekad never mixes final and preliminary pentads.
    A complete pentad pair is summed into one dekadal raster.
    """
    for publication_state, urls in candidate_assets:
        rasters: list[xr.DataArray] = []
        try:
            for url in urls:
                rasters.append(
                    _read_asset(
                        url,
                        bounds,
                        workspace=workspace,
                        ftp=ftp,
                    )
                )
        except AssetNotPublished:
            for raster in rasters:
                raster.close()
            continue

        try:
            data = _combine_assets(rasters)
        finally:
            for raster in rasters:
                raster.close()
        return data, publication_state, urls

    return None


def _combine_assets(rasters: list[xr.DataArray]) -> xr.DataArray:
    """Return one loaded raster, summing an aligned pentadal pair when present."""
    if len(rasters) == 1:
        return rasters[0]
    try:
        aligned = xr.align(*rasters, join="exact", copy=False)
    except ValueError as error:
        raise DataValidationError(
            "CHIRPS pentad assets do not share an identical raster grid"
        ) from error
    return xr.concat(aligned, dim="_chirps_asset").sum(
        dim="_chirps_asset",
        skipna=False,
        keep_attrs=True,
    )


# Create a small download request for manual testing.
