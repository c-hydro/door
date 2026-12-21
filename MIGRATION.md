# DOOR source migration status

This is the current human-readable inventory of built-in DOOR sources. It records
implementation state, declared support status, dependency extra, and live
coverage. The runtime registries and source capabilities remain executable truth; this
file must be updated in the same change that moves a source between registries or
changes its declared status.

## Status definitions

- **Migrated**: implemented as a `DataSource` under `door.sources` and selected through
  the provider-independent registry.
- **Legacy-only**: selected through `door.legacy_sources` and the
  `LegacyDownloader` lifecycle.
- **Experimental**: implemented on the new contract but not accepted as stable support.
- **Stable**: requires named primary and backup ownership, source documentation,
  offline provider and decode tests, and an explicit live-health policy.
- **Retired**: intentionally unavailable and accompanied by migration guidance.

Being discoverable through `door.available_sources()` is not a stability claim.

## Migrated sources

| Source | Contract status | Time model | Extra | Live coverage | Primary evidence |
| --- | --- | --- | --- | --- | --- |
| CHIRPS | Experimental | Monitoring | `raster` | Scheduled health + end-to-end | `src/door/sources/chirps.py`, `tests/workflows/test_chirps_workflow.py`, `tests/live/test_chirps_*` |
| JRA | Experimental | Monitoring | `netcdf` | Scheduled health + end-to-end | `src/door/sources/jra.py`, `tests/workflows/test_jra_workflow.py`, `tests/live/test_jra_*` |
| ECMWF Open Data | Experimental | Forecast | `forecast-grib` | Scheduled health + direct-fetch end-to-end | `src/door/sources/ecmwf_opendata.py`, `tests/workflows/test_ecmwf_opendata_direct.py`, `tests/live/test_ecmwf_opendata_*` |
| CDS (ERA5) | Experimental | Monitoring | `cds` | Credentialed manual health + end-to-end | `src/door/sources/cds.py`, `tests/workflows/test_cds_era5_workflow.py`, `tests/live/test_cds_*` |

No migrated source is stable. Ownership and the complete stable-source acceptance
decision have not been recorded in a machine-readable source registry.

## Legacy-only sources

These keys are registered by `src/door/legacy_sources/registry.py`. Their presence
means compatibility availability, not certification against the new source contract.

| Source | Extra | Current implementation |
| --- | --- | --- |
| CDSE | `cdse` | `door.legacy_sources.cdse.cdse_downloader` |
| CDSE-S3 | `cdse-s3` | `door.legacy_sources.cdse.cdses3_downloader` |
| CHRS | `raster` | `door.legacy_sources.persiann.chrs_downloader` |
| DROPS2 | `drops` | `door.legacy_sources.drops2.drops2_downloader` |
| E-OBS | `netcdf` | `door.legacy_sources.eobs.eobs_downloader` |
| EDOGDO | `raster` | `door.legacy_sources.edogdo.edogdo_downloader` |
| GLOFAS | `cds` | `door.legacy_sources.cds.glofas_downloader` |
| GRACE | `earthdata` | `door.legacy_sources.earthdata.grace_downloader` |
| HSAF | `raster` | `door.legacy_sources.hsaf.hsaf_downloader` |
| ICON | `forecast-grib` | `door.legacy_sources.dwd.icon_downloader` |
| JAXA | `raster` | `door.legacy_sources.jaxa.gsmap_downloader` |
| LSA-SAF | `netcdf` | `door.legacy_sources.lsa_saf.lsasaf_downloader` |
| MERRA2 | `earthdata` | `door.legacy_sources.earthdata.merra2_downloader` |
| MODIS | `earthdata-hdf` | `door.legacy_sources.earthdata.viirsmodis_downloader` |
| NOAA | `netcdf` | `door.legacy_sources.noaa.noaa_downloader` |
| VIIRS | `earthdata-hdf` | `door.legacy_sources.earthdata.viirsmodis_downloader` |

No source in this table should be described as migrated or stable without completing
the migration and acceptance process in `docs/tools/source-development.md`.

## Current migration boundary

The provider-independent core, facade routing, d3tools persistence, and d3tools JSON
workflow seam are implemented. CHIRPS and JRA exercise the monitoring path. ECMWF Open
Data exercises direct forecast retrieval; forecast persistence remains unsupported and
forecast support remains experimental.

For the next source migration:

1. establish provider facts and acceptance criteria before implementation;
2. use `src/door/sources/_new_source_template.py` and the `migrate-door-source` skill;
3. keep provider behavior on one shared Python path for direct and workflow callers;
4. add offline behavioral and complete-path coverage, narrow live health coverage, and
   genuine live end-to-end coverage before calling the source migrated;
5. update this file, registration, optional extras, documentation, ownership, and health
   policy together; and
6. remove the source key from the legacy registry only when the migrated path passes its
   complete release gate.

## Known governance gap

`CODEOWNERS` still refers to the former `door/data_sources` layout and does not express
ownership for current `src/door/sources` or `src/door/legacy_sources` paths. Correcting
ownership and adding machine-readable primary/backup owners remain separate follow-up
work; this document does not infer owners from stale path rules.
