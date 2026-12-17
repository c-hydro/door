# DOOR

DOOR provides provider adapters for discovering, retrieving, and normalising
environmental data. Its Python API uses the public time, spatial, and dataset concepts
from [D3tools](https://github.com/c-hydro/d3tools), while provider access remains
independent of D3tools workflow execution.

The 3.0 line is currently an alpha replacement for the legacy script collection. The
provider-independent contracts in `door.core` are implemented and tested, but legacy
provider classes are not automatically considered stable or supported.

Maintainers should start with [the architecture map](ARCHITECTURE.md) and
[source migration status](MIGRATION.md). Historical restructuring reviews and phase
notes are retained as evidence, not as current work instructions.

## Installation

Install the provider-independent package with:

```bash
python -m pip install cima-door
```

Provider dependencies are optional. Install only the groups needed by an application,
for example:

```bash
python -m pip install "cima-door[cds]"
python -m pip install "cima-door[earthdata-hdf]"
python -m pip install "cima-door[cdse-s3]"
```

Available groups are `raster`, `netcdf`, `cds`, `earthdata`, `earthdata-hdf`, `cdse`,
`cdse-s3`, `drops`, `forecast-grib`, and `sftp`. The `all` group installs every Python
dependency, but it cannot provide external tools such as GDAL or CDO.

For development from adjacent checkouts:

```bash
python -m pip install -e ../d3tools
python -m pip install -e ".[test,all]"
```

## Core API

The stable design boundary is exposed from `door.core`:

```python
from door.core import DownloadRequest

request = DownloadRequest(
    product="daily",
    time=time_range,
    bounds=bounds,
    variables=("precipitation",),
)

with adapter.fetch(request) as result:
    for item in result:
        use(item.payload)
```

Concrete providers are loaded only when selected through the downloader factory or
imported explicitly. If an optional dependency is missing, DOOR reports the extra that
provides it instead of failing during `import door`.

See [Python downloading](docs/tools/downloading.md) for facade construction, standalone
streaming, and persistence. See
[d3tools workflow downloads](docs/workflow_orchestration/downloads.md) for the existing
JSON section shape. Maintainers should use
[Develop and migrate data sources](docs/tools/source-development.md) for the source
extension contract and required test gates.

## Status and compatibility

`DOORDownloader` is the composition facade for the request/result contract in
`door.core`. Existing provider class imports remain available through the separate
`LegacyDownloader` compatibility lifecycle while sources are migrated. Forecast support
remains experimental until the dual-time provider and persistence contracts are
completed.

DOOR requires Python 3.12 or newer and D3tools 3.x. It is licensed under the EUPL 1.2.
