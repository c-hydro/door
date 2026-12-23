# Download data from Python

`DOORDownloader` is the public facade for both standalone retrieval and optional
d3tools-backed persistence. A facade selects one registered `DataSource`, retains
request defaults, and creates a fresh immutable `DownloadRequest` for every operation.
Provider code receives only that request; it does not receive JSON workflow state or a
destination.

CHIRPS v3 is the first real provider migrated to this path. It remains experimental
while its support ownership is established, but its source, facade, workflow,
persistence, and live health paths are tested. The example below uses CHIRPS directly.

```python
from door import DOORDownloader
downloader = DOORDownloader(
    source="CHIRPS",
    temporal_frequency="daily",
    bounds=[8, 38.5, 10, 41.5],
    options={"get_prelim": True},
)
```

Construction validates registry routing without creating the adapter, authenticating,
or contacting the provider. The adapter is constructed on first use and then retained
by that facade.

## Fetch without persistence

`fetch()` works without a destination. It returns an open, single-pass
`DownloadResult`; the caller owns its context, items, and cleanup.

```python
with downloader.fetch(time_range) as result:
    for item in result:
        inspect(item.payload, item.identity, item.metadata)
```

Direct callers can observe structured events as they occur by registering before the
result is entered:

```python
result = downloader.fetch(time_range)
result.add_event_observer(lambda event: report_progress(event.code, event.scope))
with result:
    for item in result:
        inspect(item.payload)
```

Registration synchronously replays events already present on a new result. Later
events are retained in `result.events` before observers receive them, in registration
order. The same observer object cannot be registered twice, and registration closes
when result consumption begins. Observer failures propagate, mark the result failed,
and follow the normal result cleanup path. Observer callbacks are synchronous and the
first version provides no thread-safety guarantee.

Expected provider absence is recorded in `result.events` and yields no item. Provider,
authentication, transport, decoding, and validation failures raise their typed errors;
they are not converted to absence.

## Persist through d3tools

Configure a d3tools `Dataset` on the facade or pass one for a single call, then use
`get_data()`:

```python
downloader.set_destination(output_dataset)
returned = downloader.get_data(time_range)
assert returned is None
```

`get_data()` uses the same resolved request and provider result path as `fetch()`, then
passes that result to `save_to_d3dataset()`. The persistence function maps item identity
to destination tags, writes each payload, and owns result and payload cleanup. A custom
mapper may be passed as `mapper=` during facade construction. Persistence failures
expose their partial `PersistenceReport`; provider failures remain provider failures.

Unlike the caller-owned `fetch()` operation, `get_data()` reports operational progress
through the standard `door` logger hierarchy. At the start it logs the complete resolved
request over several lines, making source defaults for product, frequency, variables,
aggregations, qualifiers, and options visible. Credential-like option values and
sensitive URL components are redacted. Each successful destination write is logged as
saved. Per-item messages repeat a variable, aggregation, publication state, or forecast
identity only when that field is needed to distinguish outputs from the request.

Structured progress events are logged at info level as they occur; absence and
provider-warning events are logged at warning level. Each message uses the most
specific timestep, variable, aggregation, and other identity present in its scope.
Debug logging adds sanitized event or failure detail. Provider and persistence
failures are logged with the most specific established identity and still propagate
unchanged. Direct `fetch()` calls remain silent; inspect `result.events` when consuming
results directly, or explicitly register an observer.

`get_last_ts()` performs live source availability discovery before comparing it with
destination completeness. The facade builds a placeholder request containing all
retained defaults, including bounds, and resolves it through the same validation path as
`fetch()`. The source receives that resolved request. CHIRPS returns the latest `Day`,
`Dekad`, or `Month` for its configured stream. True `get_prelim` selects preliminary
availability where that stream exists; false restricts discovery to finalized data.

## Defaults and call overrides

`build_request()` is available when an application needs to inspect the exact provider
request. Product, variables, temporal frequency, and bounds supplied for a call replace
their facade defaults. Aggregation, qualifier, and operational-option
mappings merge by key, with call values taking precedence. Inputs are copied, and
neither successful nor failed calls mutate retained defaults.

An aggregation value may be one method or an ordered sequence. Multiple methods remain
one provider request; the source may reuse a downloaded asset and yields one item with
one concrete aggregation identity for each method:

```python
request = downloader.build_request(
    time_range,
    space_bounds=[0, 40, 20, 50],
    temporal_frequency="daily",
    aggregations={"temperature": ("min", "max", "mean")},
    qualifiers={"version": "v2"},
    options={"timeout": 60},
)
```

`DownloadRequest` does not contain a source selector or destination. Source routing is
already complete when the request is built, while source provenance is carried by every
returned item identity.

## JRA-3Q

JRA is registered on the composed path under source `JRA` and product `jra-3q`. It is
experimental and exposes precipitation and temperature on the fixed 0.375-degree
global grid, with daily, dekadal, and monthly outputs. Precipitation supports `sum`;
temperature supports `mean`, `min`, and `max`. The default output is monthly, with
precipitation sum and temperature mean.

The public NCAR GDEX OPeNDAP endpoint stores one file per month and variable. DOOR opens
that file once, crops and loads the requested region, and derives every requested
timestep and aggregation before closing it. An output is absent when its complete set
of hourly samples is unavailable. Published assets are treated as final.

Direct callers may select `representation="dataset"` to receive one `xarray.Dataset`
per output timestep instead of separate arrays. Precipitation uses the field name
`precipitation`. Because temperature supports several available aggregations, its
fields are always named `temperature_min`, `temperature_max`, or `temperature_mean`,
including when only one method is selected. A combined timestep is yielded only when
all selected components are available. This representation is not supported by
d3tools persistence.

The legacy `options` form can be converted explicitly with
`translate_legacy_configuration()`. Registry routing does not apply this translation
automatically, so applications can inspect and persist the migrated configuration
before constructing the facade:

```python
from door.sources.jra import translate_legacy_configuration

legacy = {
    "product": "JRA-3Q",
    "bounds": [8, 38.5, 10, 41.5],
    "options": {
        "freq": "d",
        "variables": ["precipitation", "temperature"],
        "agg_method": ["sum", ["min", "max", "mean"]],
        "resolution": 0.375,
    },
}
translated = translate_legacy_configuration(legacy)
downloader = DOORDownloader.from_options(
    {
        "source": "JRA",
        **translated,
    }
)
```

Availability discovery reads the THREDDS catalog for each selected variable and uses
the newest complete month common to all selected streams. No credentials are required
for the current public endpoint.

## CDS ERA5 products

The Copernicus Climate Data Store adapter is registered under canonical source `CDS`.
`ERA5` remains a compatibility alias. Its products are `era5`, backed by the
0.25-degree ERA5 single-level dataset, and `era5-land`, backed by the 0.1-degree
ERA5-Land dataset. Both are experimental monitoring products.

The products expose precipitation, 2 m temperature, downward solar radiation, 2 m
relative humidity, combined 10 m wind speed, and the 10 m U and V components. Outputs
may be hourly, daily, dekadal, or monthly. Precipitation is summed; other variables
support mean, minimum, and maximum aggregation. An hourly output contains one native
hourly value and is never interpolated.

Precipitation is returned in `mm`, temperature in `C`, solar radiation as hourly mean
flux in `W m-2`, relative humidity in `%`, and wind in `m s-1`. Precipitation and solar
radiation accumulations are labelled with the hour they describe rather than their
provider interval-end timestamp, keeping midnight values in the preceding day.

```python
from door import DOORDownloader

downloader = DOORDownloader(
    source="CDS",
    product="era5",
    variables=("precipitation", "temperature_2m", "windspeed_10m"),
    bounds=[8, 38.5, 10, 41.5],
    temporal_frequency="daily",
    aggregations={
        "precipitation": "sum",
        "temperature_2m": ("mean", "min", "max"),
        "windspeed_10m": "mean",
    },
)
```

Retrieval uses `cdsapi`, which discovers the CDS URL and key from the user's
`.cdsapirc` file. Credentials are not source options and are not logged. Use
`door.sources.cds.translate_legacy_configuration()` to convert the former long product
names, provider variable names, and positional aggregation options explicitly before
constructing the facade.

## ECMWF Open Data forecasts

ECMWF Open Data is registered under source `ecmwf-opendata` with the default product
`ifs-control`. It retrieves anonymous IFS control forecasts for precipitation,
2 m temperature, downward short-wave radiation, 2 m relative humidity, combined
10 m wind speed, and the 10 m U and V wind components. The request time is an
inclusive range of forecast issue times, not valid times. Supported issues occur
at 00, 06, 12, and 18 UTC.

| Variable | Output |
|---|---|
| `precipitation` | Three-hour interval total in `mm` |
| `temperature_2m` | Instantaneous 2 m temperature in `C` |
| `solar_radiation_downwards` | Three-hour mean downward flux in `W m-2` |
| `relative_humidity_2m` | Derived 2 m relative humidity in `%` |
| `windspeed_10m` | Derived scalar 10 m wind speed in `m s-1` |
| `windspeed_10m_x` | Instantaneous 10 m U component in `m s-1` |
| `windspeed_10m_y` | Instantaneous 10 m V component in `m s-1` |

```python
import datetime as dt

from d3tools.timestepping import TimeRange
from door import DOORDownloader

downloader = DOORDownloader(
    source="ecmwf-opendata",
    product="ifs-control",
    variables=("precipitation", "temperature_2m", "windspeed_10m"),
    bounds=[8, 38.5, 10, 41.5],
    resolution=0.1,
    options={"max_lead_hours": 144},
)
issues = TimeRange(
    dt.datetime(2026, 12, 17, 0),
    dt.datetime(2026, 12, 17, 12),
)

with downloader.fetch(issues) as result:
    for item in result:
        use(item.payload, item.identity)
```

Pass `representation="dataset"` to the downloader or `fetch()` to receive one dataset
per issue with the selected public variables as data-variable names. The default
`separate` representation retains one array per issue and variable. Combined datasets
are supported for direct fetching only, not d3tools persistence.

The source downloads all requested variables for one issue together and then yields
one loaded `xarray.DataArray` per issue and variable. Each array contains every
three-hourly valid time beginning at lead 3. Runs issued at 00 and 12 UTC extend to the
requested maximum of 144 hours; 06 and 18 UTC runs are capped at 90 hours. Arrays use
`time`, `lat`, and `lon` dimensions, ascending coordinates, longitudes from -180 to
180. Precipitation is decumulated to three-hour interval totals in millimetres;
temperature is converted to degrees Celsius; and downward solar radiation is
decumulated to an interval-mean flux in watts per square metre. Relative humidity
is derived from 2 m temperature and dew point, while combined wind speed is
derived from its U and V components. These transformations do not change the
three-hour output cadence.

For precipitation (`tp`) and downward solar radiation (`ssrd`), DOOR uses the
interval bounds encoded in the GRIB messages. It differences fields accumulated
from the forecast start, but uses already accumulated, contiguous intervals
directly. Radiation energy is divided by the interval duration in seconds to
obtain the mean flux. Negative interval values are set to zero only within the
GRIB packing uncertainty: the sum of both messages' packing errors when
differencing, or the individual message's packing error otherwise. Larger
negative values and inconsistent interval bounds raise a validation error.

When `variables` is omitted, the request selects every declared variable. Select
variables explicitly when only a subset is needed.

DOOR tries the ECMWF Open Data mirrors in the order `ecmwf`, `aws`, `google`, then
`azure`. Set `options={"providers": ["aws", "google"]}` to use only those mirrors in
that order. Use a non-empty list or tuple of unique provider names.

Each issue starts with the first configured mirror. The next mirror is tried when an
issue is unpublished, an HTTP or network request fails, or a staged download is
obviously incomplete or fails the GRIB framing check. A local staging, decoding, or
data validation error ends the request. If every selected mirror reports that the
issue is unpublished, the result records an absence event. If the attempts include
a technical failure and none succeeds, DOOR raises `TransportError`. A successful
retrieval records the mirror in the `provider` item metadata and progress event.

Availability discovery applies the same priority order to each UTC issue hour. It
uses the latest issue advertised by the first mirror that finds one for that hour,
then returns the most recent of those candidates.

The Open Data client can remotely select GRIB messages by parameter and step but does
not implement its `area` post-processing keyword. DOOR therefore downloads the selected
global fields and crops them locally. Set `resolution` to `0.1` or `0.25`; omitting it
retains the 0.25-degree default. The 0.1-degree files are substantially larger, though
DOOR still requests only the selected surface parameters and forecast steps.

Direct `fetch()` consumption is the supported ECMWF interface. Forecast persistence
through `get_data()` and d3tools datasets is not supported or covered by this source's
acceptance tests. The inherited convenience methods remain present, but an apparent
successful write is not a persistence guarantee.

## Legacy compatibility

Providers not yet migrated resolve to source-specific `LegacyDownloader` subclasses.
Their `_get_data_ts()` retrieval and write loop is unchanged and they do not expose the
new facade `fetch()` contract. `LegacyDownloader` and `DOORDownloader` are unrelated
classes; neither inherits the other's protocol.

`DOORDownloader.from_options()` is the deliberate compatibility router. It returns a
new facade for a registered `DataSource` and a `LegacyDownloader` instance otherwise.
Direct `DOORDownloader(...)` construction never returns or constructs a legacy object.
A provider becomes supported on the composed path only after migration and
provider-level tests; a legacy registry entry alone is not a support claim. See
[Develop and migrate data sources](source-development.md) for the source-author contract,
test requirements, and stability gate.
