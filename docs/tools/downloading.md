# Download data from Python

`DOORDownloader` is the public facade for both standalone retrieval and optional
d3tools-backed persistence. A facade selects one registered `DataSource`, retains
request defaults, and creates a fresh immutable `DownloadRequest` for every operation.
Provider code receives only that request; it does not receive JSON workflow state or a
destination.

No real provider has migrated to this path yet. Until Phase 3 certifies one, the example
below uses an application-defined `DataSource` registered under `MY-SOURCE`. The
source's `fetch()` implementation and static capabilities are omitted for clarity.

```python
from door import DOORDownloader
from door.core import DataSourceRegistry

registry = DataSourceRegistry()
registry.register("MY-SOURCE", lambda: MyDataSource, aliases=("my-source",))

downloader = DOORDownloader(
    source="MY-SOURCE",
    source_registry=registry,
    product="analysis",
    variables=("precipitation",),
    bounds=[-10, 35, 30, 55],
    qualifiers={"version": "v1"},
    options={"timeout": 30},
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

`get_data()` calls the same `fetch()` method and passes its result to
`save_to_d3dataset()`. The persistence function maps item identity to destination tags,
writes each payload, and owns result and payload cleanup. A custom mapper may be passed
as `mapper=` during facade construction. Persistence failures expose their partial
`PersistenceReport`; provider failures remain provider failures.

## Defaults and call overrides

`build_request()` is available when an application needs to inspect the exact provider
request. Product, variables, representation, and bounds supplied for a call replace
their facade defaults. Qualifier and operational-option mappings merge by key, with call
values taking precedence. Inputs are copied, and neither successful nor failed calls
mutate retained defaults.

```python
request = downloader.build_request(
    time_range,
    space_bounds=[0, 40, 20, 50],
    representation={
        "name": "daily",
        "temporal_frequency": "daily",
        "reductions": {"precipitation": "sum"},
    },
    qualifiers={"version": "v2"},
    options={"timeout": 60},
)
```

`DownloadRequest` does not contain a source selector or destination. Source routing is
already complete when the request is built, while source provenance is carried by every
returned item identity.

## Legacy compatibility

Providers not yet migrated resolve to source-specific `LegacyDownloader` subclasses.
Their `_get_data_ts()` retrieval and write loop is unchanged and they do not expose the
new facade `fetch()` contract. `LegacyDownloader` and `DOORDownloader` are unrelated
classes; neither inherits the other's protocol.

`DOORDownloader.from_options()` is the deliberate compatibility router. It returns a
new facade for a registered `DataSource` and a `LegacyDownloader` instance otherwise.
Direct `DOORDownloader(...)` construction never returns or constructs a legacy object.
A provider becomes supported on the composed path only after its Phase 3 migration and
provider-level tests; a legacy registry entry alone is not a support claim.
