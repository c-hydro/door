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

```python
request = downloader.build_request(
    time_range,
    space_bounds=[0, 40, 20, 50],
    temporal_frequency="daily",
    aggregations={"precipitation": "sum"},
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
A provider becomes supported on the composed path only after migration and
provider-level tests; a legacy registry entry alone is not a support claim. See
[Develop and migrate data sources](source-development.md) for the source-author contract,
test requirements, and stability gate.
