# Configure downloads in a d3tools workflow

d3tools continues passing the complete door section mapping to
`DOORDownloader.from_options()` and executing it through `get_data(time_range)`. The
new-contract facade uses the same provider `fetch()` implementation as standalone
Python and adds persistence through the configured d3tools dataset.

```json
{
  "source": "MY-SOURCE",
  "product": "analysis",
  "variables": ["precipitation"],
  "bounds": [-10, 35, 30, 55],
  "representation": {
    "name": "daily",
    "temporal_frequency": "daily",
    "reductions": {"precipitation": "sum"}
  },
  "qualifiers": {"version": "v1"},
  "options": {"timeout": 30},
  "destination": {
    "path": "/data/precipitation",
    "filename": "precipitation_{datetime}.tif"
  }
}
```

The fields have distinct ownership:

- `source` selects the registered adapter and never enters `DownloadRequest`;
- `product`, `variables`, `bounds`, `representation`, `qualifiers`, and `options`
  become immutable request defaults;
- `destination` remains facade/workflow state and is never passed to provider code.

The workflow call retains the existing `None` return convention. Absence-only results
make no writes. Provider failures stop execution as typed provider errors, while
persistence failures include a partial report. Result items and temporary staging remain
open only while the persistence function consumes the single-pass result.

`MY-SOURCE` is illustrative: Phase 2 proves the workflow boundary with a synthetic
source, but no real provider is documented as migrated before Phase 3 tests establish
that status. Existing provider sections are routed by `DOORDownloader.from_options()`
to source-specific `LegacyDownloader` instances and continue using their legacy
subclass lifecycle.
See [Download data from Python](../tools/downloading.md) for the facade merge rules and
standalone result lifecycle.
