# Configure downloads in a d3tools workflow

d3tools continues passing the complete door section mapping to
`DOORDownloader.from_options()` and executing it through `get_data(time_range)`. The
new-contract facade uses the same provider `fetch()` implementation as standalone
Python and adds persistence through the configured d3tools dataset.

```json
{
  "source": "CHIRPS",
  "bounds": [8, 38.5, 10, 41.5],
  "temporal_frequency": "daily",
  "options": {"get_prelim": true},
  "destination": {
    "path": "/data/chirps/%Y",
    "filename": "chirps_%Y%m%d.tif"
  }
}
```

The fields have distinct ownership:

- `source` selects the registered adapter and never enters `DownloadRequest`;
- `product`, `variables`, `bounds`, `temporal_frequency`, `aggregations`, `qualifiers`,
  and `options` become immutable request defaults;
- `destination` remains facade/workflow state and is never passed to provider code.

The workflow call retains the existing `None` return convention. Absence-only results
make no writes. Provider failures stop execution as typed provider errors, while
persistence failures include a partial report. Result items and temporary staging remain
open only while the persistence function consumes the single-pass result.

CHIRPS is routed through the migrated registry. When `variables` is omitted, the facade
selects all variables declared by the product, which currently means `precipitation`.
Existing unmigrated provider sections are routed by `DOORDownloader.from_options()` to
source-specific `LegacyDownloader` instances and continue using their legacy subclass
lifecycle. Translation from old CHIRPS product-based configurations is not implemented;
use the current shape shown in `workflow_examples/option_files/chirps3_example.json`.
See [Download data from Python](../tools/downloading.md) for the facade merge rules and
standalone result lifecycle.
