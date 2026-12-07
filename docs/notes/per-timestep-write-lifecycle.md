# Per-timestep write lifecycle

Status: implemented during architecture stabilisation.

## Decision

A source adapter may return multiple data items for one source timestep. Each item is
handled independently by the shared downloader:

- item tags are copied before destination-only values are removed;
- an optional `timestep` tag overrides the destination timestep for that item only;
- later items without an override still use the original source timestep;
- every data object is closed after its destination write attempt, including failed
  writes;
- `None`, an empty collection, and an empty iterator all produce the same missing-data
  warning and no destination write.

The source-owned tag mapping remains unchanged. This matters when generators retain or
reuse metadata and prevents the result of one item from altering subsequent items.

Destination write exceptions continue to propagate after the payload is closed. They are
not converted into missing data because a persistence failure is operationally distinct
from an unavailable source item.

## Documentation follow-up

When the complete documentation is assembled, incorporate this contract into:

- provider implementation guidance for `_get_data_ts()`;
- the base downloader lifecycle description;
- destination and error-handling guidance;
- the mkdocstrings reference for the base downloader.
