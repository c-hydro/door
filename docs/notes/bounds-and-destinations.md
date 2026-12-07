# Bounds and destination configuration

The base downloader accepts d3tools objects directly so callers can prepare shared
workflow state once and reuse it across downloaders.

`set_bounds()` accepts:

- `None`, which retains any bounds already configured on the downloader;
- an existing `d3tools.spatial.BoundingBox`, retained by identity;
- a four-value list or tuple in left, bottom, right, top order;
- a raster path passed to `BoundingBox.from_file()`; or
- a d3tools `Dataset` passed to `BoundingBox.from_dataset()`.

Malformed coordinate sequences and dataset conversion failures raise `ValueError`.
Unsupported input types raise `TypeError`. Dataset conversion errors retain the
original exception as their cause so provider or storage failures remain diagnosable.

`set_destination()` accepts:

- `None`, which retains any destination already configured on the downloader;
- an existing d3tools `Dataset`, retained by identity;
- a path string, split into `path` and `filename` dataset options; or
- any mapping accepted by `Dataset.from_options()`.

Destination mappings are copied before they are passed to d3tools. Configuration
normalisation therefore cannot mutate a caller-owned mapping. Unsupported input types
raise `TypeError` rather than being stored and failing later during a download.
