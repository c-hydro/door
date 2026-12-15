# CHIRPS transition handoff

Date: 2026-12-15

Status: working handoff for the next implementation session. The provisional CHIRPS
source is intentionally uncommitted.

## Repository checkpoint

The structural separation was committed as:

```text
fdde4c1 Separate core facade from legacy sources
```

The important preceding commits are:

```text
078a2c9 Enhance DataSourceRegistry with configuration translation support and add tests for lazy translation
207069e Update core download contract and add source fetch lifecycle plan documentation
c33b3f7 Require bounds in DownloadRequest and update related tests for spatial extent validation
305fa19 Add OptionCapability for operational options and enhance validation in SourceCapabilities
53abbbb Remove support for spatial subsetting in capabilities and related tests
```

After `fdde4c1`:

- `door.core.downloader` owns the new `DOORDownloader` facade;
- `door.base_downloaders` contains only the legacy hierarchy and compatibility helpers;
- unmigrated providers live under `door.legacy_sources`;
- migrated providers will live under `door.sources`; and
- the package root still exports `DOORDownloader`, `Downloader`, and
  `LegacyDownloader`.

The expected working-tree changes are deliberately limited to the CHIRPS transition:

```text
 M src/door/__init__.py
 M tests/sources/test_chirps_capabilities.py
 M tests/test_facade_construction.py
?? src/door/sources/
```

Do not discard `src/door/sources/`; it contains the provisional working CHIRPS
implementation and lazy migrated-source registration.

The complete suite passed in this working state:

```text
564 passed
```

Targeted Ruff checks and `git diff --check` also passed.

## Settled product decisions

### CHIRPS public selection

CHIRPS v3 is one source with one variable:

```json
{
  "source": "CHIRPS",
  "variables": ["precipitation"],
  "temporal_frequency": "dekadal",
  "options": {
    "get_prelim": true
  }
}
```

Supported output frequencies are:

- `daily`;
- `dekadal`; and
- `monthly`.

Direct pentadal output has been removed. Provider pentads remain internal inputs used
to build dekadal totals.

The only user-selectable variable is `precipitation`. Its temporal operation is fixed
by the product and is not exposed as a selectable aggregation. Users requesting a mean
must derive it outside DOOR.

Daily data may use the `daily_disaggregation` qualifier with values `sat` or `rnl`.
Omission resolves to `sat` for compatibility. The qualifier is invalid for dekadal and
monthly output.

`get_prelim` remains the public option name for compatibility. It is declared by
`OptionCapability`, accepts only booleans, and defaults to `True`.

Every `DownloadRequest` requires spatial bounds as a core invariant. Bounds are not a
CHIRPS-specific validation rule.

### Provider assets

Final products use remote UCSB FTP COGs:

- daily `sat` and `rnl`: one daily COG;
- dekadal: two pentadal COGs, summed atomically; and
- monthly: one monthly COG.

Preliminary products are TIFFs rather than COGs:

- daily preliminary exists only for `sat`;
- dekadal preliminary uses a complete pair of preliminary pentad TIFFs; and
- monthly preliminary uses one preliminary monthly TIFF.

Candidate groups are atomic. A dekad must never combine one final pentad with one
preliminary pentad. Try the complete final pair first, then the complete preliminary
pair when `get_prelim` is enabled.

A bounded live test against the UCSB FTP endpoint successfully read a 5 by 5 window
from a final daily COG using GDAL/rioxarray. A complete live
`CHIRPSDataSource.fetch()` smoke test yielded one final daily item with no events and
the canonical `daily_disaggregation: sat` qualifier.

### Absence and failure

If no complete candidate group is published, emit one `AbsenceEvent` with reason
`AbsenceReason.NOT_PUBLISHED` for the requested output timestep.

Do not convert these failures into absence:

- provider connectivity or timeout failures;
- authentication or authorisation failures;
- decoding failures;
- malformed or misaligned raster content; or
- programming defects.

Those conditions must continue raising typed provider/content exceptions.

## Settled lifecycle decisions

The detailed approved design is in
[Source fetch and temporary-resource lifecycle plan](source-fetch-lifecycle-plan.md).
The key points are:

1. `DownloadRequest` normalises temporal frequency through d3tools and exposes aligned
   output periods as `request.timesteps`.
2. Source authors should not construct `DownloadResult` around a callback.
3. The core constructs identities, items, and the result; each source owns payload and
   timestep iteration.
4. Output timestep cardinality and provider retrieval cardinality are different.
5. Temporary storage has item, retrieval-group, and request lifetimes.
6. The shortest sufficient lifetime is the default.
7. Request-wide staging must not retain every intermediate asset from a long request.
8. A yielded payload must be loaded/detached before its scoped workspace disappears,
   unless the item explicitly owns the backing resource.

Examples:

- a daily non-COG source downloads, crops, loads, and deletes one global daily file
  before proceeding to the next day;
- an annual NetCDF source downloads one annual file, produces every requested output
  for that year, deletes it, and then proceeds to the next year; and
- a forecast-run source may keep one run file for all lead-time outputs in that run.

## Provisional code that should not become the final pattern

`src/door/sources/chirps.py` currently proves the provider behavior, but deliberately
precedes the agreed source-authoring refactor. In particular:

- the provisional source contract still needs reconciliation with the final
  `_fetch_data(request, context)` hook;
- `_iter_timesteps()` duplicates behavior already available in d3tools;
- common `MonitoringIdentity` and `MonitoringDataItem` construction lives in CHIRPS;
- the request-wide `DownloadContext` does not yet expose scoped temporary workspaces;
- final COGs are read correctly by remote window, but preliminary non-COG TIFF behavior
  has not yet been converted to explicit item-scoped download/crop/load/delete; and
- CHIRPS does not yet implement live `get_last_published_ts()` discovery.

Keep the tested asset paths, fallback semantics, bounded COG reader, raster combination,
absence semantics, and legacy translator. Refactor the orchestration around them rather
than rewriting the proven provider behavior from scratch.

## Recommended implementation sequence

### Step 1: Re-read the current contracts and preserve the checkpoint

Before editing:

1. read `docs/notes/source-fetch-lifecycle-plan.md`;
2. inspect `door.core.source`, `door.core.result`, `door.core.items`, and
   `door.core.persistence`;
3. inspect the uncommitted CHIRPS source and its tests;
4. confirm the working tree contains only the expected CHIRPS changes; and
5. rerun the focused core/source tests before refactoring.

Do not stage or commit the provisional CHIRPS source until the common monitoring
lifecycle is in place and reviewed.

### Step 2: Test the settled source-owned lifecycle

Add synthetic tests expressing behavior rather than committing prematurely to several
new classes. Cover at least:

- a simple monitoring source whose provider unit equals one output timestep;
- a source where one annual provider unit produces twelve monthly outputs;
- no repeated annual download within one year;
- deletion of an item-scoped file before the next daily file accumulates;
- deletion of a year-scoped file before the next year begins;
- cleanup after provider exceptions;
- cleanup after early result closure;
- expected absence events mixed with successful items; and
- payload validity for the documented item/result lifetime.

These tests should exercise ordinary generators and shared utilities. Avoid introducing
a hierarchy of monitoring, planner, batch, payload, and resource classes without a
concrete source that requires each abstraction.

### Step 3: Simplify the `DataSource` extension point

The settled source-author experience is that the core hides `DownloadResult`
construction while every source owns its complete lazy payload stream:

```python
class DataSource:
    def fetch(self, request):
        capabilities = self.source_capabilities()
        request = capabilities.resolve_request(request)
        request = self._resolve_request(request)
        capabilities.validate_request(request)
        return DownloadResult(lambda context: self._build_items(request, context))

    def _resolve_request(self, request):
        return request

    def _fetch_data(self, request, context):
        yield payload, attributes
```

The lambda, identity, and item construction remain internal core details. Sources own
timestep generation, provider grouping, transport lifetime, and absence events. They
yield a payload plus item-specific identity overrides and metadata, and reuse public
d3tools timestep generation and shared DOOR utilities.

### Step 4: Add explicit scoped staging

Retain the result-owned root for final safety cleanup, but add an API resembling:

```python
context.request_workspace

with context.temporary_workspace() as workspace:
    ...
```

Required behavior:

- each child scope is beneath the result-owned root;
- exiting the scope removes it immediately;
- result closure remains the final cleanup backstop;
- provider and decoding exceptions still remove active scopes; and
- callers cannot use a scope after closure.

Do not assume all intermediates belong in `request_workspace`. It is reserved for
state genuinely shared across the full request.

### Step 5: Establish source-owned retrieval-group iteration

Use d3tools to obtain aligned output timesteps. Then let a source choose provider
grouping without reimplementing calendar alignment.

Start with the least abstract interface that satisfies the synthetic tests. Reasonable
options to test include:

- a default per-timestep monitoring hook plus an overridable grouped hook; or
- a source hook that groups already-aligned timesteps by provider retrieval key.

The common layer owns result construction, event collection, and cleanup backstops. A
source generator must be able to acquire one annual/monthly/run asset, yield all derived
outputs, and release the group before advancing. CHIRPS should keep one lazy FTP
transport open across its generator; JRA should open each monthly provider unit once.

### Step 6: Refactor CHIRPS onto the common lifecycle

Once the common hooks are stable:

1. implement `_fetch_data(request, context)` by iterating `request.timesteps`;
2. remove CHIRPS-owned `DownloadResult` construction;
3. yield payloads with `valid_time` and `publication_state` attributes and let the core
   construct monitoring identities and items;
4. retain source-specific request validation for the daily qualifier condition;
5. retain final/preliminary asset planning and atomic dekadal pairs;
6. keep final COG reading as bounded remote access;
7. implement preliminary TIFF fallback with item-scoped staging, explicit crop/load,
   and deletion before the next timestep; and
8. keep structured absence output and typed operational failures.

The resulting CHIRPS class should read approximately as:

```python
class CHIRPSDataSource(DataSource):
    capabilities = ...

    def _fetch_data(self, request, context):
        with FTPTransport(_FTP_HOST) as ftp:
            for timestep in request.timesteps:
                retrieved = self._retrieve_assets(
                    self._plan_assets(request, timestep),
                    request.bounds,
                    context,
                    ftp,
                )
                yield data, {
                    "valid_time": timestep,
                    "publication_state": publication_state,
                }
```

The exact private retrieval methods remain source-local implementation choices.

### Step 7: Complete registration and compatibility

The uncommitted `door.sources` package currently provides lazy CHIRPS registration and
a source-owned configuration translator. Preserve these behaviors:

- new CHIRPS configuration routes to the migrated facade;
- `CHIRPSv3-daily`, `CHIRPSv3-dekads`, and `CHIRPSv3-monthly` translate with an
  actionable `FutureWarning` containing the replacement configuration;
- `get_prelim` is retained unchanged;
- CHIRPS v2 product names fail explicitly because v2 support is dropped; and
- importing `door` does not eagerly import rioxarray or contact the provider.

Review whether registration side effects in `door.__init__` remain the clearest lazy
registration mechanism after the core lifecycle refactor. Preserve import safety even
if the registration location changes.

### Step 8: Add availability discovery only after retrieval stabilizes

Implement `CHIRPSDataSource.get_last_published_ts()` as an explicit live operation.
It should respect the selected/default temporal frequency and provider publication
behavior without adding import-time or constructor-time I/O.

This step is not required to validate basic fetching, but it is required before CHIRPS
fully supports facade completeness operations.

### Step 9: Validate and commit in reviewable slices

Suggested commits:

1. **Simplify source lifecycle** — core identity/item/result construction,
   source-owned payload iteration, and synthetic source tests.
2. **Add scoped provider staging** — item/group/request resource lifetimes and cleanup
   tests.
3. **Migrate CHIRPS v3** — source capabilities, COG/TIFF retrieval, absence events,
   compatibility translation, registration, and provider tests.
4. **Add CHIRPS availability discovery** — if kept separate for easier review.

Before every commit:

```bash
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest <focused tests> -q
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m ruff check <changed files>
git diff --check
```

Before declaring the transition complete:

```bash
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q
```

Run a bounded live smoke test only after mocked tests pass. Live tests must remain
optional and must not become part of the normal test suite.

## Questions to resolve next session

1. Does scoped staging need item-owned cleanup immediately, or is eager `load()` enough
   for the first migrated sources?
2. Should a provider-confirmed missing asset be detected through an explicit existence
   check, raster-open error classification, or a shared FTP utility?
3. Should CHIRPS preliminary TIFFs be downloaded through a hardened shared FTP client
   before cropping, rather than relying on GDAL remote behavior for non-COGs?
4. Where should migrated-source registration live so it remains lazy and does not make
   `door.core` depend on optional raster libraries?

## Definition of done for the CHIRPS transition

CHIRPS is complete when:

- the source class is short enough that its provider behavior is readable linearly;
- source code does not construct `DownloadResult` or privately implement calendar
  alignment;
- only daily, dekadal, and monthly outputs are advertised;
- bounds are always required and honored;
- final COG reads retrieve only the requested window;
- preliminary TIFF intermediates have bounded item lifetime;
- dekads use complete final or complete preliminary pentad pairs;
- missing publication produces a documented absence event;
- transport/content failures remain typed exceptions;
- legacy v3 configuration translates with an actionable warning;
- v2 configuration is rejected;
- lazy registration and optional dependency isolation are preserved;
- direct facade and d3tools workflow paths use the same implementation;
- focused, full, lint, and whitespace checks pass; and
- the final live bounded smoke test succeeds without being required by CI.
