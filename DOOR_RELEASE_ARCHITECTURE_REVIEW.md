# DOOR repository, architecture, and release-readiness review

Date: 2026-12-07

## Executive conclusion

DOOR has a valuable core idea and a substantial amount of useful source-specific
knowledge, but the current 2.x development line is not ready for a stable release.
The main problem is not missing features. It is that the package does not yet have
one explicit, tested contract separating:

1. source access and download;
2. decoding and normalisation;
3. persistence;
4. d3tools workflow integration; and
5. the two time axes required by forecasts.

The recommended direction is to make the Python API the core DOOR product while
deliberately depending on d3tools for the shared concepts it was created to provide:
timesteps, time ranges, spatial bounds and operations, datasets, and file I/O. DOOR
should remain independent of d3tools' workflow execution machinery at the source-logic
level, not independent of d3tools itself. Monitoring/reanalysis and forecast products
should share transport, validation, error, and result concepts, but should not be forced
through the same one-dimensional time abstraction.

Before a stable release, I would prioritise a smaller, explicitly supported set of
monitoring/reanalysis downloaders, a stable return/result contract, packaging and CI,
and a tested d3tools 3.x workflow-facing layer. Forecast support should initially be labelled
experimental and use an explicit issue-run representation. Full forecast integration
should wait for a dual-time model in d3tools.

The existing `feature/workflow-downloaders` branch contains useful prototypes,
especially `ForecastDownloader`, forecast processing helpers, typed operational
exceptions, and source rewrites. It should be mined selectively, not merged wholesale:
it adds roughly 6,600 lines, has no new tests beyond the existing seven factory tests,
and still inherits several packaging and import problems.

The `architecture_restructure` branch now provides a deliberately stabilised base, an
implemented provider-independent core contract, and the completed Phase 1C release
foundation. The next implementation step is to prove the contract with one simple
monitoring provider, not to repair every source in parallel.

## Current status after Phase 1C

The following pre-architecture work is complete on `architecture_restructure`:

- downloader defaults and caller-supplied option mappings no longer leak mutable state;
- runtime time ranges reject empty, string, and non-datetime sequences explicitly;
- per-item tags and timestep overrides no longer leak between writes or mutate source
  mappings, and payloads close after failed writes;
- existing d3tools `BoundingBox` and `Dataset` objects are retained, supported
  configuration forms are validated, and caller mappings are copied;
- product and variable catalogue metadata is copied into instance state, with invalid
  selections rejected before existing valid state is changed;
- temporary-directory ownership and cleanup are deterministic in shared and
  per-timestep modes, including when processing raises;
- destination completeness cannot be falsely restored by a later variable/tile after a
  required output case is missing;
- the IMERG module no longer runs a private historical filesystem scan during import;
- the live ICON `breakpoint()` was removed and a package-wide regression test rejects
  runtime debugger calls; and
- the VIIRS/MODIS optional-GDAL annotation no longer contains an undefined name or force
  an import-time GDAL dependency.

The provider-independent `door.core` package now implements requests, delivery
representations, monitoring and forecast item identity, streaming results, structured
events, typed errors, static source capabilities, the `DataSource` boundary, d3tools
persistence, and request-based `get_data()` composition. Synthetic adapters prove both
monitoring and forecast identity without provider access. Real sources and the existing
JSON workflow schema have not yet been migrated.

Phase 1C adds lazy registration and dependency extras, side-effect-free shared client
construction, canonical safe acquisition utilities under `door.utils`, compatibility
exports under `door.transport`, bounded provider HTTP operations, release-aligned CI and
trusted-publishing workflows, and local distribution verification. The active suite now
has **517 passing tests**. The CI-scoped Ruff check and `git diff --check` pass. A built
3.0.0a0 wheel imports in a clean Python 3.12 environment without loading provider
modules, and the `drops` and `pyhdf` extras resolve. This is a release-safe foundation,
not evidence that registered sources are stable.

## Scope and evidence

This review examined:

- the checked-out `patch` branch at `81cacd6`;
- `dev` at `0b3885a` and stale `main_new` at `286693e`;
- legacy `origin/main` at `4a89eb0`;
- `feature/workflow-downloaders` at `af51190`;
- the d3tools 3.0.0 source and its abandoned `IssueTimeMixin` prototype branch;
- all tracked Python modules, workflow examples, tests, packaging metadata, and CI;
- ignored/deprecated material only to determine whether it represents release code.

No live data-provider integration tests were run. Those require credentials, can incur
provider costs, and would mutate remote/local operational state. Findings about actual
provider availability therefore remain code-level findings until contract tests and
credentialed smoke tests are added.

Checks performed during the initial review against the former `patch` checkout:

- `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q`:
  **7 passed**;
- Ruff: **98 findings**, including a genuine undefined `gdal` reference; many other
  findings are import/export hygiene rather than functional defects;
- all 20 JSON examples parse when workflow object creation is disabled;
- the package registers 20 downloader source names on import;
- current implementation size: about 5,348 Python lines; active tests: 114 lines;
- `git diff --check`: **passed** after adding this review.

Those figures are retained as the initial baseline. The current stabilization results
are recorded in the preceding section; they supersede the original seven-test figure
but do not supersede the provider and packaging findings that have not yet been tested.

The environment reports installed d3tools metadata as 2.4.0 because it is an editable
installation with stale distribution metadata, while the checked-out d3tools source is
tagged 3.0.0. DOOR's declared constraint `d3tools>=2.3.0,<3.0.0` would reject the real
3.0.0 distribution during a clean installation.

## Repository and branch state

### The histories are separate products

`origin/main` and the replacement-history development line have no Git merge base.
Their symmetric history counts are 95 legacy-only commits and 421 new-line-only
commits. This is not a conventional `main`/feature relationship.

- `origin/main` remains the legacy script collection and is the remote default branch.
- `main_new` is no longer the tip of active development; it is 168 commits behind
  local `dev` (with four commits on its side of the comparison).
- `dev` is the integration branch for the packaged 2.x rewrite.
- `architecture_restructure` is the current contract-redesign branch, based on the
  replacement history after the initial `patch` review.
- `feature/workflow-downloaders` diverges from the active line with a large forecast
  and generic-raster prototype.

This topology makes “merge `main_new` into `main`” the wrong operation. A stable
cutover should instead be an explicit product/governance decision:

1. tag the final legacy state;
2. preserve it as `legacy/1.x` (and optionally a protected maintenance branch);
3. choose a release commit from the new history;
4. change the repository default branch to that history;
5. publish a migration notice and compatibility table;
6. keep legacy fixes isolated rather than merging unrelated histories.

Whether the replacement release should be called DOOR 2.4 or DOOR 3.0 depends on the
compatibility promise. If legacy script users are considered users of the same public
API, the replacement is semantically a major release.

### Working tree and ignored material

The checkout already contained a user modification to
`workflow_examples/option_files/viirs_example.json`. It was not touched.

Several ignored source directories contain only `__pycache__` files, not usable source:
`acmad_heatwave`, `cmc`, `fanfar`, `gfs`, and `glofas_forecast`. Their Python source is
present on `feature/workflow-downloaders`, not in the current release tree. `_old_tests`
contains one ignored old test file; `deprecated` contains a few ignored helpers. None of
these ignored files would be included in a clean clone or wheel and none should count as
release functionality.

## What is good and worth preserving

- The package has already moved from copied scripts toward source classes and a factory.
- `DOORDownloader.from_options()` is a workable d3tools construction hook.
- Source-specific metadata (`available_products`, variables, frequencies, nodata,
  scaling) is moving toward declarative definitions.
- Generating `(data, tags)` pairs maps naturally to d3tools destinations.
- Temporary staging is mostly centralised.
- Many observation/reanalysis adapters already return xarray objects rather than only
  writing bespoke files.
- CDSE and CDSE-S3 contain meaningful operational work for tiling, consolidation,
  mosaicking, and multiple product dimensions.
- The feature branch improves error vocabulary, bounded retries, atomic raster output,
  forecast coordinate normalisation, and issue-time scheduling.
- Legacy `main` remains valuable as a behavioural reference for products not yet
  migrated, especially IMERG, GSMaP, CMC, GFS, GEFS, SMAP, and SCaMPR.

These are strong foundations. The recommendation is a controlled consolidation, not a
rewrite of every source from zero.

## Current public surface and product inventory

Importing `door` eagerly imports most source modules and registers these source keys:

`CDSE`, `CDSE-S3`, `CHIRPS`, `CHRS`, `DROPS2`, `E-OBS`, `EDOGDO`, `ERA5`, `GLOFAS`,
`GRACE`, `HSAF`, `ICON`, `JAXA`, `JRA`, `LSA-SAF`, `MERRA2`, `MODIS`, `NOAA`, `VIIRS`,
and `ecmwf-opendata`.

That registry should not be interpreted as a supported-products list:

- active tests now cover the downloader factory and shared option, time, bounds,
  destination, write-lifecycle, temporary-directory, catalogue-selection, output-
  completeness, import-safety, and debugger-safety behaviour;
- no source has an active mocked download/decode/write contract test;
- `ICON` no longer contains a live `breakpoint()`, but it still bypasses the base write
  contract and retains unsafe/external-tool processing that has not been certified;
- `JAXA`/GSMaP calls `FTPDownloader.__init__` with incompatible arguments and cannot be
  instantiated as written;
- `IMERGDownloader` exists but has no `source` and is not imported into the registry; its
  module-level private filesystem scan has been removed, but the adapter remains
  incomplete and experimental;
- the CLMS workflow example names a source removed from the registry;
- MODIS/VIIRS no longer has the undefined optional-GDAL annotation, but it still requires
  GDAL at execution time and GDAL is not represented or isolated in package metadata;
- the current forecast implementations do not share the normal downloader contract.

Legacy `origin/main` advertises additional observations (IMERG, SMAP, SCaMPR), forecasts
(CMC/GDPS, GFS, GEFS), and variants of existing products. The current packaged line
therefore does not yet supersede the legacy product inventory.

The feature branch adds/reworks CMC, GFS, GloFAS forecast, ICON, ECMWF forecast, IMERG,
GSMaP, ACMAD heatwave, and FANFAR. Those implementations need to enter through normal
review and source-level contract tests, not through a single 6,600-line merge.

## Release blockers

### P0: packaging and installation are not reproducible

1. `pyproject.toml` declares `readme = "README.md"`, but `README.md` is absent.
2. The project version is `2.4.0` while tags on the integration line are pre-releases
   such as `v2.4.0-alpha.5`. Version/tag policy is inconsistent.
3. d3tools is constrained below 3.0 even though 3.0 is the desired integration target.
4. Base import eagerly imports every source, so every source dependency becomes a base
   dependency in practice.
5. `boto3`/`botocore` are imported by CDSE-S3 but are not declared by DOOR.
6. `pandas` is declared only in the `drops` extra but is imported eagerly during
   `import door`.
7. GDAL is required at runtime for MODIS/VIIRS but is neither a reliable PyPI dependency
   nor isolated behind a source extra.
8. Heavy source-specific dependencies (`pyhdf`, `h5py`, `cfgrib`, eccodes, CDS API,
   ECMWF API, paramiko, Dask) are all mandatory.
9. The generic distribution name `door` should be checked against the intended package
   index name before publication.
10. There is no build/wheel installation test in a clean environment.

Required outcome: a minimal importable core plus named extras such as `cds`, `earthdata`,
`cdse-s3`, `drops`, `forecast-grib`, and `all`; a clean-wheel CI job; and a tested
dependency matrix. Missing optional dependencies should fail when a source is selected,
with an actionable message, not when `door` is imported.

### P0: the base contract is underspecified and internally inconsistent

The stabilization work resolved several concrete defects in `base_downloaders.py`:

- `_get_data_ts` now declares the three arguments used by the base loop;
- empty timestep results no longer reach `timesteps[0]`;
- string, empty, and mixed-type time sequences are rejected;
- option, product, and variable metadata is isolated from class and caller state;
- invalid products and variables fail before partially changing instance state;
- yielded tags are copied and item-local timestep overrides do not leak; and
- bounds, destinations, temporary storage, payload closure, and output completeness now
  have focused tests.

The architectural inconsistencies that remain are:

- `ICON` and `IMERG` retain bespoke `get_data` paths and incompatible source method
  signatures;
- unknown options are still warned and ignored rather than governed by a final schema
  policy;
- download methods mix `None`, booleans, generators, lists, and exceptions for outcomes;
- “missing remotely”, “temporary provider failure”, “bad credentials”, “invalid data”,
  and “programming error” are frequently collapsed into the same result;
- source constructors sometimes perform authentication and live network connections,
  which makes configuration parsing and workflow construction have side effects.

Required outcome: one documented provider contract that is independent of d3tools'
workflow execution machinery, while deliberately reusing d3tools public time, spatial,
dataset, and file-I/O tools. It is not a goal for DOOR to be dependency-free from
d3tools. A useful working shape is:

```python
request = DownloadRequest(time=..., bounds=..., variables=..., product=...)
result = downloader.fetch(request)
# result contains zero or more DataItems plus structured events/status
```

Each `DataItem` should carry data, valid time, optional issue time/lead/member, variable,
tile, preliminary/final status, source provenance, and quality metadata. Fetching should
not decide how the item is persisted.

### P0: source and contract coverage remains insufficient

The active suite has grown from seven factory tests to 117 tests. It now exercises the
shared stabilization behaviour listed above, but it still does not test:

- registry completeness/lazy imports;
- missing-data policy;
- HTTP/FTP/API retries and timeouts;
- credential lookup;
- decode, crop, scale, nodata, aggregation, or forecast decumulation;
- end-to-end d3tools persistence rather than isolated write lifecycle behaviour;
- example configuration construction;
- provider download/decode behaviour for any source adapter;
- installation from a wheel.

Required outcome before stable release:

- unit tests for the core result/error/time contracts;
- provider-client mocks for every supported source;
- small checked-in synthetic fixtures for each file family (GeoTIFF, NetCDF, GRIB, HDF);
- contract tests parameterised across all stable sources;
- workflow tests against d3tools 3.0;
- opt-in credentialed smoke tests, scheduled or manually dispatched;
- coverage and static-quality gates;
- tests that every documented example builds, not merely parses.

### P0: network, security, and operational reliability

The following must be corrected before treating the affected paths as stable:

- most HTTP requests have no timeout, streaming, retry budget, or atomic partial file;
- `URLDownloader` loads entire responses into memory;
- FTP/SFTP lifecycle depends on `__del__` rather than a context manager;
- tar extraction is not protected against unsafe member paths;
- VIIRS metadata uses `eval()` for values that can be parsed safely;
- HSAF uses interpolated `os.system()` commands;
- ICON still uses `shell=True` command construction; its live `breakpoint()` has been
  removed;
- CMR explicitly disables TLS certificate and hostname verification;
- CMR retries as many as 100 times without a bounded backoff and has page-processing
  logic that appears to skip a response page when the pagination header is absent;
- CDSE-S3 validates credentials and performs a network call in `__init__`;
- broad exception handlers hide programming errors as missing data;
- credentials are represented as colon-joined strings, which is fragile and risks
  accidental logging or parsing errors.

Adopt session-based clients, connect/read timeouts, bounded exponential backoff with
jitter, `.part` downloads plus atomic rename, typed exceptions, safe subprocess argument
lists, TLS verification, and explicit `close()`/context management.

### P0: release automation was incomplete — resolved in Phase 1C

At the initial review, the only workflow was a tag-triggered changelog/release upload.
There was no CI workflow for tests, lint, packaging, supported Python versions, d3tools
compatibility, docs, or example validation. The release action uploaded only
`CHANGELOG.md`; it did not build or publish the Python distribution.

Phase 1C now implements the same release quality model used by D3tools:

- pull request CI on the minimal install;
- source-extra matrix where feasible;
- wheel and sdist build/install/import tests;
- test and Ruff gates;
- credential-free mocked integration tests;
- release workflow with trusted publishing, version/tag verification, artifacts, and
  an explicit pre-release path;
- documentation validation and, if desired later, a separate deployment job.

## Recommended architecture

### Dependency boundary

DOOR should depend directly on d3tools 3.x. Reimplementing `TimeStep`, `TimeRange`,
`BoundingBox`, spatial cropping, `Dataset`, or file-format handling in DOOR would duplicate
the common logic that motivated d3tools. The important separation is between provider
logic and workflow execution:

```text
d3tools
  shared time, space, dataset and I/O tools
  existing workflow configuration and execution
      ↑
door
  provider access, discovery, decoding and normalisation
  Python API returning normalised scientific objects
  small workflow-facing convenience layer
```

The dependency must remain one-way: DOOR imports d3tools; d3tools must not import DOOR.
The existing d3tools workflow loader may dynamically construct DOOR objects without
creating a package dependency cycle. If workflow orchestration is eventually extracted
to a third package, this boundary should allow that change without rewriting providers.

### Layer 1: source core built on d3tools tools

The core should use d3tools' public time and spatial types while avoiding a dependency on
`WorkflowDefinition` or JSON execution details. It should keep mandatory provider
dependencies modest through optional extras and lazy source registration.

Suggested concepts:

- `DownloadRequest`: source/product, d3tools spatial bounds and time selection,
  variables, and source options;
- `DataItem`: xarray/pandas/bytes payload plus temporal and product identity;
- `DownloadResult`: items plus structured missing/skipped/warning events;
- `SourceCapabilities`: monitoring/forecast, frequencies, variables, bounds, ensembles,
  preliminary/final states, and optional features;
- `Downloader`: `validate()`, `discover()`, and `fetch()` (or a simpler `fetch()` if the
  first two do not add real value);
- typed exceptions: configuration, authentication, unavailable data, transient
  transport, validation/decode, processing, and external tool;
- reusable clients/utilities for HTTP, FTP/SFTP, retry, atomic files, credentials,
  decompression, raster normalisation, and provenance.

Avoid making URL/FTP/API inheritance the main abstraction. Sources commonly combine
catalogue APIs, object storage, multiple requests, and custom decoding. Prefer composition:
a source owns an HTTP/S3/FTP client and implements the domain workflow.

### Layer 2: source adapters

Each source module should contain:

- declarative product/variable metadata;
- option validation (prefer typed dataclasses or a validation library already accepted
  by the project);
- remote discovery/request construction;
- decode and source-specific normalisation;
- no destination-writing logic;
- no import-time network, filesystem scan, or credential check;
- a small source test suite and synthetic fixture.

Use an explicit lazy registry. Star-importing every adapter makes extras ineffective and
couples basic import to all provider SDKs. Registry aliases should be case-normalised and
documented (`GSMAP` is a clearer public key than `JAXA`). Entry points are worth
considering only if external source plugins are a genuine requirement; a simple internal
registry is easier initially.

### Layer 3: persistence integration

Persistence should consume `DataItem`s. Provide at least:

- writing to a d3tools `Dataset`;
- returning data without persistence for callers that want to inspect or transform it;
- optionally a callback/iterator mode for callers that manage persistence.

This is the key to satisfying both goals: the Python API remains first-class, while
d3tools datasets and workflows reuse exactly the same source and processing code.

The current `(data, tags)` generator can be retained temporarily behind this boundary.
Core results may use d3tools' public `TimeStep` and spatial types, but provider fetching
must not depend on `WorkflowDefinition`, workflow JSON parsing, or a configured output
`Dataset`.

### Layer 4: workflow-facing API inside DOOR

This does not need to be a separate distribution. Provide a small module or object inside
DOOR, built by `from_options()`, that:

1. validates and constructs the core source adapter;
2. translates d3tools `TimeRange`/`BoundingBox` into `DownloadRequest`;
3. translates `DataItem` identity into a destination time and tags;
4. writes through `Dataset.write_data()`;
5. exposes `get_last_published_ts()` and output completeness in d3tools terms.

Keep workflow schema stable and documented. Validate unknown options as errors by default;
allowing silent typos is dangerous in operational workflows. JSON examples should be CI
fixtures and should declare whether they are stable, experimental, or credentialed.

The public operations should make the separation visible:

```python
result = downloader.fetch(time_range, bounds)
downloader.write(result, destination)

# Workflow/convenience equivalent:
downloader.get_data(time_range, bounds, destination)
```

`fetch()` should normally return normalised xarray or pandas objects plus structured
metadata. `get_data()` should compose fetching and d3tools persistence rather than contain
a separate download implementation.

## Monitoring and forecasting

### Why one time field is not enough

Monitoring/reanalysis normally has one primary data interval. A filename can be keyed by
that interval's start/end convention, and d3tools `Dataset` works well.

A forecast has at least:

- `issue_time` / forecast reference time: identifies the model run and normally the file;
- `valid_time` / data time: identifies when a forecast value applies;
- `lead_time = valid_time - issue_time`;
- optionally ensemble member, model cycle, and accumulation interval.

Treating issue time as the ordinary dataset time makes run storage possible but makes
valid-time querying and downstream composition ambiguous. Treating valid time as the only
time causes different model runs for the same valid time to collide or overwrite.

### Temporary approach (recommended for the next DOOR release)

Support forecasts through an explicit experimental contract with two persistence modes:

1. **Run-cube mode (canonical)**: one NetCDF asset per issue time. The key is driven by
   `issue_time`; the internal `time` coordinate contains valid times; include scalar
   `forecast_reference_time`, a `forecast_period` coordinate, and an optional `member`
   dimension. d3tools may schedule and store the run, but ordinary
   `Dataset.get_data(valid_time)` is not promised initially.
2. **Exploded mode**: one ordinary raster/file per valid time, with issue time included as
   a required tag/path component. This is usable by current d3tools workflows, preserves
   multiple runs, and can support policies such as latest issue before a valid time, but
   query logic remains an adapter responsibility.

Do not silently present a run cube as an ordinary monitoring dataset. Name the temporal
fields in workflow JSON and logs. Examples should use `issue_start`/`issue_end`, not plain
`start`/`end`, when selecting runs. Ensemble identity must be part of the design from the
first forecast implementation even if an individual source is deterministic.

The feature branch's `ForecastDownloader` is a useful base for issue scheduling and run
download lifecycle. Its `destination.set_template(data)` workaround and direct use of the
current dataset writer demonstrate that storage is possible, but they do not solve
valid-time catalogue semantics. Forecast processing helpers should be extracted and
tested independently, especially accumulation/average conversions.

### Long-term approach in d3tools

Introduce a deliberate forecast-capable dataset contract rather than adding scattered
special cases to `Dataset`:

```text
Forecast identity
  issue_time  -> asset/run key
  valid_time  -> in-file selection or exploded-item key
  lead_time   -> derived coordinate
  member      -> optional ensemble dimension/tag
```

Minimum API semantics:

- `write_run(data, issue_time, ...)`;
- `get_run(issue_time, ...)`;
- `get_data(valid_time, issue_time=...)`;
- `get_data(valid_time, policy="shortest_lead", as_of=...)`;
- catalogue methods returning issue/valid pairs rather than flattening them;
- completeness checks for expected lead times and members;
- filename rendering explicitly driven by issue time;
- valid-time slicing within NetCDF/Zarr;
- CF-style coordinates: `forecast_reference_time`, `time`, and `forecast_period`.

The old d3tools `IssueTimeMixin` branch is a useful spike: it added an `issue_time`
argument for key rendering, a `valid_time` configuration block, NetCDF slicing, and about
154 focused mixin tests. It must not be merged as-is because it is based on an obsolete
repository state and would remove much of d3tools 3.0. Reimplement its concepts on top of
3.0 with catalogue semantics and end-to-end tests.

Selection policies should be explicit rather than assuming they are interchangeable:
`shortest_lead`, `latest_complete_issue`, `latest_available_issue`, and historical
`as_of(timestamp)`. Shortest lead is the preferred default. It will often match the
latest issue, but not when a newer run is delayed or incomplete.

Zarr may eventually be more natural for appendable multi-dimensional forecasts, but it
is not an initial priority or prerequisite for the data model. NetCDF run cubes plus
exploded GeoTIFFs cover the immediate use cases. GeoTIFF, NetCDF, and CSV remain the
initial user-facing formats; raw GRIB should normally be treated as a staging or optional
preservation format.

## Source migration strategy

Do not promise “all sources” in the first stable replacement release. Publish a support
matrix with these states:

- **stable**: contract tests, mocked provider test, fixture decode, docs, maintained;
- **experimental**: API may change, tests exist, not an operational guarantee;
- **legacy-only**: available on the legacy branch, not migrated;
- **retired**: provider/product obsolete or no owner.

Agreed first stable cohort:

- CHIRPS;
- ERA5;
- one CMR family source (for example GRACE or VIIRS after GDAL packaging is resolved);
- CDSE or CDSE-S3;
- NOAA CPC or E-OBS/JRA as an OpenDAP/HTTP case;
- DROPS2 only if the internal service is an intended public capability.

This cohort exercises FTP, API, HTTP/OpenDAP, Earthdata, object storage, rasters, and
d3tools output without certifying every inherited script. Add other sources one by one.

Forecasts should enter as experimental sources after shared forecast tests exist. A
useful first pair is ECMWF Open Data plus either GFS or ICON, because they expose different
step/accumulation and transport behaviour. Do not certify CMC, GloFAS forecast, ensemble
products, and nowcast feeds solely because prototypes exist.

The legacy branch may remain available in parallel until useful sources have been
migrated. CMC, GFS, GEFS, IMERG, GSMaP, SMAP, SCaMPR, ICON, and ECMWF/AIFS are not day-one
requirements for the first stable replacement release. Minor schema and source-key
changes are acceptable because d3tools 3.0 has already broken parts of the legacy
contract, but migration notes or a small converter should be supplied where practical.

## Source ownership and live smoke tests

Every stable source must have a named primary owner and backup owner. Ownership includes:

- provider, path, product-version, and authentication changes;
- credentialed or public live smoke-test failures;
- source-specific tests and documentation;
- deciding whether a failing source is repaired, marked degraded, deprecated, or retired.

Use `CODEOWNERS` for path-based review routing, but do not rely on it to notify owners of
scheduled workflow failures. Add a machine-readable source registry containing at least
the source key, support status, primary and backup GitHub teams, smoke-test cadence,
credential requirements, and relevant optional dependency group. CI should build its
scheduled smoke-test matrix from this registry. On failure it should create or update a
source-specific issue and mention the owning team; another agreed notification channel
may be added for operationally urgent sources.

Live smoke tests should make the smallest reasonable real request and should run on a
schedule or manual dispatch rather than on every pull request. They complement rather
than replace mocked provider tests. Credentials must be stored as protected CI secrets,
never in source files, examples, logs, or test artifacts.

## Prioritised implementation plan

### Phase 0: decisions and repository governance

1. Keep the legacy branch available in parallel while useful sources are migrated.
2. Confirm the eventual default-branch cutover and version number before publication.
3. Record primary and backup owners for the agreed stable source cohort.
4. Treat forecast support as a later experimental milestone, not a day-one blocker.
5. Freeze additions until the common contract and test harness exist.

### Phase 1A: minimal pre-architecture stabilisation — complete

The completed work is recorded in **Current status after minimal stabilisation**. It was
intentionally limited to shared-state isolation, input validation, write and temporary
resource lifecycle, completeness, import safety, and execution-stopping hazards.
Transport hardening and source-specific fixes were deferred because implementing them
inside the old abstraction would create throwaway work.

### Phase 1B: decide and implement the new core contract — complete

The approved contract is implemented in `door.core` using d3tools' public time and
spatial concepts. Focused tests cover request, item, streaming result, lifecycle, event,
error, capability, provider-adapter, persistence, and compatibility-composition
semantics. Synthetic monitoring and forecast adapters prove the boundary before a real
provider migration.

### Phase 1C: make the new core releasable — complete

1. Repair package metadata, README, versioning, license classifiers, and d3tools 3 range.
2. Split mandatory dependencies from source extras and implement lazy registration.
3. Make constructors side-effect free; connect/authenticate inside explicit operations.
4. Implement safe shared transport, retry, atomic download, credential, archive, and
   subprocess utilities.
5. Add CI, clean-wheel tests, Ruff configuration, and unit/contract tests.
6. Add explicit public exports and compatibility aliases with deprecation policy.

All six outcomes are implemented and locally verified. GitHub-hosted CI and trusted
publishing remain operational gates requiring a pushed branch and configured repository
environments; no package publication was performed. The detailed record and pre-release
decisions are in `docs/notes/phase-1c-status.md`.

### Phase 2: d3tools 3 integration

1. Extend the implemented d3tools persistence and request-based `get_data()` composition
   with translation from the existing legacy method signature and JSON configuration.
2. Test all stable JSON examples with object construction and a mocked execution.
3. Define completeness and `get_last_ts()` semantics for variables, tiles, preliminary
   states, and aggregation variants.
4. Document standalone and workflow usage from the same source adapter.
5. Add migration documentation from legacy scripts and current 2.x JSON files.

### Contract-design gate — resolved

The maintainer approved the request, item, result, lifecycle, error, persistence,
capability, compatibility, and monitoring/forecast decisions on 2026-12-07. The complete
decision record is in `docs/notes/core-download-contract.md`.

In summary, range requests produce a context-managed single-pass streaming result;
expected absence is represented by structured events while operational and content
failures raise typed exceptions; monitoring and forecast items share a base but use
explicit specialised types; result and item ownership governs lazy payloads and temporary
files; and the separate `save_to_d3dataset()` function supports both direct Python use
and the existing `get_data()` compatibility path. Its default mapping preserves
monitoring `TimeStep` values so each destination `Dataset` applies its own
`time_signature`.

DOOR retains `source`, `product`, and plural `variables`, augmented by validated identity
qualifiers and explicit delivery representations. DOOR may perform declared,
acquisition-coupled delivery transformations such as ERA5 temporal reduction or CDSE
output partitioning, while general analytical processing remains in DAM. `DataItem`
starts in DOOR and may contribute a smaller common abstraction to a later d3tools 3.x
release only after DOOR, DAM, and DRYES use cases demonstrate that common contract.

The core implementation is proven with synthetic adapters and focused contract tests.
The next provider step is one simple monitoring source after the Phase 1C lazy-import,
constructor-lifecycle, and transport foundations it requires. Deep repairs to all
current sources do not precede that work.

### Phase 3: migrate the stable monitoring cohort

For each source: capture current expected behaviour, create fixtures/mocks, migrate to the
core contract, verify metadata/scaling/cropping/time semantics, add docs, and only then
mark stable. Fix stale examples (`CLMS`) and remove or clearly quarantine unusable code
(`IMERG`, current `ICON`) rather than leaving it discoverable.

### Phase 4: experimental forecasts

1. Extract and test forecast coordinate/decumulation helpers from the feature branch.
2. Implement run-cube and optionally exploded persistence.
3. Migrate two forecast sources with provider mocks and small GRIB fixtures.
4. Document issue/valid/lead semantics and limitations in d3tools 3.
5. Add operational policies for incomplete runs, delayed publication, retries, and
   replacement of preliminary data.

### Phase 5: long-term dual-time d3tools work

Design and implement the forecast dataset/catalogue capability in d3tools 3.x, then make
DOOR use it through d3tools' public interfaces. Keep provider-specific code independent
of workflow execution details so this work does not require another source rewrite.

## Stable release acceptance criteria

A release candidate should not be called stable until all are true:

- clean sdist and wheel build and install on supported Python versions;
- Python 3.12 is tested as the supported baseline, matching d3tools 3.0;
- `import door` works with the minimal dependency set;
- d3tools 3.x dependency range and integration tests pass;
- supported-source matrix is published;
- every stable source passes common contract tests and source-specific fixture tests;
- every documented workflow constructs and executes against mocks;
- no import-time network/authentication/filesystem work;
- no disabled TLS verification, `eval`, unsafe shell construction, or live breakpoint in
  supported paths;
- bounded timeouts/retries and atomic writes are used;
- missing versus failed versus invalid data is observable and tested;
- CI runs tests, Ruff, build/install checks, and release metadata checks;
- version, tag, changelog, and artifact publication agree;
- standalone and d3tools examples are documented;
- legacy branch and migration policy are communicated;
- every stable source has a primary and backup owner, a mocked provider test, and a
  configured live-smoke-test policy;
- PyPI trusted publication succeeds from the release workflow.

## Agreed maintainer decisions

- Minimal pre-architecture stabilisation is complete. The new core contract comes before
  deep transport hardening or source-by-source migration.
- DOOR's Python API is not intended to be independent of d3tools. It should reuse
  d3tools' public time, spatial, dataset, and file-I/O tools while keeping provider logic
  independent of d3tools workflow execution and JSON internals.
- The request, item, streaming-result, lifecycle, absence, error, persistence,
  capability, compatibility, and monitoring/forecast semantics are approved and recorded
  in `docs/notes/core-download-contract.md`.
- The same provider implementation must serve direct Python callers and the d3tools
  workflow-facing compatibility layer; parallel download implementations are not
  acceptable.
- The legacy branch may remain available in parallel until useful sources are migrated.
- The agreed monitoring/reanalysis cohort is sufficient for the first stable release;
  inherited forecast and nowcast sources are not day-one requirements.
- Minor workflow schema and source-key changes are acceptable, with migration guidance.
- Complete forecast runs are canonical; exploded valid-time outputs should also be
  supported. Ensemble dimensions must be included in the forecast design.
- Shortest lead is the preferred selection policy. Historical “as known at” queries are
  also required in the long-term design.
- The Python API should return normalised xarray or pandas objects.
- Initial output support should focus on existing GeoTIFF, NetCDF, and CSV needs. Zarr is
  deferred; raw GRIB is not the standard normalised output.
- GDAL and CDO should be avoided where practical. Sources that cannot yet avoid them must
  isolate and document those dependencies rather than imposing them on all users.
- Credential handling must be normalised behind one clear interface supporting sensible
  environment, netrc, and provider-native mechanisms without exposing secrets.
- Python 3.12 is the supported baseline, matching d3tools 3.0.
- DOOR is intended for publication on PyPI.
- Source ownership will be explicit. Primary and backup owners receive live smoke-test
  failure notifications and own provider-change decisions.

## Final recommendation

Treat the next work as product consolidation, not another round of adding downloaders.
The fastest path to a trustworthy release is:

1. formalise the branch/product transition;
2. settle the open request/item/result, lifecycle, error, and persistence decisions;
3. create a small provider contract built on d3tools' public time and spatial tools;
4. expose direct Python fetching and d3tools-backed persistence through that same core;
5. isolate provider extras and remove remaining import/constructor side effects;
6. establish CI and source contract tests;
7. certify a limited monitoring cohort;
8. ship forecasts experimentally with explicit dual-time metadata;
9. develop true dual-time catalogue support in d3tools as a separate, tested evolution.

That sequence preserves the considerable source work already done while preventing the
forecast problem from distorting the stable monitoring API or forcing d3tools to pretend
that issue time and valid time are interchangeable.
