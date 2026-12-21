# Develop and migrate data sources

This guide is the maintainer contract for provider implementations under
`door.sources`. It describes the source API established by the CHIRPS v3 migration,
how to move a legacy downloader onto it, and how to add a source without using the
legacy hierarchy.

CHIRPS is the reference implementation. It is registered on the new path and exercised
through direct source, public facade, d3tools workflow, persistence, and live-provider
tests. It remains `experimental`; passing tests do not by themselves supply the owners
and support decision required for `stable` status.

## The source boundary

A source module normally contains one `DataSource` subclass and the private provider
helpers needed to implement it. Source authors declare `SourceCapabilities`, optionally
resolve conditional request rules, and implement one generator:

```python
class ExampleDataSource(DataSource):
    capabilities = SourceCapabilities(...)

    def _resolve_request(self, request: DownloadRequest) -> DownloadRequest:
        return request

    def _fetch_data(self, request, context):
        for timestep in request.timesteps:
            payload = retrieve_and_normalize(timestep, request.bounds)
            yield payload, {
                "valid_time": timestep,
                "publication_state": PublicationState.FINAL,
                "provider_url": "https://provider.example/asset",
            }
```

The source does not construct `DownloadResult`, `DataItem`, or an identity. It does not
write to a d3tools destination. `DataSource.fetch()` resolves and validates the request,
creates the lazy result, and converts each `(payload, attributes)` pair into the correct
item type.

Attribute names that belong to `DataIdentity` or the time-model-specific identity
override request-derived identity. Other string keys become item metadata. A monitoring
source must yield `valid_time`. It must also yield `publication_state` when its product
declares more than one possible publication state. This lets source code expose only
values that vary by item.

Provider work must remain lazy. Importing the module, registering the source,
constructing the source, and calling `fetch()` must not connect, authenticate, scan
files, or download data. Those operations start when the returned result is entered and
iterated.

Operational workflows also use `get_last_published_ts()` to determine the provider
input boundary before comparing it with destination completeness. This method is an
explicit live operation. It accepts the facade's operational `options`; a source whose
publication policy depends on an option must honor it. Retained request defaults include
product, variables, bounds, temporal frequency, aggregations, qualifiers, and options.
The facade builds a placeholder request from all of them, resolves it through the same
capability and `_resolve_request()` path used by `fetch()`, and passes the result to
`get_last_published_ts(request)`. The placeholder time is not an availability limit.
Sources therefore receive one validated request and do not duplicate selector defaults
or validation in their availability implementation.

CHIRPS returns a `Day`, `Dekad`, or `Month` matching the request's output stream. Within
that stream it selects preliminary availability when `get_prelim` is true and finalized
availability when false. Daily `rnl` always uses finalized availability because CHIRPS
does not advertise a preliminary `rnl` stream. Discovery lists provider directories and
does not download raster content.

## Capabilities, validation, and request resolution

`SourceCapabilities` is both the discoverable catalogue and the static request schema.
It declares:

- support status and monitoring or forecast time model;
- authentication mechanisms and optional dependency group;
- operational options and their defaults;
- products, variables, output frequencies, aggregations, qualifiers, spatial coverage,
  resolutions, coordinate systems, and publication states.

The request passes through three stages:

1. `SourceCapabilities.resolve_request()` selects product defaults and materialises
   declarative defaults such as resolution, frequency, and options.
2. `DataSource._resolve_request()` applies conditional, source-specific rules that the
   static schema cannot express cleanly.
3. `SourceCapabilities.validate_request()` checks the resolved request again.

For CHIRPS, capabilities default `get_prelim` and monthly output. The source-specific
hook defaults `daily_disaggregation` to `sat` only for daily requests and rejects that
qualifier for dekadal and monthly requests.

`DownloadRequest` normalises frequency aliases through d3tools. Source code sees
canonical values such as `d`, `t`, and `m`, and uses `request.timesteps` for aligned
d3tools `Day`, `Dekad`, and `Month` values. Do not write a second calendar iterator in
the source.

When `variables` is omitted from `DOORDownloader`, the facade selects every variable
declared by the chosen product. A source must still declare its variable catalogue
accurately. The default `separate` representation yields one item per concrete
variable and aggregation output. Products that explicitly advertise the `dataset`
representation may instead group every concrete output for one logical timestep or
forecast issue in one `xarray.Dataset`. Dataset output is a direct-`fetch()` contract;
the d3tools persistence path rejects it before provider I/O.

A combined item is atomic: its identity names every requested source variable, and a
source must not yield it when any selected component is absent. Variables with several
aggregation methods need stable, unambiguous dataset field names. JRA uses
`<variable>_<aggregation>` whenever the variable's capabilities expose multiple
methods, even if a particular request selects only one.

## Retrieval, resources, and absence

The source owns the relationship between output timesteps and provider retrieval
units. They need not be one-to-one. One provider file may produce a month, a year, or a
forecast run of outputs. Group aligned `request.timesteps` by the provider unit, acquire
that unit once, yield all derived outputs, and release it before moving to the next
group.

Use the utilities in `door.utils` for common mechanics, but keep provider paths,
publication rules, decoding, and normalisation in the source:

- `FTPTransport` reuses a lazy FTP connection and performs bounded, atomic downloads;
- `HTTPTransport` provides bounded HTTP acquisition;
- `open_raster()` opens local rasters or remote COGs, crops to a `BoundingBox`, loads
  the data, and translates provider/decode errors;
- `set_raster_nodata()` replaces a sentinel and records the normalized nodata value.

`context.workspace` is owned by the result and removed when it closes. Shorter-lived
temporary directories should be created beneath it around the smallest retrieval unit
that needs disk staging. A payload yielded from such a directory must already be loaded
and detached from the staged file.

Missing publication is expected data state, not transport failure. Emit an
`AbsenceEvent` and continue:

```python
context.emit(
    AbsenceEvent(
        reason=AbsenceReason.NOT_PUBLISHED,
        message="data is not published for the requested timestep",
        scope={"valid_time": timestep},
    )
)
```

Do not turn timeouts, authentication failures, malformed content, grid mismatches, or
programming errors into absence. Let their typed exceptions propagate.

Sources may also emit `ProgressEvent` for useful, stable operational milestones such
as catalogue resolution, asset selection, download completion, decoding, or fallback
selection. Choose a stable machine-readable `code`; keep the message concise; and put
only safe identity in `scope`:

```python
context.emit(
    ProgressEvent(
        code="asset_downloaded",
        message="Downloaded source asset",
        scope={"valid_time": timestep, "source_path": source_path},
    )
)
```

Common scope keys are `valid_time`, `time`, `issue_time`, `lead_time`, `variable`,
`aggregation`, `product`, `publication_state`, `partition`, `attempt`,
`max_attempts`, `source_path`, `catalogue_id`, and `asset_id`. Provider-specific keys
are allowed when stable and documented. Never include payload data, credentials,
authorization headers, signed secrets, or private provider responses. Sources choose
semantic event types and codes, not log levels or formatting. Failures still raise
typed exceptions rather than becoming events.

## What CHIRPS establishes

CHIRPS v3 exposes one default product and one variable, `precipitation`. Its output
frequencies are daily, dekadal, and monthly. Provider pentads are not a public output;
two complete pentads are summed to produce one dekad.

For every timestep CHIRPS plans ordered candidate groups:

- final daily and monthly data are remote COGs;
- a final dekad is an atomic pair of pentadal COGs;
- preliminary daily and monthly data are staged TIFFs;
- a preliminary dekad is an atomic pair of pentadal TIFFs; and
- `rnl` daily data has no preliminary fallback.

A group is all-or-nothing. CHIRPS never combines one final and one preliminary pentad.
It tries the complete final group, then the complete preliminary group when
`get_prelim` is enabled. One `FTPTransport` is created inside `_fetch_data()` and reused
for the complete request. Remote COGs are read directly; TIFFs are downloaded into an
item-scoped temporary directory beneath the result workspace and removed after loading.
All outputs replace provider nodata `-9999` with `NaN`.
After a candidate group is retrieved, CHIRPS emits `assets_retrieved`. When final
assets are unavailable and a preliminary group is selected, it first emits
`preliminary_fallback_selected`. Both events identify the valid time, publication
state, and source paths and remain available on the result.

## What JRA establishes

JRA-3Q demonstrates provider retrieval units that are broader than output items. The
source groups aligned daily, dekadal, or monthly timesteps by month, opens each selected
variable's monthly OPeNDAP dataset once, and derives all requested aggregations before
closing it. Multi-method requests therefore do not repeat provider retrieval.

Request aggregation values are normalized to ordered tuples. Each yielded item must
still identify one concrete aggregation per contained variable so destination mapping
remains unambiguous. The core rejects a source output that inherits an unresolved
multi-method request identity.

## What CDS ERA5 establishes

The CDS adapter separates provider identity from product identity: `CDS` is the
canonical source, `ERA5` is a compatibility alias, and `era5` and `era5-land` are
products backed by their respective CDS dataset identifiers. Authentication remains
provider-native through `.cdsapirc` and starts only when a result is consumed.

The source retrieves grouped hourly GRIB fields, normalizes accumulated interval labels,
and derives complete hourly, daily, dekadal, or monthly outputs. Reusable GRIB opening,
meteorological transformations, ordered dependency planning, and scoped SDK logging
controls live in `door.utils`; provider dataset names, request structure, publication
latency, and field mappings remain source-owned.

## What ECMWF Open Data establishes

ECMWF Open Data is the first migrated forecast source. Request time selects issue
cycles, while every output identity keeps issue time, valid range, first lead, and
deterministic ensemble identity distinct. The source retrieves all requested variables
for one issue together, decodes the staged GRIB once, and yields one complete run array
per variable.

This source supports direct `fetch()` consumption only. Its forecast arrays are not a
supported d3tools persistence contract, and source acceptance does not include
`get_data()` or a JSON persistence workflow.

## Migrate a legacy source

Migration is an implementation replacement, not a subclass refactor. Keep the legacy
source working until the new source passes its complete test boundary.

1. Inventory the legacy source's real behavior: products, variables, aliases,
   frequencies, aggregations, qualifiers, options, credentials, publication states,
   spatial limits, missing-data policy, and provider retrieval units.
2. Separate output identity from operational controls. Identity selectors belong in
   products, qualifiers, variables, aggregations, and publication state. Retry,
   preliminary fallback, and similar behavior belongs in `OptionCapability`.
3. Add `src/door/sources/<source>.py` with static capabilities. Start as
   `SupportStatus.EXPERIMENTAL`.
4. Implement conditional defaults in `_resolve_request()` only when they depend on
   another selector. Keep ordinary defaults in capabilities.
5. Implement `_fetch_data(request, context)`. Iterate `request.timesteps`, or group them
   by the provider retrieval unit. Yield payload-and-attribute pairs and emit structured
   absence and useful progress events.
6. Reuse shared transports and I/O helpers. Keep connections and bundled assets alive
   only as long as their provider unit requires.
7. Add capability, planning, mocked retrieval, fixture decode, source lifecycle,
   failure, availability-discovery, facade registration, and end-to-end workflow tests.
8. Register a lazy loader in `door.sources.register_builtin_sources()`. Importing
   `door` may register the loader but must not import the provider module.
9. Remove the source from `door.legacy_sources.registry` only when the new path passes.
   `DOORDownloader.from_options()` checks the new registry first, so leaving the same
   key in both registries is ambiguous and unnecessary.
10. Update `door.available_sources()`, examples, supported-source documentation, health
    policy, and optional dependencies as needed.


Configuration translation is deliberately not part of source registration. Translate
legacy product names or reshape fields explicitly before facade construction; do not
hide those changes inside provider retrieval.
Do not hide legacy product names or field reshaping inside provider retrieval. JRA
provides a separately callable translator as a migration aid, but registry routing does
not invoke it automatically. This keeps conversion explicit and lets callers inspect
or persist the modern configuration before using it.

## Source-development starters

Two repository-maintained starters support source development:

- [`_new_source_template.py`](../../src/door/sources/_new_source_template.py) is a
  human-readable source skeleton. Copy it to `src/door/sources/<source>.py`, replace
  every `NEW` placeholder, and remove example capabilities that the provider does not
  support. It shows the required `_fetch_data()` boundary, stable-source availability
  discovery, static capability declarations, and the pattern for emitting non-fatal
  absence events.
- The [`migrate-door-source` agent skill](../../.agents/skills/migrate-door-source/SKILL.md)
  guides an agent through the provider questions, implementation boundaries,
  registration, and test coverage needed for a new or migrated source. It uses the
  checked-out project's configured Python environment and repository instructions, so
  it does not depend on a particular developer's workstation layout.

Both are starting aids, not provider specifications. Confirm products, variables,
publication behavior, authentication, spatial and temporal constraints, failure modes,
and availability discovery from provider evidence before implementing the adapter.

## Create a new source

For a source with no legacy implementation, begin at steps 1–7 above using provider
documentation and small inspected fixtures as evidence. Then register it directly in
the migrated registry. Do not add a placeholder to the legacy registry, inherit
`LegacyDownloader`, or create a source-specific result/item class.

Keep the first implementation in one module unless provider catalogue or decoding code
is independently large. Private helpers are appropriate for asset planning, URL
construction, decoding, and normalization. Avoid dependency-injection arguments on
ordinary source helpers solely for tests; patch the module boundary in tests when the
real API should remain simple.

## Required tests and support status

Creating a source or changing its request, availability, retrieval, decoding,
normalization, identity, facade, or persistence behavior requires adding or updating
both complete-path layers below. This applies to every migrated source, including
`experimental` sources; it is not deferred until promotion to `stable`.

### Offline workflow and complete-path tests

Ordinary pull-request CI must remain provider-independent. It should cover:

- capabilities and invalid selections;
- request defaults and source-specific resolution;
- exact asset planning for representative boundary dates;
- final/preliminary ordering and atomic multi-asset fallback;
- transport reuse and cleanup;
- raster or tabular decoding through small synthetic fixtures;
- nodata, scaling, spatial selection, and normalized metadata;
- expected absence versus transport/content failures;
- lazy registration and default-variable selection; and
- execution of the documented d3tools workflow example through persistence with only
  external provider access mocked.

Put complete offline workflow coverage under `tests/workflows`. Monitoring sources that
support persistence must load the maintained JSON example and verify the saved output.
A source without persistence support must test its complete supported public facade and
result-consumption path instead. Every migrated source must be listed in
`tests/workflows/test_migrated_source_coverage.py`; registering a source before both
test layers exist causes ordinary CI to fail.

### Live health and genuine end-to-end tests

Real-provider checks belong under `tests/live` and must be opt-in. Their scope is
split deliberately:

- health tests narrowly detect current provider availability, paths, credentials, and
  external formats; and
- genuine end-to-end tests prove the complete supported public path against real data.

Health tests should:

- discover current availability for every product, variable, qualifier, publication
  stream, or distinct provider asset/format family used by the downloader;
- open the latest advertised asset for each stream and verify reachability plus the
  expected external format or schema, such as required variables, dimensions, archive
  members, bands, or tabular columns; and
- retrieve only the minimum data or metadata needed to detect provider path, catalogue,
  authentication, and format changes.

For a monitoring source with persistence, the genuine end-to-end test must load the
maintained JSON example, resolve the configured request, call
`get_last_published_ts()`, retrieve the real latest timestep, persist it through
d3tools, and validate the saved files structurally. It may replace only the destination
root with a temporary directory. Validate expected files, variables or aggregations,
CRS, dimensions, non-empty content, and finite values; do not assert exact live values.

A source without persistence support must enter through its public facade, call
`get_last_published_ts()`, retrieve real data, and validate result identity and payload
structure through its complete supported consumption path.

Keep transformations, selection edge cases, absence, retries, events, and cleanup in
ordinary CI with mocked transports and small synthetic or recorded fixtures. Live
end-to-end coverage complements that deterministic evidence; it does not replace it.
Do not treat historical provider assets as permanent regression fixtures when current
availability discovery can select a minimal retrieval.

`.github/workflows/source-health.yml` runs provider health checks every Monday and
Thursday and supports manual dispatch. Anonymous sources run separately named health
and end-to-end steps. CDS is manual and credential-gated until the repository has a
`CDSAPI_RC` Actions secret containing the complete provider-native `.cdsapirc` content.
A failure records which layer failed, fails the relevant job, and creates or updates
its source-specific issue. A live failure is an investigation signal; it must not
automatically retire or downgrade the source.

Before changing a source to `stable`, also provide the ownership, source documentation,
mocked provider tests, fixture decode tests, and explicit live smoke-test policy required
by the repository support policy.

## Verification commands

Use the shared development environment:

```bash
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m ruff check src/door/sources tests
git diff --check
```

Run live checks explicitly; they contact external systems:

```bash
DOOR_LIVE_SOURCE_TESTS=1 \
  /home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python \
  -m pytest tests/live/test_chirps_health.py -q

DOOR_LIVE_SOURCE_TESTS=1 \
  /home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python \
  -m pytest tests/live/test_chirps_end_to_end.py -q
```
