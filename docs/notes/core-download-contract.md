# Core download contract

Status: approved by the maintainer on 2026-12-07, revised on 2026-12-14 to replace the
delivery-representation container with explicit temporal and spatial capabilities, and
revised on 2026-12-15 during the provisional CHIRPS migration.

This note resolves the contract-design gate for `DownloadRequest`, `DataItem`,
`DownloadResult`, source-capability, error, and persistence APIs. The behaviour described
here is implemented under `door.core` and proven with synthetic monitoring and forecast
adapters. CHIRPS is the first real provider being used to refine the source-author and
temporary-resource lifecycle before the migration pattern is treated as stable.

## Implementation status

The provider-independent core now includes:

- immutable requests that defensively copy temporal, spatial, qualifier, and
  operational selections;
- monitoring and forecast identity types, explicit ensemble identity, and closeable data
  items;
- a context-managed, single-pass streaming result that owns staging storage, collects
  absence and warning events, and reports partial progress;
- typed request, provider, content, lifecycle, and persistence errors;
- static source, product, temporal, spatial, qualifier, credential, and support
  metadata;
- a `DataSource` boundary that resolves and validates requests, constructs identities,
  items, and the lazy result, and delegates provider iteration to `_fetch_data()`;
- a separate `save_to_d3dataset()` function with partial reports and injectable
  destination mapping; and
- a request-based `DataSource.get_data()` compatibility convenience that composes the
  same `fetch()` and persistence paths and continues returning `None`.

Focused tests exercise the complete core recursively, including synthetic monitoring and
forecast adapters. Public definitions under `door.core` have Google-style docstrings
checked against their implementations and tests.

The request-based facade retains the existing
`get_data(time_range, bounds, destination, options)` workflow boundary. CHIRPS now has a
source-owned legacy v3 configuration translator and lazy registration; other providers
remain on the legacy path until they are migrated individually.

## Responsibility boundary

DOOR owns provider access and acquisition normalisation. This includes discovery,
transport, decoding, scale and nodata handling, coordinate and unit normalisation,
requested spatial subsetting, provider-specific mosaicking or splitting, and explicitly
requested transformations needed to produce a practical output.

Delivery transformations must be deterministic, advertised by the source capabilities,
requested explicitly, tested, and recorded in item identity and provenance. Examples
include reducing hourly ERA5 fields to daily or dekadal outputs and returning large CDSE
outputs as partitions. DOOR will not expose an arbitrary processing graph. Cross-source
calculations, derived analytical products, gap filling, bias correction, and general
workflow-specific processing remain DAM responsibilities.

A provider's request tiles are an implementation detail when DOOR mosaics them before
yielding an item. A tile or partition is part of item identity when it is returned or
persisted independently.

## Source, product, variables, and qualifiers

The public `source`, `product`, and `variables` vocabulary is retained for discovery,
configuration compatibility, and common selection. It is not the complete data identity.

- `source` is the provider adapter identity.
- `product` is an opaque, source-defined dataset family or collection. A source may
  define a default product when it has no meaningful product choice.
- `variables` is plural and may identify one or more variables held coherently in one
  payload.
- temporal frequency and aggregations are explicit structured selectors because the core
  uses them for output periods, validation, identity, and persistence. Frequency input
  accepts d3tools spellings such as `daily` or `months` and is stored as the canonical
  d3tools unit code (`d`, `m`, `t`, `h`, `y`, or `v`);
- spatial bounds are required structured selectors; tiling and output partitioning are
  deferred until concrete source requirements establish their semantics;
- validated qualifiers represent source-specific identity dimensions that do not fit
  those common concepts, such as processing version, consolidation level, t-value,
  vertical level, platform, or daily disaggregation input.
- operational options are declared by `OptionCapability`, validated centrally, and
  receive their source-defined defaults before provider code runs.

Qualifiers that affect uniqueness or destination selection must not be hidden in
free-form metadata. Source capabilities define temporal, spatial, and qualifier support
for each product. Descriptive provider details, quality summaries, and
non-identifying provenance may remain metadata.

## Request cardinality

A `DownloadRequest` may span a complete time range and may produce multiple temporal or
spatial items. The adapter decides how to divide the request into provider calls. The
requested time selection describes desired outputs rather than remote request
cardinality; an adapter may retrieve extra input periods when required to construct an
output interval.

After capability defaults have resolved the temporal frequency, `request.timesteps`
returns the immutable sequence produced by
`request.time.get_timesteps(request.temporal_frequency)`. This centralises d3tools unit
normalisation and aligned timestep generation while leaving provider retrieval grouping
to the source. Access before a frequency has been selected or resolved is invalid.

## Source extension contract

`DataSource.fetch()` owns the common boundary. It applies declarative capability
defaults, calls the side-effect-free `_resolve_request()` hook for conditional
source-specific defaults and validation, validates the returned request again, and
constructs `DownloadResult`. Provider implementations do not override `fetch()` or
construct identities, items, or results; they implement `_fetch_data(request, context)`
and yield `(payload, attributes)` pairs.

Identity values determined by the resolved request are filled centrally. Identity keys
in the yielded attributes override those values; other keys become item metadata.
Monitoring outputs always provide `valid_time` and provide `publication_state` when the
selected product advertises more than one possible state. This keeps identity and item
classes out of ordinary source implementations while validating their output contract.

The data generator owns source-specific timestep iteration, provider grouping,
transport lifetime, and absence events. Provider work remains lazy:
connections and files are opened inside the generator and are released when the
generator closes on completion, failure, or early result closure. Sources use shared
transports, raster I/O, staging, and public d3tools timestep utilities, but are not
forced through monitoring-specific hook or grouping hierarchies.

## Streaming result and lifecycle

`fetch()` returns a context-managed, single-pass `DownloadResult`. Iteration streams
items, while structured events and a summary accumulate as work proceeds. The result is
not a reusable materialised collection. Any future convenience for loading or detaching
items must consume the same stream without repeating provider downloads and must make
its memory or storage cost explicit.

The result owns its staging area. A yielded item owns its payload handle while it is
being consumed:

- `DataItem.close()` is idempotent;
- persistence closes each item after its write attempt;
- closing the result closes unclosed items and removes result-owned temporary files;
- lazy payloads are invalid after result closure unless the caller explicitly loads the
  data or transfers ownership; and
- no item may retain an unowned reference to a temporary file.

## Item identity

Monitoring and forecast items share a small base but use explicit specialised types.
Forecast-only fields are not optional fields on every monitoring item.

Common identity contains at least:

- source and product;
- one or more variables;
- a valid period represented with a public d3tools time type;
- publication state, including preliminary or final state where applicable;
- spatial extent or partition when it affects uniqueness;
- temporal frequency and aggregations; and
- validated qualifiers.

A forecast item additionally requires issue time, valid period or time, lead time, and
ensemble identity. Deterministic forecast products still use an explicit deterministic
ensemble identity. Free-form metadata does not substitute for these fields.

`DataItem` will initially live in DOOR. Its identity portion should be immutable,
provider-client independent, and straightforward for d3tools persistence to consume.
After concrete DOOR, DAM, and DRYES use cases establish a stable common subset, that
subset may be added to a later d3tools 3.x release. `DownloadRequest`, `DownloadResult`,
provider events, and provider errors remain DOOR concepts.

## Absence, failure, and partial progress

Expected absence is a structured result event because there is no item on which to put a
status. Initial reasons include not published, outside temporal coverage, no spatial
overlap, not yet available, and deliberately filtered or skipped data.

A provider-confirmed unpublished slot is an absence event. Failure to contact the
provider or retrieve supposedly available content is not an absence event. Invalid
requests or configuration, authentication or authorisation failures, exhausted transport
retries, unsupported selections, invalid or undecodable content, and programming
defects raise typed exceptions.

Successful items may coexist with warnings and expected-absence events. Fatal failures
are not downgraded to events to manufacture a successful partial result. If streaming
persistence has already written earlier items when a later failure occurs, those writes
remain successful and are not rolled back. The result summary records partial provider
progress; persistence failures additionally carry a partial persistence report.

## Persistence and compatibility

Persistence is the separate `save_to_d3dataset(result, destination, map_item)` function.
It consumes a result and a d3tools `Dataset`, returns a persistence report, and raises
persistence-specific errors. The optional mapping callback returns keyword arguments
for `Dataset.write_data()`. Provider results do not contain destination-write failures,
and source adapters do not implement destination-writing logic.

The default mapping passes a monitoring item's concrete `TimeStep` to the dataset
unchanged, allowing the dataset's `time_signature` to choose the storage key. It keys a
forecast run cube by issue time while retaining issue, valid, lead, and ensemble
identity in destination arguments. Generic range items and exploded forecast storage
require an explicit mapping callback. The persistence function owns the result context
and closes each item after its write attempt.

The existing `get_data()` operation remains a compatibility convenience during
migration. It translates existing time, bounds, destination, and option forms into a
request, calls the same `fetch()` implementation used by direct Python callers, and
passes the result to `save_to_d3dataset()`. It initially continues returning `None`,
performs no write for structured absence events, and propagates typed provider and
persistence failures. Workflow-facing event logging belongs to the later legacy and JSON
translation layer.

Existing `source`, `product`, `variables`, aggregation, and destination-tag options may
be translated where their meaning is unambiguous. The migration will explicitly
deprecate silently ignored unknown options, constructor-time authentication or network
access, direct destination writes from source adapters, request behaviour controlled by
hidden mutable state, and treating persistence failure as missing provider data.

## Minimum source capabilities

`SourceCapabilities` is available without constructing an operational adapter,
importing an optional provider SDK, authenticating, or contacting the provider. It
contains at least:

- canonical source key and aliases;
- support status and monitoring or forecast time model;
- products, variables, and supported qualifiers;
- operational option names, accepted types, and defaults;
- `TemporalCapabilities`, including delivered frequencies, defaults, aggregations, and
  known coverage;
- `SpatialCapabilities`, including coverage, CRS, and resolutions; spatial sources
  honour request bounds, while provider-side subsetting remains an implementation detail;
- publication states and ensemble support;
- credential mechanism; and
- optional dependency group.

Current availability, dynamically changing versions, and other live catalogue details
belong to an explicit discovery operation rather than static capabilities.

## Implementation order

The smallest coherent contract, synthetic monitoring and forecast tests, and separate
d3tools persistence function are complete. The next implementation phase makes the core
releasable before migrating one simple monitoring source. Source-by-source migration
does not precede lazy registration, constructor side-effect removal, and the shared
transport decisions required by that source.

The first CHIRPS implementation exposed unnecessary source-author boilerplate and the
need to distinguish output timesteps from provider retrieval units. The approved
follow-up design and implementation sequence are recorded in
[Source fetch and temporary-resource lifecycle plan](source-fetch-lifecycle-plan.md).
