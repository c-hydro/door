# Phase 2 implementation status

> **Historical phase record.** This note describes the state when Phase 2 closed. Its
> test counts and next-step statements have been superseded. See
> [`ARCHITECTURE.md`](../../ARCHITECTURE.md) and
> [`MIGRATION.md`](../../MIGRATION.md) for current guidance.

The request and capability terminology in this status was revised on 2026-12-14:
explicit `TemporalCapabilities` and `SpatialCapabilities` replace the former delivery
representation container. The facade now exposes temporal frequency and aggregations
directly; tiling and output partitioning remain deferred.

Phase 2 connects the provider-independent core contract to the public
`DOORDownloader` facade and the existing d3tools workflow shape. Work is split into
small commits that preserve the legacy provider lifecycle until individual sources are
migrated in Phase 3.

## Request model reconciliation

`DownloadRequest` no longer contains a source selector. Source selection happens before
request construction, when the facade resolves a registered `DataSource`. Static source
capabilities still describe canonical keys and aliases for that routing step, while
result item identities retain their source provenance.

Removing the field also removes source matching from
`SourceCapabilities.validate_request()`: a request reaching that method is already
bound to the selected source. Product, variable, qualifier, temporal, and spatial
validation remain provider-independent.

## Provider-independent source registry

The new-contract path uses a separate `DataSourceRegistry`. It maps canonical keys and
aliases to lazy loaders, validates collisions, and constructs only the selected
`DataSource`. Registration does not invoke its loader; source capability metadata is
validated when the selected loader is resolved. Neither registration nor lookup
constructs an adapter, authenticates, or contacts a provider.

The existing lazy legacy registry remains unchanged. It continues resolving the 20
source-specific `DOORDownloader` subclasses and package compatibility exports while the
facade and providers migrate incrementally.

## Facade construction seam

`DOORDownloader` can now be constructed directly with a source registered in the
provider-independent registry. It retains copied product, variable, temporal, spatial,
qualifier, operational-option, bounds, and destination defaults. The selected
`DataSource` is constructed only on first resolution and then reused by the facade.

`DOORDownloader.from_options()` checks the new registry first. Registered
new-contract sources produce the concrete facade; all other source keys continue
through the legacy subclass factory and their existing `_get_data_ts()` lifecycle.

## Deterministic request construction

`DOORDownloader.build_request()` creates a fresh immutable `DownloadRequest` for each
new-contract operation. Product, variables, temporal frequency, and bounds supplied for
a call replace their retained defaults. Aggregations, qualifiers, and
operational options merge by key, with call values taking precedence. Nested caller
containers are copied and frozen by the request model, and call-specific bounds never
replace facade defaults.

Variables must be configured explicitly at the facade or call level. Source capability
defaults are resolved at the `DataSource` boundary before provider retrieval. Invalid
and failed builds leave retained defaults unchanged; legacy downloader subclasses cannot
use this provider-bound request path.

## Standalone fetch path

`DOORDownloader.fetch()` builds one request and passes it to the lazily selected
`DataSource.fetch()`. The source boundary validates it and materializes declared
capability defaults before provider code receives it. Fetch returns the open,
single-pass `DownloadResult` to the caller, who owns its context and cleanup. Fetching
neither requires nor touches a destination. Static request/capability failures and
provider failures propagate without being converted to absence or persistence outcomes.

## Shared persistence path

For new-contract sources, `DOORDownloader.get_data()` calls the same public `fetch()`
path and passes its result to `save_to_d3dataset()`. It retains the legacy `None` return
convention. Absence-only results perform no writes, provider failures remain typed
provider failures, and persistence failures retain their partial `PersistenceReport`.
The shared persistence function owns result, item, payload, and staging cleanup.

An optional facade mapper controls destination arguments. A call-specific destination
is resolved without replacing the retained destination. Existing source subclasses
still enter the original timestep loop and write lifecycle.

## Facade completeness

New-contract `DataSource` adapters expose live availability through
`get_last_published_ts()`. The default hook raises `NotImplementedError`; provider
lookup failures propagate and are never reported as missing output.

The reusable `destination_cases()` helper expands the retained request identity across
every variable, aggregation, destination tile, required publication state, and qualifier,
including product and temporal identity tags used by destination keys. The facade
queries every case independently. Its destination result is the earliest last output,
or `None` if any required case is absent. Legacy completeness behavior remains on the
compatibility branch.

This helper is a transitional preservation of the former completeness algorithm, not
the intended final ownership boundary. The planned d3tools-cases redesign and guardrails
are recorded in `docs/notes/post-restructuring-backlog.md`.

## d3tools JSON workflow proof

d3tools 3 already delegates the complete door section mapping to
`DOORDownloader.from_options()` and executes the constructed object through
`get_data(time_range)`, so no d3tools production change was required. A synthetic
integration test now exercises that real parser and workflow section with the supported
mapping shape. It asserts final request fields, in-memory destination arguments, payload
cleanup, workflow execution, and the facade's `None` compatibility return without
provider access.

## User documentation

`docs/tools/downloading.md` now owns Python facade construction, standalone `fetch()`,
d3tools persistence, override rules, result ownership, and the legacy compatibility
boundary. `docs/workflow_orchestration/downloads.md` owns the unchanged JSON section
shape and explains which fields belong to registry routing, immutable requests, and
workflow persistence. Both pages state that Phase 2 proves a synthetic source only and
does not claim a real provider migration.

## Completion and validation

Phase 2 now covers all planned integration slices:

1. `DownloadRequest` is source-bound and contains no source selector.
2. The public facade coexists with the unchanged legacy subclass lifecycle.
3. New-contract source keys and aliases resolve through a separate lazy registry.
4. Request construction is deterministic, immutable, and tested across overrides and
   failures.
5. `fetch()` returns the selected provider's caller-owned streaming result.
6. `get_data()` persists that same result through the shared d3tools function.
7. Live provider availability and complete destination-case calculation are explicit.
8. The supported d3tools JSON path is proven end to end with a synthetic source.
9. Standalone Python and workflow entry points are documented without claiming a real
   provider migration.

Final validation on 2026-12-11:

- full DOOR suite: 532 passed;
- DOOR CI-scoped Ruff check: passed;
- affected d3tools parser/workflow suites: 115 passed;
- full d3tools suite: 1,373 passed;
- repository whitespace checks: passed.

DOOR does not yet have a Markdown documentation validator. No production documentation
build was run. The next implementation step is Phase 3 migration of one simple
monitoring source with provider mocks and decode fixtures.

## Legacy lifecycle isolation

The final Phase 2 isolation slice separates the two downloader families. The concrete
`DOORDownloader` now contains only registry selection, immutable request construction,
`fetch()`, shared persistence, and facade completeness. `LegacyDownloader` owns the
source-subclass registry, `_get_data_ts()` timestep loop, direct writes, legacy options,
and legacy completeness.

The classes are unrelated: neither inherits from the other, and their provider
protocols do not leak across the boundary. `DOORDownloader.from_options()` is the only
compatibility router. It returns the new facade for a registered `DataSource`, or
delegates an unmigrated source to `LegacyDownloader.from_options()`. This keeps the
existing d3tools JSON entry point stable while making a Phase 3 migration an explicit
move from the legacy class family into the `DataSource` registry.
