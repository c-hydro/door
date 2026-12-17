# DOOR architecture

This document is the current architectural map for DOOR 3. It describes the
boundaries that new work must preserve. Implementation details live in code and tests;
historical reasoning lives in `DOOR_RELEASE_ARCHITECTURE_REVIEW.md` and `docs/notes/`.

## Product boundary

DOOR discovers, retrieves, decodes, and normalises environmental data from external
providers. It exposes the same provider implementation to direct Python callers and to
d3tools workflows.

DOOR deliberately depends on d3tools 3 for shared time, spatial, dataset, and file-I/O
concepts. Provider code may use those public concepts, but it must not depend on
d3tools workflow parsing or execution internals. The dependency direction is one-way:
DOOR may import d3tools; d3tools must not import DOOR.

## Current execution paths

```text
Python or d3tools workflow configuration
                    |
                    v
       DOORDownloader.from_options()
              /             \
             /               \
    migrated source        legacy-only source
           |                       |
           v                       v
   DOORDownloader facade     LegacyDownloader subclass
           |
           v
      DownloadRequest
           |
           v
        DataSource
           |
           v
 DownloadResult[DataItem]
        /          \
       v            v
 Python consumer   d3tools Dataset persistence
```

`DOORDownloader.from_options()` is the compatibility router. A key registered in the
new `DataSourceRegistry` uses the migrated path; any other known key is delegated to the
lazy legacy registry. Direct `DOORDownloader(...)` construction never returns a legacy
object.

The authoritative migration state for each built-in source is in `MIGRATION.md`.

## Package responsibilities

### `door.core`

The provider-independent contract:

- immutable requests and static source capabilities;
- monitoring and forecast item identity;
- lazy, single-pass results, structured non-fatal events, and synchronous observers;
- typed configuration, provider, validation, and persistence failures;
- lazy source registration;
- the public facade and d3tools-backed persistence.

Core code must not contain provider URLs, credentials, publication rules, decoding, or
source-specific normalisation.

### `door.sources`

Migrated provider implementations. A `DataSource` owns provider-specific discovery,
retrieval, decoding, publication rules, and normalisation. Its capabilities are static,
and imports, registration, construction, and capability inspection perform no provider
I/O. Operational I/O starts only when a result is consumed or live availability is
queried.

New sources use composition with clients from `door.utils`; they do not inherit from
the legacy protocol downloader hierarchy. See `docs/tools/source-development.md` and
the `migrate-door-source` repository skill.

### `door.utils`

Shared acquisition and safety mechanisms such as bounded HTTP/FTP operations, retries,
credential resolution, archive handling, external processes, and format opening.
Provider-specific paths and policies do not belong here.

### `door.legacy_sources` and `door.base_downloaders`

Compatibility implementation for sources that have not migrated. These modules remain
available while configurations move source by source, but they are not the design
template for new work. Migrated facade behavior must not be added to
`door.base_downloaders`.

## Request, retrieval, and persistence lifecycle

1. The facade selects a source before constructing a request.
2. `SourceCapabilities` materialises declarative defaults and validates static choices.
3. `DataSource._resolve_request()` handles only conditional provider rules that the
   static schema cannot express.
4. `DataSource.fetch()` returns a lazy `DownloadResult`; it does not contact the
   provider before the result is consumed.
5. `_fetch_data()` yields normalised payloads and item attributes. Expected absence is
   an event; authentication, transport, decoding, and validation failures remain typed
   exceptions.
6. Before consumption, callers may register result-event observers. Existing events
   are replayed, and later events are retained before synchronous ordered notification.
   Observer failures propagate and enter the normal failed-result cleanup path.
7. Direct callers consume the result, or `save_to_d3dataset()` maps the same items to a
   d3tools destination. Provider implementations never write destinations directly.
8. Result, iterator, transport, staged-file, item, and payload ownership must remain
   deterministic on success, failure, and early closure.

Compatibility `get_data()` entry points register a private logging observer before
entering the result. Providers emit semantic events without importing logging;
application-owned observers choose formatting, levels, redaction, metrics, or tracing.
Destination save logging remains separate because only orchestration knows that a
destination write completed successfully.

`get_last_published_ts()` is an explicit live provider operation. It receives a fully
resolved request so discovery follows the same product, frequency, qualifier, and
operational-option rules as retrieval.

## Time models

Monitoring identity has one valid timestep. Forecast identity keeps issue time, valid
time, lead time, and ensemble member distinct. The canonical forecast payload is a
complete issue-time run, normally persisted as a NetCDF run cube. An exploded
valid-time representation must retain issue identity so runs cannot overwrite one
another.

Full dual-time catalogue semantics belong in d3tools and are not yet implemented.
Forecast support therefore remains experimental; do not model a forecast run as an
ordinary single-time monitoring dataset.

When a caller selects by valid time, `shortest_lead` is the default policy.
`latest_complete_issue`, `latest_available_issue`, and historical `as_of` selection are
different operations and must remain explicit rather than becoming aliases for one
another.

## Compatibility and migration rules

- Migrate one provider by replacing its implementation, not by refactoring its legacy
  subclass into the new inheritance hierarchy.
- Keep the legacy implementation until the migrated path has offline contract,
  decoding, lifecycle, facade, workflow, and availability tests appropriate to it.
- Once migrated, register the new lazy loader and remove the same key from the legacy
  registry; a key must not be active in both paths.
- Configuration translation is explicit and inspectable. Do not hide legacy field or
  product-name conversion inside retrieval.
- Preserve public aliases and workflow behavior unless an approved change explicitly
  allows a break.
- Registration does not imply stable support. Stability also requires named ownership,
  documentation, offline provider-contract tests, decode fixtures, and a live-test
  policy.

## Security and operational invariants

- Never perform provider I/O during import, configuration parsing, registration, or
  construction.
- Never commit or log credentials, tokens, private endpoints, or restricted data.
- Use bounded timeouts and retries, verified TLS, atomic partial downloads, safe
  archive extraction, and argument-list subprocess calls.
- Do not use `eval`, `shell=True`, interpolated shell commands, or unbounded retry
  loops.
- Keep provider SDKs and external-format dependencies behind named optional extras.
- Live checks test current provider reachability and external format only; behavioral
  regression coverage remains offline.
- A failed scheduled health check creates or updates an operational issue; it does not
  silently retire or downgrade a source.

## Deliberately deferred architecture

The current destination-completeness expansion is transitional. Its eventual ownership
in the d3tools case model is recorded in
`docs/notes/post-restructuring-backlog.md`. Do not add source-specific dimensions to the
transitional helper without a separate architectural decision.

Durable decisions that explain the present design are indexed in
`docs/notes/README.md`. The release review and phase status notes are historical
evidence, not current work instructions.
