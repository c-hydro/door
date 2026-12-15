# Source fetch and temporary-resource lifecycle plan

Date: 2026-12-15

Status: revised design direction implemented at the core source boundary. CHIRPS and
JRA are the first sources used to validate the source-owned orchestration model.

## Motivation

The first CHIRPS migration proved that `DownloadResult` provides useful lifecycle,
event, and cleanup guarantees, but also exposed too much orchestration to source
authors. A source should not construct a `DownloadResult` around a callback, but it does
need freedom to control output iteration, provider grouping, and resource lifetimes.

The legacy `single_temp_folder` switch addressed a real provider constraint, but mixed
two separate concepts:

- **output timesteps**, which identify the items requested by the user; and
- **provider retrieval units**, which identify the files or API responses needed to
  produce those outputs.

One provider file may produce one output, or it may contain a month, year, forecast run,
or other group of outputs. Temporary-resource lifetime must follow the provider
retrieval unit without retaining every intermediate file for the complete request.

## Decisions

### d3tools owns timestep alignment

`DownloadRequest` normalises temporal-frequency strings through d3tools and exposes
aligned output periods through `request.timesteps`. This delegates to
`TimeRange.get_timesteps()`; DOOR will not maintain a second calendar-iteration
implementation.

Concrete output periods remain public d3tools timestep values carried by
`MonitoringIdentity`. If a required period does not exist in d3tools, support is not
added privately inside an individual source as a permanent solution.

### The core owns result construction; sources own iteration

`DataSource.fetch()` validates and resolves the request, applies the optional
source-specific `_resolve_request()` hook, validates the result again, and constructs
`DownloadResult`. Source implementations provide one lazy item hook:

```python
def _fetch_data(self, request, context):
    yield payload, {
        "valid_time": timestep,
        "publication_state": publication_state,
    }
```

The source owns timestep generation, provider grouping, transport lifetime, absence
events, and item construction. This deliberately permits a CHIRPS source to iterate
one output at a time and a JRA source to open one monthly provider asset for many
outputs without adding separate monitoring, grouping, or prepared-state abstractions.
Sources must use public d3tools timestep generation rather than implementing private
calendar alignment.

### Provider retrieval cardinality remains source-owned

Source-owned output iteration does not require one provider request per output
timestep. A source may reuse a provider retrieval unit across several outputs:

| Requested outputs | Example provider retrieval unit | Intended lifetime |
| --- | --- | --- |
| One daily CHIRPS output | One daily raster | One item |
| Twelve monthly outputs | One annual NetCDF | One year group |
| Daily outputs from a monthly archive | One monthly archive | One month group |
| Forecast lead-time items | One forecast-run file | One run group |

Sources may group output timesteps by the relevant provider key, such as year, month,
run, or asset URL. The provider unit is acquired once, used for every output in that
group, and released before the next group begins.

### Temporary storage has explicit lifetimes

Three lifetimes are recognised:

1. **Item lifetime** for an intermediate used by one output.
2. **Retrieval-group lifetime** for an asset reused by several outputs.
3. **Request lifetime** for state genuinely required throughout the complete result.

The shortest sufficient lifetime is the default. Request-wide storage is opt-in and
must not become an implicit cache of every downloaded provider asset.

The planned context interface distinguishes persistent request staging from scoped
temporary staging, conceptually:

```python
context.request_workspace

with context.temporary_workspace() as workspace:
    ...
```

A single-file-per-timestep source uses one temporary scope for each output. A bundled
source places the scope around the output group served by the same provider asset.
Both forms clean intermediates on normal completion and exceptions.

### Yielded payloads must not retain unowned temporary files

A payload produced inside a scoped temporary workspace must be fully detached before
that scope closes. Raster and array sources will normally call `load()` after subsetting
and decoding, then remove the global or bundled provider file before yielding the item.

If a future source must yield a lazy or file-backed payload, the item must explicitly
own the resource and release it from `DataItem.close()`. Persistence already closes each
item after its write attempt, while `DownloadResult` closes any items retained by direct
callers. A scoped workspace must never be deleted while a yielded payload still depends
on it.

## CHIRPS scope decision

The migrated CHIRPS source will support only these output frequencies:

- daily;
- dekadal, constructed from the corresponding pair of provider pentads; and
- monthly.

Direct pentadal output support will be removed. Provider pentads remain an internal
retrieval unit for dekadal construction and do not require a public pentadal timestep or
request frequency. This removes the source-local pentad timestep and avoids adding an
unused public concept to d3tools.

CHIRPS final COGs are read remotely by spatial window and require no local global-file
staging. Preliminary TIFF fallback and any future non-COG path must use item-scoped
temporary storage, crop and load the requested bounds, and delete the global input
before yielding.

## Implementation plan

### 1. Simplify the source extension point

- Keep `DownloadResult` construction inside `DataSource.fetch()`.
- Make `_fetch_data(request, context)` the single required source hook.
- Construct identity and item objects centrally from the request and each yielded
  payload-and-attributes pair.
- Keep `_resolve_request(request)` as an optional, side-effect-free hook for conditional
  defaults and validation that capabilities cannot express declaratively.
- Revalidate the source-resolved request before constructing the result.

Acceptance criteria:

- no source constructs `DownloadResult` or writes its internal callback;
- provider operations remain lazy until result iteration;
- a source may keep a transport open across its complete data generator;
- existing result events, summaries, and cleanup semantics remain tested.

### 2. Delegate timestep generation to the resolved request and d3tools

- Normalise request and capability frequencies with d3tools `find_unit_of_time()`.
- Iterate `request.timesteps`, which delegates alignment to `TimeRange.get_timesteps()`.
- Remove source-specific calendar loops.
- Test ranges starting and ending inside an aligned timestep and ranges crossing years.

### 3. Add scoped temporary workspaces

- Retain a request-owned root used for deterministic final cleanup.
- Add context-managed child workspaces for item and retrieval-group staging.
- Ensure child scopes clean up on success, provider failure, decoding failure, and
  consumer interruption.
- Document that request-wide staging is exceptional rather than the default.

### 4. Validate source-owned provider retrieval groups

- Let a source group aligned output timesteps by provider retrieval key.
- Acquire each provider unit once and yield all outputs derived from it before cleanup.
- Keep one-asset-per-output sources free of grouping abstractions.
- Add synthetic daily-file, monthly-bundle, and annual-bundle tests proving bounded
  temporary storage and no repeated downloads.

### 5. Define payload detachment and ownership

- Require materialisation before leaving a scoped workspace for ordinary array payloads.
- Test that persisted items release per-item resources before the next long-running
  retrieval group accumulates unnecessary storage.
- Add item-owned cleanup only when a concrete lazy/file-backed provider requires it;
  do not introduce that abstraction pre-emptively.

### 6. Simplify CHIRPS

- Remove `pentadal` from `TemporalCapabilities` and request tests.
- Remove the private CHIRPS pentad timestep and direct pentadal planning branch.
- Retain pentad URL construction only as an internal detail of dekadal retrieval.
- Rework CHIRPS onto `_fetch_data()` with one request-scoped FTP transport.
- Preserve daily `sat`/`rnl`, monthly output, preliminary fallback, bounded COG reads,
  atomic dekadal pairs, absence events, and legacy v3 configuration translation.

### 7. Validate lifecycle behaviour

The refactoring is complete only when tests demonstrate:

- a long one-file-per-day request does not retain previous global daily files;
- an annual provider file is downloaded once and reused for all requested outputs in
  that year;
- moving to the next provider group removes the preceding group's intermediates;
- early result closure removes active scoped and request-owned resources;
- held items remain valid for their documented lifetime;
- expected absence remains an event, while transport and content failures still raise;
  and
- direct callers and d3tools persistence execute the same provider implementation.

## Non-goals

This plan does not introduce a general processing graph, a cross-request disk cache, or
provider-independent tiling. It also does not require every forecast or batch source to
pretend that provider access occurs one output timestep at a time.
