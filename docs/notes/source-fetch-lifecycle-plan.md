# Source fetch and temporary-resource lifecycle plan

Date: 2026-12-15

Status: approved design direction, pending core refactoring. CHIRPS is the first source
used to validate the design.

## Motivation

The first CHIRPS migration proved that `DownloadResult` provides useful lifecycle,
event, and cleanup guarantees, but also exposed too much orchestration to source
authors. A source should not normally construct a `DownloadResult` around a callback or
repeat the standard output-timestep loop.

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

DOOR will use `TimeRange.get_timesteps()` or `TimeRange.get_timesteps_like()` to convert
a requested range into aligned output timesteps. DOOR will not maintain a second
calendar-iteration implementation.

Concrete output periods remain public d3tools timestep values carried by
`MonitoringIdentity`. If a required period does not exist in d3tools, support is not
added privately inside an individual source as a permanent solution.

### The core owns result construction and ordinary iteration

`DataSource.fetch()` will continue returning `DownloadResult`; this preserves lazy
execution, structured events, summaries, deterministic item cleanup, and result-owned
resources. Ordinary source implementations will not construct the result themselves.

A monitoring-oriented source hook will express provider work directly, conceptually:

```python
def _fetch_timestep(self, request, timestep, context):
    ...
```

The shared monitoring path will:

1. resolve and validate the request;
2. obtain aligned output timesteps from d3tools;
3. iterate those timesteps lazily;
4. invoke the provider hook;
5. emit a structured absence event when an expected output is unpublished; and
6. construct the common `MonitoringDataItem` identity and payload.

The generic `DataSource` contract remains available for forecasts, provider APIs that
return complete batches, and other sources that do not fit timestep-oriented monitoring.

### Provider retrieval cardinality remains source-owned

Shared output iteration does not require one provider request per output timestep. A
source may reuse a provider retrieval unit across several outputs:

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

- Move ordinary `DownloadResult` construction into the core source boundary.
- Introduce a monitoring-specific shared iteration path rather than placing monitoring
  assumptions on every `DataSource`.
- Replace source callbacks that return `DownloadResult` with direct retrieval hooks.
- Keep `DownloadResult` as the public return type of `fetch()`.

Acceptance criteria:

- a simple monitoring source does not construct `DownloadResult` or write a lambda;
- provider operations remain lazy until result iteration;
- existing result events, summaries, and cleanup semantics remain tested.

### 2. Delegate timestep generation to d3tools

- Map each supported temporal frequency to the appropriate public d3tools timestep.
- Use `get_timesteps()` or `get_timesteps_like()` for alignment and iteration.
- Remove source-specific calendar loops.
- Test ranges starting and ending inside an aligned timestep and ranges crossing years.

### 3. Add scoped temporary workspaces

- Retain a request-owned root used for deterministic final cleanup.
- Add context-managed child workspaces for item and retrieval-group staging.
- Ensure child scopes clean up on success, provider failure, decoding failure, and
  consumer interruption.
- Document that request-wide staging is exceptional rather than the default.

### 4. Support provider retrieval groups

- Allow a source to group aligned output timesteps by provider retrieval key.
- Acquire each provider unit once and yield all outputs derived from it before cleanup.
- Keep the default path simple for one-asset-per-output sources.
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
- Rework CHIRPS onto the shared monitoring extension point.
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
