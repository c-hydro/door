# Design and implementation notes

This directory contains historical implementation records and a small number of
durable design decisions. It is not the starting point for current work.

Start with:

- [`ARCHITECTURE.md`](../../ARCHITECTURE.md) for current boundaries and execution paths;
- [`MIGRATION.md`](../../MIGRATION.md) for current source status;
- [`AGENTS.md`](../../AGENTS.md) for task routing and verification rules; and
- [`source-development.md`](../tools/source-development.md) when migrating a provider.

## Durable decisions and deferred work

- [`source-structure-decisions.md`](source-structure-decisions.md): approved package,
  naming, composition, and migration decisions reflected in the current architecture.
- [`post-restructuring-backlog.md`](post-restructuring-backlog.md): deliberately deferred
  cross-repository destination-completeness design.
- [`public-api-compatibility.md`](public-api-compatibility.md): compatibility findings
  used by the current facade.

If one of these disagrees with current implementation or `ARCHITECTURE.md`, stop and
report the conflict rather than silently selecting the older text.

## Historical phase evidence

The remaining notes record how individual restructuring slices were planned and
validated. They are useful for rationale and regression archaeology, but their next-step
statements, test counts, and package snapshots are not current instructions:

- `base-downloader-options.md`
- `base-downloader-time-ranges.md`
- `bounds-and-destinations.md`
- `chirps-transition-handoff.md`
- `core-download-contract.md`
- `import-safety.md`
- `output-completeness.md`
- `per-timestep-write-lifecycle.md`
- `phase-1c-status.md`
- `phase-2-status.md`
- `product-and-variable-selection.md`
- `runtime-debugger-safety.md`
- `source-fetch-lifecycle-plan.md`
- `temporary-directory-lifecycle.md`

Do not update a historical note merely to reflect later work. Put current architecture
in `ARCHITECTURE.md`, source progress in `MIGRATION.md`, and new durable decisions in a
focused decision record.
