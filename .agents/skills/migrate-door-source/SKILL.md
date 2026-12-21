---
name: migrate-door-source
description: Migrate or create a provider-backed DOOR DataSource from requirements through a reviewed, tested task branch. Use when the user asks to migrate, add, replace, or substantially revise a DOOR provider source.
---

# Migrate a DOOR source

Follow `AGENTS.md`, then read `ARCHITECTURE.md`, `MIGRATION.md`, and
`docs/tools/source-development.md`. If a user-level development workflow is available,
use it for generic requirements, branching, review, commits, and handoff; this skill is
self-contained when no such workflow is installed.

Build against current contracts in `src/door/core/`. Do not infer the API solely from
existing providers. Use `src/door/sources/_new_source_template.py` as a starting point
and remove instructional material and unsupported example capabilities.

## Run the task lifecycle

Perform read-only preflight before switching branches or editing: inspect the worktree,
current branch, likely integration base, legacy source, active tests, examples, and
current migration state. Preserve unrelated changes and stop if the correct branch base
or safe handling of existing work is ambiguous.

After investigating available evidence, ask one organized set of questions for the
remaining provider and compatibility decisions. Summarize the agreed outcome, observed
and required behavior, compatibility constraints, non-goals, acceptance criteria, and
assumptions. Obtain approval before implementing a provider migration.

Provider migration always requires an explicit user response approving or amending the
presented task contract and implementation plan. A request to migrate a source, finish
everything, or produce a merge-ready branch authorizes carrying out an approved plan;
it does not approve provider requirements, compatibility choices, architecture,
dependencies, or a plan inferred after the request. Present the proposed contract and
plan, ask for approval, and end the turn. Do not treat silence or the original request
as approval.

Create a descriptive task branch from the agreed integration base only after that
explicit approval. Do not branch, edit, or commit before it. The approved end-to-end
request then authorizes local task-branch commits; it does not authorize pushing,
merging, publishing, deleting branches, or rewriting history.

Implement the approved scope with focused tests. Review the complete branch diff against
the contract, run the repository's full offline checks and any source-specific release
gates, and correct failures caused by the task. Commit reviewable, passing units. The
handoff must name the branch and base, commits, behavior and compatibility impact, exact
checks, omissions, risks, and whether the branch is locally merge-ready. Never claim
remote CI or live checks passed unless they actually ran.

## Establish the provider contract

Inspect the legacy implementation, active tests, examples, and any provider material
supplied by the user before asking questions. Record observed behavior separately from
legacy incidental behavior and desired changes. Ask one compact set of questions for
facts or compatibility decisions repository evidence cannot establish:

- canonical source name, aliases, products, and default product;
- monitoring or forecast model, including issue, valid, lead, and ensemble identity;
- variables, units, scaling, nodata, frequencies, aggregations, and defaults;
- temporal coverage, publication latency, and final or preliminary states;
- spatial coverage, CRS, resolution, and server-side subsetting;
- identity qualifiers and operational retrieval controls;
- authentication, endpoints, formats, external tools, and optional dependency group;
- provider retrieval units, missing-data signals, failure modes, and provenance;
- discovery of the newest timestep and asset for every selectable provider stream; and
- compatibility aliases or explicit configuration translation.

Do not invent provider behavior. Refer to credential configuration names, never secret
values or private endpoints. The approved task contract must state which legacy
behavior is preserved, intentionally changed, or not yet verified.

## Plan the migration

Cover these independently reviewable seams:

1. static capabilities and conditional request resolution;
2. provider acquisition, decoding, normalization, absence, and cleanup;
3. live availability discovery;
4. lazy registration and explicit configuration translation;
5. capability, planning, transport, fixture-decode, lifecycle, failure, facade,
   persistence, and offline complete-path workflow tests as applicable;
6. narrowly scoped live availability and external-format health coverage plus a
   genuine live end-to-end test of the complete supported public path;
7. optional dependencies, documentation, ownership, examples, and `MIGRATION.md`; and
8. removal of the source key from the legacy registry only after the new release gate
   passes.

Keep the legacy implementation working until the migrated path has complete evidence.
Do not register the same key as active in both registries.

## Implementation invariants

- Keep capabilities static and provider-independent. Imports, registration,
  construction, and capability inspection perform no provider I/O.
- Implement `_fetch_data()` lazily. Open transports there, stage files beneath
  `context.workspace`, normalize payloads, and provide every required identity field.
- Group requested output timesteps by provider retrieval unit so shared assets and
  connections are not repeatedly acquired.
- Emit `AbsenceEvent` or `WarningEvent` for non-fatal observations. Raise typed
  authentication, transport, decoding, validation, and programming failures.
- Implement `get_last_published_ts()` for every stream required by the agreed health
  policy. Never mark a source stable while it inherits the base `NotImplementedError`.
- Use `_resolve_request()` only for relationships static capabilities cannot express.
- Compose shared clients from `door.utils`; do not extend the legacy downloader
  inheritance hierarchy or write directly to d3tools destinations.
- Keep configuration translation explicit and callable; do not hide legacy field or
  product-name conversion inside retrieval.

## Migration release gate

Before calling the source migrated, verify as applicable:

- capabilities, defaults, validation, aliases, and registration;
- request planning for every supported product, variable, frequency, aggregation,
  qualifier, publication state, and provider stream;
- successful identity, metadata, normalization, provenance, and persistence;
- expected absence versus typed failure behavior;
- bounded retry, cleanup, early closure, and optional-dependency failure;
- mocked provider contracts and small synthetic or recorded decode fixtures;
- direct source, public facade, offline d3tools workflow, and compatibility paths;
- availability discovery for every selectable provider stream;
- a narrow live health test for current availability and external format;
- a genuine live end-to-end test that starts from maintained JSON and verifies saved
  output, or exercises the complete supported public path when persistence is not
  supported;
- minimal package import without loading provider modules; and
- synchronized registration, legacy removal, extras, documentation, examples,
  ownership policy, health workflow, and `MIGRATION.md`.

Passing technical tests does not by itself justify `SupportStatus.STABLE`. Stability
also requires the ownership, documentation, offline evidence, and live-health policy
defined in `MIGRATION.md`.
