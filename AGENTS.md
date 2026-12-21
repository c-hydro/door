# DOOR agent guidance

## Start here

- `src/door/` is the implementation source of truth. Tests establish exercised
  behaviour; do not present untested intent as a guarantee.
- Read `ARCHITECTURE.md` for architectural, public-API, workflow, forecast,
  dependency, persistence, or compatibility work.
- For implementation work, inspect current behavior before resolving requirements,
  agree on material product and compatibility decisions before editing, and verify the
  completed change against its acceptance criteria.
- For provider creation or migration, use the repository `migrate-door-source` skill.
  The detailed maintainer contract is
  `docs/tools/source-development.md`.
- `DOOR_RELEASE_ARCHITECTURE_REVIEW.md` and phase records under `docs/notes/` are
  historical evidence. Do not treat their progress statements or next steps as current;
  `docs/notes/README.md` indexes the durable decisions that remain relevant.
- Preserve unrelated user changes and keep work inside this repository unless the
  request explicitly includes d3tools or another sibling repository.

## Architectural invariants

- DOOR owns provider discovery, access, decoding, publication rules, and source-specific
  normalisation. D3tools owns shared time, spatial, dataset, file-I/O, and workflow
  concepts.
- The dependency direction is one-way: DOOR may import d3tools; d3tools must not import
  DOOR. Provider code must not depend on d3tools workflow parsing or execution internals.
- Direct Python and workflow callers must use the same provider implementation:
  `fetch()` returns normalised items and `get_data()` composes that result with
  d3tools-backed persistence.
- New provider implementations use `DataSource` under `src/door/sources`; do not extend
  the legacy downloader hierarchy. Keep a legacy source available until its migration
  release gate passes.
- Registration, imports, configuration parsing, construction, and capability inspection
  perform no authentication, filesystem scanning, or provider I/O.
- Treat issue time, valid time, lead time, and ensemble identity as distinct. Forecast
  support remains experimental; full dual-time catalogue semantics belong in d3tools.
- Preserve public compatibility aliases and workflow behaviour unless an approved
  change explicitly permits a break.

## Security and source support

- Never commit or log credentials, tokens, private endpoints, restricted downloads, or
  private provider responses.
- Use bounded timeouts and retries, verified TLS, atomic downloads, safe archive
  extraction, and argument-list subprocess calls. Avoid `eval`, `shell=True`,
  interpolated shell commands, and unbounded retries.
- Put provider-specific dependencies behind named extras and load provider modules
  lazily. Missing extras must fail only when the selected source is used and must report
  an actionable installation command.
- Classify sources as `stable`, `experimental`, `legacy-only`, or `retired`. Registry
  presence alone is not a stability claim. Stable acceptance requirements are defined
  in `MIGRATION.md` and `docs/tools/source-development.md`.
- Live tests check provider availability and external format with minimal retrieval.
  Test transformations, selection, absence, retries, identity, cleanup, and persistence
  offline with mocks and small fixtures.
- Creating a source or changing its request, availability, retrieval, decoding,
  normalization, identity, facade, or persistence behavior requires adding or updating
  both its offline complete-path test under `tests/workflows` and its genuine live
  end-to-end test under `tests/live`. Monitoring sources with persistence must exercise
  maintained JSON through real retrieval and saved output; sources without persistence
  must exercise their complete supported public path.

## Python environment and verification

- Run Python and Python-based tools through
  `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python`.
- Python 3.12 is the supported baseline.
- Prefer focused tests while developing. Run the full offline suite when scope warrants:
  `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q`.
- Run Ruff over the CI-scoped maintained paths and run `git diff --check` before
  handoff. Documentation changes must pass
  `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python tools/check_docs.py`.
- Do not run live provider tests unless the task explicitly concerns live health,
  provider behaviour, or the live-test contract.
- Behaviour changes require tests. Do not weaken or remove tests merely to make a
  change pass. Treat stable JSON examples as executable fixtures.

## Documentation and docstrings

- Use concise Google-style docstrings. When public Python APIs are added, changed, or
  audited, use the system `python-docstrings` skill and verify documentation against
  signatures, implementation, tests, and call sites.
- `docs/tools/` owns Python-first guidance;
  `docs/workflow_orchestration/` owns JSON workflow operation; future
  `docs/reference/` pages should remain concise module-shaped API references.
- Keep each fact on one owning page and link to it elsewhere. Do not document desired
  behaviour as implemented behaviour.
- Do not run production documentation builds or previews unless the maintainer requests
  a rendered-site check.

## Repository and release hygiene

- Do not use ignored caches, `build/`, `dist/`, `output/`, `_old_tests/`, `deprecated/`,
  egg-info, or generated files as current evidence.
- Do not commit, push, merge, delete tracked material, publish, change the default
  branch, or rewrite history unless the request explicitly authorises it.
- The legacy and replacement Git histories are separate products. Do not join them
  through an unrelated-history merge.
- Keep version metadata, changelog, tags, built artifacts, and trusted-publishing
  workflows aligned when release work is explicitly requested.
