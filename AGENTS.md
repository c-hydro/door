# DOOR agent guidance

## Scope and architectural direction

- `src/door/` is the implementation source of truth. Use active tests as evidence of
  exercised behaviour; do not present untested intent as a guarantee.
- Preserve unrelated user changes and keep work scoped to this repository unless the
  request explicitly includes d3tools or another sibling repository.
- Read `DOOR_RELEASE_ARCHITECTURE_REVIEW.md` before making architectural, release,
  workflow, forecast, dependency, or source-support changes.
- DOOR deliberately depends on d3tools 3.x for public time, spatial, dataset, and file-I/O
  tools. Do not create parallel DOOR implementations of `TimeStep`, `TimeRange`,
  `BoundingBox`, spatial operations, or `Dataset` behaviour without an explicit decision.
- Keep provider access, discovery, decoding, publication rules, and source-specific
  normalisation in DOOR. Provider logic must not depend on d3tools `WorkflowDefinition`
  or JSON execution internals.
- Keep the dependency direction one-way: DOOR may import d3tools; d3tools must not import
  DOOR.
- Prefer a shared Python path in which `fetch()` returns normalised xarray or pandas
  objects and `get_data()` composes fetching with d3tools-backed persistence. Do not
  implement separate source logic for Python callers and workflows.
- Keep legacy sources available on their legacy branch until migrated. Do not claim that
  a source is supported merely because legacy code or an experimental branch exists.

## Forecast model

- Treat issue time, valid time, lead time, and ensemble member as distinct concepts.
- The canonical forecast representation is a complete model run, normally an xarray
  dataset keyed by issue time with valid time, forecast period, spatial dimensions, and
  optional member dimension inside it.
- Allow an optional exploded representation with one item per valid time, but include
  issue identity so runs cannot overwrite each other.
- Design ensemble identity into forecast APIs from the first implementation, including
  for deterministic sources.
- Prefer `shortest_lead` as the default valid-time selection policy. Keep
  `latest_complete_issue`, `latest_available_issue`, and historical `as_of` semantics
  explicit rather than treating them as equivalent.
- Full dual-time catalogue semantics belong in d3tools. Do not disguise a forecast run as
  an ordinary single-time monitoring dataset.
- Focus initial persistence on NetCDF run cubes and existing GeoTIFF/CSV needs. Zarr is a
  future option, not a current requirement; raw GRIB is normally a staging format.

## Source support, ownership, and credentials

- Classify sources as `stable`, `experimental`, `legacy-only`, or `retired`.
- A stable source requires a named primary owner and backup owner, source documentation,
  mocked provider tests, fixture-based decode tests, and an explicit live smoke-test
  policy.
- Keep source ownership in both path-based `CODEOWNERS` rules and a machine-readable
  source registry. CODEOWNERS routes reviews but does not by itself route scheduled CI
  failures.
- Scheduled live smoke-test failures should create or update a source-specific issue and
  notify the owning GitHub team. Never silently retire or downgrade a source because a
  check failed.
- Make constructors side-effect free. Do not authenticate, connect, scan local files, or
  make provider requests during imports, configuration parsing, or object construction.
- Normalise credentials behind one interface supporting appropriate environment, netrc,
  and provider-native configuration. Never commit or log credentials, tokens, private
  endpoints, or downloaded restricted data.
- Use bounded timeouts and retries, atomic partial downloads, TLS verification, safe
  archive extraction, and argument-list subprocess calls. Avoid `eval`, interpolated
  shell commands, `shell=True`, and unbounded retry loops.
- Avoid GDAL and CDO where reliable Python-wheel alternatives exist. If a supported source
  still requires either tool, isolate it behind an optional dependency, document it, and
  test the missing-dependency error.

## Python environment and checks

- Run Python and Python-based tools through:
  `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python`.
- Use Python 3.12 as the supported baseline, matching d3tools 3.0.
- Prefer focused tests while developing, then run the full active suite when the scope
  warrants it:
  `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q`.
- Run Ruff through the shared environment and run `git diff --check` before handoff.
- Behaviour changes must include or update tests in the same change. Do not weaken or
  delete tests merely to make a change pass.
- Tests must be included in pull-request CI. Provider mocks and synthetic local fixtures
  run in normal CI; real provider smoke tests run only on a schedule or manual dispatch.
- Live source tests have one narrow contract: discover current provider availability for
  every product, variable, qualifier, publication stream, or other provider asset family
  used by the downloader, then verify that the latest advertised assets are reachable
  and retain the expected external format or schema. Retrieve only the minimum content
  needed for those checks. Test decoding details, transformations, aggregation, spatial
  selection, missing-data behavior, retries, events, cleanup, item identity, and
  persistence offline with mocked transports and small synthetic or recorded fixtures.
- Do not run live provider tests as part of routine implementation verification. They
  are comparatively expensive health checks for provider reachability and live format
  compatibility, not code-regression tests. Run them only when the task explicitly
  concerns source health, provider availability, live provider behavior, or changes to
  the live-test contract; otherwise rely on mocked provider and fixture-based tests.
- Add clean sdist/wheel build, installation, minimal-import, and PyPI publication checks
  as release infrastructure is implemented.

## Testing conventions

- Follow the structure and style used by d3tools 3.0: mirror package areas under
  `tests/`, use pytest classes/functions with descriptive names, and separate unit,
  contract, workflow, and live-provider concerns.
- Every stable source should test option validation, request construction, temporal and
  spatial selection, missing-data behaviour, retries, decoding, nodata/scaling,
  normalisation, metadata, and d3tools persistence where applicable.
- Cover those behavioral contracts offline. Do not duplicate the downloader's full
  processing workflow in live tests or rely on historical remote assets as regression
  fixtures.
- Use small synthetic fixtures for GeoTIFF, NetCDF, GRIB, HDF, and tabular formats. Do not
  commit large provider downloads or credentialed responses.
- Treat JSON examples as executable test fixtures. Stable examples must be constructed
  and exercised against mocked providers, not only parsed.
- Distinguish unavailable data, transient transport failure, authentication failure,
  invalid data, and programming errors in both implementation and tests.

## Python docstrings

- Use the system-wide `python-docstrings` skill whenever public Python APIs are added,
  changed, audited, or prepared for documentation.
- Use concise Google-style docstrings consistent with d3tools' mkdocstrings conventions.
- Check docstrings against signatures, implementations, relevant tests, and call sites.
  Document meaningful defaults, return or yield behaviour, exceptions, warnings, side
  effects, persistence, external dependencies, and state changes.
- Treat public definitions throughout the recursive package tree as documentation
  candidates, not only names re-exported from `__init__.py`.
- Do not invent guarantees, conceal surprising behaviour, or document desired behaviour
  as if it were implemented. Report uncertainty and probable defects separately.
- Keep docstring-only tasks limited to docstring edits unless the request explicitly
  authorises implementation or test changes.

## Documentation conventions

- Follow the documentation organisation and tone established in d3tools 3.0 when the
  DOOR documentation site is created or extended.
- Use `docs/tools/` for Python-first narrative guidance, `docs/workflow_orchestration/`
  for JSON workflow configuration and operation, and `docs/reference/` for concise
  module-shaped mkdocstrings pages.
- Keep each fact on one owning page and link to it elsewhere. Reference pages must not
  duplicate tutorials or hand-written signatures.
- Document standalone `fetch()` usage and d3tools-backed workflow usage from the same
  source behaviour.
- Keep the supported-source matrix, optional dependencies, credential mechanisms,
  ownership, smoke-test status, and migration guidance current.
- Add and run a Markdown/documentation validation command modelled on d3tools'
  `tools/check_docs.py`. Do not claim documentation validation until that check exists and
  passes.
- Do not run production documentation builds or previews unless the maintainer requests a
  rendered-site check.

## Packaging and compatibility

- DOOR is intended for public PyPI publication. Keep version metadata, tags, changelog,
  artifacts, and trusted-publishing workflows consistent.
- Keep the minimal package importable without every provider SDK. Put source-specific
  dependencies behind named extras and use lazy source registration.
- Missing optional dependencies must fail only when the relevant source is selected and
  must produce an actionable installation message.
- Minor workflow-schema and source-key improvements are allowed for the new stable line,
  but provide migration notes or a converter where practical.
- Preserve public compatibility aliases unless an approved change explicitly permits
  breaking them.

## Repository hygiene

- Do not use ignored caches, `build/`, `_old_tests/`, `deprecated/`, or generated files as
  current implementation evidence.
- Do not commit, push, merge, delete tracked material, change the default branch, publish,
  or rewrite history unless the request explicitly authorises that action.
- Preserve the legacy-history cutover plan: legacy and replacement histories are separate
  products and should not be joined through an unrelated-history merge.
