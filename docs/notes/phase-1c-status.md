# Phase 1C implementation status

> **Historical phase record.** This note describes the state when Phase 1C closed. Its
> test counts and next-step statements have been superseded. See
> [`ARCHITECTURE.md`](../../ARCHITECTURE.md) and
> [`MIGRATION.md`](../../MIGRATION.md) for current guidance.

Last updated: 2026-12-09

Phase 1C implementation is complete on `architecture_restructure`. This note records the
delivered release foundation, its local verification, and the external release decisions
that remain before publication.

The agreed follow-up naming and source-organisation decisions are recorded in
`docs/notes/source-structure-decisions.md`. In particular, shared acquisition helpers
now live under `door.utils`, and the provider contract is named `DataSource` with
`SourceAdapter` retained as a compatibility alias.

## Completed

- `9902b6a` adds an explicit lazy registry for all 20 legacy source keys. `import door`
  no longer imports concrete provider modules, factory lookup is case-insensitive, and
  legacy provider-class imports remain available lazily.
- `052464f` defines `cima-door` 3.0.0 alpha metadata, the EUPL-1.2 licence expression,
  Python 3.12, `cima-d3tools>=3,<4`, a minimal mandatory dependency set, named provider
  extras, README installation guidance, and metadata regression tests.
- `6454e68` makes the shared FTP/SFTP and API clients lazy and moves authentication or
  connection work out of constructors for CDS, ECMWF Open Data, CDSE, CDSE-S3, HSAF,
  JAXA, and their shared bases. Explicit close/context lifecycle is available.
- `24ba8ee` adds the public `door.transport` safety layer: bounded retry policy,
  verified session-based HTTP, atomic streamed downloads, redacted structured
  credentials, safe tar/zip extraction, atomic gzip/bzip2 decompression, and bounded
  argument-list subprocess execution. The typed `ExternalToolError` is public from
  `door.core`.
- `edfb8d4` adopts the safety layer in the shared legacy URL, credential, archive, CMR,
  and external-tool paths. It removes disabled CMR TLS verification, fixes final-page
  CMR processing, and removes runtime `eval`, `os.system`, and `shell=True`. Static tests
  reject those hazards and `verify=False` in package code.
- `fc9eab6` adds pull-request tests, scoped Ruff enforcement, sdist/wheel build and
  metadata checks, clean-wheel minimal-import verification, artifact upload, and a
  trusted-PyPI publication workflow. The explicit public surface and 3.x deprecation
  policy are recorded in `docs/notes/public-api-compatibility.md`.
- `0649808` moves the shared acquisition implementation into the canonical `door.utils`
  namespace; the subsequent cleanup removes the unpublished `door.transport` shims.
- `b5880bd` names the provider contract `DataSource`, updates internal tests and
  documentation, and retains `SourceAdapter = DataSource` during migration.
- `0b80044` routes all remaining direct `requests` operations through the shared bounded
  HTTP policy. Focused mocks cover JRA, EDOGDO, ICON ancillary retrieval, and CDSE token
  retrieval; a package-wide static test rejects future direct request calls.
- `406da00` aligns CI and release automation with D3tools: `v*` production tags, manual
  TestPyPI dispatch, release-note and tag validation, one validated artifact bundle,
  trusted publication before GitHub Release creation, current action versions, `main`
  branch CI, artifact failure checks, and retirement of the competing legacy workflow.

## Verification completed

- Final full suite: **517 passed**.
- Ruff passes for the CI-enforced core, canonical shared utilities, lazy registry, and
  all active tests.
- `git diff --check` passes.
- The 3.0.0a0 sdist and wheel build locally and pass `twine check`; wheel contents were
  inspected and contain the canonical utilities without cache artifacts.
- A fresh Python 3.12 environment installed the wheel and mandatory dependencies from
  published indexes, imported `door`, `door.core`, and `door.utils`, and loaded no
  concrete provider module.
- Separate Python 3.12 resolution installed and imported the `drops` VCS extra and
  `pyhdf` successfully.

The GitHub-hosted CI, TestPyPI trusted-publishing dispatch, and production trusted
publishing path have not been executed because this work did not authorise pushing the
branch, creating tags, or publishing packages. They remain release-operation gates, not
unfinished Phase 1C implementation.

## Decisions before release or Phase 3

1. Keep `3.0.0a0` as the first prerelease version. Use tag `v3.0.0a0` only after the
   replacement-history branch and repository default-branch cutover are approved.
2. Push the branch and require the new CI workflow to pass before any TestPyPI dispatch.
3. Configure and review the `testpypi` and `pypi` trusted-publishing environments, then
   run manual TestPyPI publication before creating a production tag.
4. Preserve the legacy-history cutover plan: archive/tag the legacy line, select the
   replacement release commit, and change the default branch without merging unrelated
   histories.
5. Begin Phase 3 with one simple monitoring source. Do not treat the remaining legacy
   adapters as stable merely because their imports and shared infrastructure are now
   release-safe.
