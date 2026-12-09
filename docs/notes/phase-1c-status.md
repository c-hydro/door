# Phase 1C implementation status

Last updated: 2026-12-09

Phase 1C is substantially implemented on `architecture_restructure`, but it is not yet
marked complete. This note is the handoff source of truth for the remaining release work.

The agreed follow-up naming and source-organisation decisions are recorded in
`docs/notes/source-structure-decisions.md`. In particular, shared acquisition helpers
will move from `door.transport` to `door.utils`, and the provider contract will be named
`DataSource` rather than `SourceAdapter` before the first real-source migration.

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

## Verification completed

- Final full suite after the CI and public-export changes: **429 passed**.
- Ruff passes for `src/door/core`, `src/door/transport`, the lazy registry, and all
  active tests.
- `git diff --check` passes.

A local sdist/wheel build was not possible in the shared environment because it does not contain
the `build` frontend; the new clean GitHub Actions job is configured to perform that
check, but has not yet run.

## Remaining before Phase 1C can be marked complete

1. Move the new shared safety modules from `door.transport` into the canonical
   `door.utils` namespace without duplicating their implementations. Update imports,
   public exports, tests, and documentation; retain a temporary re-export only if useful
   during the branch transition.
2. Rename the new provider base contract from `SourceAdapter` to `DataSource`, retaining
   `SourceAdapter` as a compatibility alias while existing internal references are
   updated.
3. Replace the remaining direct, unbounded `requests` calls with the shared HTTP utility:
   JRA (one), EDOGDO (two), ICON ancillary retrieval (one), and CDSE token retrieval
   (one). Add focused mocked tests for each changed operation.
4. Run the new CI workflow and fix any clean-install, extras-resolution, build, wheel,
   metadata, or trusted-publishing dry-run issue it exposes. In particular, confirm that
   the `drops` VCS extra and `pyhdf` resolve on the supported Python 3.12 runner.
5. Inspect the built wheel contents and verify a genuinely minimal environment can
   import `door`, `door.core`, and the canonical shared utilities without provider SDKs.
6. Decide whether the development version remains `3.0.0a0` for the first published
   prerelease and confirm the eventual release tag/default-branch cutover. Publication
   itself is not authorised by Phase 1C implementation work.
7. Re-run the full suite, scoped Ruff check, and `git diff --check`, then update the main
   architecture review to mark Phase 1C complete.

Provider migration and certification remain Phase 3. The remaining legacy adapters are
not stable merely because their imports and shared infrastructure are release-safe.
