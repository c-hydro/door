# Public API and compatibility policy

DOOR 3 exposes three deliberate public surfaces:

- `door.core` contains the provider-independent request, capability, item, result,
  persistence, data-source, and typed-error contracts;
- `door.utils` contains shared credential, retry, HTTP, archive, and external-tool
  utilities for provider implementations; and
- the package root exposes the composition-only `DOORDownloader`, its `Downloader`
  alias, the transitional `LegacyDownloader`, source discovery, and lazy legacy
  provider-class exports during migration.

Both `door.__all__` and `door.core.__all__` are explicit. Importing `door` does not load
concrete provider modules. Accessing a legacy provider class at the package root or under
`door.legacy_sources` loads only that provider's module and reports its required optional
dependency group if loading fails.

The new facade is implemented in `door.core.downloader`; `door.base_downloaders` is
reserved for the legacy class hierarchy. The package-root exports remain the supported
user-facing imports.

## Deprecation rules

Compatibility names remain functional throughout the 3.x line unless retaining one
would conceal a security or data-integrity defect. A compatibility name must not be
removed without all of the following:

1. a documented replacement;
2. a runtime `DeprecationWarning` for at least one released minor version;
3. an entry in the release notes and migration guide; and
4. removal in a subsequent major release.

The legacy provider classes inherit `LegacyDownloader` and are compatibility
interfaces, not evidence that their
sources are stable. Individual sources receive support guarantees only after they meet
the source-contract, fixture, documentation, ownership, and smoke-test requirements.
No removal warning is emitted yet because provider migrations and their final
replacements belong to later phases.

The `Downloader` name is an intentional alias of `DOORDownloader`.
`DOORDownloader.from_options()` returns a facade for migrated sources and a
`LegacyDownloader` instance for unmigrated sources; direct facade construction never
changes type. Direct imports from provider implementation modules remain possible but
are not a stable extension point; new provider code should implement the
`door.core.DataSource` contract.
`SourceAdapter` is retained as an identity-preserving compatibility alias during the
pre-release migration.
