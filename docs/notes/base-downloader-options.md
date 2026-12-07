# Base downloader option handling

Status: implemented during architecture stabilisation.

## Decision

Downloader option resolution must be deterministic and must not mutate either class
defaults or caller-owned configuration mappings.

`DOORDownloader.check_options()` now constructs a fresh configuration for every call:

- nested dictionaries, lists, tuples, and sets are copied;
- accepted user values override copied defaults;
- unknown keys retain the compatibility behaviour of being warned about and ignored;
- invalid non-mapping values raise `TypeError`;
- built d3tools dataset-like objects exposing `get_key()` retain their identity rather
  than being deep-copied.

`DOORDownloader.set_options()` applies the checked copy to the instance. Mutating an
instance option after construction therefore does not alter `default_options`, another
downloader instance, a workflow configuration dictionary, or a subsequent run.

## Why this is foundational

Many downloader defaults contain mutable variable, aggregation, or product structures.
Shared references made behaviour depend on which downloader ran first and allowed JSON
workflow configuration to be modified while it was being built. Stable configuration is
required before provider APIs and the standalone `fetch()` path can be restructured.

## Documentation follow-up

When the full documentation site is assembled, incorporate this contract into:

- the Python API discussion of downloader construction and options;
- workflow configuration guidance;
- the base downloader reference generated through mkdocstrings;
- troubleshooting guidance for ignored option names and invalid option types.
