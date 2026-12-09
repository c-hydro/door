# Source structure and naming decisions

Date: 2026-12-09

Status: approved as the starting direction for implementation, to be validated against
the first migrated source rather than treated as an irreversible abstraction.

## Shared utility location

The canonical location for shared acquisition utilities will be `door.utils`, not
`door.transport` or `door.infrastructure`. The intended structure is approximately:

```text
door/utils/
├── http.py
├── ftp.py
├── retry.py
├── credentials.py
├── archives.py
└── processes.py
```

The safety contracts already implemented under `door.transport` remain valid: bounded
retries and timeouts, verified TLS, atomic writes, redacted credentials, safe archive
handling, and argument-list subprocess execution. This decision changes their package
organisation, not their behaviour.

Move these implementations into `door.utils` before Phase 1C is closed. Because the
3.0 line has not yet been published, `door.utils` should become the documented canonical
API immediately. A temporary `door.transport` re-export may be retained if it materially
simplifies the branch transition, but it must not create two independent
implementations.

## Public source abstraction

Use `DataSource` as the intuitive public name for the provider implementation contract.
Rename the current `SourceAdapter` class to `DataSource`. Keep
`SourceAdapter = DataSource` as a compatibility alias while internal call sites and
documentation are updated.

The terms have distinct responsibilities:

- `DataSource` implements provider-specific validation, discovery, retrieval, decoding,
  and normalisation, returning a `DownloadResult`;
- `SourceCapabilities` is declarative metadata describing what a data source supports;
- `SourceRegistry` lazily resolves a source key to its `DataSource` implementation; and
- `DOORDownloader` remains the legacy compatibility and workflow-facing interface while
  existing configurations are migrated.

`Downloader` is not the preferred name for the new provider contract because the
contract covers more than file transfer. It remains an intentional compatibility alias
for `DOORDownloader`.

The compatibility flow should be:

```text
legacy get_data(...) call
        ↓
DOORDownloader compatibility translation
        ↓
DownloadRequest
        ↓
DataSource.fetch()
        ↓
DownloadResult
        ↓
d3tools-backed persistence
```

This ensures direct Python callers and legacy workflow callers execute the same provider
implementation.

## Source file organisation

A source does not require separate adapter, capabilities, and decoding files. Begin with
one module when that remains readable:

```text
door/sources/
├── registry.py
├── chirps.py
├── era5.py
└── eobs.py
```

The source class and its `SourceCapabilities` may live together. Split a source into a
package only when its catalogue, request construction, decoding, or normalisation is
large or independently testable. A complex source might then use:

```text
door/sources/cdse/
├── __init__.py
├── source.py
├── catalogue.py
└── decoding.py
```

File count is therefore an implementation consequence, not part of the public contract.

## Transport inheritance

The protocol-based `APIDownloader`, `URLDownloader`, and `FTPDownloader` hierarchy is a
temporary legacy mechanism. New `DataSource` implementations should use composition:
a source owns or receives the HTTP, FTP/SFTP, S3, or provider-SDK client it needs.

Protocol distinctions remain useful in shared utility clients, but they must not define
the identity or inheritance hierarchy of a data source. Retain the existing base classes
until migrated workflow configurations have compatibility wrappers, deprecate them only
after real-source migrations establish the replacement, and remove them only under the
documented major-version deprecation policy.

## Validation point

Apply these decisions to the first simple monitoring-source migration after Phase 1C.
That migration should answer with working code whether `DataSource`, the registry, the
compatibility wrapper, and the one-module source layout are clear in practice. Refine
the internal file split if the source demonstrates a concrete need; do not introduce a
three-file template pre-emptively.
