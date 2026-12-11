# Phase 2 implementation status

Phase 2 connects the provider-independent core contract to the public
`DOORDownloader` facade and the existing d3tools workflow shape. Work is split into
small commits that preserve the legacy provider lifecycle until individual sources are
migrated in Phase 3.

## Request model reconciliation

`DownloadRequest` no longer contains a source selector. Source selection happens before
request construction, when the facade resolves a registered `DataSource`. Static source
capabilities still describe canonical keys and aliases for that routing step, while
result item identities retain their source provenance.

Removing the field also removes source matching from
`SourceCapabilities.validate_request()`: a request reaching that method is already
bound to the selected source. Product, variable, qualifier, representation, temporal,
and spatial validation remain provider-independent and unchanged.
