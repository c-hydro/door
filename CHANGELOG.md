# Changelog

Notable changes to DOOR are documented here. The project follows
[Semantic Versioning](https://semver.org/).

## [3.0.0a0] - Unreleased

### Added

- Added provider-independent request, capability, item, result, error, and persistence
  contracts for monitoring and forecast data.
- Added lazy provider registration, named dependency extras, shared safe acquisition
  utilities, and release-quality CI and packaging checks.

### Changed

- Python 3.12 and D3tools 3.x are now the supported baseline.
- Shared acquisition utilities are canonical under `door.utils`; `door.transport`
  remains a temporary compatibility namespace.
- The public provider contract is named `DataSource`; `SourceAdapter` remains a
  compatibility alias.

### Security

- Provider operations use bounded retries and timeouts, verified TLS, atomic downloads,
  safe archive extraction, redacted credentials, and argument-list subprocess calls.
