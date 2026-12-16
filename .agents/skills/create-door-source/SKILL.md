---
name: create-door-source
description: Create or revise a provider-backed DataSource adapter in DOOR, including capabilities, lazy retrieval, events, availability discovery, registration, and focused tests.
---

# Create a DOOR source

Build against the current contracts in `src/door/core/`; do not infer the API solely
from existing providers. Start from `src/door/sources/_new_source_template.py`, then
remove instructional material and unsupported example capabilities from the result.

## Establish the provider contract

Inspect provider specifications or implementations supplied by the user. Collect the
facts below before coding. Ask one compact set of questions for facts that repository
evidence cannot establish; do not invent provider behavior.

- Canonical source name, aliases, product names, and default product.
- Monitoring or forecast time model.
- Variables, units, temporal frequencies, aggregation methods and defaults.
- Temporal coverage, publication behavior, and final/preliminary states.
- Spatial coverage, CRS, resolution, and server-side subsetting support.
- Identity qualifiers and operational retrieval options.
- Authentication, endpoints, formats, and required project extra.
- Missing-data signals, failure modes, and expected provenance.
- How to discover the newest timestep and asset for every selectable provider stream,
  including each product, variable, qualifier, publication state, and provider format
  family used by the downloader.
- Whether compatibility configuration translation is required.

Separate confirmed facts from decisions awaiting the user. Refer to credential
configuration names and never embed secrets or private endpoint values.

## Implement

- Keep capabilities static and provider-independent. Module import, source
  construction, and capability inspection must perform no provider I/O.
- Declare singular `SourceCapabilities.time_model`. Map variables to supported
  aggregation methods and put defaults in `default_aggregations`.
- Put reusable provider facts in source-local constants and keep imports focused.
- Implement `_fetch_data()` lazily. Open and close transports there, stage files in
  `context.workspace`, normalize payloads, and provide every required identity field.
- Emit `AbsenceEvent` or `WarningEvent` for non-fatal observations. Raise typed
  provider or validation errors for failures; events are emitted, not raised.
- Implement `get_last_published_ts()` for every stable source. It must discover live
  availability for the resolved stream. Do not mark a source `SupportStatus.STABLE`
  while it inherits the base `NotImplementedError` behavior.
- Override `_resolve_request()` only for relationships static capabilities cannot
  express.
- Add lazy loading and registration in `src/door/sources/__init__.py`. Preserve
  compatibility aliases; add a configuration translator only when required.

## Verify

Add focused tests for capabilities and defaults, registration, successful item
identity and metadata, events, error translation, availability discovery, and
resource cleanup as applicable. Mock provider boundaries for all behavioral tests and
use small synthetic or recorded fixtures for decoding and normalization. Keep live tests
separately marked and narrowly limited to discovering current availability for every
provider stream used by the source, opening the latest advertised assets, and checking
their expected external format or schema. Live tests must not duplicate transformation,
aggregation, spatial selection, missing-data, retry, event, cleanup, identity, or
persistence tests. Before declaring a source stable, update the end-to-end release gate
and add the required offline end-to-end workflow and live availability/format health
tests.

Use the Python environment configured for the checked-out project and follow any
repository-local contributor or agent instructions. Invoke Python tooling through that
environment (for example, `python -m pytest` and `python -m ruff`) rather than assuming
a workstation-specific interpreter path. Run focused tests first, then the full suite
when warranted, and run `git diff --check` before handoff. Report uncertain provider
facts instead of presenting guarantees.
