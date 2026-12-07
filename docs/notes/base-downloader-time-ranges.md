# Base downloader time-range handling

Status: implemented during architecture stabilisation.

## Decision

The shared downloader accepts either:

- a d3tools `TimeRange`; or
- a non-empty sequence containing only `datetime.datetime` values.

A datetime sequence is copied and sorted, then represented by a d3tools `TimeRange`
spanning its earliest and latest values. The caller's sequence is not mutated. A single
datetime is valid and produces a range whose start and end are equal.

Strings, bytes, empty sequences, mixed sequences, and unrelated objects are rejected with
an explicit `TypeError` or `ValueError`. Workflow-level string parsing remains a d3tools
configuration responsibility rather than an implicit behavior of the downloader.

Some sources, especially issue-time products, may find no applicable timesteps inside an
otherwise valid range. This is an expected no-op: the base downloader logs a warning and
returns without entering the download/write loop.

The abstract per-timestep method now documents the same three operational arguments used
by the base implementation: timestep, spatial bounds, and temporary path.

## Documentation follow-up

When the complete documentation is assembled, use this note in:

- the Python API contract for `DOORDownloader.get_data()`;
- workflow guidance explaining that d3tools parses configured date strings;
- troubleshooting guidance for empty issue-time selections;
- the mkdocstrings base-downloader reference.
