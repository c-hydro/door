# Post-restructuring architecture backlog

This note records cross-cutting cleanup that is intentionally deferred until the initial
source migrations have exercised the new contract. Items here are not blockers for
migrating the first monitoring sources unless a migration exposes a correctness defect.

## Delegate destination completeness cases to d3tools

The current `door.core.completeness.destination_cases()` helper preserves the previous
`get_last_ts()` behavior by expanding request identity across variables, reductions,
destination tiles, publication states, and qualifiers. It was sufficient to prove the
Phase 2 facade, but it hard-codes catalogue dimensions that properly belong to the
destination and d3tools case model.

After the restructuring and initial source migrations:

1. inspect the exercised output identity dimensions across migrated monitoring sources;
2. design a d3tools-owned API using `d3tools.cases` to expand declarative expected-output
   identity into concrete destination catalogue cases;
3. let DOOR describe expected output identity without knowing which dimensions a
   destination uses for partitioning;
4. let the destination calculate the earliest complete timestep across those cases;
5. reduce `destination_cases()` to a thin compatibility adapter or remove it after all
   callers migrate; and
6. add coordinated DOOR and d3tools tests for arbitrary qualifiers such as processing
   version, resolution, consolidation level, partition, publication state, and future
   ensemble identity.

Until then, do not add source-specific qualifier names or additional hard-coded case
dimensions to `destination_cases()`. Request qualifiers may pass through generically,
and providers must not depend on the helper's internal case layout.
