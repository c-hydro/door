# DOOR development workflow

This file adapts the user-level `develop-change` workflow to DOOR. It owns branch,
verification, and merge-readiness conventions; architectural and source facts remain in
`ARCHITECTURE.md` and `MIGRATION.md`.

## Branch policy

The current integration branch is `architecture_restructure`. Create implementation
branches from its current local tip unless the user names another base. Use descriptive
names such as `fix/result-logging`, `feature/source-observability`, or
`source/era5-migration`.

Before branching, inspect the worktree and the relationship between the current branch,
the proposed base, and any existing task branch. Stop for direction rather than moving
unrelated changes or guessing when the required work exists only on an unmerged branch.

A request to take a change through a merge-ready branch authorizes local task-branch
creation and commits after the task contract is agreed. It does not authorize pushing,
merging, publishing, deleting branches, changing the default branch, or rewriting
history.

## Task routing

- General features, bug fixes, refactors, and compatibility work use the user-level
  `develop-change` skill.
- Creating or migrating a provider source also uses the repository
  `migrate-door-source` skill. The source skill adds the provider contract and release
  gate; `develop-change` governs preflight, requirements, branching, planning, review,
  commits, and handoff.
- Public API, architecture, dependency, workflow-schema, forecast-model, and
  cross-repository changes require an approved task contract and implementation plan.
- A small unambiguous correction may proceed after a concise contract and plan are
  presented, unless the user requests a checkpoint.

## Authoritative inputs

- `AGENTS.md`: safety, scope, and task routing.
- `ARCHITECTURE.md`: current boundaries and compatibility paths.
- `MIGRATION.md`: current source implementation and support state.
- `docs/tools/source-development.md`: detailed provider implementation contract.
- `.agents/skills/migrate-door-source/SKILL.md`: provider migration workflow.
- `docs/notes/README.md`: routing to historical evidence and remaining durable
  decisions.

Do not treat ignored build products, output, deprecated material, old tests, caches, or
historical next-step statements as current implementation evidence.

## Verification

Use `/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python` for every Python
command. Run focused tests during implementation, followed by the applicable checks
below.

### Full offline change gate

Run the CI-scoped maintained-code lint:

```bash
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m ruff check \
  src/door/core \
  src/door/utils/__init__.py \
  src/door/utils/archives.py \
  src/door/utils/credentials.py \
  src/door/utils/http.py \
  src/door/utils/processes.py \
  src/door/utils/retry.py \
  src/door/sources \
  tests
```

Run the complete offline suite and documentation validation:

```bash
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python -m pytest tests -q
/home/luca/Documents/CIMA_code/workspace_env/.venv/bin/python tools/check_docs.py
git diff --check
```

Run broader Ruff checks when the changed file is outside the maintained-code list, but
distinguish pre-existing legacy findings from regressions caused by the task.

### Package gate

For packaging, dependencies, lazy registration, public exports, or import-lifecycle
changes, also reproduce the package job in `.github/workflows/ci.yml`: build sdist and
wheel, validate distribution metadata, install the wheel in a clean environment, and
verify that minimal imports do not load provider modules.

### Documentation gate

Pass explicit root Markdown files to `tools/check_docs.py` when they change because its
default target is `docs/`. Do not run a production documentation build unless the user
requests a rendered-site check.

### Live-provider gate

Do not run live tests during ordinary verification. Run the relevant live test only
when the task concerns current provider availability, live external format, or the
live-test contract and the required access is authorized. Behavioral source coverage
must pass offline regardless of live results.

## Definition of merge-ready

A branch is locally merge-ready only when:

- every agreed acceptance criterion is implemented and reviewed against the whole diff;
- focused tests and the full offline change gate pass;
- the package or live gate passes when the task requires it;
- authoritative documentation and `MIGRATION.md` remain accurate;
- compatibility impact and intentionally deferred work are reported;
- all task changes are committed and the worktree is clean; and
- the handoff names the integration base, commits, exact checks, omissions, and risks.

Local merge readiness does not claim that remote CI passed. Do not merge or push unless
the user separately authorizes it.
