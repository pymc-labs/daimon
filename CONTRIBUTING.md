# Contributing

Thanks for considering a contribution to daimon. This document covers dev
environment setup, the quality gates every PR must keep green, and what we
look for in a pull request.

## Repo tour

- `packages/core/` — `daimon-core` library. Owns schema (Alembic migrations),
  stores, Managed Agents helpers, and the turn pipeline. No adapter imports.
- `packages/adapters/cli/` — `daimon` binary (Typer CLI).
- `packages/adapters/{mcp,discord,slack,teams,scheduler}/` — platform adapters. Each
  owns one platform's I/O, rendering, and auth; adapters never import from
  each other.
- `packages/mux/` — provider-agnostic managed-agent interface.
- `packages/testing/` — shared test fixtures/harness.
- `apps/notebook-host/` — standalone marimo notebook host service.
- `apps/report-host/` — standalone report host service.
- `plugin/` — Claude Code plugin (commands and skills).
- `defaults/` — YAML sources for seeded agents, environments, and skills.
- `docs/` — operator documentation, published as the docs site. Shipped
  behaviour only; plans and designs go in issues.
- `architecture.toml` — the areas of the code (each one's folder, purpose and
  public API) and the glossary. `scripts/generate_architecture.py` writes a
  guide, `AGENTS.md` with `CLAUDE.md` linked to it, into each area's folder and
  builds `docs/code-map.md`. Edit the file, never a generated guide.

Dependency rule (enforced by `import-linter` in CI):

- `daimon.core` must not import `daimon.adapters.*`.
- `daimon.adapters.X` must not import `daimon.adapters.Y`.
- `daimon.core._models` (the ORM schema) is private to `daimon.core.stores.**`
  and `daimon.core.defaults.**`. Stores map ORM rows to Pydantic models at the
  boundary; callers never see a session object.

## Dev setup

```bash
uv sync --all-extras --all-packages
docker compose up -d postgres
docker compose exec postgres createdb -U daimon daimon_test_nc_dev
DAIMON_DATABASE_URL=postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test_nc_dev \
  uv run alembic upgrade head
export DAIMON_DATABASE__TEST_URL=postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test_nc_dev
uv run pytest
```

Tests run against a real Postgres, not an in-memory fake. Session-scoped fixtures
create process-owned schemas (`test_w<pid>_<nonce>`) and drop them at teardown;
every ORM table in a schema is wiped before each test. Because the schema
name carries the worker's pid, concurrent workers isolate their tables within
the owned local database. Use your configured Postgres credentials and a
`daimon_test_nc_<name>` database for each worktree. Shared fixtures skip plain
local `daimon_test` outside GitHub Actions CI; a green run against that name
does not exercise those database tests. CI alone admits `daimon_test` with
both `GITHUB_ACTIONS=true` and `CI=true` and a registered process-owned schema.
Remote databases and URL query overrides are refused before I/O.
A test whose sessions really commit, or that needs several independent
connections, requests `db_committing_engine`: a pooled engine like production's.
It fails the test that leaves session state on a pooled connection (a `SET`, a
temp table, a `LISTEN`, an advisory lock). Use `db_nullpool_engine` for code that
runs `asyncio.run` per call or takes session-level advisory locks, and set
`DAIMON_TEST_NULLPOOL=1` to run everything on one connection per checkout.
`packages/testing/README.md` has the isolation contract.
Mark a test that runs its own DDL with `@pytest.mark.fresh_schema` to give it the worker's
reusable DDL schema instead: its transaction is rolled back, and a test that commits DDL gets
the schema rebuilt for the next one (`DAIMON_TEST_FRESH_SCHEMA=1` gives each such test a
private throwaway schema). Run `scripts/db/sweep_test_schemas.py` to reclaim schemas left
behind by a killed run.

Install pre-commit hooks once, so ruff and the quick checks run on every commit
and `daimon-check` (below) runs before every push. A clone made before the push
hook was added runs this once more:

```bash
uv run pre-commit install
```

## Quality gates

Every PR must keep these four green:

```bash
uv run pytest                              # tests (needs Postgres, see above)
uv run basedpyright                        # strict type checking
uv run ruff check . && uv run ruff format --check . # lint + format
uv run lint-imports                        # package boundary contracts
```

basedpyright runs in strict mode project-wide — new code should carry precise
types rather than `Any`. `reportDeprecated` and `reportPrivateImportUsage` are
off for the code that exists. A new subpackage is stricter: the change that
creates it adds an `executionEnvironments` entry in `pyproject.toml` that turns
those two back on and adds `reportAny` and `reportExplicitAny`.

Before a push, `daimon-check` runs these checks on only what your branch changes
since its merge base with `origin/main`: ruff, basedpyright on each changed
package's source folder, import-linter, the ratchet, the type ratchet on changed
tests, the generator checks whose inputs changed, and the tests for the changed
files (database tests skip; CI runs them). It takes the list of files from your
commits. The two ratchets read those commits; the other checks read the files on
disk, so with uncommitted changes it prints a notice saying so. The pre-push
hook checks the branch you have checked out, whichever branch you push, and
pre-commit sets unstaged edits aside while it runs. `daimon-check` prints one
line per finding, with the rule, the `file:line` and the fix, and exits 1 if
there is any:

```bash
uv run daimon-check                        # what this branch changes
uv run python scripts/ratchet.py --base origin/main  # the ratchet alone
```

The ratchet compares your commits with the merge base, so old code never fails
until you change it. A new function stays within 80 lines, complexity 15
(`[tool.ruff.lint.mccabe]`) and 6 parameters. An old function may not cross a
limit, and one already over a limit may not grow in complexity or by more than
5 lines. New code adds no `Any`, `cast(` or `# type: ignore`, and a file may not
gain loose dicts (`dict[str, Any]`), `anthropic` imports or
`mock.patch("daimon...")` strings. A new file stays under 800 lines (aim for
600). A function moved to another file through a move map
(`scripts/codemods/moves/*.json`, keys `name` or `path::name`), or gone from
its old file, is measured against its old self and brings its loose dicts and
`anthropic` imports with it. A new file keeps an `anthropic` import that the old
file of a function the map moved into it had.
An adapter may name its own platform's SDK types; elsewhere only mux and the
named SDK-client ports do. `scripts/type_ratchet.py` type-checks tests in
standard mode (`pyrightconfig.tests.json`): a test file may not gain errors, and
a new one has none. On a pull request, CI's `lint` job runs the ratchet and the
type ratchet (on the test files the pull request changes) as warnings. The full
rules for new, moved and ported code, and the reasons for them, are in
`decisions/0001-rules-for-new-code.md`.

CI runs those four across its jobs. Its `lint` job also runs the repo's own
linters — `scripts/lint_discord_modals.py` for Discord modal conventions,
`scripts/lint_anti_patterns.sh` for test anti-patterns, plus the migration
marker and leakage linters described below — and checks that the generated
`.env.example` still matches the code, that each area's guide still matches
`architecture.toml`, and that the changelog fragments are well formed:

```bash
uv run python scripts/generate_env_example.py --check # .env.example
uv run python scripts/generate_architecture.py --check # AGENTS.md guides
uv run python scripts/changelog.py check              # changes/*.md
```

The guide check also fails a subpackage directly in `daimon/core/` that has no
entry in `architecture.toml`, so a new subpackage adds its entry in the same
pull request and commits the guide the script writes. Each guide's `CLAUDE.md`
is a symlink, so a Windows checkout needs `git config core.symlinks true` or WSL.

The configuration, features, code map and MCP tools pages are built from the
code by the docs workflow and never committed, so a change to a settings field's
`Field(description=...)`, the feature registry, `architecture.toml` or an MCP
tool's docstring needs no page edit. Run `scripts/generate_config_reference.py`,
`generate_feature_reference.py`, `generate_architecture.py` and
`generate_mcp_tool_catalogue.py` to preview them under `docs/`. `CLAUDE.md` says
which hand-written page a change belongs on and how to write it;
`scripts/check_docs.py` keeps those pages within their length budgets.

MCP tool schema snapshots are one JSON file per tool under
`packages/adapters/mcp/tests/__snapshots__/`; never commit an `.ambr` file there.
Regenerate with `uv run pytest packages/adapters/mcp/tests/test_tool_schema_snapshot.py
--snapshot-update` (not under `-n auto`) and review the diff.

CI's `conventions` job (`scripts/check_conventions.py`) enforces the changelog,
migration and generated-page rules in `CLAUDE.md`; each failure names the section.

CI splits the Postgres-backed pytest run into parallel jobs, and the largest
suites (`core`, `mcp`, `discord`) into shards by test file with
`-p daimon.testing.ci_shard --ci-shard-by=file --ci-shard-suite=S --ci-shard-index=N --ci-shard-count=M`.
Files are placed longest-first on the least-loaded shard using the per-file
seconds in `packages/testing/daimon/testing/ci_durations.json`; a file missing
from it still runs, on the shard its path hashes to. Refresh the table from a
run's junit artifacts with `uv run python scripts/generate_ci_durations.py --run <run-id>`;
it writes only the suites split over more than one shard.
Each job runs `-n 4 --dist worksteal` (the four vCPUs of a hosted runner;
Discord keeps `-n 2`), so a failure names the failing area in the job list. Add
a shard by adding a leg to `pytest-db` in `MATRICES` in `scripts/ci/plan.py`
(or to the `pytest-discord` matrix in `.github/workflows/ci.yml`). The `shard-check` job
runs `uv run python scripts/check_ci_shards.py`, which collects each split suite
once (`--collect-only`, no database), places its files the way CI will, and
fails if a shard is empty or the shards omit or repeat a test, so a new test
file lands in exactly one shard without any edit. It also fails when a split
suite has no entries in the table, because then every file of that suite is
placed by path hash and the shards drift out of balance.

A pull request runs only the jobs its changed files need: `scripts/ci/plan.py`
maps each path to the suites that cover it and starts only their jobs and matrix
legs; main runs everything. A path
the planner does not know runs every job. A test that reads a file outside its
own package, such as a manifest under `docs/`, needs that file in the planner's
`FILES`; `tests/test_ci_plan.py` flags the reads it can find.

The pre-commit hooks from the setup above run the linters and the generator
checks on `git commit`; `pytest` stays a manual step.

`tests/platform_contract/` checks every Slack and Discord payload offline, and against the real
platform validators when you opt in with `pytest -m platform_contract` and QA bot tokens (see its
README); the opt-in half never runs in CI.

### Production comments

Explain invariants and causal reasons in product comments and docstrings. Keep
ticket numbers, review rounds, lane names and checklist labels in commit or PR
provenance.

### Migrations

Each file under `packages/core/alembic/versions/` declares two docstring lines:

- `downgrade: safe | destructive | unsupported`: `downgrade()` reverses
  cleanly, loses data, or raises `NotImplementedError`.
- `schema: expand | contract`: `expand` only adds new tables, nullable or
  defaulted columns, non-unique indexes (concurrently on existing tables), new
  functions, or triggers and policies on new tables, and sets `lock_timeout`
  before touching or referencing an existing table. Everything else, backfills
  and replaced functions included, is `contract`.

`alembic revision` writes `TODO-declare` placeholders that fail
`scripts/lint_migrations.py` (pre-commit and CI) until replaced; the lint
checks both lines against the code.

The chain is linear and `packages/core/alembic/head.txt` names its head. After
you merge or rebase `main`, run `uv run python scripts/rechain_migrations.py`:
it renumbers your branch's new migrations onto `main`'s head, updates the files
you changed that mention them, and rewrites `head.txt`. From a fork, pass
`--base upstream/main` (your fork's `main` may be stale). CI runs it with `--check`.
A migration ships in the same PR as the code that uses it; a `contract`
migration must not remove or change anything the previous release still uses.

### Designators in comments

Comments and test names cite short ids: `D-14` is an architecture decision,
`T-05-04a` a threat-model item, `SYNC-03` and friends a requirement. They
are traceability anchors, not tickets you need access to — the sentence
around one always states the rule it stands for, and that sentence is the
part that has to hold. Keep an id when you move the code it annotates;
never add one for a rule you have not written down in prose.

`scripts/lint_designators.sh` (pre-commit and CI) guards the other
direction: this repository is public, so it must not name the maintainers'
private planning repository, production hostnames or cloud project ids, or a
person's home directory. Describe the behaviour instead, and use neutral
example names such as "Acme" or `example-client` in skills and tests.

The lint also reads a private list of names that must never appear, one
regular expression per line, matched case-insensitively between
non-alphanumeric characters. It comes from outside the repository: the
`DAIMON_LINT_DENYLIST` variable (the CI secret of that name), a file named by
`DAIMON_LINT_DENYLIST_FILE`, or `~/.config/daimon/lint-denylist`. Without one
the lint skips that rule and says so; `DAIMON_LINT_DENYLIST_REQUIRED=1`
makes that a failure. No rule prints a listed name: hits print as
`file:line`, and a path containing one is withheld.

## Pull request expectations

- Keep diffs focused: one logical change per PR.
- Add or update tests for any behavior change. Prefer real assertions with
  descriptive messages over asserting on shape alone.
- Match the existing code style; don't reformat or refactor unrelated code
  in the same PR.
- Describe what changed and why in the PR description. Link any related
  issue.
- Add a `changes/<topic>.md` fragment for anything a user can notice; do not
  edit `CHANGELOG.md`.
- Make sure the quality gates above pass locally before requesting review.
