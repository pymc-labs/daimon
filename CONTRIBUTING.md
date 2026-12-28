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

Dependency rule (enforced by `import-linter` in CI):

- `daimon.core` must not import `daimon.adapters.*`.
- `daimon.adapters.X` must not import `daimon.adapters.Y`.
- `daimon.core._models` (the ORM schema) is private to `daimon.core.stores.**`
  and `daimon.core.defaults.**`. Stores map ORM rows to Pydantic models at the
  boundary; callers never see a session object.

## Dev setup

### Tools you need

| Tool | Used for |
| --- | --- |
| [uv](https://docs.astral.sh/uv/getting-started/installation/) | Installs Python 3.12 and manages workspace dependencies |
| Docker with Compose | Runs local Postgres |
| Bash and Make | Run the setup and test commands |
| Node 24 | Web app only. Run `npm ci` and `npm test` in `web/` |
| [ripgrep](https://github.com/BurntSushi/ripgrep) | Harness tests in `apps/harness` |

### Set up

```bash
make dev-setup
make test PYTEST_ARGS="-q packages/door"
```

`make dev-setup` creates a local `.env` if needed, syncs the workspace, starts
Postgres and installs the git hooks. If you already have an `.env`, set
`POSTGRES_PASSWORD`, `DAIMON_MCP__JWT_SECRET` and `DAIMON_MCP__PUBLIC_URL` there.
If port 5432 is taken, set `POSTGRES_PORT` in `.env`, and export
`DAIMON_DATABASE__TEST_URL` with that port before `make test`.

`make test` creates the test database if missing,
migrates it and runs pytest. Pass a selection with
`make test PYTEST_ARGS="-q tests/test_changelog.py"`. For a different port,
credentials or worktree name, export `DAIMON_DATABASE__TEST_URL` first.
The example below shows the default. To use pytest directly, source the
helper from Bash so it exports the URL for the rest of the session.

```bash
export DAIMON_DATABASE__TEST_URL=postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test_nc_dev
source scripts/setup-test-db.sh
uv run pytest
```

`make up` builds and starts the stack. `make migrate` runs
`uv run alembic upgrade head` against the application database selected by
`DAIMON_DATABASE_URL` or `DAIMON_DATABASE__URL` in your shell.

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

`make dev-setup` installs the git hooks so the gates below run automatically
when you commit and push. To refresh the hooks on an existing checkout, run
the install command again.

```bash
uv run pre-commit install
```

## Quality gates

Use `make lint` for Ruff and import checks, `make typecheck` for Pyright and
`make check` for both plus `make test`. Every PR must pass these checks.

```bash
uv run pytest                              # tests (needs Postgres, see above)
uv run pyright                             # strict type checking
uv run ruff check . && uv run ruff format --check . # lint + format
uv run lint-imports                        # package boundary contracts
```

Pyright runs in strict mode project-wide — new code should carry precise
types rather than `Any`.

CI runs those four across its jobs. Its `lint` job also runs the repo's own
linters — `scripts/lint_discord_modals.py` for Discord modal conventions,
`scripts/lint_anti_patterns.sh` for test anti-patterns, plus the migration
marker and leakage linters described below — and checks that the generated
`.env.example` still matches the code, and that the changelog fragments are
well formed:

```bash
uv run python scripts/generate_env_example.py --check # .env.example
uv run python scripts/changelog.py check              # changes/*.md
```

The configuration, features and MCP tools pages are built from the code by the
docs workflow and never committed, so a change to a settings field's
`Field(description=...)`, the feature registry or an MCP tool's docstring needs
no page edit. Run `scripts/generate_config_reference.py`,
`generate_feature_reference.py` and `generate_mcp_tool_catalogue.py` to preview
them under `docs/`. `AGENTS.md` says which hand-written page a change belongs
on and how to write it; `scripts/check_docs.py` keeps those pages within their
length budgets.

MCP tool schema snapshots are one JSON file per tool under
`packages/adapters/mcp/tests/__snapshots__/`; never commit an `.ambr` file there.
Regenerate with `uv run pytest packages/adapters/mcp/tests/test_tool_schema_snapshot.py
--snapshot-update` (not under `-n auto`) and review the diff.

CI's `conventions` job (`scripts/check_conventions.py`) enforces the changelog,
migration and generated-page rules in `AGENTS.md`; each failure names the section.

The `Rules check` workflow (`scripts/ci/rules_check.py`) has a model read each pull request
from a branch of this repository against `AGENTS.md` and this page. It keeps one comment up
to date, with the rule, the file and the line of each finding, and posts nothing when it finds
nothing. When it could not check a push, the comment says why. It is advice: fix a finding, or
leave it when it is wrong. Drafts and forks are skipped.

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
a shard by adding a leg to `pytest-db` or `pytest-db-settled` in `MATRICES`
in `scripts/ci/plan.py` (or to the `pytest-discord` matrix in
`.github/workflows/ci.yml`). The `shard-check` job
runs `uv run python scripts/check_ci_shards.py`, which collects each split suite
once (`--collect-only`, no database), places its files the way CI will, and
fails if a shard is empty or the shards omit or repeat a test, so a new test
file lands in exactly one shard without any edit. It also fails when a split
suite has no entries in the table, because then every file of that suite is
placed by path hash and the shards drift out of balance.

A pull request runs only the jobs its changed files need: `scripts/ci/plan.py`
maps each path to the suites that cover it and starts only their jobs and matrix
legs. The one exception is the door package's tests, which run on every
pull request: they check the frozen door contract and replay its recorded examples.
A path the planner does not know runs every job. A test that reads a file outside its
own package, such as a manifest under `docs/`, needs that file in the planner's
`FILES`; `tests/test_ci_plan.py` flags the reads it can find.

A merge skips the tests that its pull request already passed on the same files
(`scripts/ci/tested_tree.py`) and runs everything otherwise; main also runs
everything once a night. Staging takes a merge without waiting for its tests.

The pre-commit hooks from the setup above run the quick linters and the generator
checks on `git commit`, and pyright and import-linter, which read the whole project
and take two to three minutes, on `git push`; `pytest` stays a manual step. If you
installed the hooks before the push stage existed, run `uv run pre-commit install` again:
until then both checks are skipped without a warning, and only CI runs them.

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
you changed that mention them, and rewrites `head.txt` and `hashes.txt`. If either
file conflicts, take `main`'s copy, finish the merge, then run the script.
From a fork, pass `--base upstream/main` (your fork's `main` may be stale).
CI runs it with `--check`.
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
private planning repository or a person's home directory. Describe the
behaviour instead, and use neutral example names such as "Acme" or
`example-client` in skills and tests. The maintainers also check code for
production hostnames and cloud project ids, outside the repository.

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
