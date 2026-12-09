<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.limits

Rate budgets shared by every process that calls one provider for one key: the Discord bot's budget for the clients that copy a server.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/limits/` |
| Public API | `daimon.core.limits.discord_budget` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- A draw class's share, the refusal limit or what a take answers: `packages/core/daimon/core/limits/discord_budget.py`, `packages/core/alembic/versions/0256_discord_rate_budget.py`
- What chat reports of the refused answers it meets: `packages/adapters/discord/daimon/adapters/discord/budget_trace.py`

## Rules

- Knows no adapter; keyed by ids, never secrets.
- The work happens in the database's functions, on its clock; `take_model` is the take's arithmetic in Python, for the tests.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
