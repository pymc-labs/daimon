<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.adapters.discord

Discord I/O, rendering, permissions and slash commands.

| | |
| --- | --- |
| Folder | `packages/adapters/discord/daimon/adapters/discord/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What chat reports to the background clients' rate budget: `packages/adapters/discord/daimon/adapters/discord/budget_trace.py`

## Rules

- Imports no other adapter.
- Follow the [rules for new code](../../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
