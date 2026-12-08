<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.continuity

Turns that run later in a thread: hand-overs to another agent, the durable wake queue, one-shot timers, and watches with their polls, page events and reports.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/continuity/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- A press rings the process's `WakeBell`; the poll is the fallback.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
