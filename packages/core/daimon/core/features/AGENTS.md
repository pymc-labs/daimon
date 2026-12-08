<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.features

Every per-place feature: the registry, the resolver, the snapshot each session reads, the one writer, and the session toolset features decide.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/features/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Per-place settings: the `/settings` panel and the `get_settings` and `change_setting` tools read and write here: `packages/core/daimon/core/features/service.py`, `packages/core/daimon/core/settings_panel.py`

## Rules

- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
