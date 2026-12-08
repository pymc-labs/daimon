<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# notebook_host

Serves published marimo notebooks, one subprocess per notebook behind a reverse proxy.

| | |
| --- | --- |
| Folder | `apps/notebook-host/src/notebook_host/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- Imports nothing from `daimon`.
- Follow the [rules for new code](../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
