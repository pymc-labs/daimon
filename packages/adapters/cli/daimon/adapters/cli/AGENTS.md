<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.adapters.cli

The `daimon` admin binary (Typer).

| | |
| --- | --- |
| Folder | `packages/adapters/cli/daimon/adapters/cli/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- Imports no other adapter.
- The admin commands (`daimon.adapters.cli.commands`) and `daimon.adapters.cli.run` do not import each other.
- Follow the [rules for new code](../../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
