<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# mux

The provider-neutral managed-agent contract, its provider profiles and drivers.

| | |
| --- | --- |
| Folder | `packages/mux/mux/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Rules

- Imports nothing from `daimon`.
- Only a provider's own driver imports that provider's SDK.
- Follow the [rules for new code](../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
