<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.adapters.mcp

The MCP server the agent calls, plus the OAuth, webhook and hub HTTP routes.

| | |
| --- | --- |
| Folder | `packages/adapters/mcp/daimon/adapters/mcp/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- The demo chat's read, rename and undo: who asks, from where, and its retries: `packages/adapters/mcp/daimon/adapters/mcp/tools/demo_workspace.py`, `packages/adapters/mcp/daimon/adapters/mcp/demo_ports.py`
- The data store's engine and its check at start: `packages/adapters/mcp/daimon/adapters/mcp/data_store.py`

## Rules

- Imports no other adapter.
- Follow the [rules for new code](../../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
