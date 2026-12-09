<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.described

One description per built-in tool, and the lists computed from it.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/described/` |
| Public API | none |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- Describe a new tool, or change what a tool's description says: `packages/core/daimon/core/described/families/__init__.py`
- Add a fact today's name lists hold about a tool: `packages/core/daimon/core/described/facts.py`

## Rules

- Every tool Daimon's servers register is described once, in the family module named after the module that registers it.
- A description is written from a read of the tool's code: what it writes, sends or mints, and where to.
- What today's name lists say about a tool goes on `Today`, never on its declaration.
- A part carries the canonical name `table.PART_NAMES` gives it; no family renames one.
- A description's revision moves by one whenever what it says about a call changes.
- Only `views` and `daimon.core.changes.decide` read today's facts.
- Owner cards are worded only by `presentation`.
- Only the server's stored card proves a yes to a call the owner's rule decides; where the server cannot ask, the call is refused in the path's own words. `asks.asker` reads who asks on a path; a session leaves off its pause list only what `asks.server_asked` gives for its path.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
