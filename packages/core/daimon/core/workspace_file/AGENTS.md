<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.workspace_file

A workspace's own file: its groups of people and who reads each add-on's shared results, planned against the head, applied as a revision and exported.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/workspace_file/` |
| Public API | `daimon.core.workspace_file` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a file may say, and the sentence that refuses a line: `packages/core/daimon/core/workspace_file/lines.py`
- How a plan resolves names, counts gains and losses, and makes its digest: `packages/core/daimon/core/workspace_file/plan.py`, `packages/core/daimon/core/stores/platform_names.py`
- How apply checks the digest and writes a revision: `packages/core/daimon/core/workspace_file/apply.py`, `packages/core/daimon/core/stores/workspace_file_revisions.py`, `packages/core/alembic/versions/0269_workspace_file_revisions.py`
- What an erasure may change in a saved revision: `packages/core/daimon/core/stores/workspace_file_revisions.py`, `packages/core/daimon/core/_workspace_file_guard.py`, `packages/core/alembic/versions/0269_workspace_file_revisions.py`

## Rules

- The file holds only what no other setting holds; a line another setting holds is refused naming the command that sets it, and a line not built yet is refused as not supported, never ignored.
- Names resolve fresh at plan time and the plan shows whom; a username that now means another account than the head held under it shows as a loss and a gain.
- A gain needs the plan's digest confirmed, a loss does not; apply plans again, refuses a digest that moved, takes each planned person's erasure lock, and makes one revision whose parent is the head.
- A saved revision changes in place only by an account erasure, which removes one person and sets `redacted_at`; the table's trigger refuses any other change.
- Export writes each person as their platform id, with the name as a comment only.
- Every caller (the commands now, a chat card later) parses, resolves, plans and applies through this area.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
