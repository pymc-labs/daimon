<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.changes

Changes a tool makes for a person: the decision from the tool's declaration, the change and its journal row in one transaction, and the undo by the person who made it.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/changes/` |
| Public API | `daimon.core.changes` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a tool's declaration makes the runner do: act, act and offer an undo, or refuse: `packages/core/daimon/core/changes/decide.py`
- What a journal row holds and when an undo is refused: `packages/core/daimon/core/changes/journal.py`, `packages/core/alembic/versions/0257_change_journal.py`
- How a change and its undo run in one transaction: `packages/core/daimon/core/changes/run.py`

## Rules

- Which classes of the owner's rule a tool falls in comes only from `ask_classes(tool.op)`; `decide` refuses what would ask a person until asking is built.
- Who makes or undoes a change is the person the call came from, never an argument; a change, its journal row and its settlement commit together or not at all.
- Whether the person may read the target is settled before any lock, with one answer for each way it can fail, then held and decided again under the locks.
- A change has at most one undo in any state but failed: the journal's unique index decides, never a read before the write.
- The journal's rows are read and written only under the workspace a transaction names (`scope`); the app's group may add and settle rows but never delete one.
- The data store's migration puts the trigger `change_journal_maker` on the journal: a row written for a person whose account was erased, or whose erasure waits, is written with `ERASED_MAKER` as its maker, under the workspace's erasure lock. Its function is in the store's schema, so it exists only where that schema does; `packages/core/tests/changes/test_journal_triggers.py` lists every trigger on the table.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
