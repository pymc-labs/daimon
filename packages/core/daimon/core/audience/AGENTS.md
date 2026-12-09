<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.audience

Who may read what: access expressions of holder keys that stored records carry, a person's whole identity read inside a read, the one predicate that decides it, and the workspace a transaction names for the row rules that read it.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/audience/` |
| Public API | `daimon.core.audience` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a holder key or an access expression may hold: `packages/core/daimon/core/audience/access.py`
- What a read's audience carries: who asks, from which room, its expiry and main's per-room rule: `packages/core/daimon/core/audience/context.py`
- What a person's whole identity holds in a read: their accounts at outside tools, command-line principals and the file's groups, read in one statement: `packages/core/daimon/core/audience/identity.py`
- The one predicate a stored or a live read decides with: `packages/core/daimon/core/audience/access.py`

## Rules

- An access expression is an AND of OR clauses of holder keys, with no NOT; build one with `AccessExpr.of`, which keeps it canonical.
- A holder key is a plain string (`daimon.core.ids.HolderKey`), so stored rows and the read rule share one form.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
