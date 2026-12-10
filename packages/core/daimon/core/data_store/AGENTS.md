<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.data_store

Opening the data store: its engine, its login's roles and the check at start that it is main's own database under a login that reads no table of main's; and main's one call into the store, an account purge's request to take a person out of copied Discord history.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/data_store/` |
| Public API | `daimon.core.data_store.open` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- The store's login and the check of it at start: `packages/core/daimon/core/data_store/login.py`, `packages/core/daimon/core/data_store/open.py`
- Reading a query's rows into a model: `packages/core/daimon/core/data_store/query.py`
- The roles the store's migrations make: `packages/core/daimon/core/data_store/roles.py`
- An account purge's request to take a person out of copied Discord history: `packages/core/daimon/core/data_store/erasure.py`, `packages/core/alembic/versions/0274_erased_accounts.py`

## Rules

- Every process opens the store one way, `open_data_store`; it refuses a store that fails the check, and gives None when none is set.
- Importing the package builds nothing: opening the store is `open`'s, reading rows `query`'s.
- Knows no adapter and no record: the data package reads and writes records.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
