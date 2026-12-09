<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.data

The data store: records a source read, kept under Postgres row rules so a reader sees only the rows its read context lists.

| | |
| --- | --- |
| Folder | `packages/data/daimon/data/` |
| Public API | `daimon.data.store` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a record holds and how it is written: `packages/data/daimon/data/store/write.py`
- What a reader may see: the read context, the views and their row rules: `packages/data/daimon/data/store/read.py`, `packages/core/alembic/versions/0253_data_store.py`
- How a read applies an audience and main's per-room rule (`open_for`): `packages/data/daimon/data/store/read.py`, `packages/data/daimon/data/store/policy.py`, `packages/data/daimon/data/read_tool.py`
- The demo chat's rename of a day: its title, its locks and its undo: `packages/data/daimon/data/demo_edit.py`
- The store's login and the check of it at start: `packages/data/daimon/data/store/install.py`
- How a search ranks the days a reader may read, by words and by meaning: `packages/data/daimon/data/store/search.py`, `packages/core/alembic/versions/0256_data_search.py`, `packages/data/daimon/data/read_tool.py`
- An add-on's live read: fetched, decided after the fetch, recorded, then let out: `packages/data/daimon/data/live_read.py`
- The read receipt each call of a Demo chat tool leaves: written, kept and erased: `packages/data/daimon/data/store/receipts.py`, `packages/adapters/mcp/daimon/adapters/mcp/tools/receipted.py`, `packages/core/daimon/core/stores/read_receipts.py`
- What the migrate step adds where pgvector is installed, and embeddings: `packages/data/daimon/data/store/search_setup.py`, `packages/data/daimon/data/store/embeddings.py`, `packages/data/daimon/data/embed.py`
- What a connector yields and its cursor: `packages/data/daimon/data/contract.py`
- How the chat connector turns a room's messages into day windows: `packages/data/daimon/data/connectors/chat.py`
- How a run flushes, deletes and saves its cursor: `packages/data/daimon/data/engine/run.py`, `packages/data/daimon/data/engine/flush.py`

## Rules

- Imports no adapter and no provider SDK; it sits above core. Other code writes and reads records only through `daimon.data.store`; a source is run through `daimon.data.engine.run`.
- A write runs as the store's login under the workspace its transaction names; a read goes through `open_read` and the views, never a table. A search runs both arms (by words, and by meaning where pgvector is installed) under one read context, in one transaction, with the caller's rights.
- The search by meaning is no migration's: the migrate step Alembic's environment runs after every online run (`install_optional`, the `daimon.migrate_steps` entry point) adds it where pgvector is installed. The server only checks for it.
- The workspace's content epoch moves when the store's login deletes a record, changes a record's id, source or expression, or updates or deletes an expression or a source; a change of a record's words or title does not, and neither does a write by the tables' owner, a member of it or a superuser.
- Main's tables are read only through the workspace views in `MAIN_VIEWS`, never by a grant on a table. The views stop a query that forgot its filter; they are not a wall against a process that holds the store's login.
- Follow the [rules for new code](../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
