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
- What a reader may see: the read context, the views, their row rules and which copied rooms read: `packages/data/daimon/data/store/read.py`, `packages/core/alembic/versions/0253_data_store.py`, `packages/core/alembic/versions/0262_room_readiness.py`
- How a read applies an audience, main's facts and main's per-room rule (`read_for`): `packages/data/daimon/data/store/read.py`, `packages/data/daimon/data/store/policy.py`, `packages/data/daimon/data/read_tool.py`
- A copy's schedule, lease, positions, marks and what it owes: `packages/data/daimon/data/copy/state.py`, `packages/data/daimon/data/copy/store.py`, `packages/data/daimon/data/copy/lease.py`, `packages/data/daimon/data/copy/outcomes.py`, `packages/data/daimon/data/copy/days.py`, `packages/data/daimon/data/copy/publication.py`, `packages/core/alembic/versions/0259_copy_work.py`, `formal/data_copy/README.md`
- A day the copy no longer finds: its hold, the delete limit, an operator's approval, and a bot token Discord refused: `packages/data/daimon/data/copy/review.py`, `packages/data/daimon/data/copy/stop.py`, `packages/data/daimon/data/sources/review.py`, `packages/core/alembic/versions/0272_delete_review.py`, `formal/data_copy/DeleteReview.tla`
- The chat process's marks: what is written, on which sources, and its lock: `packages/data/daimon/data/marks.py`, `packages/adapters/discord/daimon/adapters/discord/data_changes.py`, `formal/data_copy/MarkFlush.tla`
- The copy worker, its run's deadline and its loop: `packages/data/daimon/data/copy/worker.py`, `packages/data/daimon/data/copy/deadline.py`, `packages/data/daimon/data/runners.py`
- The copy worker's process: its heartbeat, its stop, the tasks beside its loop and `--check`: `packages/data/daimon/data/service.py`, `packages/data/daimon/data/beats.py`, `packages/core/alembic/versions/0269_worker_beats.py`
- The order of work every copy runner keeps, and what a run asks before each unit: `packages/data/daimon/data/copy/order.py`, `packages/data/daimon/data/copy/next_work.py`
- How the Discord copy asks Discord and reads a server: `packages/data/daimon/data/connectors/discord/client.py`, `packages/data/daimon/data/connectors/discord/run.py`, `packages/data/daimon/data/connectors/discord/rooms.py`
- How a copied Discord day reads: `packages/data/daimon/data/connectors/discord/days.py`
- How a person is scrubbed from the copy: the gate, the tombstones and who a day names: `packages/data/daimon/data/sources/scrub.py`, `packages/data/daimon/data/store/gate.py`, `packages/data/daimon/data/store/people.py`, `packages/core/alembic/versions/0271_data_scrub.py`
- How the copy worker takes an erased account's name out of the copy: `packages/data/daimon/data/sources/erased.py`, `packages/core/daimon/core/changes/journal.py`
- What `daimon sources` does and prints: `packages/data/daimon/data/sources/commands.py`, `packages/data/daimon/data/sources/words.py`, `packages/data/daimon/data/sources/status.py`, `packages/adapters/cli/daimon/adapters/cli/commands/sources.py`
- What a source's status says, its parts and their order: `packages/data/daimon/data/status.py`, `packages/data/daimon/data/status_parts.py`, `packages/data/daimon/data/sources/parts.py`
- How a server's words are matched, and its change in batches: `packages/data/daimon/data/sources/word_handling.py`, `packages/core/alembic/versions/0268_data_search_barrier.py`
- How an operator retires, resumes and purges a copy: `packages/data/daimon/data/sources/lifecycle.py`, `packages/core/alembic/versions/0263_data_lifecycle.py`, `formal/data_lifecycle/README.md`
- Server history's rename of a day: its title, its locks and its undo: `packages/data/daimon/data/demo_edit.py`
- How a search ranks the days a reader may read, and keeps to a period: `packages/data/daimon/data/store/search.py`, `packages/core/alembic/versions/0268_data_search_barrier.py`, `packages/data/daimon/data/read_tool.py`
- An add-on's live read: fetched, decided after the fetch, recorded, then let out: `packages/data/daimon/data/live_read.py`
- The read receipt each call of a Server history tool leaves: written, kept and erased: `packages/data/daimon/data/store/receipts.py`, `packages/adapters/mcp/daimon/adapters/mcp/tools/receipted.py`, `packages/core/daimon/core/stores/read_receipts.py`
- What the migrate step does where pgvector is installed, and embeddings: `packages/data/daimon/data/store/search_setup.py`, `packages/data/daimon/data/store/embeddings.py`, `packages/data/daimon/data/embed.py`
- The embeddings' tables, their specification and the embedders a deployment may run: `packages/core/alembic/versions/0270_data_embeddings.py`, `packages/data/daimon/data/embedding/spec.py`
- What a connector yields and its cursor: `packages/data/daimon/data/contract.py`
- How the chat connector turns a room's messages into day windows: `packages/data/daimon/data/connectors/chat.py`
- How a run flushes, deletes and saves its cursor: `packages/data/daimon/data/engine/run.py`, `packages/data/daimon/data/engine/flush.py`

## Rules

- Imports no adapter and no provider SDK; it sits above core. Other code writes and reads records only through `daimon.data.store`; a source is run through `daimon.data.engine.run`.
- A write runs as the store's login under the workspace its transaction names; a read goes through `read_for` (a Discord source, under main's facts) or `open_generic` and the views, never a table. A search reads only the protected relation `data.chunk_search_v`, through `data.search_words`, under one read context, with the caller's rights; `packages/data/tests/test_search_relation.py` checks that no step that depends on the query runs before a condition that hides a day.
- The migrate step Alembic's environment runs after every online run (`install_optional`, the `daimon.migrate_steps` entry point) adds the embeddings' columns where pgvector is installed (`data.chunks.embedding`, and `data.chunk_embeddings.vec` of no fixed width), makes the previous release's search by meaning answer nothing and takes away the read role's grant on its view. No search is by meaning until it reads the protected relation.
- A migration sets a function's rights (`REVOKE ALL ... FROM PUBLIC`, then its `GRANT EXECUTE`) while its login still owns the function, and only then hands it to a group: the login holds the store's groups without INHERIT, so its REVOKE and GRANT after the hand-over change nothing. `DECLARED` in `packages/data/tests/test_migrate_group_owned.py` names each function's owner and callers, and the test checks every function in `data`, and each the store's migrations add to `public`, against it after every migration step.
- The workspace's content epoch moves when the store's login deletes a record, changes a record's id, source or expression, or updates or deletes an expression or a source; a change of a record's words or title does not, and neither does a write by the tables' owner, a member of it or a superuser.
- Main's tables are read only through the workspace views in `MAIN_VIEWS`, never by a grant on a table. The views stop a query that forgot its filter; they are not a wall against a process that holds the store's login.
- A copy worker starts a pass only against the database version it was built for: before each pass `Worker.once` compares the migrations' head shipped with its code with the database's (`daimon.data.copy.schema`, through `data.schema_head()`), and while they differ it takes no source and says so once. A pass already in flight may see a migration land; the expand and contract rule makes that safe, and the check stops the next pass.
- A later migration that changes what a scrub or a hiding requires of the copy worker ships with the worker stopped or brings its own fence.
- A copy writes only under its source's numbered lease: every write of a run starts with `Store.fence` in its own transaction. What a source owes is read only by `debts`, and only `publish` makes it readable.
- One module writes fresh marks, `daimon.data.marks`, through three functions in it: `write_marks` for the chat process, which holds the sources' work rows FOR KEY SHARE (`hold_work`) first and never upgrades them, `hide_named_days` for a scrub, which holds every work row of the workspace the same way (`hold_workspace_work`), and `hold_for_review` for the copy, which holds a day it no longer finds (`daimon.data.copy.review.stage`) under the source's work row; `publish` takes them FOR UPDATE. One exception: the copy's own refusal handling (`mark_refused` in `daimon.data.copy.days`) inserts a mark when none is there, for a read Discord refused or a room the copy cannot read, under the source's lease, so that day or room stays owed. The chat process imports that module and nothing of `daimon.data.copy` or `daimon.data.connectors`.
- A day that names people is written under the scrub gate (`daimon.data.store.gate`), in the store's lock order: the sources' work rows, the gate, the day rows by id, then their chunk rows by id. The Discord copy renders a day in its write's own transaction, holding the gate, so a scrubbed person is never stored by name; `packages/data/tests/test_scrub.py` checks every record the product makes and every statement that locks chunk rows of many days.
- Follow the [rules for new code](../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
