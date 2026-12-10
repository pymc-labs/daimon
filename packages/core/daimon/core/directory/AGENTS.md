<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.directory

Who reads which room, as the chat platform last answered: rooms, their readers and populations, people and their origins, the mark of main's facts it was written from, and the count that moves when any of it changes.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/directory/` |
| Public API | `daimon.core.directory` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a publication writes and when it moves the generation: `packages/core/daimon/core/directory/publish.py`, `packages/core/alembic/versions/0267_directory_fence.py`
- A Discord server's directory: who reads each room, and its whole publication: `packages/core/daimon/core/directory/discord.py`, `packages/adapters/discord/daimon/adapters/discord/directory_store.py`
- Which rooms a person reads: `packages/core/daimon/core/directory/read.py`
- The audience of a person asking in a room: who else reads it: `packages/core/daimon/core/directory/audience.py`

## Rules

- The directory has no time of its own: it counts only while it was written for main's current mark and withdrawal count, which the read's fence checks (`daimon.data.store.read_for`). A person reads nothing unless the directory holds facts about them.
- A Discord server's directory is written whole, in one transaction that claims its workspace row first: a set older than the stored mark, or one written while Server history is off, writes nothing.
- A room open to the whole workspace is a population, never a list of people; a reader whose history starts late holds no key to the room's stored history.
- Every statement that changes who reads what moves the workspace's directory generation once; a reader's context carries the generation it was worked out at. Writers write only the difference, and a room's new name moves nothing.
- An app is never a reader: a person whose facts say they are an app reads no room, whatever a room still lists.
- A person's key is made by `daimon.core.ids.person_identity`, never written out.
- The tables are never truncated (a trigger refuses it); delete rows instead. The generation only goes up: a trigger refuses a lower value, and its row goes only with its workspace. The store's login may still raise it, which only makes reads stale: the same trust as the workspace views of main's tables, and taking that right away is a later change.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
