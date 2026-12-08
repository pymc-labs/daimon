<!-- Generated from architecture.toml by scripts/generate_architecture.py. Do not edit. -->

# daimon.core.directory

Who reads which room, as the chat platform last answered: rooms, their readers and populations, people and their origins, each fresh for a time, and the count that moves when any of it changes.

| | |
| --- | --- |
| Folder | `packages/core/daimon/core/directory/` |
| Public API | `daimon.core.directory` |
| Test seam | none |
| Layer | none |
| Glossary terms | none |

## Where to start a change

- What a publication writes and when it moves the generation: `packages/core/daimon/core/directory/publish.py`, `packages/core/alembic/versions/0254_data_source_and_directory.py`
- Which rooms a person reads: `packages/core/daimon/core/directory/read.py`
- The audience of a person asking in a room: who else reads it, and when it stops holding: `packages/core/daimon/core/directory/audience.py`

## Rules

- An answer counts only while fresh; a person reads nothing unless the directory holds fresh facts about them.
- A room open to the whole workspace is a population, never a list of people; a reader whose history starts late holds no key to the room's stored history.
- Every change of who reads what, and every answer that now holds for less time, moves the workspace's directory generation; a reader's context carries the generation it was worked out at. A room's new name is written in place and moves nothing.
- An app is never a reader: a person whose fresh facts say they are an app reads no room, whatever a room still lists.
- A person's key is made by `daimon.core.ids.person_identity`, never written out.
- The tables are never truncated (a trigger refuses it); delete rows instead. The generation only goes up: a trigger refuses a lower value, and its row goes only with its workspace. The store's login may still raise it, which only makes reads stale: the same trust as the workspace views of main's tables, and taking that right away is a later change.
- Follow the [rules for new code](../../../../../decisions/0001-rules-for-new-code.md): where a file goes, imports, ids, closed sets, shapes, SDK types, typing, errors, size and tests.
- Use one name per concept, the one in the glossary in [architecture.toml](../../../../../architecture.toml).

## This file

Generated from `architecture.toml` by `scripts/generate_architecture.py`; `CLAUDE.md` beside it
is a link to it. To change it, edit the area's entry in `architecture.toml` and run `uv run python scripts/generate_architecture.py`.
