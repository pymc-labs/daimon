"""The store's search as tests and oracles ask it, and the chat days the search tests share.

The product reads through an audience (``read_for``); ``open_reader`` opens a read context
from holder keys instead, for the chat world's source, which is not Discord's
(``open_generic``), and ``search_text`` then ranks through the store's own search
(``rank_text``). Call each in a transaction of its own: it ends as the read role.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Sequence

import pytest
from daimon.core.audience import AudienceContext, as_given
from daimon.core.data_store.roles import reader_role, view_owner_role
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import HolderKey, RoomKey, TenantId
from daimon.data.read_tool import DemoRecord
from daimon.data.store import (
    Hit,
    current_epochs,
    embed_pending,
    open_generic,
    rank_text,
    visible_to,
)
from daimon.testing.data_world import World
from daimon.testing.embedder import MadeUpEmbedder
from daimon.testing.sources.chat_world import NOW, Publication, at, publish, run
from daimon.testing.sources.made_up_chat import MadeUpChat
from daimon.testing.world import WORLD
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

#: Set on CI's leg whose server offers pgvector: there, a test that would skip for its lack
#: fails, so the migrate step's half cannot go untested without anyone seeing.
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
#: alice's own direct chat with Daimon.
DM = WORLD.room("5000")


async def has_vectors(app: AsyncEngine) -> bool:
    """Whether the database keeps embeddings (the migrate step's column): always where the
    server offers pgvector, as the template installs it there, so a column that went missing
    fails a test instead of skipping it. With ``DAIMON_REQUIRE_VECTOR=1``, a server without
    pgvector fails it too."""
    async with app.connect() as conn:
        offered = await conn.execute(
            text("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector')")
        )
        column = await conn.execute(
            text(
                "SELECT EXISTS (SELECT FROM pg_attribute WHERE attname = 'embedding' "
                "AND attrelid = to_regclass('data.chunks') AND NOT attisdropped)"
            )
        )
        found = column.scalar()
    assert found == offered.scalar(), "the template keeps embeddings with pgvector"
    if REQUIRE_VECTOR and not found:
        pytest.fail("DAIMON_REQUIRE_VECTOR=1, but this server does not offer pgvector")
    return bool(found)


#: The previous release's search by meaning as its migrate step left it: a view of the
#: embeddings for the read role, owned by the view owner, and a function that reads it. So is
#: a database at this release's head whose migrate step did not run, or failed.
_PREVIOUS = (
    "DROP FUNCTION IF EXISTS data.search_vectors(text, integer)",
    "CREATE VIEW data.chunk_vectors_v WITH (security_barrier) AS "
    "SELECT id, record_id, embedding FROM data.chunks",
    "GRANT SELECT ON data.chunk_vectors_v TO {reader}",
    "GRANT CREATE ON SCHEMA data TO {owner}",
    "ALTER VIEW data.chunk_vectors_v OWNER TO {owner}",
    "REVOKE CREATE ON SCHEMA data FROM {owner}",
    "CREATE FUNCTION data.search_vectors(q text, lim integer) RETURNS TABLE (record_id uuid, "
    "title text, chunk_text text, score real) LANGUAGE sql STABLE AS "
    "'SELECT record_id, ''previous'', ''previous'', CAST(0 AS real) "
    "FROM data.chunk_vectors_v LIMIT lim'",
    "GRANT EXECUTE ON FUNCTION data.search_vectors(text, integer) TO {reader}",
)


async def leave_previous_search_by_meaning(owner: AsyncEngine) -> None:
    """Give the database the previous release's search by meaning (``_PREVIOUS``), as the
    migration login ``owner``; needs pgvector's column."""
    names = {"reader": reader_role(), "owner": view_owner_role()}
    async with owner.begin() as conn:
        for statement in _PREVIOUS:
            await conn.execute(text(statement.format(**names)))


async def embed_all(world: World) -> int:
    """Embed every chunk of the workspace with the made-up embedder; how many were filled."""
    return await embed_pending(world.engine, MadeUpEmbedder(), world.tenant_id, limit=1000)


async def said(world: World, chat: MadeUpChat | None = None) -> MadeUpChat:
    """On 5 December alice said one thing in general, in build (her and carol's) and in her
    own direct chat with Daimon."""
    chat = chat or MadeUpChat()
    chat.add_room(DM, "alice-dm", kind="dm")
    chat.say(WORLD.general, at(5), "alice", "hello all, the launch is soon")
    chat.say(WORLD.build, at(5), "alice", "build only launch plans")
    chat.say(DM, at(5), "alice", "private note: launch budget")
    await publish(world, chat, Publication(readers={DM: ("alice",)}))
    await run(world, chat)
    return chat


async def audience_or_none(world: World, login: str, place: RoomKey) -> AudienceContext | None:
    """The audience of ``login`` (a world person, or a made-up Discord id) asking in
    ``place``; None for someone the directory does not know."""
    channel = place.rsplit(":", 1)[1]
    user = WORLD.people[login].discord_id if login in WORLD.people else login
    asked = AskedFrom("discord", WORLD.guild, channel, None, user)
    return await build_audience(world.engine, world.tenant_id, asked, now=NOW, rebuild=as_given)


async def audience(world: World, login: str, place: RoomKey) -> AudienceContext:
    """``audience_or_none`` for someone the directory knows."""
    got = await audience_or_none(world, login, place)
    assert got is not None, (login, place)
    return got


def titles(records: Sequence[DemoRecord]) -> list[str]:
    return [r.title for r in records]


async def open_reader(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> None:
    """A read context for a reader holding ``held``, as the read role, in ``conn``'s
    transaction."""
    epochs = await current_epochs(conn, tenant_id)
    visible = await visible_to(conn, tenant_id, held, with_readers=with_readers)
    await open_generic(conn, tenant_id=tenant_id, visible=visible, epochs=epochs)


async def search_text(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    query: str,
    *,
    limit: int,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Hit]:
    """The days a reader holding ``held`` may read whose words match ``query``, best first,
    at most ``limit``."""
    await open_reader(conn, tenant_id, held, with_readers)
    return await rank_text(conn, query, limit=limit)
