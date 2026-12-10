"""The store's search as tests and oracles ask it, and the chat days the search tests share.

The product reads through an audience (``open_for``); ``search_text`` and ``search_vectors``
open a read context from holder keys instead, then rank through the store's own search
(``rank_text``, ``rank_vectors``). Call each in a transaction of its own: it ends as the read
role.
"""

from __future__ import annotations

import os
from collections.abc import Iterable, Sequence

import pytest
from daimon.core.audience import AudienceContext
from daimon.core.directory import AskedFrom, build_audience
from daimon.core.ids import HolderKey, RoomKey, TenantId
from daimon.data.embed import checked_embedding
from daimon.data.read_tool import DemoRecord
from daimon.data.store import (
    Hit,
    current_epochs,
    embed_pending,
    has_vector_search,
    open_read,
    rank_text,
    rank_vectors,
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
#: fails, so the search by meaning cannot go untested without anyone seeing.
REQUIRE_VECTOR = os.environ.get("DAIMON_REQUIRE_VECTOR") == "1"
#: alice's own direct chat with Daimon.
DM = WORLD.room("5000")


async def has_vectors(app: AsyncEngine) -> bool:
    """Whether the database searches by meaning: always where the server offers pgvector, as
    the template installs it there, so a search by meaning that went missing fails a test
    instead of skipping it. With ``DAIMON_REQUIRE_VECTOR=1``, a server without pgvector
    fails it too."""
    async with app.connect() as conn:
        offered = await conn.execute(
            text("SELECT EXISTS (SELECT FROM pg_available_extensions WHERE name = 'vector')")
        )
        found = await has_vector_search(conn)
    assert found == offered.scalar(), "the template adds the search by meaning with pgvector"
    if REQUIRE_VECTOR and not found:
        pytest.fail("DAIMON_REQUIRE_VECTOR=1, but this server does not offer pgvector")
    return found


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
    return await build_audience(world.engine, world.tenant_id, asked, now=NOW)


async def audience(world: World, login: str, place: RoomKey) -> AudienceContext:
    """``audience_or_none`` for someone the directory knows."""
    got = await audience_or_none(world, login, place)
    assert got is not None, (login, place)
    return got


def titles(records: Sequence[DemoRecord]) -> list[str]:
    return [r.title for r in records]


async def _open(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    with_readers: Sequence[Iterable[HolderKey]] | None,
) -> None:
    epochs = await current_epochs(conn, tenant_id)
    visible = await visible_to(conn, tenant_id, held, with_readers=with_readers)
    await open_read(conn, tenant_id=tenant_id, visible=visible, epochs=epochs)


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
    await _open(conn, tenant_id, held, with_readers)
    return await rank_text(conn, query, limit=limit)


async def search_vectors(
    conn: AsyncConnection,
    tenant_id: TenantId,
    held: Iterable[HolderKey],
    embedding: Sequence[float],
    *,
    limit: int,
    with_readers: Sequence[Iterable[HolderKey]] | None = (),
) -> list[Hit]:
    """The days a reader holding ``held`` may read nearest to ``embedding``, best first, at
    most ``limit``. Needs ``has_vector_search``. A bad embedding is refused before the read
    is opened."""
    checked = checked_embedding(embedding)
    await _open(conn, tenant_id, held, with_readers)
    return await rank_vectors(conn, checked, limit=limit)
