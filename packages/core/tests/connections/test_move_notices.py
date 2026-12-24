"""The admins hear once where the servers of their agents went, and what waits for them."""

from __future__ import annotations

import uuid
from datetime import timedelta

from daimon.core._models import PlatformPrincipal, Tenant
from daimon.core.connections.move_notices import tell_admins
from daimon.core.posted_controls import PostedCard, card_text
from daimon.core.stores import connection_moves, connections
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import ShareState
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.testing.shared_connections import moved_row
from daimon.testing.workflows import make_settings
from sqlalchemy import update

from .conftest import NOW, World


async def _moved(
    world: World,
    name: str,
    agents: tuple[str, ...],
    needs: connection_moves.Need | None = None,
    *,
    share: ShareState | None = "approved",
    stopped: list[str] | None = None,
) -> None:
    async with world.deps.sessions.begin() as session:
        conn = await connections.create_connection(
            session,
            tenant_id=world.tenant_id,
            key=name,
            name=name.title(),
            url=f"https://{name}.example.com/mcp",
            sign_in="none",
            signed_server=None,
            added_by=None,
            approve_until=NOW,
        )
        if share is not None:
            await connections.add_share(
                session,
                tenant_id=world.tenant_id,
                connection_id=conn.id,
                audience="everyone",
                state=share,
                requested_by=None,
            )
        for agent in agents:
            row = moved_row(
                tenant_id=world.tenant_id,
                agent_id=f"agent_{agent}",
                agent_name=agent,
                name=name,
                connection_id=conn.id,
                stopped=stopped or [],
            )
            await connection_moves.save(session, row)
        await connection_moves.set_needs(session, connection_id=conn.id, needs=needs)


async def test_each_admin_hears_once_what_went_where(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        await set_dm_enabled(session, tenant_id=world.tenant_id, enabled=True)
        for actor in (world.admin, world.other_admin, world.member):
            session.add(
                PlatformPrincipal(
                    tenant_id=world.tenant_id,
                    platform="discord",
                    external_id=actor.person.platform_user_id,
                    account_id=actor.person.account_id,
                )
            )
        for actor in (world.admin, world.other_admin):
            await set_role(session, actor.person.account_id, Role.ADMIN)
    await _moved(world, "docs", ("helper", "reader"), "https")
    await _moved(world, "tickets", ("helper",), "key")
    await _moved(world, "wiki", ("helper",), share="pending", stopped=["Weekly notes"])
    async with world.deps.sessions.begin() as session:
        await session.execute(update(Tenant).values(servers_open_until=NOW + timedelta(days=1)))
    sent: list[tuple[str, str]] = []
    down = True

    async def send(_: uuid.UUID, user: str, card: PostedCard) -> object | None:
        if down:
            raise RuntimeError("the chat is down")
        sent.append((user, card_text(card)))
        return object()

    async def round_() -> int:
        return await tell_admins(
            world.deps.sessions, make_settings(), platform="discord", send=send, now=NOW
        )

    down = False
    assert await round_() == 0, "the first sweep is not over: one message, not one per agent"
    async with world.deps.sessions.begin() as session:
        await connection_moves.set_open_until(session, None)
    down = True
    assert await round_() == 0
    down = False
    assert (await round_(), await round_()) == (2, 0), "again after a failure, then never"
    assert sorted(user for user, _ in sent) == ["u0", "u1"], "the admins only"
    text = sent[0][1]
    assert "Docs, used by helper, reader. Who may use it: everyone here." in text
    assert "Docs: It has no https address." in text
    assert "Tickets: Enter its key again" in text
    assert "Wiki, used by helper. Who may use it: nobody until an admin picks who." in text
    assert "the person they run for may not use it: Weekly notes." in text
