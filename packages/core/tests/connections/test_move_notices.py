"""The admins hear once which moved servers wait for them."""

from __future__ import annotations

import uuid

from daimon.core._models import PlatformPrincipal
from daimon.core.connections.move_notices import tell_admins
from daimon.core.posted_controls import PostedCard, card_text
from daimon.core.stores import connection_moves, connections
from daimon.core.stores.accounts import set_role
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.testing.workflows import make_settings

from .conftest import NOW, World


async def _moved(
    world: World, name: str, agents: tuple[str, ...], needs: connection_moves.Need | None
) -> None:
    async with world.deps.sessions.begin() as session:
        conn = await connections.create_connection(
            session,
            tenant_id=world.tenant_id,
            key=name,
            name=name,
            url=f"https://{name}.example.com/mcp",
            sign_in="none",
            signed_server=None,
            changes="allowed",
            added_by=None,
            for_agents=True,
            approve_until=NOW,
        )
        for agent in agents:
            await connection_moves.save(
                session,
                tenant_id=world.tenant_id,
                agent_id=f"agent_{agent}",
                agent_name=agent,
                name=name,
                url=f"http://{name}.example.com/mcp",
                entry={"toolsets": []},
                connection_id=conn.id,
                own_connection_id=None,
                now=NOW,
            )
        await connection_moves.set_needs(session, connection_id=conn.id, needs=needs)


async def test_each_admin_hears_once_what_only_they_can_fix(world: World) -> None:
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
    await _moved(world, "wiki", ("helper",), None)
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

    assert await round_() == 0
    down = False
    assert (await round_(), await round_()) == (2, 0), "again after a failure, then never"
    assert sorted(user for user, _ in sent) == ["u0", "u1"], "the admins only"
    text = sent[0][1]
    assert "docs, used by helper, reader: It has no https address." in text
    assert "tickets, used by helper: Enter its key again" in text
    assert "wiki" not in text, "it works"
