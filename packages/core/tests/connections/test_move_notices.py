"""The admins hear once where the servers of their agents went, and what waits for them."""

from __future__ import annotations

import uuid
from datetime import datetime, timedelta

import pytest
from daimon.core._models import PlatformPrincipal, Tenant
from daimon.core.connections.move_notices import card, tell_admins
from daimon.core.posted_controls import PostedCard, card_text
from daimon.core.stores import CLAIM_LAPSES, connection_moves, connections
from daimon.core.stores.accounts import set_role
from daimon.core.stores.connections import Audience, ShareState
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role
from daimon.core.web_links import TenantLinks
from daimon.testing.shared_connections import moved_row
from daimon.testing.workflows import make_settings
from sqlalchemy import update

from .conftest import NOW, World
from .support import connection, share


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
    failed: list[str] = []
    down = False

    async def send(_: uuid.UUID, user: str, card: PostedCard) -> object | None:
        if down:
            failed.append(user)
            raise RuntimeError("the chat is down")
        sent.append((user, card_text(card)))
        return object()

    async def links(*_: object) -> TenantLinks | None:
        return None

    async def round_(now: datetime = NOW) -> int:
        return await tell_admins(
            world.deps.sessions,
            make_settings(),
            platform="discord",
            send=send,
            links=links,
            now=now,
        )

    assert await round_() == 0, "the first sweep is not over: one message, not one per agent"
    down = True
    assert await round_(NOW + timedelta(hours=1)) == 0
    assert sorted(failed) == ["u0", "u1"], "an agent that waits for days does not hold it back"
    async with world.deps.sessions.begin() as session:
        await connection_moves.close(session, tenant_id=world.tenant_id)
    down = False
    assert (await round_(), await round_()) == (2, 0), "again after a failure, then never"
    assert sorted(user for user, _ in sent) == ["u0", "u1"], "the admins only"
    lines = sent[0][1].splitlines()[1:]
    may = "Who may use it:"
    assert lines == [
        "People who may use one can use it from any agent here, and from their own coding tools.",
        f"Docs, used by helper, reader. {may} everyone here.",
        "Docs: It has no https address, so nobody can use it yet. "
        'Once it has one, tell Daimon "add a connection" and the address.',
        f"Tickets, used by helper. {may} everyone here.",
        "Tickets: It needs its key again, so nobody can use it yet. "
        'Tell Daimon "enter the key for Tickets".',
        f"Wiki, used by helper. {may} nobody until an admin picks who. "
        'Tell Daimon "share Wiki with" and who.',
        "These stop using Wiki, as the person they run for may not use it: Weekly notes. "
        'Tell Daimon "share Wiki with" and who.',
    ]


async def test_the_next_step_is_in_the_web_app_where_there_is_one(world: World) -> None:
    await _moved(world, "tickets", ("helper",), "key", share="pending")
    async with world.deps.sessions() as session:
        [conn] = await connections.list_connections(session, tenant_id=world.tenant_id)
        rows = await connection_moves.list_moves(
            session, tenant_id=world.tenant_id, connection_id=conn.id
        )
    url = "https://daimon.example.com/connections"

    told = card(rows, {conn.id: conn.name}, [], platform="teams", url=url)

    assert [button.url for button in told.buttons] == [url]
    assert (
        told.facts
        == (
            "People who may use one can use it from any agent here.",  # no sign-in for coding tools there
            "Tickets, used by helper. Who may use it: nobody until an admin picks who. "
            "Share it under Connections.",
            "Tickets: It needs its key again, so nobody can use it yet. "
            "Enter its key again under Connections.",
        )
    )


@pytest.mark.parametrize(
    ("audiences", "who"),
    [
        (("person",), "1 person"),
        (("space",), "1 Space"),
        (("person", "person", "space"), "2 people and 1 Space"),
        (("space", "space", "everyone"), "everyone here"),
    ],
)
def test_the_notice_counts_people_and_spaces_apart(
    audiences: tuple[Audience, ...], who: str
) -> None:
    conn = connection()
    row = moved_row(connection_id=conn.id)
    shares = [share(each).model_copy(update={"connection_id": conn.id}) for each in audiences]
    told = card([row], {conn.id: "Docs"}, shares, platform="discord", url=None)
    assert told.facts[1] == f"Docs, used by helper. Who may use it: {who}."


async def test_a_claim_the_process_never_finished_is_claimed_again(world: World) -> None:
    await _moved(world, "docs", ("helper",))
    sm = world.deps.sessions

    async def claim(now: datetime) -> int:
        async with sm.begin() as session:
            found = await connection_moves.claim_untold(session, platform="discord", now=now)
        return sum(len(rows) for rows in found.values())

    assert await claim(NOW) == 1
    assert await claim(NOW + CLAIM_LAPSES / 2) == 0, "it is being sent"
    assert await claim(NOW + CLAIM_LAPSES) == 1, "the process ended before it went out"
    async with sm.begin() as session:
        await connection_moves.sent(
            session, tenant_id=world.tenant_id, claimed_at=NOW + CLAIM_LAPSES
        )
    assert await claim(NOW + 3 * CLAIM_LAPSES) == 0, "sent is sent"
