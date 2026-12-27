"""Whose the moved servers become: those who could ask the agent that day, on each platform."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.connections import move, move_sweep, requests
from daimon.core.connections.model import Actor
from daimon.core.mcp_identity import relay_url
from daimon.core.stores import (
    connection_consents,
    connection_moves,
    connection_requests,
    identity,
)
from daimon.core.stores import connections as store
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.domain import Platform
from daimon.testing.factories import make_routine
from daimon.testing.room_readers import Rooms
from daimon.testing.stored_rows import list_for_place
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_move import AGENT_ID, FERNET, NOW, Install, _declare

ANA, BEN, NEW, ADMIN, GUEST = "101", "102", "103", "104", "105"
"""Ana and Ben have an account; the new person and the admin never used Daimon."""
TEAM = (ANA, BEN, NEW, ADMIN)
OPEN, KEPT, SHARED = "7001", "7002", "7003"


@pytest.fixture(params=["discord", "slack", "teams"])
async def install(
    request: pytest.FixtureRequest, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> Install:
    platform: Platform = request.param
    found = await Install(committing_sessionmaker, platform).start()
    found.agent()
    return found


async def _set(
    install: Install, *, cut: bool = False, users: tuple[str, ...] = (), **rule: tuple[str, ...]
) -> None:
    install.rooms = Rooms(
        install.tenant,
        TEAM,
        guests=() if install.platform == "discord" else (GUEST,),
        admins=(ADMIN,),
        roles={BEN: ("9101",), NEW: ("9101", "9102")},
        rooms={OPEN: None, KEPT: (BEN, NEW, GUEST), SHARED: (ANA, BEN, GUEST)},
        shared=(SHARED,),
        cut=cut,
    )
    policy = TenantAccessPolicy(
        invoker_user_ids=users,
        agent_rules={AGENT_ID: AgentRule.model_validate(rule)} if rule else {},
    )
    async with install.sessions.begin() as session:
        await install.rooms.store(session, FERNET, NOW)
        await set_access_policy(session, tenant_id=install.tenant_id, policy=policy)


async def _who(install: Install) -> set[str | None]:
    """Whom the one connection is shared with, by their id on the platform."""
    [conn] = await install.held()
    async with install.sessions() as session:
        people = await identity.list_principals_by_external_ids(
            session, tenant_id=install.tenant_id, external_ids={*TEAM, GUEST}
        )
    names: dict[uuid.UUID | None, str | None] = {p.account_id: p.external_id for p in people}
    names[None] = None
    return {names[person] for state, person in await install.shared(conn) if state == "approved"}


async def _yes(install: Install, person: str | None, channel: str) -> bool:
    [conn] = await install.held()
    async with install.sessions() as session:
        account_id = None
        if person is not None:
            [found] = await identity.list_principals_by_external_ids(
                session, tenant_id=install.tenant_id, external_ids={person}
            )
            account_id = found.account_id
        key = ConsentKey(
            install.tenant_id, account_id, AGENT_ID, install.platform, channel, "channel"
        )
        return conn.id in await connection_consents.held(session, key, now=install.now)


async def test_anyone_here(install: Install) -> None:
    await _set(install)
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    await install.sweep()
    assert planned.people is None and await _who(install) == {None}


@pytest.mark.parametrize("days", [1, 7])
async def test_everyone_here_waits_for_the_member_list(install: Install, days: int) -> None:
    """After an upgrade the list says of nobody whether they are a guest, so sharing with
    everyone here would reach nobody."""
    await _set(install)
    async with install.sessions.begin() as session:
        await session.execute(text("UPDATE workspace_members SET is_guest = NULL"))
    waits = install.platform != "discord"
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert (planned.waits, planned.people) == (waits, None)
    if waits:
        assert await install.sweep() is False, "it is not done"
        assert (await install.turn()).mcp_servers, "a turn goes on with the server"
        assert install.servers() and not await install.held(), "and nothing is written"
        async with install.sessions() as session:
            assert await connection_moves.open_until(session, tenant_id=install.tenant_id)

    install.now = NOW + timedelta(days=days)
    if days < 7 and install.rooms is not None:
        async with install.sessions.begin() as session:
            await install.rooms.store_members(session, install.now)
    assert await install.sweep() and await _who(install) == {None}, "no admin is asked"
    [conn] = await install.held()
    assert (await install.levels(conn))["search"] == "full", "with the tools as they were"


async def test_a_channel_the_whole_team_can_open(install: Install) -> None:
    await _set(install, runs_in=(OPEN,))
    await install.sweep()
    # Teams names no such channel, so there it is everyone in it; never a guest.
    assert await _who(install) == ({None} if install.platform != "teams" else set(TEAM))


async def test_kept_to_a_channel(install: Install) -> None:
    await _set(install, runs_in=(KEPT,))
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    await install.sweep()

    could = {BEN, NEW, ADMIN}
    assert planned.people == could, "the dry run names them, and nobody else"
    assert await _who(install) == could, "one without an account gets one"
    yes = [await _yes(install, who, KEPT) for who in (BEN, NEW, ADMIN)]
    reads_all = install.platform == "discord"  # its admins read every channel
    assert yes == [True, True, reads_all], "who reads the channel is asked nothing new there"
    assert not await _yes(install, BEN, OPEN), "nor does it open another channel"

    await move.undo(install.deps, install.tenant_id)
    assert await _who(install) == set() and not await _yes(install, BEN, KEPT)


async def test_only_some_people(install: Install) -> None:
    if install.platform == "discord":  # only Discord has roles
        await _set(install, invoker_role_ids=("9101",), runs_in=(SHARED,))
        could = {BEN}
    else:
        await _set(install, users=(ANA,))
        could = {ANA, ADMIN}
    async with install.sessions.begin() as session:
        for each in (ANA, BEN):
            await make_routine(
                session, tenant=install.tenant, agent_id=AGENT_ID,
                agent_name=f"of {each}", created_by_user_id=each,
            )  # fmt: skip
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.stops == tuple(f"of {each}" for each in (ANA, BEN) if each not in could)
    await install.sweep()
    assert await _who(install) == could, "an admin may ask where only the workspace limits it"


async def test_a_data_server_s_runs_go_on_whoever_may_ask_its_agent(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Its Spaces say who reaches it, so the dry run names no run that loses it."""
    install = await Install(committing_sessionmaker).start()
    await _declare(install)
    url = relay_url("https://daimon.example.com/mcp", "ledger")
    install.agent("agent_1", name="ledger", url=url)
    await _set(install, users=(BEN,))
    async with install.sessions.begin() as session:
        routine = await make_routine(
            session, tenant=install.tenant, agent_id="agent_1", created_by_user_id=ANA
        )
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert (planned.people, planned.stops) == (frozenset({BEN, ADMIN}), ())
    await install.sweep()
    async with install.sessions() as session:
        yes = await list_for_place(session, kind="routine", place_id=str(routine.id))
    assert [each.account_id for each in yes] == [install.people[0].account_id]


async def test_a_list_that_cannot_be_read_to_its_end(install: Install) -> None:
    await _set(install, cut=True, runs_in=(KEPT,))
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id=ANA
        )
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.people == frozenset() and planned.waits, "an admin picks, but not yet"
    assert planned.stops == (), "its runs go on meanwhile"
    assert await install.sweep() is False
    assert (await install.turn()).mcp_servers and not await install.held(), (
        "it may be readable soon"
    )
    install.now = NOW + timedelta(days=7)
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert not planned.waits
    await install.sweep()
    assert install.servers() == [] and await _who(install) == set(), "nobody is guessed"

    async with install.sessions() as session:
        [asked] = await connection_requests.list_open(session, tenant_id=install.tenant_id)
    await requests.decide(
        install.deps.changes,
        Actor(install.people[0], admin=True),
        asked.id,
        approve=True,
        skills=None,
    )
    assert await _who(install) == {None}
    assert (await install.levels((await install.held())[0]))["delete"] == "ask", "as it was"


async def test_a_kept_channel_that_outsiders_read(install: Install) -> None:
    await _set(install, runs_in=(SHARED,))
    await install.sweep()
    [conn] = await install.held()
    assert conn.outside and await _yes(install, None, SHARED), "it goes on for them there"
    assert await _who(install) == {ANA, BEN, ADMIN}, "but they get no share"

    async with install.sessions.begin() as session:
        await store.set_outside(
            session, tenant_id=install.tenant_id, connection_id=conn.id, outside=False
        )
    assert not await _yes(install, None, SHARED), "the switch ends it"


async def test_own_sign_ins_in_a_channel(install: Install) -> None:
    ana, ben = install.people
    await _set(install, runs_in=(SHARED,))
    await install.own(ben)
    async with install.sessions.begin() as session:
        for owner in (ANA, BEN):
            await make_routine(
                session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id=owner
            )
    await install.sweep()

    [conn] = await install.held()
    assert (conn.sign_in, conn.outside) == ("person", False), "nobody else uses an own account"
    assert [await _yes(install, who, SHARED) for who in (ANA, BEN, None)] == [False, True, False]
    async with install.sessions() as session:
        people = await connection_consents.list_people(session, tenant_id=install.tenant_id)
    assert people == {ben.account_id}, f"no yes for {ana.platform_user_id}, not for a routine too"
