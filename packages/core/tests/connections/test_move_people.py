"""Whose the moved servers become: those who could ask the agent that day, on each platform."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.connections import manage, move, move_sweep
from daimon.core.connections.model import Actor
from daimon.core.context_prompt import TurnContext
from daimon.core.mcp_identity import relay_url
from daimon.core.stores import (
    connection_consents,
    connection_moves,
    identity,
    turn_outcomes,
)
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.domain import Platform
from daimon.core.stores.platform_names import ChannelSighting, upsert_channel_names
from daimon.core.turn.termination import TerminationReason
from daimon.testing.factories import make_routine
from daimon.testing.room_readers import Rooms
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_move import AGENT_ID, FERNET, NOW, Install, _declare

ANA, BEN, NEW, ADMIN, GUEST = "101", "102", "103", "104", "105"
"""Ana and Ben have an account; the new person and the admin never used Daimon."""
TEAM = (ANA, BEN, NEW, ADMIN)
OPEN, KEPT, SHARED, CLIENT = "7001", "7002", "7003", "7004"
"""People from outside read the last two."""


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
        rooms={
            OPEN: None,
            KEPT: (BEN, NEW, GUEST),
            SHARED: (ANA, BEN, GUEST),
            CLIENT: (ANA, BEN, GUEST),
        },
        shared=(SHARED, CLIENT),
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
    return {names[person] for person in await install.shared(conn)}


async def _yes(install: Install, person: str | None, channel: str) -> bool:
    [conn] = await install.held()
    async with install.sessions() as session:
        account_id = None
        if person is not None:
            [found] = await identity.list_principals_by_external_ids(
                session, tenant_id=install.tenant_id, external_ids={person}
            )
            account_id = found.account_id
        key = ConsentKey(install.tenant_id, account_id, AGENT_ID, install.platform, channel)
        return conn.id in await connection_consents.held(session, key)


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
        await make_routine(
            session, tenant=install.tenant, agent_id="agent_1", created_by_user_id=ANA
        )
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert (planned.people, planned.stops) == (frozenset({BEN, ADMIN}), ())
    await install.sweep()
    [ledger] = await install.held("agent_1")
    assert ledger.preapproved


async def test_a_list_that_cannot_be_read_to_its_end(install: Install) -> None:
    await _set(install, cut=True, runs_in=(KEPT,))
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id=ANA
        )
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.people == frozenset() and planned.waits, "an admin shares it, but not yet"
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

    [conn] = await install.held()
    await manage.share(
        install.deps.changes, Actor(install.people[0], admin=True), conn.id, audience="everyone"
    )
    assert await _who(install) == {None}
    assert (await install.levels((await install.held())[0]))["delete"] == "ask", "as it was"


async def test_a_kept_channel_that_outsiders_read(install: Install) -> None:
    await _set(install, runs_in=(SHARED,))
    await install.sweep()
    [conn] = await install.held()
    assert await install.opened(conn) == {SHARED}, "and in no other channel they read"
    assert await _yes(install, None, SHARED), "it goes on for them there"
    assert await _who(install) == {ANA, BEN, ADMIN}, "but they get no share"
    async with install.sessions() as session:
        people = await connection_consents.list_people(session, tenant_id=install.tenant_id)
    assert people == set(), "the opening says all there is to say of the team there"


async def _turn(
    install: Install,
    channel: str,
    *,
    reason: TerminationReason = TerminationReason.COMPLETED,
    origin: TurnContext = "chat",
    is_dm: bool = False,
    agent_id: str = AGENT_ID,
) -> None:
    async with install.sessions.begin() as session:
        await turn_outcomes.record(
            session,
            turn_outcomes.OutcomeRecord(
                id=uuid.uuid4(), tenant_id=install.tenant_id, account_id=None,
                platform=install.platform, channel_id=channel, thread_id="t-1", agent_id=agent_id,
                session_id=None, origin=origin, reason=reason, started_at=NOW, ended_at=NOW,
                duration_ms=1, recovered=False, error_class=None, release="r", usage_refs=[],
                is_dm=is_dm,
            ),
        )  # fmt: skip


@pytest.mark.parametrize("limited", [False, True])
async def test_one_that_can_be_asked_anywhere_goes_on_where_it_answered(
    install: Install, limited: bool
) -> None:
    await _set(install, users=(ANA,) if limited else ())
    for channel in (SHARED, SHARED, OPEN):
        await _turn(install, channel)
    await _turn(install, CLIENT, reason=TerminationReason.INTERRUPTED)
    await _turn(install, CLIENT, origin="routine")
    await _turn(install, CLIENT, is_dm=True)
    await _turn(install, CLIENT, agent_id="agent_other")
    async with install.sessions.begin() as session:
        await upsert_channel_names(
            session, tenant_id=install.tenant_id, platform=install.platform,
            names={SHARED: ChannelSighting("acme"), CLIENT: ChannelSighting("birch")},
        )  # fmt: skip
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.open_in == ("acme",), "the dry run names it"
    await install.sweep()

    [conn] = await install.held()
    assert await install.opened(conn) == {SHARED}, "an answer to somebody in that channel counts"
    assert await _who(install) == ({ANA, ADMIN} if limited else {None}), "nobody is named for it"
    assert not await _yes(install, None, SHARED), "nor does anything else let those outside in"

    await move.undo(install.deps, install.tenant_id)
    assert await install.opened(conn) == set()


async def test_one_that_never_answered_where_people_from_outside_read(install: Install) -> None:
    await _set(install)
    await _turn(install, OPEN)
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    assert planned.open_in == ()
    await install.sweep()
    [conn] = await install.held()
    assert await install.opened(conn) == set() and await _who(install) == {None}


async def test_one_limited_to_some_people_and_kept_to_channels(install: Install) -> None:
    """It works there for those people and never for the ones from outside."""
    await _set(install, users=(ANA,), runs_in=(SHARED, KEPT))
    await _turn(install, CLIENT)
    await install.sweep()
    [conn] = await install.held()
    assert await install.opened(conn) == {SHARED}, "where it is kept, not where it once answered"
    assert not await _yes(install, None, SHARED)


async def test_one_not_on_claude_is_opened_nowhere(install: Install) -> None:
    """It used no server where people from outside read."""
    await install.on_relay()
    await _set(install, runs_in=(SHARED,))
    await _turn(install, SHARED)
    [planned] = await move_sweep.plan(install.deps, [install.tenant_id])
    await install.sweep()
    [conn] = await install.held()
    assert (planned.open_in, await install.opened(conn)) == ((), set())
    assert not await _yes(install, None, SHARED)


async def test_own_sign_ins_in_a_channel(install: Install) -> None:
    _, ben = install.people
    await _set(install, runs_in=(SHARED,))
    await install.own(ben)
    async with install.sessions.begin() as session:
        for owner in (ANA, BEN):
            await make_routine(
                session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id=owner
            )
    await install.sweep()

    [conn] = await install.held()
    assert (conn.sign_in, await install.opened(conn)) == ("person", set()), "an admin opens it"
    assert [await _yes(install, who, SHARED) for who in (ANA, BEN, None)] == [False] * 3
    async with install.sessions() as session:
        people = await connection_consents.list_people(session, tenant_id=install.tenant_id)
    assert people == set(), "nothing is kept that would say who has an account there"


async def test_own_sign_ins_in_a_channel_of_the_team(install: Install) -> None:
    _, ben = install.people
    await _set(install, runs_in=(KEPT,))
    await install.own(ben)
    async with install.sessions.begin() as session:
        await make_routine(
            session, tenant=install.tenant, agent_id=AGENT_ID, created_by_user_id=ANA
        )
    await install.sweep()
    assert [await _yes(install, who, KEPT) for who in (BEN, NEW, None)] == [True, False, False]
    async with install.sessions() as session:
        people = await connection_consents.list_people(session, tenant_id=install.tenant_id)
    assert people == {ben.account_id}, "no yes for who never signed in, not for a routine too"
