"""Giving a connection to an agent and taking it back: one row, and nothing copied."""

from __future__ import annotations

import dataclasses

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections import agents, keys, requests
from daimon.core.connections.model import (
    ADMIN_ONLY,
    KEYS_OFF,
    NOT_YOURS,
    Actor,
    Done,
    Refused,
)
from daimon.core.defaults.metadata import MA_METADATA_KEY_ISOLATED
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_mcp_credentials as credentials
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, ToolNote
from daimon.core.stores.security_audit import list_events
from daimon.testing.ma_models import ma_agent

from .conftest import AGENT_ID, NOW, World


async def _added(
    world: World, *, sign_in: str = "none", name: str = "Docs", host: str = "docs"
) -> ConnectionRow:
    done = await requests.add(
        world.deps,
        world.member,
        name=name,
        url=f"https://{host}.example.com/mcp",
        sign_in=sign_in,  # type: ignore[arg-type]
    )
    assert isinstance(done, Done) and done.connection is not None
    return done.connection


def _agent(world: World, agent_id: str = AGENT_ID, **metadata: str) -> BetaManagedAgentsAgent:
    return ma_agent(id=agent_id, name="helper", tenant_id=world.tenant_id, metadata=metadata)


async def _held(world: World, conn: ConnectionRow) -> list[str]:
    async with world.deps.sessions() as session:
        rows = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return [row.agent_id for row in rows]


async def test_giving_a_connection_is_one_row_and_the_agent_is_not_changed(world: World) -> None:
    conn = await _added(world)
    before = dict(world.state.agents[AGENT_ID])

    given = await agents.give(world.deps, world.member, conn.id, _agent(world))

    assert isinstance(given, Done)
    assert await _held(world, conn) == [AGENT_ID]
    assert world.state.agents[AGENT_ID] == before, "no server or tool is written to the agent"
    assert await agents.give(world.deps, world.member, conn.id, _agent(world)) == given


@pytest.mark.parametrize("agent_id", ["sh_agent_1", "dm_agent_1"])
async def test_an_agent_kept_by_daimon_is_given_a_connection_too(
    world: World, agent_id: str
) -> None:
    conn = await _added(world)
    assert isinstance(
        await agents.give(world.deps, world.admin, conn.id, _agent(world, agent_id)), Done
    )
    assert await _held(world, conn) == [agent_id]


async def test_only_the_adder_or_an_admin_gives_a_connection_to_an_agent(world: World) -> None:
    conn = await _added(world)
    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done)
    refused = await agents.give(world.deps, world.other_member, conn.id, _agent(world))
    assert refused == Refused(NOT_YOURS), "reaching it is not enough"
    assert await _held(world, conn) == []
    assert isinstance(await agents.give(world.deps, world.admin, conn.id, _agent(world)), Done)


async def test_a_connection_that_signs_in_per_person_or_signed_is_given_too(world: World) -> None:
    admin = Actor(dataclasses.replace(world.admin.person, workspace_id="g-1"), admin=True)
    entry = SignedIdentityServer(
        name="ledger", url="https://ledger.example.com/mcp", issuer="daimon",
        audience="https://ledger.example.com", direct_calls=True, agents=("helper",),
    )  # fmt: skip
    deps = dataclasses.replace(world.deps, identity=McpIdentitySettings(servers=[entry]))
    person = await _added(world, sign_in="person")
    added = await requests.add(
        deps, admin, name="ledger", url="", sign_in="signed", signed_server="ledger"
    )
    assert isinstance(added, Done) and added.connection is not None

    for conn in (person, added.connection):
        assert isinstance(await agents.give(deps, admin, conn.id, _agent(world)), Done)
        assert await _held(world, conn) == [AGENT_ID]


async def _names(world: World) -> list[str]:
    async with world.deps.sessions() as session:
        held = await store.agent_connections(session, tenant_id=world.tenant_id, agent_id=AGENT_ID)
    return [row.name for _, row in held]


async def test_an_agent_calls_each_connection_by_its_own_name(world: World) -> None:
    """Two connections of one address are two servers; a taken name is refused, not changed."""
    one, two = [await _added(world, name=name) for name in ("Docs", "Notes")]
    agent = _agent(world)
    assert isinstance(await agents.give(world.deps, world.admin, one.id, agent, name="wiki"), Done)
    taken = await agents.give(world.deps, world.admin, two.id, agent, name="wiki")
    assert isinstance(taken, Refused) and "already uses this name" in taken.text
    kept = await agents.give(world.deps, world.admin, two.id, agent, name="daimon-mcp")
    assert isinstance(kept, Refused) and "cannot use this name" in kept.text
    assert isinstance(await agents.give(world.deps, world.admin, two.id, agent), Done)
    assert await _names(world) == ["notes", "wiki"]


async def test_only_an_admin_opens_a_given_connection_to_outsiders(world: World) -> None:
    conn = await _added(world)
    turn = {"connection_id": conn.id, "agent_id": AGENT_ID, "outside": True}
    not_given = await agents.set_outside(world.deps, world.admin, **turn)
    assert not_given == Refused(agents.NOT_GIVEN)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, _agent(world)), Done)
    refused = await agents.set_outside(world.deps, world.member, **turn)
    assert refused == Refused(ADMIN_ONLY), "who added and gave it may not"
    assert isinstance(await agents.set_outside(world.deps, world.admin, **turn), Done)
    async with world.deps.sessions() as session:
        ((_, held),) = await store.agent_connections(
            session, tenant_id=conn.tenant_id, agent_id=AGENT_ID
        )
        events = await list_events(session, tenant_id=conn.tenant_id)
    assert held.outside
    assert sorted((e.outcome, e.reason) for e in events) == [
        ("allowed", "on"), ("denied", "not_admin"), ("denied", "not_given"),
    ], "each try is in the audit"  # fmt: skip


async def test_without_keys_only_a_connection_that_keeps_none_works(world: World) -> None:
    off = dataclasses.replace(world.deps, fernet=None)
    conn = await _added(world)
    assert isinstance(await agents.give(off, world.member, conn.id, _agent(world)), Done)
    keyed = await _added(world, sign_in="key", name="Wiki", host="wiki")
    mail = await _added(world, sign_in="person", name="Mail", host="mail")
    refused = Refused(KEYS_OFF)
    assert await keys.set_key(off, world.member, keyed.id, "s3cret") == refused
    for each in (keyed, mail):
        assert await agents.give(off, world.admin, each.id, _agent(world)) == refused
        added = await requests.add(
            off, world.member, name="New", url=each.url, sign_in=each.sign_in
        )
        assert added == refused


async def test_an_agent_without_daimons_tools_is_not_given_a_connection(world: World) -> None:
    conn = await _added(world)
    isolated = _agent(world, **{MA_METADATA_KEY_ISOLATED: "true"})

    refused = await agents.give(world.deps, world.admin, conn.id, isolated)

    assert refused == Refused(
        "This agent does not have Daimon's tools, so it cannot use connections. Ask an admin."
    )
    assert await _held(world, conn) == []


async def test_a_paused_connection_or_one_without_its_key_is_not_given(world: World) -> None:
    conn = await _added(world)
    assert isinstance(await requests.pause(world.deps, world.member, conn.id), Done)
    refused = await agents.give(world.deps, world.member, conn.id, _agent(world))
    assert isinstance(refused, Refused) and refused.text.endswith("or ask an admin.")

    keyed = await _added(world, sign_in="key", name="Wiki", host="wiki")
    refused = await agents.give(world.deps, world.member, keyed.id, _agent(world))
    assert refused == Refused("This connection has no saved key yet. Save its key first.")
    assert await _held(world, conn) == await _held(world, keyed) == []


async def test_a_give_says_when_no_tool_is_approved_yet(world: World) -> None:
    conn = await _added(world)
    first = await agents.give(world.deps, world.member, conn.id, _agent(world))
    assert isinstance(first, Done) and first.text == (
        "Docs is given to the agent. Its tools stay off until an admin approves them."
    )
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("look", "d", "read", {})],
        )  # fmt: skip
        await store.set_tool(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, name="look",
            state="approved", kind="read", by=world.admin.person.account_id, now=NOW,
        )  # fmt: skip
    again = await agents.give(world.deps, world.member, conn.id, _agent(world))
    assert isinstance(again, Done) and again.text == "Docs is given to the agent."


async def test_a_shared_key_stays_in_the_connection_and_is_never_copied_to_an_agent(
    world: World,
) -> None:
    conn = await _added(world, sign_in="key")
    assert isinstance(await keys.set_key(world.deps, world.member, conn.id, "s3cret"), Done)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, _agent(world)), Done)
    assert isinstance(await keys.set_key(world.deps, world.admin, conn.id, "rotated"), Done)

    async with world.deps.sessions() as session:
        stored = await store.get_connection(
            session, tenant_id=conn.tenant_id, connection_id=conn.id
        )
        copies = await credentials.list_credentials(
            session,
            tenant_id=conn.tenant_id,
            agent_id=derive_agent_uuid(tenant_id=conn.tenant_id, ma_agent_id=AGENT_ID),
        )
    assert stored is not None and stored.key_ciphertext is not None
    assert b"rotated" not in stored.key_ciphertext, "the key is stored sealed"
    assert not copies, "the agent holds no copy"


async def test_taking_a_connection_deletes_its_row_and_touches_nothing_else(world: World) -> None:
    conn = await _added(world)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, _agent(world)), Done)
    assert isinstance(
        await agents.give(world.deps, world.member, conn.id, _agent(world, "agent_other")), Done
    )
    before = dict(world.state.agents[AGENT_ID])

    taken = await agents.take(world.deps, world.member, conn.id, AGENT_ID)

    assert taken == Done("Docs is taken from the agent.", connection=conn)
    assert await _held(world, conn) == ["agent_other"]
    assert world.state.agents[AGENT_ID] == before


async def test_removing_a_connection_removes_what_it_gave(world: World) -> None:
    conn = await _added(world)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, _agent(world)), Done)

    assert isinstance(await requests.remove(world.deps, world.member, conn.id), Done)

    assert await _held(world, conn) == []
    assert await requests.remove(world.deps, world.member, conn.id) == Refused(agents.GONE)
