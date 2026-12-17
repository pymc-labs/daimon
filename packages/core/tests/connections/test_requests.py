"""Every change to a connection goes through one module that applies the approval rules."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid

from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections import requests
from daimon.core.connections.model import Actor, Decided, Done, Refused, Waiting
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow, ShareRow, ToolNote

from .conftest import AGENT_ID, NOW, World

URL = "https://docs.example.com/mcp"


async def _add(world: World, actor: Actor, name: str = "Docs", url: str = URL) -> ConnectionRow:
    done = await requests.add(world.deps, actor, name=name, url=url, sign_in="none")
    assert isinstance(done, Done) and done.connection is not None, done
    return done.connection


async def _tools(world: World, conn: ConnectionRow) -> dict[str, tuple[str, str | None]]:
    async with world.deps.sessions() as session:
        rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return {r.name: (r.state, r.kind) for r in rows}


async def _note_tools(world: World, conn: ConnectionRow) -> None:
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            listed=[
                ToolNote(n, f"d-{n}", k, {}) for n, k in (("look", "read"), ("edit", "change"))
            ],
        )


async def test_an_admins_share_applies_at_once_and_a_members_waits(world: World) -> None:
    conn = await _add(world, world.member)

    asked = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(asked, Waiting) and asked.text == "Waiting for an admin."

    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done) and shared.share is not None
    assert shared.share.state == "approved", "an admin's own share needs no request"


async def test_a_looser_changes_setting_waits_and_a_tighter_one_applies(world: World) -> None:
    conn = await _add(world, world.member)

    looser = await requests.set_changes(world.deps, world.member, conn.id, "ask")
    assert isinstance(looser, Waiting) and looser.request.payload == {"changes": "ask"}
    assert (await _stored(world, conn)).changes == "reads", "nothing changed while it waits"

    assert isinstance(await requests.set_changes(world.deps, world.admin, conn.id, "allowed"), Done)
    assert (await _stored(world, conn)).changes == "allowed"

    assert isinstance(await requests.set_changes(world.deps, world.member, conn.id, "reads"), Done)
    assert (await _stored(world, conn)).changes == "reads", "tighter applies at once, for the adder"


async def _stored(world: World, conn: ConnectionRow) -> ConnectionRow:
    async with world.deps.sessions() as session:
        found = await store.get_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert found is not None
    return found


async def test_the_first_approved_share_applies_tool_kinds_and_the_skills_mode(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    asked = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(asked, Waiting)

    refused = await requests.decide(world.deps, world.member, asked.request.id, approve=True)
    assert isinstance(refused, Refused), "a member cannot decide"

    first, second = await asyncio.gather(
        requests.decide(world.deps, world.admin, asked.request.id, approve=True, skills="free"),
        requests.decide(world.deps, world.other_admin, asked.request.id, approve=True),
    )
    decided = [r for r in (first, second) if isinstance(r, Decided)]
    assert len(decided) == 1, "two admins pressing together give one decision"
    assert "approved" in decided[0].told
    assert await _tools(world, conn) == {
        "look": ("approved", "read"),
        "edit": ("approved", "change"),
    }
    assert (await _stored(world, conn)).skills == "free"


async def test_declining_a_share_drops_it_and_declining_new_tools_leaves_them_waiting(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    asked = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(asked, Waiting)
    declined = await requests.decide(world.deps, world.admin, asked.request.id, approve=False)
    assert isinstance(declined, Decided) and "declined" in declined.told
    async with world.deps.sessions() as session:
        assert await store.list_shares(session, tenant_id=conn.tenant_id) == []
    assert (await _tools(world, conn))["edit"] == ("waiting", None)


async def test_a_member_cannot_add_a_signed_or_door_connection(world: World) -> None:
    entry = SignedIdentityServer(
        name="records",
        url="https://records.example.com/mcp",
        issuer="daimon",
        audience="https://records.example.com",
        direct_calls=True,
    )
    deps = dataclasses.replace(world.deps, identity=McpIdentitySettings(servers=[entry]))
    for sign_in in ("signed", "door"):
        outcome = await requests.add(
            deps, world.member, name="Records", url="", sign_in=sign_in, signed_server="records"
        )
        assert isinstance(outcome, Refused) and "Ask an admin" in outcome.text
    plain = await requests.add(
        deps, world.member, name="Plain", url="http://docs.example.com", sign_in="none"
    )
    assert isinstance(plain, Refused), "an address must be public https"
    bad_entry = await requests.add(
        deps, world.admin, name="Records", url="", sign_in="signed", signed_server="nope"
    )
    assert isinstance(bad_entry, Refused), "a signed connection names an operator entry"

    person = dataclasses.replace(world.admin.person, workspace_id="g-1")
    added = await requests.add(
        deps, Actor(person, admin=True), name="Records", url="", sign_in="signed",
        signed_server="records",
    )  # fmt: skip
    assert isinstance(added, Done) and added.connection is not None
    assert added.connection.url == entry.url, "the address is the operator entry's"


async def test_a_name_that_is_taken_gets_a_number(world: World) -> None:
    first = await _add(world, world.member)
    second = await _add(world, world.member, url="https://docs2.example.com/mcp")
    assert (first.key, second.key) == ("docs", "docs-2")
    again = await requests.add(world.deps, world.member, name="Other", url=URL, sign_in="none")
    assert isinstance(again, Refused) and "already added" in again.text


async def test_resume_is_for_an_admin_or_the_adder_while_nothing_is_shared(world: World) -> None:
    conn = await _add(world, world.member)
    assert isinstance(await requests.pause(world.deps, world.member, conn.id), Done)
    assert isinstance(await requests.resume(world.deps, world.member, conn.id), Done)

    await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    await requests.pause(world.deps, world.member, conn.id)
    refused = await requests.resume(world.deps, world.member, conn.id)
    assert isinstance(refused, Refused) and "Ask an admin" in refused.text
    assert (await _stored(world, conn)).paused
    assert isinstance(await requests.resume(world.deps, world.admin, conn.id), Done)
    assert isinstance(await requests.pause(world.deps, world.other_member, conn.id), Refused)


async def test_remove_takes_the_connection_from_agents_and_deletes_sign_ins(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    assert isinstance(
        await requests.share(world.deps, world.admin, conn.id, audience="everyone"), Done
    )
    from daimon.core.connections import agents

    assert isinstance(await agents.give(world.deps, world.member, conn.id, AGENT_ID), Done)
    assert world.state.agents[AGENT_ID]["mcp_servers"], "the agent holds the connection"
    async with world.deps.sessions.begin() as session:
        await connector_tokens.upsert_connector_token(
            session,
            tenant_id=conn.tenant_id,
            account_id=world.member.person.account_id,
            agent_id=conn.id,
            server_url=conn.url,
            access_token_encrypted=b"x",
            refresh_token_encrypted=None,
            token_endpoint="https://auth.example.com/token",
            client_id="client",
            client_secret_encrypted=None,
            token_endpoint_auth_method="none",
            scope=None,
            resource=None,
            expires_at=None,
            refresh_owner="daimon",
            now=NOW,
        )

    assert isinstance(await requests.remove(world.deps, world.other_member, conn.id), Refused)
    assert isinstance(await requests.remove(world.deps, world.member, conn.id), Done)

    assert world.state.agents[AGENT_ID]["mcp_servers"] == [], "the agent no longer holds it"
    async with world.deps.sessions() as session:
        assert (
            await store.get_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
            is None
        )
        left = await connector_tokens.list_connector_tokens(
            session,
            tenant_id=conn.tenant_id,
            agent_id=conn.id,
            account_id=world.member.person.account_id,
        )
    assert left == (), "people's sign-ins to it are deleted"


def test_status_is_paused_then_waiting_then_review_then_ready() -> None:
    from .support import connection

    conn = connection()

    def share(state: str) -> ShareRow:
        return ShareRow.model_validate(
            dict.fromkeys(
                ("agent_id", "person_id", "space_id", "requested_by", "decided_by", "decided_at"),
                None,
            )
            | {
                "id": uuid.uuid4(),
                "tenant_id": conn.tenant_id,
                "connection_id": conn.id,
                "audience": "everyone",
                "state": state,
                "created_at": NOW,
            }
        )

    waiting_tool = ConnectionToolRow.model_validate(
        {
            "tenant_id": conn.tenant_id,
            "connection_id": conn.id,
            "name": "look",
            "digest": "d",
            "suggested": "read",
            "kind": None,
            "state": "waiting",
            "snapshot": {},
            "reviewed_by": None,
            "reviewed_at": None,
        }
    )
    pending, approved = share("pending"), share("approved")
    assert requests.status(conn, [], [waiting_tool], []) == "ready", (
        "an unshared connection is ready"
    )
    assert requests.status(conn, [approved], [waiting_tool], []) == "review"
    assert requests.status(conn, [approved, pending], [waiting_tool], []) == "waiting"
    paused = conn.model_copy(update={"paused": True})
    assert requests.status(paused, [pending], [waiting_tool], []) == "paused"


async def test_an_agent_share_applies_at_once_for_an_admin_and_waits_for_a_member(
    world: World,
) -> None:
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.mux_backend import resource_scope
    from daimon.core.mux_compat import retrieve_agent

    agent = await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )
    waiting = await requests.share_agent(world.deps, world.member, agent, audience="everyone")
    assert isinstance(waiting, Waiting)
    done = await requests.share_agent(world.deps, world.admin, agent, audience="everyone")
    assert isinstance(done, Done) and done.share is not None
    assert done.share.agent_id == derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=AGENT_ID)
    assert isinstance(
        await requests.unshare_agent(world.deps, world.member, agent, done.share.id), Done
    )
