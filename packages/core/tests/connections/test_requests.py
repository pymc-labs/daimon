"""Every change to a connection goes through one module that applies the approval rules."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid

import pytest
from daimon.core.config import McpIdentitySettings, SignedIdentityServer
from daimon.core.connections import agents, inbox, requests, views
from daimon.core.connections.model import (
    ADMIN_ONLY,
    NOT_YOURS,
    Actor,
    Decided,
    Done,
    Person,
    Refused,
    Waiting,
)
from daimon.core.connections.people import NO_SPACE_MEMBERS, SPACE_MEMBERS
from daimon.core.connections.review import digest, note_listing
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.permissions import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    ConnectionToolRow,
    ShareRow,
    ToolNote,
)
from daimon.core.stores.security_audit import list_events
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from pydantic import JsonValue

from .conftest import AGENT_ID, NOW, World
from .support import connection, named_space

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
    assert isinstance(asked, Waiting) and asked.text == (
        "Waiting for an admin. An admin gets a private message to decide it, "
        "and you get one with the decision."
    )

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
    chosen = "free" if isinstance(first, Decided) else "review"
    assert (await _stored(world, conn)).skills == chosen, "the choice of the admin who decided"


async def test_only_the_first_share_approves_tools_and_only_those_it_named(world: World) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    asked = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(asked, Waiting)
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("edit", "d-edit-2", "change", {})],
        )  # fmt: skip
    decided = await requests.decide(world.deps, world.admin, asked.request.id, approve=True)
    assert isinstance(decided, Decided) and decided.request.share_id is not None
    assert await _tools(world, conn) == {
        "look": ("approved", "read"),
        "edit": ("waiting", "change"),
    }, "a wording that came after the request was named stays waiting"
    async with world.deps.sessions() as session:
        asks = await queue.list_open(session, tenant_id=conn.tenant_id)
    assert [r.payload for r in asks if r.kind == "tools"] == [{"tools": {"d-edit-2": "edit"}}], (
        "and gets a request of its own"
    )

    assert isinstance(
        await requests.unshare(world.deps, world.admin, decided.request.share_id), Done
    )
    again = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(again, Done) and again.text == "Shared.", "after a review, no share approves"
    assert (await _tools(world, conn))["edit"] == ("waiting", "change")


async def test_an_admins_own_first_share_says_which_tools_it_approved(world: World) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    done = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(done, Done)
    assert done.text == "Shared. Tools approved: edit (change), look (read)."


async def test_a_declined_share_is_dropped_but_its_request_stays_to_tell_the_requester(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    asked = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(asked, Waiting)
    declined = await requests.decide(world.deps, world.admin, asked.request.id, approve=False)
    assert isinstance(declined, Decided)
    assert declined.told == "Your request to share Docs was declined. Ask an admin."
    async with world.deps.sessions.begin() as session:
        assert await store.list_shares(session, tenant_id=conn.tenant_id) == []
        kept = await queue.get_request(
            session, tenant_id=conn.tenant_id, request_id=asked.request.id
        )
        untold = await queue.claim_untold(session, platform="discord", now=NOW)
    assert kept is not None and kept.state == "declined" and kept.share_id is None
    assert [r.id for r in untold] == [asked.request.id], "the requester is still told"
    assert (await _tools(world, conn))["edit"] == ("waiting", None)


async def _open_ids(world: World) -> list[uuid.UUID]:
    return [a.request.id for a in await inbox.open_requests(world.deps.sessions, world.tenant_id)]


async def test_an_admin_who_does_what_an_open_request_asks_settles_it(world: World) -> None:
    conn = await _add(world, world.member)
    wait = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    loose = await requests.set_changes(world.deps, world.member, conn.id, "allowed")
    assert isinstance(wait, Waiting) and isinstance(loose, Waiting)

    await requests.set_changes(world.deps, world.admin, conn.id, "ask")
    assert await _open_ids(world) == [wait.request.id, loose.request.id], "another value asks on"
    await requests.set_changes(world.deps, world.admin, conn.id, "allowed")
    await requests.share(world.deps, world.admin, conn.id, audience="everyone")

    assert await _open_ids(world) == []
    for request in (wait.request, loose.request):
        async with world.deps.sessions() as session:
            settled = await queue.get_request(
                session, tenant_id=world.tenant_id, request_id=request.id
            )
        assert settled is not None and settled.state == "approved"
        assert settled.decided_by == world.admin.person.account_id and settled.decided_at == NOW


async def test_an_admins_agent_share_settles_the_members_waiting_one(world: World) -> None:
    agent = await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )
    waiting = await requests.share_agent(world.deps, world.member, agent, audience="everyone")
    assert isinstance(waiting, Waiting)
    before = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    await requests.share_agent(world.deps, world.admin, agent, audience="everyone")
    after = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    assert await _open_ids(world) == []
    assert [s.state for s in before.shares] == ["pending"] and before.refusal is None
    assert [(s.state, s.audience) for s in after.shares] == [("approved", "everyone")]


@pytest.mark.parametrize("who", ["stranger", "nobody", "a_space", "a_person_and_space"])
async def test_a_share_names_someone_of_this_workspace(world: World, who: str) -> None:
    async with world.deps.sessions.begin() as session:
        elsewhere = await make_account(session, tenant=await make_tenant(session, workspace_id="x"))
    conn = await _add(world, world.member)
    person, space = {
        "stranger": (elsewhere.id, None),
        "nobody": (uuid.uuid4(), None),
        "a_space": (None, uuid.uuid4()),
        "a_person_and_space": (world.other_member.person.account_id, uuid.uuid4()),
    }[who]
    audience: Audience = "space" if person is None else "person"
    refused = await requests.share(
        world.deps, world.admin, conn.id, audience=audience, person_id=person, space_id=space
    )
    assert refused == Refused("Choose who to share with.")
    agent = await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )
    assert refused == await requests.share_agent(
        world.deps, world.admin, agent, audience=audience, person_id=person, space_id=space
    )
    ok = await requests.share(
        world.deps, world.admin, conn.id,
        audience="person", person_id=world.other_member.person.account_id,
    )  # fmt: skip
    assert isinstance(ok, Done), "a person of the workspace is fine"
    space = await named_space(world.deps.sessions, world.tenant_id, "Research")
    assert isinstance(
        await requests.share(world.deps, world.admin, conn.id, audience="space", space_id=space),
        Done,
    ), "so is a named Space of it"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_a_space_is_an_audience_only_where_spaces_have_members(
    world: World, platform: str
) -> None:
    async with world.deps.sessions.begin() as session:
        tenant = await make_tenant(session, platform=platform)  # pyright: ignore[reportArgumentType]
        account = await make_account(session, tenant=tenant)
    admin = Actor(Person(tenant.id, account.id, platform, "u9"), admin=True)
    conn = await _add(world, admin)
    space = await named_space(world.deps.sessions, tenant.id, "Research")

    shared = await requests.share(world.deps, admin, conn.id, audience="space", space_id=space)

    if platform in SPACE_MEMBERS:
        assert isinstance(shared, Done)
    else:
        assert shared == Refused(NO_SPACE_MEMBERS), "Spaces have no members to share with here"


async def test_the_adder_is_not_offered_a_share(world: World) -> None:
    conn = await _add(world, world.member)
    adder = world.member.person.account_id
    refused = await requests.share(
        world.deps, world.admin, conn.id, audience="person", person_id=adder
    )
    assert refused == Refused("The person who added Docs already reaches it.")
    async with world.deps.sessions() as session:
        assert await store.list_shares(session, tenant_id=world.tenant_id) == []


async def test_an_admin_is_not_offered_a_share_of_an_agent(world: World) -> None:
    agent = await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )
    me = world.admin.person.account_id
    refused = await requests.share_agent(
        world.deps, world.admin, agent, audience="person", person_id=me
    )
    assert refused == Refused("You already see every agent from your coding tool.")
    async with world.deps.sessions() as session:
        assert await store.list_shares(session, tenant_id=world.tenant_id) == []


async def test_a_member_cannot_add_a_signed_connection(world: World) -> None:
    entry = SignedIdentityServer(
        name="records",
        url="https://records.example.com/mcp",
        issuer="daimon",
        audience="https://records.example.com",
        direct_calls=True,
    )
    deps = dataclasses.replace(world.deps, identity=McpIdentitySettings(servers=[entry]))
    outcome = await requests.add(
        deps, world.member, name="Records", url="", sign_in="signed", signed_server="records"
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


DOOR = {
    "name": "ledger", "url": "https://ledger.example.com/mcp", "issuer": "daimon",
    "audience": "ledger", "agents": ["helper"], "workspaces": ["discord:g-1"],
    "door": {"tools": [["summary", "read"]]},
}  # fmt: skip


async def test_no_connection_is_added_under_a_doors_name_or_at_its_address(world: World) -> None:
    deps = dataclasses.replace(world.deps, identity=McpIdentitySettings(servers=[DOOR]))  # pyright: ignore[reportArgumentType]
    admin = Actor(dataclasses.replace(world.admin.person, workspace_id="g-1"), admin=True)
    for name, url in (
        ("Ledger", URL),
        ("Books", "https://ledger.example.com/mcp"),
        ("Books", "https://daimon.example.com/mcp-identity/ledger"),
        ("Books", "https://daimon.example.com/mcp/connectors/ledger"),
    ):
        refused = await requests.add(deps, admin, name=name, url=url, sign_in="none")
        assert refused == Refused("This connection isn’t ready yet. Nothing was changed."), url
    signed = await requests.add(
        deps, admin, name="Books", url="", sign_in="signed", signed_server="ledger"
    )
    assert isinstance(signed, Refused), "a door is never taken as a signed server"
    async with deps.sessions() as session:
        assert await store.list_connections(session, tenant_id=world.tenant_id) == []


async def test_a_name_that_is_taken_gets_a_number(world: World) -> None:
    first = await _add(world, world.member)
    second = await _add(world, world.member)
    assert (first.key, second.key) == ("docs", "docs-2"), "one address may be added twice"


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


async def test_remove_deletes_the_connections_agents_and_sign_ins(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    assert isinstance(
        await requests.share(world.deps, world.admin, conn.id, audience="everyone"), Done
    )
    given = ma_agent(id=AGENT_ID, name="helper", tenant_id=world.tenant_id)
    assert isinstance(await agents.give(world.deps, world.member, conn.id, given), Done)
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

    async with world.deps.sessions() as session:
        assert (
            await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id) == []
        ), "the agent no longer holds it"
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
            "noted_at": NOW,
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


@pytest.mark.parametrize("approve", [True, False])
async def test_an_admin_gives_a_connection_a_member_asked_for(world: World, approve: bool) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    agent = ma_agent(id=AGENT_ID, name="helper", tenant_id=world.tenant_id)
    refused = await requests.ask_for_agent(world.deps, world.other_member, conn.id, agent)
    assert refused == Refused(NOT_YOURS)
    waiting = await requests.ask_for_agent(world.deps, world.member, conn.id, agent)
    again = await requests.ask_for_agent(world.deps, world.member, conn.id, agent)
    assert isinstance(waiting, Waiting) and isinstance(again, Waiting)
    assert waiting.request.id == again.request.id, "one open request a person"
    entry = await inbox.asked(world.deps.sessions, world.tenant_id, waiting.request.id)
    assert entry is not None and entry.agent == "helper"
    assert [t.name for t in entry.tools] == ["edit", "look"]
    assert inbox.detail(entry).startswith("helper\n")
    async with world.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id,
            listed=[ToolNote("look", "d-look", "read", {}), ToolNote("edit", "new", "change", {})],
        )  # fmt: skip

    decided = await requests.decide(world.deps, world.admin, waiting.request.id, approve=approve)

    assert isinstance(decided, Decided)
    async with world.deps.sessions() as session:
        held = await store.list_agents(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    if approve:
        assert [(h.agent_id, h.given_by) for h in held] == [
            (AGENT_ID, world.admin.person.account_id)
        ], "an admin gave it, so the member tries no tool that waits"
        assert await _tools(world, conn) == {
            "look": ("approved", "read"),
            "edit": ("waiting", "change"),
        }
        assert decided.told == "helper can use Docs now."
    else:
        assert not held and (await _tools(world, conn))["look"] == ("waiting", None)
        assert decided.told.endswith("was declined. Ask an admin.")


async def test_no_request_gives_a_connection_to_a_channel_s_own_agent(world: World) -> None:
    """It changes only inside its channel, and an admin decides a request anywhere."""
    conn = await _add(world, world.member)
    agent = ma_agent(id=AGENT_ID, name="helper", tenant_id=world.tenant_id)
    before = await requests.ask_for_agent(world.deps, world.member, conn.id, agent)
    assert isinstance(before, Waiting)
    async with world.deps.sessions.begin() as session:
        await set_access_policy(
            session,
            tenant_id=world.tenant_id,
            policy=TenantAccessPolicy(
                channel_rules={"C9": ChannelRule(readers="own", writers="own")},
                agent_rules={"helper": AgentRule(runs_in=("C9",))},
            ),
        )
    approved = await requests.decide(world.deps, world.admin, before.request.id, approve=True)
    asked = await requests.ask_for_agent(world.deps, world.member, conn.id, agent)
    for refused in (approved, asked):
        assert isinstance(refused, Refused) and "belongs to one channel" in refused.text


async def test_an_approval_covers_only_what_its_card_showed(world: World) -> None:
    conn = await _add(world, world.member)
    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done)

    def tool(name: str, text: str) -> dict[str, JsonValue]:
        return {"name": name, "description": text, "inputSchema": {"type": "object"}}

    async def note(*listed: dict[str, JsonValue]) -> queue.ConnectionRequestRow:
        async with world.deps.sessions.begin() as session:
            await note_listing(session, conn, listed)
            (asked,) = await queue.list_open(session, tenant_id=conn.tenant_id)
        return asked

    old = await note(tool("look", "v1"), tool("edit", "v1"))
    new = await note(tool("look", "v1"), tool("edit", "v2"))
    assert new.id != old.id, "a changed ask is a new request"
    gone = await requests.decide(world.deps, world.admin, old.id, approve=True)
    assert isinstance(gone, Refused) and "gone" in gone.text
    assert await _tools(world, conn) == {"look": ("waiting", None), "edit": ("waiting", None)}

    async with world.deps.sessions.begin() as session:
        stale = await queue.open_request(
            session, tenant_id=conn.tenant_id, kind="tools", connection_id=conn.id,
            payload={"tools": {"stale": "look", digest(tool("edit", "v2")): "edit"}},
            requested_by=None,
        )  # fmt: skip
    decided = await requests.decide(world.deps, world.admin, stale.id, approve=True)
    assert isinstance(decided, Decided)
    assert await _tools(world, conn) == {"look": ("waiting", None), "edit": ("approved", "change")}


async def test_only_an_admin_opens_a_connection_to_outsiders_and_only_while_everyone_has_it(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    assert not (await _stored(world, conn)).outside, "off to begin with"

    unshared = await requests.set_outside(world.deps, world.admin, conn.id, outside=True)
    assert unshared == Refused(requests.NOT_TEAM_WIDE), "nobody here has it yet"
    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done) and shared.share is not None
    refused = await requests.set_outside(world.deps, world.member, conn.id, outside=True)
    assert refused == Refused(ADMIN_ONLY), "who added it may not"
    assert not (await _stored(world, conn)).outside

    opened = await requests.set_outside(world.deps, world.admin, conn.id, outside=True)
    assert isinstance(opened, Done) and opened.connection is not None and opened.connection.outside
    assert (await _stored(world, conn)).outside

    assert isinstance(await requests.unshare(world.deps, world.admin, shared.share.id), Done)
    assert not (await _stored(world, conn)).outside, "it ends with the share to everyone"
    async with world.deps.sessions() as session:
        events = await list_events(session, tenant_id=conn.tenant_id)
    assert sorted((e.outcome, e.reason) for e in events) == [
        ("allowed", "on"), ("denied", "not_admin"), ("denied", "not_team_wide"),
    ], "each try is in the audit"  # fmt: skip


async def test_a_share_to_one_person_does_not_let_outsiders_in(world: World) -> None:
    conn = await _add(world, world.member)
    done = await requests.share(
        world.deps,
        world.admin,
        conn.id,
        audience="person",
        person_id=world.other_member.person.account_id,
    )
    assert isinstance(done, Done)
    refused = await requests.set_outside(world.deps, world.admin, conn.id, outside=True)
    assert refused == Refused(requests.NOT_TEAM_WIDE)
    off = await requests.set_outside(world.deps, world.admin, conn.id, outside=False)
    assert isinstance(off, Done), "turning it off needs no share"
