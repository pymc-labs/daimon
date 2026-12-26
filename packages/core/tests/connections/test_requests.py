"""Every change to a connection goes through one module that applies the approval rules."""

from __future__ import annotations

import asyncio
import dataclasses
import uuid

import pytest
import sqlalchemy as sa
from daimon.core._models import Tenant
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import inbox, keys, requests, views
from daimon.core.connections.manage_card import manage_card
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    KEYS_OFF,
    Actor,
    Decided,
    Done,
    Person,
    Refused,
    Waiting,
)
from daimon.core.connections.people import NO_SPACE_MEMBERS, SPACE_MEMBERS
from daimon.core.connections.review import (
    INSTRUCTIONS,
    digest,
    note_listing,
    with_instructions,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores import connection_requests as queue
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    ConnectionToolRow,
    Level,
    ShareRow,
    SkillNote,
    ToolNote,
)
from daimon.core.stores.security_audit import list_events
from daimon.core.tool_safety import ToolCall
from daimon.testing.factories import make_account, make_tenant
from pydantic import JsonValue

from .conftest import AGENT_ID, NOW, World
from .support import connection, named_space

URL = "https://docs.example.com/mcp"


async def _add(world: World, actor: Actor, name: str = "Docs", url: str = URL) -> ConnectionRow:
    done = await requests.add(world.deps, actor, name=name, url=url, sign_in="none")
    assert isinstance(done, Done) and done.connection is not None, done
    return done.connection


async def _tools(world: World, conn: ConnectionRow) -> dict[str, Level | None]:
    async with world.deps.sessions() as session:
        rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    return {r.name: r.level for r in rows}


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


@pytest.mark.parametrize("level", ["none", "ask", "full"])
async def test_only_an_admin_sets_a_tool_s_level_whichever_way(world: World, level: Level) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    before = {"look": "full", "edit": "ask"}
    done = await requests.review(world.deps, world.admin, conn.id, tools=before)
    assert done == Done("Saved.") and await _tools(world, conn) == before

    refused = await requests.review(world.deps, world.member, conn.id, tools={"edit": level})
    assert refused == Refused(ADMIN_ONLY), "who added it may not, not even to tighten it"
    assert await _tools(world, conn) == before

    both = {"look": level, "edit": level}
    assert isinstance(await requests.review(world.deps, world.admin, conn.id, tools=both), Done)
    assert await _tools(world, conn) == both


async def test_admins_review_and_share_a_connection_nobody_added(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=world.tenant_id, key="k" * 63, name="Docs", url=URL, sign_in="none",
            signed_server=None, added_by=None,
        )  # fmt: skip
    await _note_tools(world, conn)
    both = {"look": "full", "edit": "ask"}

    member = await requests.review(world.deps, world.member, conn.id, tools=both)
    assert member == Refused(ADMIN_ONLY)
    assert isinstance(await requests.review(world.deps, world.admin, conn.id, tools=both), Done)
    shared = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done) and await _tools(world, conn) == both


async def test_a_long_name_makes_a_key_that_fits_also_when_it_is_taken(world: World) -> None:
    first, second = [await _add(world, world.member, "a" * 80) for _ in range(2)]
    assert (first.key, second.key) == ("a" * 58, "a" * 58 + "-2")


async def test_a_review_is_all_or_nothing_and_gives_instructions_no_ask(world: World) -> None:
    conn = await _add(world, world.member)
    async with world.deps.sessions.begin() as session:
        await note_listing(session, conn, with_instructions([{"name": "look"}], "Be kind."))
    waits = {"look": None, INSTRUCTIONS: None}

    for tools in ({"look": "full", "gone": "full"}, {"look": "full", INSTRUCTIONS: "ask"}):
        refused = await requests.review(world.deps, world.admin, conn.id, tools=tools)  # type: ignore[arg-type]
        assert isinstance(refused, Refused) and await _tools(world, conn) == waits, tools


async def _stored(world: World, conn: ConnectionRow) -> ConnectionRow:
    async with world.deps.sessions() as session:
        found = await store.get_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert found is not None
    return found


async def test_the_first_approved_share_applies_tool_levels_and_the_skills_mode(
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
    assert await _tools(world, conn) == {"look": "full", "edit": "ask"}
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
    assert await _tools(world, conn) == {"look": "full", "edit": None}, (
        "a wording that came after the request was named stays waiting"
    )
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
    assert (await _tools(world, conn))["edit"] is None


async def test_a_share_that_approves_no_tool_leaves_the_connection_unreviewed(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    async with world.deps.sessions.begin() as session:
        shared = await requests.share_in(
            session, world.admin, conn.id, audience="everyone", named=set(), now=NOW
        )
    assert isinstance(shared, Done)
    assert not (await _stored(world, conn)).reviewed, "no tool was approved, so none was reviewed"
    assert await _tools(world, conn) == {"look": None, "edit": None}
    [asks] = await _open(world)
    assert asks.kind == "tools"

    decided = await requests.decide(world.deps, world.admin, asks.id, approve=True)
    assert isinstance(decided, Decided)
    assert await _tools(world, conn) == {"look": "full", "edit": "ask"}
    assert (await _stored(world, conn)).reviewed and await _open(world) == []


async def test_a_tool_given_its_level_by_any_path_closes_the_request_for_it(world: World) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    async with world.deps.sessions.begin() as session:
        await requests.share_in(
            session, world.admin, conn.id, audience="everyone", named=set(), now=NOW
        )
    asked = await requests.share(
        world.deps,
        world.member,
        conn.id,
        audience="person",
        person_id=world.other_member.person.account_id,
    )
    assert isinstance(asked, Waiting)
    assert sorted(r.kind for r in await _open(world)) == ["share", "tools"]

    decided = await requests.decide(world.deps, world.admin, asked.request.id, approve=True)
    assert isinstance(decided, Decided)
    assert await _tools(world, conn) == {"look": "full", "edit": "ask"}
    assert await _open(world) == [], "the tools have levels, so nothing is left to ask"


async def test_an_admins_own_first_share_says_which_tools_it_approved(world: World) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    done = await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(done, Done)
    assert done.text == (
        "Shared. Tools it approves with full access: look. Tools it approves that ask first: edit."
    )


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
    assert (await _tools(world, conn))["edit"] is None


async def _open(world: World) -> list[queue.ConnectionRequestRow]:
    async with world.deps.sessions() as session:
        return await queue.list_open(session, tenant_id=world.tenant_id)


async def _open_ids(world: World) -> list[uuid.UUID]:
    return [a.request.id for a in await inbox.open_requests(world.deps.sessions, world.tenant_id)]


async def test_an_admin_who_does_what_an_open_request_asks_settles_it(world: World) -> None:
    conn = await _add(world, world.member)
    wait = await requests.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(wait, Waiting)
    person = world.other_member.person.account_id

    await requests.share(world.deps, world.admin, conn.id, audience="person", person_id=person)
    assert await _open_ids(world) == [wait.request.id], "another share asks on"
    await requests.share(world.deps, world.admin, conn.id, audience="everyone")

    assert await _open_ids(world) == []
    async with world.deps.sessions() as session:
        settled = await queue.get_request(
            session, tenant_id=world.tenant_id, request_id=wait.request.id
        )
    assert settled is not None and settled.state == "approved"
    assert settled.decided_by == world.admin.person.account_id and settled.decided_at == NOW


async def test_a_review_of_all_that_waits_settles_what_admins_were_asked(world: World) -> None:
    conn = await _add(world, world.admin)
    await requests.share(world.deps, world.admin, conn.id, audience="everyone")
    async with world.deps.sessions.begin() as session:
        await note_listing(session, conn, [{"name": "look"}, {"name": "edit"}])
        await store.note_skills(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            listed=[SkillNote("skill://a", "a", "d-a")],
        )
        await queue.open_request(
            session,
            tenant_id=conn.tenant_id,
            kind="skills",
            connection_id=conn.id,
            payload={"skills": {"skill://a": "d-a"}},
            requested_by=None,
        )

    async def asked() -> set[str]:
        async with world.deps.sessions() as session:
            return {r.kind for r in await queue.list_open(session, tenant_id=conn.tenant_id)}

    await requests.review(world.deps, world.admin, conn.id, tools={"look": "full"})
    assert await asked() == {"tools", "skills"}, "one tool still waits"
    await requests.review(world.deps, world.admin, conn.id, tools={"edit": "none"})
    assert await asked() == {"skills"}
    await requests.review(world.deps, world.admin, conn.id, skills=["a"])
    assert await asked() == set()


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


async def test_no_agent_is_shared_where_coding_tools_have_no_sign_in(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        await session.execute(
            sa.update(Tenant).where(Tenant.id == world.tenant_id).values(platform="teams")
        )
    agent = await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )
    refused = Refused(
        "People here cannot sign in to Daimon from a coding tool, so helper cannot be shared. "
        "They can ask it in chat."
    )
    sent: dict[str, object] = {
        "agent": "helper", "everyone": True, "expected_ma_agent_id": AGENT_ID,
    }  # fmt: skip
    for actor in (world.member, world.admin):
        assert refused == await requests.share_agent(world.deps, actor, agent, audience="everyone")
        assert refused == await manage_card(
            world.deps.sessions, world.deps.identity, world.deps.client, actor,
            ToolCall(tool_use_id="t", server_name="daimon", tool_name="share_agent", input=sent),
        )  # fmt: skip
    shown = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    assert (shown.shares, shown.refusal) == ((), refused.text)


async def test_nobody_adds_a_signed_connection_by_hand(world: World) -> None:
    for actor in (world.member, world.admin):
        refused = await requests.add(world.deps, actor, name="Records", url=URL, sign_in="signed")
        assert isinstance(refused, Refused) and "whoever runs Daimon" in refused.text
    plain = await requests.add(
        world.deps, world.member, name="Plain", url="http://docs.example.com", sign_in="none"
    )
    assert isinstance(plain, Refused), "an address must be public https"
    async with world.deps.sessions() as session:
        assert await store.list_connections(session, tenant_id=world.tenant_id) == []


ROOT = "https://daimon.example.com"
SIGNED = {"issuer": "daimon", "workspaces": ["discord:g-1"]}
LEDGER = SIGNED | {
    "name": "ledger", "url": "https://ledger.example.com/mcp", "audience": "ledger",
    "door": {"tools": [["summary", "read"]]},
}  # fmt: skip
PACK = SIGNED | {
    "name": "team-pack", "url": "https://pack.example.com/mcp", "audience": "pack",
    "connection": True, "answers_per_person": False,
}  # fmt: skip
PLAIN = SIGNED | {"name": "records", "url": "https://records.example.com/mcp", "audience": "r"}


@pytest.mark.parametrize("declared", [LEDGER, PACK, PLAIN])
async def test_nobody_adds_a_look_alike_of_a_server_the_operator_declared(
    world: World, declared: dict[str, JsonValue]
) -> None:
    """By the name people read, by its address, or by either address Daimon relays it at; a data
    server, a pack, and one that is no connection. The workspace here is none of theirs."""
    identity = McpIdentitySettings.model_validate({"servers": [declared]})
    deps = dataclasses.replace(world.deps, identity=identity)
    name, url = str(declared["name"]), str(declared["url"])
    alike = [
        (name, URL),
        (name.upper(), URL),
        (name.replace("-", " ").title(), URL),
        (" ".join(name), URL),
        (f"{name}\u0301!", URL),
        ("Books", url),
        ("Books", f"{url}/"),
        ("Books", f"{ROOT}/mcp-identity/{name}"),
        ("Books", f"{ROOT}/mcp/connectors/{name}"),
    ]
    for shown, address in alike:
        refused = await requests.add(deps, world.admin, name=shown, url=address, sign_in="none")
        assert refused == Refused(
            "This name or address is kept for Daimon itself. Choose another."
        ), (shown, address)
    async with deps.sessions() as session:
        assert await store.list_connections(session, tenant_id=world.tenant_id) == []
    assert isinstance(
        await requests.add(deps, world.admin, name=f"{name} notes", url=URL, sign_in="none"), Done
    ), "another name at another address is a person's to add"


async def test_a_name_that_mixes_alphabets_is_refused(world: World) -> None:
    """A Cyrillic letter in a Latin name reads like another server's name, and is not equal to
    it, so no spelling comparison catches it."""
    for name in ("rec\u043erds", "Rec\u03bfrds notes", "\u0430dmin Docs"):
        refused = await requests.add(world.deps, world.admin, name=name, url=URL, sign_in="none")
        assert refused == Refused(requests.MIXED_ALPHABETS), name
    for name in (
        "Records 2",
        "Caf\u00e9 2",
        "\u0417\u0430\u043f\u0438\u0441\u0438",
        "\u6771\u4eac\u30c9\u30c3\u30af",
        "Records \u65e5\u672c",
    ):
        added = await requests.add(world.deps, world.admin, name=name, url=URL, sign_in="none")
        assert isinstance(added, Done), name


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


async def test_remove_deletes_the_connection_and_the_sign_ins_to_it(world: World) -> None:
    conn = await _add(world, world.member)
    assert isinstance(
        await requests.share(world.deps, world.admin, conn.id, audience="everyone"), Done
    )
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
    assert await requests.remove(world.deps, world.member, conn.id) == Refused(GONE)


def test_status_is_paused_then_waiting_then_review_then_ready() -> None:
    conn = connection(added_by=uuid.uuid4())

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
            "kind": "read",
            "level": None,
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

    nobodys = connection()
    assert requests.status(nobodys, [], [waiting_tool], []) == "review", (
        "nobody tries out what nobody added, so its tools wait for an admin"
    )
    assert requests.status(nobodys, [], [], []) == "ready"
    withdrawn = paused.model_copy(update={"withdrawn": True})
    assert requests.status(withdrawn, [pending], [waiting_tool], []) == "withdrawn"

    keyed = conn.model_copy(update={"sign_in": "key", "key_ciphertext": None})
    assert requests.status(keyed, [approved], [waiting_tool], []) == "needs_key", (
        "a connection that asks for a key and has none is not ready"
    )
    assert requests.status(keyed.model_copy(update={"key_ciphertext": b"k"}), [], [], []) == "ready"
    assert requests.status(keyed.model_copy(update={"paused": True}), [], [], []) == "paused"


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


async def test_without_keys_only_a_connection_that_keeps_none_works(world: World) -> None:
    off = dataclasses.replace(world.deps, fernet=None)
    keyed = await requests.add(world.deps, world.member, name="Wiki", url=URL, sign_in="key")
    assert isinstance(keyed, Done) and keyed.connection is not None
    refused = Refused(KEYS_OFF)
    assert keys.key_refusal(off, world.member, keyed.connection) == refused
    for sign_in in ("key", "person"):
        added = await requests.add(off, world.member, name="New", url=URL, sign_in=sign_in)
        assert added == refused, sign_in
    assert isinstance(
        await requests.add(off, world.member, name="New", url=URL, sign_in="none"), Done
    )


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
    assert await _tools(world, conn) == {"look": None, "edit": None}

    async with world.deps.sessions.begin() as session:
        stale = await queue.open_request(
            session, tenant_id=conn.tenant_id, kind="tools", connection_id=conn.id,
            payload={"tools": {"stale": "look", digest(tool("edit", "v2")): "edit"}},
            requested_by=None,
        )  # fmt: skip
    decided = await requests.decide(world.deps, world.admin, stale.id, approve=True)
    assert isinstance(decided, Decided)
    assert await _tools(world, conn) == {"look": None, "edit": "ask"}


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
