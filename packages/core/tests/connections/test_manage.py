"""Every change to a connection goes through one module that says who may make it."""

from __future__ import annotations

import dataclasses
import uuid

import pytest
import sqlalchemy as sa
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core._models import Tenant
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import keys, manage, views
from daimon.core.connections.access import reachable
from daimon.core.connections.manage_card import manage_card
from daimon.core.connections.model import (
    ADMIN_ONLY,
    GONE,
    KEYS_OFF,
    NOT_YOURS,
    Actor,
    Done,
    Outcome,
    Person,
    Refused,
)
from daimon.core.connections.people import NO_SPACE_MEMBERS, SPACE_MEMBERS
from daimon.core.connections.review import INSTRUCTIONS, note_listing, with_instructions
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import (
    Audience,
    ConnectionRow,
    Level,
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
    done = await manage.add(world.deps, actor, name=name, url=url, sign_in="none")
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
            listed=[ToolNote("look", "read", {}), ToolNote("edit", "change", {})],
        )


async def _agent(world: World) -> BetaManagedAgentsAgent:
    return await retrieve_agent(
        world.deps.client, AGENT_ID, scope=resource_scope(tenant_id=str(world.tenant_id))
    )


async def test_whoever_added_it_or_an_admin_shares_at_once_and_nobody_else(world: World) -> None:
    conn = await _add(world, world.member)
    person = world.other_member.person

    async def theirs() -> list[tuple[str, bool]]:
        found = await reachable(world.deps.sessions, person, now=NOW)
        return [(reach.handle, reach.needs_yes) for reach in found]

    refused = await manage.share(world.deps, world.other_member, conn.id, audience="everyone")
    assert refused == Refused(NOT_YOURS) and await theirs() == []

    shared = await manage.share(
        world.deps, world.member, conn.id, audience="person", person_id=person.account_id
    )
    assert isinstance(shared, Done) and shared.text == "Shared." and shared.share is not None
    assert await theirs() == [("docs", True)], "they have it now, and are asked at first use"
    wider = await manage.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(wider, Done)

    refused = await manage.unshare(world.deps, world.other_member, shared.share.id)
    assert refused == Refused(NOT_YOURS)
    assert isinstance(await manage.unshare(world.deps, world.member, shared.share.id), Done)


async def test_whoever_added_it_or_an_admin_lets_a_connection_in_for_everyone_unasked(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    refused = await manage.set_preapproved(
        world.deps, world.other_member, conn.id, preapproved=True
    )
    assert refused == Refused(NOT_YOURS) and not (await _stored(world, conn)).preapproved
    guest = Actor(world.member.person, admin=False)
    refused = await manage.set_preapproved(world.deps, guest, conn.id, preapproved=True)
    assert refused == Refused(ADMIN_ONLY), "a guest who added it keeps a guest's rights"
    for actor in (world.member, world.admin):
        for on in (True, False):
            done = await manage.set_preapproved(world.deps, actor, conn.id, preapproved=on)
            assert isinstance(done, Done) and (await _stored(world, conn)).preapproved is on


@pytest.mark.parametrize("level", ["none", "ask", "full"])
async def test_whoever_added_it_or_an_admin_sets_a_tool_s_level(world: World, level: Level) -> None:
    conn = await _add(world, world.member)
    await _note_tools(world, conn)
    before = {"look": "full", "edit": "ask"}
    done = await manage.set_tools(world.deps, world.admin, conn.id, before)
    assert done == Done("Saved.") and await _tools(world, conn) == before

    refused = await manage.set_tools(world.deps, world.other_member, conn.id, {"edit": level})
    assert refused == Refused(NOT_YOURS) and await _tools(world, conn) == before
    guest = Actor(world.member.person, admin=False)
    refused = await manage.set_tools(world.deps, guest, conn.id, {"edit": level})
    assert refused == Refused(ADMIN_ONLY) and await _tools(world, conn) == before

    both = {"look": level, "edit": level}
    assert isinstance(await manage.set_tools(world.deps, world.member, conn.id, both), Done)
    assert await _tools(world, conn) == both


async def test_admins_set_the_tools_of_and_share_a_connection_nobody_added(world: World) -> None:
    async with world.deps.sessions.begin() as session:
        conn = await store.create_connection(
            session, tenant_id=world.tenant_id, key="k" * 63, name="Docs", url=URL, sign_in="none",
            signed_server=None, added_by=None,
        )  # fmt: skip
    await _note_tools(world, conn)
    both = {"look": "full", "edit": "ask"}

    member = await manage.set_tools(world.deps, world.member, conn.id, both)
    assert member == Refused(NOT_YOURS), "nobody added it"
    assert isinstance(await manage.set_tools(world.deps, world.admin, conn.id, both), Done)
    shared = await manage.share(world.deps, world.admin, conn.id, audience="everyone")
    assert isinstance(shared, Done) and await _tools(world, conn) == both


async def test_a_long_name_makes_a_key_that_fits_also_when_it_is_taken(world: World) -> None:
    first, second = [await _add(world, world.member, "a" * 80) for _ in range(2)]
    assert (first.key, second.key) == ("a" * 58, "a" * 58 + "-2")


async def test_setting_tools_is_all_or_nothing_and_gives_instructions_no_ask(world: World) -> None:
    conn = await _add(world, world.member)
    async with world.deps.sessions.begin() as session:
        await note_listing(session, conn, with_instructions([{"name": "look"}], "Be kind."))
    waits = {"look": None, INSTRUCTIONS: None}

    for tools in ({"look": "full", "gone": "full"}, {"look": "full", INSTRUCTIONS: "ask"}):
        refused = await manage.set_tools(world.deps, world.admin, conn.id, tools)  # type: ignore[arg-type]
        assert isinstance(refused, Refused) and await _tools(world, conn) == waits, tools


async def _stored(world: World, conn: ConnectionRow) -> ConnectionRow:
    async with world.deps.sessions() as session:
        found = await store.get_connection(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert found is not None
    return found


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
    refused = await manage.share(
        world.deps, world.admin, conn.id, audience=audience, person_id=person, space_id=space
    )
    assert refused == Refused("Choose who to share with.")
    agent = await _agent(world)
    assert refused == await manage.share_agent(
        world.deps, world.admin, agent, audience=audience, person_id=person, space_id=space
    )
    ok = await manage.share(
        world.deps, world.admin, conn.id,
        audience="person", person_id=world.other_member.person.account_id,
    )  # fmt: skip
    assert isinstance(ok, Done), "a person of the workspace is fine"
    space = await named_space(world.deps.sessions, world.tenant_id, "Research")
    assert isinstance(
        await manage.share(world.deps, world.admin, conn.id, audience="space", space_id=space),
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

    shared = await manage.share(world.deps, admin, conn.id, audience="space", space_id=space)

    if platform in SPACE_MEMBERS:
        assert isinstance(shared, Done)
    else:
        assert shared == Refused(NO_SPACE_MEMBERS), "Spaces have no members to share with here"


async def test_a_guest_shares_with_named_people_and_never_with_the_team(world: World) -> None:
    """Everyone and a Space are the team's. A workspace that names no internal roles has no guest,
    and an admin never is one."""
    space = await named_space(world.deps.sessions, world.tenant_id, "Research")
    agent = await _agent(world)

    async def shares(actor: Actor, conn: ConnectionRow) -> list[Outcome]:
        return [
            await manage.share(world.deps, actor, conn.id, audience="everyone"),
            await manage.share(world.deps, actor, conn.id, audience="space", space_id=space),
            await manage.share_agent(world.deps, actor, agent, audience="everyone"),
            await manage.share_agent(world.deps, actor, agent, audience="space", space_id=space),
        ]

    conn = await _add(world, world.member)
    assert all(isinstance(done, Done) for done in await shares(world.member, conn)), "no guests"
    async with world.deps.sessions.begin() as session:
        await set_access_policy(
            session, tenant_id=world.tenant_id,
            policy=TenantAccessPolicy.model_validate({"internal_role_ids": ["710000000000000001"]}),
        )  # fmt: skip
    other = await _add(world, world.other_member, "Mail", "https://mail.example.com/mcp")
    assert await shares(world.other_member, other) == [Refused(manage.ONLY_THE_TEAM)] * 4
    named = await manage.share(
        world.deps, world.other_member, other.id,
        audience="person", person_id=world.member.person.account_id,
    )  # fmt: skip
    assert isinstance(named, Done), "named people stay open"
    assert all(isinstance(done, Done) for done in await shares(world.admin, other)), "an admin"


async def test_the_adder_is_not_offered_a_share(world: World) -> None:
    conn = await _add(world, world.member)
    adder = world.member.person.account_id
    refused = await manage.share(
        world.deps, world.admin, conn.id, audience="person", person_id=adder
    )
    assert refused == Refused("The person who added Docs already reaches it.")
    async with world.deps.sessions() as session:
        assert await store.list_shares(session, tenant_id=world.tenant_id) == []


async def test_an_admin_is_not_offered_a_share_of_an_agent(world: World) -> None:
    agent = await _agent(world)
    me = world.admin.person.account_id
    refused = await manage.share_agent(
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
    agent = await _agent(world)
    refused = Refused(
        "People here cannot sign in to Daimon from a coding tool, so helper cannot be shared. "
        "They can ask it in chat."
    )
    sent: dict[str, object] = {
        "agent": "helper", "everyone": True, "expected_ma_agent_id": AGENT_ID,
    }  # fmt: skip
    for actor in (world.member, world.admin):
        assert refused == await manage.share_agent(world.deps, actor, agent, audience="everyone")
        assert refused == await manage_card(
            world.deps.sessions, world.deps.identity, world.deps.client, actor,
            ToolCall(tool_use_id="t", server_name="daimon", tool_name="share_agent", input=sent),
        )  # fmt: skip
    shown = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    assert (shown.shares, shown.refusal) == ((), refused.text)


async def test_nobody_adds_a_signed_connection_by_hand(world: World) -> None:
    for actor in (world.member, world.admin):
        refused = await manage.add(world.deps, actor, name="Records", url=URL, sign_in="signed")
        assert isinstance(refused, Refused) and "whoever runs Daimon" in refused.text
    plain = await manage.add(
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
        refused = await manage.add(deps, world.admin, name=shown, url=address, sign_in="none")
        assert refused == Refused(
            "This name or address is kept for Daimon itself. Choose another."
        ), (shown, address)
    async with deps.sessions() as session:
        assert await store.list_connections(session, tenant_id=world.tenant_id) == []
    assert isinstance(
        await manage.add(deps, world.admin, name=f"{name} notes", url=URL, sign_in="none"), Done
    ), "another name at another address is a person's to add"


async def test_a_name_that_mixes_alphabets_is_refused(world: World) -> None:
    """A Cyrillic letter in a Latin name reads like another server's name, and is not equal to
    it, so no spelling comparison catches it."""
    for name in ("rec\u043erds", "Rec\u03bfrds notes", "\u0430dmin Docs"):
        refused = await manage.add(world.deps, world.admin, name=name, url=URL, sign_in="none")
        assert refused == Refused(manage.MIXED_ALPHABETS), name
    for name in (
        "Records 2",
        "Caf\u00e9 2",
        "\u0417\u0430\u043f\u0438\u0441\u0438",
        "\u6771\u4eac\u30c9\u30c3\u30af",
        "Records \u65e5\u672c",
    ):
        added = await manage.add(world.deps, world.admin, name=name, url=URL, sign_in="none")
        assert isinstance(added, Done), name


async def test_a_name_that_is_taken_gets_a_number(world: World) -> None:
    first, second = [await _add(world, world.member) for _ in range(2)]
    assert (first.key, second.key) == ("docs", "docs-2"), "one address may be added twice"


async def test_an_admin_or_whoever_paused_it_turns_a_connection_on_again(world: World) -> None:
    conn = await _add(world, world.member)
    await manage.share(world.deps, world.admin, conn.id, audience="everyone")

    async def press(actor: Actor, way: str) -> object:
        change = manage.pause if way == "pause" else manage.resume
        return await change(world.deps, actor, conn.id)

    assert await press(world.other_member, "pause") == Refused(NOT_YOURS)
    assert isinstance(await press(world.member, "pause"), Done)
    assert isinstance(await press(world.member, "resume"), Done), "their own pause"

    guest = Actor(world.member.person, admin=False)
    assert isinstance(await press(world.admin, "pause"), Done)
    assert isinstance(await press(guest, "pause"), Done), "it is paused, as they ask"
    assert await press(guest, "resume") == Refused(manage.ADMIN_PAUSED), (
        "a guest who added it is no admin, and pausing it again does not make the pause theirs"
    )
    assert (await _stored(world, conn)).paused
    assert isinstance(await press(world.member, "resume"), Done), "who added it, on the team"
    assert not (await _stored(world, conn)).paused
    assert isinstance(await press(world.admin, "pause"), Done)
    assert isinstance(await press(world.other_admin, "resume"), Done)
    assert not (await _stored(world, conn)).paused


async def test_remove_deletes_the_connection_and_the_sign_ins_to_it(world: World) -> None:
    conn = await _add(world, world.member)
    assert isinstance(
        await manage.share(world.deps, world.admin, conn.id, audience="everyone"), Done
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

    assert isinstance(await manage.remove(world.deps, world.other_member, conn.id), Refused)
    assert isinstance(await manage.remove(world.deps, world.member, conn.id), Done)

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
    assert await manage.remove(world.deps, world.member, conn.id) == Refused(GONE)


def test_status_is_withdrawn_then_paused_then_needs_key_then_ready() -> None:
    conn = connection(added_by=uuid.uuid4())
    assert manage.status(conn) == "ready"
    keyed = conn.model_copy(update={"sign_in": "key"})
    assert manage.status(keyed) == "needs_key"
    assert manage.status(keyed.model_copy(update={"key_ciphertext": b"k"})) == "ready"
    paused = keyed.model_copy(update={"paused": True})
    assert manage.status(paused) == "paused"
    assert manage.status(paused.model_copy(update={"withdrawn": True})) == "withdrawn"


async def test_an_agent_is_shared_at_once_by_whoever_may_change_it(world: World) -> None:
    agent = await _agent(world)
    done = await manage.share_agent(world.deps, world.member, agent, audience="everyone")
    assert isinstance(done, Done) and done.share is not None
    assert done.share.agent_id == derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=AGENT_ID)
    shown = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    assert shown.shares == (done.share,) and shown.refusal is None
    ended = await manage.unshare_agent(world.deps, world.member, agent, done.share.id)
    assert isinstance(ended, Done)
    shown = await views.agent_shares(world.deps.sessions, world.tenant_id, agent)
    assert shown.shares == ()


async def test_without_keys_only_a_connection_that_keeps_none_works(world: World) -> None:
    off = dataclasses.replace(world.deps, fernet=None)
    keyed = await manage.add(world.deps, world.member, name="Wiki", url=URL, sign_in="key")
    assert isinstance(keyed, Done) and keyed.connection is not None
    refused = Refused(KEYS_OFF)
    assert keys.key_refusal(off, world.member, keyed.connection) == refused
    for sign_in in ("key", "person"):
        added = await manage.add(off, world.member, name="New", url=URL, sign_in=sign_in)
        assert added == refused, sign_in
    assert isinstance(
        await manage.add(off, world.member, name="New", url=URL, sign_in="none"), Done
    )


async def test_whoever_added_it_or_an_admin_opens_a_connection_to_outsiders(world: World) -> None:
    conn = await _add(world, world.member)
    assert not (await _stored(world, conn)).outside, "off to begin with"
    guest = Actor(world.member.person, admin=False)
    for actor, refusal in ((world.other_member, NOT_YOURS), (guest, ADMIN_ONLY)):
        refused = await manage.set_outside(world.deps, actor, conn.id, outside=True)
        assert refused == Refused(refusal)
    assert not (await _stored(world, conn)).outside

    opened = await manage.set_outside(world.deps, world.member, conn.id, outside=True)
    assert isinstance(opened, Done) and opened.connection is not None and opened.connection.outside
    assert "shared with everyone" not in opened.text, "named people only"
    assert (await _stored(world, conn)).outside

    shared = await manage.share(world.deps, world.member, conn.id, audience="everyone")
    assert isinstance(shared, Done) and shared.share is not None
    assert "people from outside can use it too" in shared.text.lower()
    again = await manage.set_outside(world.deps, world.admin, conn.id, outside=True)
    assert isinstance(again, Done) and "so they can use it too" in again.text

    assert isinstance(await manage.unshare(world.deps, world.member, shared.share.id), Done)
    assert not (await _stored(world, conn)).outside, "it ends with the share to everyone"
    assert isinstance(
        await manage.set_outside(world.deps, world.member, conn.id, outside=True), Done
    )
    off = await manage.set_outside(world.deps, world.member, conn.id, outside=False)
    assert isinstance(off, Done) and not (await _stored(world, conn)).outside
    async with world.deps.sessions() as session:
        events = await list_events(session, tenant_id=conn.tenant_id)
    assert sorted((e.outcome, e.reason) for e in events) == [
        ("allowed", "off"), ("allowed", "on"), ("allowed", "on"), ("allowed", "on"),
        ("denied", "not_allowed"), ("denied", "not_allowed"),
    ], "each try is in the audit"  # fmt: skip


A, B = "100000000000000001", "100000000000000002"


async def test_a_connection_goes_to_chosen_channels_and_only_anywhere_widens_it(
    world: World,
) -> None:
    conn = await _add(world, world.member)
    assert (await _stored(world, conn)).only_in is None, "anywhere to begin with"
    guest = Actor(world.member.person, admin=False)
    for actor, refusal in ((world.other_member, NOT_YOURS), (guest, ADMIN_ONLY)):
        refused = await manage.set_only_in(world.deps, actor, conn.id, channels=[A])
        assert refused == Refused(refusal)
    assert (await _stored(world, conn)).only_in is None

    for who in (world.member, world.admin):
        done = await manage.set_only_in(world.deps, who, conn.id, channels=[B, A, B])
        assert isinstance(done, Done) and (await _stored(world, conn)).only_in == (A, B)
    none = await manage.set_only_in(world.deps, world.member, conn.id, channels=[])
    assert isinstance(none, Done) and "no channel" in none.text
    assert (await _stored(world, conn)).only_in == (), "no channel is not anywhere"
    bad = await manage.set_only_in(world.deps, world.member, conn.id, channels=["general"])
    assert isinstance(bad, Refused) and (await _stored(world, conn)).only_in == ()
    back = await manage.set_only_in(world.deps, world.member, conn.id, channels=None)
    assert back == Done(manage.ANYWHERE) and (await _stored(world, conn)).only_in is None
    async with world.deps.sessions() as session:
        events = await list_events(session, tenant_id=conn.tenant_id)
    assert sorted(e.reason or "" for e in events) == [
        "anywhere", "kept", "kept", "kept", "not_allowed", "not_allowed", "not_allowed",
    ], "each try is in the audit"  # fmt: skip


async def test_a_connection_is_kept_to_a_few_channels_not_hundreds(world: World) -> None:
    conn = await _add(world, world.member)
    ids = [str(10**17 + n) for n in range(manage.MOST_CHANNELS + 1)]
    refused = await manage.set_only_in(world.deps, world.member, conn.id, channels=ids)
    assert isinstance(refused, Refused) and str(manage.MOST_CHANNELS) in refused.text
    assert (await _stored(world, conn)).only_in is None
    done = await manage.set_only_in(world.deps, world.member, conn.id, channels=ids[:-1])
    assert isinstance(done, Done) and len((await _stored(world, conn)).only_in or ()) == 100
