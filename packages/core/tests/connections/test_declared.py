"""The operator's declared servers as connections: who reaches a data server kept to its Spaces,
what a deploy does to the rows, and sharing at the moment a Spaces file is applied."""

from __future__ import annotations

import ast
import asyncio
import dataclasses
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import timedelta
from pathlib import Path

import pytest
from daimon.core._models import DiscordAudienceState, FeatureValue, Space
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import declared, manage
from daimon.core.connections.access import list_shares, reachable
from daimon.core.connections.agent_safety import connection_card
from daimon.core.connections.agent_use import AgentTurn
from daimon.core.connections.calls import CallDeps, not_here
from daimon.core.connections.decide import decide_call
from daimon.core.connections.model import Actor, Deps, Done, Person, Reach, Refused
from daimon.core.connections.review import tool_notes, tool_standing
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connections.views import detail, listing
from daimon.core.connector_relay import ToolsCache
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import agent_tool_rules, audience_facts
from daimon.core.stores import connections as store
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import (
    PolicyMovedOn,
    load_access_policy,
    load_access_policy_and_revision,
    set_access_policy,
)
from daimon.core.stores.agent_rename import rename_policy_keys
from daimon.core.stores.connections import ConnectionRow
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.approvals import OwnCard
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.hang_limit import hang_limit
from daimon.testing.shared_helpers import settings as make_settings
from pydantic import JsonValue
from sqlalchemy import event, text, update
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only

from ..stores.test_discord_raw_facts import FACTS
from ..test_door_selection import REVISE
from .conftest import World
from .support import NOW
from .test_agent_use import DM, ROOM

Sessions = async_sessionmaker[AsyncSession]
HERE, ELSEWHERE = "discord:g-here", "discord:g-elsewhere"
TEAM, OTHER = "710000000000000001", "710000000000000002"
LEDGER: dict[str, JsonValue] = {
    "name": "ledger", "url": "https://ledger.example.com/mcp", "issuer": "daimon",
    "audience": "ledger", "workspaces": [HERE],
    "door": {"tools": [["summary", "read"], ["book", "needs_a_person"]]},
}  # fmt: skip
PACK: dict[str, JsonValue] = {
    "name": "team-pack", "url": "https://pack.example.com/mcp", "issuer": "daimon",
    "audience": "pack", "workspaces": [HERE], "connection": True, "answers_per_person": False,
}  # fmt: skip


TOOLS: list[dict[str, JsonValue]] = [
    {"name": "summary", "inputSchema": {}, "annotations": {"readOnlyHint": True}},
    {"name": "book", "inputSchema": {}},
]


def _settings(*servers: dict[str, JsonValue]) -> McpIdentitySettings:
    return McpIdentitySettings.model_validate({"servers": list(servers)})


@dataclass
class Place:
    """A workspace with two Spaces, `north` (one member) and `south` (nobody), and an admin who
    is in neither. No Space lists a server yet."""

    deps: Deps
    tenant_id: uuid.UUID
    member: Person
    outsider: Person
    admin: Actor

    async def rows(self) -> dict[str, ConnectionRow]:
        async with self.deps.sessions() as session:
            found = await store.list_connections(session, tenant_id=self.tenant_id)
        return {conn.key: conn for conn in found}

    async def reached(self, person: Person) -> list[str]:
        found = await reachable(self.deps.sessions, person, now=NOW)
        return [reach.connection.key for reach in found]

    async def listed(self, actor: Actor) -> list[str]:
        """What the person's list of connections names."""
        found = await listing(self.deps.sessions, actor, now=NOW)
        return [entry.connection.key for entry in found]

    async def entries(self) -> dict[str, tuple[str, ...]]:
        """The servers each Space's policy entry lists."""
        async with self.deps.sessions() as session:
            policy = await load_access_policy(session, tenant_id=self.tenant_id)
            shares = await list_shares(session, tenant_id=self.tenant_id)
        listed = {
            name: tuple(policy.spaces[name]["mcp_servers"])  # type: ignore[arg-type]
            for name in policy.spaces
        }
        spaces = {share.space_id for share in shares if share.audience == "space"}
        assert spaces == {named_space_id(self.tenant_id, n) for n, had in listed.items() if had}, (
            "the entry is the share"
        )
        return listed

    def north(self) -> uuid.UUID:
        return named_space_id(self.tenant_id, "north")


@pytest.fixture
async def place(world: World) -> Place:
    sessions = world.deps.sessions
    async with sessions.begin() as s:
        tenant = await make_tenant(s, workspace_id="g-here")
        people: list[Person] = []
        for discord in ("730000000000000001", "730000000000000088", "730000000000000099"):
            account = await make_account(s, tenant=tenant)
            await make_platform_principal(
                s, platform="discord", external_id=discord, tenant=tenant, account=account
            )
            people.append(Person(tenant.id, account.id, "discord", discord, "g-here"))
        s.add(Space(id=workspace_space_id(tenant.id), tenant_id=tenant.id, kind="workspace",
                    label="workspace"))  # fmt: skip
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant.id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant.id, facts=FACTS, generation=generation, now=NOW
        )
        named = from_yaml_spaces(
            {"north": {"member_roles": [TEAM]}, "south": {"member_roles": [OTHER]}}
        )
        await seed_access_policy(
            s, tenant_id=tenant.id, policy=TenantAccessPolicy.model_validate(named)
        )
        await put_named_spaces(s, tenant_id=tenant.id, rooms={"north": (), "south": ()})
        s.add(FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on",
                           surface="cli"))  # fmt: skip
        await make_tenant(s, workspace_id="g-elsewhere")
    member, outsider, admin = people
    deps = dataclasses.replace(world.deps, identity=_settings(LEDGER, PACK))
    return Place(deps, tenant.id, member, outsider, Actor(admin, admin=True))


async def _shared_with_north(place: Place) -> ConnectionRow:
    """The data server's connection, shared with `north`, its two tools noted."""
    await declared.refresh(place.deps.sessions, place.deps.identity)
    conn = (await place.rows())["ledger"]
    done = await manage.share(
        place.deps, place.admin, conn.id, audience="space", space_id=place.north()
    )
    assert isinstance(done, Done), done
    async with place.deps.sessions.begin() as session:
        await store.note_tools(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, listed=tool_notes(TOOLS)
        )
    return conn


async def test_a_declaration_makes_a_row_in_the_workspaces_it_names_and_opens_nothing(
    place: Place, world: World
) -> None:
    plain = PACK | {"name": "records", "connection": False, "answers_per_person": True}
    await declared.refresh(place.deps.sessions, _settings(LEDGER, PACK, plain))

    rows = await place.rows()
    assert {k: (c.answers_per_person, c.kept_to_spaces, c.added_by) for k, c in rows.items()} == {
        "ledger": (True, True, None),
        "team-pack": (False, False, None),
    }, "a signed server that did not ask to be a connection is none"
    assert rows["team-pack"].url == PACK["url"], "the address is the operator's"
    for person in (place.member, place.outsider, place.admin.person):
        assert await place.reached(person) == [], "neither is shared with anyone"
        assert await place.listed(Actor(person, admin=False)) == []
    assert await place.listed(place.admin) == ["ledger", "team-pack"], "an admin manages both"
    async with world.deps.sessions() as session:
        there = await store.list_connections(session, tenant_id=world.tenant_id)
    assert there == [], "another workspace has no row"
    assert await listing(world.deps.sessions, world.admin, now=NOW) == [], "nor reads a name"


async def test_a_process_that_cannot_ask_the_data_server_shows_it_as_last_noted_without_a_warning(
    place: Place,
) -> None:
    """The web app: nothing is wrong with the server, and nobody can do anything about it."""
    conn = await _shared_with_north(place)
    upstream = UpstreamDeps(place.deps.sessions, None, place.deps.identity, clock=lambda: NOW)
    deps = CallDeps(upstream, make_settings(), ToolsCache(), None, place.deps)

    for actor in (place.admin, Actor(place.member, admin=True)):
        seen = await detail(deps, actor, conn.id)
        assert seen is not None and [t.name for t in seen.tools] == ["book", "summary"]
        assert seen.note is None


async def test_a_reader_learns_of_the_shares_that_reach_them_and_no_others(place: Place) -> None:
    await _shared_with_north(place)
    member = await listing(place.deps.sessions, Actor(place.member, admin=False), now=NOW)
    admin = await listing(place.deps.sessions, place.admin, now=NOW)
    sees = [([s.space_id for s in e.via], e.shares) for e in member]
    assert sees == [([place.north()], ())], "a member reads their Space and no share list"
    managed = {e.connection.key: e for e in admin}
    assert [s.space_id for s in managed["ledger"].via] == [place.north()], "an admin reads them all"
    assert managed["ledger"].shares == managed["ledger"].via, "and the shares themselves"
    assert managed["team-pack"].via == (), "a connection nobody has gives no Space"


async def test_a_declared_tool_has_the_most_it_may_have_and_where_it_works(place: Place) -> None:
    ledger = LEDGER | {
        "door": {
            "tools": [["summary", "read"], ["book", "needs_a_person"]],
            "from_apps": {"book": "chat_only"},
        }
    }
    identity = _settings(ledger, PACK)
    await declared.refresh(place.deps.sessions, identity)
    rows = await place.rows()
    assert declared.limits(identity, rows["ledger"]) == {
        "summary": declared.Limit("full", chat_only=False),
        "book": declared.Limit("ask", chat_only=True),
    }
    assert declared.limits(identity, rows["team-pack"]) == {}, "a server that declares none"
    assert declared.limits(_settings(), rows["ledger"]) == {}, "a server declared no more"


async def test_a_data_server_is_reached_by_the_members_of_the_spaces_that_list_it(
    place: Place,
) -> None:
    conn = await _shared_with_north(place)
    assert await place.entries() == {"north": ("ledger",), "south": ()}
    assert await place.reached(place.member) == ["ledger"]
    for person in (place.outsider, place.admin.person):
        assert await place.reached(person) == [], "an admin outside the Space reaches it no more"
    assert await place.listed(Actor(place.outsider, admin=False)) == [], "nor reads its name"

    left = dataclasses.replace(FACTS, members=())
    async with place.deps.sessions.begin() as s:
        generation = await audience_facts.publish_facts(
            s, tenant_id=place.tenant_id, rooms={}, now=NOW, fresh_until=NOW + timedelta(minutes=3)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=place.tenant_id, facts=left, generation=generation, now=NOW
        )
    assert await place.reached(place.member) == [], "someone who left the Space"
    assert await place.listed(Actor(place.member, admin=False)) == []
    assert conn.added_by is None


async def test_a_tool_that_must_ask_a_person_is_never_let_in_further(place: Place) -> None:
    conn = await _shared_with_north(place)
    ids = {"tenant_id": place.tenant_id, "connection_id": conn.id}

    async def code(tool: str) -> str:
        async with place.deps.sessions() as session:
            rows = await store.list_tools(session, **ids)
        found = tool_standing(TOOLS, declared.within(place.deps.identity, conn, rows), tool)
        return decide_call(Reach(conn), found, "use_tool", app=False).code

    assert (await code("summary"), await code("book")) == ("ran", "needs_make_change")
    over = await manage.set_tools(place.deps, place.admin, conn.id, {"book": "full"})
    assert isinstance(over, Refused) and "book always asks a person first" in over.text, over
    async with place.deps.sessions.begin() as session:
        await store.set_level(session, **ids, name="book", level="full")
    assert await code("book") == "needs_make_change", "a level from before the setting is capped"


@pytest.mark.parametrize(
    ("agent", "room", "where", "text"),
    [
        ("agent_01Helper", False, "private", None),
        ("agent_01Helper", True, "room", None),
        ("dm_agent_helper", False, "hosted", "does not work here"),
        ("dm_agent_helper", True, "hosted_room", "does not work here"),
    ],
)
async def test_a_change_that_cannot_run_here_is_refused_and_not_asked(
    place: Place, agent: str, room: bool, where: str, text: str | None
) -> None:
    """The server's own card is shown by a Claude agent's turn, and no other agent changes its
    data. Reads work for both."""
    conn = await _shared_with_north(place)
    ids = {"tenant_id": place.tenant_id}
    revise = {"summary": "read", "revise": "write"}
    ledger = LEDGER | {
        "door": {"tools": [[*t] for t in revise.items()], "cards": {"revise": REVISE}}
    }
    settings = make_settings().model_copy(update={"mcp_identity": _settings(ledger)})
    at = replace(ROOM if room else DM, **ids, person=place.member.account_id)
    turn = AgentTurn(at, agent, place.member, asks=True, own=True)
    assert turn.where == where
    assert not_here(settings.mcp_identity, conn, "summary", turn.where) is None
    refused = not_here(settings.mcp_identity, conn, "revise", turn.where)
    assert (refused is None) if text is None else (refused and text in refused)
    if room:
        return  # whether the Space's rooms open it is `test_one_gate`'s

    async with place.deps.sessions.begin() as session:
        for key, target in (
            ("connections", FeatureTarget("workspace")),
            ("agent_connections", FeatureTarget("agent", agent_id=agent)),
        ):
            await set_feature_value(
                session, **ids, key=key, value="on", set_by=None, target=target, surface="cli"
            )
    call = ToolCall(
        tool_use_id="t1", server_name="daimon-mcp", tool_name="make_change",
        input={"connection": "ledger", "tool": "revise", "arguments": {"title": "Plan"}},
    )  # fmt: skip
    card = await connection_card(
        place.deps.sessions, settings, turn, "Helper", call, client=None, admin=False
    )
    if text is None:
        assert isinstance(card, OwnCard), card
        assert (card.call.server_name, card.call.tool_name) == ("ledger", "revise")
    else:
        assert isinstance(card, Refused) and text in card.text, card


class _FirstFails(async_sessionmaker[AsyncSession]):
    """Sessions of a database that is away for the first transaction."""

    failed = False

    def begin(self):  # type: ignore[no-untyped-def]
        if not self.failed:
            self.failed = True
            raise OperationalError("select", {}, ConnectionError("connection lost"))
        return super().begin()


async def test_a_workspace_that_cannot_be_read_at_the_start_does_not_stop_the_others(
    place: Place,
) -> None:
    both: dict[str, JsonValue] = {**PACK, "workspaces": [ELSEWHERE, HERE]}
    sessions = _FirstFails(**place.deps.sessions.kw)
    await declared.refresh(sessions, _settings(both))
    assert sessions.failed and list(await place.rows()) == ["team-pack"]


@pytest.mark.parametrize("settings", [_settings(PACK), _settings()])
async def test_a_declaration_taken_away_ends_its_reach_and_one_put_back_opens_no_more(
    place: Place, settings: McpIdentitySettings
) -> None:
    conn = await _shared_with_north(place)
    await manage.set_tools(place.deps, place.admin, conn.id, {"summary": "full"})
    async with place.deps.sessions() as session:
        before = await store.list_tools(session, tenant_id=place.tenant_id, connection_id=conn.id)
    assert (await place.reached(place.member)) == ["ledger"]
    still = await manage.remove(place.deps, place.admin, conn.id)
    assert isinstance(still, Refused) and "whoever runs Daimon" in still.text, "it would come back"

    await declared.refresh(place.deps.sessions, settings)
    assert await place.reached(place.member) == []
    assert (await place.rows())["ledger"].withdrawn
    (entry,) = [
        e for e in await listing(place.deps.sessions, place.admin, now=NOW)
        if e.connection.id == conn.id
    ]  # fmt: skip
    assert entry.status == "withdrawn", "admins read that it is not set up any more"
    assert await place.entries() == {"north": ("ledger",), "south": ()}, "who had it stays"
    more = await manage.share(place.deps, place.admin, conn.id, audience="space",
                                space_id=named_space_id(place.tenant_id, "south"))  # fmt: skip
    assert isinstance(more, Refused), more

    await declared.refresh(place.deps.sessions, place.deps.identity)
    back = (await place.rows())["ledger"]
    assert (back.id, back.withdrawn) == (conn.id, False)
    assert await place.reached(place.member) == ["ledger"]
    assert await place.reached(place.outsider) == []
    async with place.deps.sessions() as session:
        after = await store.list_tools(session, tenant_id=place.tenant_id, connection_id=conn.id)
    assert after == before, "each tool as it was"

    await declared.refresh(place.deps.sessions, settings)
    assert isinstance(await manage.remove(place.deps, place.admin, conn.id), Done)
    assert "ledger" not in await place.rows()


async def test_a_person_s_connection_with_that_key_gets_another_and_its_rules_go_along(
    place: Place,
) -> None:
    async with place.deps.sessions.begin() as session:
        theirs = await store.create_connection(
            session, tenant_id=place.tenant_id, key="team-pack", name="Team pack",
            url="https://mine.example.com/mcp", sign_in="none", signed_server=None,
            added_by=place.member.account_id,
        )  # fmt: skip
        for tool, url in (("look", theirs.url), ("other", "https://other.example.com/mcp")):
            await agent_tool_rules.set_rule(
                session, tenant_id=place.tenant_id, agent_id="agent_1", agent_name="helper",
                tool_key=f"team-pack/{tool}", server_url=url, rule="deny",
                set_by="admin", actor=Subject(is_admin=True),
            )  # fmt: skip

    for _ in range(2):  # a second start changes nothing
        await declared.refresh(place.deps.sessions, place.deps.identity)

    rows = await place.rows()
    assert set(rows) == {"ledger", "team-pack", "team-pack-2"}
    assert rows["team-pack-2"].id == theirs.id and rows["team-pack"].signed_server == "team-pack"
    assert await place.reached(place.member) == ["team-pack-2"], "theirs, and not the operator's"
    async with place.deps.sessions() as session:
        servers = await agent_tool_rules.rule_servers(session, tenant_id=place.tenant_id)
        rules = await agent_tool_rules.list_rules(session, tenant_id=place.tenant_id)
    assert servers == {"team-pack", "team-pack-2"}
    assert sorted(r.tool_key for r in rules) == [
        "team-pack-2/look", "team-pack/look", "team-pack/other",
    ], "a rule about another server of that name is not theirs"  # fmt: skip


async def test_a_data_server_is_shared_with_a_space_and_nobody_else(place: Place) -> None:
    await declared.refresh(place.deps.sessions, place.deps.identity)
    conn = (await place.rows())["ledger"]
    only = Refused(manage.SPACES_ONLY)
    share = manage.share
    assert await share(place.deps, place.admin, conn.id, audience="everyone") == only
    named = await share(
        place.deps, place.admin, conn.id, audience="person", person_id=place.outsider.account_id
    )
    assert named == only
    assert await manage.set_outside(place.deps, place.admin, conn.id, outside=True) == only
    assert await place.entries() == {"north": (), "south": ()}


async def _apply(place: Place, session: AsyncSession, *, read_first: bool) -> None:
    """`spaces apply`: write the file that names one more Space, on the revision it read."""
    policy, base = await load_access_policy_and_revision(session, tenant_id=place.tenant_id)
    west = from_yaml_spaces({"west": {"member_roles": [OTHER]}})["spaces"]
    if read_first:
        await _stop_or_share(place, share=True)
    await set_access_policy(
        session,
        tenant_id=place.tenant_id,
        policy=policy.model_copy(update={"spaces": {**policy.spaces, **west}}),  # type: ignore[dict-item]
        base=base,
    )


async def _stop_or_share(place: Place, *, share: bool) -> manage.Outcome:
    conn = (await place.rows())["ledger"]
    if share:
        return await manage.share(
            place.deps, place.admin, conn.id, audience="space", space_id=place.north()
        )
    async with place.deps.sessions() as session:
        (entry,) = await list_shares(session, tenant_id=place.tenant_id)
    return await manage.unshare(place.deps, place.admin, entry.id)


@pytest.mark.parametrize("share", [True, False])
async def test_a_share_or_stop_while_a_spaces_file_is_written_loses_neither(
    place: Place, share: bool
) -> None:
    await declared.refresh(place.deps.sessions, place.deps.identity)
    if not share:
        await _stop_or_share(place, share=True)

    async with place.deps.sessions.begin() as session:
        await _apply(place, session, read_first=False)
        pressed = asyncio.create_task(_stop_or_share(place, share=share))
        await asyncio.sleep(0.2)
        assert not pressed.done(), "the press waits for the file"
    done = await pressed

    assert isinstance(done, Done), done
    assert await place.entries() == {
        "north": ("ledger",) if share else (), "south": (), "west": (),
    }  # fmt: skip


async def test_a_spaces_file_read_before_a_share_does_not_undo_it(place: Place) -> None:
    await declared.refresh(place.deps.sessions, place.deps.identity)
    with pytest.raises(PolicyMovedOn):
        async with place.deps.sessions.begin() as session:
            await _apply(place, session, read_first=True)
    assert await place.entries() == {"north": ("ledger",), "south": ()}


async def test_a_share_during_an_agent_rename_waits_and_keeps_the_rename(place: Place) -> None:
    await declared.refresh(place.deps.sessions, place.deps.identity)
    async with place.deps.sessions.begin() as session:
        policy = await load_access_policy(session, tenant_id=place.tenant_id)
        north = {**policy.spaces["north"], "agent": "helper"}
        await seed_access_policy(
            session,
            tenant_id=place.tenant_id,
            policy=policy.model_copy(update={"spaces": {**policy.spaces, "north": north}}),
        )

    async with place.deps.sessions() as rename:
        assert await rename_policy_keys(
            rename, tenant_id=place.tenant_id, old="helper", new="assistant"
        ) == ["spaces"]
        pressed = asyncio.create_task(_stop_or_share(place, share=True))
        # Asked on the rename's own session: this pool has two connections, both in use.
        waiting = text(
            "SELECT EXISTS (SELECT 1 FROM pg_locks"
            " WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
        )
        async with hang_limit("the share to wait for the rename"):
            while not await rename.scalar(waiting):
                assert not pressed.done(), pressed.result()
                await asyncio.sleep(0)
        await rename.commit()

    assert await pressed == Refused(
        "The access settings changed at the same moment. Nothing changed. Try again."
    )
    async with place.deps.sessions() as session:
        policy = await load_access_policy(session, tenant_id=place.tenant_id)
    assert policy.spaces["north"]["agent"] == "assistant"
    assert await place.entries() == {"north": (), "south": ()}


@contextmanager
def _policy_deleted_after_the_check(place: Place) -> Iterator[None]:
    """The press made in this block reads the policy, and its write checks it once more. Right
    after that check the row is deleted in the database itself, and that is committed."""
    sessions, reads = place.deps.sessions, 0

    async def delete() -> None:
        async with sessions.begin() as direct:
            await direct.execute(
                text("DELETE FROM tenant_access_policies WHERE tenant_id = :t"),
                {"t": place.tenant_id},
            )

    def read(_connection: object, _cursor: object, statement: str, *_rest: object) -> None:
        nonlocal reads
        if statement.startswith("SELECT") and "tenant_access_policies.xmin" in statement:
            reads += 1
            if reads == 2:
                await_only(delete())

    engine = sessions.kw["bind"].sync_engine
    event.listen(engine, "after_cursor_execute", read)
    try:
        yield
    finally:
        event.remove(engine, "after_cursor_execute", read)
    assert reads == 2, "the press read the policy, then its write checked it"


@pytest.mark.parametrize("press", ["share", "stop", "share, and its caller goes on"])
async def test_a_refused_share_or_stop_leaves_the_room_facts_as_they_were(
    place: Place, press: str
) -> None:
    """The caller commits after a refusal. The write finds the marked team room gone with the
    policy and makes the room facts unknown before it is refused, so that has to be undone."""
    sessions = place.deps.sessions
    await declared.refresh(sessions, place.deps.identity)
    async with sessions.begin() as session:
        policy = await load_access_policy(session, tenant_id=place.tenant_id)
        marked = policy.model_copy(update={"team_room_ids": ("1001",)})
        await seed_access_policy(session, tenant_id=place.tenant_id, policy=marked)
    if press == "stop":
        assert isinstance(await _stop_or_share(place, share=True), Done)
    conn = (await place.rows())["ledger"]
    async with sessions.begin() as session:
        await session.execute(
            update(DiscordAudienceState)
            .where(DiscordAudienceState.tenant_id == place.tenant_id)
            .values(complete=True, generation=4, fresh_until=NOW + timedelta(minutes=3))
        )

    with _policy_deleted_after_the_check(place):
        if press == "share, and its caller goes on":
            async with sessions.begin() as session:
                said = await manage.share_in(
                    session, place.admin, conn.id, audience="space", space_id=place.north()
                )
                await store.note_tools(
                    session,
                    tenant_id=conn.tenant_id,
                    connection_id=conn.id,
                    listed=tool_notes(TOOLS),
                )
        else:
            said = await _stop_or_share(place, share=press == "share")

    assert said == Refused(
        "The access settings changed at the same moment. Nothing changed. Try again."
    )
    async with sessions() as session:
        state = await session.get_one(DiscordAudienceState, place.tenant_id)
        noted = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
    assert (state.complete, state.generation) == (True, 4)
    assert state.fresh_until == NOW + timedelta(minutes=3)
    went_on = ["book", "summary"] if press == "share, and its caller goes on" else []
    assert sorted(tool.name for tool in noted) == went_on


async def test_a_share_rewrites_only_its_own_entry(place: Place) -> None:
    """Settings an older Daimon stored, in this Space's entry and another's, stay as they are."""
    await declared.refresh(place.deps.sessions, place.deps.identity)
    old = {"member_roles": [TEAM], "integrations": [], "drive": {"folders": []}}
    spaces = {"north": {**old, "mcp_servers": {"notes": {"n": None}}}, "south": old}
    async with place.deps.sessions.begin() as session:
        await seed_access_policy(
            session,
            tenant_id=place.tenant_id,
            policy=TenantAccessPolicy.model_validate({"spaces": spaces}),
        )
    notes = {"notes": {"n": None}}
    for share, servers in ((True, {**notes, "ledger": {}}), (False, notes)):
        assert isinstance(await _stop_or_share(place, share=share), Done)
        async with place.deps.sessions() as session:
            policy = await load_access_policy(session, tenant_id=place.tenant_id)
        assert policy.spaces == {"north": {**old, "mcp_servers": servers}, "south": old}


async def test_stop_says_when_settings_for_the_space_go_with_it(place: Place) -> None:
    await declared.refresh(place.deps.sessions, place.deps.identity)
    named = from_yaml_spaces(
        {"north": {"member_roles": [TEAM], "mcp_servers": {"ledger": {"region": "north"}}}}
    )
    async with place.deps.sessions.begin() as session:
        await seed_access_policy(
            session, tenant_id=place.tenant_id, policy=TenantAccessPolicy.model_validate(named)
        )
    again = await _stop_or_share(place, share=True)
    assert isinstance(again, Done), "it is listed already"
    async with place.deps.sessions() as session:
        policy = await load_access_policy(session, tenant_id=place.tenant_id)
    assert policy.spaces["north"]["mcp_servers"] == {"ledger": {"region": "north"}}, "kept"  # type: ignore[index]

    done = await _stop_or_share(place, share=False)
    assert isinstance(done, Done) and done.text == (
        "Not shared any more. Its settings for this Space are now only in the operator's file."
    )


async def test_an_upgrade_with_the_settings_of_today_opens_nothing(place: Place) -> None:
    """A data server the Spaces file lists already shows to that Space's members and to nobody
    else. A pack that is no connection yet makes no row."""
    listed = from_yaml_spaces({"north": {"member_roles": [TEAM], "mcp_servers": ["ledger"]}})
    async with place.deps.sessions.begin() as session:
        await seed_access_policy(
            session, tenant_id=place.tenant_id, policy=TenantAccessPolicy.model_validate(listed)
        )
    old_pack = {k: v for k, v in PACK.items() if k not in ("connection", "answers_per_person")}
    await declared.refresh(place.deps.sessions, _settings(LEDGER, old_pack))

    conn = (await place.rows())["ledger"]
    assert set(await place.rows()) == {"ledger"}
    assert conn.preapproved, "the operator set it up, so nobody is asked"
    assert await place.reached(place.member) == ["ledger"]
    assert await place.reached(place.outsider) == []


async def test_a_workspace_that_is_made_has_the_connections_that_name_it(
    committing_sessionmaker: Sessions,
) -> None:
    settings = _settings(LEDGER, PACK | {"workspaces": [ELSEWHERE]})

    async def made(workspace_id: str) -> tuple[uuid.UUID, list[str]]:
        result = await provision_tenant(
            committing_sessionmaker, platform="discord", workspace_id=workspace_id,
            identity=settings,
        )  # fmt: skip
        async with committing_sessionmaker() as session:
            rows = await store.list_connections(session, tenant_id=result.tenant_id)
        return result.tenant_id, [conn.key for conn in rows]

    tenant_id, keys = await made("g-here")
    assert keys == ["ledger"]
    assert (await made("g-elsewhere"))[1] == ["team-pack"]
    assert (await made("g-third"))[1] == []
    await declared.refresh(committing_sessionmaker, _settings())
    assert await made("g-here") == (tenant_id, ["ledger"])
    async with committing_sessionmaker() as session:
        (row,) = await store.list_connections(session, tenant_id=tenant_id)
    assert row.withdrawn, "only a start of the service puts a withdrawn one back"


#: Who makes a workspace that no operator's server names.
NO_SERVERS = {
    "adapters/cli/commands/selfhosted.py": "the command line's own workspace",
    "core/defaults/apply.py": "the command line's own workspace",
    "core/smoke.py": "a workspace of the smoke check",
    "core/evals/eval_tenant.py": "a workspace of the evals",
}


def test_every_path_that_makes_a_workspace_says_which_servers_the_operator_has() -> None:
    packages = Path(__file__).parents[3]
    without: set[str] = set()
    calls = 0
    for path in packages.glob("**/daimon/**/*.py"):
        if "testing" in path.parts or ".venv" in path.parts:
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Call) and ast.unparse(node.func).endswith("provision_tenant"):
                calls += 1
                if "identity" not in {keyword.arg for keyword in node.keywords}:
                    without.add(str(path).rsplit("/daimon/", 1)[1])
    assert calls > len(NO_SERVERS), "the check found the paths"
    assert without == set(NO_SERVERS)
