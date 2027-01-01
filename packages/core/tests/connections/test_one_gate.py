"""One gate, every path. Which connections an agent may use is one decision, `agent_use`; its
two tables are written here again, and every caller in core is held against them. The callers
are found from the code, so a new path that skips the gate fails here."""

from __future__ import annotations

import ast
import re
import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path
from typing import Any, Literal, cast

import daimon.core.connections.calls as calls_module
import pytest
from daimon.core._models import ConnectionTool, Space
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.call_place import CallPlace
from daimon.core.config import McpContextSettings
from daimon.core.connections import calls, model
from daimon.core.connections.access import reachable
from daimon.core.connections.agent_safety import connection_card
from daimon.core.connections.agent_use import (
    NOT_IN_A_RUN,
    SOME_HAVE,
    UNKNOWN,
    AgentTurn,
    AgentUse,
    agent_use,
)
from daimon.core.connections.decide import decide_call
from daimon.core.connections.model import Person
from daimon.core.connections.named_context import NamedContext
from daimon.core.connections.turn_line import MORE_OF_THEIR_OWN, connections_line, line_of
from daimon.core.github_credentials import encrypt_token
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores import (
    audience_facts,
    connection_approvals,
    connection_consents,
    connector_tokens,
    discord_raw_facts,
    workspace_members,
)
from daimon.core.stores import connections as store
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_connections import (
    LEVEL_TABLE,
    WAYS,
    FakeServer,
    share_connection,
    tool,
)
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..stores.test_discord_raw_facts import FACTS, SMALL, TEAM, THREAD, VR

Sessions = async_sessionmaker[AsyncSession]
PACKAGES = Path(__file__).resolve().parents[3]
CALLS = Path(calls_module.__file__)
#: Skills and knowledge: read through the gate and the channel of `calls`, never dialled here.
READS = CALLS.with_name("skills_knowledge.py")
#: Lists a moved server's tools for the review, for nobody.
SWEEP = CALLS.with_name("move_sweep.py")
#: What opens a session to an outside server for a person.
DIALS = frozenset({"open_upstream", "open_channel"})
#: What decides whether a person may use a connection, a tool, a skill or knowledge.
GATES = frozenset({"decide_call", "decide_read"})


def _product_files() -> list[Path]:
    aside = {"tests", "testing"}
    return [p for p in PACKAGES.glob("**/daimon/**/*.py") if not aside & set(p.parts)]


def _names(tree: ast.AST) -> set[str]:
    return {node.id for node in ast.walk(tree) if isinstance(node, ast.Name)} | {
        node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)
    }


def test_only_the_calls_module_dials_a_connection_for_a_person() -> None:
    dialling = {
        path
        for path in _product_files()
        if DIALS & _names(ast.parse(path.read_text(encoding="utf-8")))
    }

    assert dialling == {CALLS, SWEEP}, (
        "a connection is dialled for a person only through connections/calls.py, which decides "
        f"first; also found in {sorted(str(p.relative_to(PACKAGES)) for p in dialling - {CALLS, SWEEP})}"
    )
    sweep = _names(ast.parse(SWEEP.read_text(encoding="utf-8")))
    assert "list_tools" in sweep and not sweep & {"call_tool", "read_resource"}, (
        "the sweep lists tools and calls none"
    )


def test_every_way_to_use_a_connection_decides() -> None:
    functions = {
        node.name: node
        for path in (CALLS, READS)
        for node in ast.parse(path.read_text(encoding="utf-8")).body
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef)
    }

    def reaches(name: str, targets: frozenset[str], seen: frozenset[str] = frozenset()) -> bool:
        used = _names(functions[name])
        if targets & used:
            return True
        return any(
            reaches(other, targets, seen | {name})
            for other in used & functions.keys() - seen - {name}
        )

    public = [name for name in functions if not name.startswith("_")]
    dialling = [name for name in public if reaches(name, DIALS)]
    ungated = [name for name in dialling if not reaches(name, GATES)]

    assert {"call", "list_tools", "read_skill", "read_knowledge"} <= set(dialling), (
        f"the check found the known paths, got {dialling}"
    )
    assert not ungated, f"these reach an outside server without the gate: {ungated}"


def _calling(name: str) -> set[str]:
    """The product modules that call or build `name`, from `daimon/` on."""
    return {
        str(path).rsplit("/daimon/", 1)[1]
        for path in _product_files()
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.Call)
        and name == (node.func.id if isinstance(node.func, ast.Name) else ast.unparse(node.func))
    }


#: Who asks what an agent may use. The first four are held against the tables below; a step's
#: call is in `workflows/test_connected.py`, the tools in the MCP adapter's own tests.
CALLERS = {
    "core/connections/calls.py",
    "core/connections/agent_safety.py",
    "core/connections/turn_line.py",
    "core/connections/named_context.py",
    "core/workflows/connected.py",
    "adapters/mcp/tools/connection_use.py",
    "adapters/mcp/tools/connections.py",
    "adapters/mcp/tools/connection_forms.py",
    # Containment asks the same turn gate, then cuts its answer by the grant.
    "adapters/mcp/contained_access.py",
    # What a private job's contained run is granted, `turn/test_private_run.py`.
    "core/private_run.py",
}


def test_what_an_agent_may_use_is_decided_in_one_place_for_a_turn_on_record() -> None:
    """A caller cannot make up for whom a turn runs or where, one place writes a person's yes,
    and one says whether it is needed. The move alone keeps channels open."""
    assert _calling("agent_use") == CALLERS
    assert _calling("AgentTurn") == {"core/connections/agent_use.py"}
    assert _calling("connection_consents.held") == {"core/connections/agent_use.py"}
    assert _calling("connection_consents.allow") == {"core/connections/move.py"}
    assert _calling("connection_approvals.approve") == {"core/connections/approval.py"}
    assert _calling("needs_yes") == {"core/connections/access.py"}


#: Who uses a connection's tool, each naming how it calls. Every one of them ends in `calls`,
#: whose answers are held against the table of levels below; the wording of the two servers'
#: tools, and what a coding tool lists, is in the MCP adapter's own tests.
USERS = {
    "core/connections/named_context.py",
    "core/workflows/tool_client.py",
    "adapters/mcp/connection_tools.py",
    "adapters/mcp/watch_polling.py",
}


def test_what_a_tool_s_level_lets_it_do_is_decided_in_one_place() -> None:
    assert _calling("decide_level") == {"core/connections/decide.py"}
    assert _calling("decide_call") - {"core/turn/approvals.py"} == {
        "core/connections/calls.py",
        "core/connections/review.py",
        "core/workflows/connected.py",
    }, "`turn/approvals.py` has a function of its own by that name"
    company_data = {"adapters/mcp/tools/agent_company_data.py"}
    assert _calling("calls.call") - company_data == USERS, "its `calls` is the usage record"


async def _allow(*_: object) -> str:
    return "allow"


async def test_every_use_of_a_tool_goes_by_its_level(committing_sessionmaker: Sessions) -> None:
    """The table, through each way a person's coding tool, an agent and Daimon itself use a tool,
    and through the lists each of them gets."""
    names = {f"{level}_{kind}": (level, kind) for level, kind in LEVEL_TABLE}
    async with committing_sessionmaker.begin() as s:
        tenant = await make_tenant(s)
        asker = await _member(s, tenant, MEMBER)
    held = await share_connection(
        committing_sessionmaker, make_settings(), tenant_id=tenant.id,
        server=FakeServer([tool(name, reads=kind == "read") for name, (_, kind) in names.items()]),
    )  # fmt: skip
    for name, (level, _) in names.items():
        if level is not None:
            await held.set_level(name, level)
    async with committing_sessionmaker.begin() as s:
        await s.execute(
            update(ConnectionTool).where(ConnectionTool.name.like("None%")).values(level=None)
        )
    person = Person(tenant.id, asker, "discord", MEMBER)
    place = CallPlace(
        tenant.id, "turn", "discord", "dm", asker, MEMBER, None, attended=True
    )  # fmt: skip
    turn = AgentTurn(place, AGENT, person, asks=True, own=True, asked=True)
    alone = AgentTurn(replace(place, attended=False), AGENT, person)
    allow = cast("calls.Verdict", _allow)
    callers: dict[str, calls.Caller] = {
        "app": person,
        "agent": calls.ByAgent(turn, allow),
        "alone": calls.ByAgent(alone, allow),
        "approved": calls.ByAgent(alone, allow, approved=True),
    }

    for name, row in names.items():
        found: dict[str, str] = {}
        for way in WAYS:
            who, via = way.split()
            await calls.call(held.deps, callers[who], "docs", name, {}, via=cast("calls.Via", via))
            found[way] = (await held.records())[-1][1]
        assert found == LEVEL_TABLE[row], name
        read = await calls.readable(held.deps, callers["alone"], "docs", name)
        ran = LEVEL_TABLE[row]["alone read"] == "ran"
        assert isinstance(read, model.Refused) is not ran, name

    (reach,) = await reachable(held.sessions, person, now=datetime.now(UTC))
    for who in ("app", "agent"):
        listed = await calls.list_tools(held.deps, callers[who], reach)
        assert isinstance(listed, list)
        assert {t.name for t in listed} == {
            name for name, row in names.items() if LEVEL_TABLE[row][f"{who} make_change"] == "ran"
        }, who


# ---- The two tables, against every caller -------------------------------------------------------

Where = Literal[
    "private", "space", "open", "outsiders", "unreadable", "guests", "guests, held", "contained"
]
Shown = Literal["usable", "waiting", "by name"]
HAS: dict[str, tuple[str, bool]] = {
    # The connection: who has it, and whether its person is ever asked for a yes.
    "all": ("everyone", True),
    "mail": ("everyone", False),  # signed in with their own account
    "north": ("space", True),
    "named": ("some", True),
    "mine": ("some", False),  # they added it
}
ROOM_TABLE: dict[str, dict[Where, str]] = {
    "everyone": {"private": "run", "space": "run", "open": "run",
                 "outsiders": "switch", "unreadable": "switch"},
    "space": {"private": "run", "space": "run", "open": "named",
              "outsiders": "never", "unreadable": "never"},
    "some": {"private": "run", "space": "named", "open": "named",
             "outsiders": "switch", "unreadable": "never"},
}  # fmt: skip


def _expected(key: str, where: Where, yes: bool, kept: bool, switch: bool) -> Shown | None:
    """`kept`: the move keeps the channel open."""
    who, asks = HAS[key]
    if key == "north" and where == "outsiders":
        who = "some"  # a room outsiders read is no room of that Space
    rule = ROOM_TABLE[who][where]
    if rule == "named" and not kept:
        return "by name"
    here = {"run": True, "named": kept, "switch": switch}
    if not here.get(rule, False):
        return None
    return "waiting" if asks and not yes else "usable"


MEMBER = "730000000000000001"  # in `north`, by its role in FACTS
GUEST = "710000000000000009"  # a role whose one member reads the room of `north`
HELD: tuple[Where, ...] = ("guests, held", "contained")
WITH_GUEST = replace(
    FACTS,
    roles=FACTS.roles | {GUEST: 0},
    members=(*FACTS.members, discord_raw_facts.Member("730000000000000008", (GUEST,))),
    channels=tuple(
        replace(
            c,
            overwrites=(
                *c.overwrites,
                discord_raw_facts.Overwrite(discord_raw_facts.ROLE, GUEST, VR, 0),
            ),
        )
        if c.id == SMALL
        else c
        for c in FACTS.channels
    ),
)
AGENT = "agent_01Helper"
TOOL = tool("context", reads=True, prompt="string", session="string")


@dataclass
class World:
    sessions: Sessions
    deps: calls.CallDeps
    server: FakeServer
    tenant: Any
    person: Person
    ids: dict[str, uuid.UUID]

    def turn(self, where: Where) -> AgentTurn:
        of_north = where in ("space", "guests", "guests, held", "contained")
        room = SMALL if of_north else None if where == "private" else "100"
        kind = "dm" if room is None else "channel"
        # Only a public thread is known to be read by one Space's members alone.
        thread = THREAD if of_north else None
        place = CallPlace(
            self.tenant.id, "turn", "discord", kind, self.person.account_id, MEMBER, room,
            thread_id=thread, public_thread=thread is not None, attended=True,
        )  # fmt: skip
        return AgentTurn(place, AGENT, self.person, asks=True, own=True, asked=True)

    async def set(self, where: Where, *, yes: bool, kept: bool, switch: bool) -> None:
        tenant_id, account_id = self.tenant.id, self.person.account_id
        channel = self.turn(where).channel
        async with self.sessions.begin() as s:
            await connection_consents.end_for_agent(s, agent_id=AGENT, tenant_id=tenant_id)
            await connection_approvals.delete_for_account(s, account_id=account_id)
            for each in self.ids.values():
                ids = {"tenant_id": tenant_id, "connection_id": each}
                if yes:
                    await connection_approvals.approve(s, account_id=account_id, **ids)
                await store.set_outside(s, outside=switch, **ids)
                if kept and channel is not None:
                    await connection_consents.allow(s, channel, each)


async def _company_data(world: World, *, kept_to_spaces: bool = True) -> None:
    """The operator's `ledger`, which `north` has and which answers by the person."""
    ids = {"tenant_id": world.tenant.id}
    async with world.sessions.begin() as s:
        await store.upsert_signed(
            s, server="ledger", url="https://ledger.example.com/mcp", answers_per_person=True,
            kept_to_spaces=kept_to_spaces, **ids,
        )  # fmt: skip
        found = await store.list_connections(s, **ids)
        conn = next(c for c in found if c.key == "ledger")
        assert conn.preapproved, "an operator's connection asks nobody"
    world.ids["ledger"] = conn.id


async def _member(s: AsyncSession, tenant: Any, external_id: str) -> uuid.UUID:
    account = await make_account(s, tenant=tenant)
    await make_platform_principal(
        s, platform="discord", external_id=external_id, tenant=tenant, account=account
    )
    return account.id


async def _world(sessions: Sessions, where: Where) -> World:
    now = datetime.now(UTC)
    async with sessions.begin() as s:
        tenant = await make_tenant(s)
        ids: dict[str, Any] = {"tenant_id": tenant.id}
        s.add(Space(id=workspace_space_id(tenant.id), kind="workspace", label="workspace", **ids))
        asker = await _member(s, tenant, MEMBER)
        north = {"member_roles": [TEAM], "rooms": [SMALL], "mcp_servers": ["ledger"]}
        north |= {"guest_roles": [GUEST]} if where in ("guests", "guests, held") else {}
        policy = {**from_yaml_spaces({"north": north}), "internal_role_ids": [TEAM]}
        await seed_access_policy(s, policy=TenantAccessPolicy.model_validate(policy), **ids)
        await put_named_spaces(s, rooms={"north": (SMALL,)}, **ids)
        outside = RoomFacts(contained=True, narrow=False)
        rooms = {SMALL: StoredRoom(outside), THREAD: StoredRoom(outside, SMALL, public_thread=True)}
        generation = await audience_facts.publish_facts(
            s, rooms=rooms if where in HELD else {}, now=now,
            fresh_until=now + timedelta(minutes=3), **ids,
        )  # fmt: skip
        await discord_raw_facts.replace_raw_facts(
            s, facts=WITH_GUEST if where in ("guests", *HELD) else FACTS, generation=generation,
            now=now, **ids,
        )  # fmt: skip
        await workspace_members.upsert_member(
            s, platform_user_id=MEMBER, is_admin=False, now=now, role_ids=[TEAM], **ids
        )
        for key in ("spaces", *(["audience_hold"] if where in ("unreadable", *HELD) else [])):
            await set_feature_value(
                s, target=FeatureTarget("workspace"), key=key, value="on", set_by=None,
                surface="cli", **ids,
            )  # fmt: skip
        if where == "outsiders":
            await mark_channel_shared(
                s, platform="discord", channel_id="100", source="platform", **ids
            )
    server = FakeServer((TOOL,))
    everyone_s = await share_connection(
        sessions, make_settings(), server=server, name="all", key=None, preapproved=False, **ids
    )
    made = {"all": everyone_s.conn.id}
    async with sessions.begin() as s:
        for name in ("mail", "north", "named", "mine"):
            conn = await store.create_connection(
                s, key=name, name=name, url=f"https://{name}.example.com/mcp",
                sign_in="person" if name == "mail" else "none", signed_server=None,
                added_by=asker if name == "mine" else None, **ids,
            )  # fmt: skip
            made[name] = conn.id
            audience: store.Audience = (
                "everyone" if name == "mail" else "space" if name == "north" else "person"
            )
            if name != "mine":
                await store.add_share(
                    s, connection_id=conn.id, audience=audience, 
                    space_id=named_space_id(tenant.id, "north") if name == "north" else None,
                    person_id=asker if name == "named" else None, requested_by=None, **ids,
                )  # fmt: skip
        await connector_tokens.upsert_connector_token(
            s, account_id=asker, agent_id=made["mail"], server_url="https://mail.example.com/mcp",
            access_token_encrypted=encrypt_token(everyone_s.deps.upstream.fernet, "t"),
            refresh_token_encrypted=None, client_id="client",
            token_endpoint="https://auth.example.com/token", client_secret_encrypted=None,
            token_endpoint_auth_method="none", scope=None, resource=None, expires_at=None,
            refresh_owner="daimon", now=now - timedelta(days=1), **ids,
        )  # fmt: skip
    person = Person(tenant.id, asker, "discord", MEMBER)
    return World(sessions, everyone_s.deps, server, tenant, person, made)


@pytest.mark.parametrize("where", ["private", "space", "open", "outsiders", "unreadable"])
async def test_the_two_tables_hold_in_every_room_for_every_yes(
    committing_sessionmaker: Sessions, where: Where
) -> None:
    """What people and agents may rely on: whose it is against who reads, and when it asks."""
    world = await _world(committing_sessionmaker, where)
    for yes, kept, switch in product((False, True), repeat=3):
        await world.set(where, yes=yes, kept=kept, switch=switch)
        use = await agent_use(
            world.sessions, make_settings(), world.turn(where), now=datetime.now(UTC)
        )
        assert isinstance(use, AgentUse) and use.room.kind == where, use
        lists = {"usable": use.usable, "waiting": use.waiting, "by name": use.by_name}
        found = {r.connection.key: name for name, reaches in lists.items() for r in reaches}
        expected = {key: _expected(key, where, yes, kept, switch) for key in HAS}
        case = (where, yes, kept, switch)
        assert found == {key: shown for key, shown in expected.items() if shown}, case
        for key, shown in expected.items():
            runs = shown is not None and (yes or not HAS[key][1])
            assert isinstance(use.find(key), model.Reach) is runs, (key, *case)


async def test_a_space_room_tells_only_of_what_everyone_there_has_that_is_kept_elsewhere(
    committing_sessionmaker: Sessions,
) -> None:
    """The move's consent for one person's connection in this channel does not make it everyone's:
    only the ones the Space or everyone has are told of, as kept to other channels."""
    world = await _world(committing_sessionmaker, "space")
    await world.set("space", yes=True, kept=True, switch=False)
    async with world.sessions.begin() as s:
        for key in ("all", "north", "named", "mine"):
            await store.set_only_in(
                s, tenant_id=world.tenant.id, connection_id=world.ids[key], channels=["999"]
            )
    use = await agent_use(
        world.sessions, make_settings(), world.turn("space"), now=datetime.now(UTC)
    )
    assert isinstance(use, AgentUse) and use.room.kind == "space", use
    assert {r.connection.key for r in use.kept} == {"all", "north"}
    assert {r.connection.key for r in use.kept_named} == {"named", "mine"}
    said = use.closing or ""
    assert "all" in said and "north" in said and "named" not in said and "mine" not in said
    assert use.theirs == use.theirs_waiting == (), "what is kept to others is not listed as theirs"
    assert MORE_OF_THEIR_OWN not in line_of(use, attended=True), "nor does the line hint at it"
    for key in ("named", "mine"):
        assert isinstance(found := use.find(key), model.Refused) and "other channels" in found.text


async def test_a_step_and_a_private_job_in_a_room_list_nothing_more_than_they_may_use(
    committing_sessionmaker: Sessions,
) -> None:
    """What only the asker has is listed in a team room, and hinted at by the line before a
    message; a workflow step's and a private job's lists and lines stay as they were."""
    world = await _world(committing_sessionmaker, "open")
    await world.set("open", yes=True, kept=False, switch=False)
    turn = world.turn("open")
    jobs = replace(turn, place=replace(turn.place, private_job=True))
    for who, theirs in ((turn, True), (replace(turn, step="live"), False), (jobs, False)):
        use = await agent_use(world.sessions, make_settings(), who, now=datetime.now(UTC))
        assert isinstance(use, AgentUse), use
        assert bool(use.theirs) is theirs, who
        line = await connections_line(world.sessions, make_settings(), who)
        assert (MORE_OF_THEIR_OWN in line) is theirs, line
        assert (SOME_HAVE in (use.closing or "")) is theirs, use.closing


#: A signed connection that answers by the person, which `north` has: what each room does with
#: it, as any connection and kept to its Spaces. `reads`: no change runs there.
SPACE_ROOMS: dict[Where, tuple[str, str]] = {
    "private": ("run", "run"),
    "space": ("run", "run"),
    "guests": ("run", "reads"),
    "guests, held": ("switch", "never"),
    "contained": ("switch", "never"),
    "open": ("run", "never"),
    "outsiders": ("switch", "never"),
    "unreadable": ("never", "never"),
}


@pytest.mark.parametrize("where", SPACE_ROOMS)
async def test_what_is_kept_to_its_spaces_opens_only_in_their_rooms(
    committing_sessionmaker: Sessions, where: Where
) -> None:
    """In a room guests read, the Space's reads work and changes do not; in one that counts as
    read from outside nothing does; and no yes and no switch opens it anywhere else."""
    world = await _world(committing_sessionmaker, where)
    ids = {"tenant_id": world.tenant.id}
    for to_spaces, runs in zip((False, True), SPACE_ROOMS[where], strict=True):
        await _company_data(world, kept_to_spaces=to_spaces)
        ledger = {**ids, "connection_id": world.ids["ledger"]}
        async with world.sessions.begin() as s:
            await store.set_preapproved(s, preapproved=False, **ledger)
            if not to_spaces:  # its policy entry is the share of one that is kept
                await store.add_share(
                    s, audience="space", space_id=named_space_id(world.tenant.id, "north"),
                    requested_by=None, **ledger,
                )  # fmt: skip
        for yes, kept, switch in product((False, True), repeat=3):
            await world.set(where, yes=yes, kept=kept, switch=switch)
            use = await agent_use(
                world.sessions, make_settings(), world.turn(where), now=datetime.now(UTC)
            )
            assert isinstance(use, AgentUse), use
            opened = yes and {
                "run": True, "reads": True, "never": False, "switch": switch,
            }[runs]  # fmt: skip
            found = use.find("ledger")
            assert isinstance(found, model.Reach) is opened, (to_spaces, yes, kept, use.room)
            if isinstance(found, model.Reach):
                read, change = [
                    decide_call(found, model.Offered("t", "", {}, kind, "ask"), "make_change",
                                app=False).code
                    for kind in ("read", "change")
                ]  # fmt: skip
                assert (read, change) == ("ran", "not_here" if runs == "reads" else "ran")
        async with world.sessions.begin() as s:
            await store.set_preapproved(s, preapproved=True, **ledger)


async def test_a_web_chat_says_where_company_data_works_and_never_asks_for_it(
    committing_sessionmaker: Sessions,
) -> None:
    """None of its tools works in the web app's chat, so a card there would lead nowhere."""
    world = await _world(committing_sessionmaker, "private")
    await _company_data(world)
    chat = world.turn("private")
    web = replace(chat, place=replace(chat.place, kind="web", platform="web"))
    settings, sessions, now = make_settings(), world.sessions, datetime.now(UTC)
    use = await agent_use(sessions, settings, web, now=now)
    assert isinstance(use, AgentUse) and use.room.kind == "private", use

    says = (
        "Does not work here: ledger. They can ask you for it in Discord: in a private chat, or "
        "in a room of its Space."
    )
    assert {r.connection.key for r in (*use.usable, *use.waiting)} == HAS.keys()
    assert use.closing is not None and use.closing.endswith(says)
    assert says in await connections_line(sessions, settings, web)
    refused = use.find("ledger")
    assert isinstance(refused, model.Refused) and refused.text.endswith(says)
    asked = ToolCall(
        tool_use_id="toolu_1", server_name="daimon", tool_name="use_my_connections",
        input={"connection": "ledger"},
    )  # fmt: skip

    async def card(turn: AgentTurn) -> object:
        return await connection_card(
            sessions, settings, turn, "helper", asked, client=None, admin=False
        )

    assert await card(web) == model.Refused(says)
    paused = use.elsewhere[0].connection.model_copy(update={"paused": True})
    shut = replace(use, elsewhere=(replace(use.elsewhere[0], connection=paused),))
    assert shut.away is None, "it works nowhere for now"
    assert shut.find("ledger") == model.Refused(UNKNOWN)

    timer = replace(chat, place=replace(chat.place, attended=False), asks=False, own=False)
    later = await agent_use(sessions, settings, timer, now=now)
    assert isinstance(later, AgentUse) and isinstance(later.find("ledger"), model.Refused)
    assert "ledger" not in await connections_line(sessions, settings, timer), "nor in a timer"

    cannot = f"{UNKNOWN} {NOT_IN_A_RUN.format(names='ledger')}"
    watch = replace(timer, task=("watch", "w1"))
    watching = await agent_use(sessions, settings, watch, now=now)
    assert isinstance(watching, AgentUse) and watching.find("ledger") == model.Refused(cannot)

    in_discord = await agent_use(sessions, settings, chat, now=now)
    assert isinstance(in_discord, AgentUse) and not in_discord.elsewhere
    assert says not in await connections_line(sessions, settings, chat)
    assert isinstance(in_discord.find("ledger"), model.Reach)


async def test_a_run_in_a_room_says_nothing_of_company_data_it_cannot_use(
    committing_sessionmaker: Sessions,
) -> None:
    """Others read the room, so the answer is the one to a name that does not exist."""
    world = await _world(committing_sessionmaker, "space")
    await _company_data(world)
    chat = world.turn("space")
    watch = AgentTurn(
        replace(chat.place, attended=False), AGENT, world.person, task=("watch", "w1")
    )
    use = await agent_use(world.sessions, make_settings(), watch, now=datetime.now(UTC))
    assert isinstance(use, AgentUse) and use.room.kind == "space", use
    assert use.find("ledger") == use.find("nothing")
    assert isinstance(use.find("ledger"), model.Refused)


@pytest.mark.parametrize("where", ["private", "space", "open", "outsiders", "unreadable"])
@pytest.mark.parametrize("yes", [False, True])
async def test_every_caller_in_core_goes_by_the_tables(
    committing_sessionmaker: Sessions, where: Where, yes: bool
) -> None:
    """What a room may not be told of is answered as a name that does not exist."""
    world = await _world(committing_sessionmaker, where)
    await world.set(where, yes=yes, kept=False, switch=True)
    turn, settings, sessions = world.turn(where), make_settings(), world.sessions
    shown = {key: _expected(key, where, yes, False, True) for key in HAS}
    waits = {key for key, how in shown.items() if how == "waiting"}
    runs = {key for key in HAS if shown[key] and (yes or not HAS[key][1])}

    line = await connections_line(sessions, settings, turn)
    said, _, waiting = line.partition("These wait for their yes:")
    assert {key for key in HAS if re.search(rf"\b{key}\b", said)} == {
        key for key, how in shown.items() if how == "usable"
    }
    assert {key for key in HAS if re.search(rf"\b{key}\b", waiting)} == waits

    async def allow(*_: object) -> str:
        return "allow"

    caller = calls.ByAgent(turn, cast("calls.Verdict", allow))

    async def answers(key: str) -> tuple[str, str]:
        """How `key` answers a call and a card."""
        called = await calls.call(
            world.deps, caller, connection_key=key, tool="context", arguments={}, via="use_tool"
        )
        asked = ToolCall(
            tool_use_id="toolu_1", server_name="daimon", tool_name="make_change",
            input={"connection": key, "tool": "context", "arguments": {}},
        )  # fmt: skip
        card = await connection_card(
            sessions, settings, turn, "helper", asked, client=None, admin=False
        )
        return tuple(a.text if isinstance(a, model.Refused) else "" for a in (called, card))  # type: ignore[return-value]

    unknown = await answers("nothing")
    assert all(unknown), "a name that does not exist is refused"
    assert {key for key in HAS if await answers(key) != unknown} == runs | waits

    world.server.calls.clear()
    context = NamedContext(world.deps, McpContextSettings(), b"k")
    await context(
        turn, ToolSafetyPolicy(enabled=True), connections=world.ids.values(),
        thread_scope="t", prompt="Hello",
    )  # fmt: skip
    # `mail` goes out in a person's name, so it is never asked.
    assert bool(world.server.calls) is any(shown[k] == "usable" for k in HAS if k != "mail")


def test_only_the_declaration_and_the_sender_ask_which_kind_of_server_it_is() -> None:
    """Everything else asks a connection's properties, so no rule holds for one server and is
    forgotten for the next."""
    mcp = PACKAGES / "adapters/mcp/daimon/adapters/mcp"
    shared = {
        *CALLS.parent.glob("*.py"),
        mcp / "connection_tools.py",
        mcp / "tools/connection_use.py",
        mcp / "tools/connections.py",
    }
    asks = {"DoorServer", "door", "doors", "door_registrations", "personal_registrations"}
    asking = {path.name for path in shared if _names(ast.parse(path.read_text())) & asks}
    assert asking == {"declared.py", "upstream.py"}
