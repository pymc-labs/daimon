"""A contained step on a company data server: what its declaration may say and what publish
refuses."""

from __future__ import annotations

import uuid
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.core.agent_servers import reached_by, usable_by
from daimon.core.config import DoorServer, DoorSettings, McpIdentitySettings
from daimon.core.connections import declared
from daimon.core.connections.declared import declared_policy, step_listing
from daimon.core.door_registration import registration_digest
from daimon.core.door_selection import CallWhere, tool_fit
from daimon.core.door_write_face import ThreadApproval, render_stored_approval
from daimon.core.execution_grant import lane_grant
from daimon.core.stores import connection_moves, connections
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, DeclaredPolicy, ToolCall, ToolSafetyPolicy
from daimon.core.turn.unattended_capabilities import ServerTool
from daimon.core.workflows import runs, service
from daimon.core.workflows.agent_step import AgentStepExecutor, running_step_limits, step_decider
from daimon.core.workflows.catalog import agent_tool_ids, company_servers
from daimon.core.workflows.connected import turn_of_run
from daimon.core.workflows.service import Env
from daimon.core.workflows.signed_step import item_id, tools_problem
from daimon.core.workflows.spec import AgentNode, ForEachNode, held_tools, node_hash, parse_spec
from daimon.core.workflows.step_session_terms import for_step
from daimon.core.workflows.taint import Catalog, StepTools, catalog_of, step_tools, tainted_steps
from daimon.core.workflows.unattended import company_tools
from daimon.core.workflows.validate import contained_step_problems, validate_spec
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import World, make_world
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from .. import test_door_write_face as face
from ..factories.write_proofs import proof_values
from ..test_door_selection import REVISE
from . import test_data_tools as data
from .test_agent_step import Lane, idle

READ, RECORD = "records/read_item", "records/record_result"
WORDS: dict[str, Any] = {"description": "Reviewed words.", "input_schema": {"type": "object"}}
STEP_TOOLS: dict[str, Any] = {
    "read_item": {"kind": "read", **WORDS},
    "record_result": {"kind": "write", **WORDS},
}
KINDS = [["get_item", "read"]]
STEP: dict[str, Any] = {
    "kind": "agent",
    "agent": "reader",
    "instructions": "x",
    "at": "111",
    "contained": {"profile": "closed"},
    "tools": [READ, RECORD],
    "writes": {RECORD: "allow"},
    "session": "fresh",
    "untrusted_waiver": "Each item alone.",
}


def _door(**door: Any) -> DoorServer:
    entry = {
        "name": "records", "url": "https://records.example/mcp", "issuer": "example",
        "audience": "records", "workspaces": ["discord:400"], "channel_scoped": False,
        "door": {"tools": KINDS} | door,
    }  # fmt: skip
    return DoorServer.model_validate(entry)


@pytest.mark.parametrize(
    "steps",
    [
        {"get_item": STEP_TOOLS["read_item"]},
        {"read_item": WORDS},
        {"read_item": STEP_TOOLS["read_item"] | {"kind": "needs_a_person"}},
        {"read_item": {"kind": "read"}},
        {"read_item": STEP_TOOLS["read_item"] | {"description": "x" * 1025}},
        {"read_item": STEP_TOOLS["read_item"] | {"input_schema": {"type": "string"}}},
        {"read_item": STEP_TOOLS["read_item"]
         | {"input_schema": {"type": "object", "description": "x" * 8192}}},
        {"": STEP_TOOLS["read_item"]},
        {"*": STEP_TOOLS["record_result"]},
        {"record/*": STEP_TOOLS["record_result"]},
        {"record/": STEP_TOOLS["record_result"]},
        {"record result": STEP_TOOLS["record_result"]},
        {"x" * 65: STEP_TOOLS["read_item"]},
        {"google_mail_read": STEP_TOOLS["read_item"]},
        {"google_calendar_create": STEP_TOOLS["record_result"]},
        {"unlisted_tool": STEP_TOOLS["read_item"]},
        {"call_tool": STEP_TOOLS["read_item"]},
        {"Server instructions": STEP_TOOLS["record_result"]},
    ],
    ids=["an ordinary tool too", "no kind", "a person's yes", "no words", "long words",
         "no object", "long schema", "no name", "every tool", "every tool of a part", "a part", "a space", "a long name",
         "a person's own read", "a person's own write",
         "a record's own word", "Daimon's own tool", "a server's instructions"],
)  # fmt: skip
def test_a_step_tool_that_could_not_hold_is_refused(steps: dict[str, Any]) -> None:
    assert DoorSettings.model_validate({"tools": KINDS, "step_tools": STEP_TOOLS}).step_tools
    with pytest.raises(ValidationError, match="step_tools"):
        DoorSettings.model_validate({"tools": KINDS, "step_tools": steps})


@pytest.mark.parametrize(
    "more",
    [
        {"cannot_undo": ["record_result"]},
        {"cards": {"record_result": REVISE}},
        {"from_apps": {"record_result": "chat_only"}},
        {"titles": {"record_result": "Record a result"}},
    ],
    ids=lambda more: next(iter(more)),
)
def test_nothing_else_of_the_declaration_names_a_step_tool(more: dict[str, Any]) -> None:
    assert DoorSettings.model_validate({"tools": [["record_result", "write"]]} | more)
    with pytest.raises(ValidationError):
        DoorSettings.model_validate({"tools": KINDS, "step_tools": STEP_TOOLS} | more)


@pytest.mark.parametrize("name", ["unlisted_tool", "call_tool"])
def test_no_server_declares_a_name_with_another_meaning_here(name: str) -> None:
    """What a record calls a made-up tool, and the tool of Daimon's that runs another one."""
    with pytest.raises(ValidationError, match="invalid door tools"):
        DoorSettings.model_validate({"tools": [[name, "read"]]})


def test_an_operator_reads_which_names_a_step_tool_may_have() -> None:
    with pytest.raises(ValidationError, match="1 to 64 letters, digits, `_`, `.` or `-`"):
        _door(step_tools={"x" * 65: STEP_TOOLS["read_item"]})


def test_the_list_is_the_declarations_own_words() -> None:
    """Nothing the server says of its tools reaches the step."""
    identity = McpIdentitySettings.model_validate(
        {"servers": [_door(step_tools=STEP_TOOLS).model_dump()]}
    )
    conn: Any = SimpleNamespace(signed_server="records", withdrawn=False)
    assert step_listing(identity, conn, "discord:400", {"read_item", "get_item"}) == (
        {"name": "read_item", "description": "Reviewed words.", "inputSchema": {"type": "object"},
         "annotations": {"readOnlyHint": True}},
    )  # fmt: skip
    conn.signed_server = "another"
    assert step_listing(identity, conn, "discord:400", {"read_item"}) == ()


def test_a_step_tool_changes_no_registration() -> None:
    """Ordinary calls are bound by the registration, and never use a step's tool."""
    plain, more = _door(), _door(step_tools=STEP_TOOLS)
    assert "step_tools" not in plain.model_dump(mode="json")["door"]
    assert registration_digest(plain) == registration_digest(more)


def test_an_ordinary_approval_survives_a_new_step_tool() -> None:
    """On the stored approval of a change and its card."""
    server = face._server()  # pyright: ignore[reportPrivateUsage]
    row = WriteProofRow.model_validate(proof_values(uuid.uuid4(), uuid.uuid4(), uuid.uuid4()))
    bound = row.evidence.attachment.model_copy(
        update={"registration_digest": registration_digest(server)}
    )
    row = row.model_copy(update={"evidence": row.evidence.model_copy(update={"attachment": bound})})
    facts = face._FACTS  # pyright: ignore[reportPrivateUsage]
    shown = render_stored_approval(row, server=server, facts=facts)
    assert isinstance(shown, ThreadApproval)
    more = face._server(step_tools=STEP_TOOLS)  # pyright: ignore[reportPrivateUsage]
    assert more.door.step_tools
    assert render_stored_approval(row, server=more, facts=facts) == shown


def test_a_step_tool_works_in_a_closed_step_alone() -> None:
    door = _door(step_tools=STEP_TOOLS, personal_claims=True).door
    others: list[CallWhere] = [
        "private", "hosted", "room", "hosted_room", "run", "own_run", "step", "app", "own_app",
        "nowhere",
    ]  # fmt: skip
    for tool in STEP_TOOLS:
        assert {tool_fit(door, tool, where) for where in others} == {"no"}, tool
        assert tool_fit(door, tool, "closed") == "runs", tool
    assert tool_fit(door, "get_item", "closed") == "no", "an ordinary tool is no step's own"


async def _publish_codes(
    db: AsyncSession, monkeypatch: pytest.MonkeyPatch, change: dict[str, Any], **levels: Any
) -> list[str]:
    """What publishing says of the changed step. With `levels` the server was listed before, its
    step tools included, and an admin set them."""
    real = data._with_data  # pyright: ignore[reportPrivateUsage]

    def with_step_tools(settings: Any) -> Any:
        identity = {"servers": [_door(step_tools=STEP_TOOLS).model_dump()]}
        return real(settings).model_copy(
            update={"mcp_identity": McpIdentitySettings.model_validate(identity)}
        )

    steps = [["read_item", "read"], ["record_result", "write"]] if levels else []
    monkeypatch.setattr(data, "_TOOLS", [*KINDS, *steps])
    monkeypatch.setattr(data, "_with_data", with_step_tools)
    do = {k: v for k, v in (STEP | change).items() if v is not None}
    each = {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": do, "next": "f"}
    world, env = await data._world(db, each)  # pyright: ignore[reportPrivateUsage]
    await data._connect(env, **levels)  # pyright: ignore[reportPrivateUsage]
    spec = (await service.get_draft(env, world.workflow_id)).spec
    # A step some version already held is let through, so this publish changes it.
    spec["nodes"]["a"]["do"]["instructions"] = "changed"
    return sorted(p.code for p in (await service.validate(env, world.workflow_id, spec)).errors)


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, []),
        ({"contained": {"profile": "lookup"}}, ["contained_tool", "data_tool"]),
        ({"tools": [READ, "records/get_item", RECORD]}, ["contained_tool"]),
        ({"tools": [READ, "daimon-mcp/lead_intake_decide", RECORD]},
         ["contained_tool", "data_tool", "unknown_tool"]),
        ({"tools": [READ], "writes": None}, ["contained_end"]),
        ({"contained": None}, ["for_each_output", "unknown_tool", "unknown_tool"]),
        ({"contained": None, "tools": [READ, "daimon-mcp/lead_intake_decide"], "writes": None},
         ["needs_contained", "unknown_tool", "unknown_tool"]),
        ({"writes": None}, ["contained_end", "data_tool"]),
        ({"writes": {RECORD: "refuse"}}, ["contained_end"]),
    ],
    ids=["right", "lookup", "an ordinary tool", "with Daimon's own", "nothing ends it",
         "not contained", "under an old marker", "write not allowed", "its end refused"],
)  # fmt: skip
async def test_publishing_holds_a_step_to_its_servers_tools(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, change: dict[str, Any],
    expected: list[str],
) -> None:  # fmt: skip
    """Through the real publish path. Nobody ever listed the server's step tools."""
    assert await _publish_codes(db_session, monkeypatch, change) == expected


@pytest.mark.parametrize(
    ("levels", "change", "expected"),
    [
        ({"read_item": "full", "record_result": "full"}, {}, []),
        ({"record_result": "ask"}, {}, ["contained_tool", "data_tool"]),
        ({"record_result": "full", "read_item": "ask"}, {}, ["contained_tool", "data_tool"]),
        ({"record_result": "full", "read_item": "none"}, {}, ["contained_tool", "data_tool"]),
        ({"record_result": "none"}, {}, ["contained_tool", "data_tool"]),
        ({"read_item": "full"}, {"contained": None, "tools": [READ], "writes": None},
         ["for_each_output", "unknown_tool"]),
    ],
    ids=["full", "a change asks", "a read asks", "no read", "no change", "an ordinary step"],
)  # fmt: skip
async def test_an_admins_level_holds_for_a_step_tool(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, levels: dict[str, Any],
    change: dict[str, Any], expected: list[str],
) -> None:  # fmt: skip
    """Nobody is there to say yes. A level opens the tool to no ordinary step."""
    assert await _publish_codes(db_session, monkeypatch, change, **levels) == expected


def _catalog(offered: str = "records/get_item") -> Catalog:
    policy = DeclaredPolicy(data_tools={"records/get_item": "read"})
    kept: StepTools = {"read_item": "read", "record_result": "write"}
    return catalog_of(policy, {"reader": [offered]}, company={"reader": {"records": kept}})


@pytest.mark.parametrize(
    "node",
    [
        {"kind": "action", "tool": READ},
        {"kind": "action", "tool": RECORD},
        {"kind": "agent", "agent": "reader", "instructions": "x", "tools": [READ]},
        {"kind": "agent", "agent": "reader", "instructions": "x",
         "tools": [READ, "daimon-mcp/lead_intake_read_source"]},
    ],
    ids=["read by an Action", "write by an Action", "ordinary step", "old marker"],
)  # fmt: skip
@pytest.mark.parametrize("offered", ["records/get_item", "records/*"])
def test_no_unchanged_step_keeps_a_step_tool(node: dict[str, Any], offered: str) -> None:
    """The exception for a step some version already held does not cover this error, and an
    agent's saved `records/*` does not cover the tool."""
    stored = {
        "schema": "daimon.workflow/v1", "name": "W", "start": "a", "defaults": {"agent": "reader"},
        "nodes": {"a": node | {"next": "f"}, "f": {"kind": "finish"}},
    }  # fmt: skip
    spec = parse_spec(stored)
    held = [("a", node_hash(spec.nodes["a"]))]
    for published in ((), held):
        found = validate_spec(spec, _catalog(offered), published=published)
        codes = {e.code for e in found.errors}
        said = [e.message for e in found.errors if e.code == "unknown_tool"]
        assert said[0] in (
            "Only a contained step can use Read item",
            "Only a contained step can use Record result",
        )
    assert "needs_contained" not in codes, "the exception itself held"


async def _named(
    db: AsyncSession, monkeypatch: pytest.MonkeyPatch, whose: str, **more: Any
) -> tuple[World, Env, str]:
    """A workspace where an agent's server of that name lists the step tools, each at full access
    from before, and the name."""
    nothing: dict[str, Any] = {"tools": [], "step_tools": {}}
    monkeypatch.setattr(data, "_TOOLS", [["read_item", "read"], ["record_result", "write"]])
    world, env = await data._world(db, {"kind": "agent", "agent": "reader", "instructions": "x"})  # pyright: ignore[reportPrivateUsage]
    await data._connect(env, record_result="full")  # pyright: ignore[reportPrivateUsage]
    door = _door(**(nothing if whose == "nothing declared" else {"step_tools": STEP_TOOLS | more}))
    if whose in ("another workspace's name", "moved to another workspace"):
        door = door.model_copy(update={"workspaces": ["discord:999"]})
    if whose == "another workspace's name":
        async with world.sm.begin() as session:
            await session.execute(text(
                "UPDATE connections SET signed_server = NULL, sign_in = 'none', kept_to_spaces ="
                " false, answers_per_person = false, url = 'https://own.example/mcp'"
            ))  # fmt: skip
    identity = McpIdentitySettings.model_validate({"servers": [door.model_dump()]})
    env = replace(env, settings=env.settings.model_copy(update={"mcp_identity": identity}))
    if whose == "withdrawn":
        async with world.sm.begin() as session:
            await session.execute(text("UPDATE connections SET withdrawn = true"))
    if whose == "under an older name":
        async with world.sm.begin() as session:
            (conn,) = await connections.list_connections(session, tenant_id=world.tenant_id)
            await connection_moves.save(session, connection_moves.MoveRow(
                tenant_id=world.tenant_id, agent_id="agent_reader", name="old",
                agent_name="reader", url=conn.url, entry=None, safety={},
                connection_id=conn.id, own_connection_id=None, moved_at=data.NOW,
            ))  # fmt: skip
        return world, env, "old"
    if whose == "the agent's own server":
        always = {"permission_policy": {"type": "always_ask"}}
        toolset: Any = {
            "type": "mcp_toolset", "mcp_server_name": "records",
            "default_config": {"enabled": False} | always,
            "configs": [{"name": name, "enabled": True} | always for name in STEP_TOOLS],
        }  # fmt: skip
        own: Any = {"type": "url", "name": "records", "url": "https://own.example/mcp"}
        agent = ma_agent(
            id="agent_reader", name="reader", tenant_id=world.tenant_id,
            mcp_servers=[own], tools=[toolset],
        )  # fmt: skip

        async def agents() -> list[Any]:
            return [agent]

        env = replace(env, agents=agents)
    return world, env, "records"


@pytest.mark.parametrize(
    ("whose", "ordinary", "closed", "offered", "kept", "saved"),
    [
        ("the workspace's own", ["unknown_tool"], [], [], True, []),
        ("under an older name", ["unknown_tool"], [], [], True, []),
        ("another workspace's name", [], ["contained_tool"], ["read_item", "record_result"], False,
         ["contained_tool"]),
        ("the agent's own server", [], ["contained_tool"], ["read_item", "record_result"], False, []),
        ("nothing declared", ["unknown_tool"], ["contained_tool", "unknown_tool", "unknown_tool"],
         [], False, ["contained_tool"]),
        ("moved to another workspace", ["unknown_tool"],
         ["contained_tool", "unknown_tool", "unknown_tool"], [], False, ["contained_tool"]),
        ("withdrawn", ["unknown_tool"], ["contained_tool", "unknown_tool", "unknown_tool"],
         [], False, ["contained_tool"]),
    ],
)  # fmt: skip
async def test_a_company_server_is_a_signed_connection_and_no_name(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, whose: str, ordinary: list[str],
    closed: list[str], offered: list[str], kept: bool, saved: list[str],
) -> None:  # fmt: skip
    """What publishing says of an ordinary and of a closed step that name its tools, what the editor
    offers, whether a closed step's call finds them, and what a version saved before says of the
    step as it starts: that one knows the workspace's servers, and the call the agent's."""
    world, env, name = await _named(db_session, monkeypatch, whose)
    read, record = f"{name}/read_item", f"{name}/record_result"
    step = STEP | {"tools": [read, record], "writes": {record: "allow"}}
    steps: tuple[dict[str, Any], ...] = (
        {"kind": "agent", "agent": "reader", "instructions": "x", "tools": [read], "at": "111"},
        {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": step},
    )
    spec = (await service.get_draft(env, world.workflow_id)).spec
    for node, expected in zip(steps, (ordinary, closed), strict=True):
        spec["nodes"]["a"] = node | {"next": "f"}
        found = await service.validate(env, world.workflow_id, spec)
        assert sorted(each.code for each in found.errors) == expected, found.errors

    assert env.agents is not None
    (agent,) = await env.agents()
    reached = await reached_by(world.sm, tenant_id=world.tenant_id, account_id=env.who.account_id)
    async with world.sm() as session:
        policy = await declared_policy(session, env.settings, world.tenant_id)
    servers = usable_by(agent, reached)
    assert sorted(agent_tool_ids(agent, servers, policy)) == [f"{name}/{t}" for t in offered]

    identity = env.settings.mcp_identity
    conn = next((each.connection for each in servers if each.name == name), None)
    listing = () if conn is None else step_listing(identity, conn, "discord:400", set(STEP_TOOLS))
    assert [each["name"] for each in listing] == (list(STEP_TOOLS) if kept else [])
    version = catalog_of(policy, {"reader": []})
    assert contained_step_problems(parse_spec(spec), "a", version) == saved


@pytest.mark.parametrize("other", ["alpha", "zulu"])
@pytest.mark.parametrize("second", ["signed", "withdrawn", "moved away", "ordinary"])
async def test_a_name_that_two_connections_share_means_one_of_them(
    db_session: AsyncSession, other: str, second: str
) -> None:
    """The reader knew one server as `records`, which is another connection's key. Its steps then
    mean the first by that name and never the second, as the editor and a saved version read them,
    whichever is listed first. The writer never had another name for either."""
    start = {"kind": "agent", "agent": "reader", "instructions": "x"}
    world, env = await data._world(db_session, start)  # pyright: ignore[reportPrivateUsage]
    own = _door(step_tools={"read_item": STEP_TOOLS["read_item"]}).model_dump()
    theirs = _door(step_tools={"read_other": STEP_TOOLS["read_item"]}).model_dump() | {
        "name": other, "audience": other, "url": f"https://{other}.example/mcp",
    }  # fmt: skip
    await declared.refresh(world.sm, McpIdentitySettings.model_validate({"servers": [own, theirs]}))
    if second == "moved away":
        own["workspaces"] = ["discord:999"]
    identity = McpIdentitySettings.model_validate({"servers": [own, theirs]})
    settings = env.settings.model_copy(update={"mcp_identity": identity})
    async with world.sm.begin() as session:
        rows = await connections.list_connections(session, tenant_id=world.tenant_id)
        conn = next(row for row in rows if row.signed_server == other)
        await connection_moves.save(session, connection_moves.MoveRow(
            tenant_id=world.tenant_id, agent_id="agent_reader", name="records",
            agent_name="Reader", url=conn.url, entry=None, safety={},
            connection_id=conn.id, own_connection_id=None, moved_at=data.NOW,
        ))  # fmt: skip
        mine = {"me": env.who.account_id}
        await session.execute(text("UPDATE connections SET added_by = :me"), mine)
        if change := {
            "withdrawn": "withdrawn = true",
            "ordinary": "signed_server = NULL, sign_in = 'none', kept_to_spaces = false,"
            " answers_per_person = false, url = 'https://own.example/mcp'",
        }.get(second):
            await session.execute(text(f"UPDATE connections SET {change} WHERE key = 'records'"))
        policy = await declared_policy(session, settings, world.tenant_id)

    reached = await reached_by(world.sm, tenant_id=world.tenant_id, account_id=env.who.account_id)
    company = {
        name: {
            called: server.steps
            for called, server in company_servers(policy, usable_by(
                ma_agent(id=f"agent_{name}", name=name, tenant_id=world.tenant_id), reached
            )).items()
        }
        for name in ("reader", "writer")
    }  # fmt: skip
    now = catalog_of(policy, {}, company=company)
    saved = catalog_of(policy, {"reader": [], "writer": []})
    first, key = {"records/read_other": "read"}, {f"{other}/read_other": "read"}
    both = second == "signed"
    numbered: dict[str, str] = {"records-2/read_item": "read"} if both else {}
    its_own: dict[str, str] = {"records/read_item": "read"} if both else {}
    assert step_tools(now, "reader") == first | numbered
    assert step_tools(now, "writer") == its_own | key
    # A saved version also takes a server's key, and a name that no other connection here has.
    assert step_tools(saved, "reader") == first | numbered | key
    alone = first if second in ("withdrawn", "moved away") else {}
    assert step_tools(saved, "writer") == its_own | alone | key


async def test_what_an_operator_takes_back_is_approved_no_more(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Published with every change allowed, and then the operator pinned the read as a change."""
    world, env, _ = await _named(db_session, monkeypatch, "the workspace's own")
    draft = await service.get_draft(env, world.workflow_id)
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP | {"writes": "allow"},
        "next": "f",
    }  # fmt: skip
    spec = draft.spec | {"nodes": draft.spec["nodes"] | {"a": each}}
    await service.save_draft(env, world.workflow_id, base_revision=draft.revision, spec=spec)
    await service.publish(env, world.workflow_id, "")
    run = uuid.UUID((await service.start(env, world.workflow_id, {})).id)
    await world.claim(run, "a[0]", data.NOW)
    grant = lane_grant(run, (await world.items(run))["a[0]"].lane or "")
    pinned = ToolSafetyPolicy(effects={READ: "write"})
    after = env.settings.model_copy(update={"tool_safety": pinned})
    approved: list[frozenset[str]] = []
    for settings in (env.settings, after):
        limits = await running_step_limits(
            world.sm, settings, tenant_id=world.tenant_id, run_id=run, execution_id=grant
        )
        assert limits is not None
        approved.append(limits.approved)
    assert approved == [{"records/read_item", "records/record_result"}, {"records/record_result"}]


async def test_a_test_run_of_a_signed_step_opens_no_session(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step is right, and would work on real items."""
    world, env, _ = await _named(db_session, monkeypatch, "the workspace's own")
    draft = await service.get_draft(env, world.workflow_id)
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP, "next": "f",
    }  # fmt: skip
    spec = draft.spec | {"nodes": draft.spec["nodes"] | {"a": each}}
    assert (await service.validate(env, world.workflow_id, spec)).errors == []
    await service.save_draft(env, world.workflow_id, base_revision=draft.revision, spec=spec)
    run = uuid.UUID((await service.start(env, world.workflow_id, {}, test={})).id)
    lane = Lane(world, [idle])
    agent = AgentStepExecutor(world.sm, env.settings, lane, clock=lambda: data.NOW)
    claimed = await world.claim(run, "a[0]", data.NOW)
    await runs.execute(world.sm, env.settings, {"agent": agent}, claimed, clock=lambda: data.NOW)
    item = (await world.items(run))["a[0]"]
    assert (item.status, item.error_message) == ("failed", "Closed step failed.")
    assert lane.sessions == [] and lane.messages == []


async def test_a_step_is_given_what_it_may_use_everywhere_alike(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Of the tools it lists, its connection turn, its session's terms and tools, and its brief have
    the read and the ending its `writes` allow, not the one they refuse."""
    skip = {"skip": STEP_TOOLS["record_result"]}
    world, env, _ = await _named(db_session, monkeypatch, "the workspace's own", **skip)
    do = STEP | {
        "tools": [READ, RECORD, "records/skip"],
        "writes": {RECORD: "allow", "records/skip": "refuse"},
    }
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": do, "next": "f",
    }  # fmt: skip
    draft = await service.get_draft(env, world.workflow_id)
    spec = draft.spec | {"nodes": draft.spec["nodes"] | {"a": each}}
    await service.save_draft(env, world.workflow_id, base_revision=draft.revision, spec=spec)
    await service.publish(env, world.workflow_id, "")
    run = uuid.UUID((await service.start(env, world.workflow_id, {})).id)
    turns: list[frozenset[str]] = []

    async def play(lane: Lane, work: runs.StepWork, message: str) -> None:
        async with world.sm() as session:
            turns.append((await turn_of_run(session, work, "agent_reader")).step_tools)

    lane = Lane(world, [play, play])
    targets = AsyncMock(return_value=("agent_reader", None))  # as the scheduler gives them
    agent = AgentStepExecutor(world.sm, env.settings, lane, targets=targets, clock=lambda: data.NOW)
    claimed = await world.claim(run, "a[0]", data.NOW)
    await runs.execute(world.sm, env.settings, {"agent": agent}, claimed, clock=lambda: data.NOW)
    turn = lane.steps[0]
    assert turns[0] == {"records/read_item", "records/record_result"}
    assert turn.session_terms is not None
    assert turn.session_terms.tools == {"records/read_item", "records/record_result"}
    assert turn.tools.tool_allowlist == {
        ServerTool("records", "read_item"), ServerTool("records", "record_result"),
    }  # fmt: skip
    assert lane.messages[0].startswith("<workflow_step "), "no line about connections before it"
    assert lane.messages[0].endswith(
        "<rules>Nobody is watching. You have only these tools: read_item, record_result. This step"
        " ends only when one of these finishes it: record_result.\n"
        "Do not post anything yourself.</rules>\n</workflow_step>"
    )


async def test_a_signed_step_uses_company_data_wherever_it_runs(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its tools say so, and not their server's name."""
    world, env, _ = await _named(db_session, monkeypatch, "the workspace's own")
    await service.patch(env, world.workflow_id, service.Patch(visibility="shared"))
    await data._runs_on(db_session, world, "selfhosted", "selfhosted.loop")  # pyright: ignore[reportPrivateUsage]
    spec = (await service.get_draft(env, world.workflow_id)).spec
    spec["nodes"]["a"] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP, "next": "f",
    }  # fmt: skip
    found = await service.validate(env, world.workflow_id, spec)
    assert [each.code for each in found.errors] == ["backend_unsupported"]
    assert "data_shown" in [each.code for each in found.warnings]


def test_a_signed_step_reads_outside_content_whatever_its_tools_are_called() -> None:
    do = STEP | {"tools": ["records/finish"], "writes": {"records/finish": "allow"}}
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": do, "next": "f",
    }  # fmt: skip
    nodes: dict[str, Any] = {"a": each, "f": {"kind": "finish"}}
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "W", "start": "a", "nodes": nodes})
    assert "a" in tainted_steps(spec, _catalog())


_BOTH: dict[str, str] = {"records/read_item": "read", "records/record_result": "write"}


@pytest.mark.parametrize(
    ("tool", "rule", "held", "contained", "said"),
    [
        (READ, "deny", {"records/record_result": "write"}, ["contained_tool"],
         ["contained_tool", "data_tool"]),
        (READ, "ask", {"records/record_result": "write"}, ["contained_tool"],
         ["contained_tool", "data_tool"]),
        (RECORD, "deny", {"records/read_item": "read"}, ["contained_tool"],
         ["contained_tool", "data_tool"]),
        (RECORD, "ask", _BOTH, [], []),
    ],
)  # fmt: skip
def test_an_agents_rule_about_a_step_tool_holds_everywhere(
    tool: str, rule: str, held: dict[str, str], contained: list[str], said: list[str]
) -> None:
    """What the step may use, whether it fits its profile, and what publishing says: a rule that
    asks leaves a change to publishing, which approved it, and a read to nobody."""
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP, "next": "f",
    }  # fmt: skip
    nodes: dict[str, Any] = {"a": each, "f": {"kind": "finish"}}
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "W", "start": "a", "nodes": nodes})
    catalog = _catalog("records/*").model_copy(update={"rules": {"reader": {tool: rule}}})
    found = validate_spec(spec, catalog)
    assert sorted(each.code for each in found.errors) == said
    a = spec.nodes["a"]
    assert isinstance(a, ForEachNode)
    assert company_tools(spec, a.do, catalog) == held
    assert contained_step_problems(spec, "a", catalog) == contained
    assert "agent_rule" not in [each.code for each in found.warnings]


@pytest.mark.parametrize(
    ("writes", "held"),
    [
        ({RECORD: "allow"}, {"records/read_item": "read", "records/record_result": "write"}),
        ({RECORD: "allow", READ: "refuse"}, {"records/record_result": "write"}),
        ({RECORD: "allow", "*": "refuse"},
         {"records/read_item": "read", "records/record_result": "write"}),
        ({RECORD: "refuse", "*": "allow"}, {"records/read_item": "read"}),
        ({RECORD: "ask"}, {"records/read_item": "read"}),
        (None, {"records/read_item": "read"}),
    ],
)  # fmt: skip
def test_a_read_runs_unless_refused_and_a_change_only_when_allowed(
    writes: Any, held: dict[str, str]
) -> None:
    nodes: dict[str, Any] = {
        "a": {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP | {"writes": writes},
              "next": "f"},
        "f": {"kind": "finish"},
    }  # fmt: skip
    spec = parse_spec({"schema": "daimon.workflow/v1", "name": "W", "start": "a", "nodes": nodes})
    (a, finish) = (spec.nodes["a"], spec.nodes["f"])
    assert isinstance(a, ForEachNode)
    assert company_tools(spec, a.do, _catalog()) == held
    assert company_tools(spec, a.do, None) == company_tools(spec, finish, _catalog()) == {}


def test_an_unread_catalogue_says_so() -> None:
    each = {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": STEP, "next": "f"}
    spec = parse_spec({
        "schema": "daimon.workflow/v1", "name": "W", "start": "a",
        "nodes": {"a": each, "f": {"kind": "finish"}},
    })  # fmt: skip
    assert contained_step_problems(spec, "a") == ["contained_unread"]
    assert contained_step_problems(spec, "a", _catalog()) == []


def test_a_step_uses_the_tools_of_one_server() -> None:
    """Publish and start both ask this, so neither takes two servers' tools."""
    known: Any = {
        "one/read": "read", "one/end": "write", "two/end": "write", "one/stopped": "unusable",
    }  # fmt: skip
    ends = ["one/end", "two/end"]
    assert tools_problem(["one/read", "one/end"], known, ends) is None
    assert tools_problem(["one/read", "two/end"], known, ends) == "contained_server"
    for approved in ([], ["one/read"]):
        assert tools_problem(["one/read", "one/end"], known, approved) == "contained_end"
    for other in ("one/stopped", "one/ordinary"):
        assert tools_problem(["one/end", other], known, ends) == "contained_tool"


@pytest.mark.parametrize(
    ("item", "found"),
    [
        ("item_1", "item_1"),
        ("x" * 128, "x" * 128),
        ("x" * 129, None),
        ("a b", None),
        ("item_1\n", None),
        ("", None),
        (1, None),
        ({"doc": "item_1"}, None),
        (["item_1"], None),
    ],
)
def test_an_item_is_one_opaque_id(item: object, found: str | None) -> None:
    """A field's name could carry text, so an item has no field."""
    assert item_id(item) == found


async def test_an_item_that_is_no_id_is_kept_nowhere(db_session: AsyncSession) -> None:
    """Refused before a row or a label holds any of them."""
    # Without what an owner must approve first.
    do = {k: v for k, v in STEP.items() if k not in ("untrusted_waiver", "writes")}
    each = {"kind": "for_each", "items": "${{ inputs.things }}", "do": do, "next": "f"}
    inputs = {"type": "object", "properties": {"things": {"type": "array"}}}
    world = await make_world(
        db_session, {"a": each, "f": {"kind": "finish"}}, "a", spec_fields={"inputs": inputs}
    )
    for things, kept in ((["item_1", "item_2"], 2), (["item_1", "the mail text"], 0)):
        run = await world.run(inputs={"things": things})
        items = await world.items(run.id)
        assert len(items) == kept, things
        async with world.sm() as db:
            events = [e.data for e in await list_events(db, run.id)]
        assert ("This step takes only an id" in str(events)) is (kept == 0)
        assert "the mail text" not in str(events)


def test_a_closed_step_holds_one_servers_tools_or_daimons_own() -> None:
    """Terms are issued for what it holds, and for a list of both there are none."""
    ids: Any = dict.fromkeys(("run_id", "step_id", "execution_id"), uuid.uuid4())
    node = AgentNode.model_validate(STEP)
    terms = for_step(node, {RECORD, "records/other"}, **ids)
    assert terms is not None and terms.tools == {RECORD}
    with pytest.raises(ValueError, match="tools its profile allows"):
        for_step(node, **ids)
    for tools in (
        [READ, "daimon-mcp/lead_intake_decide"], [READ, "other/record_result"], ["x"], ["/"],
        ["records/"], ["/read_item"],
    ):  # fmt: skip
        mixed = AgentNode.model_validate(STEP | {"tools": tools, "writes": None})
        assert held_tools(mixed, tools) == frozenset()
        with pytest.raises(ValueError, match="tools its profile allows"):
            for_step(mixed, tools, **ids)
    lookup = AgentNode.model_validate(STEP | {"contained": {"profile": "lookup"}})
    assert held_tools(lookup, lookup.tools or ()) == frozenset()


async def test_its_session_calls_no_tool_by_the_servers_own_name() -> None:
    attempt = uuid.uuid4()

    async def base(call: ToolCall) -> Any:
        raise AssertionError("a contained step's own rule decides")

    made = step_decider(
        AgentNode.model_validate(STEP), attempt_id=attempt, policy=OPEN_TOOL_SAFETY,
        writes="refuse", propose=None,
    )  # fmt: skip
    decide = made(SimpleNamespace(decide=base)).decide  # type: ignore[arg-type]
    for name in ("read_item", "record_result"):
        call = ToolCall(
            tool_use_id="1", server_name="records", tool_name=name, input={"step": str(attempt)}
        )
        assert not (await decide(call)).allow
