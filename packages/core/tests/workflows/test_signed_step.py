"""A contained step on a company data server: what its declaration may say and what publish
refuses."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core.agent_servers import AgentServer
from daimon.core.config import DoorServer, DoorSettings, McpIdentitySettings
from daimon.core.connections.declared import step_listing
from daimon.core.door_registration import registration_digest
from daimon.core.door_selection import CallWhere, tool_fit
from daimon.core.door_write_face import ThreadApproval, render_stored_approval
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.tool_safety import OPEN_TOOL_SAFETY, DeclaredPolicy, ToolCall
from daimon.core.workflows import service
from daimon.core.workflows.agent_step import step_decider
from daimon.core.workflows.catalog import agent_tool_ids
from daimon.core.workflows.signed_step import item_id, tools_problem
from daimon.core.workflows.spec import AgentNode, held_tools, node_hash, parse_spec
from daimon.core.workflows.step_session_terms import for_step
from daimon.core.workflows.taint import Catalog, catalog_of
from daimon.core.workflows.validate import contained_step_problems, validate_spec
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import make_world
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from .. import test_door_write_face as face
from ..factories.write_proofs import proof_values
from ..test_door_selection import REVISE
from . import test_data_tools as data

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
        {"google_mail_read": STEP_TOOLS["read_item"]},
        {"google_calendar_create": STEP_TOOLS["record_result"]},
        {"unlisted_tool": STEP_TOOLS["read_item"]},
        {"call_tool": STEP_TOOLS["read_item"]},
        {"Server instructions": STEP_TOOLS["record_result"]},
    ],
    ids=["an ordinary tool too", "no kind", "a person's yes", "no words", "long words",
         "no object", "long schema", "no name", "a person's own read", "a person's own write",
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


def test_the_list_is_the_declarations_own_words() -> None:
    """Nothing the server says of its tools reaches the step."""
    identity = McpIdentitySettings.model_validate(
        {"servers": [_door(step_tools=STEP_TOOLS).model_dump()]}
    )
    conn: Any = SimpleNamespace(signed_server="records")
    assert step_listing(identity, conn, {"read_item", "get_item"}) == (
        {"name": "read_item", "description": "Reviewed words.", "inputSchema": {"type": "object"},
         "annotations": {"readOnlyHint": True}},
    )  # fmt: skip
    conn.signed_server = "another"
    assert step_listing(identity, conn, {"read_item"}) == ()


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
    policy = DeclaredPolicy(
        data_tools={"records/get_item": "read"}, step_tools={READ: "read", RECORD: "write"}
    )
    held = {"reader": frozenset({"records"})}
    return catalog_of(policy, {"reader": [offered]}, connections=held)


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


def test_a_connection_of_ones_own_keeps_its_tools_under_a_data_servers_name() -> None:
    """The declaration is the operator's, and any workspace may choose the same name."""
    agent = ma_agent(id="agent_reader", name="reader", tenant_id=uuid.uuid4())
    policy = DeclaredPolicy(data_tools={"records/get_item": "read"})
    for signed, offered in ((None, ["records/find"]), ("records", [])):
        conn: Any = SimpleNamespace(signed_server=signed)
        server = AgentServer("records", "https://own.example/mcp", conn, {"find": True}, False)
        assert agent_tool_ids(agent, [server], policy) == offered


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
    terms = for_step(node, **ids)
    assert terms is not None and terms.tools == {READ, RECORD}
    for tools in (
        [READ, "daimon-mcp/lead_intake_decide"], [READ, "other/record_result"], ["x"], ["/"],
        ["records/"], ["/read_item"],
    ):  # fmt: skip
        mixed = AgentNode.model_validate(STEP | {"tools": tools, "writes": None})
        assert held_tools(mixed) == frozenset()
        with pytest.raises(ValueError, match="tools its profile allows"):
            for_step(mixed, **ids)
    lookup = AgentNode.model_validate(STEP | {"contained": {"profile": "lookup"}})
    assert held_tools(lookup) == frozenset()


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
