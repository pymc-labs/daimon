"""What a contained step is given when it starts, and what its calls may then do: one answer, of the
connections gate, whatever changed since the workflow was published."""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from typing import Any, Literal
from unittest.mock import AsyncMock, Mock

import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.config import DoorServer, McpIdentitySettings
from daimon.core.connections import declared
from daimon.core.connections.agent_safety import step_verdict
from daimon.core.connections.calls import ByAgent, CallDeps, call, step_let_through
from daimon.core.connections.deps import build
from daimon.core.connections.model import Offered, Reach, Refused
from daimon.core.execution_grant import lane_grant
from daimon.core.stores import agent_tool_rules, connection_moves, connections, workflow_runs
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.connections import ConnectionRow
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.workflows import runs, service
from daimon.core.workflows.agent_step import AgentStepExecutor, running_step_limits
from daimon.core.workflows.connected import step_server, turn_of_run
from daimon.core.workflows.place import StepPlace
from daimon.core.workflows.service import Env
from daimon.core.workflows.tool_declarations import LEGACY_STEPS
from daimon.testing.workflows import NOW, World, make_world
from pydantic import JsonValue
from sqlalchemy import event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from ..connections.support import named_space
from . import test_data_tools as data
from .test_agent_step import Lane, idle
from .test_signed_step import STEP, STEP_TOOLS

GONE = (
    "This step may no longer use its server here, or one of the tools it lists, so it did not start."
    " Check the connection and its agent's tool rules, then publish the workflow again."
)
UNREAD = "Daimon could not check this step's server, so it did not start. Try again."


def _server(name: str, workspace: str = "discord:400") -> DoorServer:
    return DoorServer.model_validate({
        "name": name, "url": f"https://{name}.example/mcp", "issuer": "example", "audience": name,
        "workspaces": [workspace], "channel_scoped": False,
        "door": {"tools": [["get_item", "read"]], "step_tools": STEP_TOOLS},
    })  # fmt: skip


@dataclass
class Opened:
    """One server of a company, as the sender reaches it: it says what it was asked to do."""

    name: str
    asked: list[str]
    instructions: None = None

    async def list_tools(self) -> list[dict[str, JsonValue]]:
        raise AssertionError("a contained step's list is the declaration's")

    async def call_tool_result(
        self, name: str, arguments: Mapping[str, JsonValue]
    ) -> dict[str, JsonValue]:
        self.asked.append(f"{self.name}/{name}")
        return {"content": [], "isError": False}


@dataclass
class Scene:
    """A workspace with the signed servers `records` and `alpha`, which the publisher reaches, and
    a workflow whose agent is `reader`."""

    world: World
    env: Env
    asked: list[str] = field(default_factory=list[str])
    #: A statement that the database refuses matches it.
    down: str = ""
    #: How often the last start looked its agent's connections up.
    looked_up: int = 0

    def open(self, server: DoorServer, *_: object, **__: object) -> Opened:
        return Opened(server.name, self.asked)

    def deps(self) -> CallDeps:
        made = build(
            sessions=self.world.sm, client=AsyncMock(), fernet=None, settings=self.env.settings
        )  # fmt: skip
        return replace(made, upstream=replace(made.upstream, sender=self))

    def declares(self, **workspaces: str) -> None:
        """Which workspace this process's settings name for each server."""
        names = ("records", "alpha")
        servers = [_server(n, workspaces.get(n, "discord:400")).model_dump() for n in names]
        identity = McpIdentitySettings.model_validate({"servers": servers})
        self.env = replace(
            self.env, settings=self.env.settings.model_copy(update={"mcp_identity": identity})
        )

    async def refreshed(self) -> None:
        """Every process has this one's settings now."""
        await declared.refresh(self.world.sm, self.env.settings.mcp_identity)

    def operator(self, **policy: Any) -> None:
        safety = ToolSafetyPolicy(**policy)
        self.env = replace(
            self.env, settings=self.env.settings.model_copy(update={"tool_safety": safety})
        )

    async def sql(self, query: str, **values: object) -> None:
        async with self.world.sm.begin() as session:
            await session.execute(text(query), values)

    async def connection(self, key: str) -> ConnectionRow:
        async with self.world.sm() as session:
            rows = await connections.list_connections(session, tenant_id=self.world.tenant_id)
        return next(row for row in rows if key in (row.key, row.signed_server))

    async def level(self, tool: str, level: connections.Level) -> None:
        conn = await self.connection("records")
        async with self.world.sm.begin() as session:
            await connections.note_tools(
                session, tenant_id=conn.tenant_id, connection_id=conn.id,
                listed=[connections.ToolNote(tool, "change", {"name": tool})],
            )  # fmt: skip
            await connections.set_level(
                session, tenant_id=conn.tenant_id, connection_id=conn.id, name=tool, level=level
            )

    async def called(self, agent: str, name: str, key: str) -> None:
        """The agent knew the connection under that name before it was one."""
        conn = await self.connection(key)
        async with self.world.sm.begin() as session:
            await connection_moves.save(session, connection_moves.MoveRow(
                tenant_id=self.world.tenant_id, agent_id=f"agent_{agent}", name=name,
                agent_name=agent, url=conn.url, entry=None, safety={}, connection_id=conn.id,
                own_connection_id=None, moved_at=data.NOW,
            ))  # fmt: skip

    async def rule(self, tool: str, rule: Any, agent: str = "reader") -> None:
        conn = await self.connection("records")
        async with self.world.sm.begin() as session:
            await agent_tool_rules.set_rule(
                session, tenant_id=self.world.tenant_id, agent_id=f"agent_{agent}",
                agent_name=agent, tool_key=f"records/{tool}", server_url=conn.url, rule=rule,
                scope="chat_and_routines" if rule == "allow" else "chat",
                set_by="U1", actor=Subject(platform_user_id="U1", is_admin=True),
            )  # fmt: skip

    async def nobody_reaches(self, key: str) -> None:
        await self.sql("UPDATE connections SET added_by = NULL WHERE key = :key", key=key)

    async def ordinary(self, key: str) -> None:
        await self.sql(
            "UPDATE connections SET signed_server = NULL, sign_in = 'none', kept_to_spaces = false,"
            " answers_per_person = false WHERE key = :key",
            key=key,
        )

    @contextmanager
    def busy(self) -> Iterator[None]:
        """The database refuses each statement that `down` matches, whoever sends it."""

        def refuse(_conn: Any, _cursor: Any, statement: str, *_: object) -> None:
            if self.down and re.search(self.down, statement):
                raise OperationalError(statement, None, Exception("busy"))

        connection = self.world.sm.kw["bind"].sync_connection
        for of in (connection, connection.engine):
            event.listen(of, "before_cursor_execute", refuse)
        try:
            yield
        finally:
            for of in (connection, connection.engine):
                event.remove(of, "before_cursor_execute", refuse)

    async def execute(
        self, run: uuid.UUID, claimed: runs.Claimed, lane: Lane, now: datetime = data.NOW,
        *, agent: str = "reader",
    ) -> workflow_runs.StepRow:  # fmt: skip
        """Start the claimed step with the real executor; the item as that left it. Admission
        gives it `agent`, and the name would mean another one by now."""
        world, settings = self.world, self.env.settings
        lane.place = StepPlace(agent_id=f"agent_{agent}")
        targets = AsyncMock(return_value=("agent_later", "env"))
        start = AgentStepExecutor(
            world.sm, settings, lane, targets=targets, connections=self.deps(), clock=lambda: now
        )
        await runs.execute(world.sm, settings, {"agent": start}, claimed, clock=lambda: now)
        self.looked_up = targets.await_count
        return (await world.items(run))["a[0]"]


Change = Callable[[Scene], Awaitable[None]]


async def _scene(db: AsyncSession) -> Scene:
    world, env = await data._world(  # pyright: ignore[reportPrivateUsage]
        db, {"kind": "agent", "agent": "reader", "instructions": "x"}
    )
    scene = Scene(world, env)
    scene.declares()
    await scene.refreshed()
    await scene.sql("UPDATE connections SET added_by = :me", me=env.who.account_id)
    return scene


async def _start(scene: Scene, name: str, **step: Any) -> tuple[uuid.UUID, runs.Claimed]:
    """Publish a closed step that lists `name`'s tools, with every change allowed, and claim its
    first item."""
    read, record = f"{name}/read_item", f"{name}/record_result"
    do = STEP | {"at": None, "tools": [read, record], "writes": "allow"} | step
    each: dict[str, Any] = {
        "kind": "for_each", "items": "${{ ['item_1'] }}",
        "do": {k: v for k, v in do.items() if v is not None}, "next": "f",
    }  # fmt: skip
    env, world = scene.env, scene.world
    draft = await service.get_draft(env, world.workflow_id)
    spec = draft.spec | {"nodes": draft.spec["nodes"] | {"a": each}}
    assert (await service.validate(env, world.workflow_id, spec)).errors == []
    await service.save_draft(env, world.workflow_id, base_revision=draft.revision, spec=spec)
    await service.publish(env, world.workflow_id, "")
    run = uuid.UUID((await service.start(env, world.workflow_id, {})).id)
    return run, await world.claim(run, "a[0]", data.NOW)


async def _caller(scene: Scene, run: uuid.UUID) -> ByAgent:
    """The running step as Daimon's server decides its calls."""
    world = scene.world
    grant = lane_grant(run, (await world.items(run))["a[0]"].lane or "")
    limits = await running_step_limits(
        world.sm, scene.env.settings, tenant_id=world.tenant_id, run_id=run, execution_id=grant
    )
    assert limits is not None
    async with world.sm() as session:
        turn = await turn_of_run(session, limits.work, "agent_reader")
    return ByAgent(turn, step_verdict(world.sm, limits.policy, turn, limits.approved))


async def _calls(scene: Scene, caller: ByAgent, where: Reach | Refused | str) -> dict[str, object]:
    """What a call of each tool that the step lists gets, at the connection or by its name."""
    if isinstance(where, Refused):
        return dict.fromkeys(STEP_TOOLS, where)
    deps = scene.deps()
    return {tool: await call(deps, caller, where, tool, {}, via="use_tool") for tool in STEP_TOOLS}


async def _as_published(_: Scene) -> None: ...


async def _numbered(scene: Scene) -> None:
    await scene.called("reader", "records", "alpha")


async def _numbered_denied(scene: Scene) -> None:
    scene.operator(denied=("records-2/record_result",))


async def _declared_name_denied(scene: Scene) -> None:
    scene.operator(denied=("records/record_result",))


async def _pinned(scene: Scene) -> None:
    scene.operator(effects={"records/read_item": "write"})


async def _pinned_and_allowed(scene: Scene) -> None:
    scene.operator(effects={"records/read_item": "write"}, agent_rules=True)
    await scene.rule("read_item", "allow")


async def _key_of_its_own(scene: Scene) -> None:
    """Its connection's key is not the name that the operator declares it by."""
    await scene.sql("UPDATE connections SET key = 'desk' WHERE key = 'records'")


async def _reaches_one(scene: Scene) -> None:
    await _numbered(scene)
    await scene.nobody_reaches("alpha")


async def _others_name(scene: Scene) -> None:
    await scene.called("writer", "records", "alpha")


async def _not_reached(scene: Scene) -> None:
    await scene.nobody_reaches("records")


async def _paused(scene: Scene) -> None:
    conn = await scene.connection("records")
    async with scene.world.sm.begin() as session:
        await connections.set_paused(
            session, tenant_id=conn.tenant_id, connection_id=conn.id, paused=True, by=None
        )


async def _moved_away(scene: Scene) -> None:
    scene.declares(records="discord:999")
    await scene.refreshed()


async def _deploying(scene: Scene) -> None:
    scene.declares(records="discord:999")


async def _setting_up(scene: Scene) -> None:
    await scene.sql("UPDATE connections SET answers_per_person = NOT answers_per_person")


async def _ordinary_took_it(scene: Scene) -> None:
    await scene.ordinary("alpha")
    await _numbered(scene)


async def _moving_took_it(scene: Scene) -> None:
    await _numbered(scene)
    scene.declares(alpha="discord:999")


async def _moved_had_it(scene: Scene) -> None:
    await _moving_took_it(scene)
    await scene.refreshed()


async def _busy(scene: Scene) -> None:
    scene.down = "connection_shares"


async def _rules_unread(scene: Scene) -> None:
    scene.down = "agent_tool_rules"


async def _names_unread(scene: Scene) -> None:
    scene.down = r"connection_moves\.connection_id = "


def _rule(tool: str, rule: str) -> Change:
    return lambda scene: scene.rule(tool, rule)


def _level(tool: str, level: Any) -> Change:
    return lambda scene: scene.level(tool, level)


READS, ENDS = "read_item", "record_result"
BOTH = [READS, ENDS]
#: The name the step has for `records`, what was so before publishing, what changed after it, the
#: tools that a call runs then, and what becomes of the step: it gets both or none. A right that
#: went ends it, what may come back by itself does not.
SITUATIONS: dict[
    str, tuple[str, Change, Change, list[str], Literal["starts", "ends", "waits"]]
] = {
    "as published": ("records", _as_published, _as_published, BOTH, "starts"),
    "a numbered name": ("records-2", _numbered, _as_published, BOTH, "starts"),
    "its numbered name is denied": ("records-2", _numbered, _numbered_denied, [READS], "ends"),
    "its key is denied": ("records-2", _numbered, _declared_name_denied, [READS], "ends"),
    "a key of its own": ("desk", _key_of_its_own, _as_published, BOTH, "starts"),
    "denied by its declared name": ("desk", _key_of_its_own, _declared_name_denied, [READS], "ends"),
    "a read pinned by its declared name": ("desk", _key_of_its_own, _pinned, [ENDS], "ends"),
    "one of two with the name is reached": ("records", _reaches_one, _as_published, BOTH, "starts"),
    "another agent has the name": ("records", _others_name, _as_published, BOTH, "starts"),
    "nobody reaches it now": ("records", _as_published, _not_reached, [], "ends"),
    "paused": ("records", _as_published, _paused, [], "ends"),
    "moved away": ("records", _as_published, _moved_away, [], "ends"),
    "an ordinary one took the name": ("records", _as_published, _ordinary_took_it, [], "ends"),
    "one that moved away had the name": ("records", _as_published, _moved_had_it, BOTH, "starts"),
    "the read became a change": ("records", _as_published, _pinned, [ENDS], "ends"),
    "one that the agent may always use": ("records", _as_published, _pinned_and_allowed, [ENDS], "ends"),
    "the same by its declared name": ("desk", _key_of_its_own, _pinned_and_allowed, [ENDS], "ends"),
    "the read is denied": ("records", _as_published, _rule("read_item", "deny"), [ENDS], "ends"),
    "the read asks": ("records", _as_published, _rule("read_item", "ask"), [ENDS], "ends"),
    "the change is denied": ("records", _as_published, _rule("record_result", "deny"), [READS], "ends"),
    "the change asks": ("records", _as_published, _rule("record_result", "ask"), BOTH, "starts"),
    "the change has full access": ("records", _as_published, _level("record_result", "full"), BOTH, "starts"),
    "the change asks first": ("records", _as_published, _level("record_result", "ask"), [READS], "ends"),
    "the read has no access": ("records", _as_published, _level("read_item", "none"), [ENDS], "ends"),
    "a deploy": ("records", _as_published, _deploying, [], "waits"),
    "a deploy, by another's name": ("records", _as_published, _moving_took_it, [], "waits"),
    "being set up": ("records", _as_published, _setting_up, [], "waits"),
    "a busy database": ("records", _as_published, _busy, [], "waits"),
    "its rules are unread": ("records", _as_published, _rules_unread, [], "waits"),
    "its names are unread": ("records", _as_published, _names_unread, [], "waits"),
}  # fmt: skip


@pytest.mark.parametrize("situation", SITUATIONS)
async def test_a_step_starts_with_what_its_calls_may_do(
    db_session: AsyncSession, situation: str
) -> None:
    """The step starts only with all it lists, and then its session's terms, its tools and its brief
    name exactly the tools that a call runs, on the one server that it means. Else no model runs."""
    name, before, after, runs_now, becomes = SITUATIONS[situation]
    scene = await _scene(db_session)
    await before(scene)
    run, claimed = await _start(scene, name)
    await after(scene)
    lane = Lane(scene.world, [idle, idle])
    with scene.busy():
        caller = await _caller(scene, run)
        reach = await step_server(scene.deps(), caller)
        answers = [await _calls(scene, caller, where) for where in (reach, name)]
        for answer in answers:
            assert [tool for tool, said in answer.items() if isinstance(said, dict)] == runs_now
        sent = [f"records/{tool}" for tool in runs_now]
        assert scene.asked == [*sent, *sent], "and no other server was dialled"
        item = await scene.execute(run, claimed, lane)
    if becomes == "starts":
        turn = lane.steps[0]
        assert turn.session_terms is not None
        assert turn.session_terms.tools == {f"{name}/read_item", f"{name}/record_result"}
        assert turn.tools.tool_allowlist is not None
        assert {
            f"{t.server}/{t.tool}" for t in turn.tools.tool_allowlist
        } == turn.session_terms.tools
        assert lane.messages[0].startswith("<workflow_step "), "no line on connections before it"
        assert scene.looked_up == 0, "admission said which agent, and that line is not looked for"
        assert "only these tools: read_item, record_result. This step" in lane.messages[0]
        assert "one of these finishes it: record_result.\n" in lane.messages[0]
        return
    assert lane.sessions == [] and lane.messages == [], "no model runs"
    refused = [answer for answer in answers[0].values() if isinstance(answer, Refused)]
    assert any(answer.again for answer in refused) is (becomes == "waits")
    if becomes == "ends":
        assert (item.status, item.error_message) == ("failed", GONE)
        return
    assert (item.status, item.error_message) == ("ready", UNREAD)
    scene.down = ""
    scene.declares()
    await scene.refreshed()
    later = data.NOW + timedelta(minutes=1)
    await scene.execute(run, await scene.world.claim(run, "a[0]", later), lane, later)
    assert len(lane.messages) == 1, "the next attempt starts"


@pytest.mark.parametrize(
    ("of", "busy"), [("its place", True), ("its person", True), ("its person", False)]
)
async def test_a_step_waits_until_it_is_known_who_reads_it(
    db_session: AsyncSession, of: str, busy: bool
) -> None:
    """The room that it works in, or the Spaces of the person it runs as, could not be read, at the
    first look or only at the second. What was read and shuts the server ends the step."""
    scene = await _scene(db_session)
    run, claimed = await _start(scene, "records", **({"at": "111"} if of == "its place" else {}))
    caller = await _caller(scene, run)
    alone = replace(caller.turn.place, kind="dm", room_id=None)
    found = ByAgent(replace(caller.turn, place=alone), caller.verdict)
    reach = await step_server(scene.deps(), found)
    assert isinstance(reach, Reach)
    if of == "its person":
        await named_space(scene.world.sm, scene.world.tenant_id, "north")
        north = {"member_roles": ["710000000000000001"], "mcp_servers": ["records"]}
        policy = TenantAccessPolicy.model_validate({"spaces": {"north": north}})
        async with scene.world.sm.begin() as session:
            await set_access_policy(session, tenant_id=scene.world.tenant_id, policy=policy)
        await scene.nobody_reaches("records")
    scene.down = "statement_timeout" if busy else ""
    lane = Lane(scene.world, [idle])
    with scene.busy():
        tools, why = await step_let_through(scene.deps(), caller, reach)
        named = await call(scene.deps(), caller, "records", "read_item", {}, via="use_tool")
        item = await scene.execute(run, claimed, lane)
    assert (tools, why is not None and why.again) == ([], busy), "found before, and gone now"
    assert isinstance(named, Refused) and named.again is busy, "by its name too"
    assert (item.status, item.error_message) == (("ready", UNREAD) if busy else ("failed", GONE))
    assert lane.messages == []


@pytest.mark.parametrize(
    ("name", "before", "denied"),
    [
        ("records-2", _numbered, "records-2/record_result"),
        ("records-2", _numbered, "records/record_result"),
        ("desk", _key_of_its_own, "records/record_result"),
    ],
    ids=["its name here", "its key", "its declared name"],
)
async def test_publishing_asks_the_operator_by_every_name_of_a_server(
    db_session: AsyncSession, name: str, before: Change, denied: str
) -> None:
    """By the agent's own name for it, by its key and by its declared name, as a call is judged."""
    scene = await _scene(db_session)
    await before(scene)
    await _start(scene, name)
    scene.operator(denied=(denied,))
    spec = (await service.get_draft(scene.env, scene.world.workflow_id)).spec
    spec["nodes"]["a"]["do"]["instructions"] = "changed"
    found = await service.validate(scene.env, scene.world.workflow_id, spec)
    assert sorted(each.code for each in found.errors) == ["contained_tool", "data_tool"]


@pytest.mark.parametrize("approved", [False, True])
async def test_only_a_change_that_publishing_approved_runs(
    db_session: AsyncSession, approved: bool
) -> None:
    """Full access for everyone and an agent's stored yes approve nothing."""
    scene = await _scene(db_session)
    run, _ = await _start(scene, "records")
    await _level(ENDS, "full")(scene)
    await _rule(ENDS, "allow")(scene)
    turn = (await _caller(scene, run)).turn
    yes = {"records/record_result"} if approved else frozenset[str]()
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    verdict = step_verdict(scene.world.sm, policy, turn, yes)
    reach = await step_server(scene.deps(), ByAgent(turn, verdict))
    assert isinstance(reach, Reach)
    offered = Offered(ENDS, "", {}, "write", "full")
    assert await verdict(reach, offered, {}) == ("alone" if approved else "deny")
    await call(scene.deps(), ByAgent(turn, verdict), reach, ENDS, {}, via="use_tool")
    assert scene.asked == (["records/record_result"] if approved else [])


@pytest.mark.parametrize(("agent", "status"), [("reader", "running"), ("writer", "failed")])
async def test_the_agent_that_admission_gives_is_the_one_asked_about(
    db_session: AsyncSession, agent: str, status: str
) -> None:
    """Its rules decide, whichever agent has the name by now: that one's session is opened."""
    scene = await _scene(db_session)
    run, claimed = await _start(scene, "records")
    await scene.rule("read_item", "deny", agent="writer")
    lane = Lane(scene.world, [idle])
    item = await scene.execute(run, claimed, lane, agent=agent)
    assert (len(lane.messages), item.error_message == GONE) == (
        (1, False) if status == "running" else (0, True)
    )


async def test_a_step_whose_change_became_a_read_does_not_start(db_session: AsyncSession) -> None:
    """A call of each would run, but only a change ends a step."""
    scene = await _scene(db_session)
    run, claimed = await _start(scene, "records")
    entry = _server("records").model_dump()
    entry["door"]["step_tools"]["record_result"]["kind"] = "read"
    identity = McpIdentitySettings.model_validate({"servers": [entry]})
    settings = scene.env.settings.model_copy(update={"mcp_identity": identity})
    scene.env = replace(scene.env, settings=settings)
    lane = Lane(scene.world, [idle])
    item = await scene.execute(run, claimed, lane)
    assert (item.status, item.error_message, lane.messages) == ("failed", GONE, [])


async def test_a_process_that_reaches_no_connection_starts_no_such_step(
    db_session: AsyncSession,
) -> None:
    scene = await _scene(db_session)
    run, claimed = await _start(scene, "records")
    lane = Lane(scene.world, [idle])
    agent = AgentStepExecutor(scene.world.sm, scene.env.settings, lane, clock=lambda: data.NOW)
    await runs.execute(
        scene.world.sm, scene.env.settings, {"agent": agent}, claimed, clock=lambda: data.NOW
    )
    item = (await scene.world.items(run))["a[0]"]
    assert (item.status, item.error_message, lane.messages) == ("failed", GONE, [])


@pytest.mark.parametrize("kind", ["ordinary", "on Daimon's own tools"])
async def test_no_other_step_asks_the_gate_as_it_starts(
    db_session: AsyncSession, kind: str
) -> None:
    """Every read of the gate goes through its own sessions, which fail here."""
    step: dict[str, Any] = {"kind": "agent", "instructions": "x"}
    if kind != "ordinary":
        step |= {
            "contained": {"profile": "closed"}, "session": "fresh", "untrusted_waiver": "Alone.",
            "tools": sorted(LEGACY_STEPS[0].tools),
        }  # fmt: skip
    each = {"kind": "for_each", "items": "${{ ['item_1'] }}", "do": step, "next": "f"}
    world = await make_world(db_session, {"a": each, "f": {"kind": "finish"}}, "a")
    run = await world.run()

    def sessions() -> Any:
        raise AssertionError("the gate was asked")

    lane, gate = Lane(world, [idle, idle]), Mock()
    gate.upstream.sessions = sessions
    agent = AgentStepExecutor(world.sm, world.settings, lane, connections=gate, clock=lambda: NOW)
    claimed = await world.claim(run.id, "a[0]")
    await runs.execute(world.sm, world.settings, {"agent": agent}, claimed, clock=lambda: NOW)
    assert lane.messages[0].startswith("<workflow_step ")
