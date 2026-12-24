"""A workflow's agent step in a Discord room reads the company data server, and changes only
what its `writes_to` allows, through the lane turn, the relay and the receiver."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import jwt
import pytest
from daimon.adapters.scheduler.workflows import HeadlessLaneTurn, WorkflowEngine, run_once
from daimon.core.authz import Subject
from daimon.core.caller_proof import REFUSE_STEP_WRITE
from daimon.core.door_decision import ReadRefused, decide_read
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import declared_policy
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.sessions import create_session
from daimon.core.stores import agent_tool_rules, workflow_publish_requests, workflow_runs, workflows
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import engine, runs
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import parse_spec
from daimon.core.workflows.taint import catalog_of
from daimon.core.workflows.validate import grant_pins, validate_spec
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma_sessions import session_turn_sse
from daimon_door import ObserverCaller, UnattendedCaller, read_document
from pydantic import SecretStr

from packages.core.tests.test_door_room import MEMBER, NONVIEWER, VR, Overwrite, _channel

from .test_room_routine_reads import _credential, _finished, _routine, _tick
from .test_signed_read import (
    AGENT,
    ASKER,
    GENERAL,
    TEAM,
    THREAD,
    World,
    _set_spaces,
    make_agent_message,
    make_end_turn,
    make_mcp_tool_use,
    make_requires_action,
    make_status_idle,
    relay,
)
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world

_WRITE = "tools/move_item"
_SCOPE = {"tool": _WRITE, "where": {"board": {"in": ["plan"]}}, "free": ["title"]}
_ARGS = {"board": "plan", "title": "Ship it"}
_SPACE = {"member": {"member_roles": [TEAM], "rooms": [GENERAL], "mcp_servers": ["tools"]}}


@dataclass
class Flow:
    """One published workflow whose step `a` calls the data server while its turn runs."""

    world: World
    id: UUID
    engine: WorkflowEngine
    run_id: UUID | None = None

    async def start(self, **kw: Any) -> None:
        run = await runs.start_run(
            self.world.sessions,
            self.world.deps.settings,
            tenant_id=self.world.room.tenant_id,
            start=runs.Start(
                self.id,
                run_as_account_id=self.world.admission.account_id,
                triggered_by={"kind": "person"},
                **kw,
            ),
            now=datetime.now(UTC),
        )
        assert not isinstance(run, Refusal), f"the run starts: {run}"
        self.run_id = run.id
        await run_once(self.engine)

    async def call(
        self,
        tool: str = "read",
        arguments: dict[str, Any] | None = None,
        *,
        reply: Any = None,
    ) -> tuple[bool, str]:
        """The step's session calls `tool` through the relay: whether the data server got it,
        and the text that came back."""
        world = self.world
        before = len(self.sent)
        reply = reply or relay._json_reply(relay.RESULT)
        world.wire.replies.append(reply)
        assert world.shared_auth is not None, "the step's session mounts the data server"
        status, body = await world.at_relay(
            relay.CALL | {"params": {"name": tool, "arguments": arguments or {}}},
            token=world.shared_auth["token"],
        )
        if reply in world.wire.replies:
            world.wire.replies.remove(reply)
        if status != 200:
            return len(self.sent) > before, str(status)
        return len(self.sent) > before, json.loads(body)["result"]["content"][0]["text"]

    @property
    def sent(self) -> list[tuple[str, Any]]:
        """Each call the data server got, and who it was signed as."""
        return [
            (
                envelope["params"]["name"],
                read_document(envelope["params"]["_meta"]["daimon/audience"]).caller,
            )
            for envelope, _, _ in self.world.wire.calls
            if envelope["method"] == "tools/call"
        ]


def _step(**fields: Any) -> dict[str, Any]:
    return {
        "kind": "agent",
        "agent": "reader",
        "instructions": "Look at the data",
        "at": GENERAL,
        "next": "end",
    } | fields


async def _flow(
    world: World, *, agent_tools: bool = True, nodes: dict[str, Any] | None = None, **step: Any
) -> Flow:
    world.monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)
    await world.start(
        management=True,
        dm=True,
        reads=("read",),
        writes=("move_item", "other_item"),
        needs_a_person=("pay",),
    )
    settings = world.deps.settings
    settings.anthropic.api_key = SecretStr("sk-test")
    settings.features["workflows"] = "on"
    world.catalogue = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 9,
            "result": {
                "tools": [
                    {"name": name, "inputSchema": {"type": "object"}}
                    for name in ("read", "move_item", "other_item", "pay")
                ]
            },
        }
    ).encode()
    await _set_spaces(world.room, _SPACE)
    tenant_id, owner = world.room.tenant_id, world.admission.account_id
    spec = {
        "schema": "daimon.workflow/v1",
        "name": "Weekly",
        "start": "a",
        "nodes": nodes or {"a": _step(**step), "end": {"kind": "finish"}},
    }
    known = ("read", "move_item", "other_item", "pay") if agent_tools else ()
    tools = {"reader": [f"tools/{name}" for name in known]}
    async with world.sessions.begin() as db:
        tenant = await get_tenant(db, tenant_id)
        assert tenant is not None, "the room's workspace exists"
        await make_tenant_config(db, tenant=tenant, agent_name="reader", environment_name="default")
        await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("100"))
        await insert_memory_store(
            db,
            tenant_id=tenant_id,
            agent_id=derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
            memory_store_id="memstore_shared",
        )
        flow = await workflows.create_workflow(
            db,
            tenant_id=tenant_id,
            owner_account_id=owner,
            name="Weekly",
            spec=spec,
            home_channel_id=None,
        )
        await workflows.publish_version(
            db,
            tenant_id=tenant_id,
            workflow_id=flow.id,
            spec=spec,
            spec_hash="h",
            source="web",
            published_by=owner,
            agent_tools=tools,
        )
        parsed = parse_spec(spec)
        needed = validate_spec(parsed, catalog_of(declared_policy(settings), tools)).grants
        await workflow_publish_requests.add_grants(
            db,
            tenant_id=tenant_id,
            workflow_id=flow.id,
            version=1,
            grants=[
                {"kind": g.kind, "node_id": g.node, "pins": grant_pins(parsed, g.node, g.pin)}
                for g in needed
            ],
            approved_by=owner,
            now=datetime.now(UTC),
        )
    turn = HeadlessLaneTurn(
        world.deps.anthropic,
        world.sessions,
        settings,
        DeploymentDefault(),
        new_resolver_cache(),
        world.deps.membership_resolver,
    )
    executor = AgentStepExecutor(world.sessions, settings, turn)
    return Flow(
        world, flow.id, WorkflowEngine(world.sessions, settings, {"agent": executor}, owner="w1")
    )


def _script(
    world: World,
    call: Callable[[], Awaitable[object]],
    *,
    tool: str = "read",
    turns: int = 1,
    **arguments: Any,
) -> None:
    """The step's agent asks for one tool; once its own rules allow it, `call` runs."""

    async def script(*args: Any, **kwargs: Any) -> Any:
        session = await create_session(*args, **kwargs)
        world.transport.state.stream_scripts[session.id] = [
            session_turn_sse(
                make_mcp_tool_use(
                    event_id=f"ask{n}", name=tool, mcp_server_name="tools", input=arguments
                ),
                make_status_idle(
                    event_id=f"pause{n}", stop_reason=make_requires_action(event_ids=[f"ask{n}"])
                ),
                make_agent_message(event_id=f"answer{n}", text="Done."),
                make_status_idle(event_id=f"end{n}", stop_reason=make_end_turn()),
            )
            for n in range(turns)
        ]
        return session

    world.monkeypatch.setattr("daimon.core.headless_runner.create_session", script)
    world.own_connector_call = True
    world.while_running = call


def _listed(world: World) -> list[str]:
    return [t["name"] for t in json.loads(world.discovered[3][2])["result"]["tools"]]


_OK = (True, "28")
_NO_WRITE = (False, REFUSE_STEP_WRITE)
_RUN = UnattendedCaller("run", None)


@pytest.mark.parametrize("at", [GENERAL, THREAD], ids=["channel", "thread"])
async def test_live_step_reads_and_makes_only_its_scoped_write(world: World, at: str) -> None:
    flow = await _flow(world, at=at, writes_to=[_SCOPE])
    got: dict[str, tuple[bool, str]] = {}

    async def calls() -> None:
        got["read"] = await flow.call()
        got["scoped"] = await flow.call("move_item", _ARGS)
        got["value"] = await flow.call("move_item", _ARGS | {"board": "other"})
        got["extra"] = await flow.call("move_item", _ARGS | {"owner": "someone"})
        got["unscoped tool"] = await flow.call("other_item", _ARGS)
        got["person"] = await flow.call("pay", _ARGS)

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert _listed(world) == ["read", "move_item"], "only the write it is scoped to is listed"
    assert got["read"] == got["scoped"] == _OK, f"a read and the scoped write answer: {got}"
    assert got["value"] == got["extra"] == _NO_WRITE, f"arguments outside the scope: {got}"
    assert not got["unscoped tool"][0] and not got["person"][0], f"tools it never named: {got}"
    assert flow.sent == [("read", _RUN), ("move_item", _RUN)], "both are signed as the run"
    assert not world.wire.failures, "the data server accepts both signatures"


@pytest.mark.parametrize("case", ["no scope", "allow", "allow this tool", "test run"])
async def test_step_without_a_live_scope_only_reads(world: World, case: str) -> None:
    step = {
        "no scope": {},
        "allow": {"writes": "allow"},
        "allow this tool": {"writes": {_WRITE: "allow"}},
        "test run": {"writes_to": [_SCOPE]},
    }[case]
    flow = await _flow(world, **step)
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.extend([await flow.call(), await flow.call("move_item", _ARGS)])

    _script(world, calls)
    await flow.start(mode="test" if case == "test run" else "live")

    who = ObserverCaller("run", None) if case == "test run" else _RUN
    assert _listed(world) == ["read"], "no write is listed"
    assert got == [_OK, _NO_WRITE], f"it reads and never writes: {got}"
    assert flow.sent == [("read", who)], "the read is signed as this kind of run"


async def test_the_sessions_own_rules_refuse_a_write_its_step_only_allows(world: World) -> None:
    flow = await _flow(world, writes="allow", writes_to=[_SCOPE])
    outside = _ARGS | {"board": "other"}
    _script(world, flow.call, tool="move_item", **outside)
    await flow.start()

    assert world.read_confirmation("ask0")["result"] == "deny", "it stops before the relay too"
    assert flow.sent == [], "nothing was sent"


async def _step_ends(flow: Flow) -> None:
    async with flow.world.sessions() as db:
        (step,) = [
            s for s in await workflow_runs.list_steps(db, flow.run_id) if s.status == "running"
        ]
    assert await runs.settle(
        flow.world.sessions,
        flow.world.deps.settings,
        step_id=step.id,
        generation=step.generation,
        outcome=engine.Succeeded(),
        now=datetime.now(UTC),
    ), "the step settles"


async def _edited(flow: Flow) -> None:
    world = flow.world
    async with world.sessions.begin() as db:
        live = await workflows.get_version(
            db, tenant_id=world.room.tenant_id, workflow_id=flow.id, number=1
        )
        assert live is not None, "version 1 is live"
        await workflows.publish_version(
            db,
            tenant_id=world.room.tenant_id,
            workflow_id=flow.id,
            spec=live.spec,
            spec_hash="h2",
            source="web",
            published_by=world.admission.account_id,
            agent_tools=live.agent_tools,
        )


async def _deleted(flow: Flow) -> None:
    async with flow.world.sessions.begin() as db:
        await workflows.delete_workflow(
            db, tenant_id=flow.world.room.tenant_id, workflow_id=flow.id
        )


async def _change_room(flow: Flow, raw: Any) -> None:
    flow.world.discord.load(raw)
    await mark_material_change(flow.world.sessions, flow.world.room.tenant_id)


async def _left_space(flow: Flow) -> None:
    raw = flow.world.room.raw
    members = (replace(m, role_ids=()) if m.id == ASKER else m for m in raw.members)
    await _change_room(flow, replace(raw, members=tuple(members)))


async def _guest_reads_room(flow: Flow) -> None:
    raw = flow.world.room.raw
    room = next(c for c in raw.channels if c.id == GENERAL)
    guest = Overwrite(MEMBER, NONVIEWER, VR, 0)
    await _change_room(flow, _channel(raw, GENERAL, overwrites=(*room.overwrites, guest)))


async def _cannot_read_room(flow: Flow) -> None:
    raw = flow.world.room.raw
    room = next(c for c in raw.channels if c.id == GENERAL)
    hidden = Overwrite(MEMBER, ASKER, 0, VR)
    await _change_room(flow, _channel(raw, GENERAL, overwrites=(*room.overwrites, hidden)))


async def _operator_denies(flow: Flow) -> None:
    settings = flow.world.deps.settings
    settings.tool_safety = settings.tool_safety.model_copy(update={"denied": ("tools",)})


async def _agent_asks(flow: Flow) -> None:
    world = flow.world
    settings = world.deps.settings
    settings.tool_safety = settings.tool_safety.model_copy(update={"agent_rules": True})
    (registration,) = eligible_door_registrations(world.settings)
    async with world.sessions.begin() as db:
        for tool in ("read", "move_item"):
            await agent_tool_rules.set_rule(
                db,
                tenant_id=world.room.tenant_id,
                agent_id=AGENT,
                agent_name="reader",
                tool_key=f"tools/{tool}",
                server_url=registration.local_url,
                rule="ask",
                set_by=ASKER,
                actor=Subject(platform_user_id=ASKER, is_admin=True),
            )


@pytest.mark.parametrize(
    "change",
    [
        _step_ends,
        _edited,
        _deleted,
        _left_space,
        _cannot_read_room,
        _guest_reads_room,
        _operator_denies,
        _agent_asks,
    ],
)
async def test_running_step_loses_the_data_server_at_once(
    world: World, change: Callable[[Flow], Awaitable[None]]
) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.append(await flow.call("move_item", _ARGS))
        await change(flow)
        got.extend([await flow.call(), await flow.call("move_item", _ARGS)])

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got[0] == _OK, f"it wrote before the change: {got}"
    assert not got[1][0] and not got[2][0], f"neither a read nor a write goes out after: {got}"


async def test_steps_that_share_a_session_keep_their_own_scopes(world: World) -> None:
    shared = {"session": "main"}
    flow = await _flow(
        world,
        nodes={
            "a": _step(**shared, next="b"),
            "b": _step(**shared, writes_to=[_SCOPE]),
            "end": {"kind": "finish"},
        },
    )
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.append(await flow.call("move_item", _ARGS))

    _script(world, calls, turns=2)
    await flow.start()
    for _ in range(3):
        await run_once(flow.engine)

    assert len(world.creates) == 1, "both steps ran in one session"
    assert _listed(world) == ["read", "move_item"], "the session lists what any of its steps may do"
    assert got == [_NO_WRITE, _OK], f"each call is held to the step running then: {got}"


async def test_a_lost_answer_says_the_change_may_be_made_and_is_not_sent_again(
    world: World,
) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def drop(request: Any) -> Any:
        request.transport.abort()
        return relay._json_reply(relay.RESULT)

    async def calls() -> None:
        got.append(await flow.call("move_item", _ARGS, reply=drop))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    text = "This change may already have been made. Check before trying again."
    assert got == [(True, text)], f"the lost answer is told plainly: {got}"
    assert flow.sent == [("move_item", _RUN)], "it was sent once"


async def test_an_expired_session_credential_is_refused(world: World) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        assert world.shared_auth is not None, "the step's session mounts the data server"
        claims = jwt.decode(world.shared_auth["token"], options={"verify_signature": False})
        past = int(datetime.now(UTC).timestamp()) - 60
        world.shared_auth["token"] = jwt.encode(
            claims | {"iat": past - 3600, "exp": past}, relay.DISCOVERY_SECRET, algorithm="HS256"
        )
        got.append(await flow.call("move_item", _ARGS))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got == [(False, "401")], "nothing goes out on it"


async def test_a_version_published_without_the_data_server_never_gets_it(world: World) -> None:
    flow = await _flow(world, agent_tools=False)
    await flow.start()
    assert world.creates, "the step still runs"
    assert world.shared_auth is None and not world.wire.calls, "with no data server"


async def test_a_routine_in_the_same_room_reads_but_never_writes(world: World) -> None:
    """The deliberate difference between the two unattended callers of one room: a workflow step
    may make the writes its reviewed `writes_to` names, and a routine has nothing to name them."""
    await _flow(world, writes_to=[_SCOPE])
    routine = await _routine(world, configure=False)
    refused: list[str] = []
    (registration,) = eligible_door_registrations(world.settings)

    async def calls() -> None:
        credential = await _credential(world)
        for tool in ("read", "move_item"):
            try:
                await decide_read(
                    world.sessions,
                    settings=world.settings,
                    discord=world.discord.reader,
                    client=world.deps.anthropic,
                    token=credential,
                    registration=registration,
                    tool_name=tool,
                    arguments=_ARGS,
                )
            except ReadRefused:
                refused.append(tool)

    _script(world, calls)
    await _tick(world)
    await _finished(world, routine)

    assert _listed(world) == ["read"], "a routine's session lists reads only"
    assert refused == ["move_item"], "the read passes and the write is refused"
