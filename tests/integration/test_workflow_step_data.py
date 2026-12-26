"""A workflow's agent step in a Discord room reads the company data server, and changes only
what its `writes_to` allows, through the lane turn, the relay and the receiver."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID

import jwt
import pytest
from daimon.adapters.scheduler.workflows import (
    HeadlessLaneTurn,
    ProviderLaneTurn,
    WorkflowEngine,
    run_once,
)
from daimon.core.authz import Subject
from daimon.core.caller_proof import (
    REFUSE_STEP_AUTHOR,
    REFUSE_STEP_GUESTS,
    REFUSE_STEP_REPEAT,
    REFUSE_STEP_TOOL,
    REFUSE_STEP_WRITE,
    REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE,
    REFUSE_UNVERIFIED_STEP_PLACE,
)
from daimon.core.door_decision import ReadRefused, decide_read
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import declared_policy
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.mcp_rpc import MAX_RESPONSE_BYTES
from daimon.core.scope import DeploymentDefault
from daimon.core.sessions import create_session
from daimon.core.stores import agent_tool_rules, workflow_publish_requests, workflow_runs, workflows
from daimon.core.stores.agent_memory_stores import insert_memory_store
from daimon.core.stores.discord_admission_kv import mark_material_change
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.workflows import engine, runs
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.core.workflows.preflight import Refusal
from daimon.core.workflows.spec import parse_spec
from daimon.core.workflows.taint import catalog_of
from daimon.core.workflows.validate import grant_pins, validate_spec
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant_config,
)
from daimon.testing.ma_sessions import session_turn_sse
from daimon_door import ObserverCaller, UnattendedCaller, read_document
from pydantic import SecretStr
from sqlalchemy import text as sql

from packages.core.tests.test_door_room import MEMBER, NONVIEWER, VR, Overwrite, _channel
from packages.core.tests.test_signed_evidence import OTHER
from packages.core.tests.turn.conftest import make_mcp_tool_result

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
    #: How the step's own turn ends, whatever it did; None as it really ended.
    ends: engine.Outcome | None = None

    async def step_status(self, key: str = "a") -> str:
        async with self.world.sessions() as db:
            steps = await workflow_runs.list_steps(db, self.run_id)
        return next(s.status for s in steps if s.node_id == key)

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
        rpc_id: int | str = 9,
    ) -> tuple[bool, str]:
        """The step's session calls `tool` through the relay: whether the data server got it,
        and the text that came back."""
        world = self.world
        before = len(self.sent)
        reply = reply or relay._json_reply(relay.RESULT)
        world.wire.replies.append(reply)
        assert world.shared_auth is not None, "the step's session mounts the data server"
        status, body = await world.at_relay(
            relay.CALL | {"id": rpc_id, "params": {"name": tool, "arguments": arguments or {}}},
            token=world.shared_auth["token"],
        )
        if reply in world.wire.replies:
            world.wire.replies.remove(reply)
        if status != 200:
            return len(self.sent) > before, str(status)
        content = json.loads(body)["result"]["content"]
        return len(self.sent) > before, "\n".join(block["text"] for block in content)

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
    world: World,
    *,
    known: Sequence[str] = ("read", "move_item", "other_item", "pay"),
    nodes: dict[str, Any] | None = None,
    author: str | None = None,
    declared: dict[str, Any] | None = None,
    provider: ProviderLaneTurn | None = None,
    **step: Any,
) -> Flow:
    """`author` is who published it and last saved its draft, when not its owner: a member's id,
    or "" for an account that is no member. `known` is what its version was published with."""
    world.monkeypatch.setattr("daimon.core.output_delivery._MIN_SETTLE_S", 0)
    await world.start(
        management=True,
        dm=True,
        **{"reads": ("read",), "writes": ("move_item", "other_item"), "needs_a_person": ("pay",)}
        | (declared or {}),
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
        by = owner
        if author is not None:
            account = await make_account(db, tenant=tenant)
            by = account.id
            if author:
                await make_platform_principal(
                    db, tenant=tenant, account=account, platform="discord", external_id=author
                )
        flow = await workflows.create_workflow(
            db,
            tenant_id=tenant_id,
            owner_account_id=by,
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
            published_by=by,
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
        provider,
    )
    execute = AgentStepExecutor(world.sessions, settings, turn)

    async def executor(work: runs.StepWork) -> Any:
        outcome = await execute(work)
        return made.ends or outcome

    made = Flow(
        world, flow.id, WorkflowEngine(world.sessions, settings, {"agent": executor}, owner="w1")
    )
    return made


def _script(
    world: World,
    call: Callable[[], Awaitable[object]],
    *,
    tool: str = "read",
    turns: int = 1,
    first: Sequence[Any] = (),
    **arguments: Any,
) -> None:
    """The step's agent asks for one tool, after the events `first`; once its own rules allow
    it, `call` runs."""

    async def script(*args: Any, **kwargs: Any) -> Any:
        session = await create_session(*args, **kwargs)
        world.transport.state.stream_scripts[session.id] = [
            session_turn_sse(
                *first,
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


async def _a_space_guest_reads_room(flow: Flow) -> None:
    raw = flow.world.room.raw
    space = {"member": _SPACE["member"] | {"guest_roles": ["91"]}}
    await _set_spaces(flow.world.room, space, team_room_ids=(GENERAL,))
    members = (replace(m, role_ids=("91",)) if m.id == OTHER else m for m in raw.members)
    await _change_room(flow, replace(raw, roles={**raw.roles, "91": VR}, members=tuple(members)))


async def _scoped_writes_off(flow: Flow) -> None:
    flow.world.deps.settings.features["workflow_scoped_writes"] = "off"


async def _grant_removed(flow: Flow) -> None:
    async with flow.world.sessions.begin() as db:
        await db.execute(sql("UPDATE workflow_grants SET revoked_at = now()"))


@pytest.mark.parametrize(
    ("change", "says"),
    [
        (_a_space_guest_reads_room, REFUSE_STEP_GUESTS),
        (_scoped_writes_off, REFUSE_STEP_WRITE),
        (_grant_removed, REFUSE_STEP_WRITE),
    ],
)
async def test_running_step_loses_only_its_changes(
    world: World, change: Callable[[Flow], Awaitable[None]], says: str
) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        await change(flow)
        got.extend([await flow.call(), await flow.call("move_item", _ARGS)])

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got == [_OK, (False, says)], f"it still reads, and changes nothing: {got}"


@pytest.mark.parametrize("held", ["version", "step"])
async def test_a_step_uses_only_the_tools_it_was_published_with(world: World, held: str) -> None:
    flow = (
        await _flow(world, known=("move_item",), writes_to=[_SCOPE])
        if held == "version"
        else await _flow(world, tools=[_WRITE], writes_to=[_SCOPE])
    )
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        for tool in ("move_item", "read", "other_item", "missing"):
            got.append(await flow.call(tool, _ARGS))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got == [_OK, *[(False, REFUSE_STEP_TOOL)] * 3], f"one answer for all others: {got}"


async def test_a_step_never_uses_file_edits_or_a_persons_google_account(world: World) -> None:
    # With file edits declared, `read` reads files as the person asking.
    declared = {
        "reads": ("read", "look"),
        "writes": (),
        "needs_a_person": (),
        "file_edits": ("edit_file",),
    }
    flow = await _flow(world, declared=declared, known=("read", "look", "edit_file"))
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        for tool in ("edit_file", "read"):
            got.append(await flow.call(tool, _ARGS))

    _script(world, calls, tool="look")
    await flow.start()

    assert got == [(False, REFUSE_UNSUPPORTED_RUN_PERSONAL_GOOGLE)] * 2, f"{got}"


async def test_a_step_may_change_what_it_just_created(world: World) -> None:
    """The id is in the ledger by the time the step's own rules let the change out."""
    where = {"item": {"created_by": {"tool": "tools/other_item", "id": ".id"}}}
    flow = await _flow(world, writes_to=[{"tool": _WRITE, "where": where}])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.append(await flow.call("move_item", {"item": "i1"}))
        got.append(await flow.call("move_item", {"item": "i2"}))

    created = (
        make_mcp_tool_use(event_id="make", name="other_item", mcp_server_name="tools", input={}),
        make_mcp_tool_result(event_id="made", mcp_tool_use_id="make", text='{"id": "i1"}'),
    )
    _script(world, calls, tool="move_item", first=created, item="i1")
    await flow.start()

    assert got == [_OK, _NO_WRITE], f"what it created, and nothing else: {got}"


@pytest.mark.parametrize("names", [True, False], ids=["names its tool", "names none"])
async def test_a_step_that_names_company_data_does_not_start_without_it(
    world: World, names: bool
) -> None:
    flow = await _flow(world, **({"tools": ["tools/read"]} if names else {}))
    world.refuse_receivers = True
    _script(world, AsyncMock())
    await flow.start()

    status = await flow.step_status()
    if names:
        assert status == "ready", "it is tried again later"
    else:
        assert status == "succeeded", "its other work doesn't need the data"
    assert flow.sent == [], "nothing was read"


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


async def _drop(request: Any) -> Any:
    request.transport.abort()
    return relay._json_reply(relay.RESULT)


def _answer(text: str, *, error: bool = False, **meta: str) -> Any:
    result = {
        "content": [{"type": "text", "text": text}],
        "isError": error,
        "_meta": {f"daimon/{k}": v for k, v in meta.items()},
    }
    return relay._json_reply(json.dumps({"jsonrpc": "2.0", "id": 9, "result": result}).encode())


_REFUSED_RPC = b'{"jsonrpc":"2.0","id":9,"error":{"code":-32602,"message":"No such board"}}'
_MAY_BE_MADE = "This change may already have been made. Check before trying again."


@pytest.mark.parametrize(
    ("reply", "says", "again"),
    [
        pytest.param(lambda: None, ["28"], False, id="done"),
        pytest.param(lambda: _drop, [_MAY_BE_MADE], False, id="lost"),
        pytest.param(
            lambda: _answer("Timed out", error=True, outcome="unconfirmed"),
            ["Timed out", _MAY_BE_MADE],
            False,
            id="unconfirmed",
        ),
        pytest.param(
            lambda: _answer("It broke", error=True), ["It broke", _MAY_BE_MADE], False, id="no mark"
        ),
        pytest.param(
            lambda: _answer("Half done", error=True, effect="partial"),
            ["Half done", _MAY_BE_MADE],
            False,
            id="partial",
        ),
        *(
            pytest.param(
                lambda effect=effect: _answer("Not now", error=True, effect=effect),
                ["Not now"],
                True,
                id=effect,
            )
            for effect in ("unchanged", "needs_input")
        ),
        pytest.param(lambda: relay._json_reply(_REFUSED_RPC), None, True, id="refused"),
    ],
)
async def test_a_step_sends_the_same_change_again_only_after_a_certain_failure(
    world: World, reply: Callable[[], Any], says: list[str] | None, again: bool
) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.append(await flow.call("move_item", _ARGS, reply=reply()))
        got.append(await flow.call("move_item", dict(reversed(_ARGS.items()))))
        got.append(await flow.call("move_item", _ARGS | {"title": "Another"}))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got[0][0], f"the change left: {got}"
    assert says is None or got[0][1] == "\n".join(says), f"it is told what came of it: {got}"
    second = _OK if again else (False, REFUSE_STEP_REPEAT)
    assert got[1] == second, f"the same change, its arguments in another order: {got}"
    assert got[2] == _OK, f"another change is no repeat: {got}"


@pytest.mark.parametrize("change", [_cannot_read_room, _step_ends])
async def test_an_answer_is_withheld_when_access_ends_while_it_is_on_its_way(
    world: World, change: Callable[[Flow], Awaitable[None]]
) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    raw = world.room.raw
    got: list[tuple[bool, str]] = []

    async def answer_late(_request: Any) -> Any:
        await change(flow)
        return relay._json_reply(relay.RESULT)

    async def calls() -> None:
        got.append(await flow.call("move_item", _ARGS, reply=answer_late))
        if change is _cannot_read_room:
            await _change_room(flow, raw)
            got.append(await flow.call("move_item", _ARGS))
            got.append(await flow.call(reply=answer_late))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got[0] == (True, _MAY_BE_MADE), f"a change that left is never called undone: {got}"
    if change is _cannot_read_room:
        assert got[1] == (False, REFUSE_STEP_REPEAT), f"it is not sent again: {got}"
        assert got[2][0] and "28" not in got[2][1], f"a read's answer is withheld: {got}"


async def test_of_two_same_changes_at_once_one_leaves(world: World) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        got.extend(await asyncio.gather(*(flow.call("move_item", _ARGS) for _ in range(2))))

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert flow.sent == [("move_item", _RUN)], "one left"
    assert sorted(text for _, text in got) == sorted(["28", REFUSE_STEP_REPEAT]), f"{got}"


async def test_a_change_decided_before_its_step_ended_does_not_leave(world: World) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[str | None] = []

    async def calls() -> None:
        async with world.sessions() as db:
            (step,) = [
                s for s in await workflow_runs.list_steps(db, flow.run_id) if s.status == "running"
            ]
            attempt = await workflow_runs.running_attempt(db, step.id)
        assert attempt is not None, "the step runs"
        change = runs.StepChange(step.run_id, step.id, step.node_id, attempt.id, _WRITE, "digest")
        await _step_ends(flow)
        got.append(await runs.send_change(world.sessions, change, now=datetime.now(UTC)))

    _script(world, calls)
    await flow.start()

    assert got == ["ended"], "its attempt is over"


async def test_a_step_that_ends_while_its_call_is_checked_sends_nothing(world: World) -> None:
    """The call waits for its credential's row, which this holds, between its two checks."""
    flow = await _flow(world, writes_to=[_SCOPE])
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        assert world.shared_auth is not None, "the step's session mounts the data server"
        claims = jwt.decode(world.shared_auth["token"], options={"verify_signature": False})
        async with asyncio.timeout(30), world.sessions.begin() as holder:
            await holder.execute(
                sql("SELECT 1 FROM mcp_tokens WHERE jti = :jti FOR UPDATE"), {"jti": claims["jti"]}
            )
            pid = await holder.scalar(sql("SELECT pg_backend_pid()"))
            call = asyncio.create_task(flow.call("move_item", _ARGS))
            waiting = sql(
                "SELECT count(*) FROM pg_stat_activity WHERE :pid = ANY(pg_blocking_pids(pid))"
            )
            blocked = 0
            while not blocked and not call.done():
                async with world.sessions() as db:
                    blocked = await db.scalar(waiting, {"pid": pid})
            await _edited(flow)
        got.append(await call)

    _script(world, calls, tool="move_item", **_ARGS)
    await flow.start()

    assert got == [(False, REFUSE_UNVERIFIED_STEP_PLACE)], "the second check catches it"


def _each(**step: Any) -> dict[str, Any]:
    """`a` runs the step once for its one item."""
    do = {k: v for k, v in _step(**step).items() if k != "next"}
    each = {"kind": "for_each", "items": "${{ [1] }}", "do": do, "next": "end"}
    return {"a": each, "end": {"kind": "finish"}}


@pytest.mark.parametrize("each", [False, True], ids=["step", "item"])
@pytest.mark.parametrize(
    "ends",
    [
        engine.Failed("retryable", "The connection dropped.", "transient"),
        engine.Failed("gate", "The budget is spent.", "budget_exceeded"),
    ],
    ids=["retry", "spend gate"],
)
async def test_a_step_that_changed_data_never_starts_again_by_itself(
    world: World, ends: engine.Failed, each: bool
) -> None:
    flow = await _flow(world, nodes=_each(writes_to=[_SCOPE]) if each else None, writes_to=[_SCOPE])
    flow.ends = ends
    _script(world, lambda: flow.call("move_item", _ARGS), tool="move_item", **_ARGS)
    await flow.start()
    await run_once(flow.engine)

    async with world.sessions() as db:
        steps = await workflow_runs.list_steps(db, flow.run_id)
    assert flow.sent == [("move_item", _RUN)], "the change left once"
    ended = "failed" if each else "unknown"
    assert await flow.step_status() == ended, f"a person decides what is next: {steps}"


async def test_a_step_whose_change_never_left_starts_again(world: World) -> None:
    flow = await _flow(world, writes_to=[_SCOPE])
    flow.ends = engine.Failed("retryable", "The connection dropped.", "transient")
    # The request fits, and no longer does once it carries its signature.
    rpc_id = "x" * (MAX_RESPONSE_BYTES - 500)
    _script(
        world,
        lambda: flow.call("move_item", _ARGS, rpc_id=rpc_id),
        tool="move_item",
        **_ARGS,
    )
    await flow.start()

    assert flow.run_id is not None, "the run started"
    async with world.sessions() as db:
        saved = await list_events(db, flow.run_id, types=["write.sent", "write.failed"])
    assert flow.sent == [], "nothing left"
    assert [e.type for e in saved] == ["write.sent", "write.failed"], "it is known to have failed"
    assert await flow.step_status() == "ready", "so the step is tried again"


async def test_a_loop_that_returns_to_a_step_sends_its_change_again(world: World) -> None:
    again = {"when": "${{ steps.a.visits < 2 }}", "to": "a"}
    nodes = {
        "a": _step(writes_to=[_SCOPE], max_visits=2, next="more"),
        "more": {"kind": "branch", "cases": [again], "else": "end"},
        "end": {"kind": "finish"},
    }
    flow = await _flow(world, nodes=nodes)
    _script(world, lambda: flow.call("move_item", _ARGS), tool="move_item", turns=2, **_ARGS)
    await flow.start()
    await run_once(flow.engine)

    assert flow.sent == [("move_item", _RUN)] * 2, "each visit sends it"


@pytest.mark.parametrize("mode", ["live", "test"])
@pytest.mark.parametrize("author", ["member", "outsider", "unknown", "since replaced"])
async def test_a_step_reads_only_what_its_author_may_read_too(
    world: World, author: str, mode: str
) -> None:
    flow = await _flow(world, author="" if author == "unknown" else OTHER)
    if author in ("outsider", "since replaced"):
        raw = world.room.raw
        members = (replace(m, role_ids=()) if m.id == OTHER else m for m in raw.members)
        await _change_room(flow, replace(raw, members=tuple(members)))
    got: list[tuple[bool, str]] = []

    async def calls() -> None:
        if author == "since replaced":  # A member's later draft doesn't vouch for this run's.
            async with world.sessions.begin() as db:
                saved = await workflows.save_draft(
                    db,
                    tenant_id=world.room.tenant_id,
                    workflow_id=flow.id,
                    base_revision=1,
                    spec={"name": "Another"},
                    account_id=world.admission.account_id,
                )
            assert saved is not None, "the draft is saved"
        got.append(await flow.call())

    _script(world, calls)
    await flow.start(mode=mode)

    wanted = _OK if author == "member" else (False, REFUSE_STEP_AUTHOR)
    assert got == [wanted], f"the {author}'s own access decides: {got}"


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
    flow = await _flow(world, known=())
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
