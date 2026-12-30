"""A workflow's Action, which runs no agent, reads the company data server: the scheduler asks
Daimon's own server with a credential for that one step, and only that server signs the read."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from daimon.adapters.mcp.auth.verifier import DaimonJWTVerifier
from daimon.adapters.mcp.connector_relay import (
    _action_credential,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.scheduler.workflows import WorkflowEngine, run_once
from daimon.core.authz import Subject
from daimon.core.company_data_calls import CallLog
from daimon.core.connections.deps import build as build_connections
from daimon.core.door_decision import ReadRefused, decide_read
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.lead_intake_execution import WorkflowExecution
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_auth import internal_token_label, mint_agent_mcp_token
from daimon.core.stores import agent_tool_rules, connections, workflow_runs, workflows
from daimon.core.stores.mcp_tokens import revoke_mcp_token
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import engine, runs
from daimon.core.workflows.action_step import ActionStepExecutor, ToolFailed
from daimon.core.workflows.tool_client import McpToolClient
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.factories import make_ledger_entry
from daimon_door import ObserverCaller
from sqlalchemy import text as sql

from packages.core.tests.test_signed_evidence import OTHER

from .test_signed_read import AGENT, ASKER, GENERAL, THREAD, World, relay
from .test_signed_read import db_committing_engine as db_committing_engine
from .test_signed_read import db_committing_pool as db_committing_pool
from .test_signed_read import wire as wire
from .test_signed_read import world as world
from .test_workflow_step_data import (
    _RUN,
    Flow,
    _cannot_read_room,
    _change_room,
    _deleted,
    _flow,
    _guest_reads_room,
    _left_space,
    _operator_denies,
    _person_suspended,
    _step_ends,
)


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


def _node(tool: str = "tools/read", **fields: Any) -> dict[str, Any]:
    return {"kind": "action", "tool": tool, "args": {}, "next": "end"} | fields


@dataclass
class Action(Flow):
    """A published workflow whose step `a` is an Action that reads the data server. Its
    scheduler reaches Daimon's own server at its public address and holds no signing key."""

    tools: McpToolClient | None = None

    async def read(self, work: runs.StepWork, tool: str = "read", *, reply: Any = None) -> Any:
        """What the scheduler's call of `tool` gives: the answer, or the words it fails with."""
        assert self.tools is not None, "the scheduler has its client"
        replies = self.world.wire.replies
        reply = reply or relay._json_reply(relay.RESULT)
        replies.append(reply)
        url = await self.tools.server_url(work, "tools")
        try:
            assert url is not None, "the person reaches the connection"
            async with asgi_lifespan(self.world.app):
                return await self.tools.call(work, url, tool, {})
        except ToolFailed as failed:
            return failed
        finally:
            if reply in replies:
                replies.remove(reply)

    async def with_token(
        self, work: runs.StepWork, tool: str = "read", app_tool: str = "use_tool", **mint: Any
    ) -> bool:
        """Whether the data server gets a call made with the step's own kind of credential."""
        return await self.sends(await _token(self.world, work, **mint), tool, app_tool)

    async def sends(self, token: str, tool: str = "read", app_tool: str = "use_tool") -> bool:
        replies, before = self.world.wire.replies, len(self.sent)
        replies.append(reply := relay._json_reply(relay.RESULT))
        self.world.ordinary.append(token)
        try:
            answer = await self.world.through_connection(app_tool, tool, {})
        except AssertionError as turned_away:
            assert "invalid_token" in str(turned_away), "the server knows no such credential"
            answer = {"isError": True}
        finally:
            self.world.ordinary.pop()
            if reply in replies:
                replies.remove(reply)
        went = len(self.sent) > before
        assert went != bool(answer.get("isError")), f"an answer or a refusal: {answer}"
        return went


async def _token(world: World, work: runs.StepWork, **changes: Any) -> str:
    """The credential the scheduler makes for one call of a running Action."""
    jti, tenant_id = uuid.uuid4(), world.room.tenant_id
    given = {
        "account_id": work.run.run_as_account_id,
        "tenant_id": tenant_id,
        "agent_id": derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=AGENT),
        "label": internal_token_label(jti),
        "secret": relay.DISCOVERY_SECRET.encode(),
        "now": datetime.now(UTC),
        "ttl_days": 300 / 86400,
        "chat_execution": True,
        "surface": "provider_turn",
        "jti": jti,
        "workflow_execution": WorkflowExecution(work.run.id, work.step.id),
        "action_step": True,
    }
    async with world.sessions.begin() as db:
        return await mint_agent_mcp_token(db, **(given | changes))


async def _action(
    world: World,
    *,
    node: dict[str, Any] | None = None,
    nodes: dict[str, Any] | None = None,
    **kw: Any,
) -> Action:
    nodes = nodes or {"a": node or _node(), "end": {"kind": "finish"}}
    flow = await _flow(world, nodes=nodes, defaults={"agent": "reader"}, **kw)
    settings, client = world.deps.settings, world.deps.anthropic
    given = build_connections(
        sessions=world.sessions, client=client, fernet=None, settings=settings
    )
    assert given.upstream.sender is None, "the scheduler can't ask the data server itself"
    world.app = world.new_app(call_log=CallLog(world.sessions, gather_s=0.01))
    own = httpx.ASGITransport(app=world.app)
    given = replace(given, upstream=replace(given.upstream, resolve=_public, wire=own))
    assert flow.targets is not None, "the flow says who its steps work as"
    tools = McpToolClient(client, world.sessions, settings, flow.targets, given)
    execute = ActionStepExecutor(world.sessions, settings, tools)
    flow_engine = WorkflowEngine(world.sessions, settings, {"action": execute}, owner="w1")
    return Action(world, flow.id, flow_engine, targets=flow.targets, tools=tools)


async def _while_running(
    flow: Action, body: Callable[[runs.StepWork], Awaitable[None]], **start: Any
) -> None:
    """`body` runs in place of the step's own call, while the step runs."""
    ran: list[bool] = []

    async def execute(work: runs.StepWork) -> engine.Outcome:
        await body(work)
        ran.append(True)
        return engine.Succeeded()

    settings = flow.world.deps.settings
    flow.engine = WorkflowEngine(flow.world.sessions, settings, {"action": execute}, owner="w1")
    await flow.start(**({"origin": {"channel": GENERAL}} | start))
    assert ran, "the body ran to its end"


async def _row(flow: Flow) -> workflow_runs.StepRow:
    assert flow.run_id is not None, "the workflow ran"
    async with flow.world.sessions() as db:
        steps = await workflow_runs.list_steps(db, flow.run_id)
    return next(s for s in steps if s.node_id == "a")


@pytest.mark.parametrize("mode", ["live", "test"])
@pytest.mark.parametrize("at", [GENERAL, THREAD, None], ids=["channel", "thread", "no place"])
async def test_an_action_reads_through_daimons_own_server(
    world: World, at: str | None, mode: str
) -> None:
    """The whole way: the scheduler, Daimon's own server, the signed request, the output."""
    flow = await _action(world)
    world.wire.replies.append(relay._json_reply(relay.RESULT))

    async with asgi_lifespan(world.app):
        await flow.start(origin=at and {"channel": at}, mode=mode)

    step = await _row(flow)
    assert (step.status, step.error_message) == ("succeeded", None), "the read answers"
    assert step.output == {"sent": True, "result": 28}, "the data server's own answer"
    ((tool, who),) = flow.sent
    assert tool == "read" and who.entry == "run", "one read, signed as the run"
    assert isinstance(who, ObserverCaller) == (mode == "test"), "a test run is signed as one"
    assert (who.person is None) == (at is not None), "a private read is signed for its person"
    assert not world.wire.failures, "the data server accepts the signature"

    async with world.sessions() as db:
        logged = (
            await db.execute(
                sql("SELECT account_id, server, tool, entry, outcome FROM company_data_calls")
            )
        ).all()
        made = await workflow_runs.list_activity(db, step.id)
        left = await db.scalar(
            sql("SELECT count(*) FROM mcp_tokens WHERE label LIKE :l AND revoked_at IS NULL"),
            {"l": internal_token_label(uuid.UUID(int=0)).partition("00000")[0] + "%"},
        )
    person = world.admission.account_id
    assert logged == [(person, "tools", "read", "workflow", "answered")], "the read is recorded"
    assert [(c.tool, c.outcome) for c in made] == [("tools/read", "done")], "and in its run"
    assert left == 0, "the step's credential ended with the call"


async def test_the_answer_reaches_the_workflow_as_the_server_gave_it(world: World) -> None:
    flow = await _action(world)
    world.wire.replies.append(relay._json_reply(relay.PRIVATE_RESULT))
    async with asgi_lifespan(world.app):
        await flow.start(origin={"channel": GENERAL})
    output = (await _row(flow)).output
    assert output == {
        "sent": True,
        "result": {"count": 28},
    }, "structured data stays structured"


async def test_the_credential_opens_only_its_own_steps_read(world: World) -> None:
    flow = await _action(world)
    got: dict[str, bool] = {}

    async def body(work: runs.StepWork) -> None:
        got["its own"] = await flow.with_token(work)
        for tool in ("move_item", "other_item", "pay", "unknown"):
            got[tool] = await flow.with_token(work, tool)
        for own in ("make_change", "find_tools", "what_can_i_use", "read_window", "ask"):
            got[own] = await flow.with_token(work, app_tool=own)
        for name, mint in {
            "another step": {"workflow_execution": WorkflowExecution(work.run.id, uuid.uuid4())},
            "another run": {"workflow_execution": WorkflowExecution(uuid.uuid4(), work.step.id)},
            "a lane": {"action_step": False},
            "expired": {"now": datetime.now(UTC) - timedelta(hours=1)},
        }.items():
            got[name] = await flow.with_token(work, **mint)
        world.connected = world.connected.model_copy(update={"key": "elsewhere"})
        got["another connection"] = await flow.with_token(work)

    await _while_running(flow, body)
    assert got == {"its own": True} | dict.fromkeys(list(got)[1:], False), "nothing else"
    assert flow.sent == [("read", _RUN)], "and nothing else was signed"


def _paused(flow: Flow) -> Any:
    return _written(flow, workflows.pause_active, workflow_id=flow.id)


async def _written(flow: Flow, write: Any, **kw: Any) -> None:
    async with flow.world.sessions.begin() as db:
        await write(db, **kw)


async def _run_cancelled(flow: Flow) -> None:
    world = flow.world
    assert flow.run_id is not None, "the run goes on"
    assert await runs.cancel_run(
        world.sessions, world.deps.settings, run_id=flow.run_id,
        account_id=world.admission.account_id, now=datetime.now(UTC),
    ), "the run stops"  # fmt: skip


async def _person_left(flow: Flow) -> None:
    raw = flow.world.room.raw
    left = tuple(m for m in raw.members if m.id != ASKER)
    await _change_room(flow, replace(raw, members=left))


async def _channel_shared(flow: Flow) -> None:
    async with flow.world.sessions.begin() as db:
        await mark_channel_shared(
            db, tenant_id=flow.world.room.tenant_id, platform="discord",
            channel_id=GENERAL, source="client",
        )  # fmt: skip


async def _rule_asks(flow: Flow) -> None:
    """The agent's rule for the tool, at the address its connection has."""
    async with flow.world.sessions.begin() as db:
        await agent_tool_rules.set_rule(
            db, tenant_id=flow.world.room.tenant_id, agent_id=AGENT, agent_name="reader",
            tool_key="tools/read", server_url=flow.world.connected.url, rule="ask",
            set_by=ASKER, actor=Subject(platform_user_id=ASKER, is_admin=True),
        )  # fmt: skip


async def _read_asks(flow: Flow) -> None:
    async with flow.world.sessions.begin() as db:
        await connections.set_level(
            db, tenant_id=flow.world.room.tenant_id, connection_id=flow.world.connected.id,
            name="read", level="ask",
        )  # fmt: skip


#: What ends a running Action's reach wherever it works, then what ends it in a channel.
_ENDS = [
    _step_ends, _run_cancelled, _paused, _deleted, _person_left, _person_suspended, _left_space,
    _operator_denies, _rule_asks, _read_asks,
]  # fmt: skip
_ROOM_ENDS = [_cannot_read_room, _guest_reads_room, _channel_shared]


@pytest.mark.parametrize(
    ("change", "at"),
    [(c, GENERAL) for c in (*_ENDS, *_ROOM_ENDS)] + [(c, None) for c in _ENDS],
)
async def test_a_running_action_loses_the_data_server_at_once(
    world: World, change: Callable[[Flow], Awaitable[None]], at: str | None
) -> None:
    flow = await _action(world)
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work))
        await change(flow)
        got.append(await flow.read(work))
        got.append(await flow.with_token(work))

    await _while_running(flow, body, origin=at and {"channel": at})

    assert got[0] == {"result": 28} or got[0] == 28, f"it reads before: {got}"
    assert isinstance(got[1], ToolFailed), f"the scheduler's next call fails: {got}"
    assert got[2] is False, f"and so does the credential by itself: {got}"
    assert len(flow.sent) == 1, "nothing is signed after"


async def test_a_revoked_credential_reads_nothing(world: World) -> None:
    flow = await _action(world)
    jti, got = uuid.uuid4(), []

    async def body(work: runs.StepWork) -> None:
        token = await _token(world, work, jti=jti, label=internal_token_label(jti))
        got.append(await flow.sends(token))
        await _written(flow, revoke_mcp_token, jti=jti, now=datetime.now(UTC))
        got.append(await flow.sends(token))

    await _while_running(flow, body)
    assert got == [True, False], "it read only before"


@pytest.mark.parametrize("change", [_cannot_read_room, _step_ends])
async def test_an_answer_is_withheld_when_access_ends_while_it_is_on_its_way(
    world: World, change: Callable[[Flow], Awaitable[None]]
) -> None:
    flow = await _action(world)
    got: list[Any] = []

    async def answer_late(_request: Any) -> Any:
        await change(flow)
        return relay._json_reply(relay.RESULT)

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work, reply=answer_late))

    await _while_running(flow, body)
    assert len(flow.sent) == 1 and isinstance(got[0], ToolFailed), f"no answer comes back: {got}"


@pytest.mark.parametrize("mode", ["live", "test"])
async def test_an_action_never_changes_company_data(world: World, mode: str) -> None:
    """Publish refuses this step, so it is saved by hand; an operator who calls the change a
    read opens nothing, and the decision refuses by itself what the gate would stop."""
    flow = await _action(world, node=_node("tools/move_item"))
    settings = world.deps.settings
    effects = {"tools/move_item": "read"}
    settings.tool_safety = settings.tool_safety.model_copy(update={"effects": effects})
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work, "move_item"))
        got.append(await flow.with_token(work, "move_item"))
        got.append(await _decided(world, work, "move_item"))

    await _while_running(flow, body, mode=mode)
    assert isinstance(got[0], ToolFailed) and got[1:] == [False, False], f"refused thrice: {got}"
    assert flow.sent == [], "nothing was signed"


async def test_an_action_never_uses_a_persons_own_google_account(world: World) -> None:
    # With file edits declared, `read` reads files as the person asking.
    declared = {"writes": (), "needs_a_person": (), "file_edits": ("edit_file",)}
    flow = await _action(world, declared=declared)
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.extend([await flow.read(work), await flow.with_token(work)])
        got.append(await _decided(world, work))

    await _while_running(flow, body)
    assert isinstance(got[0], ToolFailed) and got[1:] == [False, False], f"refused thrice: {got}"
    assert flow.sent == [], "nothing was signed"


async def _decided(world: World, work: runs.StepWork, tool: str = "read", **saved: Any) -> bool:
    """Whether the decision alone, which signs nothing, lets the running Action read."""
    verifier = DaimonJWTVerifier(
        secret=relay.DISCOVERY_SECRET.encode(), sessionmaker=world.sessions
    )
    record = world.admission.agent
    if saved:
        model = record.model.model_copy(update={"provider": saved["provider"]})
        record = record.model_copy(update={"id": "dm_agent_example", "model": model})
    agent_id = derive_agent_uuid(tenant_id=world.room.tenant_id, ma_agent_id=record.id)
    verified = await verifier.verify_token(await _token(world, work, agent_id=agent_id))
    named = None if verified is None else _action_credential(verified.claims)
    assert named is not None, "the credential names the running Action"
    (registration,) = eligible_door_registrations(world.settings)
    try:
        await decide_read(
            world.sessions,
            settings=world.settings,
            discord=world.discord.reader,
            client=world.deps.anthropic,
            token=named[1],
            registration=registration,
            tool_name=tool,
            arguments={},
            saved_agent=record,
        )
    except ReadRefused:
        return False
    return True


async def test_an_agent_of_any_provider_but_a_self_hosted_one_reads(world: World) -> None:
    flow = await _action(world)
    got: dict[str, bool] = {}

    async def body(work: runs.StepWork) -> None:
        got["claude"] = await _decided(world, work)
        for provider in ("openai", "gemini", "selfhosted"):
            got[provider] = await _decided(world, work, provider=provider)

    await _while_running(flow, body)
    assert got == {"claude": True, "openai": True, "gemini": True, "selfhosted": False}


async def test_an_action_on_daimons_own_tool_uses_no_connection(world: World) -> None:
    flow = await _action(world, node=_node("daimon-mcp/read_window"))
    got: list[bool] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.with_token(work))

    await _while_running(flow, body)
    assert got == [False] and flow.sent == [], "its credential opens only its own tool"


@pytest.mark.parametrize(
    ("author", "at", "reads"),
    [("", GENERAL, False), (OTHER, GENERAL, True), (OTHER, None, False), (None, None, True)],
    ids=["no member", "a member", "someone else's, in private", "one's own, in private"],
)
async def test_a_test_run_reads_only_what_the_drafts_last_editor_may_read(
    world: World, author: str | None, at: str | None, reads: bool
) -> None:
    flow = await _action(world, author=author)
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work))

    await _while_running(flow, body, mode="test", origin=at and {"channel": at})
    assert isinstance(got[0], ToolFailed) != reads and len(flow.sent) == reads, got


async def test_an_action_reads_only_with_the_tools_it_was_published_with(world: World) -> None:
    flow = await _action(world, known=("move_item",))
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work))

    await _while_running(flow, body)
    assert isinstance(got[0], ToolFailed) and flow.sent == [], "its agent did not have the read"


async def test_an_empty_balance_does_not_stop_a_read_that_costs_nothing(world: World) -> None:
    flow = await _action(world)
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        async with world.sessions.begin() as db:
            tenant = await get_tenant(db, world.room.tenant_id)
            assert tenant is not None, "the workspace exists"
            await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("-200"))
        got.append(await flow.read(work))

    await _while_running(flow, body)
    assert got == [28], "the read answers with no money left"


_ERROR = (
    b'{"jsonrpc":"2.0","id":9,"result":{"content":[{"type":"text","text":"row 7"}],"isError":true}}'
)


async def test_a_read_the_data_server_failed_is_tried_again(world: World) -> None:
    flow = await _action(world, node=_node(retry={"attempts": 3}))
    world.wire.replies.extend([relay._json_reply(_ERROR), relay._json_reply(relay.RESULT)])

    async with asgi_lifespan(world.app):
        await flow.start(origin={"channel": GENERAL})
        first = await _row(flow)
        async with world.sessions.begin() as db:  # The wait before the next try is over.
            await db.execute(
                sql("UPDATE workflow_steps SET ready_at = :at WHERE id = :id"),
                {"at": datetime.now(UTC), "id": first.id},
            )
        await run_once(flow.engine)

    assert first.status == "ready", f"the first try is not the last: {first}"
    step = await _row(flow)
    assert (step.status, step.output) == ("succeeded", {"sent": True, "result": 28}), step
    async with world.sessions() as db:
        tries = await workflow_runs.list_attempts(db, step.id)
    assert [t.status for t in tries] == ["failed", "succeeded"], "the second try reads"
    assert "row 7" not in str((first, tries)), "the server's own words are never kept"


async def test_the_data_servers_own_error_words_stay_out_of_the_run(world: World) -> None:
    flow = await _action(world)
    got: list[Any] = []

    async def body(work: runs.StepWork) -> None:
        got.append(await flow.read(work, reply=relay._json_reply(_ERROR)))

    await _while_running(flow, body)
    assert "row 7" not in str(got[0]) and "reported an error" in str(got[0]), got
