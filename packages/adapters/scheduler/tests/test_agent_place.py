"""A routine fire and an agent step reach their place through one admission."""

from __future__ import annotations

import ast
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.scheduler.workflows import (
    HeadlessLaneTurn,
    ProviderLaneTurn,
    WorkflowEngine,
    lane_turn,
    run_once,
)
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_backend import channel_ref
from daimon.core.fire import admit, run
from daimon.core.fire.run import FireDeps, fire_turn
from daimon.core.fire.store import FireStore
from daimon.core.fire.subject import routine_subject
from daimon.core.headless_runner import LaneFiles, StepTurn
from daimon.core.lead_intake_execution import (
    WorkflowExecution,
    current_intake_execution,
    lane_grant,
)
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.models_catalog import priced_claude_ids
from daimon.core.provider_routine import (
    STEP_SHELL_NEEDS_GRANT,
    TEST_SHELL_NEEDS_GRANT,
    ProviderRoutineRun,
    workflow_scope_thread,
)
from daimon.core.routine_delivery import QUIET_RUN_SENTENCE
from daimon.core.routine_files import file_key
from daimon.core.stores import identity, tenants, workflow_deliveries, workflow_runs, workflows
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.routines import create_routine
from daimon.core.stores.workflow_deliveries import DeliveryRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.state import TurnState
from daimon.core.turn_hold import TurnHold
from daimon.core.workflows import agent_step, engine, runs
from daimon.core.workflows.agent_step import (
    AUTHORING_TOOLS,
    AgentStepExecutor,
    session_tools,
    step_decider,
)
from daimon.core.workflows.brief import render_brief
from daimon.core.workflows.lanes import lane_key
from daimon.core.workflows.spec import AgentNode, node_hash
from daimon.testing.workflows import NOW, World, make_world
from mux.contracts.config import DEFAULT_BACKEND, ConfigRevision
from mux.contracts.ids import Provider
from mux.profiles import backend_selection
from sqlalchemy.ext.asyncio import AsyncSession

#: The checks `fire.admit.admit_place` owns: access, hold and origin.
OWNED = {"authorize", "routine_hold", "routine_origin", "lapsed_role"}
OWNER = "111"
HOME = "555"
STEP = {
    "a": {"kind": "agent", "agent": "helper", "instructions": "go", "at": "home", "next": "f"},
    "f": {"kind": "finish"},
}
GATED = TenantAccessPolicy(agent_rules={"helper": AgentRule(invoker_role_ids=("123",))})


def test_only_admit_place_runs_the_access_hold_and_origin_checks() -> None:
    for module in (run, lane_turn, agent_step):
        tree = ast.parse(Path(_file(module)).read_text())
        called = {
            node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", "")
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
        }
        assert not called & OWNED, f"{module.__name__} checks {called & OWNED} itself"
        # A step's place goes through `place.admit_step`, which calls `admit_place`.
        assert {"admit_place", "admit_step"} & called or module is agent_step, module.__name__


def _file(module: ModuleType) -> str:
    assert module.__file__ is not None
    return module.__file__


def _member(roles: tuple[str, ...] = (), *, known: bool = True) -> CachedMembershipResolver:
    async def fetch(*_args: object) -> Membership:
        return Membership(is_member=True if known else None, role_ids=roles)

    return CachedMembershipResolver(fetch)


async def _world(
    db_session: AsyncSession, nodes: dict[str, Any] = STEP, policy: TenantAccessPolicy | None = None
) -> World:
    """A workflow homed in a Discord channel, its owner linked there as `OWNER`."""
    world = await make_world(db_session, nodes, "a", home=HOME, workspace_id="guild-1")
    async with world.sm.begin() as s:
        await identity.create_platform_principal(
            s, tenant_id=world.tenant_id, platform="discord", external_id=OWNER,
            account_id=world.owner,
        )  # fmt: skip
        if policy is not None:
            await set_access_policy(s, tenant_id=world.tenant_id, policy=policy)
    return world


def _lane(
    world: World, monkeypatch: pytest.MonkeyPatch, resolver: CachedMembershipResolver | None
) -> HeadlessLaneTurn:
    async def resolved(*_a: object, **_kw: object) -> object:
        return SimpleNamespace(environment_name=None)

    monkeypatch.setattr(lane_turn, "resolve_agent", AsyncMock(return_value="agent_a"))
    monkeypatch.setattr(lane_turn, "resolve_environment", AsyncMock(return_value="env_1"))
    monkeypatch.setattr(lane_turn, "resolve", resolved)
    return HeadlessLaneTurn(
        SimpleNamespace(),  # type: ignore[arg-type]
        world.sm,
        world.settings,
        SimpleNamespace(agent_name=None),  # type: ignore[arg-type]
        new_resolver_cache(),
        membership_resolver=resolver,
    )


async def _work(world: World, **start: Any) -> runs.StepWork:
    """Step `a` of a new run, as its executor would get it."""
    claimed = await world.claim((await world.run(**start)).id, "a")
    seen: list[runs.StepWork] = []

    async def capture(work: runs.StepWork) -> engine.Outcome:
        seen.append(work)
        return engine.Failed("fatal", "captured")

    await runs.execute(world.sm, world.settings, {"agent": capture}, claimed, clock=lambda: NOW)
    return seen[0]


async def _drive(world: World, lane: HeadlessLaneTurn) -> uuid.UUID:
    """One run to its end through the loops; a minute passes per clock read."""
    ticks = iter(range(1000))

    def clock() -> datetime:
        return NOW + timedelta(minutes=next(ticks))

    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=clock)
    loop = WorkflowEngine(world.sm, world.settings, {"agent": executor}, owner="w1", clock=clock)
    run_id = (await world.run()).id
    for _ in range(10):
        await run_once(loop)
        if (await world.get(run_id)).status != "running":
            break
    return run_id


async def _notices(world: World) -> list[DeliveryRow]:
    async with world.sm() as s:
        rows = await workflow_deliveries.unsent_routine_posts(s, world.workflow_id)
    return [r for r in rows if r.kind == "notice"]


async def test_lapsed_role_fails_run(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A routine paused and DMed a card; the step fails the run, told once per streak."""
    world = await _world(db_session, policy=GATED)
    lane = _lane(world, monkeypatch, _member())
    first, second = await _drive(world, lane), await _drive(world, lane)
    for run_id in (first, second):
        got = await world.get(run_id)
        assert (got.status, got.failure_reason) == ("failed", "run_as_lapsed"), got
    async with world.sm() as s:
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert flow is not None and flow.status == "active", "the workflow is not paused"
    [notice] = await _notices(world)
    assert notice.target["channel_id"] == HOME, "one notice, at home"


async def test_membership_wait_retries(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A routine waited quietly for the next fire; the step retries, then fails loudly."""
    world = await _world(db_session, policy=GATED)
    run_id = await _drive(world, _lane(world, monkeypatch, _member(known=False)))
    step = (await world.steps(run_id))["a"]
    async with world.sm() as s:
        tries = await workflow_runs.list_attempts(s, step.id)
    assert [a.error_class for a in tries] == ["retryable", "retryable"], "retried before failing"
    assert (await world.get(run_id)).failure_reason == "membership_unavailable"


async def test_dm_routine_runs_headless_private(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Shape B: no place, personal memory, and a DM to post its result to."""
    nodes = {
        "a": {"kind": "agent", "agent": "helper", "instructions": "go", "memory": "personal",
              "next": "p"},
        "p": {"kind": "post", "to": "run_as", "message": "${{ steps.a.summary }}", "next": "f"},
        "f": {"kind": "finish"},
    }  # fmt: skip
    world = await _world(db_session, nodes)
    monkeypatch.setattr(lane_turn, "open_discord_dm", AsyncMock(return_value="777"))
    place = await _lane(world, monkeypatch, None).admit(await _work(world))
    assert not isinstance(place, engine.Failed), place
    assert (place.where, place.may_post, place.dm_channel) == (None, False, "777")
    assert place.admitted is not None and place.admitted.channel_id is None, "admitted unplaced"


PRIVATE = {
    "a": {"kind": "agent", "agent": "helper", "instructions": "go", "memory": "personal",
          "next": "f"},
    "f": {"kind": "finish"},
}  # fmt: skip


async def test_a_step_with_no_place_is_admitted_at_home(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Checked as a routine at home would be (home sealed since the run started); an
    unlinked run-as person can't be checked."""
    world = await _world(db_session, PRIVATE)
    work = await _work(world)
    sealed = TenantAccessPolicy(channel_rules={HOME: ChannelRule(readers="own", writers="own")})
    async with world.sm.begin() as s:
        await set_access_policy(s, tenant_id=world.tenant_id, policy=sealed)
    ran = SimpleNamespace(name="helper", metadata={})
    monkeypatch.setattr(lane_turn, "retrieve_agent", AsyncMock(return_value=ran))
    got = await _lane(world, monkeypatch, None).admit(work)
    assert isinstance(got, engine.Failed) and got.error_class == "gate", got
    unlinked = await make_world(db_session, PRIVATE, "a", home=HOME, workspace_id="guild-2")
    got = await _lane(unlinked, monkeypatch, None).admit(await _work(unlinked))
    assert isinstance(got, engine.Failed) and got.reason == "run_as_unlinked", got


@pytest.mark.parametrize("pool_timeout", [False, True])
async def test_a_record_agent_step_that_would_answer_on_claude_is_refused_in_words(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, pool_timeout: bool
) -> None:
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.core.workflows.step_errors import classify_step_error
    from daimon.testing.db import fail_agent_checkout
    from sqlalchemy.exc import TimeoutError as PoolTimeoutError

    world = await _world(db_session, policy=GATED if pool_timeout else None)
    lane = _lane(world, monkeypatch, _member(("123",)) if pool_timeout else None)
    monkeypatch.setattr(lane_turn, "resolve_agent", AsyncMock(return_value="sh_agent_helper"))
    work = await _work(world)
    if pool_timeout:
        monkeypatch.setattr(SelfHostedAgents, "owns", AsyncMock(return_value=True))
        error = PoolTimeoutError()
        checkouts = fail_agent_checkout(monkeypatch, "retrieve", error)
        with pytest.raises(Exception) as raised:
            await lane.admit(work)
        assert checkouts == ["retrieve"]
        failed = classify_step_error(raised.value, site="workflow.runs.execute.agent")
        assert (failed.error_class, failed.reason) == ("retryable", "transient")
        assert engine.retry_delay_s(work.node, 1, failed) == 20
        assert raised.value is error
        return

    got = await lane.admit(work)
    assert isinstance(got, engine.Failed) and got.reason == "backend_unsupported", got
    assert got.message.startswith("helper is one of Daimon's own agents"), got


async def _allow(_call: ToolCall) -> ToolConfirmationResult:
    return ToolConfirmationResult(allow=True)


async def test_step_cannot_edit_routines() -> None:
    attempt = uuid.uuid4()
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": "allow"})
    decide = step_decider(
        node, attempt_id=attempt, policy=ToolSafetyPolicy(), writes="allow", propose=None
    )(PolicyApproval(decide=_allow)).decide
    tools = sorted(t for t in AUTHORING_TOOLS if "routine" in t)
    assert len(tools) == 5, tools
    for tool in tools:
        call = ToolCall(
            tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="call_tool",
            input={"name": tool, "arguments": {}},
        )  # fmt: skip
        assert not (await decide(call)).allow, tool
    # The reshaped tools, by the part each call stands for: making or changing a routine is
    # refused; a reminder, a list and a look are not.
    reshaped: list[tuple[str, dict[str, object], bool]] = [
        ("schedule", {"every": "0 9 * * 1"}, False),
        ("schedules", {"action": "pause"}, False),
        ("schedules", {"action": "remove", "kind": "routine"}, False),
        ("schedule", {"at": "2026-12-01T09:00:00+00:00"}, True),
        ("schedules", {"action": "list"}, True),
        ("schedules", {"action": "show", "id": "the digest"}, True),
    ]
    for tool, arguments, allowed in reshaped:
        for call in (
            ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=tool, input=arguments),
            ToolCall(
                tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="call_tool",
                input={"name": tool, "arguments": arguments},
            ),
        ):  # fmt: skip
            assert (await decide(call)).allow is allowed, (tool, arguments)


async def test_brief_carries_place_facts(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """What a routine's controls said: where it works, whether it posts, the quiet line."""
    nodes = {"a": STEP["a"] | {"can_finish_early": True}, "f": STEP["f"]}
    world = await _world(db_session, nodes)
    work = await _work(world)
    place = await _lane(world, monkeypatch, None).admit(work)
    assert not isinstance(place, engine.Failed), place
    node = work.node
    assert isinstance(node, AgentNode)
    brief = render_brief(
        work.spec, "a", node, run_number=1, attempt=1, attempt_id=uuid.uuid4(), context={},
        inputs={}, untrusted_source=None, place=place,
    )  # fmt: skip
    for line in (
        f"You work in {HOME}. You may post there yourself when the instructions say so;",
        "then Daimon does not post your result again.",
        QUIET_RUN_SENTENCE.strip(),
        "A plain final reply also completes this step",
    ):
        assert line in brief, line


class _Store:
    """What a routine fire recorded of its refusal."""

    def __init__(self) -> None:
        self.seen: list[tuple[str, str]] = []

    async def refuse(self, _s: object, reason: str, *, tell: bool = True, **_kw: object) -> None:
        self.seen.append(("refuse" if tell else "wait", reason))

    async def pause_for_lapsed_role(self, _s: object, *, error: str) -> bool:
        self.seen.append(("lapsed", error))
        return False


#: Per refusal reason: the policy, the owner's membership, and what else is off.
REFUSALS: dict[str, tuple[TenantAccessPolicy | None, CachedMembershipResolver | None, str]] = {
    "tenant_archived": (None, None, "archived"),
    "owner_lacks_agent_role": (GATED, _member(), ""),
    "membership_unavailable": (GATED, _member(known=False), ""),
    "runs_elsewhere": (TenantAccessPolicy(agent_rules={"helper": AgentRule(runs_in=("999",))}), None, ""),
    "bot_access_unavailable": (None, None, "bot"),
}  # fmt: skip


@pytest.mark.parametrize("reason", list(REFUSALS))
async def test_a_routine_and_an_agent_step_at_its_place_get_one_verdict(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, reason: str
) -> None:
    """Each refusal is the routine's: a wait retries, a lapsed role fails as `run_as_lapsed`."""
    policy, resolver, off = REFUSALS[reason]
    world = await _world(db_session, policy=policy)
    work = await _work(world)
    async with world.sm.begin() as s:
        row = await create_routine(
            s, tenant_id=world.tenant_id, created_by_user_id=OWNER, agent_id="agent_a",
            agent_name="helper", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="go",
            destination_kind="channel", destination_id=HOME, channel_id=HOME,
        )  # fmt: skip
    if off == "archived":
        await tenants.set_provision_status(world.sm, tenant_id=world.tenant_id, archive=True)
    if off == "bot":
        monkeypatch.setattr(admit, "_bot_locked_out", AsyncMock(return_value=True))
    store = _Store()
    deps = FireDeps(
        client=SimpleNamespace(),  # type: ignore[arg-type]
        sm=world.sm, settings=world.settings,
        deployment_default=SimpleNamespace(agent_name=None),  # type: ignore[arg-type]
        resolver_cache={},  # type: ignore[arg-type]
        membership_resolver=resolver, turn_deps=lambda: None,  # type: ignore[arg-type, return-value]
        send_dm=None, dm_open=AsyncMock(return_value=True), owner_granted=AsyncMock(return_value=True),
    )  # fmt: skip
    await fire_turn(routine_subject(row), cast("FireStore", store), deps)
    [(kind, said)] = store.seen
    expected = {
        "refuse": engine.Failed("gate", "", said),
        "wait": engine.Failed("retryable", said, said),
        "lapsed": engine.Failed("gate", "", "run_as_lapsed"),
    }[kind]
    got = await _lane(world, monkeypatch, resolver).admit(work)
    assert isinstance(got, engine.Failed), got
    assert (got.error_class, got.reason) == (expected.error_class, expected.reason), (kind, got)
    assert said == reason or kind == "lapsed" and reason == "owner_lacks_agent_role", said


@pytest.mark.parametrize(("roles", "held"), [(("900",), False), ((), True)])
async def test_a_routine_into_a_team_room_is_held_unless_its_owner_is_internal(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, roles: tuple[str, ...], held: bool
) -> None:
    """A team room is open for its internal people only. A routine saved by a person who
    has no internal role now runs held to the room, as it did before the room was marked."""

    async def on(*_args: object, **_kw: object) -> str:
        return "on"

    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", on)
    world = await _world(db_session, policy=TenantAccessPolicy(internal_role_ids=("900",)))
    async with world.sm.begin() as s:
        await publish_facts(
            s,
            tenant_id=world.tenant_id,
            rooms={HOME: StoredRoom(RoomFacts(False, False, team_by_mark=True))},
            now=datetime.now(UTC),
            fresh_until=datetime.now(UTC) + timedelta(hours=1),
        )
        row = await create_routine(
            s, tenant_id=world.tenant_id, created_by_user_id=OWNER, agent_id="agent_a",
            agent_name="helper", cron_expr="0 9 * * *", timezone_="UTC", trigger_message="go",
            destination_kind="channel", destination_id=HOME, channel_id=HOME,
        )  # fmt: skip
    verdict = await admit.admit_place(
        routine_subject(row), admit.AdmitReads(world.sm, world.settings, _member(roles))
    )
    assert isinstance(verdict, admit.Admitted), verdict
    assert verdict.hold == (TurnHold("discord", HOME, client=False) if held else None)


async def test_a_held_workflow_refuses_mail_at_admission_and_in_the_refusal_list(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value
    from daimon.core.workflows import place, service
    from daimon.core.workflows.access import Who
    from daimon.core.workflows.preflight import Place

    nodes = {
        "a": STEP["a"]
        | {
            "tools": ["daimon-mcp/lead_intake_read_source", "daimon-mcp/lead_intake_decide"],
            "session": "fresh",
        },
        "f": STEP["f"],
    }
    world = await _world(db_session, nodes, TenantAccessPolicy(internal_role_ids=("900",)))
    async with world.sm.begin() as s:
        await set_feature_value(
            s,
            tenant_id=world.tenant_id,
            target=FeatureTarget("workspace"),
            key="audience_hold",
            value="on",
            set_by=None,
            surface="chat",
        )
        await publish_facts(
            s,
            tenant_id=world.tenant_id,
            rooms={HOME: StoredRoom(RoomFacts(False, False, team_by_mark=True))},
            now=datetime.now(UTC),
            fresh_until=datetime.now(UTC) + timedelta(hours=1),
        )
        workflow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
    assert workflow is not None
    work = await _work(world)
    node = work.spec.nodes["a"]
    assert isinstance(node, AgentNode)
    subject = place.workflow_subject(
        workflow,
        node,
        home=HOME,
        run_as=OWNER,
        agent_name="helper",
        agent_id="",
        platform="discord",
    )
    reads = admit.AdmitReads(world.sm, world.settings, _member())
    verdict = await place.admit_step(node, subject, reads)
    assert isinstance(verdict, admit.Refused)
    assert verdict.reason == "mail_step_held"
    assert (
        verdict.error
        == "This step is closed, but its channel is limited to itself, so it can't run. Move it to another channel."
    )
    assert verdict.error == place.MAIL_HELD
    quiet = await place.admit_step(node.model_copy(update={"tools": []}), subject, reads)
    assert isinstance(quiet, admit.Admitted)
    assert quiet == await admit.admit_place(subject, reads)
    env = service.Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    home = Place(
        world.tenant_id, workflow, work.spec, workflow.live_version or 0, "live", world.owner
    )
    async with world.sm() as session:
        refusals = await service._admission_refusals(  # pyright: ignore[reportPrivateUsage]
            env, session, home, "discord", probe=False
        )
    assert [(refusal.reason, refusal.message) for refusal in refusals] == [
        (
            "mail_step_held",
            "Step a: it is closed, but its channel is limited to itself. Move it to another channel.",
        )
    ]

    lane = _lane(world, monkeypatch, _member())
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed" and step.error_message == (
        "This step is closed, but its channel is limited to itself, so it can't run. "
        "Move it to another channel."
    )
    assert step.error_message == place.MAIL_HELD


@dataclass(frozen=True)
class _Admission:
    """The fields a provider step's turn reads of its admission."""

    agent: Any
    backend_revision: ConfigRevision
    channel_skills: tuple[Any, ...] = ()
    agent_skills: bool = True
    routine_sandbox_tools: bool = False
    backend: Any = None
    budget_channel_id: str | None = None


class _Outputs:
    """A provider session's workspace holding a file, and one over the upload limit."""

    session_id = "prov_ses"
    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    async def list_outputs(self) -> list[Any]:
        meta = SimpleNamespace(
            id="o1", filename="a.csv", mime_type="text/csv", size_bytes=3, max_read_bytes=None
        )
        return [
            meta,
            SimpleNamespace(**vars(meta) | {"filename": "big.zip", "size_bytes": 25_000_000}),
        ]

    async def read_output(self, _id: str) -> bytes:
        return b"a,b"


async def _provider_step(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    provider: Provider,
    *,
    resume: bool = False,
    refused: AdmissionDenied | None = None,
    world: World | None = None,
    mode: str = "live",
    before: LaneFiles | None = None,
    deciding: bool = False,
    declared: bool = False,
    lookup: bool = False,
    opted_in: bool = False,
) -> tuple[Any, dict[str, Any], dict[str, Any], runs.StepWork]:
    """Step `a` admitted at a place on `provider`, then one turn of it: what the turn returned,
    what its admission and its run were given, and the step."""
    from daimon.core.workflows.step_session_terms import for_step

    node = STEP["a"]
    if deciding:
        node = node | {
            "tools": ["daimon-mcp/lead_intake_read_source", "daimon-mcp/lead_intake_decide"],
            "session": "fresh",
        }
    if deciding and declared:
        node = node | {"contained": {"profile": "closed"}}
    if lookup:
        node = node | {
            **({"contained": {"profile": "lookup"}} if declared else {}),
            "tools": [
                "daimon-mcp/lead_intake_research_subject",
                "daimon-mcp/lead_intake_set_research",
            ],
            "session": "fresh",
        }
    world = world or await _world(db_session, {"a": node, "f": STEP["f"]})
    monkeypatch.setattr(admit, "place_provider", AsyncMock(return_value=provider))
    lane = _lane(world, monkeypatch, None)
    work = await _work(world, mode=mode)
    place = await lane.admit(work)
    assert not isinstance(place, engine.Failed) and place.admitted is not None, place
    assert place.admitted.native == provider, "the place's provider runs the step"
    revision = ConfigRevision.create(
        channel_ref(world.tenant_id, "discord", HOME),
        1,
        backend_selection(provider, model="local-model" if provider == "selfhosted" else None),
    )
    agent = SimpleNamespace(id="agent_a", name="helper", metadata={})
    admitted: dict[str, Any] = {}
    ran: dict[str, Any] = {}
    sessions: list[str] = []

    async def admit_turn(_deps: object, row: Any, **kw: Any) -> Any:
        admitted.update(kw, row=row, execution=current_intake_execution.get())
        if refused is not None:
            raise refused
        # The real admission applies the step's skills before it pins (`step`).
        return kw["step"](_Admission(agent, revision, routine_sandbox_tools=opted_in))

    async def run_turn(_deps: object, admission: _Admission, **kw: Any) -> ProviderRoutineRun:
        ran.update(kw, admission=admission, execution=current_intake_execution.get())
        await kw["on_session"]("prov_ses")
        if kw["on_outputs"] is not None:  # the lane before the turn: the same files
            await kw["on_outputs"](_Outputs())
        return ProviderRoutineRun("Done.", TurnState(content=[]), cast("Any", _Outputs()))

    async def on_session(sid: str) -> None:
        sessions.append(sid)

    deps = cast("Any", SimpleNamespace(sessionmaker=world.sm))
    provider_turn = ProviderLaneTurn(deps, admit=admit_turn, run=run_turn)
    lane = HeadlessLaneTurn(lane.client, lane.sm, lane.settings, lane.deployment_default,
                            lane.resolver_cache, provider=provider_turn)  # fmt: skip
    step = StepTurn(
        tools=session_tools(cast("AgentNode", work.node)), decide=lambda p: p, workflow_run_id=work.run.id,
        workflow_step_id=work.step.id, on_session=on_session, resume=resume, skills=("s1",),  # type: ignore[arg-type]
        before=before or LaneFiles(),
        session_terms=for_step(
            work.node, run_id=work.run.id, step_id=work.step.id,
            execution_id=lane_grant(work.run.id, runs.lane_of(work)),
        ),
    )  # fmt: skip
    reply = await lane(
        work, place=place, message="brief", session_id=None, step=step, policy=ToolSafetyPolicy()
    )
    ran_turn = bool(ran)
    assert sessions == (["prov_ses"] if ran_turn else []), "the attempt and lane keep the session"
    return reply, admitted, ran, work


@pytest.mark.parametrize("declared", [False, True], ids=["old-shape", "declared"])
@pytest.mark.parametrize("provider", ["openai", "gemini", "selfhosted"])
async def test_mail_deciding_step_refuses_other_provider_before_session(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, provider: Provider, declared: bool
) -> None:
    reply, admitted, ran, _ = await _provider_step(
        db_session, monkeypatch, provider, deciding=True, declared=declared
    )
    assert isinstance(reply, engine.Failed)
    assert reply.reason == "content_free_path_unsupported"
    assert "Nothing was read." in reply.message
    assert not admitted and not ran


@pytest.mark.parametrize("declared", [False, True], ids=["old-shape", "declared"])
@pytest.mark.parametrize("provider", ["gemini", "selfhosted"])
async def test_a_lookup_step_reaches_the_run_as_any_step_does(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, provider: Provider, declared: bool
) -> None:
    """No terms: it keeps its pinned skills and the lane's own scope. Nor does its web ask
    for a sandbox, so no grant is read for it. A declared one leaves its agent's skills out."""
    reply, admitted, ran, work = await _provider_step(
        db_session, monkeypatch, provider, lookup=True, declared=declared
    )
    assert not isinstance(reply, engine.Failed), reply
    assert ran["session_terms"] is None
    scope = workflow_scope_thread(work.run.id, runs.lane_of(work))
    assert (ran["scope_id"], admitted["scope_id"]) == (scope, scope)
    assert ran["admission"].channel_skills == ("s1",)
    assert ran["admission"].agent_skills is not declared
    # With no database behind it: asking for a grant would fail.
    no_database = cast("World", SimpleNamespace(sm=None, settings=None))
    lane = _lane(no_database, monkeypatch, None)
    assert await lane._sandbox(work, cast("Any", None)) is None  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("provider", ["openai", "gemini", "selfhosted"])
async def test_a_declared_lookup_step_never_starts_with_the_agent_s_built_ins_on(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, provider: Provider
) -> None:
    reply, _, ran, _ = await _provider_step(
        db_session, monkeypatch, provider, lookup=True, declared=True, opted_in=True
    )
    assert isinstance(reply, engine.Failed) and reply.error_class == "fatal", reply
    assert reply.message == (
        "This step's agent brings skills or tools a lookup step may not hold, so it did not start."
    )
    assert not ran


def test_unknown_mail_deciding_turn_path_refuses() -> None:
    refused = agent_step.content_free_path_refusal(True, profile="future_path")
    assert refused is not None and refused.reason == "content_free_path_unsupported"


def test_mail_decision_path_support_follows_provider_creator() -> None:
    for profile in ("openai.persistent_workspace", "selfhosted.loop", "gemini.inline_reuse"):
        refused = agent_step.content_free_path_refusal(True, profile=profile)
        assert refused is not None and refused.reason == "content_free_path_unsupported"
    assert agent_step.content_free_path_refusal(True, profile=None) is None


async def test_a_provider_step_is_billed_to_home_as_on_managed_agents(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Configured at its place, billed to its workflow's home: the budget channel a
    Managed Agents step's usage carries."""
    nodes = {"a": STEP["a"] | {"at": "C0OTHER"}, "f": STEP["f"]}
    world = await make_world(db_session, nodes, "a", platform="slack", home="C0HOME")
    async with world.sm.begin() as s:
        await identity.create_platform_principal(
            s, tenant_id=world.tenant_id, platform="slack", external_id="U1",
            account_id=world.owner,
        )  # fmt: skip
    _, admitted, ran, _ = await _provider_step(db_session, monkeypatch, "openai", world=world)
    assert admitted["row"].channel_id == "C0OTHER", "admitted where it works"
    assert ran["admission"].budget_channel_id == "C0HOME", "billed to home"


async def test_a_provider_step_runs_its_own_model_and_fails_only_where_it_is_not_offered(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The step's model is admitted with it (`step_revision`); a model its place's provider
    doesn't offer is refused there, in plain words, before any turn."""
    model = min(priced_claude_ids())  # one the run starts with, as its home is on Anthropic
    world = await _world(db_session, {"a": STEP["a"] | {"model": model}, "f": STEP["f"]})
    reply, admitted, ran, _ = await _provider_step(db_session, monkeypatch, "openai", world=world)
    assert admitted["model"] == model, "admission runs the step's own model"
    assert not isinstance(reply, engine.Failed) and ran, reply

    unoffered = AdmissionDenied(
        reason="backend_unsupported", cause="model_unavailable", provider="openai"
    )
    reply, _, ran, _ = await _provider_step(
        db_session, monkeypatch, "openai", world=world, refused=unoffered
    )
    assert isinstance(reply, engine.Failed) and reply.error_class == "gate", reply
    assert "isn't offered here" in reply.message and not ran, reply


async def test_a_provider_steps_first_turn_lists_its_lane_and_stages_none_of_what_it_held(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    saved: list[frozenset[str]] = []

    async def take(keys: frozenset[str]) -> None:
        saved.append(keys)

    before = LaneFiles(take=take)
    reply, _, _, _ = await _provider_step(db_session, monkeypatch, "gemini", before=before)
    assert saved == [{file_key("o1")}], "saved once, before the turn sends"
    assert reply.files == () and reply.dropped == (), "an earlier step's file, never this one's"


@pytest.mark.parametrize("provider", ["openai", "gemini"])
async def test_provider_step_runs_in_its_lane_on_the_places_provider(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, provider: Provider
) -> None:
    """Admitted as a provider routine at the step's place, run in its lane's own scope with
    the step's skills, under the run's credential; its files are staged."""
    reply, admitted, ran, work = await _provider_step(db_session, monkeypatch, provider)
    assert (admitted["owner"], admitted["refusal"]) == (OWNER, STEP_SHELL_NEEDS_GRANT), admitted
    assert admitted["row"].channel_id == HOME, "configured by the step's place"
    node = work.node
    assert isinstance(node, AgentNode)
    lane = lane_key(work.spec, work.step.node_id, node, work.step.visit)
    assert ran["scope_id"] == workflow_scope_thread(work.run.id, lane), ran
    assert (ran["prompt"], ran["reuse_existing"]) == ("brief", False), ran
    assert admitted["execution"] == ran["execution"], (
        "admitted inside the step's execution, so the pinned target carries its step tools"
    )
    execution = ran["execution"]
    assert isinstance(execution, WorkflowExecution) and execution == (
        work.run.id,
        lane_grant(work.run.id, lane),
    ), "the turn's Daimon credential carries the run and lane: its step's tools and decider"
    admission = ran["admission"]
    assert admission.backend_revision.backend == provider
    assert admission.channel_skills == ("s1",), "the step's pinned skills ride along"
    assert not isinstance(reply, engine.Failed) and reply.text == "Done.", reply
    assert reply.files is not None and [(f["filename"], f["staged"]) for f in reply.files] == [
        ("a.csv", True)
    ], "the file is staged while the provider session is live: `steps.<id>.files`"
    assert reply.dropped == (
        "`big.zip` (23.8 MB) was too large to keep, so the step went without it.",
    ), "a file over the upload limit is named in the run's words"


async def _granted_world(db_session: AsyncSession, draft: str) -> World:
    """A published built-ins grant on step `a`, whose agent is the default, left unpinned; the
    draft is as published, or has the step, the default agent or the home channel changed."""
    step = {"kind": "agent", "instructions": "go", "at": "home", "builtins": "read", "next": "f"}
    live = {"defaults": {"agent": "helper"}}
    world = await make_world(
        db_session, {"a": step, "f": STEP["f"]}, "a", home=HOME, workspace_id="guild-1",
        spec_fields=live,
    )  # fmt: skip
    async with world.sm.begin() as s:
        await identity.create_platform_principal(
            s, tenant_id=world.tenant_id, platform="discord", external_id=OWNER,
            account_id=world.owner,
        )  # fmt: skip
        pins = {
            "node_hash": "older"
            if draft == "changed"
            else node_hash(AgentNode.model_validate(step))
        }
        await publish_requests.add_grants(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, version=1,
            grants=[{"kind": "builtins", "node_id": "a", "pins": pins}], approved_by=world.owner,
            now=NOW,
        )  # fmt: skip
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None
        edits = {
            "default_agent": {"defaults": {"agent": "other"}},
            "home": {"home": {"channel": "777"}},
        }.get(draft, {})
        await workflows.save_draft(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
            base_revision=flow.draft_revision, spec=flow.draft_spec | edits, account_id=world.owner,
        )  # fmt: skip
        if draft == "home":
            await workflows.update_settings(
                s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
                home_channel_id="777",
            )  # fmt: skip
    return world


DRAFTS = ["as_granted", "changed", "default_agent", "home"]


@pytest.mark.parametrize("draft", DRAFTS)
async def test_a_test_runs_openai_step_holds_the_live_built_ins_grant_as_granted(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, draft: str
) -> None:
    """A test run's shell runs under the published step's built-ins grant, left unpinned; a
    step, default agent or home changed since then gets no sandbox, so only that step is
    refused, with the fix."""
    world = await _granted_world(db_session, draft)
    monkeypatch.setattr(lane_turn, "pin_at", AsyncMock(return_value="pin"))
    _, admitted, *_ = await _provider_step(
        db_session, monkeypatch, "openai", world=world, mode="test"
    )
    assert admitted["refusal"] == TEST_SHELL_NEEDS_GRANT, admitted
    assert (admitted["sandbox"] is not None) == (draft == "as_granted"), admitted
    async with world.sm() as s:
        (grant,) = await workflow_runs.live_grants(s, workflow_id=world.workflow_id, version=1)
    assert lane_turn.SANDBOX_PIN not in (grant.pins or {}), "a test run pins nothing"


@pytest.mark.parametrize("draft", [d for d in DRAFTS if d != "changed"])
async def test_a_test_runs_managed_agents_step_holds_the_grant_by_the_same_rule(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, draft: str
) -> None:
    """The Managed Agents path takes the sandbox from the same place admission does, so a
    draft with another default agent or home gets none there either."""
    world = await _granted_world(db_session, draft)
    monkeypatch.setattr(lane_turn, "pin_at", AsyncMock(return_value="pin"))
    monkeypatch.setattr(admit, "place_provider", AsyncMock(return_value=DEFAULT_BACKEND))
    place = await _lane(world, monkeypatch, None).admit(await _work(world, mode="test"))
    assert not isinstance(place, engine.Failed), place
    assert (place.sandbox is not None) == (draft == "as_granted"), place


async def test_provider_step_does_not_reattach_after_a_lost_worker(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deliberate difference: Managed Agents reattaches to a lost worker's turn; a provider
    turn can't be, so the attempt fails `retryable` (the executor's `_drive`) and the next
    attempt starts afresh."""
    with pytest.raises(RuntimeError, match=lane_turn.NO_REATTACH):
        await _provider_step(db_session, monkeypatch, "gemini", resume=True)


async def test_provider_step_refused_at_admission_fails_at_its_gate(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """OpenAI's shell without the step's built-ins grant: the step fails with the fix."""
    refused = AdmissionDenied(reason="backend_unsupported", detail=STEP_SHELL_NEEDS_GRANT)
    reply, *_ = await _provider_step(db_session, monkeypatch, "openai", refused=refused)
    assert isinstance(reply, engine.Failed), reply
    assert (reply.error_class, reply.reason) == ("gate", "backend_unsupported"), reply
    assert "Turn on built-in tools" in reply.message, reply
