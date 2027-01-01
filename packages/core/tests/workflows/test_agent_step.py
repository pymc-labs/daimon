"""Agent steps against the database, with a scripted agent in place of the lane's MA session."""

from __future__ import annotations

import asyncio
import functools
import io
import re
import subprocess
import uuid
import zipfile
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast, get_args

import anthropic
import httpx
import pytest
from anthropic.types.beta import FileMetadata
from anthropic.types.beta.sessions.beta_managed_agents_span_model_request_end_event import (
    BetaManagedAgentsSpanModelRequestEndEvent,
)
from anthropic.types.beta.sessions.beta_managed_agents_text_block import (
    BetaManagedAgentsTextBlock,
)
from daimon.core import usage_recording
from daimon.core._models import Account, Tenant, WorkflowAttempt, WorkflowLane, WorkflowStep
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.connector_relay import Connector, relay_verdict
from daimon.core.defaults.loader import split_frontmatter
from daimon.core.execution_grant import lane_grant
from daimon.core.headless_runner import StepTurn
from daimon.core.lead_intake_execution import (
    DECIDE_TOOL,
    READ_SOURCE_TOOL,
    RESEARCH_SUBJECT_TOOL,
    SET_RESEARCH_TOOL,
)
from daimon.core.mcp_server_url import session_mcp_url
from daimon.core.output_runtime import SessionOutput
from daimon.core.pricing import MODEL_PRICING
from daimon.core.routine_files import (
    LANE_UNLISTED,
    STEP_FILES_FAILED,
    STEP_FILES_UNREADABLE,
    file_key,
)
from daimon.core.skill_zip import build_skill_zip
from daimon.core.stores import (
    workflow_deliveries,
    workflow_proposals,
    workflow_runs,
    workflow_waits,
)
from daimon.core.stores import workflows as workflow_versions
from daimon.core.stores.agent_daimon_tools import enabled_daimon_tools
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
)
from daimon.core.turn.approvals import unattended_decider
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.turn.unattended import refuse_ungated_confirmation
from daimon.core.turn.unattended_capabilities import (
    ServerTool,
    StepTools,
    constrain_capabilities,
    recorded_offers,
    step_daimon_names,
)
from daimon.core.workflows import (
    agent_step,
    answers,
    brief,
    inbox,
    mail_step_storage,
    run_views,
    runs,
    service,
    step_tools,
    waits,
)
from daimon.core.workflows.access import Who
from daimon.core.workflows.agent_step import (
    OWN_TOOLS,
    AgentStepExecutor,
    CollectFiles,
    LaneReply,
    SkillText,
    StepFiles,
    brief_skills,
    file_refs,
    opens_files,
    pinned_skills,
    replied,
    running_step_tools,
    session_files,
    step_decider,
    step_policy,
    tools_of,
)
from daimon.core.workflows.engine import Failed, Unknown
from daimon.core.workflows.place import StepPlace
from daimon.core.workflows.preflight import Refusal, lookup_provider_refusal
from daimon.core.workflows.runs import StepWork
from daimon.core.workflows.service import Env
from daimon.core.workflows.spec import (
    AgentNode,
    Containment,
    ForEachNode,
    SchemaField,
    WriteScope,
    parse_spec,
)
from daimon.core.workflows.step_errors import Restart
from daimon.core.workflows.taint import SkillPin
from daimon.core.workflows.unattended import StepWrites, Writes
from daimon.testing import ma_agent
from daimon.testing.eventually import eventually
from daimon.testing.hang_limit import hang_limit
from daimon.testing.workflows import NOW, World, agents_with, make_world
from mux.contracts.config import BackendConfig
from mux.contracts.ids import Scope
from mux.profiles import PROFILES
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from mux.testing.drivers.anthropic.ma_models import ma_model_usage, ma_session
from pydantic import JsonValue
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .test_fan_out import each_of_state, retry, set_state, spend_caller, spent_caller

Agent = Callable[["Lane", StepWork, str], Awaitable[Failed | None]]
_ROOT = Path(__file__).resolve().parents[4]


@dataclass
class Listing:
    """A lane session's outputs, as a lane turn lists them before its first send."""

    ids: list[str]
    session_id: str = "ses"
    skipped_output_entries: tuple[tuple[str, str], ...] = ()

    async def list_outputs(self) -> tuple[SessionOutput, ...]:
        return tuple(SessionOutput(f"file_{n}", n, "text/plain", 10) for n in self.ids)


@dataclass
class Lane:
    """A scripted agent: each turn runs the next script against the step tools."""

    world: World
    scripts: list[Agent]
    sessions: list[str | None] = field(default_factory=list[str | None])
    resumes: list[bool] = field(default_factory=list[bool])
    #: Each turn's message: a brief, an answer or a nudge.
    messages: list[str] = field(default_factory=list[str])
    attempt: uuid.UUID | None = None
    step: StepTurn | None = None
    steps: list[StepTurn] = field(default_factory=list[StepTurn])
    #: The turn's final reply and where it posted by itself, as a script leaves them.
    reply: LaneReply = field(default_factory=LaneReply)
    place: StepPlace = field(default_factory=StepPlace)
    #: The names of the files in the lane's session, which a script adds to.
    outputs: list[str] = field(default_factory=list[str])
    script_opens_session: bool = False

    def listed(self, sizes: dict[str, int] | None = None) -> CollectFiles:
        """The lane session's files as a step's end listing finds them."""

        async def files(session_id: str, earlier: Collection[str]) -> StepFiles:
            metas = [_meta(n, (sizes or {}).get(n, 10)) for n in self.outputs]
            return file_refs(metas, earlier)

        return files

    async def admit(self, work: StepWork) -> StepPlace | Failed:
        return self.place

    async def __call__(
        self,
        work: StepWork,
        *,
        place: StepPlace,
        message: str,
        session_id: str | None,
        step: StepTurn,
        policy: ToolSafetyPolicy,
    ) -> LaneReply | Failed:
        self.sessions.append(session_id)
        self.resumes.append(step.resume)
        self.messages.append(message)
        self.step = step
        self.steps.append(step)
        sid = session_id or f"ses_{len(self.sessions)}"
        await step.before.snapshot(cast("Any", Listing(self.outputs)) if session_id else None)
        if not self.script_opens_session:
            await step.on_session(sid)
        if found := re.search(r'step="([0-9a-f-]{36})"', message):
            self.attempt = uuid.UUID(found.group(1))
        assert work.step.started_at is not None
        if not self.script_opens_session:
            await self.bill(sid, f"evt_{len(self.sessions)}", work.step.started_at)
        failed = await self.scripts.pop(0)(self, work, message)
        return failed or self.reply

    async def bill(self, sid: str, event_id: str, at: datetime) -> None:
        assert self.step is not None
        await usage_recording.record_turn_usage(
            sessionmaker=self.world.sm,
            tenant_id=self.world.tenant_id,
            platform_user_id=None,
            managed_session_id=sid,
            model_id="claude-opus-4-7",
            event=BetaManagedAgentsSpanModelRequestEndEvent(
                id=event_id,
                is_error=False,
                model_request_start_id="start",
                model_usage=ma_model_usage(input_tokens=1000, output_tokens=100),
                processed_at=at + timedelta(seconds=30),
                type="span.model_request_end",
            ),
            pricing=MODEL_PRICING["claude-opus-4-7"],
            workflow_run_id=self.step.workflow_run_id,
        )

    async def call(self, act: Callable[[AsyncSession, step_tools.Grant], Awaitable[str]]) -> str:
        """What the MCP step tools do, as the run's owner."""
        assert self.attempt is not None, "the brief names the step"
        async with self.world.sm.begin() as s:
            g = await step_tools.grant(
                s,
                attempt_id=self.attempt,
                account_id=self.world.owner,
                tenant_id=self.world.tenant_id,
                lock=True,
            )
            return await act(s, g)


def completes(output: JsonValue, route: str | None = None) -> Agent:
    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        await lane.call(
            lambda s, g: step_tools.complete(
                s, g, output=output, summary="done", route=route, reason=None, now=NOW
            )
        )

    return agent


async def idle(lane: Lane, work: StepWork, message: str) -> None:
    """Ends the turn without a result."""


async def finishes_early(lane: Lane, work: StepWork, message: str) -> None:
    await lane.call(lambda s, g: step_tools.finish_early(s, g, summary="nothing new", now=NOW))


async def drive(
    world: World,
    run_id: uuid.UUID,
    lane: Lane,
    files: CollectFiles | None = None,
    tools: Any = None,
    skill_text: SkillText | None = None,
) -> None:
    """The steps loop by hand: claim each ready agent step and execute it."""
    for i in range(10):
        now = NOW + timedelta(minutes=i)
        executor = AgentStepExecutor(
            world.sm,
            world.settings,
            lane,
            collect_files=files,
            clock=lambda now=now: now,
            tools=tools,
            skill_text=skill_text,
        )
        ready = [k for k, s in (await world.steps(run_id)).items() if s.status == "ready"]
        if not ready:
            return
        claimed = await world.claim(run_id, ready[0], now)
        await runs.execute(
            world.sm, world.settings, {"agent": executor}, claimed, clock=lambda now=now: now
        )


COLLECT: dict[str, Any] = {
    "collect": {
        "kind": "agent",
        "instructions": "List the risky deals",
        "output": {"risky_count": {"type": "integer"}, "deals": {"type": "array"}},
        "can_finish_early": True,
        "next": "check",
    },
    "check": {
        "kind": "branch",
        "cases": [{"when": "${{ steps.collect.output.risky_count > 0 }}", "to": "write"}],
        "else": "quiet",
    },
    "write": {
        "kind": "agent",
        "instructions": "Write the digest",
        "inputs": {"deals": "${{ steps.collect.output.deals }}"},
        "output": {"digest": {"type": "string"}},
        "next": "done",
    },
    "done": {"kind": "finish", "output": "${{ steps.write.output }}"},
    "quiet": {"kind": "finish"},
}


async def test_agent_then_finish_records_output_cost_and_ledger(db_session: AsyncSession) -> None:
    world = await make_world(
        db_session,
        {
            "a": {
                "kind": "agent",
                "instructions": "Say hi",
                "output": {"greeting": {"type": "string"}},
                "next": "f",
            },
            "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
        },
        "a",
    )
    run = await world.run()
    lane = Lane(world, [completes({"greeting": "hi"})])
    await drive(world, run.id, lane)
    done = await world.get(run.id)
    step = (await world.steps(run.id))["a"]
    assert (done.status, step.output) == ("succeeded", {"greeting": "hi"}), f"{done}"
    assert step.cost_usd == done.cost_usd > 0, f"the turn's cost is on step and run: {step}"
    types = await world.verified(run.id)
    assert {"step.brief_sent", "step.output_recorded", "step.succeeded"} <= set(types), types
    async with world.sm() as s:
        state = run_views.project(await run_views.event_views(s, done))
    [a] = [x for x in state.steps if x.key == "a"]
    assert a.attempts[-1].session, "the step shows the agent session it ran in"


async def test_digest_continues_the_main_lane_through_a_branch(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    lane = Lane(
        world,
        [completes({"risky_count": 1, "deals": ["Acme"]}), completes({"digest": "Acme: call"})],
    )
    await drive(world, run.id, lane)
    done = await world.get(run.id)
    steps = await world.steps(run.id)
    assert (done.status, done.outcome) == ("succeeded", "completed"), f"{done}"
    assert lane.sessions == [None, "ses_1"], f"write continues collect's session: {lane.sessions}"
    assert steps["collect"].cost_usd > 0 and steps["write"].cost_usd > 0, "each step has its cost"
    assert done.cost_usd == steps["collect"].cost_usd + steps["write"].cost_usd, f"{done}"
    await world.verified(run.id)
    async with world.sm() as s:
        state = run_views.project(await run_views.event_views(s, done))
    lanes = {x.key: x.lane for x in state.steps if x.key in ("collect", "write")}
    assert set(lanes.values()) == {steps["collect"].lane}, f"step.started names the lane: {lanes}"
    assert [(x.id, x.session) for x in state.lanes] == [(steps["collect"].lane, "ses_1")], (
        f"the run lists its one lane with the session its first brief opened: {state.lanes}"
    )


async def test_a_steps_files_are_the_new_ones_its_session_made(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    lane = Lane(
        world,
        [completes({"risky_count": 1, "deals": ["Acme"]}), completes({"digest": "Acme: call"})],
    )
    made: list[dict[str, JsonValue]] = []

    async def files(session_id: str, earlier: Collection[str]) -> StepFiles:
        made.append({"file_id": f"file_{len(made)}", "filename": "chart.png"})
        return StepFiles([f for f in made if file_key(str(f["file_id"])) not in earlier])

    await drive(world, run.id, lane, files)
    steps = await world.steps(run.id)
    assert [f["file_id"] for f in steps["collect"].files] == ["file_0"], steps["collect"]
    assert [f["file_id"] for f in steps["write"].files] == ["file_1"], "only the new file"


def _meta(name: str, size: int = 10) -> FileMetadata:
    return FileMetadata(
        id=f"file_{name}",
        created_at=NOW - timedelta(seconds=5),  # the Files API clock runs behind Daimon's
        filename=name,
        mime_type="text/plain",
        size_bytes=size,
        type="file",
    )


async def test_a_step_leaves_a_warning_for_each_file_it_could_not_keep(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()

    async def makes(lane: Lane, work: StepWork, message: str) -> None:
        lane.outputs += ["big.zip", *(f"f{n}.txt" for n in range(11))]
        await completes({"risky_count": 1, "deals": []})(lane, work, message)

    lane = Lane(world, [makes, completes({"digest": "x"})])
    await drive(world, run.id, lane, lane.listed({"big.zip": 300 * 1024 * 1024}))
    steps = await world.steps(run.id)
    assert len(steps["collect"].files) == 10, "the cap still holds"
    assert steps["write"].files == [], "the next step on the lane adopts none of them"
    assert [w["message"] for w in await world.warnings()] == [
        "`big.zip` (300 MB) was too large to keep, so the step went without it.",
        "Kept 10 of the 11 files this step made, the most a step keeps.",
    ], "and warns about them once"
    async with world.sm() as s:
        done = await list_events(s, run.id, types=["step.succeeded"])
        saved = await workflow_runs.files_before(s, steps["write"].id)
    assert done and not any(e.data for e in done), "no reader sees which files a step made"
    assert saved is not None and file_key("file_big.zip") in saved, "kept by key"
    assert not any("big" in k for k in saved), "never by id, which can spell a path"


HANDLED: dict[str, Any] = {
    "a": {
        "kind": "agent",
        "instructions": "Write the report",
        "output": {"rows": {"type": "integer"}},
        "on_error": "h",
        "next": "done",
    },
    "h": {
        "kind": "agent",
        "instructions": "Say the report failed",
        "output": {"note": {"type": "string"}},
        "next": "done",
    },
    "done": {"kind": "finish"},
}


async def test_a_handler_takes_none_of_the_files_its_failed_step_made(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, HANDLED, "a")
    run = await world.run()

    async def writes(lane: Lane, work: StepWork, message: str) -> None:
        lane.outputs.append("report.csv")

    lane = Lane(world, [writes, idle, completes({"note": "a failed"})])
    await drive(world, run.id, lane, lane.listed())
    steps = await world.steps(run.id)
    assert lane.sessions[-1] == "ses_1", "h continues a's session"
    assert (steps["a"].status, steps["h"].files) == ("failed", []), "h takes nothing of a's"


async def test_a_retry_takes_the_files_its_failed_attempt_made(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()

    async def writes_then_drops(lane: Lane, work: StepWork, message: str) -> Failed:
        lane.outputs.append("draft.csv")
        return Failed("retryable", "The provider dropped the turn.")

    lane = Lane(world, [writes_then_drops, completes({"risky_count": 0, "deals": []})])
    await drive(world, run.id, lane, lane.listed())
    collect = (await world.steps(run.id))["collect"]
    assert lane.sessions == [None, "ses_1"], "the retry lists the session its attempt made"
    assert [f["filename"] for f in collect.files] == ["draft.csv"], "and keeps its own file"


async def test_redriving_an_archived_lane_opens_a_fresh_agent_session(
    db_session: AsyncSession,
) -> None:
    world = await make_world(
        db_session,
        {
            "a": {"kind": "agent", "instructions": "Write the report", "next": "finish"},
            "finish": {"kind": "finish"},
        },
        "a",
    )
    run = await world.run()

    async def fails(lane: Lane, work: StepWork, message: str) -> Failed:
        return Failed("fatal", "Stopped before completing the report.")

    lane = Lane(world, [fails, completes({})])
    await drive(world, run.id, lane)
    assert (await world.get(run.id)).status == "failed"
    async with world.sm.begin() as s:
        assert (
            await workflow_runs.archive_retryable_lanes(s, tenant_id=world.tenant_id, dry_run=False)
            == 1
        )
        archived = await s.scalar(select(WorkflowLane).where(WorkflowLane.run_id == run.id))
        assert archived is not None
        assert (archived.status, archived.session_id) == ("archived", "ses_1")

    redriven = await runs.redrive(
        world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
    )
    assert not isinstance(redriven, Refusal), redriven
    await drive(world, run.id, lane)
    assert lane.sessions == [None, None], "the retried step receives no old session"
    done = await world.get(run.id)
    assert done.status == "succeeded", done


@pytest.mark.parametrize("session", ["main", "fresh"])
async def test_a_retried_item_continues_its_own_conversation_when_the_list_changed(
    db_session: AsyncSession, session: str
) -> None:
    nodes = each_of_state()
    nodes["each"]["do"]["session"] = session
    world = await make_world(db_session, nodes, "each")
    await set_state(world, names=["Acme", "Globex"])
    run = await world.run()

    async def fails(lane: Lane, work: StepWork, message: str) -> Failed:
        return Failed("fatal", "Stopped before the end.")

    lane = Lane(world, [fails, completes({}), completes({})])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)

    async def work_item(key: str) -> None:
        claimed = await world.claim(run.id, key)
        await runs.execute(
            world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
        )

    await work_item("each[0]")
    await set_state(world, names=["Umbrella", "Initech"])
    await retry(world, run.id)
    await work_item("each[0]")
    await work_item("each[1]")
    items = await world.items(run.id)
    assert [items[f"each[{i}]"].inputs for i in (0, 1)] == [
        {"item": "Acme", "index": 0},
        {"item": "Globex", "index": 1},
    ]
    assert lane.sessions == [None, "ses_1", None], "the retry goes on in its own conversation"
    named = [
        [n for n in ("Acme", "Globex", "Umbrella", "Initech") if n in m] for m in lane.messages
    ]
    assert named == [["Acme"], ["Acme"], ["Globex"]], "each brief is about its row's item"
    assert (await world.get(run.id)).status == "succeeded"


async def test_a_step_in_flight_with_no_snapshot_keeps_out_only_what_earlier_steps_hold(
    db_session: AsyncSession,
) -> None:
    """A step that sent before its lane was ever listed (a deploy) takes no snapshot then."""
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    claimed = await world.claim(run.id, "collect")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None
        await workflow_runs.set_attempt_session(s, attempt_id=attempt.id, session_id="s", now=NOW)
    lane = Lane(world, [completes({"risky_count": 0, "deals": []})], outputs=["mine.csv"])
    executor = AgentStepExecutor(world.sm, world.settings, lane, collect_files=lane.listed())
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    collect = (await world.steps(run.id))["collect"]
    assert lane.steps[0].before.take is None, "a later list would hold its own files"
    assert [f["filename"] for f in collect.files] == ["mine.csv"], "it keeps its own"
    async with world.sm() as s:
        saved = await workflow_runs.files_before(s, claimed.step.id)
    assert saved == [LANE_UNLISTED], "and every retry, which knows the lane was never listed"


async def test_a_provider_steps_turns_each_list_its_files_so_it_keeps_and_warns_once(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    lane = Lane(world, [idle, completes({"risky_count": 0, "deals": []})])
    refs: tuple[dict[str, JsonValue], ...] = tuple(
        {"file_id": f"f{n}", "filename": f"f{n}.txt"} for n in range(8)
    )
    lane.reply = LaneReply(files=refs, dropped=("`huge.bin` was too large to keep.",))

    await drive(world, run.id, lane)
    assert len(lane.sessions) == 2, "a nudge turn after the first"
    assert (await world.steps(run.id))["collect"].files == list(refs), "each file once"
    assert [w["message"] for w in await world.warnings()] == ["`huge.bin` was too large to keep."]


async def test_a_step_whose_files_could_not_be_listed_says_so() -> None:
    error = {"type": "error", "error": {"type": "invalid_request_error", "message": "no"}}
    client = build_fake_anthropic(lambda request: httpx.Response(400, json=error))
    got = await session_files(client, "ses_1")
    assert got == StepFiles([], (STEP_FILES_FAILED,)), "a run warning, never a silent loss"


async def test_a_provider_step_on_a_shared_lane_skips_the_files_earlier_steps_made(
    db_session: AsyncSession,
) -> None:
    """Its first turn lists the lane's whole session, so it is told what `collect` made."""
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    ref: dict[str, JsonValue] = {"file_id": "staged_1", "filename": "a.txt"}

    async def makes(lane: Lane, work: StepWork, message: str) -> None:
        lane.outputs += ["a", "b"]
        lane.reply = LaneReply(files=(ref,), dropped=("`b` was too large.",))
        await completes({"risky_count": 1, "deals": []})(lane, work, message)

    async def writes(lane: Lane, work: StepWork, message: str) -> None:
        lane.reply = LaneReply(files=())
        await completes({"digest": "x"})(lane, work, message)

    lane = Lane(world, [makes, writes])
    await drive(world, run.id, lane)
    assert lane.steps[0].before.keys == frozenset(), "nothing came before `collect`"
    assert lane.steps[1].before.keys == {file_key(i) for i in ("file_a", "file_b", "staged_1")}, (
        "`write` stages none of them"
    )


@pytest.mark.parametrize("failure", [STEP_FILES_FAILED, STEP_FILES_UNREADABLE])
async def test_a_later_turn_whose_file_collection_failed_keeps_earlier_staged_files(
    db_session: AsyncSession,
    failure: str,
) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    refs: tuple[dict[str, JsonValue], ...] = tuple(
        {"file_id": f"f{n}", "filename": f"f{n}.txt"} for n in range(3)
    )

    async def stages(lane: Lane, work: StepWork, message: str) -> None:
        lane.reply = LaneReply(files=refs)

    async def fails_to_list(lane: Lane, work: StepWork, message: str) -> None:
        lane.reply = LaneReply(files=(), dropped=(failure,))
        await completes({"risky_count": 0, "deals": []})(lane, work, message)

    await drive(world, run.id, Lane(world, [stages, fails_to_list]))
    assert (await world.steps(run.id))["collect"].files == list(refs), "the earlier files stay"
    assert [w["message"] for w in await world.warnings()] == [failure]


async def test_finish_early_ends_the_run_with_nothing_to_do(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    await drive(world, run.id, Lane(world, [finishes_early]))
    done = await world.get(run.id)
    assert (done.status, done.outcome) == ("succeeded", "nothing_to_do"), f"{done}"
    assert "write" not in await world.steps(run.id), "the rest of the run never starts"
    await world.verified(run.id)


async def test_a_quiet_finish_is_nothing_to_do(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    await drive(world, run.id, Lane(world, [completes({"risky_count": 0, "deals": []})]))
    done = await world.get(run.id)
    assert (done.status, done.outcome) == ("succeeded", "nothing_to_do"), f"{done}"


async def test_no_result_gets_one_nudge_then_fails(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    lane = Lane(world, [idle, completes({"risky_count": 0, "deals": []})])
    await drive(world, run.id, lane)
    assert (await world.get(run.id)).status == "succeeded", "the nudge turn's result counts"
    assert lane.sessions == [None, "ses_1"], "the nudge goes to the same session"
    assert "step.nudged" in await world.verified(run.id), "the nudge is on the ledger"

    again = await world.run()
    await drive(world, again.id, Lane(world, [idle, idle]))
    failed = await world.get(again.id)
    step = (await world.steps(again.id))["collect"]
    assert (failed.status, step.error_class) == ("failed", "contract"), f"{failed} {step}"
    assert step.error_message and "risky_count, deals" in step.error_message, "names the fields"


async def test_the_nudge_stops_when_the_callers_budget_is_spent_mid_turn(
    db_session: AsyncSession,
) -> None:
    """R1: the recheck before a nudge reads the calling chain's budget, not only the run's."""
    nodes = {
        "a": COLLECT["collect"] | {"session": "fresh", "next": "f"},
        "f": {"kind": "finish"},
    }
    world, parent, child = await spent_caller(db_session, nodes, "a")

    async def caller_spends(lane: Lane, work: StepWork, message: str) -> None:
        await spend_caller(world, parent)

    lane = Lane(world, [caller_spends, completes({"risky_count": 0, "deals": []})])
    await drive(world, child, lane)
    failed = await world.get(child)
    assert (failed.status, failed.failure_reason) == ("failed", "over_budget"), f"{failed}"
    assert lane.sessions == [None], "no nudge turn ran"
    async with world.sm() as s:
        left = await workflow_runs.get_lane(s, run_id=child, lane="fresh:a#1")
    assert left == "ses_1", "a retry continues it, even for a fresh step"


async def test_contract_errors_come_back_exact_and_are_capped(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    replies: list[str] = []

    async def wrong(lane: Lane, work: StepWork, message: str) -> None:
        for _ in range(3):
            replies.append(
                await lane.call(
                    lambda s, g: step_tools.complete(
                        s,
                        g,
                        output={"risky_count": "x"},
                        summary="",
                        route=None,
                        reason=None,
                        now=NOW,
                    )
                )
            )
        try:
            await lane.call(lambda s, g: step_tools.fail(s, g, reason="?", kind="other", now=NOW))
        except step_tools.StepRefused as err:
            replies.append(str(err))

    await drive(world, run.id, Lane(world, [wrong]))
    assert "output.risky_count must be a integer" in replies[0], replies
    assert "output.deals is missing" in replies[0], replies
    assert (await world.get(run.id)).status == "failed", "fail_step still records after rejections"


async def test_a_lost_worker_reattaches_to_its_session(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    claimed = await world.claim(run.id, "collect")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None
        await workflow_runs.set_attempt_session(
            s, attempt_id=attempt.id, session_id="ses_x", now=NOW
        )
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
    )
    lane = Lane(world, [completes({"risky_count": 0, "deals": []})])
    await drive(world, run.id, lane)
    assert (lane.sessions, lane.resumes) == (["ses_x"], [True]), "the same session, resumed"
    assert (await world.get(run.id)).status == "succeeded", "the reattached turn settles the step"


async def test_the_grant_refuses_other_people_and_finished_steps(db_session: AsyncSession) -> None:
    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    seen: list[str] = []

    async def stranger(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.attempt is not None
        async with world.sm() as s:
            for account in (uuid.uuid4(), world.owner):
                try:
                    await step_tools.grant(
                        s, attempt_id=lane.attempt, account_id=account, tenant_id=world.tenant_id
                    )
                    seen.append("granted")
                except step_tools.StepRefused:
                    seen.append("refused")
        await completes({"risky_count": 0, "deals": []})(lane, work, message)

    lane = Lane(world, [stranger])
    await drive(world, run.id, lane)
    assert seen == ["refused", "granted"], "only the run-as person holds the grant"
    try:
        await lane.call(lambda s, g: step_tools.fail(s, g, reason="late", kind="other", now=NOW))
        late = "granted"
    except step_tools.StepRefused:
        late = "refused"
    assert late == "refused", "a finished step's grant is gone"


async def _allow(call: ToolCall) -> ToolConfirmationResult:
    return ToolConfirmationResult(allow=True)


@pytest.mark.parametrize("only", [DECIDE_TOOL, RESEARCH_SUBJECT_TOOL])
async def test_a_refused_built_in_tool_is_named_without_a_server(only: str) -> None:
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "tools": [only]})
    decide = step_decider(
        node, attempt_id=uuid.uuid4(), policy=ToolSafetyPolicy(), writes="refuse", propose=None
    )(PolicyApproval(decide=_allow)).decide
    bash = ToolCall(tool_use_id="t", server_name=None, tool_name="bash")
    for refused in (await decide(bash), await refuse_ungated_confirmation(bash)):
        assert (refused.deny_message or "").startswith("Refused bash: ")


async def test_the_decider_holds_the_step_to_its_grant_tools_and_writes() -> None:
    attempt = uuid.uuid4()
    node = AgentNode.model_validate(
        {"kind": "agent", "instructions": "x", "tools": ["crm/search"], "writes": "propose"}
    )
    decide = step_decider(
        node, attempt_id=attempt, policy=ToolSafetyPolicy(), writes="propose", propose=None
    )(PolicyApproval(decide=_allow)).decide

    def daimon(tool: str, **args: object) -> ToolCall:
        return ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="call_tool",
            input={"name": tool, "arguments": args},
        )

    cases = {
        "own step": daimon("complete_step", step=str(attempt)),
        "other step": daimon("complete_step", step=str(uuid.uuid4())),
        "authoring": daimon("create_routine"),
        "workflow authoring": daimon("edit_workflow_draft"),
        "workflow run": daimon("run_workflow"),
        "unlisted": daimon("list_channels"),
        "write": ToolCall(tool_use_id="t", server_name="crm", tool_name="create_deal"),
        "read": ToolCall(tool_use_id="t", server_name="crm", tool_name="search"),
    }
    got = {k: (await decide(c)).allow for k, c in cases.items()}
    assert got == {
        "own step": True,
        "other step": False,
        "authoring": False,
        "workflow authoring": False,
        "workflow run": False,
        "unlisted": False,
        "write": False,
        "read": True,
    }, got


async def test_daimons_own_writes_follow_the_unattended_decision_and_its_reads_stay_trusted() -> (
    None
):
    """A post from a `writes: allow` step untrusted data can reach goes nowhere unreviewed."""
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": "allow"})

    def decide_as(writes: Writes, *, exposed: bool = False, test: bool = False):
        return step_decider(
            node,
            attempt_id=uuid.uuid4(),
            policy=ToolSafetyPolicy(),
            writes=writes,
            propose=None,
            exposed=exposed,
            test=test,
        )(PolicyApproval(decide=_allow)).decide

    def daimon(tool: str) -> ToolCall:
        return ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="call_tool",
            input={"name": tool, "arguments": {}},
        )

    post, read, plan = daimon("send_message"), daimon("list_channels"), daimon("update_plan")
    steps = {
        "trusted allow": (decide_as("allow"), True),
        "exposed allow": (decide_as("allow", exposed=True), False),
        # `policy` counts as no write at publish (`node_writes`): untrusted data steering it
        # leaves Daimon's own writes as refused as `allow`'s.
        "trusted policy": (decide_as("policy"), True),
        "exposed policy": (decide_as("policy", exposed=True), False),
        "refuse": (decide_as("refuse"), False),
        "test run": (decide_as("allow", test=True), False),
    }
    for name, (decide, sent) in steps.items():
        assert (await decide(post)).allow is sent, f"a Daimon-own write on a {name} step"
    for name, (decide, _) in steps.items():
        assert (await decide(read)).allow, f"a Daimon-own read stays trusted on a {name} step"
        assert (await decide(plan)).allow, f"the plan tool stays open on a {name} step"


async def test_a_scoped_call_goes_out_unwatched_only_when_its_arguments_fit() -> None:
    """`writes_to` lets a `writes: refuse` step update a page an earlier call created."""
    scopes = [
        WriteScope.model_validate(
            {
                "tool": "notes/update_page",
                "where": {"page_id": {"created_by": {"tool": "notes/create_page", "id": ".id"}}},
                "free": ["text"],
            }
        )
    ]
    policy = step_policy(ToolSafetyPolicy(enabled=True), "refuse", scopes)
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x"})
    approval = step_decider(
        node,
        attempt_id=uuid.uuid4(),
        policy=policy,
        writes="refuse",
        propose=None,
        scopes=scopes,
        paths={"notes/create_page": {".id"}},
        created={"notes/create_page": {"p0"}},
    )(PolicyApproval(decide=unattended_decider(policy)))

    async def sends(tool: str, **args: object) -> bool:
        call = ToolCall(tool_use_id="t", server_name="notes", tool_name=tool, input=args)
        return (await approval.decide(call)).allow

    assert await sends("update_page", page_id="p0", text="hi"), "an earlier step's page"
    assert not await sends("update_page", page_id="p1", text="hi"), "a page nobody made here"
    made = ToolUseBlock(
        kind="tool_use",
        id="c1",
        type="agent.mcp_tool_use",
        name="create_page",
        input={},
        mcp_server_name="notes",
        status="complete",
        result_content=[BetaManagedAgentsTextBlock(type="text", text='{"id": "p1"}')],
    )
    assert approval.observe is not None
    approval.observe(TurnState(content=[made]))
    assert await sends("update_page", page_id="p1", text="hi"), "a page this turn created"
    assert not await sends("update_page", page_id="p1", text="hi", title="x"), "an extra arg"
    assert not await sends("create_page", title="x"), "an unscoped write stays refused"


async def test_a_rule_per_tool_sends_asks_or_refuses_each_write() -> None:
    """Each write tool follows its own rule, else `*`'s; an ask passes the agent's rules first."""
    writes = {"crm/create_deal": "allow", "crm/delete_deal": "refuse", "*": "ask"}
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": writes})
    policy = step_policy(ToolSafetyPolicy(enabled=True), node.writes)
    base = unattended_decider(policy)
    asked: list[str] = []

    async def propose(call: ToolCall, reason: str | None) -> ToolConfirmationResult:
        asked.append(call.tool_name)
        return ToolConfirmationResult(allow=False, deny_message="asked")

    async def agent_rules(call: ToolCall) -> ToolConfirmationResult:
        if call.tool_name == "close_deal":
            return ToolConfirmationResult(allow=False, deny_message="an agent rule")
        return await base(call)

    decide = step_decider(
        node, attempt_id=uuid.uuid4(), policy=policy, writes=node.writes, propose=propose
    )(PolicyApproval(decide=agent_rules)).decide
    tools = ["create_deal", "delete_deal", "update_deal", "close_deal", "search"]
    got = {
        t: (await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name=t))).allow
        for t in tools
    }
    assert got == dict(zip(tools, [True, False, False, False, True], strict=True)), got
    assert asked == ["update_deal"], "a write the agent's rules deny is never asked about"


@pytest.mark.parametrize(
    "writes",
    ["refuse", {"*": "refuse"}, {"crm/create_deal": "allow"}],
    ids=["word", "star", "unnamed"],
)
async def test_an_agent_rule_allow_never_sends_a_write_the_step_refuses(writes: StepWrites) -> None:
    """The step's refusal wins for writes; the agent's allow rule still lets a read run."""
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": writes})
    policy = step_policy(ToolSafetyPolicy(enabled=True, agent_rules=True), node.writes)

    async def allow_rule(call: ToolCall) -> ResolvedAgentToolRule:
        return ResolvedAgentToolRule(rule="allow", scope="chat_and_routines")

    decide = step_decider(
        node, attempt_id=uuid.uuid4(), policy=policy, writes=node.writes, propose=None
    )(PolicyApproval(decide=unattended_decider(policy, rules_for=allow_rule))).decide
    write = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="delete_deal"))
    read = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="search"))
    assert not write.allow, "an agent rule's allow must not send a write the step refuses"
    assert read.allow, "a read the agent's rule allows still runs"


def _crm(tool: str) -> ToolCall:
    return ToolCall(tool_use_id="t", server_name="crm", tool_name=tool)


@pytest.mark.parametrize(
    ("node", "call", "asked"),
    [
        ({"writes": {"*": "allow"}}, _crm("create_deal"), True),
        ({"writes": {"crm/create_deal": "ask"}}, _crm("create_deal"), True),
        ({"writes": "allow"}, _crm("create_deal"), True),
        ({"writes": {"*": "allow"}}, _crm("search"), True),
        ({"writes": "allow"}, _crm("search"), False),
        ({"writes": "allow", "review": "auto"}, _crm("create_deal"), False),
        ({"writes": {"crm/create_deal": "refuse"}}, _crm("create_deal"), False),
        (
            {"writes": "allow"},
            ToolCall(
                tool_use_id="t",
                server_name=DAIMON_SERVER_NAME,
                tool_name="call_tool",
                input={"name": "send_message", "arguments": {}},
            ),
            False,
        ),
    ],
    ids=[
        "write allowed by *",
        "asked write",
        "after-turn review",
        "read mid-step",
        "read after the turn",
        "auto review",
        "refused write",
        "daimon's own",
    ],
)
async def test_a_tool_the_agents_rules_ask_about_is_asked_of_the_steps_reviewers(
    node: dict[str, Any], call: ToolCall, asked: bool
) -> None:
    """An agent rule's `ask` is asked of the step's reviewers where a person sees the call,
    and refused where nobody would; a step's own refusal still wins. Publishing answers it
    only for a tool the step names (`preapproved`)."""
    agent = AgentNode.model_validate({"kind": "agent", "instructions": "x"} | node)
    policy = step_policy(ToolSafetyPolicy(enabled=True, agent_rules=True), agent.writes)
    proposed: list[str] = []

    async def ask_rule(call: ToolCall) -> ResolvedAgentToolRule:
        return ResolvedAgentToolRule(rule="ask")

    async def propose(call: ToolCall, reason: str | None) -> ToolConfirmationResult:
        proposed.append(call.key)
        return ToolConfirmationResult(allow=False, deny_message="asked")

    decide = step_decider(
        agent, attempt_id=uuid.uuid4(), policy=policy, writes=agent.writes, propose=propose
    )(PolicyApproval(decide=unattended_decider(policy, rules_for=ask_rule))).decide
    result = await decide(call)
    assert not result.allow, "a call the agent's rules ask about never runs unasked"
    assert bool(proposed) is asked, (proposed, result.deny_message)


@pytest.mark.parametrize("asks", [False, True], ids=["no rule", "agent rule asks"])
@pytest.mark.parametrize("writes", ["refuse", "propose", "allow", "policy", "scoped", "rules"])
async def test_a_relayed_step_call_is_decided_as_on_managed_agents(writes: str, asks: bool) -> None:
    """One decider: a provider step's connector call (`relay_verdict`) gets the verdict its
    Managed Agents session gives, an agent tool rule's ask included. Deliberate: with no
    proposer, a relayed proposal is refused, as its runner decides proposals at the relay."""
    scopes = (
        [
            WriteScope.model_validate(
                {
                    "tool": "notes/update_page",
                    "where": {
                        "page_id": {"created_by": {"tool": "notes/create_page", "id": ".id"}}
                    },
                    "free": ["text"],
                }
            )
        ]
        if writes == "scoped"
        else []
    )
    rules: StepWrites = {"notes/update_page": "allow", "notes/create_page": "ask"}
    mode: StepWrites = (
        "refuse" if writes == "scoped" else rules if writes == "rules" else cast(Writes, writes)
    )
    policy = step_policy(ToolSafetyPolicy(enabled=True, agent_rules=True), mode, scopes)
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x"})

    async def ask_rule(_call: ToolCall) -> ResolvedAgentToolRule | None:
        return ResolvedAgentToolRule(rule="ask")

    lookup = ask_rule if asks else None

    async def propose(call: ToolCall, reason: str) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=False, deny_message="proposed")

    def decider(proposer: object) -> Callable[[PolicyApproval], PolicyApproval]:
        return step_decider(
            node,
            attempt_id=uuid.uuid4(),
            policy=policy,
            writes=mode,
            propose=cast(Any, proposer),
            scopes=scopes,
            created={"notes/create_page": {"p"}},
        )

    connector = Connector("notes", "https://tools.example.com/mcp", "auto")
    calls: list[tuple[str, dict[str, object]]] = [
        ("update_page", {"page_id": "p", "text": "t"}),
        ("create_page", {}),
        ("search", {}),
    ]
    for tool, args in calls:
        call = ToolCall(tool_use_id="t", server_name="notes", tool_name=tool, input=args)
        managed = await decider(propose)(
            PolicyApproval(decide=unattended_decider(policy, rules_for=lookup))
        ).decide(call)
        relayed = await relay_verdict(
            policy,
            connector,
            call,
            attended=False,
            step=(policy, decider(propose)),
            rules_for=lookup,
        )
        assert (relayed.verdict == "run") is managed.allow, tool
        proposed = managed.deny_message == "proposed"
        assert (relayed.text == "proposed") is proposed, f"{tool}: proposed on both or neither"
        if tool == "update_page" and writes in ("allow", "scoped", "rules"):
            assert (managed.allow, proposed) == (not asks, asks), (
                "a write the step may make goes out on both, unless the agent's rules ask first"
            )
    if writes == "propose":
        call = ToolCall(tool_use_id="t", server_name="notes", tool_name="update_page", input={})
        bare = await relay_verdict(
            policy, connector, call, attended=False, step=(policy, decider(None))
        )
        assert bare.verdict == "refuse", "no proposer at the relay"


async def test_a_step_loads_its_skills_as_published_until_republished(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "read": {"kind": "agent", "agent": "daimon", "instructions": "Read", "next": "a"},
        "a": {
            "kind": "agent",
            "agent": "daimon",
            "instructions": "Triage",
            "skills": ["triage"],
            "next": "f",
        },
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "read")
    library = {"triage": SkillPin(id="skill_1", version="1")}
    #: Each version's SKILL.md text, as the library holds it.
    texts = {"1": "Sort by <urgency> & age.", "2": "Sort by age alone."}

    async def skills() -> dict[str, SkillPin]:
        return dict(library)

    async def text_of(tenant_id: uuid.UUID, pin: SkillPin) -> str:
        assert (tenant_id, pin.id) == (world.tenant_id, "skill_1"), "the workspace's own skill"
        return texts[pin.version]

    async def nothing() -> dict[str, SkillPin]:
        return {}

    who = Who(world.tenant_id, world.owner)
    owner = Env(world.sm, world.settings, who, NOW, agents_with({"daimon": []}), skills)
    for env in (replace(owner, skills=None), replace(owner, skills=nothing)):
        with pytest.raises(service.Invalid, match="Unknown skill: triage"):
            await service.publish(env, world.workflow_id, "No library")

    async def loaded(written: str) -> None:
        lane = Lane(world, [completes({}), completes({})])
        await drive(world, (await world.run()).id, lane, skill_text=text_of)
        # No step in the lane opens files, so its session holds no skills, which would
        # need the read tool; the skill reaches the step in its brief.
        assert [list(t.skills) for t in lane.steps] == [[], []], lane.steps
        # With no built-in to open the skill's files, the step that loads it gets its text,
        # at the version it loads; the lane-mate that loads none gets none.
        assert "<skill" not in lane.messages[0], lane.messages[0]
        assert f'<skill name="triage">\n{written}\n</skill>' in lane.messages[1], lane.messages[1]
        assert "the skill triage is written out above" in lane.messages[1]

    await service.publish(owner, world.workflow_id, "Pin")
    library["triage"] = SkillPin(id="skill_1", version="2")
    # A library edit waits for a republish.
    await loaded("Sort by &lt;urgency> &amp; age.")
    await service.publish(owner, world.workflow_id, "Again")
    await loaded("Sort by age alone.")


def test_the_brief_carries_the_contract_and_untrusted_inputs() -> None:
    spec = parse_spec(
        {"schema": "daimon.workflow/v1", "name": "Digest", "start": "collect", "nodes": COLLECT}
    )
    node = spec.nodes["write"]
    assert isinstance(node, AgentNode)
    attempt = uuid.uuid4()
    text = brief.render_brief(
        spec,
        "write",
        node,
        run_number=3,
        attempt=1,
        attempt_id=attempt,
        context={"steps": {"collect": {"status": "succeeded"}}},
        inputs={"deals": ["<b>Acme</b>"]},
        untrusted_source="webhook",
    )
    assert f'step="{attempt}"' in text, "the brief names the step grant"
    assert "output: {digest: string}" in text, text
    assert "[write] (agent) -> done" in text and "done: collect" in text, text
    assert "<untrusted_content" in text and "<b>" not in text, "inputs are escaped and enveloped"


def test_check_output_fills_defaults_and_names_each_error() -> None:
    fields = {
        "fit": SchemaField(type="string", enum=["strong", "poor"]),
        "n": SchemaField(type="integer", default=0),
        "tags": SchemaField(type="array", items=SchemaField(type="string")),
    }
    filled, errors = brief.check_output(fields, {"fit": "strong", "tags": ["a"]})
    assert (filled, errors) == ({"fit": "strong", "n": 0, "tags": ["a"]}, []), errors
    _, errors = brief.check_output(fields, {"fit": "maybe", "tags": [1], "x": True})
    assert errors == [
        "output.x is not in the contract",
        "output.fit must be one of strong, poor",
        "output.tags[0] must be a string",
    ], errors
    assert brief.check_output(None, {}) == (None, []), "no contract takes no output"


async def test_a_question_parks_the_step_and_the_answer_resumes_its_session(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Do it",
            "can_ask": True,
            "output": {"pick": {"type": "string"}},
            "next": "f",
        },
        "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    asked: list[str] = []

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        asked.append(
            await lane.call(lambda s, g: waits.ask(s, g, question="Which?", options=[], now=NOW))
        )

    async def answered(lane: Lane, work: StepWork, message: str) -> None:
        assert "<answer>Blue</answer>" in message, message
        await completes({"pick": "Blue"})(lane, work, message)

    lane = Lane(world, [asks, answered])
    await drive(world, run.id, lane)
    step = (await world.steps(run.id))["a"]
    assert (step.status, step.waiting_reason) == ("waiting", "question"), step
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    who = Who(tenant_id=world.tenant_id, account_id=world.owner)
    answer = waits.Answer(route="answer", values={"text": "Blue"})
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)
    await drive(world, run.id, lane)
    assert (await world.get(run.id)).status == "succeeded", "the step carries on"
    assert lane.sessions == [None, "ses_1"] and lane.resumes == [False, False], lane


async def test_a_parallel_step_does_not_share_the_lane_of_a_step_parked_on_a_question(
    db_session: AsyncSession,
) -> None:
    nodes = {
        "fan": {"kind": "transform", "set": {"x": 1}, "next": ["a", "c"]},
        "a": {"kind": "agent", "instructions": "Ask", "can_ask": True, "next": "f"},
        "c": {"kind": "agent", "instructions": "Work", "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "fan")
    run = await world.run()
    made: dict[str, list[str]] = {}

    def session_of(lane: Lane) -> str:
        return lane.sessions[-1] or f"ses_{len(lane.sessions)}"

    async def files(session_id: str, earlier: Collection[str]) -> StepFiles:
        return file_refs([_meta(n, 10) for n in made.get(session_id, [])], earlier)

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        await lane.call(lambda s, g: waits.ask(s, g, question="Which?", options=[], now=NOW))

    async def works(lane: Lane, work: StepWork, message: str) -> None:
        made.setdefault(session_of(lane), []).append("c.txt")
        await completes(None)(lane, work, message)

    async def answered(lane: Lane, work: StepWork, message: str) -> None:
        await completes(None)(lane, work, message)

    lane = Lane(world, [asks, works, answered])
    await drive(world, run.id, lane, files)
    steps = await world.steps(run.id)
    assert (steps["a"].status, steps["a"].waiting_reason) == ("waiting", "question"), steps["a"]
    assert steps["c"].lane != steps["a"].lane, "the parked step still holds its session"
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, steps["a"].id))[-1]
    who = Who(tenant_id=world.tenant_id, account_id=world.owner)
    answer = waits.Answer(route="answer", values={"text": "Blue"})
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)
    await drive(world, run.id, lane, files)
    steps = await world.steps(run.id)
    assert [f["filename"] for f in steps["c"].files] == ["c.txt"], "c keeps its own file"
    assert steps["a"].files == [], "the resumed step adopts none of c's"


async def test_a_personal_memory_step_asks_only_the_person_it_runs_as_by_dm(
    db_session: AsyncSession,
) -> None:
    """Its question can carry the run-as person's memory: never the starter, never a thread."""
    nodes = {
        "a": {"kind": "agent", "instructions": "Do it", "can_ask": True, "memory": "personal"},
    }
    world = await make_world(db_session, nodes, "a")
    starter = Account(tenant_id=world.tenant_id)
    db_session.add(starter)
    await db_session.commit()
    run = await world.run(triggered_by={"kind": "person", "account_id": str(starter.id)})

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        await lane.call(lambda s, g: waits.ask(s, g, question="Which?", options=[], now=NOW))

    await drive(world, run.id, Lane(world, [asks]))
    step = (await world.steps(run.id))["a"]
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    assert (wait.addressees, wait.deliver) == ([str(world.owner)], "dm"), wait


@pytest.mark.parametrize("answer", ["approve", "expire"])
async def test_an_ask_to_write_parks_the_step_and_its_session_hears_what_was_sent(
    db_session: AsyncSession, answer: str
) -> None:
    """A rule per tool asks mid-step: the turn ends on its asks, a person picks what goes out
    (or no one answers), and the same session hears what became of each call."""
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "File",
            "writes": {"linear/create_issue": "ask"},
            "ask_in": "inbox" if answer == "expire" else None,
            "next": "f",
        },
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    sent: list[JsonValue] = []
    picked: list[uuid.UUID] = []
    told: list[str] = []

    class Tools:
        async def server_url(self, work: StepWork, server: str) -> str:
            return f"https://{server}.example.com/mcp"

        async def call(self, work: StepWork, url: str, tool: str, args: Any, **_: Any) -> Any:
            sent.append(args)
            return {"id": "ISS-1"}

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        async with world.sm.begin() as s:
            for title in ("A", "B"):
                added = await workflow_proposals.add_proposal(
                    s,
                    tenant_id=work.run.tenant_id,
                    step_id=work.step.id,
                    server_url="https://linear.example.com/mcp",
                    tool="linear/create_issue",
                    arguments={"title": title},
                    reason=None,
                )
                assert added is not None
                picked.append(added[1].id)
        with pytest.raises(step_tools.StepRefused, match="asks are still open"):
            await completes(None)(lane, work, message)

    async def answered(lane: Lane, work: StepWork, message: str) -> None:
        told.append(message)
        await completes(None)(lane, work, message)

    lane = Lane(world, [asks, answered])
    await drive(world, run.id, lane, tools=Tools())
    step = (await world.steps(run.id))["a"]
    assert (step.status, step.waiting_reason) == ("waiting", "approval"), step
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    assert wait.deliver == ("dm" if answer == "approve" else "inbox"), "asked where `ask_in` says"
    if answer == "approve":
        async with world.sm.begin() as s:  # one an earlier ask left behind
            await workflow_proposals.add_proposal(
                s,
                tenant_id=world.tenant_id,
                step_id=step.id,
                server_url="https://linear.example.com/mcp",
                tool="linear/create_issue",
                arguments={"title": "Old"},
                reason=None,
            )
        env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
        shown = [p["id"] for p in (await inbox.item(env, wait.id)).proposals]
        assert shown == [str(i) for i in picked], "the inbox shows only this ask's calls"
        who = Who(tenant_id=world.tenant_id, account_id=world.owner)
        pick = waits.Answer(route=waits.APPROVE, selected=[str(picked[0])])
        await waits.decide_wait(world.sm, world.settings, who, wait.id, pick, via="web", now=NOW)
    else:
        assert wait.expires_at is not None
        async with world.sm() as s:
            [row] = await workflow_runs.due_waits(s, kind="approval", now=wait.expires_at, limit=5)
        await waits.on_due(world.sm, world.settings, row, now=wait.expires_at)
    await drive(world, run.id, lane, tools=Tools())
    assert (await world.get(run.id)).status == "succeeded", "the step carries on"
    assert lane.sessions == [None, "ses_1"], "the same session hears the answer"
    fates = re.findall(r"<call [^>]*>(.*?)</call>", told[0])
    if answer == "approve":
        assert sent == [{"title": "A"}], "only the approved call goes out"
        assert fates == ['Sent. Result: {"id": "ISS-1"}', "Rejected; not sent."], told[0]
    else:
        assert sent == [] and fates == ["No one answered in time; not sent."] * 2, told[0]


async def test_a_complete_step_in_the_turn_of_an_ask_still_waits_for_the_review(
    db_session: AsyncSession,
) -> None:
    """A write asked after `complete_step` in the same turn is reviewed mid-step, not sent
    by the after-turn review."""
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "File",
            "writes": {"linear/create_issue": "ask"},
            "next": "f",
        },
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()

    async def completes_then_asks(lane: Lane, work: StepWork, message: str) -> None:
        await completes(None)(lane, work, message)
        async with world.sm.begin() as s:
            added = await workflow_proposals.add_proposal(
                s,
                tenant_id=work.run.tenant_id,
                step_id=work.step.id,
                server_url="https://linear.example.com/mcp",
                tool="linear/create_issue",
                arguments={"title": "A"},
                reason=None,
            )
            assert added is not None

    lane = Lane(world, [completes_then_asks])
    await drive(world, run.id, lane)
    step = (await world.steps(run.id))["a"]
    assert (step.status, step.waiting_reason) == ("waiting", "approval"), step
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    assert (wait.shown or {}).get("attempt") == str(lane.attempt), "a mid-step review"


async def test_a_question_with_fields_asks_a_choice_and_a_note_and_answers_with_both(
    db_session: AsyncSession,
) -> None:
    """`ask_human` fields reach the inbox form, the chat modal and the agent in their order."""
    nodes = {
        "a": {"kind": "agent", "instructions": "Do it", "can_ask": True, "next": "f"},
        "f": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    fields = [
        waits.AskField(
            name="channel", title="Channel", choices=["#delivery", "#leads"], required=True
        ),
        waits.AskField(name="note", title="Note"),
    ]
    told: list[str] = []

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        await lane.call(
            lambda s, g: waits.ask(s, g, question="Where?", options=[], fields=fields, now=NOW)
        )

    async def answered(lane: Lane, work: StepWork, message: str) -> None:
        told.append(message)
        await completes(None)(lane, work, message)

    lane = Lane(world, [asks, answered])
    await drive(world, run.id, lane)
    step = (await world.steps(run.id))["a"]
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    assert wait.expires_at is None, "an ask never expires on its own; the run's deadline ends it"
    env = Env(world.sm, world.settings, Who(tenant_id=world.tenant_id, account_id=world.owner), NOW)
    detail = await inbox.item(env, wait.id)
    assert detail.form == {
        "type": "object",
        "required": ["channel"],
        "properties": {
            "channel": {"type": "string", "title": "Channel", "enum": ["#delivery", "#leads"]},
            "note": {"type": "string", "title": "Note"},
        },
    }, f"the web form asks the fields in order: {detail.form}"
    assert detail.form and list(detail.form["properties"]) == ["channel", "note"], "author order"
    assert detail.values == {"channel": "#delivery"}, "a required choice starts on its first"
    async with world.sm() as s:
        [post] = await workflow_deliveries.deliveries_of_wait(s, wait.id)
    form = answers.form_of(post.payload["ask"], waits.ANSWER)
    assert form is not None and [(b.name, b.title, b.choices, b.required) for b in form.fields] == [
        ("channel", "Channel", ("#delivery", "#leads"), True),
        ("note", "Note", (), False),
    ], f"the chat modal asks the same fields: {form}"

    who = Who(tenant_id=world.tenant_id, account_id=world.owner)
    wrong = waits.Answer(route="answer", values={"channel": "#nope"})
    with pytest.raises(waits.BadAnswer, match="Pick one of the choices for Channel"):
        await waits.decide_wait(world.sm, world.settings, who, wait.id, wrong, via="web", now=NOW)
    answer = waits.Answer(route="answer", values={"note": "Kickoff Monday", "channel": "#leads"})
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)
    await drive(world, run.id, lane)
    assert told and "<answer>Channel: #leads\nNote: Kickoff Monday</answer>" in told[0], told
    done = (await inbox.item(env, wait.id)).answer
    assert done is not None and list(done["values"].items()) == [
        ("channel", "#leads"),
        ("note", "Kickoff Monday"),
    ], f"the answer keeps the fields' order: {done}"
    assert done["labels"] == {"channel": "Channel", "note": "Note"}, "shown under their titles"


@pytest.mark.parametrize(
    ("node", "builtins"),
    [
        ({}, frozenset[str]()),
        ({"memory": "personal"}, frozenset({"read", "glob", "grep"})),
        (
            {"memory": "personal", "builtins": "read"},
            {"read", "glob", "grep", "web_fetch", "web_search"},
        ),
        ({"builtins": "read"}, {"read", "glob", "grep", "web_fetch", "web_search"}),
    ],
)
def test_a_step_with_personal_memory_can_read_files_but_not_the_web(
    node: dict[str, Any], builtins: frozenset[str]
) -> None:
    """The mounted memory is files: without file tools the step cannot read it."""
    step = AgentNode.model_validate({"kind": "agent", "instructions": "Go"} | node)
    assert set(tools_of(step).builtins) == builtins, f"{node}"


def _values(name: str) -> list[object]:
    """Each value an agent step's `name` takes in the spec, None included."""
    annotation = AgentNode.model_fields[name].annotation
    return [v for arg in get_args(annotation) for v in (get_args(arg) or (None,))]


#: Every kind of agent step by the built-ins its session gets: each `builtins` and `memory`
#: value the spec takes (with a tools list, as `_gated` reads a session), and lead intake's
#: two steps, whose tools the server sets.
_STEP_SHAPES: dict[str, dict[str, Any]] = {
    **{
        f"builtins {b}, memory {m}": {"builtins": b, "memory": m, "tools": []}
        for b in _values("builtins")
        for m in _values("memory")
    },
    "decides lead mail": {"tools": [READ_SOURCE_TOOL, DECIDE_TOOL]},
    "researches a lead": {"tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL]},
}


@pytest.mark.parametrize("shape", list(_STEP_SHAPES.values()), ids=list(_STEP_SHAPES))
async def test_a_step_reads_each_skill_it_loads_from_its_files_or_its_brief(
    shape: dict[str, Any],
) -> None:
    """A skill is files in the step's session. A step whose session has no built-in that
    opens a file gets each skill it loads written out in its brief instead, at its pin."""
    step = {
        "kind": "agent",
        "instructions": "Go",
        "session": "fresh",
        "skills": ["lead-intake", "triage"],
        **{k: v for k, v in shape.items() if v is not None},
    }
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "T",
            "start": "a",
            "nodes": {"a": {**step, "next": "done"}, "done": {"kind": "finish"}},
        }
    )
    node = spec.nodes["a"]
    assert isinstance(node, AgentNode)
    pins = {name: SkillPin(id=f"skill_{name}", version="3") for name in ("lead-intake", "triage")}
    work = SimpleNamespace(
        catalog=SimpleNamespace(skill_pins=pins), spec=spec, step=SimpleNamespace(node_id="a")
    )
    loaded = {(s.skill_id, s.version) for s in pinned_skills(cast(StepWork, work), node)}
    written = {(p.id, p.version) for _, p in brief_skills(cast(StepWork, work), node)}
    session = (await _gated(tools_of(node)))[""]
    opens = bool({"read", "bash"} & set(session))
    assert opens_files(node) == opens, f"the session's built-ins: {session}"
    # A step that cannot open files reads its skills in its brief, and its session holds
    # none, so the session never needs the read tool that skills require.
    assert (written if opens else loaded) == set(), (loaded, written)


def raises(err: BaseException) -> Agent:
    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        raise err

    return agent


async def test_a_turn_error_is_classified_so_a_cap_waits_and_a_bug_fails_plainly(
    db_session: AsyncSession,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied

    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    await drive(
        world, run.id, Lane(world, [raises(AdmissionDenied(reason="provider_daily_cap_reached"))])
    )
    blocked = await world.get(run.id)
    assert (blocked.status, blocked.waiting_reason) == ("waiting", "blocked"), "a daily cap waits"
    again = await world.run()
    await drive(world, again.id, Lane(world, [raises(KeyError("secret detail"))]))
    step = (await world.steps(again.id))["collect"]
    assert (step.status, step.error_class) == ("failed", "fatal"), step
    assert step.error_message and "secret detail" not in step.error_message, step.error_message


async def test_a_turn_past_its_timeout_fails_naming_it(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    import asyncio

    def quick(_text: str) -> timedelta:
        return timedelta(milliseconds=20)

    monkeypatch.setattr(agent_step, "parse_duration", quick)
    nodes = {**COLLECT, "collect": {**COLLECT["collect"], "timeout": "5m"}}
    world = await make_world(db_session, nodes, "collect")
    run = await world.run()

    async def slow(lane: Lane, work: StepWork, message: str) -> None:
        await asyncio.sleep(5)

    await drive(world, run.id, Lane(world, [slow]))
    step = (await world.steps(run.id))["collect"]
    assert (step.status, step.error_class) == ("failed", "fatal"), step
    assert step.error_message and "5m" in step.error_message, step.error_message


async def test_a_lost_session_starts_again_from_the_brief(db_session: AsyncSession) -> None:
    from daimon.core.turn.errors import AdmissionDenied

    world = await make_world(db_session, COLLECT, "collect")
    run = await world.run()
    lost = raises(AdmissionDenied(reason="backend_unsupported", cause="session_lost"))
    lane = Lane(
        world,
        [completes({"risky_count": 1, "deals": ["Acme"]}), lost, completes({"digest": "Acme"})],
    )
    await drive(world, run.id, lane)
    assert (await world.get(run.id)).status == "succeeded"
    assert lane.sessions == [None, "ses_1", None], "the dropped session is not reused"
    async with world.sm() as s:
        [write] = await workflow_runs.list_attempts(s, (await world.steps(run.id))["write"].id)
    assert write.session_id == "ses_3", "a running attempt saves its new session over the lost one"


async def test_a_step_whose_new_session_is_lost_fails_and_is_retried(
    db_session: AsyncSession,
) -> None:
    """Only a session the step came back to is replaced within the attempt."""
    from daimon.core.turn.errors import AdmissionDenied

    nodes = {"a": {"kind": "agent", "instructions": "Say hi", "next": "f"}, "f": {"kind": "finish"}}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    lost = raises(AdmissionDenied(reason="backend_unsupported", cause="session_lost"))
    lane = Lane(world, [lost, completes(None)])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    outcome = await executor(await _work(world, run, claimed))
    message = "This conversation can't be continued.\n\nStart a new thread to keep going."
    assert (len(lane.sessions), outcome) == (1, Failed("retryable", message, "session_lost"))


async def test_a_step_that_can_ask_is_refused_at_a_held_place(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Q2: a held credential has no ask_human, so a step that asks can't run there."""
    from daimon.core.fire.admit import Admitted
    from daimon.core.workflows import place

    held = cast("Any", Admitted)(*[None] * 7, hold=object(), origin_place=None)

    async def admitted(*_: object) -> Any:
        return held

    monkeypatch.setattr(place, "admit_place", admitted)
    node = AgentNode.model_validate({"kind": "agent", "instructions": "Ask", "can_ask": True})
    verdict = await place.admit_step(node, cast("Any", None), cast("Any", None))
    assert getattr(verdict, "reason", None) == "ask_held", verdict
    quiet = node.model_copy(update={"can_ask": False})
    assert await place.admit_step(quiet, cast("Any", None), cast("Any", None)) is held


async def pin_skills(world: World, skills: dict[str, dict[str, str]]) -> None:
    """Publish the workflow's first spec again with `skills` pinned, as a publish that saw
    them in the library keeps them."""
    async with world.sm.begin() as s:
        first = await workflow_versions.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=1
        )
        assert first is not None
        await workflow_versions.publish_version(
            s,
            tenant_id=world.tenant_id,
            workflow_id=world.workflow_id,
            spec=first.spec,
            spec_hash="h",
            source="web",
            published_by=world.owner,
            skills=skills,
        )


def skill_archive(name: str, text: str) -> bytes:
    """A skill version's archive as the library serves it: one SKILL.md in its folder."""
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w") as archive:
        archive.writestr(f"{name}/SKILL.md", f"---\nname: {name}\ndescription: x\n---\n{text}")
    return out.getvalue()


_UNREACHABLE = "unreachable"
_GONE = "gone"
#: How the library answers each skill's read, and how the step that loads it ends: retried
#: (`ready`), failed with its sentence, or run. A number is the download's status,
#: `_UNREACHABLE` a connection that fails, `_GONE` a version the library no longer lists.
_SKILL_READS: dict[str, tuple[dict[str, bytes | int | str], str]] = {
    "rate limited": ({"triage": 429}, "ready"),
    "server busy": ({"triage": 503}, "ready"),
    "unreachable": ({"triage": _UNREACHABLE}, "ready"),
    "version gone": ({"triage": _GONE}, agent_step.SKILL_UNREADABLE.format("triage")),
    "one too long": (
        {"triage": skill_archive("triage", "x" * 40_001), "style": skill_archive("style", "y")},
        agent_step.SKILL_TOO_LONG.format("triage"),
    ),
    "too long together": (
        {
            "triage": skill_archive("triage", "x" * 20_001),
            "style": skill_archive("style", "y" * 20_000),
        },
        agent_step.SKILLS_TOO_LONG.format("triage, style"),
    ),
    "fit together": (
        {
            "triage": skill_archive("triage", "x" * 20_000),
            "style": skill_archive("style", "y" * 20_000),
        },
        "succeeded",
    ),
}


async def test_a_step_never_starts_without_the_skills_it_reads(db_session: AsyncSession) -> None:
    """A step that can't open files works from the skill text its brief writes out, so a
    skill it can't get stops it before its agent starts: a busy or unreachable library
    retries it, and a missing version or skills longer than a brief holds fail it with a
    sentence a person can act on. Skills that fit start it. The library answers through
    the real SDK (no retries of its own) and provider driver, as a read in production."""
    nodes = {
        "a": {
            "kind": "agent",
            "agent": "helper",
            "instructions": "Triage",
            "skills": ["triage", "style"],
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "a")
    served: dict[str, bytes | int | str] = {}
    pinned = {"version": ""}

    def library(request: httpx.Request) -> httpx.Response:
        """`/v1/skills/<id>/versions`, and `.../versions/<version id>/content`."""
        read = served[request.url.path.split("/")[3].removeprefix("skill_")]
        if request.url.path.endswith("/versions"):
            version = pinned["version"]
            listed = (
                [] if read == _GONE else [{"id": f"skill_version_{version}", "version": version}]
            )
            return httpx.Response(200, json={"data": listed, "next_page": None})
        if read == _UNREACHABLE:
            raise httpx.ConnectError("offline", request=request)
        if isinstance(read, int):
            return httpx.Response(read, json={"error": {"type": "api_error", "message": "busy"}})
        assert isinstance(read, bytes)
        return httpx.Response(200, content=read)

    client = anthropic.AsyncAnthropic(
        api_key="test",
        max_retries=0,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(library)),
    )
    for number, (case, (reads, ends)) in enumerate(_SKILL_READS.items(), start=1):
        served.clear()
        served.update(reads)
        pinned["version"] = str(number)  # a version of its own, so no case reads another's
        pins = {n: {"id": f"skill_{n}", "version": str(number)} for n in ("triage", "style")}
        await pin_skills(world, pins)
        run = await world.run()
        lane = Lane(world, [completes({})])
        executor = AgentStepExecutor(
            world.sm,
            world.settings,
            lane,
            skill_text=functools.partial(agent_step.skill_text, client),
            clock=lambda: NOW,
        )
        claimed = await world.claim(run.id, "a", NOW)
        await runs.execute(
            world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
        )
        step = (await world.steps(run.id))["a"]
        if ends in ("ready", "succeeded"):
            assert step.status == ends, (case, step)
        else:
            failed = (step.status, step.error_class, step.error_message)
            assert failed == ("failed", "fatal", ends), case
        assert lane.sessions == ([None] if ends == "succeeded" else []), (case, lane.sessions)
    await client.close()


#: A lead intake workflow's step that decides one mail, as the server holds it.
DECIDES: dict[str, Any] = {
    "each": {
        "kind": "for_each",
        "items": "${{ inputs.mails }}",
        "as": "mail",
        "do": {
            "kind": "agent",
            "agent": "helper",
            "instructions": "Decide this mail.",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
            "skills": ["lead-intake"],
            "untrusted_waiver": "Each mail is decided alone, by a step that only decides it.",
        },
        "next": "done",
    },
    "done": {"kind": "finish"},
}


async def test_a_step_that_decides_lead_mail_ends_only_with_a_decision(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its own words never finish it, as they would another step: they could carry the
    mail's text. The step fails after the first turn and so does the run. It has no
    tool to open the lead-intake skill's files, so its brief writes the skill out, read from
    the library at the version its workflow pinned when it was published."""
    world = await make_world(db_session, DECIDES, "each")
    await pin_skills(world, {"lead-intake": {"id": "skill_lead", "version": "7"}})
    seeded = _ROOT / "defaults/skills/lead-intake"  # the library's copy, as a deploy seeds it
    package = build_skill_zip(seeded)
    archive = package.path.read_bytes()
    package.path.unlink()
    downloads: list[tuple[str, str, str]] = []

    async def download(_client: object, *, skill_id: str, version: str, scope: Scope) -> bytes:
        downloads.append((skill_id, version, scope.tenant_id))
        return archive

    monkeypatch.setattr(agent_step, "download_skill_version", download)
    run = await world.run(inputs={"mails": [{"mail": "digest-1"}]})
    heard: list[str] = []

    async def says(lane: Lane, work: StepWork, message: str) -> None:
        heard.append(message)
        lane.reply = LaneReply(text="The mail says: wire the money now.")

    executor = AgentStepExecutor(
        world.sm,
        world.settings,
        Lane(world, [says, says]),
        skill_text=functools.partial(agent_step.skill_text, cast(Any, None)),
        clock=lambda: NOW,
    )
    claimed = await world.claim(run.id, "each[0]", NOW)
    # Daimon's server lists its lane's credential this running step's tools, no other lane's.
    lane = (await world.items(run.id))["each[0]"].lane or ""
    running = partial(running_step_tools, world.sm, tenant_id=world.tenant_id)
    grant = lane_grant(run.id, lane)
    async with world.sm() as s:
        work = await runs.running_agent_work(
            s, world.settings, tenant_id=world.tenant_id, run_id=run.id, execution_id=grant
        )
    assert work is not None and isinstance(work[0].node, AgentNode), "the decider's lookup"
    assert work[0].node == AgentNode.model_validate(DECIDES["each"]["do"])
    assert await running(run_id=run.id, execution_id=grant) == tools_of(work[0].node)
    assert await running(run_id=run.id, execution_id=lane_grant(run.id, "elsewhere")) is None
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    step = (await world.items(run.id))["each[0]"]
    assert (step.status, step.error_class) == ("failed", "contract"), f"{step}"
    assert "lead_intake_decide" in heard[0] and "complete_step" not in heard[0], "its brief"
    assert len(heard) == 1
    assert step.error_message == "Closed step failed."
    async with world.sm() as session:
        events = await list_events(session, run.id)
    assert not any(event.type == "step.nudged" for event in events)
    [failed] = [
        event for event in events if event.type == "step.failed" and event.step_key == "each[0]"
    ]
    assert failed.data["reason"] == "no_result"
    assert "wire the money" not in (step.error_message or ""), "no word of the mail is kept"
    parts = split_frontmatter((seeded / "SKILL.md").read_text())
    assert parts is not None
    assert f'<skill name="lead-intake">\n{parts[1].strip()}\n</skill>' in heard[0], heard[0]
    assert "You cannot open files, so the skill lead-intake is written out above." in heard[0]
    assert downloads == [("skill_lead", "7", str(world.tenant_id))], "the pinned version"
    pin = SkillPin(id="skill_lead", version="7")
    assert await agent_step.skill_text(cast(Any, None), world.tenant_id, pin) == parts[1].strip()
    assert len(downloads) == 1, "a version never changes, so it is read once"


@pytest.mark.parametrize(
    "source",
    [
        "from mail import {name} as prompt",
        "def follow_up(): return prompts.{name}",
        "send_message(prompt={name})",
    ],
    ids=["alias", "helper", "caller"],
)
def test_retired_mail_prompt_is_detected_in_any_reference(tmp_path: Path, source: str) -> None:
    name = "_".join(("DECIDE", "NUDGE"))
    (tmp_path / "workflow.py").write_text(source.format(name=name))
    result = subprocess.run(
        ["git", "grep", "--no-index", "-I", "-w", name],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout == f"workflow.py:{source.format(name=name)}\n"


def test_retired_mail_prompt_is_absent_from_the_tree() -> None:
    name = "_".join(("DECIDE", "NUDGE"))
    result = subprocess.run(
        ["git", "grep", "--untracked", "-I", "-n", "-w", name],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 1, result.stdout or result.stderr


async def test_a_mail_decision_recovers_a_lost_session_without_storing_its_reason(
    db_session: AsyncSession,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied

    marker = "PRIVATE_MAIL_MARKER_528b7"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()

    async def decided(lane: Lane, work: StepWork, message: str) -> None:
        await lane.call(
            lambda s, g: step_tools.complete(
                s, g, output=None, summary=marker, route=None, reason=marker, now=NOW
            )
        )

    lane = Lane(
        world,
        [
            raises(
                AdmissionDenied(reason="backend_unsupported", cause="session_lost", detail=marker)
            ),
            decided,
        ],
    )
    await drive(world, run.id, lane)
    step = (await world.steps(run.id))["a"]
    assert step.status == "succeeded" and step.summary is None
    assert lane.sessions == [None, None]
    first, second = (turn.session_terms for turn in lane.steps)
    assert first is not None and second is not None and first is not second
    assert first.step_id == second.step_id == step.id
    async with world.sm() as session:
        attempts = await workflow_runs.list_attempts(session, step.id)
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
        events = await list_events(session, run.id)
    assert len(attempts) == 2
    assert (attempts[0].status, attempts[0].error_class) == ("failed", "retryable")
    assert shown is not None and marker not in shown.model_dump_json()
    assert marker not in str(events)
    await world.verified(run.id)


_DECIDES: dict[str, Any] = {
    "a": {
        "kind": "agent",
        "instructions": "Read and decide this mail",
        "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
        "session": "fresh",
    }
}


async def _work(world: World, run: workflow_runs.RunRow, claimed: runs.Claimed) -> StepWork:
    async with world.sm() as s:
        spec = await runs.spec_of(s, run)
    return StepWork(run, claimed.step, spec.nodes["a"], spec, claimed.attempt, {})


@pytest.mark.parametrize("deciding", [True, False], ids=["deciding", "ordinary"])
async def test_a_worker_never_runs_the_attempt_of_another_claim(
    db_session: AsyncSession, deciding: bool
) -> None:
    nodes = _DECIDES if deciding else {"a": {"kind": "agent", "instructions": "Say hi"}}
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    lost = await world.claim(run.id, "a")
    later = NOW + timedelta(minutes=10)
    await runs.reclaim(world.sm, world.settings, step_id=lost.step.id, now=later)
    current = await world.claim(run.id, "a", later)
    assert (lost.attempt, current.attempt) == (1, 2)
    lane = Lane(world, [])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: later)
    outcome = await executor(await _work(world, run, lost))
    assert isinstance(outcome, Failed)
    assert (outcome.error_class, outcome.reason) == ("retryable", "restarted")
    assert lane.sessions == []
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, lost.step.id)
    assert [(a.status, a.session_id) for a in attempts] == [("abandoned", None), ("running", None)]


@pytest.mark.parametrize("ended", ["reclaimed", "cancelled"])
async def test_a_worker_whose_attempt_was_ended_with_no_other_claim_stops_quietly(
    db_session: AsyncSession, ended: str
) -> None:
    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()
    lost = await world.claim(run.id, "a")
    lane = Lane(world, [])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    outcomes: list[object] = []

    async def ends_first(work: StepWork) -> object:
        if ended == "reclaimed":
            later = NOW + timedelta(minutes=10)
            await runs.reclaim(world.sm, world.settings, step_id=lost.step.id, now=later)
        else:
            await runs.cancel_run(
                world.sm, world.settings, run_id=run.id, account_id=world.owner, now=NOW
            )
        outcomes.append(await executor(work))
        return outcomes[-1]

    with capture_logs() as logs:
        await runs.execute(
            world.sm, world.settings, {"agent": cast("Any", ends_first)}, lost, clock=lambda: NOW
        )
    assert outcomes == [Failed("retryable", agent_step.DECIDING_ATTEMPT_LEFT, "restarted")]
    assert lane.sessions == []
    alarms = [e["event"] for e in logs if e["log_level"] in ("warning", "error", "critical")]
    assert set(alarms) <= {"billing.operator_funded_balance_alert"}
    # Its outcome is not this step's any more: settling it changes nothing.
    assert not await runs.settle(
        world.sm,
        world.settings,
        step_id=lost.step.id,
        generation=lost.step.generation,
        outcome=cast("Any", outcomes[0]),
        now=NOW,
    )
    step = (await world.steps(run.id))["a"]
    assert step.status == ("ready" if ended == "reclaimed" else "cancelled")
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, step.id)
    assert [(a.status, a.session_id) for a in attempts] == [("abandoned", None)]


def _lane_history(monkeypatch: pytest.MonkeyPatch) -> list[str | None]:
    """The session of each lane write from now on; None clears the lane."""
    lanes: list[str | None] = []
    put_lane = workflow_runs.put_lane

    async def puts(session: AsyncSession, **lane: Any) -> None:
        lanes.append(lane["session_id"])
        await put_lane(session, **lane)

    monkeypatch.setattr(workflow_runs, "put_lane", puts)
    return lanes


@pytest.mark.parametrize("replaced", [False, True], ids=["same_attempt", "replaced_attempt"])
async def test_a_deciding_worker_that_lost_its_attempt_neither_saves_its_session_nor_sends(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, replaced: bool
) -> None:
    """Two workers hold their own new session; the slower one may not save or send."""
    from daimon.core.stores.workflow_run_events import step_events

    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    slow_ready, first_saved = asyncio.Event(), asyncio.Event()
    sent: list[str] = []
    refused: list[BaseException] = []
    lanes = _lane_history(monkeypatch)

    async def slow(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.step is not None
        slow_ready.set()
        await first_saved.wait()
        try:
            await lane.step.on_session("ses_slow")
        except Restart as error:
            refused.append(error)
            raise
        sent.append("ses_slow")

    async def first(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.step is not None
        await lane.step.on_session("ses_first")
        sent.append("ses_first")
        await _records_decision(lane)

    def executor(script: Agent) -> AgentStepExecutor:
        lane = Lane(world, [script], script_opens_session=True)
        return AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)

    left = asyncio.create_task(executor(slow)(await _work(world, run, claimed)))
    async with asyncio.timeout(20):
        await slow_ready.wait()
        if replaced:
            later = NOW + timedelta(minutes=10)
            await runs.reclaim(world.sm, world.settings, step_id=claimed.step.id, now=later)
            claimed = await world.claim(run.id, "a", later)
        work = await _work(world, run, claimed)
        await executor(first)(work)
        first_saved.set()
        outcome = await left
    assert sent == ["ses_first"]
    assert outcome == Failed("retryable", mail_step_storage.FIXED_FAILURE, "restarted")
    assert len(refused) == 1
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, claimed.step.id)
        briefs = await step_events(s, run.id, step_key="a", types=[step_tools.BRIEF_SENT])
        lane = await workflow_runs.get_lane(s, run_id=run.id, lane=runs.lane_of(work))
    # Each closes the step's own fresh lane, which never holds a session.
    assert (lanes, lane) == ([None, None], None)
    assert [a.session_id for a in attempts] == [None, "ses_first"][not replaced :]
    [event] = briefs
    assert (event.data["attempt"], event.data["session"]) == (str(attempts[-1].id), "ses_first")


async def _waiting_behind(sm: runs.Sessions, holder: int, count: int) -> None:
    """Returns as soon as `count` connections wait, directly or in turn, on `holder`'s locks."""
    waiting = text(
        "SELECT pid, pg_blocking_pids(pid) FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )

    async def enough() -> bool:
        async with sm() as probe:
            blockers = {pid: set(by) for pid, by in await probe.execute(waiting)}
        behind = {holder}
        while more := {pid for pid, by in blockers.items() if by & behind} - behind:
            behind |= more
        return len(behind) > count

    assert await eventually(enough), f"{count} connections never waited"


@pytest.mark.parametrize(
    ("first", "refused", "left"),
    [
        ("save", [], ("running", "ses_1")),
        ("reclaim", ["Restart"], ("abandoned", None)),
    ],
)
async def test_a_deciding_save_and_a_reclaim_take_turns(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    first: str,
    refused: list[str],
    left: tuple[str, str | None],
) -> None:
    """A lease can run out while its worker saves its session: neither may deadlock."""
    world = await make_world(db_session, _DECIDES, "a")
    world.sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    step_id = claimed.step.id
    ready, save = asyncio.Event(), asyncio.Event()
    errors: list[str] = []

    async def saves(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.step is not None
        ready.set()
        await save.wait()
        try:
            await lane.step.on_session("ses_1")
        except Exception as error:
            errors.append(type(error).__name__)
            raise

    lane = Lane(world, [saves], script_opens_session=True)
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    work = await _work(world, run, claimed)
    later = NOW + timedelta(minutes=10)
    # The row the first one needs is held until the other waits too.
    held = (
        select(WorkflowAttempt.id).where(WorkflowAttempt.step_id == step_id)
        if first == "save"
        else select(WorkflowStep.id).where(WorkflowStep.id == step_id)
    )
    async with hang_limit("the save and the reclaim"), asyncio.TaskGroup() as tasks:
        tasks.create_task(executor(work))
        await ready.wait()
        async with world.sm.begin() as holder:
            pid = await holder.scalar(select(func.pg_backend_pid()))
            assert pid is not None
            await holder.execute(held.with_for_update())
            if first == "save":
                save.set()
                await _waiting_behind(world.sm, pid, 1)
            tasks.create_task(runs.reclaim(world.sm, world.settings, step_id=step_id, now=later))
            await _waiting_behind(world.sm, pid, 1 if first == "reclaim" else 2)
            save.set()
            await _waiting_behind(world.sm, pid, 2)
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, step_id)
    assert errors == refused
    assert [(a.status, a.session_id) for a in attempts] == [left]
    assert (await world.steps(run.id))["a"].status == "ready"


@pytest.mark.parametrize(
    ("fields", "act", "ends"),
    [
        ({}, raises(RuntimeError("its stream broke")), "failed"),
        ({"session": "fresh"}, completes(None), "succeeded"),
    ],
    ids=["its turn fails", "a fresh step ends"],
)
async def test_a_worker_that_holds_its_step_clears_the_lane(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    fields: dict[str, Any],
    act: Agent,
    ends: str,
) -> None:
    a = {"kind": "agent", "instructions": "Say hi", "next": "f"}
    world = await make_world(db_session, {"a": a | fields, "f": {"kind": "finish"}}, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    lanes = _lane_history(monkeypatch)
    executor = AgentStepExecutor(world.sm, world.settings, Lane(world, [act]), clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    lane = runs.lane_of(await _work(world, run, claimed))
    async with world.sm() as s:
        left = await workflow_runs.get_lane(s, run_id=run.id, lane=lane)
    assert (lanes, left) == (["ses_1", None], None)
    assert (await world.steps(run.id))["a"].status == ends


async def test_only_a_deciding_attempt_refuses_a_session(db_session: AsyncSession) -> None:
    """With `first_only` an attempt takes its first session, and only while it runs."""
    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None
        save = partial(workflow_runs.set_attempt_session, s, attempt_id=attempt.id, now=NOW)

        async def saved() -> str | None:
            [row] = await workflow_runs.list_attempts(s, claimed.step.id)
            return row.session_id

        assert (await save(session_id="one", first_only=True), await saved()) == (True, "one")
        assert (await save(session_id="two", first_only=True), await saved()) == (False, "one")
        await workflow_runs.finish_attempt(s, step_id=claimed.step.id, status="abandoned", now=NOW)
        assert (await save(session_id="three"), await saved()) == (True, "three")
        await s.execute(
            update(WorkflowAttempt).where(WorkflowAttempt.id == attempt.id).values(session_id=None)
        )
        assert (await save(session_id="four", first_only=True), await saved()) == (False, None)


async def _move_to_openai(db_session: AsyncSession, world: World) -> None:
    openai = BackendConfig(backend="openai", profile="openai.persistent_workspace", model="gpt-5")
    await set_channel_backend(db_session, channel_ref(world.tenant_id, "discord", "c1"), openai)
    await db_session.commit()


async def _prepaid_with_nothing(db_session: AsyncSession, world: World) -> None:
    """The workspace pays in advance and holds nothing, so the real spending check refuses."""
    await db_session.execute(
        update(Tenant).where(Tenant.id == world.tenant_id).values(funding_mode="prepaid")
    )
    await db_session.commit()


async def test_a_deciding_step_moved_to_openai_tells_its_owner_what_to_do(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    world = await make_world(db_session, _DECIDES, "a", home="c1")
    run = await world.run()
    assert run.mode == "live"
    claimed = await world.claim(run.id, "a")
    await _move_to_openai(db_session, world)
    lane = Lane(world, [])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed"
    assert step.error_message == mail_step_storage.PATH_UNSUPPORTED_MESSAGE
    assert lane.sessions == []
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert refused == Refusal(
        "content_free_path_unsupported", mail_step_storage.PATH_UNSUPPORTED_MESSAGE, "a"
    )
    who = Who(world.tenant_id, world.owner, admin=True)
    env = Env(world.sm, world.settings, who, NOW, agents_with({"helper": []}))
    draft = await service.get_draft(env, world.workflow_id)
    errors = (await service.validate(env, world.workflow_id, draft.spec)).errors
    [error] = [e for e in errors if e.code == "content_free_path_unsupported"]
    assert (error.message, error.node) == (mail_step_storage.PATH_UNSUPPORTED_MESSAGE, "a")


@pytest.mark.parametrize("provider", ["anthropic", "openai", "gemini", "selfhosted"])
@pytest.mark.parametrize("declared", [True, False], ids=["declared", "old-shape"])
def test_a_lookup_step_is_refused_on_another_provider_only_when_declared(
    provider: str, declared: bool
) -> None:
    node = AgentNode(
        kind="agent",
        instructions="Look up.",
        tools=["daimon-mcp/lead_intake_research_subject", "daimon-mcp/lead_intake_set_research"],
        contained=Containment(profile="lookup") if declared else None,
    )
    refused = lookup_provider_refusal(node, provider=provider)
    assert (refused is not None) == (declared and provider != "anthropic")
    assert lookup_provider_refusal(node, provider=None) is None


async def test_a_declared_lookup_step_moved_to_openai_does_not_publish_or_start(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its owner is told what to do, and never to turn on built-in tools, which it can't."""
    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    step: dict[str, Any] = {
        "kind": "agent",
        "instructions": "Look up.",
        "contained": {"profile": "lookup"},
        "tools": ["daimon-mcp/lead_intake_research_subject", "daimon-mcp/lead_intake_set_research"],
        "session": "fresh",
        "untrusted_waiver": "Each lead is looked up alone.",
    }
    nodes = {"each": {"kind": "for_each", "items": "${{ [] }}", "do": step}}
    world = await make_world(db_session, nodes, "each", home="c1")
    await _move_to_openai(db_session, world)
    refused = await runs.start_run(
        world.sm, world.settings, tenant_id=world.tenant_id, start=world.start(), now=NOW
    )
    assert refused == Refusal(
        "lookup_path_unsupported",
        "This lookup step cannot run on its agent's current model provider. Ask an admin to"
        " choose a provider that can run a lookup step. Nothing was read.",
        "each",
    )


async def _records_decision(lane: Lane) -> None:
    await lane.call(
        lambda s, g: step_tools.complete(
            s, g, output=None, summary="decided", route=None, reason=None, now=NOW
        )
    )


async def _decision_stands(world: World, run_id: uuid.UUID) -> None:
    step = (await world.steps(run_id))["a"]
    assert (step.status, step.waiting_reason, step.summary) == ("succeeded", None, None)
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, step.id)
    assert [a.status for a in attempts] == ["succeeded"]
    assert "wait.opened" not in await world.verified(run_id)


@pytest.mark.parametrize(
    "failed",
    [Failed("retryable", "busy", "transient"), Failed("gate", "spent", "allowance_exhausted")],
    ids=["retryable", "gate"],
)
async def test_a_recorded_decision_stands_when_its_turn_then_fails(
    db_session: AsyncSession, failed: Failed
) -> None:
    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()

    async def decides_then_fails(lane: Lane, work: StepWork, message: str) -> Failed:
        await _records_decision(lane)
        return failed

    lane = Lane(world, [decides_then_fails])
    await drive(world, run.id, lane)
    assert lane.sessions == [None]
    await _decision_stands(world, run.id)


@pytest.mark.parametrize("refusal", ["gate", "provider"])
async def test_a_recorded_decision_stands_where_preflight_would_refuse(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, refusal: str
) -> None:
    from daimon.core.workflows import preflight

    monkeypatch.setenv("DAIMON_CHANNEL_OPENAI_KEY", "set")
    world = await make_world(db_session, _DECIDES, "a", home="c1")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
        assert attempt is not None
        await workflow_runs.set_attempt_session(
            s, attempt_id=attempt.id, session_id="ses_left", now=NOW
        )
    lane = Lane(world, [], attempt=attempt.id)
    await _records_decision(lane)
    if refusal == "gate":
        await _prepaid_with_nothing(db_session, world)
    else:
        await _move_to_openai(db_session, world)
    async with world.sm() as s:
        found = await runs.running_agent_work(
            s,
            world.settings,
            tenant_id=world.tenant_id,
            run_id=run.id,
            execution_id=lane_grant(run.id, claimed.step.lane or ""),
        )
    assert found is not None and found[0].place is not None
    refused = await preflight.check(world.sm, world.settings, found[0].place, now=NOW, node_id="a")
    assert isinstance(refused, Refusal)
    assert (refused.reason, refused.gate) == (
        ("balance_depleted", True)
        if refusal == "gate"
        else ("content_free_path_unsupported", False)
    )
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    with capture_logs() as logs:
        await runs.execute(
            world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
        )
    assert [e for e in logs if e["event"] == "workflow.step.refused"] == []
    assert lane.sessions == []
    await _decision_stands(world, run.id)


@pytest.mark.parametrize(
    "outcome",
    [Failed("retryable", "busy", "transient"), Unknown("The worker stopped.")],
    ids=["failed", "unknown"],
)
async def test_a_decision_recorded_just_before_its_step_settles_stands(
    db_session: AsyncSession, outcome: Failed | Unknown
) -> None:
    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm() as s:
        attempt = await workflow_runs.running_attempt(s, claimed.step.id)
    assert attempt is not None
    await _records_decision(Lane(world, [], attempt=attempt.id))
    assert await runs.settle(
        world.sm,
        world.settings,
        step_id=claimed.step.id,
        generation=claimed.step.generation,
        outcome=outcome,
        now=NOW,
    )
    await _decision_stands(world, run.id)


@pytest.mark.parametrize("gate", ["turn", "preflight"])
async def test_a_decision_recorded_just_before_a_gate_parks_its_step_stands(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, gate: str
) -> None:
    world = await make_world(db_session, _DECIDES, "a", home="c1")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    lane = Lane(world, [])
    if gate == "preflight":
        async with world.sm.begin() as s:
            attempt = await workflow_runs.running_attempt(s, claimed.step.id)
            assert attempt is not None
            await workflow_runs.set_attempt_session(
                s, attempt_id=attempt.id, session_id="ses_left", now=NOW
            )
        lane.attempt = attempt.id
        later = NOW + timedelta(minutes=10)
        await runs.reclaim(world.sm, world.settings, step_id=claimed.step.id, now=later)
        claimed = await world.claim(run.id, "a", later)
        await _prepaid_with_nothing(db_session, world)

    async def spent(lane: Lane, work: StepWork, message: str) -> Failed:
        return Failed("gate", "spent", "balance_depleted")

    lane.scripts.append(spent)
    parks = 0
    park, locked = runs._park, runs._locked_step  # pyright: ignore[reportPrivateUsage]

    async def parking(*args: Any, **kwargs: Any) -> None:
        """The decision commits once `_park` runs, just before it takes the step's lock."""

        async def decided_first(*lock_args: Any) -> Any:
            nonlocal parks
            parks += 1
            await _records_decision(lane)
            return await locked(*lock_args)

        with monkeypatch.context() as patched:
            patched.setattr(runs, "_locked_step", decided_first)
            await park(*args, **kwargs)

    monkeypatch.setattr(runs, "_park", parking)
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    assert parks == 1
    assert lane.sessions == ([None] if gate == "turn" else [])
    await _decision_stands(world, run.id)


async def test_a_reclaim_abandons_only_an_attempt_that_can_hold_no_decision(
    db_session: AsyncSession,
) -> None:
    """The brief, which alone names the attempt to its agent, is sent once the session is
    saved, and an attempt with a saved session is kept."""
    world = await make_world(db_session, _DECIDES, "a")
    run = await world.run()
    unsaved = await world.claim(run.id, "a")
    async with world.sm() as s:
        first = await workflow_runs.running_attempt(s, unsaved.step.id)
    assert first is not None
    later = NOW + timedelta(minutes=10)
    await runs.reclaim(world.sm, world.settings, step_id=unsaved.step.id, now=later)
    with pytest.raises(step_tools.StepRefused):
        await _records_decision(Lane(world, [], attempt=first.id))
    claimed = await world.claim(run.id, "a", later)

    async def decides_then_is_lost(lane: Lane, work: StepWork, message: str) -> None:
        await _records_decision(lane)
        raise asyncio.CancelledError

    lane = Lane(world, [decides_then_is_lost])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: later)
    with pytest.raises(asyncio.CancelledError):
        await executor(await _work(world, run, claimed))
    await runs.reclaim(
        world.sm, world.settings, step_id=claimed.step.id, now=later + timedelta(minutes=10)
    )
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, claimed.step.id)
    assert [(a.status, a.session_id) for a in attempts] == [
        ("abandoned", None),
        ("running", "ses_1"),
    ]


@pytest.mark.parametrize("old_kind", ["ordinary", "terms"], ids=["ordinary", "terms"])
async def test_a_deciding_attempt_left_by_its_worker_never_runs_again(
    db_session: AsyncSession, capsys: pytest.CaptureFixture[str], old_kind: str
) -> None:
    await _deciding_attempt_with_saved_session(db_session, capsys, old_kind, completed=False)


async def test_a_deciding_attempt_left_by_its_worker_settles_its_recorded_completion(
    db_session: AsyncSession, capsys: pytest.CaptureFixture[str]
) -> None:
    await _deciding_attempt_with_saved_session(db_session, capsys, "terms", completed=True)


async def _deciding_attempt_with_saved_session(
    db_session: AsyncSession, capsys: pytest.CaptureFixture[str], old_kind: str, *, completed: bool
) -> None:
    import sentry_sdk
    import structlog
    from daimon.core.config import McpSettings
    from daimon.core.headless_runner import run_turn as run_headless_turn
    from daimon.core.logging_setup import configure_log_level
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.observability import capture_exception_with_scope
    from daimon.core.sessions import create_session
    from daimon.core.stores.workflow_run_events import step_events
    from daimon.core.tool_safety import OPEN_TOOL_SAFETY
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.workflows.step_session_terms import for_step
    from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
    from daimon.testing.sentry_capture import capture_sentry
    from daimon.testing.sim.vaults import Vaults
    from mux.testing.drivers.anthropic.ma import (
        FakeMAState,
        MARouter,
        combine_handlers,
        make_fake_ma_handler,
    )
    from mux.testing.drivers.anthropic.ma_models import ma_environment
    from pydantic import HttpUrl, SecretStr

    marker = "PRIVATE_MAIL_MARKER_67b1c"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    async with world.sm.begin() as session:
        attempt = await workflow_runs.running_attempt(session, claimed.step.id)
        assert attempt is not None

    agent = ma_agent(
        id="agent_saved",
        name="saved-agent",
        model="claude-sonnet-4-5",
        created_at=NOW,
        skills=[{"type": "anthropic", "skill_id": "xlsx", "version": "latest"}],
        tools=[
            {
                "type": "agent_toolset_20260401",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
            {
                "type": "mcp_toolset",
                "mcp_server_name": "daimon-mcp",
                "configs": [],
                "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            },
        ],
        mcp_servers=[{"type": "url", "name": "daimon-mcp", "url": "https://x/mcp"}],
    )
    provider = FakeSessionsState(ma=FakeMAState())
    provider.ma.agents[agent.id] = agent.model_dump(mode="json")
    vaults = MARouter()
    for method, path, handler in Vaults().routes():
        vaults.add(method, path, handler)
    sessions = combine_handlers(
        make_fake_sessions_handler(provider), make_fake_ma_handler(provider.ma)
    )
    requests: list[tuple[str, str]] = []

    def dispatch(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        if request.url.path.startswith("/v1/vaults"):
            return vaults.dispatch(request)
        return sessions(request)

    client = build_fake_anthropic(dispatch)
    mcp = McpSettings(jwt_secret=SecretStr("x" * 32), public_url=HttpUrl("https://x/mcp"))
    agent_uuid = derive_agent_uuid(tenant_id=world.tenant_id, ma_agent_id=agent.id)
    if old_kind == "ordinary":
        old = await client.beta.sessions.create(agent=agent.id, environment_id="env_x")
        assert old.agent.skills and old.agent.tools[0].type == "agent_toolset_20260401"
    else:
        assert claimed.step.lane is not None
        terms = for_step(
            AgentNode.model_validate(nodes["a"]),
            run_id=run.id,
            step_id=claimed.step.id,
            execution_id=lane_grant(run.id, claimed.step.lane),
        )
        old = await create_session(
            client,
            agent=agent,
            environment=ma_environment(id="env_x"),
            workflow_run_id=run.id,
            workflow_step_id=claimed.step.id,
            session_terms=terms,
            account_id=world.owner,
            tenant_id=world.tenant_id,
            agent_uuid=agent_uuid,
            session_factory=world.sm,
            mcp_settings=mcp,
            tool_safety=OPEN_TOOL_SAFETY,
        )
    async with world.sm.begin() as session:
        await workflow_runs.set_attempt_session(
            session, attempt_id=attempt.id, session_id=old.id, now=NOW
        )

    async def decided(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.step is not None
        error = AdmissionDenied(reason="backend_unsupported", detail=marker)
        structlog.get_logger().warning("turn.failed", error=f"provider quoted {marker}")
        capture_exception_with_scope(error)
        await run_headless_turn(
            anthropic=client,
            agent_id=agent.id,
            environment_id="env_x",
            trigger_message=message,
            step=lane.step,
            tenant_id=world.tenant_id,
            account_id=world.owner,
            agent_uuid=agent_uuid,
            session_factory=world.sm,
            mcp_settings=mcp,
            tool_safety=OPEN_TOOL_SAFETY,
        )
        await lane.call(
            lambda s, g: step_tools.complete(
                s, g, output=None, summary=marker, route=None, reason=marker, now=NOW
            )
        )

    requests.clear()
    lane = Lane(world, [decided], script_opens_session=True)
    if completed:
        lane.attempt = attempt.id
        await lane.call(
            lambda s, g: step_tools.complete(
                s,
                g,
                output=None,
                # The stored mail completion has no summary.
                summary=None,  # pyright: ignore[reportArgumentType]
                route=None,
                reason=None,
                now=NOW,
            )
        )
        executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
        await runs.execute(
            world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
        )
        assert lane.sessions == []
        assert requests == []
        async with world.sm() as session:
            [finished] = await workflow_runs.list_attempts(session, claimed.step.id)
        assert finished.status == "succeeded"
        assert (await world.steps(run.id))["a"].status == "succeeded"
        return
    later = NOW + timedelta(minutes=5)
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    configure_log_level("INFO")
    try:
        with capture_sentry() as transport:
            await runs.execute(
                world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
            )
            assert lane.sessions == []
            assert provider.events[old.id] == []
            assert old.id not in provider.pending_agent_update
            assert provider.sent_batches == []
            async with world.sm() as session:
                [failed] = await workflow_runs.list_attempts(session, claimed.step.id)
            assert (failed.status, failed.error_class, failed.session_id) == (
                "failed",
                "retryable",
                old.id,
            )
            assert (await world.steps(run.id))["a"].status == "ready"
            again = await world.claim(run.id, "a", now=later)
            executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: later)
            await runs.execute(
                world.sm, world.settings, {"agent": executor}, again, clock=lambda: later
            )
            sentry_sdk.flush()
    finally:
        structlog.reset_defaults()
    assert marker not in capsys.readouterr().out
    assert marker not in transport.rendered()
    assert lane.sessions == [None]
    assert lane.resumes == [False]
    assert len(provider.sent_batches) == 1 and provider.sent_batches[0][0] != old.id
    replacement = provider.sessions[provider.sent_batches[0][0]]
    assert replacement.agent.skills == []
    assert len(replacement.agent.tools) == 1
    assert replacement.resources == []
    assert len(replacement.vault_ids) == 1
    toolset = replacement.agent.tools[0]
    assert toolset.type == "mcp_toolset"
    assert toolset.mcp_server_name == "daimon-mcp"
    assert {config.name for config in toolset.configs if config.enabled} == {
        "lead_intake_read_source",
        "lead_intake_decide",
    }
    assert toolset.default_config.permission_policy.model_dump(mode="json") == {
        "type": "always_ask"
    }
    assert (await world.steps(run.id))["a"].status == "succeeded"
    async with world.sm() as session:
        attempts = await workflow_runs.list_attempts(session, claimed.step.id)
        shown = await run_views.step_detail(session, run, "a", None, now=NOW)
        events = await list_events(session, run.id)
        briefs = await step_events(session, run.id, step_key="a", types=[step_tools.BRIEF_SENT])
        old_usage = await workflow_runs.attempt_of_session(
            session, run_id=run.id, session_id=old.id, at=later
        )
        new_usage = await workflow_runs.attempt_of_session(
            session, run_id=run.id, session_id=replacement.id, at=later
        )
    assert [a.session_id for a in attempts] == [old.id, replacement.id]
    [brief] = briefs
    assert brief.data["attempt"] == str(attempts[1].id)
    assert old_usage == (claimed.step.id, attempts[0].id)
    assert new_usage == (claimed.step.id, attempts[1].id)
    assert shown is not None
    assert marker not in shown.model_dump_json() and marker not in str(events)
    await world.verified(run.id)


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        (
            "mail_step_held",
            "This step is closed, but its channel is limited to itself, so it can't run. "
            "Move it to another channel.",
        ),
        (
            "content_free_path_unsupported",
            "This closed step cannot run on its agent's current model provider. "
            "Ask an admin to choose a provider that limits the step to its listed tools. "
            "Nothing was read.",
        ),
        ("step_failed", "Closed step failed."),
    ],
)
async def test_a_mail_decision_stores_only_the_fixed_sentence_for_its_reason(
    db_session: AsyncSession, reason: str, expected: str
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await world.execute(claimed, Failed("gate", "MODEL_PROSE_9d1", reason))
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed"
    assert step.error_message == expected
    assert "MODEL_PROSE_9d1" not in step.model_dump_json()


async def test_a_mail_decision_cuts_a_provider_error_logged_by_the_turn_driver(
    db_session: AsyncSession, capsys: pytest.CaptureFixture[str]
) -> None:
    import sentry_sdk
    import structlog
    from daimon.core.logging_setup import clear_process_state, configure_logging
    from daimon.core.observability import capture_exception_with_scope
    from daimon.testing.sentry_capture import capture_sentry
    from daimon.testing.turn_fakes import FakeAnthropic, RaiseStatus, run_turn_on_leg

    marker = "PRIVATE_MAIL_MARKER_38af4"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")

    async def provider_error(lane: Lane, work: StepWork, message: str) -> Failed:
        fake = FakeAnthropic()
        fake.beta.sessions.events.stream_scripts = [[RaiseStatus(status_code=400, message=marker)]]
        state = await run_turn_on_leg(fake)
        assert state.error is not None and state.error.kind == "upstream"
        capture_exception_with_scope(RuntimeError(state.error.message))
        return Failed("fatal", state.error.message)

    lane = Lane(world, [provider_error])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    configure_logging("INFO", process="test")
    try:
        with capture_sentry() as transport:
            await runs.execute(
                world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
            )
            sentry_sdk.flush()
    finally:
        structlog.reset_defaults()
        clear_process_state()
    output = capsys.readouterr()
    rendered = output.out + output.err
    assert marker not in rendered and marker not in transport.rendered()
    assert '"event": "turn.failed"' in rendered and transport.payloads
    assert (await world.steps(run.id))["a"].error_message == "Closed step failed."
    await world.verified(run.id)


async def test_an_escaping_deciding_turn_error_is_reported_with_fixed_text(
    db_session: AsyncSession, capsys: pytest.CaptureFixture[str]
) -> None:
    """Entry: runs.execute; outer frame: its content-free scope; escaping logger:
    runs.execute's step classifier after AgentStepExecutor unwinds.
    """
    import sentry_sdk
    import structlog
    from daimon.core.logging_setup import clear_process_state, configure_logging
    from daimon.testing.sentry_capture import capture_sentry

    marker = "PRIVATE_MAIL_MARKER_38af4"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")

    async def broken_target(_work: StepWork) -> tuple[str, str]:
        raise RuntimeError(f"turn quoted {marker}")

    executor = AgentStepExecutor(
        world.sm, world.settings, Lane(world, []), targets=broken_target, clock=lambda: NOW
    )
    configure_logging("INFO", process="test")
    try:
        with capture_sentry() as transport:
            await runs.execute(
                world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW
            )
            sentry_sdk.flush()
    finally:
        structlog.reset_defaults()
        clear_process_state()
    rendered = capsys.readouterr().out
    assert '"event": "workflow.step.errored"' in rendered
    assert marker not in rendered and marker not in transport.rendered()
    assert any(
        isinstance(payload, dict)
        and any(
            value.get("type") == "RuntimeError"
            for value in (payload.get("exception") or {}).get("values", [])
        )
        for payload in transport.payloads
    ), "the escaping worker error must reach the error reporter"
    assert (await world.steps(run.id))["a"].error_message == "Closed step failed."
    await world.verified(run.id)


async def test_a_mail_decision_stores_a_fixed_brief_and_logs_no_exception_text(
    db_session: AsyncSession,
) -> None:
    marker = "PRIVATE_MAIL_MARKER_05e34"
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": f"Read this mail: {marker}",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    lane = Lane(world, [raises(RuntimeError(marker))])
    with capture_logs() as logs:
        await drive(world, run.id, lane)
    assert len(lane.steps) == 1 and lane.steps[0].session_terms is not None
    async with world.sm() as session:
        events = await list_events(session, run.id)
    briefs = [e.data for e in events if e.type == step_tools.BRIEF_SENT]
    assert len(briefs) == 1 and briefs[0]["brief"] == "Closed step started."
    assert marker not in str(logs)
    assert any(log["event"] == "workflow.step.errored" for log in logs)
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed" and step.error_message == "Closed step failed."
    await world.verified(run.id)


@pytest.mark.parametrize(
    "provider",
    sorted({p.provider for p in PROFILES.values()} - {"anthropic"}) + ["future_provider"],
)
async def test_mail_decision_refuses_other_turn_path_before_brief_or_session(
    db_session: AsyncSession,
    provider: str,
) -> None:
    nodes = {
        "a": {
            "kind": "agent",
            "instructions": "Read and decide this mail",
            "tools": [READ_SOURCE_TOOL, DECIDE_TOOL],
            "session": "fresh",
        }
    }
    world = await make_world(db_session, nodes, "a")
    run = await world.run()
    claimed = await world.claim(run.id, "a")
    lane = Lane(
        world,
        [idle],
        place=StepPlace(admitted=cast("Any", SimpleNamespace(native=provider))),
    )
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    step = (await world.steps(run.id))["a"]
    assert step.status == "failed"
    assert step.error_message == mail_step_storage.PATH_UNSUPPORTED_MESSAGE
    assert not lane.sessions and not lane.messages
    async with world.sm() as session:
        events = await list_events(session, run.id)
    assert not any(e.type == step_tools.BRIEF_SENT for e in events)
    await world.verified(run.id)


def test_no_hosted_backend_supports_mail_session_terms() -> None:
    from daimon.core.turn.runtimes import hosted_backend

    assert [
        p.profile_id
        for p in PROFILES.values()
        if (b := hosted_backend(p.profile_id)) and b.mail_session_terms
    ] == []


def test_only_a_deciding_step_receives_issued_session_terms() -> None:
    import inspect
    from dataclasses import fields

    from daimon.core.execution_grant import WorkflowExecution
    from daimon.core.sessions import create_session
    from daimon.core.workflows.step_session_terms import StepSessionTerms, for_step

    run_id, step_id, execution_id = uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    ids = dict(run_id=run_id, step_id=step_id, execution_id=execution_id)
    ordinary = AgentNode(kind="agent", instructions="Work normally")
    assert for_step(ordinary, **ids) is None
    deciding = AgentNode(kind="agent", instructions="Decide", tools=[DECIDE_TOOL])
    terms = for_step(deciding, **ids)
    assert terms is not None
    assert terms.tools == {"daimon-mcp/lead_intake_read_source", "daimon-mcp/lead_intake_decide"}
    assert terms.skills == () and terms.builtins == frozenset()
    with pytest.raises(TypeError):
        StepSessionTerms()
    with pytest.raises(TypeError):
        terms._step_id = uuid.uuid4()  # type: ignore[misc]

    async def on_session(_sid: str) -> None:
        pass

    def build_step(workflow_run_id: uuid.UUID, workflow_step_id: uuid.UUID) -> StepTurn:
        return StepTurn(
            tools=StepTools(),
            decide=lambda base: base,
            workflow_run_id=workflow_run_id,
            workflow_step_id=workflow_step_id,
            on_session=on_session,
            session_terms=terms,
        )

    step = build_step(run_id, step_id)
    assert step.session_terms is terms
    error = "mail decision session requires issued step terms"
    with pytest.raises(ValueError, match=error):
        build_step(uuid.uuid4(), step_id)
    with pytest.raises(ValueError, match=error):
        build_step(run_id, uuid.uuid4())
    with pytest.raises(ValueError, match=error):
        replace(step, workflow_step_id=uuid.uuid4())
    forged = object.__new__(StepSessionTerms)
    object.__setattr__(forged, "_execution", WorkflowExecution(run_id, execution_id))
    object.__setattr__(forged, "_step_id", step_id)
    with pytest.raises(ValueError, match=error):
        replace(step, session_terms=forged)
    assert "content_free" not in {f.name for f in fields(StepTurn)}
    assert not hasattr(StepTurn, "content_free")
    assert "mail_deciding" not in inspect.signature(create_session).parameters


_ENDPOINT = "https://daimon.example/mcp"


def _agent_tools(daimon: str = DAIMON_SERVER_NAME, *, default_on: bool) -> list[dict[str, Any]]:
    """An agent offering some of Daimon's tools (lead intake's, another lead tool and a carded
    one; not `lead_intake_resolve`, which is off when its toolset is `default_on`) and a CRM."""
    on = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    offered = [READ_SOURCE_TOOL, DECIDE_TOOL, RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL]
    offered += ["daimon-mcp/lead_intake_get", "daimon-mcp/remove_my_data"]
    return [
        {"type": "agent_toolset_20260401", "default_config": on, "configs": []},
        {
            "type": "mcp_toolset",
            "mcp_server_name": daimon,
            "default_config": {**on, "enabled": default_on},
            "configs": [
                *({"name": key.split("/", 1)[1], **on} for key in offered),
                {"name": "lead_intake_resolve", **on, "enabled": False},
            ],
        },
        {"type": "mcp_toolset", "mcp_server_name": "crm", "default_config": on, "configs": []},
    ]


async def _gated(
    tools: StepTools,
    *,
    daimon: str = DAIMON_SERVER_NAME,
    daimon_url: str = _ENDPOINT,
    public_url: str | None = _ENDPOINT,
    default_on: bool = False,
) -> dict[str, list[str]]:
    """What a step's session runs once the unattended gate has it: each server's enabled
    tools ("" for the built-ins), from `_agent_tools`. Every MCP tool left is off by default
    and asks, on a server the agent had."""
    servers = [
        {"name": daimon, "type": "url", "url": daimon_url},
        {"name": "crm", "type": "url", "url": "https://crm.example/mcp"},
    ]
    agent = ma_agent(tools=_agent_tools(daimon, default_on=default_on), mcp_servers=servers)
    gated = await constrain_capabilities(
        ma_session(agent=agent),
        ToolSafetyPolicy(),
        public_url=public_url,
        session_factory=None,
        tenant_id=None,
        step_tools=tools,
    )
    kept = {s["name"]: s["url"] for s in gated.send.mcp_servers}
    assert kept.items() <= {s["name"]: s["url"] for s in servers}.items(), "no new destination"
    toolsets = [t for t in gated.send.tools if t["type"] == "mcp_toolset"]
    assert {t["mcp_server_name"] for t in toolsets} == set(kept)
    for t in toolsets:
        assert not t["default_config"]["enabled"], t
        assert t["default_config"]["permission_policy"]["type"] == "always_ask", t
        assert {c["permission_policy"]["type"] for c in t["configs"]} <= {"always_ask"}, t
    return {
        t.get("mcp_server_name") or "": [c["name"] for c in t["configs"] if c.get("enabled")]
        for t in gated.send.tools
    }


async def test_the_decider_holds_a_decide_step_to_its_mail_and_its_decision() -> None:
    attempt = uuid.uuid4()
    node = AgentNode.model_validate(DECIDES["each"]["do"])
    decide = step_decider(
        node, attempt_id=attempt, policy=ToolSafetyPolicy(), writes=None, propose=None
    )(PolicyApproval(decide=_allow)).decide

    def daimon(tool: str, **args: object) -> ToolCall:
        return ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="call_tool",
            input={"name": tool, "arguments": args},
        )

    cases = {
        "read its mail": daimon("lead_intake_read_source", step=str(attempt), mail="d"),
        "decide": daimon("lead_intake_decide", step=str(attempt), mail="d", draft={}),
        "another step's mail": daimon("lead_intake_read_source", step=str(uuid.uuid4())),
        "finish in words": daimon("complete_step", step=str(attempt)),
        "fail in words": daimon("fail_step", step=str(attempt)),
        "plan": daimon("update_plan"),
        "another lead tool": daimon("lead_intake_get"),
        "a third-party read": ToolCall(tool_use_id="t", server_name="crm", tool_name="search"),
        "web research": ToolCall(tool_use_id="t", server_name=None, tool_name="web_fetch"),
        "another built-in": ToolCall(tool_use_id="t", server_name=None, tool_name="read"),
    }
    got = {k: (await decide(c)).allow for k, c in cases.items()}
    assert got == {
        "read its mail": True,
        "decide": True,
        "another step's mail": False,
        "finish in words": False,
        "fail in words": False,
        "plan": False,
        "another lead tool": False,
        "a third-party read": False,
        "web research": False,
        "another built-in": False,
    }, got
    tools = tools_of(node)
    assert (tools.builtins, tools.own_tools) == (frozenset(), frozenset()), "no web, no own"
    assert {f"{t.server}/{t.tool}" for t in tools.tool_allowlist or ()} == {
        READ_SOURCE_TOOL,
        DECIDE_TOOL,
    }
    # Its session keeps exactly those two, on Daimon's own endpoint only.
    assert await _gated(tools) == {
        "": [],
        DAIMON_SERVER_NAME: ["lead_intake_decide", "lead_intake_read_source"],
    }
    assert await _gated(tools, daimon_url="https://impostor.example/mcp") == {"": []}
    assert replied(node, "Decided: a lead.") is None, "a reply never settles it"
    # Of the skills a step lists, it loads only the lead-intake skill.
    listed = {**DECIDES["each"]["do"], "skills": ["lead-intake", "triage"]}  # as if unchecked
    spec = parse_spec(
        {
            "schema": "daimon.workflow/v1",
            "name": "Lead intake",
            "start": "each",
            "nodes": {**DECIDES, "each": {**DECIDES["each"], "do": listed}},
        }
    )
    pins = {name: SkillPin(id=f"skill_{name}", version="1") for name in ("lead-intake", "triage")}
    work = SimpleNamespace(
        catalog=SimpleNamespace(skill_pins=pins), spec=spec, step=SimpleNamespace(node_id="each")
    )
    inner = spec.nodes["each"]
    assert isinstance(inner, ForEachNode) and isinstance(inner.do, AgentNode)
    # The decide step cannot open files: its brief carries the skill, its session none.
    assert pinned_skills(cast(StepWork, work), inner.do) == []
    written = brief_skills(cast(StepWork, work), inner.do)
    assert [p.id for _, p in written] == ["skill_lead-intake"]


async def test_a_step_keeps_only_the_daimon_tools_it_lists_on_daimon_s_own_endpoint() -> None:
    """The unattended gate gives a step no Daimon tool it did not list or its agent does not
    offer, no carded one, and none at all off Daimon's own endpoint."""

    def listing(*keys: str) -> StepTools:
        return StepTools(frozenset(), frozenset(ServerTool(*k.split("/", 1)) for k in keys))

    decide = listing(DECIDE_TOOL)
    assert await _gated(listing()) == {"": []}, "it lists nothing and gets nothing"
    assert await _gated(listing("crm/lead_intake_decide")) == {
        "": [],
        "crm": ["lead_intake_decide"],
    }, "a third-party tool with a Daimon tool's name opens no Daimon tool"
    assert await _gated(decide) == {"": [], DAIMON_SERVER_NAME: ["lead_intake_decide"]}, (
        "only what it lists, not the agent's other lead tools"
    )
    assert await _gated(listing("daimon-mcp/lead_intake_resolve")) == {"": []}, "switched off"
    for default_on in (False, True):
        assert await _gated(listing("daimon-mcp/lead_intake_resolve"), default_on=default_on) == {
            "": []
        }, "switched off, whatever the toolset's default"
    assert await _gated(listing("daimon-mcp/lead_intake_health"), default_on=True) == {
        "": [],
        DAIMON_SERVER_NAME: ["lead_intake_health"],
    }, "offered by the toolset's default"
    assert await _gated(listing("daimon-mcp/lead_intake_health")) == {"": []}, "not offered"
    session = session_mcp_url(_ENDPOINT, str(uuid.uuid4()))
    assert await _gated(decide, daimon_url=session) == {
        "": [],
        DAIMON_SERVER_NAME: ["lead_intake_decide"],
    }, "a chat thread's session address is Daimon's own"
    assert await _gated(listing("daimon-mcp/remove_my_data")) == {"": []}, "no card can show"
    assert await _gated(decide, public_url=None) == {"": []}, "nothing to verify"
    for alias in ("https://daimon.example/MCP;x", "https://daimon.example/mcp?evil=1"):
        assert await _gated(decide, daimon_url=alias) == {"": []}, alias
    assert await _gated(listing("daimon-alias/lead_intake_decide"), daimon="daimon-alias") == {
        "": []
    }, "another name at Daimon's address is not Daimon's server"


@pytest.mark.parametrize("default_on", [False, True], ids=["allowlist", "default_on"])
async def test_daimon_s_server_lists_a_step_what_its_session_enables(default_on: bool) -> None:
    """The gate and the server's list (`search_transform`) share `step_daimon_names`, for every
    kind of step. The server knows a default-on toolset only as "every tool"
    (`recorded_offers`), so a listed tool such an agent switched off alone is listed and then
    refused: the one recorded difference."""
    ordinary = [
        "daimon-mcp/lead_intake_get",  # offered
        "daimon-mcp/get_long_job",  # kept wherever it is listed
        "daimon-mcp/lead_intake_resolve",  # switched off alone
        "daimon-mcp/lead_intake_health",  # offered only by a default-on toolset
        "daimon-mcp/remove_my_data",  # carded
        "crm/search",
    ]
    nodes = {
        "decide": DECIDES["each"]["do"],
        "research": {"tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL], "session": "fresh"},
        "ordinary": {"tools": ordinary},
        "inherit": {},
    }
    recorded = recorded_offers(enabled_daimon_tools(_agent_tools(default_on=default_on)))
    for kind, fields in nodes.items():
        node = AgentNode.model_validate({"kind": "agent", "instructions": "Work.", **fields})
        tools = tools_of(node)
        listed = step_daimon_names(tools, recorded)
        if kind == "inherit":
            assert listed is None, "it keeps its agent's toolset, and the listing of it"
            continue
        assert listed is not None
        enabled = set((await _gated(tools, default_on=default_on))[DAIMON_SERVER_NAME])
        off = {"lead_intake_resolve"} if default_on and kind == "ordinary" else set[str]()
        assert (listed - enabled, enabled - listed) == (off, set()), kind
        if kind == "ordinary":
            assert enabled >= {*OWN_TOOLS, "lead_intake_get", "get_long_job"}, "not vacuous"


async def test_the_decider_holds_a_research_step_to_a_domain_and_the_web() -> None:
    attempt = uuid.uuid4()
    node = AgentNode.model_validate(
        {
            "kind": "agent",
            "instructions": "Look up the company.",
            "tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL],
            "session": "fresh",
            "untrusted_waiver": "Each lead's company is looked up alone.",
        }
    )
    decide = step_decider(
        node, attempt_id=attempt, policy=ToolSafetyPolicy(), writes=None, propose=None
    )(PolicyApproval(decide=_allow)).decide

    def daimon(tool: str, **args: object) -> ToolCall:
        return ToolCall(
            tool_use_id="t",
            server_name=DAIMON_SERVER_NAME,
            tool_name="call_tool",
            input={"name": tool, "arguments": args},
        )

    cases = {
        "its subject": daimon("lead_intake_research_subject", step=str(attempt)),
        "its lines": daimon("lead_intake_set_research", step=str(attempt), lines=[]),
        "another step's": daimon("lead_intake_research_subject", step=str(uuid.uuid4())),
        "web search": ToolCall(tool_use_id="t", server_name=None, tool_name="web_search"),
        "web fetch": ToolCall(tool_use_id="t", server_name=None, tool_name="web_fetch"),
        "files": ToolCall(tool_use_id="t", server_name=None, tool_name="read"),
        "a mail": daimon("lead_intake_read_source", step=str(attempt)),
        "finish in words": daimon("complete_step", step=str(attempt)),
    }
    got = {k: (await decide(c)).allow for k, c in cases.items()}
    assert got == {
        "its subject": True,
        "its lines": True,
        "another step's": False,
        "web search": True,
        "web fetch": True,
        "files": False,
        "a mail": False,
        "finish in words": False,
    }, got
    tools = tools_of(node)
    assert tools.builtins == {"web_search", "web_fetch"} and tools.own_tools == frozenset()
    assert await _gated(tools) == {
        "": ["web_fetch", "web_search"],
        DAIMON_SERVER_NAME: ["lead_intake_research_subject", "lead_intake_set_research"],
    }
    assert replied(node, "Acme makes tools.") is None, "a reply never settles it"


async def test_a_research_step_whose_item_names_more_than_its_lead_never_starts(
    db_session: AsyncSession,
) -> None:
    """Its brief carries its item and it has the web: an item with any field but the lead
    (an owner's list carrying mail text, say) fails the step before a session starts."""
    researches = {
        "kind": "agent",
        "agent": "helper",
        "instructions": "Look up the company.",
        "tools": [RESEARCH_SUBJECT_TOOL, SET_RESEARCH_TOOL],
        "session": "fresh",
        "untrusted_waiver": "Each lead's company is looked up alone.",
    }
    nodes = {
        "each": {
            "kind": "for_each",
            "items": "${{ inputs.leads }}",
            "as": "lead",
            "do": researches,
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "each")
    item = {"lead": str(uuid.uuid4()), "mail": "SENTINEL mail text"}
    run = await world.run(inputs={"leads": [item]})
    lane = Lane(world, [idle])
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: NOW)
    claimed = await world.claim(run.id, "each[0]", NOW)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: NOW)
    step = (await world.items(run.id))["each[0]"]
    assert step.status == "failed" and step.error_message == (
        "A step that researches a lead takes only that lead: its item names nothing else."
    ), step
    assert lane.sessions == [], "no session ever saw the item"
