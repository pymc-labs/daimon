"""`other_tools`: a call outside a step's approved tools is refused, stops the step, or is asked
of whoever published it."""

from __future__ import annotations

import json
import uuid
from dataclasses import replace
from datetime import datetime, timedelta
from typing import Any

import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta.sessions import BetaManagedAgentsTextBlock
from daimon.core.stores import workflow_proposals, workflow_runs, workflow_waits, workflows
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import Role
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolVerdict
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.turn.state import ToolUseBlock, TurnState
from daimon.core.workflows import always_allow, inbox, run_views, runs, step_tools, waits
from daimon.core.workflows.access import Who
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.core.workflows.runs import StepWork
from daimon.core.workflows.service import Env
from daimon.core.workflows.step_calls import (
    ASKED,
    MAX_ARGUMENTS,
    call_of,
    call_text,
    outcome_of,
    recorded_text,
)
from daimon.testing.factories import make_account
from daimon.testing.workflows import NOW, World, agents_with, make_world
from sqlalchemy.ext.asyncio import AsyncSession

from .test_agent_step import Lane, completes, raises

_WRITE = "crm/update_deal"


def _call(tool: str = "update_deal", server: str = "crm", **args: Any) -> ToolCall:
    return ToolCall(tool_use_id="t", server_name=server, tool_name=tool, input=args)


def _nodes(**step: Any) -> dict[str, Any]:
    a = {"kind": "agent", "agent": "helper", "instructions": "Tidy up", "tools": ["crm/search"]}
    return {"a": a | {"next": "f"} | step, "f": {"kind": "finish"}}


async def _allowed(call: ToolCall) -> ToolConfirmationResult:
    effect = "read" if call.tool_name == "search" else "write"
    verdict = ToolVerdict(outcome="allow", effect=effect, reason="agent_rule_allow")
    return ToolConfirmationResult(allow=True, verdict=verdict)


async def _tries(lane: Lane, *calls: ToolCall) -> list[ToolConfirmationResult]:
    """The step's agent makes the calls, which every other rule allows, and its turn shows how
    each went."""
    assert lane.step is not None and lane.step.on_render is not None, "the step's turn runs"
    decide = lane.step.decide(PolicyApproval(decide=_allowed)).decide
    got: list[ToolConfirmationResult] = []
    for call in calls:
        block = ToolUseBlock(
            "tool_use", f"call-{uuid.uuid4()}", "agent.mcp_tool_use", call.tool_name, call.input,
            mcp_server_name=call.server_name,
        )  # fmt: skip
        await lane.step.on_render(TurnState(content=[block]))
        got.append(said := await decide(call))
        text = BetaManagedAgentsTextBlock(type="text", text=said.deny_message or "ok")
        status = "complete" if said.allow else "failed"
        ended = replace(block, status=status, result_content=[text], is_error=not said.allow)
        await lane.step.on_render(TurnState(content=[ended]))
    return got


async def _record(world: World, run_id: uuid.UUID) -> list[tuple[Any, ...]]:
    """What the run page shows of the step's calls."""
    async with world.sm() as s:
        shown = await run_views.step_detail(s, await world.get(run_id), "a", None, now=NOW)
    assert shown is not None, "the step has run"
    return [
        (a.tool, a.arguments, a.outcome, a.approved_how, a.approved_by and a.approved_by.id)
        for a in shown.activity
    ]


async def _drive(
    world: World, run_id: uuid.UUID, lane: Lane, *, at: datetime = NOW, node: str = "a", **kw: Any
) -> None:
    executor = AgentStepExecutor(world.sm, world.settings, lane, clock=lambda: at, **kw)
    claimed = await world.claim(run_id, node, at)
    await runs.execute(world.sm, world.settings, {"agent": executor}, claimed, clock=lambda: at)


@pytest.mark.parametrize("other", ["refuse", "stop"])
@pytest.mark.parametrize(
    ("call", "step"),
    [
        (_call(), {}),
        (_call("send_message", DAIMON_SERVER_NAME), {}),
        (_call(), {"tools": [_WRITE]}),
    ],
    ids=["unlisted", "daimon's own", "listed change with no rule"],
)
async def test_a_call_outside_the_approved_tools_is_refused_or_stops_the_step(
    db_session: AsyncSession, call: ToolCall, step: dict[str, Any], other: str
) -> None:
    world = await make_world(
        db_session, _nodes(**step), "a", spec_fields={"defaults": {"other_tools": other}}
    )
    await world.grant_all()
    run = await world.run()
    got: list[bool] = []

    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        got.extend(r.allow for r in await _tries(lane, call, _call("search")))
        await completes(None)(lane, work, message)

    await _drive(world, run.id, Lane(world, [agent]))
    ran, after = await world.get(run.id), (await world.steps(run.id))["a"]
    if other == "refuse":
        assert got == [False, not step], "told no, and it goes on"
        assert after.status == "succeeded", after
        return
    assert got == [False, False], "nothing more runs in a step that has stopped"
    assert (ran.status, after.status) == ("failed", "failed"), "with no other try"
    assert call.key in (after.error_message or ""), f"it names the tool: {after.error_message}"


async def test_a_test_run_asks_nobody_about_a_call_and_refuses_it(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _nodes(other_tools="ask"), "a")
    run = await world.run(mode="test")
    got: list[ToolConfirmationResult] = []

    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        got.extend(await _tries(lane, _call()))
        await completes(None)(lane, work, message)

    await _drive(world, run.id, Lane(world, [agent]))
    assert [r.allow for r in got] == [False], f"it changes nothing: {got}"
    assert (await world.steps(run.id))["a"].status == "succeeded", "and waits for nobody"


async def test_a_call_after_the_result_asks_nobody(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _nodes(other_tools="ask"), "a")
    await world.grant_all()
    run = await world.run()
    got: list[ToolConfirmationResult] = []

    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        await completes(None)(lane, work, message)
        got.extend(await _tries(lane, _call()))

    await _drive(world, run.id, Lane(world, [agent]))
    assert "already has a result" in (got[0].deny_message or ""), f"a yes would be lost: {got}"
    assert (await world.steps(run.id))["a"].status == "succeeded", "and it waits for nobody"


async def _parked(db: AsyncSession, **step: Any) -> tuple[World, Any, Lane, Any, list[Any]]:
    """A live step whose agent asked to update one deal, waiting for the answer."""
    world = await make_world(db, _nodes(other_tools="ask", timeout="1m", **step), "a")
    tenant = await get_tenant(db, world.tenant_id)
    assert tenant is not None, "the workflow's workspace exists"
    starter = await make_account(db, tenant=tenant)
    await set_role(db, starter.id, Role.ADMIN)
    await db.commit()
    await world.grant_all()
    run = await world.run(triggered_by={"kind": "person", "account_id": str(starter.id)})
    got: list[ToolConfirmationResult] = []

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        got.extend(await _tries(lane, _call(id=1)))
        with pytest.raises(step_tools.StepRefused, match="asks are still open"):
            await completes(None)(lane, work, message)

    async def again(lane: Lane, work: StepWork, message: str) -> None:
        got.append(ToolConfirmationResult(allow=False, deny_message=message))
        tried = await _tries(lane, _call(id=1), _call(id=1), _call(id=2))
        got.extend(tried)
        if not any(r.deny_message == ASKED for r in tried):  # else the step waits once more
            await completes(None)(lane, work, message)

    lane = Lane(world, [asks, again])
    await _drive(world, run.id, lane)
    step_row = (await world.steps(run.id))["a"]
    assert (step_row.status, step_row.waiting_reason) == ("waiting", "approval"), step_row
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step_row.id))[-1]
    assert (wait.addressees, wait.deliver) == ([str(world.owner)], "dm"), "only its publisher"
    env = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW)
    card = await inbox.item(env, wait.id)
    assert card.kind == "other_tools", "the web card tells it from a proposals review"
    (shown,) = card.proposals
    assert (shown["tool"], shown["detail"]) == (_WRITE, "id: 1"), "the exact call"
    admin = Who(world.tenant_id, starter.id, admin=True)
    with pytest.raises(waits.NotYours):
        await waits.decide_wait(
            world.sm, world.settings, admin, wait.id, waits.Answer(route=waits.APPROVE),
            via="web", now=NOW,
        )  # fmt: skip
    return world, run, lane, wait, got


async def _answers(world: World, wait: Any, route: str) -> None:
    who = Who(world.tenant_id, world.owner)
    answer = waits.Answer(route=route)
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)


async def test_an_allowed_call_goes_out_once_exactly_as_it_was_shown(
    db_session: AsyncSession,
) -> None:
    world, run, lane, wait, got = await _parked(db_session)
    await _answers(world, wait, waits.APPROVE)
    # An hour is far past the step's one-minute timeout, which waiting never uses up.
    await _drive(world, run.id, lane, at=NOW + timedelta(hours=1))
    assert '{"id": 1}' in (got[1].deny_message or ""), "its session hears what it may do"
    assert [r.allow for r in got] == [False, False, True, False, False], "that call, one time"
    assert lane.sessions == [None, "ses_1"], "in the session that asked"
    assert await _record(world, run.id) == [
        (_WRITE, '{"id": 1}', "done", "once", str(world.owner)),
        (_WRITE, '{"id": 1}', "refused", None, None),
        (_WRITE, '{"id": 2}', "waiting", None, None),
    ], "the run says who allowed it"


@pytest.mark.parametrize("answer", [waits.REJECT, None], ids=["refused", "no answer"])
async def test_a_call_nobody_allowed_never_goes_out_and_the_step_goes_on(
    db_session: AsyncSession, answer: str | None
) -> None:
    world, run, lane, wait, got = await _parked(db_session)
    if answer is None:
        assert wait.expires_at == NOW + timedelta(days=1)
        async with world.sm() as s:
            [due] = await workflow_runs.due_waits(s, kind="approval", now=wait.expires_at, limit=5)
        await waits.on_due(world.sm, world.settings, due, now=wait.expires_at)
    else:
        await _answers(world, wait, answer)
    await _drive(world, run.id, lane, at=NOW + timedelta(days=1))
    assert not any(r.allow for r in got), "nothing goes out"
    told = "No one answered in time" if answer is None else "Refused."
    assert told in (got[1].deny_message or ""), f"its session hears why, and goes on: {got[1]}"
    outcomes = {(args, outcome) for _, args, outcome, *_ in await _record(world, run.id)}
    assert ('{"id": 1}', "waiting") not in outcomes, "the run says that it was refused"


@pytest.mark.parametrize("since", [None, "the step changed", "somebody else has published"])
async def test_always_allow_publishes_that_tool_for_that_step_and_nothing_else(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, since: str | None
) -> None:
    """Never over another's version: that would put all of their steps in this person's name."""
    world, run, lane, wait, got = await _parked(db_session)
    other = uuid.UUID(run.triggered_by["account_id"])
    listed = agents_with({"helper": ["crm/search", _WRITE]})
    monkeypatch.setattr(always_allow, "tenant_agents", lambda *_: listed)

    said: list[str] = []

    async def always(work: StepWork, tools: Any, by: uuid.UUID) -> str:
        client = AsyncAnthropic(api_key="test")
        found = await always_allow.always_allow(world.sm, world.settings, client, work, tools, by)
        said.append(found)
        return found

    async def flow(s: AsyncSession) -> workflows.WorkflowRow:
        found = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert found is not None, "the workflow exists"
        return found

    async def version(s: AsyncSession) -> workflows.VersionRow:
        found = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
            number=(await flow(s)).live_version or 0,
        )  # fmt: skip
        assert found is not None, "it has a live version"
        return found

    async with world.sm.begin() as s:
        kept = await flow(s)
        draft = kept.draft_spec | {"name": "Edited", "nodes": _nodes(instructions="New words")}
        await workflows.save_draft(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
            base_revision=kept.draft_revision, spec=draft, account_id=other,
        )  # fmt: skip
        if since:
            changed = since == "the step changed"
            await workflows.publish_version(
                s, tenant_id=world.tenant_id, workflow_id=world.workflow_id,
                spec=draft if changed else (await version(s)).spec, spec_hash="h2", source="web",
                published_by=world.owner if changed else other,
            )  # fmt: skip
        before = await version(s)
    await _answers(world, wait, waits.ALWAYS)
    await _drive(world, run.id, lane, always=always)
    assert [r.allow for r in got][2:] == [True, True, True], "it runs from now on in this step"
    assert (await world.steps(run.id))["a"].status == "succeeded", "which can finish after the yes"
    allowed = ("done", "always", str(world.owner))
    assert [row[2:] for row in await _record(world, run.id)] == [allowed] * 3

    async with world.sm() as s:
        live, after = await version(s), await flow(s)
    if since:
        assert live == before and "for this run only" in said[0] and since in said[0], said
        return
    step = {
        **before.spec["nodes"]["a"],
        "tools": ["crm/search", _WRITE],
        "writes": {_WRITE: "allow"},
    }
    assert live.spec["nodes"] == before.spec["nodes"] | {"a": step}, "that tool, on that step"
    assert live.spec["name"] == before.spec["name"], "no pending edit went live with it"
    assert live.maker_account_id == world.owner and _WRITE in (live.note or "")
    edited_step = after.draft_spec["nodes"]["a"]
    assert edited_step["tools"] == ["crm/search", _WRITE], "the draft has it too"
    assert edited_step["instructions"] == "New words", "and keeps its own edits"
    assert after.draft_updated_by_account_id == other, "and who made them"


async def test_always_allow_holds_on_the_next_run_of_a_step_without_a_list(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The agent's own rule asks about each change; the step's rule for this tool answers it."""
    asks_first = ToolVerdict(outcome="ask", effect="write", reason="agent_rule_ask")

    async def rule_asks(call: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=False, deny_message="asks", verdict=asks_first)

    monkeypatch.setitem(globals(), "_allowed", rule_asks)
    monkeypatch.setattr(always_allow, "tenant_agents", lambda *_: agents_with({"helper": [_WRITE]}))
    node = {"kind": "agent", "agent": "helper", "instructions": "x", "other_tools": "ask"}
    world = await make_world(db_session, {"a": node | {"next": "f"}, "f": {"kind": "finish"}}, "a")
    await world.grant_all()
    got: list[bool] = []

    async def tries(lane: Lane, work: StepWork, message: str) -> None:
        got.extend(r.allow for r in await _tries(lane, _call(id=len(got))))

    async def always(work: StepWork, tools: Any, by: uuid.UUID) -> str:
        client = AsyncAnthropic(api_key="test")
        return await always_allow.always_allow(world.sm, world.settings, client, work, tools, by)

    run = await world.run()
    lane = Lane(world, [tries, completes(None)])
    await _drive(world, run.id, lane)
    async with world.sm() as s:
        [wait] = await workflow_waits.waits_of_step(s, (await world.steps(run.id))["a"].id)
    await _answers(world, wait, waits.ALWAYS)
    await _drive(world, run.id, lane, always=always)

    async with world.sm() as s:
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None and flow.live_version is not None
        live = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id, number=flow.live_version
        )
        grants = await workflow_runs.live_grants(
            s, workflow_id=world.workflow_id, version=flow.live_version
        )
    assert live is not None and live.spec["nodes"]["a"]["writes"] == {_WRITE: "allow"}
    given = [(g.kind, g.node_id, g.approved_by_account_id) for g in grants]
    assert ("unattended_write", "a", world.owner) in given, "publishing it approved the change"

    async def runs_on(lane: Lane, work: StepWork, message: str) -> None:
        await tries(lane, work, message)
        await completes(None)(lane, work, message)

    later = await world.run()
    await _drive(world, later.id, Lane(world, [runs_on]))
    assert got == [False, True], "nobody is asked again"
    assert (await _record(world, later.id))[0][2:] == ("done", "publish", str(world.owner))


async def test_a_lost_session_never_starts_again_after_a_change(db_session: AsyncSession) -> None:
    """A new conversation knows nothing of a change it may have made, so a person decides."""
    rules = {"tools": ["crm/search", "crm/set"], "writes": {"crm/set": "allow"}}
    world = await make_world(db_session, _nodes(other_tools="ask", **rules), "a")
    await world.grant_all()
    run = await world.run()

    async def changes_then_asks(lane: Lane, work: StepWork, message: str) -> None:
        change = runs.StepChange(work.run.id, work.step.id, "a", lane.attempt, "crm/set", "d1")
        assert await runs.send_change(world.sm, change, now=NOW) is None
        await _tries(lane, _call(id=1))

    lost = raises(AdmissionDenied(reason="backend_unsupported", cause="session_lost"))
    lane = Lane(world, [changes_then_asks, lost, completes(None)])
    await _drive(world, run.id, lane)
    async with world.sm() as s:
        [wait] = await workflow_waits.waits_of_step(s, (await world.steps(run.id))["a"].id)
    await _answers(world, wait, waits.REJECT)
    await _drive(world, run.id, lane)
    after = (await world.steps(run.id))["a"]
    assert (after.status, len(lane.messages)) == ("unknown", 2), "the brief is not sent again"
    assert after.error_message == runs.MAY_HAVE_CHANGED


async def test_a_run_shows_what_each_call_sent_and_who_approved_it(
    db_session: AsyncSession,
) -> None:
    listed = {"tools": ["crm/search", _WRITE], "writes": {_WRITE: "allow"}}
    world = await make_world(db_session, _nodes(**listed), "a")
    await world.grant_all()
    run = await world.run()

    async def agent(lane: Lane, work: StepWork, message: str) -> None:
        secret = "https://x.test/?token=hunter2"
        await _tries(
            lane, _call("search", q=secret), _call(note="x" * 9000, zone="north"), _call("drop")
        )
        await completes(None)(lane, work, message)

    await _drive(world, run.id, Lane(world, [agent]))
    search, update, drop = await _record(world, run.id)
    assert search[2:] == ("done", None, None), "a read needs nobody's yes"
    assert "hunter2" not in search[1], f"no secret is kept: {search}"
    assert update[2:] == ("done", "publish", str(world.owner)), "publishing was the yes"
    assert len(update[1]) <= MAX_ARGUMENTS and "more characters" in update[1], "what it sent is cut"
    assert json.loads(update[1])["zone"] == "north", "and still names every argument"
    assert drop == ("crm/drop", "{}", "refused", None, None)


async def test_an_allowed_call_the_agent_never_made_shows_as_not_sent(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, _nodes(other_tools="ask"), "a")
    await world.grant_all()
    run = await world.run()

    async def asks(lane: Lane, work: StepWork, message: str) -> None:
        await _tries(lane, _call(id=1))

    lane = Lane(world, [asks, completes(None)])
    await _drive(world, run.id, lane)
    assert [row[2] for row in await _record(world, run.id)] == ["waiting"]
    async with world.sm() as s:
        [wait] = await workflow_waits.waits_of_step(s, (await world.steps(run.id))["a"].id)
    await _answers(world, wait, waits.APPROVE)
    await _drive(world, run.id, lane)
    assert (await world.steps(run.id))["a"].status == "succeeded"
    assert [row[2] for row in await _record(world, run.id)] == ["not_sent"], "nobody waits for it"


async def test_a_tools_error_that_quotes_daimons_words_shows_as_failed(
    db_session: AsyncSession,
) -> None:
    """Nobody was asked about it, so nobody is waiting for an answer."""
    world = await make_world(db_session, _nodes(), "a")
    await world.grant_all()
    run = await world.run()

    async def quotes(lane: Lane, work: StepWork, message: str) -> None:
        assert lane.step is not None and lane.step.on_render is not None, "the step's turn runs"
        text = BetaManagedAgentsTextBlock(type="text", text=f"Upstream said: {ASKED}")
        failed = ToolUseBlock(
            "tool_use", "call-1", "agent.mcp_tool_use", "search", {}, mcp_server_name="crm",
            status="failed", is_error=True, result_content=[text],
        )  # fmt: skip
        await lane.step.on_render(TurnState(content=[failed]))

    await _drive(world, run.id, Lane(world, [quotes, completes(None)]))
    assert (await world.steps(run.id))["a"].status == "succeeded"
    assert [row[2] for row in await _record(world, run.id)] == ["failed"]


async def test_a_reviewed_change_shows_what_became_of_it(db_session: AsyncSession) -> None:
    world = await make_world(db_session, _nodes(), "a")
    await world.grant_all()
    run = await world.run()
    step = (await world.claim(run.id, "a")).step
    results: list[tuple[workflow_proposals.Status, Any]] = [
        ("rejected", ("refused", None, None)),
        ("sent", ("done", "once", str(world.owner))),
        ("unknown", ("failed", "once", str(world.owner))),
        ("proposed", ("waiting", None, None)),
    ]
    async with world.sm.begin() as s:
        for n, (status, _) in enumerate(results):
            args = {"n": n, "b": 1}
            await workflow_runs.save_call(
                s, tenant_id=world.tenant_id, step_id=step.id, call_id=str(n), tool=_WRITE,
                arguments=call_text(args), outcome="waiting", approved=None, now=NOW,
            )  # fmt: skip
            added = await workflow_proposals.add_proposal(
                s, tenant_id=world.tenant_id, step_id=step.id, server_url="https://crm.test",
                tool=_WRITE, arguments=args, reason=None,
            )  # fmt: skip
            if status == "proposed":
                continue
            assert added is not None, "the step has room for it"
            yes = [] if status == "rejected" else [added[1].id]
            await workflow_proposals.decide_proposals(
                s, step.id, approved=yes, by=world.owner, now=NOW
            )
            if yes:
                await workflow_proposals.settle_proposal(
                    s, added[1].id, status=status, result=None, now=NOW
                )
    assert [row[2:] for row in await _record(world, run.id)] == [shown for _, shown in results]


async def test_calls_past_the_limit_leave_one_line_saying_so(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(workflow_runs, "CALL_LIMIT", 2)
    world = await make_world(db_session, _nodes(), "a")
    run = await world.run()
    step = (await world.claim(run.id, "a")).step
    async with world.sm.begin() as s:
        for outcome in (None, "done"):  # each call is saved as it starts and as it ends
            for n in range(5):
                await workflow_runs.save_call(
                    s, tenant_id=world.tenant_id, step_id=step.id, call_id=str(n), tool=_WRITE,
                    arguments="{}", outcome=outcome, approved=None, now=NOW,
                )  # fmt: skip
        rows = await workflow_runs.list_activity(s, step.id)
    assert [(r.kind, r.outcome) for r in rows] == [("tool", "done")] * 2 + [("note", None)]
    assert "not kept" in rows[-1].text


def test_a_call_through_daimon_is_kept_as_the_connections_tool() -> None:
    inner = {"connection": "crm", "tool": "update_deal", "arguments": {"id": 1}}
    for name, sent in (
        ("use_tool", inner),
        ("call_tool", {"name": "use_tool", "arguments": inner}),
    ):
        block = ToolUseBlock(
            "tool_use", "t", "agent.mcp_tool_use", name, sent, mcp_server_name=DAIMON_SERVER_NAME
        )
        assert (call_of(block).key, call_of(block).input) == (_WRITE, {"id": 1}), name


@pytest.mark.parametrize(
    ("said", "failed", "outcome"),
    [
        ("Ticket 12: Recorded as proposal by Ana", False, "done"),
        (f"A note says: {ASKED}", False, "done"),
        (ASKED, False, "waiting"),
        (recorded_text(3), False, "waiting"),
        (ASKED, True, "waiting"),
        (f"Error: {recorded_text(3)}", True, "waiting"),
        ("Refused crm/drop: no. The tool call did not run.", True, "refused"),
        ("Not found", True, "failed"),
    ],
)
def test_a_result_that_quotes_daimon_is_still_done(said: str, failed: bool, outcome: str) -> None:
    text = BetaManagedAgentsTextBlock(type="text", text=said)
    block = ToolUseBlock(
        "tool_use", "t", "agent.mcp_tool_use", "get", {}, mcp_server_name="crm",
        status="failed" if failed else "complete", result_content=[text], is_error=failed,
    )  # fmt: skip
    assert outcome_of(block) == outcome
