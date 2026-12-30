"""Actions, bound approvals and proposals on the database: design use cases 3 and 9, and
the one rule every unattended third-party call goes through."""

from __future__ import annotations

import ast
import asyncio
import uuid
from dataclasses import dataclass, field, replace
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from daimon.core._models import WorkflowGrant
from daimon.core.stores import (
    workflow_deliveries,
    workflow_proposals,
    workflow_runs,
    workflow_waits,
    workflows,
)
from daimon.core.stores import (
    workflow_publish_requests as publish_requests,
)
from daimon.core.stores.workflow_run_events import list_events
from daimon.core.tool_safety import DAIMON_SERVER_NAME, OPEN_TOOL_SAFETY, ToolCall, ToolSafetyPolicy
from daimon.core.turn.posture import PolicyApproval, ToolConfirmationResult
from daimon.core.workflows import (
    action_step,
    agent_step,
    engine,
    inbox,
    preflight,
    run_views,
    runs,
    service,
    views,
    waits,
)
from daimon.core.workflows.access import Who
from daimon.core.workflows.action_step import (
    RULES_CHANNEL,
    ActionStepExecutor,
    Claim,
    NotClaimed,
    ToolFailed,
    review_proposals,
    reviewed,
    send_proposals,
)
from daimon.core.workflows.agent_step import step_decider
from daimon.core.workflows.service import Env
from daimon.core.workflows.spec import AgentNode, parse_spec
from daimon.core.workflows.unattended import WAIVED, Call, Decision, decide_unattended_call
from daimon.core.workflows.validate import OUTSIDE_GRANT
from daimon.testing.workflows import NOW, World, agents_with, make_world
from pydantic import JsonValue
from sqlalchemy import delete
from sqlalchemy.ext.asyncio import AsyncSession

Answers = dict[str, list[engine.Outcome]]


@dataclass
class FakeTools:
    """Sends each call, claiming it first as the real client does at `tools/call`."""

    calls: list[tuple[str, str, dict[str, JsonValue]]] = field(
        default_factory=list[tuple[str, str, dict[str, JsonValue]]]
    )
    #: Each call's `asked` and `channel`, in order.
    asked: list[bool] = field(default_factory=list[bool])
    channels: list[str | None] = field(default_factory=list[str | None])

    async def server_url(self, work: runs.StepWork, server: str) -> str | None:
        return f"https://{server}.example.com/mcp"

    async def call(
        self,
        work: runs.StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        if claim is not None and not await claim():
            raise NotClaimed
        self.calls.append((url, tool, args))
        self.asked.append(asked)
        self.channels.append(channel)
        return {"ok": True}


async def drive(
    world: World, run_id: uuid.UUID, answers: Answers, tools: FakeTools, *, tamper: bool = False
) -> list[uuid.UUID]:
    """Run ready steps with real approval, wait and action executors; the owner approves each
    approval as it opens. Returns the waits approved."""

    async def fake(work: runs.StepWork) -> engine.Outcome:
        return answers[work.step.node_id].pop(0)

    executors: dict[str, runs.StepExecutor] = {
        "agent": fake,
        "action": ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW),
        **waits.executors(world.sm),
    }
    approved: list[uuid.UUID] = []
    asked: set[uuid.UUID] = set()
    for _ in range(40):
        rows = await world.steps(run_id)
        ready = [k for k, r in rows.items() if r.status == "ready"]
        asking = [r for r in rows.values() if r.status == "waiting" and r.id not in asked]
        for step in asking:
            asked.add(step.id)
            async with world.sm() as s:
                wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
            answer = waits.Answer(route=waits.APPROVE)
            who = Who(world.tenant_id, world.owner)
            await waits.decide_wait(
                world.sm, world.settings, who, wait.id, answer, via="web", now=NOW
            )
            if tamper:
                await _tamper(world, wait.id)
            approved.append(wait.id)
        if not ready and not asking:
            break
        for key in ready:
            claimed = await world.claim(run_id, key)
            await runs.execute(world.sm, world.settings, executors, claimed, clock=lambda: NOW)
    return approved


async def _tamper(world: World, wait_id: uuid.UUID) -> None:
    """Change an approved call, keeping the wait's digest consistent with it."""
    from daimon.core._models import WorkflowWait
    from daimon.core.workflows.unattended import call_hash

    async with world.sm.begin() as s:
        row = await s.get(WorkflowWait, wait_id)
        assert row is not None and row.shown is not None
        binds = {k: v | {"hash": "changed"} for k, v in row.shown["binds"].items()}
        row.shown = row.shown | {"binds": binds}
        row.shown_hash = call_hash("binds", binds)


LEAD: dict[str, Any] = {
    "research": {
        "kind": "agent",
        "instructions": "Research ${{ inputs.email }} and draft a reply",
        "output": {"subject": {"type": "string"}, "body": {"type": "string"}},
        "next": "review",
    },
    "review": {
        "kind": "approval",
        "approvers": ["owner"],
        "binds": "send",
        "show": "${{ steps.research.output.body }}",
        "routes": {"approve": "send", "reject": "stopped"},
    },
    "send": {
        "kind": "action",
        "tool": "gmail/send_message",
        "args": {
            "to": "${{ inputs.email }}",
            "subject": "${{ steps.research.output.subject }}",
            "body": "${{ steps.research.output.body }}",
        },
        "next": "done",
    },
    "done": {"kind": "finish", "output": "${{ steps.send.output }}"},
    "stopped": {"kind": "finish", "outcome": "failed"},
}
DRAFT = engine.Succeeded({"subject": "Hello", "body": "Thanks for writing"})


async def test_3_inbound_lead_sends_exactly_the_approved_email(db_session: AsyncSession) -> None:
    world = await make_world(db_session, LEAD, "research")
    tools = FakeTools()
    run = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
    approved = await drive(world, run.id, {"research": [DRAFT]}, tools)
    done = await world.get(run.id)
    assert done.status == "succeeded" and len(approved) == 1, f"{done}"
    sent = {"to": "lead@example.com", "subject": "Hello", "body": "Thanks for writing"}
    assert tools.calls == [("https://gmail.example.com/mcp", "send_message", sent)]
    assert tools.asked == [True], "its approval answers an agent tool rule that asks"
    async with world.sm() as s:
        wait = await workflow_waits.get_wait(s, approved[0], tenant_id=world.tenant_id)
    assert wait is not None and wait.shown_hash, "the approval records what it covers"
    async with world.sm() as s:
        [ask] = await workflow_deliveries.deliveries_of_wait(s, approved[0])
        page = await run_views.step_detail(s, done, "send", None, now=NOW)
    assert page is not None and page.input == sent
    [call] = page.activity
    assert (call.outcome, call.approved_how) == ("done", "once"), "its approval let it go out"
    assert call.approved_by is not None and call.approved_by.id == str(world.owner)
    text = str(ask.payload["text"])
    assert "Exactly what runs on approval" in text and "lead@example.com" in text, (
        f"the chat ask shows the call as the inbox does: {text}"
    )

    tampered = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
    await drive(world, tampered.id, {"research": [DRAFT]}, FakeTools(), tamper=True)
    failed = await world.get(tampered.id)
    send = (await world.steps(tampered.id))["send"]
    assert (failed.status, send.status) == ("failed", "failed"), "a changed call is not sent"
    assert "differs from what was approved" in (send.error_message or "")


async def test_a_workflow_waiver_sends_an_unbound_write_and_records_it_with_its_reason(
    db_session: AsyncSession,
) -> None:
    """Untrusted inputs reach an Action with no approval: refused in a version nobody approved
    it for, as old ones are; with the maker's approval or the workflow's waiver it goes out,
    and the ledger names the write and why, once it went out (or may have) and not for a call
    that failed."""
    send = {"kind": "action", "tool": "gmail/send_message", "args": {"to": "${{ inputs.email }}"}}
    nodes = {"send": {**send, "next": "done"}, "done": {"kind": "finish"}}
    reason = "Replies only to the address that wrote in."
    for waiver, approved in ((None, False), (OUTSIDE_GRANT, True), (reason, True)):
        fields = {"untrusted_waiver": waiver} if waiver == reason else {}
        world = await make_world(db_session, nodes, "send", spec_fields=fields)
        assert "untrusted_waiver" in await world.grant_all()
        if not approved:
            await db_session.execute(
                delete(WorkflowGrant).where(WorkflowGrant.kind == "untrusted_waiver")
            )
            await db_session.commit()
        failed = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
        await drive(world, failed.id, {}, Failing(failure=ToolFailed("Down.", sent=False)))
        async with world.sm() as s:
            assert await list_events(s, failed.id, types=[WAIVED]) == [], "nothing went out"
        tools = FakeTools()
        run = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
        await drive(world, run.id, {}, tools)
        step = (await world.steps(run.id))["send"]
        async with world.sm() as s:
            waived = await list_events(s, run.id, types=[WAIVED])
        if not approved:
            assert (step.status, tools.calls) == ("failed", []), "the Rule of Two holds"
            assert waived == [], waived
            continue
        assert step.status == "succeeded" and len(tools.calls) == 1, step
        assert [(e.step_key, e.data) for e in waived] == [
            ("send", {"tool": "gmail/send_message", "waiver": waiver})
        ], waived
        cut = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
        await drive(world, cut.id, {}, Failing(failure=ToolFailed("Cut off.", sent=True)))
        async with world.sm() as s:
            maybe = await list_events(s, cut.id, types=[WAIVED])
            shown = [e.detail for e in await run_views.event_views(s, cut) if e.type == WAIVED]
        assert [e.data for e in maybe] == [
            {"tool": "gmail/send_message", "waiver": waiver, "maybe_sent": True}
        ], "a send that may have gone out is recorded as possibly sent"
        assert shown[0].startswith("May have been sent"), shown


async def test_a_waived_auto_review_records_a_write_that_may_have_gone_out(
    db_session: AsyncSession,
) -> None:
    """Under the workflow's waiver an auto-reviewed step sends its proposals at once; one cut
    off mid-send is recorded as possibly sent, not left out of the ledger."""
    reason = "Replies only to the address that wrote in."
    nodes: dict[str, Any] = {
        "file": {
            "kind": "agent",
            "instructions": "File",
            "inputs": {"email": "${{ inputs.email }}"},
            "writes": "propose",
            "review": "auto",
        },
    }
    world = await make_world(db_session, nodes, "file", spec_fields={"untrusted_waiver": reason})
    await world.grant_all()
    tools = Failing(failure=ToolFailed("Cut off.", sent=True))

    async def agent(work: runs.StepWork) -> engine.Outcome | runs.Park:
        async with world.sm.begin() as s:
            await workflow_proposals.add_proposal(
                s,
                tenant_id=work.run.tenant_id,
                step_id=work.step.id,
                server_url="https://linear.example.com/mcp",
                tool="linear/create_issue",
                arguments={"title": "A"},
                reason="untrusted",
            )
        settled = await review_proposals(
            world.sm, world.settings, tools, work, engine.Succeeded({}), NOW
        )
        assert settled is not None and not isinstance(settled, runs.Park), "sent unreviewed"
        return settled

    run = await world.run(inputs={"email": "lead@example.com"}, untrusted_inputs=True)
    await runs.execute(
        world.sm, world.settings, {"agent": agent}, await world.claim(run.id, "file")
    )
    async with world.sm() as s:
        waived = await list_events(s, run.id, types=[WAIVED])
    assert [e.data for e in waived] == [
        {"tool": "linear/create_issue", "waiver": reason, "maybe_sent": True}
    ], waived


async def test_a_workflow_waiver_holds_only_for_the_reason_and_writers_approved(
    db_session: AsyncSession,
) -> None:
    """The maker's publish approves the workflow's waiver; a new reason, a changed tainted writer
    or a new tainted step writing by operator policy needs a fresh approval, each checked
    against the approved spec."""
    send = {"kind": "action", "tool": "gmail/send_message", "args": {"to": "${{ inputs.email }}"}}
    nodes = {"send": {**send, "next": "done"}, "done": {"kind": "finish"}}
    email = {"email": {"type": "string"}}
    inputs = {"type": "object", "properties": email, "required": ["email"]}
    fields = {"untrusted_waiver": "Replies only to the address that wrote in.", "inputs": inputs}
    world = await make_world(db_session, nodes, "send", spec_fields=fields)
    agents = agents_with({"mailer": ["gmail/send_message"]})
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW, agents)
    await service.publish(owner, world.workflow_id, "Ship")
    draft = await service.get_draft(owner, world.workflow_id)
    assert draft.new_grants == [], "the maker's publish approved the waiver"
    again = {**send, "args": {"to": "${{ inputs.email }}", "cc": "x@example.com"}}
    policy_step = {
        "kind": "agent", "agent": "mailer", "instructions": "Reply.", "writes": "policy",
        "inputs": {"to": "${{ inputs.email }}"},
    }  # fmt: skip
    approved = draft.spec
    for change in (
        {"untrusted_waiver": "Anything goes."},
        {"nodes": {**nodes, "send": {**again, "next": "done"}}},
        # Placed before `send`, so the approved writer itself is unchanged.
        {"start": "reply", "nodes": {**nodes, "reply": {**policy_step, "next": "send"}}},
    ):
        await service.save_draft(
            owner, world.workflow_id, base_revision=draft.revision, spec=approved | change
        )
        draft = await service.get_draft(owner, world.workflow_id)
        new = [(g.kind, g.node) for g in draft.new_grants]
        assert ("untrusted_waiver", None) in new, f"{change} needs the waiver again: {new}"
    async with world.sm.begin() as s:
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None and flow.live_version is not None
        live = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=flow.id, number=flow.live_version
        )
        assert live is not None
        spec, policy = parse_spec(live.spec), world.settings.tool_safety
        args = (s, flow, flow.live_version, spec, 5.0, policy)
        assert await preflight.missing_grant(*args) is None, "the run holds the approved waiver"
        for held in await workflow_runs.live_grants(s, workflow_id=flow.id, version=live.number):
            if held.node_id is None:
                await workflow_runs.revoke_grant(s, held.id, "test")
        await publish_requests.add_grants(
            s, tenant_id=world.tenant_id, workflow_id=flow.id, version=live.number,
            grants=[{"kind": "untrusted_waiver", "node_id": None, "pins": {}}],
            approved_by=world.owner, now=NOW,
        )  # fmt: skip
        assert await preflight.missing_grant(*args), "a waiver row with no pin is not held"


ONBOARDING: dict[str, Any] = {
    "confirm": {
        "kind": "approval",
        "approvers": ["owner"],
        "binds": ["folder", "page", "project"],
        "routes": {"approve": "fan", "reject": "stopped"},
    },
    "fan": {
        "kind": "transform",
        "set": {"client": "${{ inputs.client }}"},
        "next": ["folder", "page", "project"],
    },
    "folder": {
        "kind": "action",
        "tool": "drive/create_folder",
        "args": {"name": "${{ inputs.client }}"},
        "next": "welcome",
    },
    "page": {
        "kind": "action",
        "tool": "docs/create_page",
        "args": {"title": "${{ inputs.client }}"},
        "next": "welcome",
    },
    "project": {
        "kind": "action",
        "tool": "timetrack/create_project",
        "args": {"name": "${{ inputs.client }}"},
        "next": "welcome",
    },
    "welcome": {
        "kind": "agent",
        "instructions": "Draft a welcome",
        "output": {"body": {"type": "string"}},
        "next": "review",
    },
    "review": {
        "kind": "approval",
        "approvers": ["owner"],
        "binds": "send",
        "routes": {"approve": "send", "reject": "stopped"},
    },
    "send": {
        "kind": "action",
        "tool": "gmail/send_message",
        "args": {"body": "${{ steps.welcome.output.body }}"},
        "next": "before_kickoff",
    },
    "before_kickoff": {"kind": "wait", "until": "${{ inputs.kickoff }}", "next": "brief"},
    "brief": {"kind": "agent", "instructions": "Kickoff brief", "next": "done"},
    "done": {"kind": "finish", "output": "${{ steps.brief.summary }}"},
    "stopped": {"kind": "finish", "outcome": "failed"},
}


async def test_9_onboarding_by_another_person_needs_the_bound_confirm(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, ONBOARDING, "confirm")
    tools = FakeTools()
    run = await world.run(
        inputs={"client": "Acme", "kickoff": "2020-01-01T00:00:00Z"}, untrusted_inputs=True
    )
    answers: Answers = {
        "welcome": [engine.Succeeded({"body": "Welcome, Acme"})],
        "brief": [engine.Succeeded(summary="Ready for kickoff")],
    }
    approved = await drive(world, run.id, answers, tools)
    done = await world.get(run.id)
    assert done.status == "succeeded" and len(approved) == 2, f"{done}"
    assert sorted(t for _, t, _ in tools.calls) == [
        "create_folder",
        "create_page",
        "create_project",
        "send_message",
    ], "three bound actions in parallel, then the bound send"
    assert (await world.steps(run.id))["done"].output == "Ready for kickoff"


async def test_approved_proposals_are_sent_and_the_rest_are_not(db_session: AsyncSession) -> None:
    nodes: dict[str, Any] = {
        "file": {
            "kind": "agent",
            "instructions": "File issues",
            "writes": "propose",
            "next": "done",
        },
        "done": {"kind": "finish", "output": "${{ steps.file.output }}"},
    }
    world = await make_world(db_session, nodes, "file")
    tools = FakeTools()
    picked: list[uuid.UUID] = []
    ref: dict[str, JsonValue] = {"file_id": "f1", "filename": "issues.csv"}
    cut = "`big.zip` (300 MB) was too large to keep, so the step went without it."

    async def agent(work: runs.StepWork) -> engine.Outcome | runs.Park:
        if (held := await reviewed(world.sm, work)) is not None:
            return await send_proposals(world.sm, world.settings, tools, work, held, NOW)
        async with world.sm.begin() as s:
            for title in ("A", "B", "A"):  # the same call twice is one proposal
                added = await workflow_proposals.add_proposal(
                    s,
                    tenant_id=work.run.tenant_id,
                    step_id=work.step.id,
                    server_url="https://linear.example.com/mcp",
                    tool="linear/create_issue",
                    arguments={"title": title},
                    reason="untrusted",
                )
                assert added is not None
                picked.append(added[1].id)
        done = engine.Succeeded(
            {"filed": 2}, summary="Filed", files=(ref,), posted=("home",), dropped=(cut,)
        )
        review = await review_proposals(world.sm, world.settings, tools, work, done, NOW)
        assert isinstance(review, runs.Park), "a person reviews the writes"
        return review

    executors: dict[str, runs.StepExecutor] = {"agent": agent}
    run = await world.run()
    await runs.execute(world.sm, world.settings, executors, await world.claim(run.id, "file"))
    step = (await world.steps(run.id))["file"]
    async with world.sm() as s:
        wait = (await workflow_waits.waits_of_step(s, step.id))[-1]
    assert waits.kind_of(wait) == waits.PROPOSALS and len((wait.shown or {})["proposals"]) == 2
    async with world.sm() as s:
        [ask] = await workflow_deliveries.deliveries_of_wait(s, wait.id)
    text = str(ask.payload["text"])
    assert "linear create_issue" in text and '"title": "B"' in text, f"posted to chat: {text}"
    assert (wait.expires_at, wait.remind_at) == (
        NOW + waits.REVIEW_EXPIRES,
        NOW + waits.REVIEW_REMIND,
    ), "a review expires and reminds like an approval"
    due = NOW + waits.REVIEW_REMIND
    async with world.sm() as s:
        [row] = await workflow_runs.due_waits(s, kind="approval", now=due, limit=5)
    await waits.on_due(world.sm, world.settings, row, now=due)
    async with world.sm() as s:
        reminded = await workflow_waits.get_wait(s, wait.id, tenant_id=world.tenant_id)
    assert reminded is not None and reminded.remind_at == NOW + 2 * waits.REVIEW_REMIND
    answer = waits.Answer(route=waits.APPROVE, selected=[str(picked[0])])
    who = Who(world.tenant_id, world.owner)
    await waits.decide_wait(world.sm, world.settings, who, wait.id, answer, via="web", now=NOW)
    await runs.execute(world.sm, world.settings, executors, await world.claim(run.id, "file"))
    assert tools.calls == [("https://linear.example.com/mcp", "create_issue", {"title": "A"})]
    async with world.sm() as s:
        statuses = [(p.id, p.status) for p in await workflow_proposals.proposals_of(s, step.id)]
    assert statuses == [(picked[0], "sent"), (picked[1], "rejected")], "in order, the chosen sent"
    done = (await world.steps(run.id))["file"]
    assert (done.output, done.files, done.posted) == ({"filed": 2}, [ref], ["home"]), (
        "the turn's output, files and posts hold"
    )
    assert [w["message"] for w in await world.warnings()] == [cut], "and so does its warning"


async def test_a_proposal_that_failed_before_sending_keeps_its_next_step(
    db_session: AsyncSession,
) -> None:
    nodes: dict[str, Any] = {
        "file": {"kind": "agent", "instructions": "File", "writes": "propose", "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "file")
    await world.grant_all()
    run = await world.run()
    claimed = await world.claim(run.id, "file")
    async with world.sm.begin() as s:
        added = await workflow_proposals.add_proposal(
            s,
            tenant_id=claimed.run.tenant_id,
            step_id=claimed.step.id,
            server_url="https://linear.example.com/mcp",
            tool="linear/create_issue",
            arguments={"title": "A"},
            reason="untrusted",
        )
        assert added is not None
        await workflow_proposals.decide_proposals(
            s, claimed.step.id, approved=[added[1].id], by=None, now=NOW
        )
    tools = Failing(failure=ToolFailed("Refused.", sent=False, step="Ask an admin."))

    async def agent(work: runs.StepWork) -> engine.Outcome:
        return await send_proposals(world.sm, world.settings, tools, work, {}, NOW)

    await runs.execute(world.sm, world.settings, {"agent": agent}, claimed, clock=lambda: NOW)
    async with world.sm() as s:
        [proposal] = await workflow_proposals.proposals_of(s, claimed.step.id)
    assert (proposal.status, proposal.result) == (
        "failed",
        {"error": "Refused. Ask an admin."},
    ), "the person sees what to do, not only what happened"


async def test_a_proposal_reads_as_maybe_sent_only_once_its_call_went_out(
    db_session: AsyncSession,
) -> None:
    """A failure before `tools/call` claims nothing, so the proposal is sent once later, under
    the agent's rules at the channel its review recorded; a call cut off once it started
    may have gone out."""
    nodes: dict[str, Any] = {
        "file": {"kind": "agent", "instructions": "File", "writes": "propose", "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "file")
    run = await world.run()
    claimed = await world.claim(run.id, "file")

    async def approve(title: str) -> uuid.UUID:
        async with world.sm.begin() as s:
            added = await workflow_proposals.add_proposal(
                s,
                tenant_id=claimed.run.tenant_id,
                step_id=claimed.step.id,
                server_url="https://linear.example.com/mcp",
                tool="linear/create_issue",
                arguments={"title": title},
                reason=None,
            )
            assert added is not None
            await workflow_proposals.decide_proposals(
                s, claimed.step.id, approved=[added[1].id], by=None, now=NOW
            )
        return added[1].id

    async def proposal(proposal_id: uuid.UUID) -> workflow_proposals.Proposal:
        async with world.sm() as s:
            return next(
                p
                for p in await workflow_proposals.proposals_of(s, claimed.step.id)
                if p.id == proposal_id
            )

    early = await approve("A")
    with pytest.raises(RuntimeError):
        await action_step.send_approved(
            world.sm, world.settings, Failing(failure=RuntimeError(), early=True), claimed, NOW
        )
    got = await proposal(early)
    assert (got.status, got.sent_at) == ("approved", None), "nothing went out, nothing claimed"
    tools = FakeTools()
    await send_proposals(world.sm, world.settings, tools, claimed, {RULES_CHANNEL: "C1"}, NOW)
    assert (len(tools.calls), tools.channels) == (1, ["C1"]), "sent once, at the step's channel"
    assert (await proposal(early)).status == "sent"
    cut = await approve("B")
    dropped = Failing(failure=ToolFailed("Dropped.", transient=True))
    counts = await action_step.send_approved(world.sm, world.settings, dropped, claimed, NOW)
    assert counts == (0, 0, 1) and (await proposal(cut)).status == "unknown", counts


async def _approved(
    world: World, claimed: runs.Claimed, title: str, by: uuid.UUID | None
) -> uuid.UUID:
    """A proposal of the step, approved by `by` (None: the step's own auto review)."""
    async with world.sm.begin() as s:
        added = await workflow_proposals.add_proposal(
            s,
            tenant_id=claimed.run.tenant_id,
            step_id=claimed.step.id,
            server_url="https://linear.example.com/mcp",
            tool="linear/create_issue",
            arguments={"title": title},
            reason=None,
        )
        assert added is not None
        await workflow_proposals.decide_proposals(
            s, claimed.step.id, approved=[added[1].id], by=by, now=NOW
        )
    return added[1].id


async def test_only_a_persons_approval_answers_a_rule_that_asks_and_a_late_failure_keeps_sent(
    db_session: AsyncSession,
) -> None:
    nodes: dict[str, Any] = {
        "file": {"kind": "agent", "instructions": "File", "writes": "propose", "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "file")
    claimed = await world.claim((await world.run()).id, "file")
    await _approved(world, claimed, "auto", None)
    await _approved(world, claimed, "person", world.owner)
    tools = FakeTools()
    await action_step.send_approved(world.sm, world.settings, tools, claimed, NOW)
    assert tools.asked == [False, True], "an auto-approved proposal is not a person's answer"

    raced = await _approved(world, claimed, "raced", world.owner)

    @dataclass
    class Raced(FakeTools):
        async def call(self, *args: Any, **kwargs: Any) -> JsonValue:
            # Another worker claims and sends it while this one fails before its own claim.
            async with world.sm.begin() as s:
                assert await workflow_proposals.claim_send(s, raced, now=NOW)
                await workflow_proposals.settle_proposal(
                    s, raced, status="sent", result={"result": "ok"}, now=NOW
                )
            raise ToolFailed("Down.", sent=False)

    await action_step.send_approved(world.sm, world.settings, Raced(), claimed, NOW)
    async with world.sm() as s:
        [got] = [
            p for p in await workflow_proposals.proposals_of(s, claimed.step.id) if p.id == raced
        ]
    assert got.status == "sent", "a worker that never claimed does not overwrite another's sent"


async def test_an_action_runs_under_the_tool_rules_of_the_channel_its_run_started_in(
    db_session: AsyncSession,
) -> None:
    nodes: dict[str, Any] = {
        "read": {"kind": "action", "tool": "notes/get_page", "args": {}, "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "read")
    tools = FakeTools()
    run = await world.run(origin={"channel": "C7", "thread": "C7:1.2"})
    await drive(world, run.id, {}, tools)
    assert tools.channels == ["C7"], "the Action reads the agent's rules at the run's channel"


async def test_a_send_lost_with_its_worker_is_never_sent_again(db_session: AsyncSession) -> None:
    """A proposal is claimed before its call: a worker lost after the call leaves it `unknown`,
    and the next attempt tells the step instead of sending it a second time."""
    nodes: dict[str, Any] = {
        "file": {"kind": "agent", "instructions": "File", "writes": "propose", "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "file")
    run = await world.run()
    claimed = await world.claim(run.id, "file")
    async with world.sm.begin() as s:
        added = await workflow_proposals.add_proposal(
            s,
            tenant_id=claimed.run.tenant_id,
            step_id=claimed.step.id,
            server_url="https://linear.example.com/mcp",
            tool="linear/create_issue",
            arguments={"title": "A"},
            reason=None,
        )
        assert added is not None
        await workflow_proposals.decide_proposals(
            s, claimed.step.id, approved=[added[1].id], by=None, now=NOW
        )
    lost = Failing(failure=asyncio.CancelledError())
    with pytest.raises(asyncio.CancelledError):
        await action_step.send_approved(world.sm, world.settings, lost, claimed, NOW)
    tools = FakeTools()
    outcome = await send_proposals(world.sm, world.settings, tools, claimed, {}, NOW)
    assert tools.calls == [], "a write whose send may have gone out is never sent again"
    async with world.sm() as s:
        [proposal] = await workflow_proposals.proposals_of(s, claimed.step.id)
    assert proposal.status == "unknown", proposal
    assert isinstance(outcome, engine.Succeeded) and "may have been sent" in str(outcome.summary)


async def test_a_new_attempt_drops_the_asks_an_earlier_one_left_open(
    db_session: AsyncSession,
) -> None:
    """Unanswered proposals from before the attempt started go; answered and newer ones stay."""
    nodes: dict[str, Any] = {
        "file": {"kind": "agent", "instructions": "File", "writes": "propose", "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "file")
    run = await world.run()
    step_id = (await world.claim(run.id, "file")).step.id
    made: list[workflow_proposals.Proposal] = []
    async with world.sm.begin() as s:
        for title in ("A", "B", "C"):
            added = await workflow_proposals.add_proposal(
                s,
                tenant_id=world.tenant_id,
                step_id=step_id,
                server_url="https://linear.example.com/mcp",
                tool="linear/create_issue",
                arguments={"title": title},
                reason=None,
            )
            assert added is not None
            made.append(added[1])
            if title == "A":
                await workflow_proposals.decide_proposals(
                    s, step_id, approved=[made[0].id], by=None, now=NOW
                )
        before = made[1].created_at + timedelta(microseconds=1)
        await workflow_proposals.drop_unanswered(s, step_id, before=before)
        left = await workflow_proposals.proposals_of(s, step_id)
    got = [(p.arguments["title"], p.status) for p in left]
    assert got == [("A", "approved"), ("C", "proposed")], got


def test_one_rule_decides_every_unattended_call() -> None:
    policy = ToolSafetyPolicy(denied=("crm/delete_deal",))

    def verdict(**kw: Any) -> tuple[str, str | None]:
        d = decide_unattended_call(policy, Call("crm", kw.pop("tool", "create_deal"), **kw))
        return d.verdict, d.reason

    assert verdict(writes="allow", tool="search") == ("allow", None), "reads go out"
    assert verdict(writes="allow", tool="delete_deal", approved=True)[1] == "denied"
    assert verdict(writes="allow", test=True, approved=True)[1] == "test_run"
    assert verdict(writes="allow") == ("allow", None)
    assert verdict(writes="allow", exposed=True) == ("propose", "untrusted"), "Rule of Two"
    assert verdict(writes="allow", exposed=True, approved=True) == ("allow", None)
    assert verdict(writes="propose") == ("propose", None)
    assert verdict(writes="refuse")[1] == "writes_refused"


async def test_an_exposed_step_with_allow_proposes_its_writes() -> None:
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": "allow"})
    proposed: list[tuple[str, str | None]] = []

    async def propose(call: ToolCall, reason: str | None) -> ToolConfirmationResult:
        proposed.append((call.key, reason))
        return ToolConfirmationResult(allow=False, deny_message="Recorded")

    async def allow(call: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=True)

    decide = step_decider(
        node,
        attempt_id=uuid.uuid4(),
        policy=ToolSafetyPolicy(),
        writes="allow",
        propose=propose,
        exposed=True,
    )(PolicyApproval(decide=allow)).decide
    write = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="create_deal"))
    read = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="search"))
    assert (write.allow, read.allow, proposed) == (
        False,
        True,
        [("crm/create_deal", "Outside data can steer this step.")],
    )


async def test_a_waived_agent_step_sends_its_writes_and_records_each() -> None:
    """Under a waiver the step's allowed writes go out unreviewed and each is recorded; reads
    are not."""
    node = AgentNode.model_validate(
        {"kind": "agent", "instructions": "x", "writes": {"crm/create_deal": "allow"}}
    )
    recorded: list[str] = []

    async def record(tool: str) -> None:
        recorded.append(tool)

    async def allow(call: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=True)

    decide = step_decider(
        node,
        attempt_id=uuid.uuid4(),
        policy=ToolSafetyPolicy(),
        writes=node.writes,
        propose=None,
        waived=record,
    )(PolicyApproval(decide=allow)).decide
    write = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="create_deal"))
    read = await decide(ToolCall(tool_use_id="t", server_name="crm", tool_name="search"))
    assert (write.allow, read.allow) == (True, True)
    assert recorded == ["crm/create_deal"], recorded


@pytest.mark.parametrize(
    ("page", "scoped", "sent"), [("made", "on", True), ("p9", "on", False), ("made", "off", False)]
)
async def test_a_scoped_action_edits_only_what_this_run_made(
    db_session: AsyncSession, page: str, scoped: str, sent: bool
) -> None:
    """`created_by` lets an Action update the page an earlier step created, with no grant
    beyond its scope; another page, or scoped writes Off, is refused."""
    target = "${{ steps.create.output.result.id }}" if page == "made" else page
    nodes: dict[str, Any] = {
        "create": {"kind": "action", "tool": "notes/create_page", "args": {}, "next": "edit"},
        "edit": {
            "kind": "action",
            "tool": "notes/update_page",
            "args": {"page_id": target, "text": "hi"},
            "writes_to": [
                {
                    "tool": "notes/update_page",
                    "where": {
                        "page_id": {"created_by": {"tool": "notes/create_page", "id": ".id"}}
                    },
                    "free": ["text"],
                }
            ],
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "create")
    features = {"workflows": "on", "workflow_scoped_writes": scoped}
    world.settings = world.settings.model_copy(update={"features": features})
    assert await world.grant_all() == ["unattended_write", "scoped_write"]

    @dataclass
    class Pages(FakeTools):
        async def call(self, *args: Any, **kwargs: Any) -> JsonValue:
            await super().call(*args, **kwargs)
            return {"id": "p1"}

    tools = Pages()
    run = await world.run()
    await drive(world, run.id, {}, tools)
    want = ["create_page", "update_page"] if sent else ["create_page"]
    assert [t for _, t, _ in tools.calls] == want, tools.calls


async def test_every_write_path_consults_decide_unattended_call(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An agent's third-party and Daimon-own writes and an Action all stop where the one
    decision refuses them, under a base decider that would allow anything."""
    asked: list[str] = []

    def refuse(policy: ToolSafetyPolicy, call: Call) -> Decision:
        asked.append(f"{call.server}/{call.tool}")
        return Decision("refuse", "denied", "No.")

    monkeypatch.setattr(agent_step, "decide_unattended_call", refuse)
    monkeypatch.setattr(action_step, "decide_unattended_call", refuse)
    node = AgentNode.model_validate({"kind": "agent", "instructions": "x", "writes": "allow"})

    async def allow(call: ToolCall) -> ToolConfirmationResult:
        return ToolConfirmationResult(allow=True)

    decide = step_decider(
        node, attempt_id=uuid.uuid4(), policy=ToolSafetyPolicy(), writes="allow", propose=None
    )(PolicyApproval(decide=allow)).decide
    post = ToolCall(
        tool_use_id="t",
        server_name=DAIMON_SERVER_NAME,
        tool_name="call_tool",
        input={"name": "send_message", "arguments": {}},
    )
    deal = ToolCall(tool_use_id="t", server_name="crm", tool_name="create_deal")
    assert not (await decide(deal)).allow, "an agent's third-party write"
    assert not (await decide(post)).allow, "an agent's Daimon-own write"
    nodes: dict[str, Any] = {
        "send": {"kind": "action", "tool": "crm/create_deal", "args": {}, "next": "done"},
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "send")
    await world.grant_all()
    tools = FakeTools()
    await drive(world, (await world.run()).id, {}, tools)
    assert tools.calls == [], "an Action"
    assert asked == ["crm/create_deal", f"{DAIMON_SERVER_NAME}/send_message", "crm/create_deal"]


# Every module that calls a third-party tool for a workflow decides it first.
CALLERS = {"action_step.py"}


def test_every_action_call_and_proposal_send_passes_the_rule() -> None:
    root = Path(__file__).resolve().parents[2] / "daimon" / "core" / "workflows"
    found: set[str] = set()
    for path in root.glob("*.py"):
        for fn in ast.walk(ast.parse(path.read_text())):
            if not isinstance(fn, ast.AsyncFunctionDef | ast.FunctionDef):
                continue
            names = {
                n.func.attr if isinstance(n.func, ast.Attribute) else getattr(n.func, "id", "")
                for n in ast.walk(fn)
                if isinstance(n, ast.Call)
            }
            tool_calls = [
                n
                for n in ast.walk(fn)
                if isinstance(n, ast.Call)
                and isinstance(n.func, ast.Attribute)
                and n.func.attr == "call"
                and "tools" in ast.unparse(n.func.value)
            ]
            if tool_calls:
                found.add(path.name)
                assert "decide_unattended_call" in names, f"{path.name}:{fn.name} decides first"
    assert found == CALLERS, f"tool calls live where the rule is checked: {found}"
    client = (root / "tool_client.py").read_text()
    # the action client and the poll client, each deciding before it calls
    assert client.count("call_tool(") == 2, "the client is the one place that calls MCP"
    assert client.count("decide_unattended_call(") >= 1, "the poll client decides on the listing"


async def test_a_write_grant_is_requested_approved_and_carried_over(
    db_session: AsyncSession,
) -> None:
    nodes: dict[str, Any] = {
        "send": {
            "kind": "action",
            "tool": "gmail/send_message",
            "args": {"to": "a@example.com"},
            "next": "done",
        },
        "done": {"kind": "finish"},
    }
    world = await make_world(db_session, nodes, "send")
    agents = agents_with({"mailer": ["gmail/send_message"]})
    owner = Env(world.sm, world.settings, Who(world.tenant_id, world.owner), NOW, agents)
    agent = replace(owner, who=replace(owner.who, external=True))

    async def status() -> str:
        async with world.sm() as s:
            (summary,) = await views.list_summaries(
                s, owner.who, now=NOW, default_budget_usd=5.0, policy=OPEN_TOOL_SAFETY
            )
        return summary.status

    assert await status() == "needs_review", "the live version lacks its write grant"
    draft = await service.get_draft(owner, world.workflow_id)
    assert [g.kind for g in draft.new_grants] == ["unattended_write"], "the draft says so"
    with pytest.raises(service.Forbidden, match="needs a person"):
        await service.publish(agent, world.workflow_id, "Ship")
    await service.request_publish(agent, world.workflow_id, "Ship")
    (item,) = await inbox.list_items(owner)
    await inbox.decide(owner, uuid.UUID(item.id), inbox.Decide(route="approve"))
    assert await status() == "live", "the owner's approval granted the write"
    tools = FakeTools()
    run = await world.run()
    await drive(world, run.id, {}, tools)
    assert [t for _, t, _ in tools.calls] == ["send_message"], "it runs under the grant"
    assert (await world.get(run.id)).outcome == "completed", "a run that acted did something"
    draft = await service.get_draft(owner, world.workflow_id)
    assert draft.new_grants == [], "an unchanged node carries its grant over"
    await service.publish(owner, world.workflow_id, "Again")
    assert await status() == "live", "an unchanged node keeps its grant"


async def test_a_budget_over_the_default_marks_the_workflow_unreviewed(
    db_session: AsyncSession,
) -> None:
    world = await make_world(db_session, {"done": {"kind": "finish"}}, "done")
    async with world.sm() as s:
        flow = await workflows.get_workflow(
            s, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None and flow.live_version is not None
        live = await workflows.get_version(
            s, tenant_id=world.tenant_id, workflow_id=flow.id, number=flow.live_version
        )
        assert live is not None
        over = live.model_copy(update={"spec": live.spec | {"limits": {"budget_usd": 50}}})
        assert await views.unreviewed(s, flow, over, 5.0, OPEN_TOOL_SAFETY), (
            "its budget grant is missing"
        )
        assert not await views.unreviewed(s, flow, over, 100.0, OPEN_TOOL_SAFETY), (
            "within the default"
        )


@dataclass
class Failing(FakeTools):
    """Raises `failure`, after claiming the send when it went out (`ToolFailed.sent`, or a
    worker lost mid-call); `early` fails before anything is claimed."""

    failure: BaseException | None = None
    early: bool = False

    async def call(
        self,
        work: runs.StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        assert self.failure is not None
        if claim is not None and not self.early and getattr(self.failure, "sent", True):
            await claim()
        raise self.failure


def _one_action(tool: str, **node: Any) -> dict[str, Any]:
    return {
        "a": {"kind": "action", "tool": tool, "args": {}, "next": "f"} | node,
        "f": {"kind": "finish"},
    }


async def _action_outcome(
    world: World, tools: FakeTools
) -> tuple[engine.Outcome, workflow_runs.AttemptRow]:
    """Run the one Action step with the real executor; its outcome and its attempt."""
    seen: list[engine.Outcome] = []
    real = ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW)

    async def spy(work: runs.StepWork) -> engine.Outcome:
        seen.append(await real(work))
        return seen[-1]

    run = await world.run()
    claimed = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, {"action": spy}, claimed, clock=lambda: NOW)
    async with world.sm() as s:
        attempts = await workflow_runs.list_attempts(s, claimed.step.id)
    return seen[0], attempts[-1]


READ, WRITE = "notion/notion-get-self", "notion/create_page"


@pytest.mark.parametrize(
    ("tool", "failure", "kind"),
    [
        (WRITE, ToolFailed("Refused.", sent=False), "fatal"),
        (WRITE, ToolFailed("Dropped.", sent=False, transient=True), "retryable"),
        (WRITE, ToolFailed("Dropped.", transient=True), "unknown"),
        (WRITE, ToolFailed("Refused."), "unknown"),
        (READ, ToolFailed("Refused."), "fatal"),
        (READ, ToolFailed("Dropped.", transient=True), "retryable"),
    ],
)
async def test_an_action_failure_is_unknown_only_when_a_write_may_have_gone_out(
    db_session: AsyncSession, tool: str, failure: Exception, kind: str
) -> None:
    """Before the call went out, nothing happened; a read never needs a person's check."""
    world = await make_world(db_session, _one_action(tool), "a")
    await world.grant_all()
    outcome, attempt = await _action_outcome(world, Failing(failure=failure))
    assert isinstance(outcome, engine.Unknown | engine.Failed), f"{outcome}"
    got = "unknown" if isinstance(outcome, engine.Unknown) else outcome.error_class
    assert got == kind, f"{outcome}"
    if isinstance(outcome, engine.Unknown):
        assert "It may have gone out" in outcome.message, outcome
    assert (attempt.send_intent_at is not None) is (tool == WRITE), "a read marks no intent"


@pytest.mark.parametrize(
    ("failure", "kind"),
    [
        (ToolFailed("Only an admin can use this step."), "fatal"),
        (ToolFailed("Could not check just now. Try again.", transient=True), "retryable"),
    ],
)
async def test_a_refused_or_unchecked_leave_list_save_is_a_plain_failure_not_an_unknown_send(
    db_session: AsyncSession, failure: Exception, kind: str
) -> None:
    """Replacing a whole feed is the same the second time, so a refusal is no "may have
    gone out", and a check that could not be made may be retried."""
    args = {"source": "cal", "statuses": []}
    world = await make_world(
        db_session, _one_action("daimon-mcp/replace_away_statuses", args=args), "a"
    )
    await world.grant_all()
    outcome, _ = await _action_outcome(world, Failing(failure=failure))
    assert isinstance(outcome, engine.Failed), f"{outcome}"
    assert outcome.error_class == kind, f"{outcome}"


@dataclass
class Flaky(FakeTools):
    """Fails its first call with a transient failure, then answers."""

    async def call(
        self,
        work: runs.StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        if not self.calls:
            self.calls.append((url, tool, args))
            raise ToolFailed("Dropped.", transient=True, step="Try again.")
        return await super().call(work, url, tool, args)


@pytest.mark.parametrize(
    ("tool", "node", "reruns"),
    [(READ, {}, True), (WRITE, {"idempotent": True}, True), (WRITE, {}, False)],
)
async def test_an_action_that_reads_or_is_idempotent_runs_again_after_a_transient_failure(
    db_session: AsyncSession, tool: str, node: dict[str, Any], reruns: bool
) -> None:
    """A read gets a second attempt by default, and the second one goes out; a write that
    may have gone out is not run twice."""
    world = await make_world(db_session, _one_action(tool, **node), "a")
    await world.grant_all()
    tools = Flaky()
    run = await world.run()
    executors: dict[str, runs.StepExecutor] = {
        "action": ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW)
    }
    first = await world.claim(run.id, "a")
    await runs.execute(world.sm, world.settings, executors, first, clock=lambda: NOW)
    later = NOW + timedelta(minutes=5)
    step = (await world.steps(run.id))["a"]
    assert step.status == ("ready" if reruns else "unknown"), f"{step.status}"
    if reruns:
        second = await world.claim(run.id, "a", now=later)
        await runs.execute(world.sm, world.settings, executors, second, clock=lambda: later)
        assert len(tools.calls) == 2, "the second attempt went out"
        assert (await world.steps(run.id))["a"].status == "succeeded"


async def test_a_failed_action_says_what_to_do_but_an_unknown_one_says_to_check(
    db_session: AsyncSession,
) -> None:
    """The next step is for a call that never went out; once it may have, the person checks."""
    failure = ToolFailed("Dropped.", transient=True, step="Try again.")
    world = await make_world(db_session, _one_action(READ), "a")
    await world.grant_all()
    outcome, _ = await _action_outcome(world, Failing(failure=failure))
    assert isinstance(outcome, engine.Failed) and outcome.message == "Dropped. Try again.", outcome
    world = await make_world(db_session, _one_action(WRITE), "a")
    await world.grant_all()
    outcome, _ = await _action_outcome(world, Failing(failure=failure))
    assert isinstance(outcome, engine.Unknown), outcome
    assert outcome.message == "Dropped. It may have gone out; check before running again.", outcome


async def test_a_lost_worker_runs_a_read_action_again_but_asks_about_a_write(
    db_session: AsyncSession,
) -> None:
    for tool, status in ((READ, "ready"), (WRITE, "unknown")):
        world = await make_world(db_session, _one_action(tool), "a")
        await world.grant_all()
        run = await world.run()
        claimed = await world.claim(run.id, "a")
        async with world.sm.begin() as s:
            await workflow_runs.mark_send_intent(s, step_id=claimed.step.id, now=NOW)
        await runs.reclaim(
            world.sm, world.settings, step_id=claimed.step.id, now=NOW + timedelta(minutes=10)
        )
        assert (await world.steps(run.id))["a"].status == status, tool


@pytest.mark.parametrize(
    ("tool", "failure", "outcome"),
    [
        (READ, None, "done"),
        (WRITE, None, "done"),
        (READ, ToolFailed("Refused."), "failed"),
        (WRITE, ToolFailed("Dropped.", transient=True), "failed"),
    ],
    ids=["read", "write", "failed read", "unknown write"],
)
async def test_a_run_keeps_what_an_action_sent_and_who_approved_it(
    db_session: AsyncSession, tool: str, failure: Exception | None, outcome: str
) -> None:
    """The run page shows the stored call, never the arguments worked out again later."""
    args = {"text": "x" * 3000, "at": "${{ now() }}", "link": "https://x.test/?token=hunter2"}
    nodes = _one_action(tool, args=args)
    sealed = {"sealed": True, "visibility": "private"}
    world = await make_world(db_session, nodes, "a", spec_fields=sealed)
    await world.grant_all()
    tools = FakeTools() if failure is None else Failing(failure=failure)
    run = await world.run(triggered_by={"kind": "person", "account_id": str(world.owner)})
    claimed = await world.claim(run.id, "a")
    real = ActionStepExecutor(world.sm, world.settings, tools, clock=lambda: NOW)
    await runs.execute(world.sm, world.settings, {"action": real}, claimed, clock=lambda: NOW)

    later = NOW + timedelta(days=1)
    async with world.sm() as s:
        page = await run_views.step_detail(s, run, "a", None, now=later)
        other = await run_views.step_detail(s, run, "a", None, now=later, private=True)
    assert page is not None and other is not None, "the step has run"
    assert (other.input, other.activity) == ({}, []), "a sealed run shows them to nobody else"
    [call] = page.activity
    by = None if tool == READ else str(world.owner)
    assert (call.tool, call.outcome) == (tool, outcome)
    assert (call.approved_by and call.approved_by.id, call.approved_how) == (
        by, None if tool == READ else "publish",
    )  # fmt: skip
    assert page.input["at"].startswith(NOW.date().isoformat()), "as it was then"
    assert "more characters" in page.input["text"], "long values are cut one by one"
    assert "hunter2" not in str(page), "and no secret is kept"
