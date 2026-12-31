"""Third-party calls a workflow makes itself: Action steps, and the writes an agent step
proposed once a person approved them. Every such call goes through
`decide_unattended_call` first (a contract test holds this module to it)."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final, Protocol

from daimon.core.config import Settings
from daimon.core.stores import workflow_proposals, workflow_runs, workflow_waits, workflows
from daimon.core.stores.workflow_run_events import NewEvent, append_events, list_events
from daimon.core.stores.workflow_runs import ApprovedHow, CallOutcome
from daimon.core.tool_safety import classify_tool
from daimon.core.workflows import asks, engine, gate, people
from daimon.core.workflows.access import Who, rights_of
from daimon.core.workflows.expressions import ExpressionError, render
from daimon.core.workflows.runs import (
    ENGINE,
    Park,
    Sessions,
    StepWork,
    key_of,
    maker_of,
    must_hold,
    still_held,
)
from daimon.core.workflows.spec import ActionNode, AgentNode, WriteScope, parse_duration
from daimon.core.workflows.step_calls import call_text
from daimon.core.workflows.taint import NOT_CONNECTED, action_policy
from daimon.core.workflows.unattended import (
    CREATED,
    WAIVED,
    Call,
    bound_by,
    call_hash,
    created_by_tool,
    created_ids,
    created_paths,
    decide_unattended_call,
    exposed_at_run,
    may_run_again,
    waiver_at_run,
)
from daimon.core.workflows.validate import OUTSIDE_GRANT
from daimon.core.workflows.waits import (
    ALWAYS,
    OTHER_EXPIRES,
    OTHER_TOOLS,
    PROPOSALS,
    REVIEW_EXPIRES,
    REVIEW_REMIND,
    approvers_of,
    bound_text,
    home_of,
    route_labels,
    routes_of,
)
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession

DEFAULT_TIMEOUT_S: Final = 60
MAX_TIMEOUT_S: Final = 900
#: The review wait's record of where the turn read the agent's tool rules (`review_proposals`).
RULES_CHANNEL: Final = "rules_channel"


class ToolFailed(Exception):
    """The call failed; the message says why, in words for a person, never another server's
    own error text. `sent` is False when it failed before `tools/call` went out, so nothing
    happened; `transient` marks a failure a retry may get past; `step` is what a person can
    do about it, said only where the call is known not to have gone out."""

    def __init__(
        self, message: str, *, sent: bool = True, transient: bool = False, step: str = ""
    ) -> None:
        super().__init__(message)
        self.sent = sent
        self.transient = transient
        self.step = step


def action_time_limit(node: ActionNode) -> float:
    """An Action's time limit in seconds: its `timeout`, else the default, at most the cap."""
    timeout = parse_duration(node.timeout).total_seconds() if node.timeout else 0
    return min(timeout or DEFAULT_TIMEOUT_S, MAX_TIMEOUT_S)


class NotClaimed(Exception):
    """Another worker claimed this send first, so this one sends nothing."""


#: Claims a send right before `tools/call` goes out: False when another worker has it.
Claim = Callable[[], Awaitable[bool]]


class ToolClient(Protocol):
    async def server_url(self, work: StepWork, server: str, /) -> str | None:
        """The URL of the step agent's attached server `server`, or None."""
        ...

    async def call(
        self,
        work: StepWork,
        url: str,
        tool: str,
        args: dict[str, JsonValue],
        /,
        *,
        timeout_s: float | None = None,
        asked: bool = False,
        channel: str | None = None,
        claim: Claim | None = None,
    ) -> JsonValue:
        """Call `tool` on the server at `url` with the step agent's credential. The client
        owns the time limit so it can say whether `tools/call` had started when it ran out.
        The agent's tool rules apply, its `channel`'s too: `asked` (a person approved this
        exact call) satisfies one that asks. `claim` runs right before `tools/call` goes
        out, after everything that can fail first; False raises `NotClaimed`."""
        ...


def exposed(work: StepWork) -> bool:
    """Untrusted data reaches this step in this run and nobody approved it."""
    return not work.outside_approved and _reached(work)


def _reached(work: StepWork) -> bool:
    return exposed_at_run(
        work.spec,
        work.step.node_id,
        untrusted_inputs=work.run.untrusted_inputs,
        catalog=work.catalog,
    )


def waived(work: StepWork) -> str | None:
    """Why this step may write unreviewed on untrusted data in this run: a waiver's reason, or
    its maker's approval."""
    if work.outside_approved and _reached(work):
        return OUTSIDE_GRANT
    return waiver_at_run(
        work.spec,
        work.step.node_id,
        untrusted_inputs=work.run.untrusted_inputs,
        catalog=work.catalog,
    )


async def record_waived(
    sm: Sessions,
    work: StepWork,
    tools: Sequence[str],
    waiver: str,
    now: datetime,
    *,
    maybe: Sequence[str] = (),
) -> None:
    """Each write a waiver let go out with no person reviewing it, with the waiver's reason;
    `maybe` are those whose send was cut off once it started, so they may have gone out."""
    data: list[dict[str, Any]] = [{"tool": t, "waiver": waiver} for t in tools]
    data += [{"tool": t, "waiver": waiver, "maybe_sent": True} for t in maybe]
    events = [NewEvent(WAIVED, key_of(work.step), d) for d in data]
    if events:
        async with sm.begin() as s:
            await append_events(s, run_id=work.run.id, events=events, actor=ENGINE, at=now)


def _origin_channel(work: StepWork) -> str | None:
    """The channel the run started in, whose tool rules apply to the step's call."""
    channel = (work.run.origin or {}).get("channel")
    return str(channel) if channel else None


async def step_scopes(
    sm: Sessions, settings: Settings, work: StepWork, node: ActionNode | AgentNode
) -> list[WriteScope]:
    """The step's `writes_to`, granted at publish; none while scoped writes are off."""
    if not node.writes_to:
        return []
    features = await gate.home_features(
        sm, settings, work.run.tenant_id, work.run.workflow_id, work.spec
    )
    return list(node.writes_to) if features is not None and features.scoped_writes else []


async def created_so_far(sm: Sessions, run_id: uuid.UUID) -> dict[str, set[str]]:
    """The ids this run's allowed calls returned, from its ledger."""
    async with sm() as s:
        events = await list_events(s, run_id, types=[CREATED])
    return created_by_tool(e.data for e in events)


async def record_created(
    sm: Sessions, work: StepWork, tool: str, ids: list[str], now: datetime
) -> None:
    """Keep the ids a call made in the ledger, for a later `created_by` rule."""
    if ids:
        event = NewEvent(CREATED, key_of(work.step), {"tool": tool, "ids": ids})
        async with sm.begin() as s:
            await append_events(s, run_id=work.run.id, events=[event], actor=ENGINE, at=now)


async def _approved_calls(
    session: AsyncSession, run_id: uuid.UUID, approval: str
) -> tuple[dict[str, Any], uuid.UUID | None]:
    """The calls the latest approval of `approval` covers, when its digest still holds, and
    who answered it."""
    steps = [
        s
        for s in await workflow_runs.list_steps(session, run_id)
        if s.node_id == approval and s.status == "succeeded"
    ]
    if not steps:
        return {}, None
    latest = max(steps, key=lambda s: s.visit)
    decided = [w for w in await workflow_waits.waits_of_step(session, latest.id) if w.shown_hash]
    if not decided:
        return {}, None
    calls: dict[str, Any] = (decided[-1].shown or {}).get("binds") or {}
    holds = call_hash("binds", calls) == decided[-1].shown_hash
    return calls if holds else {}, decided[-1].decided_by_account_id


@dataclass(frozen=True)
class ActionStepExecutor:
    """One tool call with rendered arguments: a read, or a write under the Action's grant."""

    sm: Sessions
    settings: Settings
    tools: ToolClient
    clock: Callable[[], datetime] = lambda: datetime.now(UTC)

    async def __call__(self, work: StepWork) -> engine.Outcome:
        node = work.node
        assert isinstance(node, ActionNode), "the action executor runs action nodes"
        server, tool = node.tool.split("/", 1)
        try:
            args = render(dict(node.args or {}), work.context, now=self.clock())
        except ExpressionError as err:
            return engine.Failed("fatal", str(err))
        assert isinstance(args, dict)
        approved = False
        said: tuple[uuid.UUID | None, ApprovedHow] | None = None
        if (approval := bound_by(work.spec, work.step.node_id)) is not None:
            async with self.sm() as s:
                calls, by = await _approved_calls(s, work.run.id, approval)
            entry: dict[str, Any] = calls.get(work.step.node_id) or {}
            if entry.get("hash") != call_hash(node.tool, args):
                return engine.Failed(
                    "fatal",
                    "The call differs from what was approved. Run it again to ask again.",
                    reason="approval_mismatch",
                )
            approved = True
            said = by, "once"
        scopes = await step_scopes(self.sm, self.settings, work, node)
        waiver = waived(work)
        policy = action_policy(node, work.catalog, self.settings.tool_safety)
        decision = decide_unattended_call(
            policy,
            Call(
                server,
                tool,
                # A scoped-only Action has no write grant beyond its scopes.
                "refuse" if any(s.tool == node.tool for s in node.writes_to or []) else "allow",
                test=work.run.mode == "test",
                exposed=exposed(work),
                waived=waiver is not None,
                approved=approved,
                args=args,
                scopes=scopes,
                created=await created_so_far(self.sm, work.run.id) if scopes else {},
            ),
        )
        if decision.reason == "test_run":
            return engine.Succeeded(
                {"sent": False, "result": None, "would_send": {"tool": node.tool, "args": args}}
            )
        if decision.verdict == "propose":
            return engine.Failed(
                "fatal",
                "Untrusted data can steer this Action. Bind it to an approval.",
                reason="grant_needs_review",
            )
        if decision.verdict == "refuse":
            return engine.Failed("fatal", decision.message, reason=decision.reason)
        url = await self.tools.server_url(work, server)
        if url is None:
            return engine.Failed("fatal", NOT_CONNECTED.format(server=server))
        again = may_run_again(policy, node)
        reads = classify_tool(policy, server_name=server, tool_name=tool)
        if said is None and reads != "read":
            async with self.sm() as s:
                said = await maker_of(s, work.run), "publish"

        async def keep(outcome: CallOutcome | None) -> None:
            """Save the call for the run page: before it goes out, then how it went."""
            async with self.sm.begin() as s:
                if outcome is None and not again:
                    await workflow_runs.mark_send_intent(s, step_id=work.step.id, now=self.clock())
                await workflow_runs.save_call(
                    s,
                    tenant_id=work.run.tenant_id,
                    step_id=work.step.id,
                    call_id=str(work.attempt),
                    tool=node.tool,
                    arguments=call_text(args),
                    outcome=outcome,
                    approved=said,
                    now=self.clock(),
                )

        await keep(None)
        try:
            result = await self.tools.call(
                work,
                url,
                tool,
                args,
                timeout_s=action_time_limit(node),
                asked=approved,
                channel=_origin_channel(work),
            )
        except ToolFailed as err:
            await keep("failed")
            # Nothing went out before `tools/call`; a read or idempotent call can run again.
            if again or not err.sent:
                message = f"{err} {err.step}".strip()
                return engine.Failed("retryable" if err.transient else "fatal", message)
            if waiver is not None and decision.reason == "waived":
                await record_waived(self.sm, work, [], waiver, self.clock(), maybe=[node.tool])
            return engine.Unknown(f"{err} It may have gone out; check before running again.")
        await keep("done")
        ids = created_ids(created_paths(work.spec).get(node.tool, ()), result)
        await record_created(self.sm, work, node.tool, ids, self.clock())
        # Recorded once it went out, so a retried call is not recorded twice.
        if waiver is not None and decision.reason == "waived":
            await record_waived(self.sm, work, [node.tool], waiver, self.clock())
        return engine.Succeeded({"sent": True, "result": result})


# ---------- an agent step's proposals ----------


async def review_proposals(
    sm: Sessions,
    settings: Settings,
    tools: ToolClient | None,
    work: StepWork,
    outcome: engine.Succeeded | None,
    now: datetime,
    attempt_id: uuid.UUID | None = None,
    rules_channel: str | None = None,
) -> engine.Outcome | Park | None:
    """Open the step's review of its proposed writes: after its turn, to settle as `outcome`,
    or mid-step (None) for attempt `attempt_id` to go on with the answer. After the turn,
    `review: auto` on a step untrusted data cannot steer sends them at once. None when
    nothing was proposed. `rules_channel` is where the turn read the agent's tool rules;
    the send reads them there again."""
    node = work.node
    assert isinstance(node, AgentNode)
    async with sm() as s:
        pending = [
            p
            for p in await workflow_proposals.proposals_of(s, work.step.id)
            if p.status == "proposed" and not p.by_agent
        ]
    if not pending:
        return None
    if outcome is not None and node.review == "auto" and not exposed(work):
        async with sm.begin() as s:
            await must_hold(s, work.step)
            await workflow_proposals.decide_proposals(
                s, work.step.id, approved=[p.id for p in pending], by=None, now=now
            )
        held = _held(outcome) | {RULES_CHANNEL: rules_channel}
        settled = await send_proposals(sm, settings, tools, work, held, now)
        if (waiver := waived(work)) is not None:
            asked = {p.id for p in pending}
            async with sm() as s:
                ended = [
                    p
                    for p in await workflow_proposals.proposals_of(s, work.step.id)
                    if p.id in asked
                ]
            went = [p.tool for p in ended if p.status == "sent"]
            maybe = [p.tool for p in ended if p.status == "unknown"]
            await record_waived(sm, work, went, waiver, now, maybe=maybe)
        return settled
    approvers = node.review if isinstance(node.review, list) else []
    async with sm() as s:
        addressees, tokens, workflow, dropped = await approvers_of(s, work, approvers, now)
    deliver = node.ask_in or "dm"
    if node.memory == "personal":
        # Its calls can carry the run-as person's memory, so only they see them.
        run_as = work.run.run_as_account_id
        addressees, tokens, deliver, dropped = [str(run_as)] if run_as else [], [], "dm", []
    title = node.title or work.step.node_id
    calls: list[dict[str, JsonValue]] = [
        {"tool": p.tool, "args": p.arguments, "reason": p.reason} for p in pending
    ]
    ask = asks.Ask(
        deliver=deliver,
        workflow=workflow.name,
        title=title,
        text=f"{bound_text(calls)}\n\nTo send only some, pick them in the web inbox.",
        shape="approve",
        routes=route_labels(routes_of(node, PROPOSALS)),
        home=home_of(work.spec, workflow),
        channel=node.at if deliver == "thread" else None,
    )
    return Park(
        "approval",
        addressees=tuple(addressees),
        deliver=ask.deliver,
        ask=ask,
        shown={
            "kind": PROPOSALS,
            "approvers": tokens,
            "proposals": [str(p.id) for p in pending],
            RULES_CHANNEL: rules_channel,
        }
        | (_held(outcome) if outcome is not None else {"attempt": str(attempt_id)}),
        expires_at=now + REVIEW_EXPIRES,
        remind_at=now + REVIEW_REMIND,
        warnings=tuple(w for w in [people.dropped_warning(dropped)] if w),
    )


async def review_other(
    sm: Sessions, work: StepWork, now: datetime, attempt_id: uuid.UUID
) -> Park | None:
    """Ask whoever published the version, by DM, about the calls outside the step's approved
    tools (`other_tools: ask`): only they answer, since the calls use their access. No answer
    in a day is a no, and the step goes on. None when there are none."""
    node = work.node
    assert isinstance(node, AgentNode)
    async with sm() as s:
        found = await workflow_proposals.proposals_of(s, work.step.id)
        pending = [p for p in found if p.status == "proposed" and p.by_agent]
        maker = await maker_of(s, work.run) if pending else None
        workflow = await workflows.get_workflow(
            s, tenant_id=work.run.tenant_id, workflow_id=work.run.workflow_id
        )
        if maker is None or workflow is None:
            return None
        access = await workflows.list_access(
            s, tenant_id=workflow.tenant_id, workflow_id=workflow.id
        )
    always = rights_of(workflow, access, Who(workflow.tenant_id, maker)).edit
    routes = [r for r in routes_of(node, OTHER_TOOLS) if always or r != ALWAYS]
    calls: list[dict[str, JsonValue]] = [
        {"tool": p.tool, "args": p.arguments, "reason": p.reason} for p in pending
    ]
    ask = asks.Ask(
        deliver="dm",
        workflow=workflow.name,
        title=node.title or work.step.node_id,
        text=bound_text(calls),
        shape="approve",
        routes=route_labels(routes, OTHER_TOOLS),
        home=home_of(work.spec, workflow),
        channel=None,
    )
    return Park(
        "approval",
        addressees=(str(maker),),
        deliver="dm",
        ask=ask,
        shown={
            "kind": OTHER_TOOLS,
            "approvers": [],
            "proposals": [str(p.id) for p in pending],
            "always": always,
            "attempt": str(attempt_id),
        },
        expires_at=now + OTHER_EXPIRES,
    )


def _held(outcome: engine.Succeeded) -> dict[str, Any]:
    """What the step settles as once its review is decided, kept on the review's wait."""
    return {
        "output": outcome.output,
        "route": outcome.route,
        "summary": outcome.summary,
        "files": list(outcome.files),
        "posted": list(outcome.posted),
        "dropped": list(outcome.dropped),
    }


async def reviewed(sm: Sessions, work: StepWork) -> dict[str, Any] | None:
    """The step's decided proposals review, whose turn already ran (not a mid-step one)."""
    async with sm() as s:
        waits = await workflow_waits.waits_of_step(s, work.step.id)
    done = [
        w
        for w in waits
        if (w.shown or {}).get("kind") == PROPOSALS
        and "attempt" not in (w.shown or {})
        and w.status == "completed"
    ]
    return done[-1].shown if done else None


async def send_proposals(
    sm: Sessions,
    settings: Settings,
    tools: ToolClient | None,
    work: StepWork,
    held: dict[str, Any],
    now: datetime,
) -> engine.Outcome:
    """Send the step's approved proposals; the step then settles as its turn did."""
    sent, failed, lost = await send_approved(
        sm, settings, tools, work, now, channel=held.get(RULES_CHANNEL)
    )
    note = f"{sent} proposed writes sent" + (f", {failed} failed" if failed else "")
    if lost:
        note += f", {lost} may have been sent (check before sending again)"
    summary = held.get("summary")
    return engine.Succeeded(
        held.get("output"),
        route=held.get("route"),
        summary=f"{summary}\n{note}" if summary else note,
        files=tuple(held.get("files") or ()),
        posted=tuple(held.get("posted") or ()),
        dropped=tuple(held.get("dropped") or ()),
    )


#: An approved write whose send started on a worker that was lost: it is never sent again.
LOST_SEND: Final = "Daimon lost track while sending it, so it may have been sent."


async def send_approved(
    sm: Sessions,
    settings: Settings,
    tools: ToolClient | None,
    work: StepWork,
    now: datetime,
    *,
    channel: str | None = None,
) -> tuple[int, int, int]:
    """Send the step's approved proposals, each once, under the agent's tool rules at
    `channel`: how many went out, failed, or may have gone out (claimed by a worker lost
    mid-send, or cut off once `tools/call` started: settled `unknown`, never sent twice).
    Only the step's current claim starts a send; how one it started went is always kept."""
    async with sm() as s:
        approved = [
            p
            for p in await workflow_proposals.proposals_of(s, work.step.id)
            if p.status == "approved" and not p.by_agent
        ]
    sent = failed = lost = 0
    for proposal in approved:
        if proposal.sent_at is not None:
            async with sm.begin() as s:
                await must_hold(s, work.step)
                await workflow_proposals.settle_proposal(
                    s, proposal.id, status="unknown", result={"error": LOST_SEND}, now=now
                )
            lost += 1
            continue
        server, tool = proposal.tool.split("/", 1)
        decision = decide_unattended_call(
            settings.tool_safety,
            Call(server, tool, "propose", test=work.run.mode == "test", approved=True),
        )
        status: workflow_proposals.Status = "failed"
        result: dict[str, Any] | None = {"error": decision.message}
        claimed = False
        if decision.verdict == "allow" and tools is not None:

            async def claim(proposal_id: uuid.UUID = proposal.id) -> bool:
                nonlocal claimed
                async with sm.begin() as s:
                    if not await still_held(s, work.step):
                        return False
                    if not await workflow_proposals.claim_send(s, proposal_id, now=now):
                        return False
                    await workflow_runs.mark_send_intent(s, step_id=work.step.id, now=now)
                claimed = True
                return True

            try:
                value = await tools.call(
                    work,
                    proposal.server_url,
                    tool,
                    proposal.arguments,
                    timeout_s=DEFAULT_TIMEOUT_S,
                    # Only a person's decision satisfies a rule that asks.
                    asked=proposal.decided_by_account_id is not None,
                    channel=channel,
                    claim=claim,
                )
                status, result = "sent", {"result": value}
            except NotClaimed:
                continue  # another worker is sending it
            except ToolFailed as err:
                # `step` is said only where the call is known not to have gone out.
                status = "unknown" if err.sent else "failed"
                result = {"error": str(err) if err.sent else f"{err} {err.step}".strip()}
        async with sm.begin() as s:
            if not claimed:
                await must_hold(s, work.step)
            await workflow_proposals.settle_proposal(
                s, proposal.id, status=status, result=result, now=now, claimed=claimed
            )
        if status == "sent":
            sent += 1
        elif status == "unknown":
            lost += 1
        else:
            failed += 1
    return sent, failed, lost
