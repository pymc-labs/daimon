"""An agent step's place as a fire reads it: the run-as person at the step's `at`.

`fire.admit.admit_place` decides on it, as on a routine's row, so a step and a routine at
the same place get the same verdict.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Final

from daimon.core.fire.admit import AdmitReads, Admitted, Refused, Verdict, admit_place
from daimon.core.fire.subject import Subject
from daimon.core.lead_intake_execution import is_decide_step
from daimon.core.routine_sandbox import RoutineSandbox
from daimon.core.stores import identity, tenants, workflow_runs, workflow_triggers, workflows
from daimon.core.stores.domain import RoutineDestinationKind
from daimon.core.stores.workflows import WorkflowRow
from daimon.core.workflows import mail_step_storage
from daimon.core.workflows.delivery import target_for
from daimon.core.workflows.preflight import homed
from daimon.core.workflows.runs import action_step, lane_step, node_of, run_spec
from daimon.core.workflows.spec import ActionNode, AgentNode
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass(frozen=True)
class StepPlace:
    """Where admission let one step attempt work, as its brief and its turn read it."""

    #: The channel or thread id, None for a step that works nowhere (private).
    where: str | None = None
    #: Whether the agent is invited to post there itself.
    may_post: bool = False
    subject: Subject | None = None
    admitted: Admitted | None = None
    agent_id: str = ""
    environment_id: str = ""
    #: The built-ins grant's pin a live run must match to keep them.
    sandbox: RoutineSandbox | None = None
    #: A private step's run-as person's Discord DM, for a run that posts to them: what
    #: its relay credential signs room `dm` for.
    dm_channel: str | None = None


#: Q2: a held place's credential has no `ask_human` (`mcp_hold.HELD_STEP_TOOLS`).
ASK_HELD: Final = (
    "This step can ask people questions, but its channel is limited to itself, so it can't. "
    "Turn off its questions, or move it to another channel."
)

MAIL_HELD: Final = mail_step_storage.HELD_MESSAGE


async def admit_step(node: AgentNode, subject: Subject, reads: AdmitReads) -> Verdict:
    """An agent step's verdict at its place, as a routine fire's (`admit_place`): a step
    that can ask is refused where a hold applies, since its questions can't be asked there."""
    verdict = await admit_place(subject, reads)
    if isinstance(verdict, Admitted) and verdict.hold is not None and node.can_ask:
        return Refused("ask_held", error=ASK_HELD)
    if isinstance(verdict, Admitted) and verdict.hold is not None and is_decide_step(node):
        return Refused(mail_step_storage.HELD_REASON, error=MAIL_HELD)
    return verdict


def step_place(at: str | None, *, home: str | None, origin: Mapping[str, Any] | None) -> str | None:
    """The channel or thread id `at` names: `origin` is the run's start thread, else home."""
    if at == "home":
        return home
    if at == "origin":
        found = origin and (origin.get("thread") or origin.get("channel"))
        return str(found) if found else home
    return at


def workflow_subject(
    workflow: WorkflowRow,
    node: AgentNode | ActionNode,
    *,
    home: str | None,
    run_as: str | None,
    agent_name: str,
    agent_id: str,
    platform: str,
    origin: Mapping[str, Any] | None = None,
) -> Subject:
    """The step's facts: `run_as` (their platform id) runs `agent_name` at `at`.

    A Slack or Teams thread names its channel. On Discord, home is a channel and the run's
    start thread sits under its channel. The destination of the routine the workflow was
    moved from is placed as that routine saved it: a channel as itself, a thread under its
    saved channel, which the routine fire admits it at. Any other Discord id is taken as a
    thread under home (the stricter reading), else a channel. No `at`: no place, so no
    origin stamp and no hold. An Action works where its run started.
    """
    agent_step = isinstance(node, AgentNode)
    at = node.at if agent_step else ("origin" if origin else None)
    place = step_place(at, home=home, origin=origin)
    kind: RoutineDestinationKind | None = None
    channel: str | None = None
    if place is not None:
        target = target_for(place, home=home, mode="live", run_as=None, owner=None)
        kind, channel = target["kind"], target["channel_id"]
        if kind == "channel" and platform == "discord" and place != home:
            kind, channel = _discord_place(workflow, place, home=home, origin=origin)
    made = workflow.made_in
    return Subject(
        id=workflow.id,
        tenant_id=workflow.tenant_id,
        created_by_user_id=run_as,
        agent_id=agent_id,
        agent_name=agent_name,
        cron_expr="",
        timezone="UTC",
        trigger_message=node.instructions if agent_step else "",
        name=workflow.name,
        destination_kind=kind,
        destination_id=place,
        channel_id=channel,
        source_provenance_known=made is not None and made["known"],
        source_channel_id=made["channel_id"] if made is not None else None,
        source_thread_id=made["thread_id"] if made is not None else None,
        revision=workflow.updated_at.isoformat(),
        home_channel_id=home,
    )


def _discord_place(
    workflow: WorkflowRow, place: str, *, home: str | None, origin: Mapping[str, Any] | None
) -> tuple[RoutineDestinationKind, str | None]:
    """A Discord id's kind and the channel admission places it in (`workflow_subject`)."""
    moved = workflow.converted_from or {}
    to = moved.get("to") or {}
    if to.get("id") == place and to.get("kind") in ("channel", "thread"):
        return to["kind"], moved.get("channel_id")
    if origin and origin.get("thread") == place and origin.get("channel"):
        return "thread", str(origin["channel"])
    return ("thread", home) if home is not None else ("channel", place)


@dataclass(frozen=True)
class BoundStep:
    """The step a workflow run's credential serves, as its own checks read it."""

    workflow: WorkflowRow
    subject: Subject
    #: The step's `at`; None for a private step.
    at: str | None
    #: Whether the step reads its run-as person's personal memory (`memory: personal`).
    personal: bool = False
    #: The published version a live run runs; None for a test run, which no approval covers.
    version: int | None = None


async def bound_step(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    run_id: uuid.UUID,
    execution_id: uuid.UUID | None,
    agent_name: str = "",
    agent_id: str = "",
    action: bool = False,
) -> BoundStep | None:
    """The agent step (or For each item) running in the lane a credential's grant names
    (`runs.lane_step`), read as a routine-bound relay credential reads its routine row: the
    run-as person read live, at the step's `at`. `action`: `execution_id` is instead the
    running Action step's own id, as its credential names it (`mcp_auth.ACTION_STEP_CLAIM`).

    A live run keeps its own version, whatever is published since. None for a run of another
    tenant or no longer running, a live run whose workflow is paused, a run-as person with no
    id here, or no such step running.
    """
    run = await workflow_runs.get_run(session, run_id, tenant_id=tenant_id)
    if run is None or run.status != "running" or run.run_as_account_id is None:
        return None
    flow = await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=run.workflow_id)
    tenant = await tenants.get_tenant(session, tenant_id)
    if flow is None or tenant is None or (run.mode == "live" and flow.status != "active"):
        return None
    spec = await run_spec(session, run)
    flow = homed(flow, spec)
    find = action_step if action else lane_step
    step = await find(session, run, spec, execution_id)
    node = node_of(spec, step) if step is not None else None
    ids = await identity.platform_external_ids(
        session, tenant_id=tenant_id, platform=tenant.platform, account_ids=[run.run_as_account_id]
    )
    run_as = ids.get(run.run_as_account_id)
    if not isinstance(node, ActionNode if action else AgentNode) or run_as is None:
        return None
    subject = workflow_subject(
        flow,
        node,
        home=flow.home_channel_id,
        run_as=run_as,
        agent_name=agent_name,
        agent_id=agent_id,
        platform=tenant.platform,
        origin=run.origin,
    )
    version = run.version if run.mode == "live" else None
    if isinstance(node, ActionNode):
        return BoundStep(flow, subject, subject.destination_id, version=version)
    return BoundStep(flow, subject, node.at, node.memory == "personal", version)


async def notify_builtins_revoked(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    step_name: str,
    node_id: str,
    now: datetime,
) -> bool:
    """Tell the workflow's owner, once a day per step, that a step's built-in tools went off
    because its agent or environment changed after they were approved."""
    flow = await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=workflow_id)
    if flow is None:
        return False
    return await workflow_triggers.notify_owner_once(
        session,
        tenant_id=tenant_id,
        workflow_id=flow.id,
        reason=f"builtins_revoked:{node_id}",
        text=(
            f"The built-in tools of the {step_name} step in {flow.name} are off, because its "
            "agent or environment changed after they were approved. Publish the workflow "
            "again to ask for approval."
        ),
        now=now,
    )
