"""What a notice about a run that failed says: which run, when, at which step and why.

The step and the cause are for those who may open the run, and a private step's cause only for
the person the run runs as. Anyone else reads who can see it.
"""

from __future__ import annotations

import re
import uuid
from datetime import UTC, datetime
from typing import Final, cast

from daimon.core.delivery import note_words
from daimon.core.notice_facts import fact_lines, moment
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.domain import ChatPlatform
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.workflows import run_views, waits
from daimon.core.workflows.access import who_of
from daimon.core.workflows.preflight import GATE_MESSAGES
from daimon.core.workflows.spec import FinishNode, Spec
from daimon.core.workflows.views import GONE_PERSON, names_of
from sqlalchemy.ext.asyncio import AsyncSession

__all__ = ["cause_of", "chat_platform", "failure_text"]

_CAUSE_LIMIT: Final = 300
#: Reasons with no words in `GATE_MESSAGES` or the delivery notes.
_CAUSES: Final = {
    "deadline": "The run passed its deadline.",
    "over_budget": "The run spent its budget.",
    "membership_unavailable": "Daimon could not check what the person it runs as may use.",
}
_CODE: Final = re.compile(r"[a-z0-9]+(_[a-z0-9]+)*")


def cause_of(run: RunRow, *, run_as: str | None = None) -> str | None:
    """Why the run failed, in words and cut to a readable length. A step can leave only a
    reason code: a known one reads as its words, any other is left out."""
    said = " ".join((run.failure_message or "").split())
    if said and not _CODE.fullmatch(said):
        return said if len(said) <= _CAUSE_LIMIT else said[: _CAUSE_LIMIT - 1].rstrip() + "…"
    for code in (said, run.failure_reason or ""):
        if words := GATE_MESSAGES.get(code) or _CAUSES.get(code) or note_words(code, who=run_as):
            return words[:1].upper() + words[1:]
    return None


async def chat_platform(session: AsyncSession, tenant_id: uuid.UUID) -> ChatPlatform:
    """The chat app a workspace's posts go to, for its way to show a time."""
    tenant = await get_tenant(session, tenant_id)
    return cast("ChatPlatform", "teams" if tenant is None else tenant.platform)


async def failure_text(
    session: AsyncSession, run_id: uuid.UUID, spec: Spec, *, reader: uuid.UUID | None
) -> str:
    """The facts of a failed run as `reader` may know them (None: a channel's readers)."""
    run = await workflow_runs.get_run(session, run_id)
    assert run is not None, "a run that just ended is there"
    workflow = await workflows.get_workflow(
        session, tenant_id=run.tenant_id, workflow_id=run.workflow_id
    )
    assert workflow is not None, "and so is its workflow"
    if reader is None:
        opens = workflow.visibility == "shared"
    else:
        who = await who_of(session, run.tenant_id, reader)
        opens = who is not None and await waits.sees_run(session, who, run)
    people = [run.run_as_account_id, workflow.owner_account_id]
    run_as, owner = await names_of(session, run.tenant_id, people)
    node_id = None if run.failure_step is None else run_views.node_of(run.failure_step)
    node = spec.nodes.get(node_id or "")
    step = None if node_id is None or not opens else waits.step_title(node, node_id)
    cause = cause_of(run, run_as=run_as)
    if isinstance(node, FinishNode):  # its message only names the step
        rejected = run.failure_reason == "approval_rejected"
        cause = "It was rejected." if rejected else "The workflow ends as failed at this step."
    if cause is not None:
        if await run_views.failure_hidden(session, run, reader):
            only = "the person it ran as" if run_as == GONE_PERSON else run_as
            cause = f"Private. Only {only} can see it."
        elif not opens:
            only = "its owner" if owner == GONE_PERSON else owner
            cause = f"Private. Only {only} or an admin can see it."
    platform = await chat_platform(session, run.tenant_id)
    return fact_lines(
        ("Run", str(run.number)),
        ("Failed", moment(run.ended_at or datetime.now(UTC), platform)),
        ("Step", step),
        ("Cause", cause),
    )
