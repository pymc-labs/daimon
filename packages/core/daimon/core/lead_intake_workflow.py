"""A lead intake workflow's step as a caller of the lead intake tools.

A workflow bound to lead intake (`IntakeConfig.workflow_id`) decides one mail per step: its
For each runs an agent step per mail, whose item names the mail by its ledger digest
(`WORKFLOW_MAIL_FIELD`). `admit_workflow_step` is the one check every lead intake tool
applies to such a caller. It admits only the step attempt running now, in a live run of
the bound workflow, run as the workflow's owner, with the workflows feature on and the
run's lane grant live, and it names the one mail that step may read.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, cast
from uuid import UUID

from daimon.core.config import Settings
from daimon.core.lead_intake import IntakeConfig
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.lead_intake import workflow_execution_is_active
from daimon.core.workflows.gate import home_features
from daimon.core.workflows.runs import running_agent_work
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The field of a per-mail item that names its mail: the mail's ledger digest.
WORKFLOW_MAIL_FIELD: Final = "mail"
#: Every refusal reads the same, so a caller learns nothing about why.
WORKFLOW_REFUSED: Final = "workflow_not_authorized"


@dataclass(frozen=True)
class WorkflowStep:
    """An admitted workflow step: its run, its attempt, the workflow's home channel, and the
    mail it decides (None for a step that is not a per-mail item)."""

    run_id: UUID
    attempt_id: UUID
    home_channel_id: str | None
    mail: str | None


async def admit_workflow_step(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    config: IntakeConfig,
    *,
    tenant_id: UUID,
    account_id: UUID,
    run_id: UUID,
    execution_id: UUID,
) -> WorkflowStep:
    """The running step whose lane grant `execution_id` is, in a live run of the bound
    workflow; `PermissionError(WORKFLOW_REFUSED)` otherwise."""
    if config.workflow_id is None:
        raise PermissionError(WORKFLOW_REFUSED)
    async with sessions() as session:
        run = await workflow_runs.get_run(session, run_id, tenant_id=tenant_id)
        workflow = (
            await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=run.workflow_id)
            if run is not None
            else None
        )
        granted = await workflow_execution_is_active(session, tenant_id, run_id, execution_id)
        running = await running_agent_work(
            session, settings, tenant_id=tenant_id, run_id=run_id, execution_id=execution_id
        )
    if (
        run is None
        or workflow is None
        or running is None
        or not granted
        or run.status != "running"
        or run.mode != "live"
        or run.workflow_id != config.workflow_id
        or workflow.status != "active"
        # Scheduled runs run as the publisher: only the owner's runs act for intake.
        or run.run_as_account_id != account_id
        or workflow.owner_account_id != account_id
    ):
        raise PermissionError(WORKFLOW_REFUSED)
    features = await home_features(sessions, settings, tenant_id, workflow)
    if features is None or not features.enabled:
        raise PermissionError(WORKFLOW_REFUSED)
    work, attempt_id = running
    return WorkflowStep(run_id, attempt_id, workflow.home_channel_id, _mail_of(work.step))


def _mail_of(step: workflow_runs.StepRow) -> str | None:
    """The ledger digest a For each item names, as `{"item": {"mail": digest}, ...}`."""
    inputs: object = step.inputs
    if step.item_index is None or not isinstance(inputs, dict):
        return None
    item: object = cast(dict[str, object], inputs).get("item")
    mail = (
        cast(dict[str, object], item).get(WORKFLOW_MAIL_FIELD) if isinstance(item, dict) else None
    )
    return mail if isinstance(mail, str) and mail else None
