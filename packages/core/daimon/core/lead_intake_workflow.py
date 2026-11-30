"""A lead intake workflow's step as a caller of the lead intake tools.

A workflow bound to lead intake (`IntakeConfig.workflow_id`) decides one mail per step: its
For each runs an agent step per mail, whose item names the mail by its ledger digest
(`WORKFLOW_MAIL_FIELD`). `admit_workflow_step` is the one check every lead intake tool
applies to such a caller. It admits only the step attempt running now, in a live run of
the bound workflow, run as the workflow's owner, with the workflows feature on and the
run's lane grant live, and it names the one mail that step may read.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from typing import Final, cast
from uuid import UUID

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.authz import Place
from daimon.core.config import Settings
from daimon.core.discord_membership import DiscordRestMembershipResolver, discord_client
from daimon.core.lead_intake import IntakeConfig, authorize_intake_actor
from daimon.core.lead_intake_access import (
    LeadReadDenied,
    LeadReader,
    LeadReadTarget,
    authorize_lead_read,
    authorize_lead_write,
)
from daimon.core.lead_intake_discord import RestNativeLeadPermissions
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import AuthorizeRead, IntakeAccess, IntakeService
from daimon.core.membership import Membership
from daimon.core.routine_hold import workflow_delivery_gate
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.lead_intake import IntakeStore, workflow_execution_is_active
from daimon.core.workflows.action_step import ToolFailed
from daimon.core.workflows.delivery import place_refusal, speaker_refusal
from daimon.core.workflows.gate import home_features
from daimon.core.workflows.preflight import homed
from daimon.core.workflows.runs import StepWork, running_agent_work, spec_of
from pydantic import JsonValue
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
    attempt_id: UUID | None,
) -> WorkflowStep:
    """The running step whose lane grant `execution_id` is, in a live run of the bound
    workflow, when `attempt_id` (the step id its brief gives) is the attempt running in that
    lane now; `PermissionError(WORKFLOW_REFUSED)` otherwise.

    A lane's grant outlives its attempts, so the grant alone never admits: an attempt that
    ended, or a later one in the same lane, is told apart by its own id, as the workflow's
    own step tools are (`daimon.core.workflows.step_tools.grant`).
    """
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
        # A run whose inputs came from outside could name any mail; only the owner's runs.
        or run.untrusted_inputs
        or run.workflow_id != config.workflow_id
        or workflow.status != "active"
        # Scheduled runs run as the publisher: only the owner's runs act for intake.
        or run.run_as_account_id != account_id
        or workflow.owner_account_id != account_id
    ):
        raise PermissionError(WORKFLOW_REFUSED)
    work, running_attempt = running
    if attempt_id is None or attempt_id != running_attempt:
        raise PermissionError(WORKFLOW_REFUSED)
    # The run's version decides its home, as on every workflow path (`homed`).
    features = await home_features(sessions, settings, tenant_id, workflow, work.spec)
    if features is None or not features.enabled:
        raise PermissionError(WORKFLOW_REFUSED)
    home = homed(workflow, work.spec).home_channel_id
    return WorkflowStep(run_id, running_attempt, home, _mail_of(work.step))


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


# --- A lead intake workflow's own steps: the scan and the apply Daimon actions. ---------

#: The pages one scan step reads, and the batches one apply step advances, at most.
STEP_PAGES: Final = 10


@dataclass(frozen=True)
class AdmittedRun:
    """A live run of the bound workflow, run as its owner: who it acts as, and where."""

    run: workflow_runs.RunRow
    workflow_name: str
    user_id: str
    home_channel_id: str | None


async def admit_workflow_run(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    config: IntakeConfig,
    *,
    tenant_id: UUID,
    run_id: UUID,
) -> AdmittedRun:
    """The run, when it is a live run of the workflow lead intake is bound to, from trusted
    inputs, run as the workflow's owner, with workflows on at its home; `PermissionError`
    otherwise. The run half of `admit_workflow_step`, for steps Daimon runs itself."""
    async with sessions() as session:
        run = await workflow_runs.get_run(session, run_id, tenant_id=tenant_id)
        workflow = (
            await workflows.get_workflow(session, tenant_id=tenant_id, workflow_id=run.workflow_id)
            if run is not None
            else None
        )
        spec = await spec_of(session, run) if run is not None else None
        owner = run.run_as_account_id if run is not None else None
        ids = (
            await platform_external_ids(
                session, tenant_id=tenant_id, platform="discord", account_ids=[owner]
            )
            if owner is not None
            else {}
        )
    if (
        run is None
        or workflow is None
        or spec is None
        or owner is None
        or config.workflow_id is None
        or run.workflow_id != config.workflow_id
        or run.status != "running"
        or run.mode != "live"
        or run.untrusted_inputs
        or workflow.status != "active"
        or workflow.owner_account_id != owner
        or owner not in ids
    ):
        raise PermissionError(WORKFLOW_REFUSED)
    features = await home_features(sessions, settings, tenant_id, workflow, spec)
    if features is None or not features.enabled:
        raise PermissionError(WORKFLOW_REFUSED)
    return AdmittedRun(run, workflow.name, ids[owner], homed(workflow, spec).home_channel_id)


@asynccontextmanager
async def workflow_intake(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet,
    run_id: UUID,
    tenant_id: UUID,
) -> AsyncIterator[tuple[IntakeService, Callable[[], AbstractAsyncContextManager[AuthorizeRead]]]]:
    """Lead intake's service for a workflow run's own step, acting as the run's owner, with
    every check the chat path makes, in core: admission again before each write, the
    intake actor rule, the one write rule (`authorize_lead_write`) with the owner's
    Discord facts over REST and the workflow's own posting rule, and the one read rule.
    Yields the service and its read-check factory."""
    if settings.discord is None:
        raise PermissionError(WORKFLOW_REFUSED)
    store = IntakeStore(sessions, fernet, tenant_id)
    config, credentials = await store.configuration()
    first = await admit_workflow_run(sessions, settings, config, tenant_id=tenant_id, run_id=run_id)
    async with sessions() as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    token = settings.discord.bot_token.get_secret_value()
    resolver = DiscordRestMembershipResolver(token)
    home = first.home_channel_id
    origin_ids = frozenset({home}) if home else frozenset[str]()

    async def may_post(channel_id: str, parent_id: str | None, category_id: str | None) -> None:
        """The workflow's own posting rule, as its Post steps apply it."""
        if refusal := await speaker_refusal(
            sessions,
            resolver,
            policy,
            tenant_id=tenant_id,
            platform="discord",
            speaker=first.user_id,
            is_admin=False,
        ):
            raise PermissionError(refusal)
        gate = await workflow_delivery_gate(
            sessions,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=parent_id or channel_id,
            agent=first.workflow_name,
        )
        refusal = await place_refusal(
            gate, policy, place_id=channel_id, parent_channel_id=parent_id, category_id=category_id
        )
        if refusal == "audience_unreadable":
            raise RuntimeError(refusal)  # failed for now: never a closed channel
        if refusal:
            raise PermissionError(refusal)

    async with (
        httpx.AsyncClient(timeout=30, follow_redirects=False) as providers,
        discord_client(token, None) as discord_http,
    ):
        native = RestNativeLeadPermissions(
            discord_http, guild_id=config.guild_id, user_id=first.user_id
        )

        async def facts() -> Membership:
            return await resolver.resolve(
                tenant_id, config.guild_id, first.user_id, require_fresh=True
            )

        async def reauthorize(access: IntakeAccess) -> None:
            await admit_workflow_run(sessions, settings, config, tenant_id=tenant_id, run_id=run_id)
            authorize_intake_actor(
                config,
                policy,
                user_id=first.user_id,
                facts=await facts(),
                agent_id=config.agent_id,
                routine_id=None,
                execution_active=True,
                workflow_id=config.workflow_id,
            )
            if access.write:
                await authorize_lead_write(
                    access,
                    config=config,
                    policy=policy,
                    origin_channel_ids=origin_ids,
                    native=native,
                    may_post=may_post,
                )

        @asynccontextmanager
        async def reads() -> AsyncIterator[AuthorizeRead]:
            reader = LeadReader(
                tenant_id=tenant_id,
                platform_user_id=first.user_id,
                facts=await facts(),
                policy=policy,
                config=config,
                agent_id=config.agent_id,
                origin=Place.from_origin(parent_channel_id=home, thread_id=None) if home else None,
                origin_channel_ids=origin_ids,
                workflow_id=config.workflow_id,
                execution_active=True,
            )

            async def check(target: LeadReadTarget) -> None:
                await authorize_lead_read(target, reader, native)

            yield check

        async def authorize_read(target: LeadReadTarget) -> None:
            async with reads() as check:
                await check(target)

        refresh = None
        if credentials.get("gmail_refresh_token"):
            refresh = {
                "refresh_token": credentials["gmail_refresh_token"],
                "client_id": credentials["gmail_client_id"],
                "client_secret": credentials["gmail_client_secret"],
            }
        ports = HttpIntakePorts(
            providers,
            gmail_token=credentials.get("gmail_access_token", ""),
            hubspot_token=credentials["hubspot_access_token"],
            discord_token=token,
            gmail_refresh_credentials=refresh,
        )
        yield IntakeService(store, ports, reauthorize, authorize_read=authorize_read), reads


def lead_intake_handlers(
    sessions: async_sessionmaker[AsyncSession], settings: Settings, fernet: MultiFernet
) -> dict[str, Callable[[StepWork], Awaitable[JsonValue]]]:
    """The scan and apply Daimon actions of a lead intake workflow, by action name."""

    @asynccontextmanager
    async def intake(
        work: StepWork,
    ) -> AsyncIterator[
        tuple[IntakeService, Callable[[], AbstractAsyncContextManager[AuthorizeRead]]]
    ]:
        try:
            async with workflow_intake(
                sessions, settings, fernet, work.run.id, work.run.tenant_id
            ) as found:
                yield found
        except (PermissionError, LeadReadDenied) as exc:
            # Refused before anything happened: this run may not act for lead intake.
            raise ToolFailed(
                "Lead intake refused this run.",
                sent=False,
                step="Run it from the workflow lead intake is bound to, as its owner.",
            ) from exc

    async def scan(work: StepWork) -> JsonValue:
        """Read the mailbox; name each mail still to decide by its ledger digest."""
        async with intake(work) as (service, _):
            config, _ = await service.store.configuration()
            result: dict[str, object] = {}
            for _ in range(STEP_PAGES):
                result = await service.scan()
                if result.get("caught_up"):
                    break
            if result.get("error_code"):
                # A scan that failed fails its step, so the run's end says so.
                raise ToolFailed("The mailbox could not be read.", transient=True)
            ids = cast(list[str], result.get("discovered") or [])
            return {
                "mails": [
                    {WORKFLOW_MAIL_FIELD: service.store.source_digest(config, m)} for m in ids
                ],
                "caught_up": bool(result.get("caught_up")),
                "more": bool(result.get("has_more_discovered")),
            }

    async def apply(work: StepWork) -> JsonValue:
        """Deliver what was decided: post, archive and record, a batch at a time."""
        async with intake(work) as (service, reads):
            advanced, more = 0, True
            for _ in range(STEP_PAGES):
                batch = await service.resume_batch(reads, skip=(PermissionError, LeadReadDenied))
                advanced += len(batch.results)
                more = batch.has_more_pending or batch.has_more_archives
                if not more:
                    break
            return {"advanced": advanced, "more": more}

    return {"lead_intake_scan": scan, "lead_intake_apply": apply}
