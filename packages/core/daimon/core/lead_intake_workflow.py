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
from time import monotonic
from typing import Final, cast
from uuid import UUID

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import AgentRef, Place
from daimon.core.config import Settings
from daimon.core.delivery import CREATOR_ACCESS_UNAVAILABLE
from daimon.core.discord_membership import DiscordRestMembershipResolver, discord_client
from daimon.core.errors import FailedForNow
from daimon.core.execution_grant import WorkflowExecution
from daimon.core.lead_intake import IntakeConfig, authorize_intake_actor
from daimon.core.lead_intake_access import (
    LeadReadDenied,
    LeadReader,
    LeadReadTarget,
    MayPost,
    authorize_lead_read,
    authorize_lead_write,
)
from daimon.core.lead_intake_discord import RestNativeLeadPermissions
from daimon.core.lead_intake_execution import (
    DECIDE_STEP_SKILLS,
    DECIDE_STEP_TOOLS,
    DECIDE_TOOL,
    RESEARCH_STEP_TOOLS,
    RESEARCH_SUBJECT_TOOL,
    research_item,
)
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import (
    RESEARCH_PAGE,
    RESEARCH_PAGES,
    AuthorizeRead,
    IntakeAccess,
    IntakeService,
)
from daimon.core.membership import Membership
from daimon.core.permissions import home_of
from daimon.core.routine_hold import workflow_delivery_gate
from daimon.core.stores import workflow_runs, workflows
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.execution_grants import workflow_execution_is_active
from daimon.core.stores.identity import platform_external_ids
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.workflows import step_tools
from daimon.core.workflows.action_step import DEFAULT_TIMEOUT_S, ToolFailed, action_time_limit
from daimon.core.workflows.delivery import place_refusal, speaker_refusal
from daimon.core.workflows.gate import home_features
from daimon.core.workflows.preflight import homed
from daimon.core.workflows.runs import StepWork, key_of, running_agent_work, spec_of
from daimon.core.workflows.spec import ActionNode, AgentNode, ForEachNode, Spec, containment
from daimon.core.workflows.tool_declarations import Profile
from daimon.core.workflows.validate import contained_step_problems
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

#: The field of a per-mail item that names its mail: the mail's ledger digest.
WORKFLOW_MAIL_FIELD: Final = "mail"
#: The field a research For each's item names its lead by.
WORKFLOW_LEAD_FIELD: Final = "lead"
#: Every refusal reads the same, so a caller learns nothing about why.
WORKFLOW_REFUSED: Final = "workflow_not_authorized"


@dataclass(frozen=True)
class MailboxClaim:
    """The frozen step and running attempt that admitted one mailbox caller."""

    step: workflow_runs.StepRow
    attempt_id: UUID

    async def check(self, session: AsyncSession, *, lock: bool = False) -> None:
        """Check the original claim. For a write, keep the engine's locks until commit."""
        original = self.step
        run = await workflow_runs.get_run(
            session, original.run_id, tenant_id=original.tenant_id, lock=lock
        )
        if run is None or run.status != "running":
            raise PermissionError(WORKFLOW_REFUSED)
        step = (
            await workflow_runs.lock_step(session, original.id)
            if lock
            else await workflow_runs.get_step(session, original.id)
        )
        if (
            step is None
            or step.run_id != original.run_id
            or step.tenant_id != original.tenant_id
            or step.status != "running"
            or original.status != "running"
            or original.lease_owner is None
            or step.generation != original.generation
            or step.lease_owner != original.lease_owner
        ):
            raise PermissionError(WORKFLOW_REFUSED)
        running = await workflow_runs.running_attempt(session, original.id)
        if running is None or running.id != self.attempt_id:
            raise PermissionError(WORKFLOW_REFUSED)
        prior = await step_tools.recorded(
            session, run_id=original.run_id, key=key_of(original), attempt_id=self.attempt_id
        )
        if prior is not None and prior.result == "fail":
            raise PermissionError(WORKFLOW_REFUSED)

    async def require(
        self,
        sessions: async_sessionmaker[AsyncSession],
        transaction: AsyncSession | None = None,
    ) -> None:
        """Use a short read for a request or the caller's transaction for a write."""
        if transaction is not None:
            await self.check(transaction, lock=True)
            return
        async with sessions() as session:
            await self.check(session)


@dataclass(frozen=True)
class WorkflowStep:
    """An admitted workflow step and the claim this call must keep."""

    run_id: UUID
    claim: MailboxClaim
    home_channel_id: str | None
    mail: str | None
    #: The lead a research step's item names; None for any other step.
    lead: UUID | None = None

    @property
    def attempt_id(self) -> UUID:
        return self.claim.attempt_id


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

    A lane's grant outlives its attempts. A saved session can also keep its attempt
    id across reclaim. Capture the claim that admitted this call so later checks
    can distinguish the worker that took over.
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
    # Only a step held to the decide profile names a mail it may read or decide, and only
    # one held to the research profile names a lead it may look up.
    decides = not decide_step_problems(work.spec, work.step.node_id)
    researches = not research_step_problems(work.spec, work.step.node_id)
    claim = MailboxClaim(work.step, running_attempt)
    await claim.require(sessions)
    return WorkflowStep(
        run_id,
        claim,
        home,
        _mail_of(work.step) if decides else None,
        _lead_of(work.step) if researches else None,
    )


def _lists(node: object, tool: str) -> bool:
    tools = node.tools if isinstance(node, AgentNode) else None
    return isinstance(tools, list) and tool in tools


def _lead_step_problems(
    spec: Spec,
    node_id: str,
    *,
    kind: str,
    marker: str,
    profile: Profile,
    tools: frozenset[str],
    skills: frozenset[str],
) -> list[str]:
    """The engine's checks of a contained step, and that it is exactly lead intake's: the
    engine lets a step list any tools of its profile, lead intake admits only its own."""
    outer = spec.nodes.get(node_id)
    node = outer.do if isinstance(outer, ForEachNode) else outer
    if not isinstance(node, AgentNode) or not _lists(node, marker):
        return [f"{kind}_tool"]
    problems = contained_step_problems(spec, node_id)
    found = containment(node)
    listed = frozenset(node.tools if isinstance(node.tools, list) else [])
    if (
        found is None
        or found.profile != profile
        or listed != tools
        or frozenset(node.skills or ()) != skills
    ):
        problems.append(f"{kind}_profile")
    return problems


def decide_step_problems(spec: Spec, node_id: str) -> list[str]:
    """Why the step at `node_id` may not decide lead intake mail; empty when it may."""
    return _lead_step_problems(
        spec,
        node_id,
        kind="decide",
        marker=DECIDE_TOOL,
        profile="closed",
        tools=DECIDE_STEP_TOOLS,
        skills=DECIDE_STEP_SKILLS,
    )


def research_step_problems(spec: Spec, node_id: str) -> list[str]:
    """Why the step at `node_id` may not research a lead; empty when it may."""
    return _lead_step_problems(
        spec,
        node_id,
        kind="research",
        marker=RESEARCH_SUBJECT_TOOL,
        profile="lookup",
        tools=RESEARCH_STEP_TOOLS,
        skills=frozenset(),
    )


def _item_field(step: workflow_runs.StepRow, field: str) -> str | None:
    """A text field of the item a For each step runs for, as `{"item": {field: ...}}`."""
    inputs: object = step.inputs
    if step.item_index is None or not isinstance(inputs, dict):
        return None
    item: object = cast(dict[str, object], inputs).get("item")
    value = cast(dict[str, object], item).get(field) if isinstance(item, dict) else None
    return value if isinstance(value, str) and value else None


def _lead_of(step: workflow_runs.StepRow) -> UUID | None:
    """The lead a research item names, as `{"item": {"lead": id}, ...}`, when the item
    names nothing else (`research_item`)."""
    inputs: object = step.inputs
    if step.item_index is None or not isinstance(inputs, dict):
        return None
    return research_item(cast(dict[str, object], inputs).get("item"))


def _mail_of(step: workflow_runs.StepRow) -> str | None:
    """The ledger digest a For each item names, as `{"item": {"mail": digest}, ...}`."""
    return _item_field(step, WORKFLOW_MAIL_FIELD)


# --- A lead intake workflow's own steps: the scan and the apply Daimon actions. ---------

#: The pages one scan step reads, and the batches one apply step advances, at most.
STEP_PAGES: Final = 10
#: The share of an Action step's time limit a scan or apply step spends before it stops
#: between pages: a page is never cut off by the limit midway through its writes.
STEP_BUDGET: Final = 0.5


def _deadline(work: StepWork, started: float) -> float:
    """When a scan or apply step stops starting work: a share of the Action's real limit."""
    node = work.node
    limit = action_time_limit(node) if isinstance(node, ActionNode) else DEFAULT_TIMEOUT_S
    return started + limit * STEP_BUDGET


#: Every lead `research_due` would ever list: the next run's own list, whatever its limit.
ALL_DUE: Final = RESEARCH_PAGES * RESEARCH_PAGE
#: What a person can do about a run that left work undone, said after what was left.
UNDONE_STEP: Final = "If this keeps happening, ask an admin."


def undone_words(undecided: int, unresearched: int, without: int = 0) -> str | None:
    """What a run left undone, in a person's words, or None when it left nothing: mail still
    undecided, leads still waiting for research, and leads that go out without it."""
    words: list[str] = []
    if undecided:
        mails, them = ("1 mail", "it") if undecided == 1 else (f"{undecided} mails", "them")
        words.append(f"{mails} could not be decided. The next run tries {them} again.")
    if unresearched:
        leads, them = (
            ("1 lead's company", "it")
            if unresearched == 1
            else (f"{unresearched} leads' companies", "them")
        )
        words.append(f"Research on {leads} could not be done. The next run tries {them} again.")
    if without:
        leads, its = ("1 lead goes", "its") if without == 1 else (f"{without} leads go", "their")
        words.append(f"{leads} out without research on {its} company, and it is not tried again.")
    return " ".join(words) or None


async def run_left_undone(
    sessions: async_sessionmaker[AsyncSession],
    service: IntakeService,
    reads: Callable[[], AbstractAsyncContextManager[AuthorizeRead]],
    work: StepWork,
) -> str | None:
    """What this run left undone, in a person's words, or None.

    Judged by what holds now, not by the run's steps, so a retried run passes once later
    runs have done the work: mail its decide steps were given that still waits for a
    decision (the next scan lists it again), and leads its research steps failed for that
    still lack research. Such a lead waits for research while it is due (`research_due`, the
    next run's own list); once it went out without research, research is closed for good."""
    loops = {k: n.do for k, n in work.spec.nodes.items() if isinstance(n, ForEachNode)}
    decide = {k for k, step in loops.items() if _lists(step, DECIDE_TOOL)}
    research = {k for k, step in loops.items() if _lists(step, RESEARCH_SUBJECT_TOOL)}
    async with sessions() as session:
        items = await workflow_runs.list_items(session, run_id=work.run.id)
    mails = {mail for i in items if i.node_id in decide and (mail := _mail_of(i))}
    config, _ = await service.store.configuration()
    undecided = len(await service.store.waiting(config, mails))
    failed = {
        lead
        for i in items
        if i.node_id in research and i.status == "failed" and (lead := _lead_of(i))
    }
    due: set[UUID] = (
        failed & set(await service.research_due(reads, limit=ALL_DUE)) if failed else set()
    )
    without = 0
    for lead in failed - due:
        try:
            record = await service.store.get(lead)
        except ValueError:
            continue  # erased or expired since: nothing is left to research
        # `set`: a later step stored it; `skipped`: it had nothing to look up.
        without += record.research_state in (None, "tried")
    return undone_words(undecided, len(due), without)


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


#: Lead intake's configured agent as the tenant's agent rules see it (`executing_agent_ref`).
type AgentRefFor = Callable[[TenantAccessPolicy, UUID, UUID], Awaitable[AgentRef]]


@dataclass(frozen=True)
class _Live:
    """The facts one check reads afresh: the settings, the run, the policy, and the owner's
    Discord facts, with the workflow's home as the origin it acts from."""

    config: IntakeConfig
    run: AdmittedRun
    policy: TenantAccessPolicy
    native: RestNativeLeadPermissions
    origin: Place | None
    origin_ids: frozenset[str]
    #: Lead intake's configured agent, whose agent rules bind what the run reads.
    agent: AgentRef


@asynccontextmanager
async def workflow_intake(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet,
    run_id: UUID,
    tenant_id: UUID,
    agent_ref: AgentRefFor,
    *,
    attempt: workflow_runs.StepRow | None,
) -> AsyncIterator[tuple[IntakeService, Callable[[], AbstractAsyncContextManager[AuthorizeRead]]]]:
    """Lead intake's service for a workflow run's own step, acting as the run's owner, with
    every check the chat path makes, in core and read afresh for each: the run's
    admission, the settings and policy, a home that is not sealed (its parent too), the
    intake actor rule, the one write rule (`authorize_lead_write`) with the owner's
    Discord facts over REST and the workflow's own posting rule, and the one read rule.
    Yields the service and its read-check factory.

    `attempt` is the step as its worker claimed it. The mailbox checks that claim
    before a refresh, a Gmail request or a decision. Without a claimed step none
    of those operations is admitted."""
    if settings.discord is None:
        raise PermissionError(WORKFLOW_REFUSED)
    token = settings.discord.bot_token.get_secret_value()
    resolver = DiscordRestMembershipResolver(token)
    claim: MailboxClaim | None = None
    if attempt is not None:
        if attempt.run_id != run_id or attempt.tenant_id != tenant_id:
            raise PermissionError(WORKFLOW_REFUSED)
        async with sessions() as session:
            running = await workflow_runs.running_attempt(session, attempt.id)
            if running is None:
                raise PermissionError(WORKFLOW_REFUSED)
            claim = MailboxClaim(attempt, running.id)
            await claim.check(session)

    async def holds(transaction: AsyncSession | None = None) -> None:
        if claim is None:
            raise PermissionError(WORKFLOW_REFUSED)
        await claim.require(sessions, transaction)

    store = IntakeStore(sessions, fernet, tenant_id, before_decision=holds)
    _, credentials = await store.configuration()

    async with (
        httpx.AsyncClient(timeout=30, follow_redirects=False) as providers,
        discord_client(token, None) as discord_http,
    ):

        async def live() -> _Live:
            config, _ = await store.configuration()
            run = await admit_workflow_run(
                sessions, settings, config, tenant_id=tenant_id, run_id=run_id
            )
            async with sessions() as session:
                policy = await load_access_policy(session, tenant_id=tenant_id)
            native = RestNativeLeadPermissions(
                discord_http, guild_id=config.guild_id, user_id=run.user_id
            )
            agent = await agent_ref(policy, tenant_id, config.agent_id)
            home = run.home_channel_id
            if home is None:
                return _Live(config, run, policy, native, None, frozenset(), agent)
            place = await native.channel(home)
            if place is None:
                raise PermissionError(WORKFLOW_REFUSED)  # a home Daimon cannot see
            parent = place.parent_id if place.is_thread and place.parent_id else home
            # A workflow homed in a sealed room, or a thread of one, exports nothing.
            if home_of(policy, home, parent):
                raise PermissionError("isolated_source_export_denied")
            origin = Place.from_origin(
                parent_channel_id=parent, thread_id=home if home != parent else None
            )
            return _Live(config, run, policy, native, origin, frozenset({home, parent}), agent)

        def _reader(now: _Live, member: Membership) -> LeadReader:
            return LeadReader(
                tenant_id=tenant_id,
                platform_user_id=now.run.user_id,
                facts=member,
                policy=now.policy,
                config=now.config,
                agent_id=now.config.agent_id,
                agent=now.agent,
                origin=now.origin,
                origin_channel_ids=now.origin_ids,
                workflow_id=now.config.workflow_id,
                execution_active=True,
            )

        async def facts(now: _Live) -> Membership:
            member = await resolver.resolve(
                tenant_id, now.config.guild_id, now.run.user_id, require_fresh=True
            )
            if member.is_member is None:
                raise FailedForNow("membership_unavailable")
            return member

        def posting(now: _Live) -> MayPost:
            async def may_post(
                channel_id: str, parent_id: str | None, category_id: str | None
            ) -> None:
                """The workflow's own posting rule, as its Post steps apply it."""
                if refusal := await speaker_refusal(
                    sessions,
                    resolver,
                    now.policy,
                    tenant_id=tenant_id,
                    platform="discord",
                    speaker=now.run.user_id,
                    is_admin=False,
                ):
                    if refusal == CREATOR_ACCESS_UNAVAILABLE:
                        raise FailedForNow("membership_unavailable")
                    raise PermissionError(refusal)
                gate = await workflow_delivery_gate(
                    sessions,
                    tenant_id=tenant_id,
                    platform="discord",
                    channel_id=parent_id or channel_id,
                    agent=now.run.workflow_name,
                )
                refusal = await place_refusal(
                    gate,
                    now.policy,
                    place_id=channel_id,
                    parent_channel_id=parent_id,
                    category_id=category_id,
                )
                if refusal == "audience_unreadable":
                    raise RuntimeError(refusal)  # failed for now: never a closed channel
                if refusal:
                    raise PermissionError(refusal)

            return may_post

        async def reauthorize(access: IntakeAccess) -> None:
            now = await live()
            member = await facts(now)
            authorize_intake_actor(
                now.config,
                now.policy,
                user_id=now.run.user_id,
                facts=member,
                agent_id=now.config.agent_id,
                routine_id=None,
                execution_active=True,
                workflow_id=now.config.workflow_id,
            )
            if access.write:
                # The agent's rules may have changed since the batch was listed: it must
                # still read where the lead goes, before anything is written there.
                await authorize_lead_read(
                    LeadReadTarget(
                        tenant_id=tenant_id,
                        guild_id=now.config.guild_id,
                        channel_id=access.channel_id or now.config.channel_id,
                        thread_id=access.thread_id,
                    ),
                    _reader(now, member),
                    now.native,
                )
                await authorize_lead_write(
                    access,
                    config=now.config,
                    policy=now.policy,
                    origin_channel_ids=now.origin_ids,
                    native=now.native,
                    may_post=posting(now),
                )

        @asynccontextmanager
        async def reads() -> AsyncIterator[AuthorizeRead]:
            now = await live()
            reader = _reader(now, await facts(now))

            async def check(target: LeadReadTarget) -> None:
                await authorize_lead_read(target, reader, now.native)

            yield check

        async def authorize_read(target: LeadReadTarget) -> None:
            async with reads() as check:
                await check(target)

        await live()  # refused before anything is read or written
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
            gmail_holds=holds,
        )
        # The run's own refusals settle what they refuse (a closed route goes to review),
        # and its failures are recorded against it.
        provenance = WorkflowExecution(run_id, run_id)
        service = IntakeService(
            store, ports, reauthorize, authorize_read=authorize_read, provenance=provenance
        )
        yield service, reads


#: A refusal of a lead intake workflow's step, in a person's words, and what they can do.
_REFUSAL_WORDS: Final[dict[str, tuple[str, str]]] = {
    WORKFLOW_REFUSED: (
        "Lead intake refused this run.",
        "Run it from the workflow lead intake is bound to, as its owner.",
    ),
    "isolated_source_export_denied": (
        "Lead intake does not act from a sealed room.",
        "Give the workflow a home that is not sealed.",
    ),
    "invoker_not_allowed": (
        "The workflow's owner may not act for lead intake here.",
        "Ask an admin to let them use Daimon in this server.",
    ),
    "intake_actor_not_admitted": (
        "The workflow's owner is not a member Daimon can act for here.",
        "Ask an admin to check the owner's membership.",
    ),
}


def lead_intake_handlers(
    sessions: async_sessionmaker[AsyncSession],
    settings: Settings,
    fernet: MultiFernet,
    agent_ref: AgentRefFor,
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
                sessions,
                settings,
                fernet,
                work.run.id,
                work.run.tenant_id,
                agent_ref,
                attempt=work.step,
            ) as found:
                yield found
        except FailedForNow as exc:
            raise ToolFailed("Could not check membership. Try again.", transient=True) from exc
        except (PermissionError, LeadReadDenied) as exc:
            # Refused before anything happened: a write refused mid-step waits instead.
            words, step = _REFUSAL_WORDS.get(str(exc), _REFUSAL_WORDS[WORKFLOW_REFUSED])
            raise ToolFailed(words, sent=False, step=step) from exc

    async def scan(work: StepWork) -> JsonValue:
        """Read the mailbox; name each mail still to decide by its ledger digest."""
        started = monotonic()
        async with intake(work) as (service, _):
            config, _ = await service.store.configuration()
            result: dict[str, object] = {}
            for _ in range(STEP_PAGES):
                result = await service.scan()
                if result.get("error_code"):
                    # A scan that failed fails its step at once, so the run's end says so.
                    raise ToolFailed("The mailbox could not be read.", transient=True)
                if result.get("caught_up") or monotonic() > _deadline(work, started):
                    break
            ids = cast(list[str], result.get("discovered") or [])
            return {
                "mails": [
                    {WORKFLOW_MAIL_FIELD: service.store.source_digest(config, m)} for m in ids
                ],
                "caught_up": bool(result.get("caught_up")),
                "more": bool(result.get("has_more_discovered")),
            }

    async def deliver(
        service: IntakeService,
        reads: Callable[[], AbstractAsyncContextManager[AuthorizeRead]],
        deadline: float,
    ) -> tuple[int, int, bool]:
        """Post, archive and record a batch at a time, going on from where the last run
        stopped: how many records it tried, how many failed for now, and whether more wait."""
        config, _ = await service.store.configuration()
        if config.mode == "capture":
            return 0, 0, False  # capture delivers nothing
        after = await service.store.apply_cursor(config)
        attempted, failed, more, pending_more = 0, 0, True, False
        for _ in range(STEP_PAGES):
            # Page forward, across runs too: waiting records never starve the rest.
            batch = await service.resume_batch(
                reads,
                skip=(PermissionError, LeadReadDenied),
                after_id=after,
                deadline=deadline,
            )
            attempted += len(batch.results)
            failed += batch.failed
            after = batch.last_id
            pending_more = batch.has_more_pending
            more = batch.has_more_pending or batch.has_more_archives
            if not more or monotonic() > deadline:
                break
        # The cursor follows leads only: archives rotate by their own last try, so a
        # backlog of them never keeps the pending leads from wrapping round.
        await service.store.save_apply_cursor(config, after if pending_more else None)
        return attempted, failed, more

    async def apply(work: StepWork) -> JsonValue:
        """Deliver what was decided, then fail the step, so the run ends failed and its
        owners are told, when the run left mail undecided or a lead unresearched."""
        deadline = _deadline(work, monotonic())
        async with intake(work) as (service, reads):
            attempted, failed, more = await deliver(service, reads, deadline)
            # Judged after delivery: what one mail lacks never holds back the rest.
            undone = await run_left_undone(sessions, service, reads, work)
        if failed:
            # Fails the step, so the run's end says so; the mail waits for the next try.
            late = "Some decided mail could not be delivered yet."
            raise ToolFailed(f"{late} {undone}" if undone else late, transient=True)
        if undone:
            # Another try of this step decides nothing: the run ends failed now.
            raise ToolFailed(undone, step=UNDONE_STEP)
        return {"attempted": attempted, "more": more}

    async def research_due(work: StepWork) -> JsonValue:
        """The leads a research step may still look up, by id: never a field of the lead."""
        async with intake(work) as (service, reads):
            due = await service.research_due(reads)
        return {"leads": [{WORKFLOW_LEAD_FIELD: str(lead)} for lead in due]}

    return {
        "lead_intake_scan": scan,
        "lead_intake_apply": apply,
        "lead_intake_research_due": research_due,
    }
