"""First-party lead intake tools; authority derives only from live server context."""

from __future__ import annotations

import hmac
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Annotated, Any, Final, cast
from uuid import UUID

import discord
import httpx
import structlog
from cryptography.fernet import InvalidToken
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    _AUDIENCE_UNREADABLE_MSG,  # pyright: ignore[reportPrivateUsage]
    _REACH_LATCH_MSG,  # pyright: ignore[reportPrivateUsage]
    _UNREADABLE_MSG,  # pyright: ignore[reportPrivateUsage]
    _executing_agent,  # pyright: ignore[reportPrivateUsage]
    _running_hold,  # pyright: ignore[reportPrivateUsage]
    load_channel_policy,
    require_channel_writable,
    turn_origin_place,
)
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools._session_gate import session_card_gap
from daimon.adapters.mcp.tools.discord._client import (
    _resolve_member,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.discord._visibility import (
    _check_create_thread_permission,  # pyright: ignore[reportPrivateUsage]
    _check_send_permission,  # pyright: ignore[reportPrivateUsage]
    _check_thread_view,  # pyright: ignore[reportPrivateUsage]
    _check_view_permission,  # pyright: ignore[reportPrivateUsage]
    _ensure_thread_parent_cached,  # pyright: ignore[reportPrivateUsage]
    is_public_thread,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.discord_rest import classify_discord_member_404
from daimon.core.errors import FailedForNow
from daimon.core.execution_grant import WorkflowExecution
from daimon.core.lead_intake import (
    LEGAL_KIND_RULE,
    HeldKind,
    IntakeBusy,
    IntakeConfig,
    IntakeRecord,
    IntakeResolution,
    LeadDraft,
    LeadSource,
    NamedHoldReceipt,
    SubmitResult,
    authorize_intake_actor,
    decision_words,
    submit_result,
)
from daimon.core.lead_intake_access import (
    WRITE_FACTS_UNKNOWN,
    LeadReadDenied,
    LeadReader,
    LeadReadTarget,
    NativeChannel,
    authorize_lead_read,
    authorize_lead_write,
    discovery_target,
    read_target,
)
from daimon.core.lead_intake_ports import HttpIntakePorts
from daimon.core.lead_intake_service import (
    FIXED_SENTENCES,
    REFUSED_OTHERWISE,
    IntakeAccess,
    IntakeService,
    SubmitRefused,
    VerifiedSource,
    access_refusal,
    failure_code,
    parse_draft,
    passing_failure,
    refusal_sentence,
    refusal_words,
    source_hint,
)
from daimon.core.lead_intake_workflow import (
    WORKFLOW_REFUSED,
    WorkflowStep,
    admit_workflow_step,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.membership import Membership
from daimon.core.permissions import home_of
from daimon.core.stores.accounts import account_exists
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.execution_grants import execution_is_active
from daimon.core.stores.lead_intake import IntakeStore, StepNotEnded
from daimon.core.stores.routines import get_routine
from daimon.core.stores.turn_origins import get_session_origin
from daimon.core.workflows import step_tools
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.tools.base import ToolResult
from fastmcp.tools.function_tool import FunctionTool
from pydantic import BaseModel, ConfigDict, Field, ValidationError, WithJsonSchema
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger()


def _refusal(check: Callable[[], None]) -> str | None:
    """A native permission check's refusal, or None when it passes."""
    try:
        check()
    except ToolError as exc:
        return str(exc)
    return None


class McpNativeLeadPermissions:
    """Native read and write facts for one member over the REST client, once per channel.

    Write facts are the Discord tools' own checks (`_visibility`), administrators included.
    """

    def __init__(self, client: discord.Client, member: discord.Member) -> None:
        self.client, self.member = client, member
        self._seen: dict[str, NativeChannel | None] = {}

    async def channel(self, channel_id: str) -> NativeChannel | None:
        if channel_id not in self._seen:
            self._seen[channel_id] = await self._fetch(channel_id)
        return self._seen[channel_id]

    async def _fetch(self, channel_id: str) -> NativeChannel | None:
        try:
            channel = await self.client.fetch_channel(int(channel_id))
            if isinstance(channel, discord.Thread):
                parent = await _ensure_thread_parent_cached(channel)
                permissions = channel.permissions_for(self.member)
                private = channel.type is discord.ChannelType.private_thread
                joined: bool | None = None  # asked of Discord once, when either check needs it

                async def in_thread(thread: discord.Thread = channel) -> bool:
                    nonlocal joined
                    if joined is None:
                        try:
                            await thread.fetch_member(self.member.id)
                            joined = True
                        except discord.HTTPException as exc:
                            if exc.status == 403 or (exc.status == 404 and exc.code == 10003):
                                raise
                            outcome = classify_discord_member_404(exc.status, {"code": exc.code})
                            if outcome != "not_member":
                                raise ToolFailedForNow("membership_unavailable") from exc
                            joined = False
                    return joined

                member_of = not private or permissions.manage_threads or await in_thread()
                # The Discord tools' thread view, with the membership asked above.
                try:
                    await _check_thread_view(
                        self.client, channel, self.member, str(self.member.id), in_thread=in_thread
                    )
                    thread_view = None
                except FailedForNow:
                    raise
                except ToolError as exc:
                    thread_view = str(exc)
                return NativeChannel(
                    id=str(channel.id),
                    guild_id=str(channel.guild.id),
                    parent_id=str(channel.parent_id),
                    category_id=str(parent.category_id) if parent.category_id else None,
                    is_text=False,
                    is_thread=True,
                    private_thread=private,
                    everyone_can_view=parent.permissions_for(
                        parent.guild.default_role
                    ).view_channel,
                    can_view=permissions.view_channel,
                    can_read_history=permissions.read_message_history,
                    in_thread_or_manages=member_of,
                    thread_view_refusal=thread_view,
                    view_refusal=_refusal(lambda: _check_view_permission(channel, self.member)),
                    send_refusal=_refusal(lambda: _check_send_permission(channel, self.member)),
                    create_thread_refusal=None,
                )
        except FailedForNow:
            raise
        except (discord.Forbidden, discord.NotFound, ToolError, ValueError):
            return None
        if not isinstance(channel, discord.abc.GuildChannel):
            return None
        permissions = channel.permissions_for(self.member)
        return NativeChannel(
            id=str(channel.id),
            guild_id=str(channel.guild.id),
            parent_id=None,
            category_id=str(channel.category_id) if channel.category_id else None,
            is_text=isinstance(channel, discord.TextChannel),
            is_thread=False,
            private_thread=False,
            everyone_can_view=channel.permissions_for(channel.guild.default_role).view_channel,
            can_view=permissions.view_channel,
            can_read_history=permissions.read_message_history,
            in_thread_or_manages=True,
            thread_view_refusal=None,
            view_refusal=_refusal(lambda: _check_view_permission(channel, self.member)),
            send_refusal=_refusal(lambda: _check_send_permission(channel, self.member)),
            create_thread_refusal=(
                _refusal(lambda: _check_create_thread_permission(channel, self.member))
                if isinstance(channel, discord.TextChannel | discord.ForumChannel)
                else WRITE_FACTS_UNKNOWN
            ),
        )


async def authorize_effect_destination(
    runtime: McpRuntime,
    auth: AuthIdentity,
    client: discord.Client,
    member: discord.Member,
    config: IntakeConfig,
    policy: TenantAccessPolicy,
    access: IntakeAccess,
    origin_ids: frozenset[str],
) -> None:
    """The core write rule (`authorize_lead_write`) with this member's Discord facts and the
    chat path's Daimon channel rules. Writes only: every read goes through
    `authorize_lead_read`."""

    async def may_post(channel_id: str, parent_id: str | None, category_id: str | None) -> None:
        await require_channel_writable(
            runtime,
            auth,
            channel_id=channel_id,
            parent_channel_id=parent_id,
            category_id=category_id,
            policy=policy,
        )

    try:
        await authorize_lead_write(
            access,
            config=config,
            policy=policy,
            origin_channel_ids=origin_ids,
            native=McpNativeLeadPermissions(client, member),
            may_post=may_post,
        )
    except PermissionError as exc:
        raise ToolError(str(exc)) from None


#: Write checks that failed for now, or only for this reply, rather than refusing the channel.
_PASSING = frozenset({_UNREADABLE_MSG, _AUDIENCE_UNREADABLE_MSG, _REACH_LATCH_MSG})


class DestinationRefused(ToolError, PermissionError):
    """A write to a lead's channel refused by a permission or a channel rule.

    A `ToolError` to the tool layer, and a `PermissionError` to the service, which tells it
    apart from a passing failure (`lead_intake_service._refuses_writing`).
    """


def destination_refusal(exc: ToolError) -> ToolError:
    """A destination write check's error as the service must read it: a refusal of the
    channel (`DestinationRefused`), or as it was when it only failed for now."""
    if isinstance(exc, FailedForNow) or str(exc) in _PASSING:
        return exc if isinstance(exc, FailedForNow) else ToolFailedForNow(str(exc))
    return DestinationRefused(str(exc))


type CheckRead = Callable[[LeadReadTarget], Awaitable[None]]


@dataclass(frozen=True)
class IntakeSession:
    """One tool call's service, and a factory for its batched read checks."""

    service: IntakeService
    reads: Callable[[], AbstractAsyncContextManager[CheckRead]]
    #: The configuration that admitted this call; a step's decision is stored under no other.
    config: IntakeConfig
    #: The calling workflow step, when a lead intake workflow's step calls.
    step: WorkflowStep | None = None
    ended: list[str] = field(default_factory=list[str])
    #: The decision's words, once its own transaction ended the step with them.
    completed: list[str] = field(default_factory=list[str])

    async def visible(self, records: list[IntakeRecord]) -> list[IntakeRecord]:
        """The records this reader may read; the rest are omitted, never summarized."""
        shown: list[IntakeRecord] = []
        async with self.reads() as check:
            for record in records:
                try:
                    await check(read_target(record))
                except FailedForNow:
                    raise
                except (LeadReadDenied, ToolError):
                    continue
                shown.append(record)
        return shown


#: A step's own mail that is decided already or gone: nothing to read, and deciding it
#: ends the step with the decision it has, or as failed.
DECIDED_ALREADY = (
    "That mail no longer waits for a decision. Call lead_intake_decide to end this step."
)
#: How a step whose mail can no longer be decided ends: fixed words, never the mail's.
CANNOT_DECIDE = "This mail can no longer be decided here."
#: How a step whose mail could not be read ends; the mail waits for the next run.
COULD_NOT_READ = "This mail could not be read now. The next run tries it again."
#: How a step ends when a rule refuses it (the owner may not read leads now, the sales
#: channel refuses writes): it would be refused on every try.
REFUSED_NOW = "This step may not act on lead mail now. Ask an admin to check lead intake access."
#: How a step ends when the mailbox refused Daimon's sign-in (revoked or expired).
MAILBOX_REFUSED = (
    "The shared mailbox refused Daimon's sign-in, so this mail could not be read. Ask an"
    " admin to connect the mailbox again."
)
#: How a research step ends, in fixed words: never a page's.
RESEARCH_STORED = "Research stored for the lead's thread."
NO_RESEARCH = "No research for this lead: it has nothing to look up, or it was already handled."
RESEARCH_FAILED = "Research could not be stored. The lead is delivered without it."
RESEARCH_BUSY = "The lead is busy right now. Call the tool again in a moment."
#: How a step ends on any other failure no retry in the step would meet.
NOT_DECIDED = (
    "This mail could not be decided. The next run tries it again; if this keeps happening,"
    " ask an admin."
)
NEEDS_MESSAGE_ID: Final = "Give the Gmail message id from lead_intake_resume in `message_id`."
READ_FIRST: Final = (
    "Read this mail with lead_intake_read_source first, and pass the `read` value it returns."
)
STORE_AGAIN: Final = (
    "The decision could not be stored just now. Call lead_intake_decide again in a moment."
)
ENDED: Final = " The step has ended."
MAIL_TOOL_REPLIES: Final[frozenset[str]] = (
    FIXED_SENTENCES
    | {
        DECIDED_ALREADY,
        NEEDS_MESSAGE_ID,
        READ_FIRST,
        STORE_AGAIN,
        "The mail tool arguments are invalid.",
        "The mail tool is not registered.",
    }
    | {
        why + ENDED
        for why in (CANNOT_DECIDE, COULD_NOT_READ, REFUSED_NOW, MAILBOX_REFUSED, NOT_DECIDED)
    }
)
#: Failure codes that mean the mail itself is gone or is not the mail listed: no retry helps.
_MAIL_GONE: Final = frozenset(
    {
        "provider_http_404",
        "provider_http_410",
        "message_mismatch",
        "mail_already_settled",
        "source_identity_mismatch",
        "unexpired_discovery_required",
    }
)
#: Read failures, as text, that pass with a moment's wait: the checks that failed for now.
_READ_PASSING: Final = _PASSING


#: How long a read receipt stays good: longer than any decide step runs.
_READ_TTL_S: Final = 3600


@asynccontextmanager
async def _in_words() -> AsyncIterator[None]:
    """Every lead intake tool's errors as the model reads them: one whose whole text is a
    refusal code (a `ToolError`, or a service's `PermissionError` or `ValueError`) becomes
    its words (`refusal_words`), and the code goes to the log for the operator. A step that
    could not end with its decision says why, as `_end_step` does. Any other error passes as
    it is."""
    try:
        yield
    except StepNotEnded as exc:
        raise ToolError(exc.said) from None
    except Exception as exc:
        words = refusal_words(str(exc))
        if words is None:
            raise
        log.info("lead_intake.refused", code=str(exc))
        raise ToolError(words) from None


def _read_receipt(runtime: McpRuntime, step: UUID, mail: str) -> str:
    """Proof that step `step` read `mail`: sealed by the server, so no step makes one."""
    assert runtime.fernet is not None, "lead intake needs the server's key"
    return runtime.fernet.encrypt(f"read:{step}:{mail}".encode()).decode()


def _read_it(runtime: McpRuntime, receipt: str, step: UUID, mail: str) -> bool:
    """Whether `receipt` is this step's, for this mail, and recent."""
    if runtime.fernet is None or not receipt:
        return False
    try:
        opened = runtime.fernet.decrypt(receipt.encode(), ttl=_READ_TTL_S)
    except InvalidToken:
        return False
    return hmac.compare_digest(opened, f"read:{step}:{mail}".encode())


#: Refusals of a decision's draft, which the step fixes and sends again. Any other refusal
#: is about the mail itself (gone from the mailbox, unreadable), and ends the step.
_DRAFT_REFUSALS: Final = frozenset(
    {
        "draft_invalid",
        "classification_unknown",
        "lead_dossier_required",
        "route_unknown",
        "held_kind_invalid",
    }
)


async def _step_mail(intake: IntakeSession, mail: str | None) -> str | None:
    """The message id of the mail a workflow step's item names, when `mail` is that mail;
    None once it is decided. Refused for any other mail."""
    if intake.step is None or not mail or intake.step.mail != mail:
        raise ToolError(WORKFLOW_REFUSED)
    return await intake.service.store.discovered_message(intake.config, mail)


def _ending(code: str, *, access: bool) -> str:
    return CANNOT_DECIDE if code in _MAIL_GONE else REFUSED_NOW if access else NOT_DECIDED


async def _end_step(
    runtime: McpRuntime,
    auth: AuthIdentity,
    step: UUID | WorkflowStep,
    *,
    decided: str | None = None,
    failed: str | None = None,
    named_hold: bool = False,
) -> None:
    """End a decide step in fixed words: complete with the decision, or fail."""
    try:
        async with runtime.session_factory.begin() as s:
            if isinstance(step, WorkflowStep):
                # A refusal from an old call must not fail the reattached attempt.
                await step.claim.check(s, lock=True)
                step = step.attempt_id
            g = await step_tools.grant(
                s, attempt_id=step, account_id=auth.account_id, tenant_id=auth.tenant_id,
                lock=True,
            )  # fmt: skip
            if named_hold:
                prior = await step_tools.recorded(
                    s, run_id=g.run.id, key=g.key, attempt_id=g.attempt.id
                )
                if prior is not None and prior.result == "complete":
                    return
            now = datetime.now(UTC)
            said = (
                await step_tools.fail(s, g, reason=failed, kind="missing_data", now=now)
                if failed is not None
                else await step_tools.complete(
                    s, g, output=None, summary=decided or "", route=None, reason=None, now=now
                )
            )
    except step_tools.StepRefused as exc:
        raise ToolError(str(exc)) from None
    if said != step_tools.DONE:
        raise ToolError(said)


async def _may_research(intake: IntakeSession, lead: UUID) -> bool:
    """Whether the calling step may research this lead: it exists, is live, and the step's
    run may read it, as any record's readers are checked."""
    try:
        record = await intake.service.store.get(lead)
    except ValueError:  # erased or gone
        return False
    return record.submission is not None and bool(await intake.visible([record]))


@dataclass(frozen=True)
class _Execution:
    """The live facts of the calling execution, re-read for every check."""

    policy: TenantAccessPolicy
    facts: Membership
    routine: bool
    active: bool
    origins: list[TurnOriginRow]
    origin_ids: frozenset[str]
    source_place: Place | None
    #: A lead intake workflow's admitted step, when a workflow step calls.
    step: WorkflowStep | None = None


@asynccontextmanager
async def service(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    resolve: bool = False,
    draft: LeadDraft | None = None,
    read_only: bool = False,
    own_mail: bool = False,
    step_id: UUID | None = None,
) -> AsyncIterator[IntakeSession]:
    """One tool call's intake service for this caller. `own_mail` marks the one tool a
    lead intake workflow's step may call (reading its own mail), and `step_id` is the step
    id its brief gives; any other tool refuses a workflow's step."""
    if (
        runtime.fernet is None
        or runtime.settings.discord is None
        or auth.platform != "discord"
        or not auth.platform_user_id
        or not auth.external_id
        or auth.is_operator
        or auth.agent_id is not None
    ):
        raise ToolError("lead_intake_requires_authenticated_discord_chat")

    ended: list[str] = []
    completed: list[str] = []

    async def holds(transaction: AsyncSession | None = None) -> None:
        """Keep the first admission for the entire call, including its decision."""
        if auth.workflow_run_id is None:
            return
        if step is None or auth.execution_id is None:
            raise PermissionError(WORKFLOW_REFUSED)
        # Recheck the live lane, workflow, owner and feature before the claim.
        await admit_workflow_step(
            runtime.session_factory,
            runtime.settings,
            config,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
            run_id=auth.workflow_run_id,
            execution_id=auth.execution_id,
            attempt_id=step.attempt_id,
        )
        await step.claim.require(runtime.session_factory, transaction)

    async def refused(transaction: AsyncSession, code: str) -> None:
        """Record a decision's final refusal before its transaction releases the attempt."""
        if step is None:
            raise PermissionError(WORKFLOW_REFUSED)
        grant = await step_tools.grant(
            transaction,
            attempt_id=step.attempt_id,
            account_id=auth.account_id,
            tenant_id=auth.tenant_id,
            lock=True,
        )
        await step_tools.fail(
            transaction,
            grant,
            reason=_ending(code, access=False),
            kind="missing_data",
            now=datetime.now(UTC),
        )
        ended.append(code)

    async def ends(transaction: AsyncSession, stored: IntakeRecord | NamedHoldReceipt) -> None:
        """End the step with its decision in the transaction that stores it, or store neither."""
        if step is None:
            raise PermissionError(WORKFLOW_REFUSED)
        words = decision_words(stored)
        try:
            await step.claim.check(transaction, lock=True)
            grant = await step_tools.grant(
                transaction,
                attempt_id=step.attempt_id,
                account_id=auth.account_id,
                tenant_id=auth.tenant_id,
                lock=True,
            )
            said = await step_tools.complete(
                transaction,
                grant,
                output=None,
                summary=words,
                route=None,
                reason=None,
                now=datetime.now(UTC),
            )
        except step_tools.StepRefused as exc:
            raise StepNotEnded(str(exc)) from None
        if said != step_tools.DONE:
            raise StepNotEnded(said)
        completed.append(words)

    store = IntakeStore(
        runtime.session_factory,
        runtime.fernet,
        auth.tenant_id,
        before_decision=holds if auth.workflow_run_id is not None else None,
        decision_refused=refused if auth.workflow_run_id is not None else None,
        after_decision=ends if auth.workflow_run_id is not None else None,
    )
    try:
        config, credentials = await store.configuration()
    except ValueError as exc:
        raise ToolError("lead_intake_not_configured") from exc
    if auth.external_id != config.guild_id or auth.chat_agent_id != config.agent_id:
        raise ToolError("lead_intake_agent_or_tenant_mismatch")
    token = runtime.settings.discord.bot_token.get_secret_value()
    user_id = auth.platform_user_id
    #: The workflow step each admission admitted; the first is the one this call acts as.
    admitted: list[WorkflowStep] = []

    async def execution(source_ref: LeadSource | None) -> _Execution:
        async with runtime.session_factory() as session:
            if not await account_exists(session, account_id=auth.account_id):
                raise ToolError("actor_account_revoked")
        policy = await load_channel_policy(runtime, auth)
        resolver = runtime.membership_resolver
        if resolver is None:
            raise ToolFailedForNow("membership_unavailable")
        facts = await resolver.resolve(auth.tenant_id, config.guild_id, user_id, require_fresh=True)
        if facts.is_member is None:
            raise ToolFailedForNow("membership_unavailable")
        active = False
        row = None
        step: WorkflowStep | None = None
        workflow = auth.workflow_run_id is not None
        routine = not workflow and (auth.routine_id is not None or auth.execution_id is not None)
        if workflow:
            # A workflow step only reads its own mail; every write and resolution is refused.
            if (
                not own_mail
                or not read_only
                or resolve
                or auth.execution_id is None
                or auth.routine_id
            ):
                raise ToolError(WORKFLOW_REFUSED)
            assert auth.workflow_run_id is not None
            try:
                step = await admit_workflow_step(
                    runtime.session_factory,
                    runtime.settings,
                    config,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    run_id=auth.workflow_run_id,
                    execution_id=auth.execution_id,
                    attempt_id=step_id,
                )
            except PermissionError as exc:
                raise ToolError(str(exc)) from None
            admitted.append(step)
            active = True
        if routine:
            async with runtime.session_factory() as session:
                row = (
                    await get_routine(session, auth.routine_id, tenant_id=auth.tenant_id)
                    if auth.routine_id
                    else None
                )
                active = (
                    auth.routine_id is not None
                    and auth.execution_id is not None
                    and await execution_is_active(
                        session, auth.tenant_id, auth.routine_id, auth.execution_id
                    )
                )
            if (
                not active
                or row is None
                or not row.enabled
                or row.created_by_user_id != auth.platform_user_id
                or config.routine_id != auth.routine_id
                or resolve
                or (source_ref is not None and source_ref.kind != "gmail")
            ):
                raise ToolError("routine_not_authorized")
        if not auth.chat_session_id and step is None:
            raise ToolError("execution_session_grant_required")
        origins: list[TurnOriginRow] = []
        if not routine and step is None and auth.chat_session_id:
            async with runtime.session_factory() as session:
                origin = await get_session_origin(
                    session,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    platform="discord",
                    chat_session_id=auth.chat_session_id,
                    now=datetime.now(UTC),
                )
            if (
                origin is None
                or not origin.attended
                or derive_agent_uuid(
                    tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id
                )
                != auth.chat_agent_id
            ):
                raise ToolError("attended_execution_origin_required")
            origins = [origin]
            if (
                resolve
                and await session_card_gap(runtime, auth, origin, tool_name="lead_intake_resolve")
                is not None
            ):
                raise ToolError("human_resolution_approval_required")
        origin_ids = {value for o in origins for value in (o.parent_channel_id, o.thread_id)}
        source_place = None
        if routine and row is not None:
            origin_ids.update(
                value for value in (row.source_channel_id, row.source_thread_id) if value
            )
            source_place = Place.from_origin(
                parent_channel_id=row.source_channel_id, thread_id=row.source_thread_id
            )
            # Sealed sources cannot be exported to a CRM by a scheduled agent.
            if home_of(
                policy, row.source_thread_id or row.source_channel_id, row.source_channel_id
            ):
                raise ToolError("isolated_source_export_denied")
        if step is not None and step.home_channel_id:
            # A home may be a thread: its parent's rules apply too, as for a routine's source.
            home, parent = step.home_channel_id, step.home_channel_id
            try:
                async with rest_client(token) as client:
                    place = await client.fetch_channel(int(home))
            except (discord.NotFound, discord.Forbidden, ValueError):
                # A home Daimon cannot see is no place to export from.
                raise ToolError(WORKFLOW_REFUSED) from None
            if isinstance(place, discord.Thread):
                parent = str(place.parent_id)
            origin_ids.update((home, parent))
            source_place = Place.from_origin(
                parent_channel_id=parent, thread_id=home if home != parent else None
            )
            # A workflow homed in a sealed room exports nothing either.
            if home_of(policy, home, parent):
                raise ToolError("isolated_source_export_denied")
        if any(home_of(policy, o.parent_channel_id, o.thread_id) for o in origins):
            raise ToolError("isolated_source_export_denied")
        return _Execution(
            policy=policy,
            facts=facts,
            routine=routine,
            active=active,
            origins=origins,
            origin_ids=frozenset(origin_ids),
            source_place=source_place,
            step=step,
        )

    async def reauthorize(access: IntakeAccess) -> None:
        source_ref = access.source
        live = await execution(source_ref)
        try:
            authorize_intake_actor(
                config,
                live.policy,
                user_id=user_id,
                facts=live.facts,
                agent_id=auth.chat_agent_id,
                routine_id=auth.routine_id if live.routine else None,
                execution_active=live.active if live.routine or live.step else False,
                resolve=resolve,
                workflow_id=config.workflow_id if live.step else None,
            )
        except PermissionError as exc:
            raise ToolError(str(exc)) from None
        if not access.write:
            # Reads authorize each record or discovery through `reads`.
            return
        # Re-read destination membership and thread visibility, and check platform
        # and Daimon write rules before every recovery and each write.
        async with rest_client(token) as client:
            _, member = await _resolve_member(client, config.guild_id, user_id)
            try:
                await authorize_effect_destination(
                    runtime, auth, client, member, config, live.policy, access, live.origin_ids
                )
            except ToolError as exc:
                raise destination_refusal(exc) from None
            if source_ref is not None and source_ref.kind == "manual":
                source = await client.fetch_channel(int(source_ref.channel_id or "0"))
                if (
                    not isinstance(source, discord.TextChannel | discord.Thread)
                    or str(source.guild.id) != config.guild_id
                ):
                    raise ToolError("manual_source_channel_required")
                parent_id = None
                if isinstance(source, discord.Thread):
                    await _ensure_thread_parent_cached(source)
                    await _check_thread_view(client, source, member, user_id)
                    parent_id = str(source.parent_id)
                _check_view_permission(source, member)
                decision = authorize(
                    live.policy,
                    subject=Subject(),
                    action=Action.READ_CHANNEL,
                    place=Place(
                        channel_id=str(source.id),
                        parent_channel_id=parent_id,
                        public_thread=is_public_thread(source),
                    ),
                    origin_channel_ids=frozenset(
                        value
                        for origin in live.origins
                        for value in (origin.parent_channel_id, origin.thread_id)
                    ),
                )
                if not decision or home_of(live.policy, str(source.id), parent_id):
                    raise ToolError("source_export_denied")

    @asynccontextmanager
    async def reads() -> AsyncIterator[CheckRead]:
        """One live reader (executing agent and hold) for a batch of reads."""
        live = await execution(None)
        agent = await _executing_agent(runtime, auth, live.policy)
        hold = await _running_hold(runtime, auth, live.policy, agent)
        origin = hold or (turn_origin_place(live.origins[0]) if live.origins else live.source_place)
        reader = LeadReader(
            tenant_id=auth.tenant_id,
            platform_user_id=user_id,
            facts=live.facts,
            policy=live.policy,
            config=config,
            agent_id=auth.chat_agent_id,
            agent=agent,
            origin=origin,
            origin_channel_ids=live.origin_ids,
            routine_id=auth.routine_id if live.routine else None,
            execution_active=live.active if live.routine or live.step else False,
            resolve=resolve,
            workflow_id=config.workflow_id if live.step else None,
        )
        async with rest_client(token) as client:
            _, member = await _resolve_member(client, config.guild_id, user_id)
            native = McpNativeLeadPermissions(client, member)

            async def check(target: LeadReadTarget) -> None:
                await authorize_lead_read(target, reader, native)

            yield check

    async def authorize_read(target: LeadReadTarget) -> None:
        async with reads() as check:
            try:
                await check(target)
            except LeadReadDenied as exc:
                raise ToolError(str(exc)) from None

    # Admission first. A submit writes to the sales channel; any other write (a resume, a
    # resolution) is checked against the record's own channel once it is loaded.
    await reauthorize(
        IntakeAccess(
            source=draft.source if draft else None, write=draft is not None and not read_only
        )
    )
    # The step the admission above admitted, when a workflow's step calls.
    step = admitted[0] if admitted else None

    async with httpx.AsyncClient(timeout=30, follow_redirects=False) as client:
        refresh = None
        if credentials.get("gmail_refresh_token"):
            refresh = {
                "refresh_token": credentials["gmail_refresh_token"],
                "client_id": credentials["gmail_client_id"],
                "client_secret": credentials["gmail_client_secret"],
            }
        ports = HttpIntakePorts(
            client,
            gmail_token=credentials.get("gmail_access_token", ""),
            hubspot_token=credentials["hubspot_access_token"],
            discord_token=token,
            gmail_refresh_credentials=refresh,
            gmail_holds=holds,
        )
        provenance = _provenance(auth)
        yield IntakeSession(
            IntakeService(
                store, ports, reauthorize, authorize_read=authorize_read, provenance=provenance
            ),
            reads,
            config,
            step,
            ended=ended,
            completed=completed,
        )


async def _sales_write_unless_routed(intake: IntakeSession, intake_id: UUID | None) -> None:
    """The sales channel's write check, except for a routed enquiry: its own channel's is
    checked when it is loaded, so a person of that team can act on it."""
    if intake_id is not None:
        try:
            record = await intake.service.store.get(intake_id)
        except ValueError:
            record = None
        if record is not None and record.route is not None:
            return
    await intake.service.reauthorize(IntakeAccess())


def _provenance(auth: AuthIdentity) -> tuple[UUID, UUID] | None:
    """The run a call belongs to: a routine's fire, or a workflow run's step."""
    if auth.execution_id is None:
        return None
    if auth.routine_id is not None:
        return auth.routine_id, auth.execution_id
    if auth.workflow_run_id is not None:
        return WorkflowExecution(auth.workflow_run_id, auth.execution_id)
    return None


#: Refusals of a caller that is not lead intake's agent in its server: not intake failures.
#: A refusal of the intake agent's own call (a revoked account, no attended origin) is.
_OUTSIDE_INTAKE = frozenset(
    {
        "lead_intake_requires_authenticated_discord_chat",
        "lead_intake_not_configured",
        "lead_intake_agent_or_tenant_mismatch",
    }
)


async def _record_refusal(runtime: McpRuntime, auth: AuthIdentity, raw: object, code: str) -> bool:
    """Record a submit refused before its service existed; whether a row was written."""
    if runtime.fernet is None or code in _OUTSIDE_INTAKE:
        return False
    store = IntakeStore(runtime.session_factory, runtime.fernet, auth.tenant_id)
    try:
        config, _ = await store.configuration()
    except ValueError:  # lead intake is not configured
        return False
    await store.record_failure(source_hint(raw, config.gmail_mailbox), code, _provenance(auth))
    return True


async def _submit(runtime: McpRuntime, auth: AuthIdentity, draft: Any) -> SubmitResult:  # noqa: ANN401 - the draft as the model sent it
    """`lead_intake_submit`'s work: a refusal is recorded and said in the service's words."""
    parsed: LeadDraft | None = None
    malformed: SubmitRefused | None = None
    try:
        parsed = parse_draft(draft)
    except SubmitRefused as exc:
        malformed = exc
    started = False
    try:
        async with service(runtime, auth, draft=parsed) as intake:
            started = True
            store = intake.service.store
            config, _ = await store.configuration()
            if parsed is None:
                assert malformed is not None
                hint = source_hint(draft, config.gmail_mailbox)
                await store.record_failure(hint, malformed.code, intake.service.provenance)
                log.warning("lead_intake.submit_refused", code=malformed.code)
                raise malformed
            record = await intake.service.submit(parsed, auth.platform_user_id)
    except SubmitRefused as exc:  # recorded already
        raise ToolError(exc.sentence) from None
    except Exception as exc:
        if started:
            # The record may be stored: only its delivery or readback failed.
            raise
        # Refused before the service existed: keep the refusal too.
        code = failure_code(exc)
        recorded = await _record_refusal(runtime, auth, draft, code)
        log.warning("lead_intake.submit_refused", code=code, recorded=recorded)
        message = str(exc) if isinstance(exc, ToolError) else code
        raise ToolError(refusal_sentence(message, recorded=recorded)) from None
    return submit_result(record, parsed, capture=config.mode == "capture")


def _inline_refs(node: object, defs: dict[str, object]) -> object:
    """`node` with every local `$ref` replaced by its definition."""
    if isinstance(node, dict):
        items = cast("dict[str, object]", node)
        ref = items.get("$ref")
        if isinstance(ref, str) and ref.startswith("#/$defs/"):
            return _inline_refs(defs[ref.removeprefix("#/$defs/")], defs)
        return {key: _inline_refs(value, defs) for key, value in items.items() if key != "$defs"}
    if isinstance(node, list):
        return [_inline_refs(value, defs) for value in cast("list[object]", node)]
    return node


def _draft_schema() -> dict[str, object]:
    schema = LeadDraft.model_json_schema()
    inlined = _inline_refs(schema, dict(schema.get("$defs", {})))
    assert isinstance(inlined, dict)
    # FastMCP 4 keeps this title where FastMCP 3 dropped it; the model never saw it.
    inlined.pop("title", None)  # pyright: ignore[reportUnknownMemberType]
    return inlined  # pyright: ignore[reportUnknownVariableType]


#: The draft as the model sees it; any value is taken, so a wrong form is answered and
#: recorded by the service instead of being refused before it runs.
RawDraft = Annotated[Any, WithJsonSchema(_draft_schema())]

#: The draft's fields that name its mail: a workflow's step names it instead.
_MAIL_FIELDS: Final = ("source", "message_id")


def _step_draft_schema() -> dict[str, object]:
    schema = _draft_schema()
    properties = cast("dict[str, object]", schema["properties"])
    return schema | {
        "description": (
            "The decision on the step's mail; the service checks its quotes.\n\n"
            "A mail that is not a lead needs only the classification and a short reason. A lead"
            " adds its description, dossier and quoted evidence. The service names the thread"
            " from the mail. The step names the mail, so a `source` or `message_id` is dropped."
            " Any other unknown field is ignored and reported in the result."
            "\n\n" + LEGAL_KIND_RULE
        ),
        "properties": {
            **{k: v for k, v in properties.items() if k not in _MAIL_FIELDS},
            "held_kind": {
                "type": "string",
                "enum": [kind.value for kind in HeldKind],
                "description": "The kind of a needs_person hold, as the draft's description says.",
            },
        },
    }


#: The draft a workflow's step decides, as the model sees it: it names no mail.
StepDraft = Annotated[Any, WithJsonSchema(_step_draft_schema())]
StepKey = Annotated[Any, WithJsonSchema({"type": "string", "format": "uuid"})]
MailKey = Annotated[Any, WithJsonSchema({"type": "string"})]
OptionalStepKey = Annotated[
    Any, WithJsonSchema({"anyOf": [{"type": "string", "format": "uuid"}, {"type": "null"}]})
]
OptionalMailKey = Annotated[Any, WithJsonSchema({"anyOf": [{"type": "string"}, {"type": "null"}]})]


class _ReadSourceArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    message_id: str = ""
    step: UUID | None = None
    mail: str | None = None


class _DecideArgs(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    step: UUID
    mail: str
    draft: Any
    read: str = ""


def _mail_args[T: BaseModel](model: type[T], raw: dict[str, object]) -> T:
    try:
        parsed = model.model_validate(raw)
    except ValidationError:
        parsed = None
    if parsed is None:
        raise ToolError("The mail tool arguments are invalid.")
    return parsed


class _GuardedMailTool(FunctionTool):
    """Validate the raw argument object once, before FastMCP's callable adapter sees it.

    The published schema still comes from the original function. The adapter only
    receives the guarded model's known fields, so its errors cannot quote an
    unexpected key, a missing-field input object, or a malformed raw value.
    """

    async def run(self, arguments: dict[str, Any]) -> ToolResult:
        model = {
            "lead_intake_read_source": _ReadSourceArgs,
            "lead_intake_decide": _DecideArgs,
        }.get(self.name)
        if model is None:
            raise ToolError("The mail tool is not registered.")
        checked = _mail_args(model, arguments)
        return await super().run(checked.model_dump(mode="python"))


def _step_draft(raw: object) -> object:
    """A step's draft without the fields that name a mail, whatever their form: the step sets
    them from its own mail, so a caller's are dropped rather than refused."""
    try:
        draft = json.loads(raw) if isinstance(raw, str) else raw
    except ValueError:
        return raw  # parse_draft refuses it
    if not isinstance(draft, dict):
        return raw
    return {k: v for k, v in cast("dict[str, object]", draft).items() if k not in _MAIL_FIELDS}


def register_lead_intake_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord"})
    async def lead_intake_submit(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, draft: RawDraft
    ) -> SubmitResult:
        """Record the decision on one mail from lead_intake_resume; the service does the rest.

        Every mail gets one submit. A mail that is not a lead needs only `message_id`,
        classification `other` and a short `reason`. Use `needs_person` for a mail a person
        must see, such as an account or security notice: the service never archives it. A
        consulting or project lead adds `opportunity_description`, `thread_content` (the
        dossier) and the quoted evidence. The service names the thread from the mail, posts
        it, archives the mail after the dossier and creates CRM records. Submitting the same
        mail again returns its first record. The result names any field it ignored. Only
        people who can read the sales channel configured now, and the lead's thread, can
        read the record later.
        """
        auth = await _auth(ctx)
        async with _in_words():
            return await _submit(runtime, auth, draft)

    @mcp.tool(tags={"discord"})
    async def lead_intake_resume(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, intake_id: UUID | None = None
    ) -> dict[str, object]:
        """Recover lead effects and mailbox coverage without blindly retrying uncertain creates.

        Without an ID, resumes up to 25 pending records, retries marking read and
        archiving mail that is not a lead, and scans archived mail from the operator
        checkpoint. Inspect scan errors and remaining work. Records the caller may not
        read are omitted from the result.
        """
        async with _in_words(), service(runtime, await _auth(ctx)) as intake:
            # A sales lead's resume needs the sales channel's write, as the batch does.
            await _sales_write_unless_routed(intake, intake_id)
            if intake_id:
                record = await intake.service.resume(intake_id)
                return {"intake": record.model_dump(mode="json")}
            batch = await intake.service.resume_batch(intake.reads, skip=(ToolError,))
            return {
                "intakes": [r.model_dump(mode="json") for r in await intake.visible(batch.results)],
                "has_more_pending": batch.has_more_pending,
                "has_more_archives": batch.has_more_archives,
                "mailbox_scan": await intake.service.scan(),
            }

    async def lead_intake_read_source(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        message_id: MailKey = "",
        step: OptionalStepKey = None,
        mail: OptionalMailKey = None,
    ) -> VerifiedSource:
        """Read original Gmail text and attachment names and kinds for a discovered message.

        In a routine, run resume to discover mail, read each source here, then
        classify and submit its message id. A workflow's step reads only the mail it
        decides: give `step`, the step id its brief names, and `mail`, the mail its item
        names, then decide it with lead_intake_decide.
        Attachment content is never read. The result names the sender and subject.
        Uses the configured tenant mailbox;
        credentials never enter the result. Does not post, archive or change CRM.
        Readers are those of the sales channel configured now.
        """
        checked = _mail_args(
            _ReadSourceArgs, {"message_id": message_id, "step": step, "mail": mail}
        )
        message_id, step, mail = checked.message_id, checked.step, checked.mail
        auth = await _auth(ctx)
        async with (
            _in_words(),
            service(runtime, auth, read_only=True, own_mail=True, step_id=step) as intake,
        ):
            if auth.workflow_run_id is not None:
                # A workflow's step reads only the mail its item names, by its digest.
                own = await _step_mail(intake, mail)
                if own is None:
                    raise ToolError(DECIDED_ALREADY)
                assert step is not None and mail and intake.step is not None
                try:
                    found = await intake.service.read_source(own)
                except FailedForNow:
                    raise
                except ToolError as refused:
                    # No mail was read, so the step ends; only a rule's refusal asks for an
                    # admin. A check that failed for now leaves the step open, above.
                    passing = passing_failure(refused) or str(refused) in _READ_PASSING
                    why = COULD_NOT_READ if passing else REFUSED_NOW
                    await _end_step(runtime, auth, intake.step, failed=why)
                    raise ToolError(why + ENDED) from None
                except Exception as exc:
                    # The step ends here: with no mail read, no decision may be made.
                    code = failure_code(exc)
                    log.info("lead_intake.step_read_failed", code=code)
                    access = access_refusal(exc)
                    why = (
                        CANNOT_DECIDE
                        if code in _MAIL_GONE
                        else COULD_NOT_READ
                        if passing_failure(exc)
                        # The one provider this read calls is the mailbox: it refused the grant.
                        else MAILBOX_REFUSED
                        if access and code.startswith("provider_http_")
                        else REFUSED_NOW
                        if access
                        else NOT_DECIDED
                    )
                    await _end_step(runtime, auth, intake.step, failed=why)
                    raise ToolError(why + ENDED) from None
                # A raw response can arrive after this call lost its claim.
                await intake.step.claim.require(runtime.session_factory)
                return found.model_copy(update={"read": _read_receipt(runtime, step, mail)})
            if not message_id:
                raise ToolError(NEEDS_MESSAGE_ID)
            return await intake.service.read_source(message_id)

    mcp.add_tool(_GuardedMailTool.from_function(lead_intake_read_source, tags={"discord"}))

    async def lead_intake_decide(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, step: StepKey, mail: MailKey, draft: StepDraft, read: MailKey = ""
    ) -> SubmitResult | NamedHoldReceipt:
        """Decide the one mail a lead intake workflow's step is for, and finish the step.

        Only in such a step: give `step`, the step id its brief names, `mail`, the mail its
        item names, `read`, the value lead_intake_read_source returned for it, and the
        draft. The lead-intake skill, written out in the step's brief, says what counts as
        a lead and what a lead's draft holds; any other mail needs only its classification
        and a short reason. The decision is stored with no effect yet, and the workflow
        delivers it. A legal hold with named recipients gives them a private mailbox link.
        Daimon keeps no intake record or mail text for that hold. This ends the step, even
        when the mail was decided already or can no longer be decided.
        """
        checked = _mail_args(
            _DecideArgs, {"step": step, "mail": mail, "draft": draft, "read": read}
        )
        step, mail, draft, read = checked.step, checked.mail, checked.draft, checked.read
        auth = await _auth(ctx)
        try:
            fields = _step_draft(draft)
            held_kind: object | None = None
            if isinstance(fields, dict):
                fields = dict(cast("dict[str, object]", fields))
                held_kind = fields.pop("held_kind", None)
            parsed = parse_draft(fields)
        except SubmitRefused as exc:
            raise ToolError(refusal_words(exc.code) or REFUSED_OTHERWISE) from None
        async with (
            _in_words(),
            service(runtime, auth, read_only=True, own_mail=True, step_id=step) as intake,
        ):
            if intake.step is None:
                raise ToolError(WORKFLOW_REFUSED)
            message_id = await _step_mail(intake, mail)
            config = intake.config
            decided = parsed.model_copy(update={"message_id": message_id})
            if message_id is None:
                # Decided already, by an attempt of this step that did not finish or by an
                # earlier run: that decision stands, and ends this step. Its readers are
                # checked as any record's; a mail gone, or one this caller may not read,
                # ends the step as failed, in fixed words.
                record = await intake.service.store.decided(mail)
                if isinstance(record, NamedHoldReceipt):
                    try:
                        async with intake.reads() as check:
                            await check(discovery_target(config, auth.tenant_id))
                    except FailedForNow:
                        raise
                    except (LeadReadDenied, ToolError):
                        record = None
                if record is None or (
                    isinstance(record, IntakeRecord) and not await intake.visible([record])
                ):
                    await _end_step(runtime, auth, intake.step, failed=CANNOT_DECIDE)
                    raise ToolError(CANNOT_DECIDE + ENDED)
            else:
                if not _read_it(runtime, read, step, mail):
                    raise ToolError(READ_FIRST)
                try:
                    record = await intake.service.decide_in_step(
                        decided, auth.platform_user_id, held_kind, config
                    )
                except SubmitRefused as exc:
                    if exc.code in _DRAFT_REFUSALS:
                        raise ToolError(exc.sentence) from None
                    if exc.code not in _MAIL_GONE and exc.passing:
                        raise ToolError(STORE_AGAIN) from None
                    # The mail is gone, a rule refuses, or it fails the same way each try.
                    why = (
                        CANNOT_DECIDE
                        if exc.code in _MAIL_GONE
                        else REFUSED_NOW
                        if exc.access
                        else NOT_DECIDED
                    )
                    if not intake.ended:
                        await _end_step(runtime, auth, intake.step, failed=why)
                    raise ToolError(why + ENDED) from None
            if not intake.completed:
                # Another call stored this decision, so this one still ends its step. An admitted
                # attempt can replay its successful named decision without another event.
                named_hold = isinstance(record, NamedHoldReceipt)
                await _end_step(
                    runtime,
                    auth,
                    intake.step,
                    decided=decision_words(record),
                    named_hold=named_hold,
                )
            if isinstance(record, NamedHoldReceipt):
                return record
            return submit_result(record, decided, capture=config.mode == "capture")

    mcp.add_tool(_GuardedMailTool.from_function(lead_intake_decide, tags={"discord"}))

    @mcp.tool(tags={"discord"})
    async def lead_intake_research_subject(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, step: UUID, lead: UUID
    ) -> dict[str, str]:
        """The domain name of the company behind the lead a lead intake workflow's research
        step is for: all it is given, never the mail or any name in it.

        Only in such a step: give `step`, the step id its brief names, and `lead`, the lead
        its item names. Look that company up online, then call lead_intake_set_research.
        Once per lead: a lead already researched, or already delivered, ends the step.
        """
        auth = await _auth(ctx)
        async with (
            _in_words(),
            service(runtime, auth, read_only=True, own_mail=True, step_id=step) as intake,
        ):
            if intake.step is None or intake.step.lead is None or intake.step.lead != lead:
                raise ToolError(WORKFLOW_REFUSED)
            if not await _may_research(intake, lead):
                await _end_step(runtime, auth, step, decided=NO_RESEARCH)
                raise ToolError(f"{NO_RESEARCH} The step has ended.")
            try:
                domain = await intake.service.research_subject(lead)
            except IntakeBusy:
                raise ToolError(RESEARCH_BUSY) from None
            except ValueError:  # erased or expired since: nothing to research
                await _end_step(runtime, auth, step, decided=NO_RESEARCH)
                raise ToolError(f"{NO_RESEARCH} The step has ended.") from None
            except Exception as exc:
                log.info("lead_intake.research_failed", code=failure_code(exc))
                await _end_step(runtime, auth, step, failed=RESEARCH_FAILED)
                raise ToolError(f"{RESEARCH_FAILED} The step has ended.") from None
            if domain is None:
                await _end_step(runtime, auth, step, decided=NO_RESEARCH)
                raise ToolError(f"{NO_RESEARCH} The step has ended.")
            return {"domain": domain}

    @mcp.tool(tags={"discord"})
    async def lead_intake_set_research(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        step: UUID,
        lead: UUID,
        lines: Annotated[list[Annotated[str, Field(max_length=400)]], Field(max_length=5)],
    ) -> str:
        """Store at most five short lines on what the lead's company does, and end the
        research step. Daimon adds them to the lead's thread when it delivers the lead.

        Only in a lead intake workflow's research step, after lead_intake_research_subject:
        give `step`, `lead` and `lines`. Links, mentions and formatting are removed.
        """
        auth = await _auth(ctx)
        async with (
            _in_words(),
            service(runtime, auth, read_only=True, own_mail=True, step_id=step) as intake,
        ):
            if intake.step is None or intake.step.lead is None or intake.step.lead != lead:
                raise ToolError(WORKFLOW_REFUSED)
            if not await _may_research(intake, lead):
                await _end_step(runtime, auth, step, decided=NO_RESEARCH)
                raise ToolError(f"{NO_RESEARCH} The step has ended.")
            try:
                stored = await intake.service.set_research(lead, lines)
            except IntakeBusy:
                raise ToolError(RESEARCH_BUSY) from None
            except ValueError:  # erased or expired since: nothing to research
                await _end_step(runtime, auth, step, decided=NO_RESEARCH)
                raise ToolError(f"{NO_RESEARCH} The step has ended.") from None
            except Exception as exc:
                log.info("lead_intake.research_failed", code=failure_code(exc))
                await _end_step(runtime, auth, step, failed=RESEARCH_FAILED)
                raise ToolError(f"{RESEARCH_FAILED} The step has ended.") from None
            words = RESEARCH_STORED if stored else NO_RESEARCH
            await _end_step(runtime, auth, step, decided=words)
            return f"{words} The step has ended."

    @mcp.tool(tags={"discord"})
    async def lead_intake_resolve(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, intake_id: UUID, resolution: IntakeResolution
    ) -> IntakeRecord:
        """Apply evidence-backed human CRM selections as a sales resolver or core-role member.

        Show exact records and proposed writes before approval. Routines never
        resolve. Completed identities are immutable; uncertain creates must be
        recovered before selecting replacements. Server admin alone is no grant.
        The resolver must also be able to read the lead.
        """
        auth = await _auth(ctx)
        async with _in_words(), service(runtime, auth, resolve=True) as intake:
            await _sales_write_unless_routed(intake, intake_id)
            return await intake.service.resolve(intake_id, resolution, auth.platform_user_id or "")

    @mcp.tool(tags={"discord"})
    async def lead_intake_get(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, intake_id: UUID
    ) -> IntakeRecord:
        """Read one authorized tenant lead, its review state and durable effect progress.

        Readers are fixed when the lead is captured: those who can read the sales
        channel it was captured for, and its dossier thread.
        """
        async with _in_words(), service(runtime, await _auth(ctx), read_only=True) as intake:
            return await intake.service.get(intake_id)

    @mcp.tool(tags={"discord"})
    async def lead_intake_list(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        after_id: UUID | None = None,
    ) -> list[IntakeRecord]:
        """Read up to 100 tenant leads the caller may read, oldest first.

        Leads the caller may not read are omitted; pass the last listed ID as
        after_id for the next page.
        """
        async with (
            _in_words(),
            service(runtime, await _auth(ctx), read_only=True) as intake,
            intake.reads() as check,
        ):
            return await intake.service.store.list(after_id=after_id, authorize_read=check)

    @mcp.tool(tags={"discord"})
    async def lead_intake_health(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
    ) -> dict[str, object]:
        """Read tenant lead counts, oldest pending age, mailbox coverage and failed submits.

        Shows the oldest mail not yet decided, the failed submits of the last day and the
        reason of the last one. Readers are those of the sales channel configured now.
        """
        auth = await _auth(ctx)
        async with _in_words(), service(runtime, auth, read_only=True) as intake:
            store = intake.service.store
            config, _ = await store.configuration()
            await intake.service.authorize_read(discovery_target(config, auth.tenant_id))
            state = await store.mailbox(config)
            return {
                **await store.health(),
                "mailbox": state.model_dump(mode="json", exclude={"apply_after"}),
            }
