"""Agent chat with an agent on another provider than Claude: the conversations an agent key,
the hub or the CLI hold, kept by Daimon (`stores.agent_chat_conversations`).

A Managed Agents conversation lives in its session; any other provider's runs as unattended
turns of the chat path (admit, `bind_session`, `run_prepared_turn`) in the conversation's
own scope, one at a time, in a task of the process that started them. That runner keeps the
row current: status, the turn's cost before markup, a heartbeat, and a stop asked from any
process. A message sent while a turn runs is offered to it (`daimon.core.turn.steering`); one
it does not take is queued and runs next. A runner whose process stopped is claimed by the
next reader or the scheduler's pass (`reattach_stale`): a self-hosted turn is re-attached
under its own key, as the harness keeps running it; any other provider's fails with
`RESTARTED` and the message queued behind it runs. The charts a turn leaves in its
session's outputs are kept with the conversation, as a chat surface's reply keeps its files,
until the next turn replaces them. A report bundle uploaded for the agent
(`stores.agent_chat_conversations.put_bundle`) rides with the turns of a conversation started
with it, as a file in the agent's workspace, until one ends without error.
"""

from __future__ import annotations

import asyncio
import contextvars
import uuid
from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import PurePosixPath
from typing import Literal, cast, get_args

import structlog
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.authz import Surface
from daimon.core.errors import TurnError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import MAResolverMissError
from daimon.core.media.files import WorkspaceFile, kept
from daimon.core.output_delivery import (
    CHART_MAX_BYTES,
    CHART_SUFFIXES,
    DeliverableFile,
    sweep_outputs,
)
from daimon.core.output_runtime import OutputRuntime
from daimon.core.provider_turn_cost import LATE_TURN_COSTS
from daimon.core.session_seal import format_seal_ids
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores import file_uploads, mux_state
from daimon.core.stores.agent_chat_conversations import AgentChatConversationRow, Sender
from daimon.core.stores.domain import FileUploadRow, Role
from daimon.core.thread_release import release_ended
from daimon.core.turn import steering
from daimon.core.turn.admission import Admission, admit
from daimon.core.turn.ceiling import turn_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import SHELL_UNATTENDED, AdmissionDenied
from daimon.core.turn.isolated_chat import isolated_chat
from daimon.core.turn.lifecycle import TurnLifecycle
from daimon.core.turn.notices import (
    RefusalNouns,
    admission_refusal_text,
    ai_service_copy,
)
from daimon.core.turn.posture import ExemptReason
from daimon.core.turn.prepare import bind_session
from daimon.core.turn.run import run_prepared_turn
from daimon.core.turn.state import TurnState
from daimon.core.turn.unattended import is_provider_turn, require_explicit_execution
from daimon.core.turn_hold import RequesterOrg
from mux.contracts.events import Event
from mux.profiles import get_profile

log = structlog.get_logger(__name__)

HANDLE_PREFIX = "chat_"
BUNDLE_EXPIRED = "The report bundle expired. Upload it again and start a new conversation."
RESTARTED = "The service restarted during this reply. Use continue_turn to go on."
AGENT_CHANGED = "This agent changed since this conversation started. Start a new one."
FAILED = "Something went wrong. Send your message again."
CANT_ANSWER_HERE = (
    "This agent's model can't answer here. Ask the agent in your team's chat instead."
)
HEARTBEAT_S = 10.0
STALE_AFTER = timedelta(seconds=60)
_SCOPE = conversations.SCOPE_PREFIX
_CENTS = Decimal("0.000001")

type Refusal = Literal["not_found", "archived", "agent_changed"]


class ConversationRefused(Exception):
    """The conversation cannot take this message: unknown to the caller, archived, or its
    agent changed since it started."""

    def __init__(self, reason: Refusal) -> None:
        super().__init__(reason)
        self.reason: Refusal = reason


def handle_of(conversation_id: uuid.UUID) -> str:
    return HANDLE_PREFIX + conversation_id.hex


def conversation_of(handle: str) -> uuid.UUID | None:
    """The conversation a `chat_` handle names; None for any other handle."""
    if not handle.startswith(HANDLE_PREFIX):
        return None
    try:
        return uuid.UUID(hex=handle.removeprefix(HANDLE_PREFIX))
    except ValueError:
        return None


def agent_chat_scope(conversation_id: uuid.UUID) -> str:
    """The one thread a conversation's turns bind."""
    return f"{_SCOPE}{conversation_id}"


def conversation_of_scope(thread_id: str) -> uuid.UUID | None:
    """The conversation whose turns bind `thread_id`; None for any other thread."""
    if not thread_id.startswith(_SCOPE):
        return None
    try:
        return uuid.UUID(thread_id.removeprefix(_SCOPE))
    except ValueError:
        return None


@dataclass(frozen=True)
class ChatCaller:
    """Whom a conversation's turns are admitted for: the caller's own account on its
    platform, in its key's channel (None: the conversation's own scope), on `surface`
    (the hub's for a pin-exempt admin). `billing_exempt` when no person pays;
    `personless_account_id` for a caller with no person behind it (`personless_caller`)."""

    tenant_id: uuid.UUID
    platform: str
    external_user_id: str
    channel_id: str | None = None
    surface: Surface = Surface.AGENT_CHAT
    billing_exempt: ExemptReason | None = None
    role: Role | None = None
    role_ids: tuple[str, ...] = ()
    personless_account_id: uuid.UUID | None = None
    #: A signed-in person sends the message, not an agent's key: its turn runs workers.
    signed_in_person: bool = False


#: The principal a caller with no person behind it runs as, kept in no record: an
#: operator's CLI run, or an operator or internal token through MCP.
OPERATOR_PLATFORM = "cli"
OPERATOR = "operator"


def personless_caller(
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    *,
    billing_exempt: ExemptReason | None,
    channel_id: str | None = None,
    surface: Surface = Surface.AGENT_CHAT,
    role: Role | None = None,
    role_ids: tuple[str, ...] = (),
) -> ChatCaller:
    """A caller with no chat account: it runs as `OPERATOR` on its own account, with no
    principal read or recorded, as it reaches a Claude agent."""
    return ChatCaller(
        tenant_id=tenant_id,
        platform=OPERATOR_PLATFORM,
        external_user_id=OPERATOR,
        channel_id=channel_id,
        surface=surface,
        billing_exempt=billing_exempt,
        role=role,
        role_ids=role_ids,
        personless_account_id=account_id,
    )


async def admit_agent_chat(
    deps: TurnDeps,
    caller: ChatCaller,
    *,
    agent_name: str,
    channel_id: str,
    now: datetime,
    isolated: bool,
    agent_id: str | None = None,
    started_on: str | None = None,
) -> Admission:
    """Admit a turn of `agent_name` (the record `agent_id` when known) for the caller,
    unattended, with built-ins off, in a conversation that runs `isolated` or not.

    Refused (`backend_unsupported`) on Claude, whose conversations are sessions of their
    own, and on a provider whose shell is always on (`SHELL_UNATTENDED`). A conversation
    `started_on` an `agent_revision` is refused (`agent_changed`) once its agent is gone,
    moved to Claude or changed."""
    try:
        admission = await _admit_as(
            deps, caller, agent_name, agent_id=agent_id, channel_id=channel_id, now=now
        )
    except MAResolverMissError as miss:
        if started_on is None or miss.kind != "agent":
            raise
        raise ConversationRefused("agent_changed") from miss
    revision = admission.backend_revision
    if not is_provider_turn(admission) or revision is None:
        if started_on is not None:
            raise ConversationRefused("agent_changed")
        raise AdmissionDenied(reason="backend_unsupported")
    if started_on is not None and agent_revision(admission) != started_on:
        raise ConversationRefused("agent_changed")
    require_explicit_execution(revision.profile, sandbox=False)
    if admission.request is None:
        return admission
    request = replace(
        admission.request, isolated_chat=isolated, signed_in_person=caller.signed_in_person
    )
    return replace(admission, request=request)


async def _admit_as(
    deps: TurnDeps,
    caller: ChatCaller,
    agent_name: str,
    *,
    agent_id: str | None,
    channel_id: str,
    now: datetime,
) -> Admission:
    return await admit(
        deps,
        tenant_id=caller.tenant_id,
        platform=caller.platform,
        external_user_id=caller.external_user_id,
        channel_id=channel_id,
        now=now,
        role=caller.role,
        role_ids=caller.role_ids,
        requester_org=RequesterOrg.HOST,
        origin="agent_chat",
        attended=False,
        surface=caller.surface,
        own_agent_name=agent_name,
        own_agent_id=agent_id,
        billing_exempt=caller.billing_exempt,
        personless_account_id=caller.personless_account_id,
    )


def agent_revision(admission: Admission) -> str:
    """What a conversation keeps running on: its profile, agent version and configuration."""
    revision = admission.backend_revision
    assert revision is not None, "an agent chat turn runs on a provider revision"
    agent = admission.agent
    return f"{revision.profile}|{agent.id}|{agent.version}|{revision.digest}"


@dataclass(frozen=True)
class DriveRequest:
    """One turn to run: the message, keyed by its turn id, in the conversation's scope."""

    admission: Admission
    caller: ChatCaller
    scope: str
    message: str
    operation_key: str
    reuse_existing: bool
    cancel: asyncio.Event
    lifecycle: TurnLifecycle
    on_session: Callable[[str], Awaitable[None]]
    on_outputs: Callable[[OutputRuntime | None], Awaitable[None]]
    files: tuple[WorkspaceFile, ...] = ()


type Drive = Callable[[TurnDeps, DriveRequest], Awaitable[TurnState]]


async def _connections(deps: TurnDeps, request: DriveRequest) -> str:
    """The line naming the person's connections the agent can use; none in a conversation
    started with a bundle or held for people from outside."""
    from daimon.core.connections.turn_line import agent_chat_line  # imports this module

    admission, caller = request.admission, request.caller
    if deps.settings is None or admission.hold is not None or isolated_chat(admission):
        return ""
    channel = caller.channel_id
    return await agent_chat_line(
        deps.sessionmaker,
        deps.settings,
        tenant_id=caller.tenant_id,
        person=admission.account_id,
        agent_id=admission.agent.id,
        platform=caller.platform,
        room=None if channel is None or channel.startswith(CHANNEL_SCOPE_PREFIX) else channel,
    )


async def drive_turn(deps: TurnDeps, request: DriveRequest) -> TurnState:
    """Bind the conversation's session and run the turn on it, unattended and steerable."""
    admission, caller = request.admission, request.caller
    deadline = turn_deadline(now=datetime.now(UTC), ceiling_s=admission.turn_ceiling_s)
    prepared = await bind_session(
        deps,
        admission,
        tenant_id=caller.tenant_id,
        platform=caller.platform,
        external_user_id=caller.external_user_id,
        thread_id=request.scope,
        session_account_id=admission.account_id,
        reuse_existing=request.reuse_existing,
        deadline=deadline,
    )
    message = await _connections(deps, request) + request.message
    ref = prepared.session_ref
    await request.on_session(ref.id if ref is not None else prepared.ma_session_id)

    async def reseed() -> str:
        return message

    outcome = await run_prepared_turn(
        deps,
        prepared,
        tenant_id=caller.tenant_id,
        platform=caller.platform,
        thread_id=request.scope,
        external_user_id=caller.external_user_id,
        user_message=message,
        lifecycle=request.lifecycle,
        cancel=request.cancel,
        reseed_user_message=reseed,
        recovery_lifecycle=lambda _: request.lifecycle,
        origin="chat",
        attended=False,
        deadline=deadline,
        operation_key=request.operation_key,
        steerable=True,
        workspace_files=request.files,
    )
    await request.on_outputs(outcome.outputs)
    return outcome.state


class _Quiet(TurnLifecycle):
    """Nothing renders a conversation's turn: its caller reads the journal."""

    async def on_render(self, state: TurnState) -> None:
        return None

    async def on_terminal_success(self, state: TurnState) -> None:
        return None

    async def on_terminal_failure(self, state: TurnState, err: Exception) -> None:
        return None


@dataclass
class _Runner:
    turn_id: str
    cancel: asyncio.Event = field(default_factory=asyncio.Event)
    reply: steering.Reply | None = None
    recover_offer: tuple[str, str] | None = None


def _caller_of(row: AgentChatConversationRow) -> ChatCaller:
    """Whom `row`'s message is admitted for: its sender (the opener when none is kept) with
    its role facts, in the conversation's channel and billing."""
    sender = row.sender
    platform, user = (
        (row.platform, row.external_user_id)
        if sender is None
        else (sender.platform, sender.external_user_id)
    )
    return ChatCaller(
        tenant_id=row.tenant_id,
        platform=platform,
        external_user_id=user,
        channel_id=row.channel_id,
        surface=Surface(row.surface if sender is None else sender.surface),
        billing_exempt=_exempt(row.billing_exempt),
        role=Role(row.role) if row.role is not None else None,
        role_ids=tuple(row.role_ids),
        personless_account_id=row.account_id
        if (platform, user) == (OPERATOR_PLATFORM, OPERATOR)
        else None,
        signed_in_person=sender is not None and sender.signed_in_person,
    )


def _opener_of(row: AgentChatConversationRow) -> ChatCaller:
    """`row`'s opener with its message's role facts: whose session the turns run on."""
    return _caller_of(row.model_copy(update={"sender": None}))


def _sender_of(caller: ChatCaller) -> Sender:
    """What a message keeps of its sender, beside the role facts (`_caller_of`)."""
    return Sender(
        platform=caller.platform,
        external_user_id=caller.external_user_id,
        surface=caller.surface.value,
        signed_in_person=caller.signed_in_person,
    )


def _role_of(caller: ChatCaller) -> str | None:
    """The role a message keeps of its sender (with `role_ids`), so a later admission of it
    decides alike."""
    return caller.role.value if caller.role is not None else None


def _exempt(value: str | None) -> ExemptReason | None:
    return cast(ExemptReason, value) if value in get_args(ExemptReason) else None


def _described(error: BaseException) -> str:
    """What the conversation shows of a failure: the AI service's own fixed words,
    a turn's own renderable message or authored guidance, else a fixed line (the
    detail is logged)."""
    if isinstance(error, AdmissionDenied) and error.reason == "membership_unavailable":
        return admission_refusal_text(error.reason, RefusalNouns.for_caller(None))
    if isinstance(error, AdmissionDenied) and error.detail == SHELL_UNATTENDED:
        return CANT_ANSWER_HERE
    if (told := ai_service_copy(error)) is not None:
        return " ".join(told)
    if isinstance(error, TurnError) and error.message:
        return error.message
    if isinstance(error, UserFacingError) and str(error):
        return str(error)
    return FAILED


class AgentChats:
    """The process's agent chat conversations on providers other than Claude."""

    def __init__(
        self,
        deps: TurnDeps,
        *,
        drive: Drive = drive_turn,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
        heartbeat_s: float = HEARTBEAT_S,
        stale_after: timedelta = STALE_AFTER,
    ) -> None:
        self._deps, self._drive, self._clock = deps, drive, clock
        self._heartbeat_s, self._stale_after = heartbeat_s, stale_after
        self._runners: dict[uuid.UUID, _Runner] = {}
        self._tasks: dict[uuid.UUID, asyncio.Task[None]] = {}
        self._pending_sends: dict[uuid.UUID, set[str]] = {}

    async def get(
        self, tenant_id: uuid.UUID, conversation_id: uuid.UUID
    ) -> AgentChatConversationRow | None:
        async with self._deps.sessionmaker() as db:
            return await conversations.get(db, tenant_id=tenant_id, conversation_id=conversation_id)

    async def start(
        self,
        caller: ChatCaller,
        *,
        agent_name: str,
        message: str | None,
        agent_id: str | None = None,
        title: str | None = None,
        personal_memory: bool = False,
        seal: Collection[str] = (),
        bundle_id: uuid.UUID | None = None,
        lifecycle: TurnLifecycle | None = None,
        wait: bool = False,
    ) -> AgentChatConversationRow:
        """Open a conversation with `agent_name` (the record `agent_id`, as a key's own agent
        names it), kept under the channel `seal` it starts in,
        carrying the uploaded report bundle `bundle_id`, and, given a message, run its first
        turn (to its end with `wait`). Raises `AdmissionDenied` as `admit` refuses."""
        conversation_id = uuid.uuid4()
        channel_id = caller.channel_id or f"{CHANNEL_SCOPE_PREFIX}{conversation_id}"
        admission = await admit_agent_chat(
            self._deps,
            caller,
            agent_name=agent_name,
            agent_id=agent_id,
            channel_id=channel_id,
            now=self._clock(),
            isolated=bundle_id is not None,
        )
        async with self._deps.sessionmaker.begin() as db:
            row = await conversations.create(
                db,
                conversation_id=conversation_id,
                tenant_id=caller.tenant_id,
                account_id=admission.account_id,
                external_user_id=caller.external_user_id,
                agent_id=admission.agent.id,
                agent_name=agent_name,
                platform=caller.platform,
                channel_id=channel_id,
                surface=caller.surface.value,
                personal_memory=personal_memory,
                billing_exempt=caller.billing_exempt,
                seal_ids=format_seal_ids(seal),
                bundle_id=bundle_id,
                agent_revision=agent_revision(admission),
                title=title,
                now=self._clock(),
            )
        if message is None:
            return row
        return await self._send(row, admission, caller, message, lifecycle=lifecycle, wait=wait)

    async def continue_(
        self,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
        *,
        account_id: uuid.UUID,
        message: str,
        role: Role | None = None,
        role_ids: tuple[str, ...] = (),
        sender: ChatCaller | None = None,
        lifecycle: TurnLifecycle | None = None,
        wait: bool = False,
    ) -> AgentChatConversationRow:
        """Send `message` in the account's own conversation, admitted again for its `sender`
        (by default the caller that opened it with the sender's `role` facts) in the
        conversation's channel and billing: taken by the running turn, queued behind it, or
        run as the next. Its session stays the opener's."""
        row = await self.get(tenant_id, conversation_id)
        if row is None or row.account_id != account_id:
            raise ConversationRefused("not_found")
        if row.archived_at is not None:
            raise ConversationRefused("archived")
        opener = _opener_of(row)
        caller = (
            replace(opener, role=role, role_ids=role_ids)
            if sender is None
            else replace(sender, channel_id=row.channel_id, billing_exempt=opener.billing_exempt)
        )
        admission = await self._admit(row, caller)
        return await self._send(row, admission, caller, message, lifecycle=lifecycle, wait=wait)

    async def _admit(
        self, row: AgentChatConversationRow, caller: ChatCaller | None = None
    ) -> Admission:
        """Admit a turn of `row` for `caller`, by default its message's own sender, on the
        agent it started on (`ConversationRefused` otherwise)."""
        return await admit_agent_chat(
            self._deps,
            caller or _caller_of(row),
            agent_name=row.agent_name,
            agent_id=row.agent_id,
            channel_id=row.channel_id,
            now=self._clock(),
            isolated=row.isolated,
            started_on=row.agent_revision,
        )

    async def _next(
        self, row: AgentChatConversationRow | None
    ) -> tuple[AgentChatConversationRow, Admission] | None:
        """`row`'s running turn admitted again, each refused one ended with why, as its
        follow-up starts; None once the conversation rests."""
        while row is not None and row.status == "running":
            assert row.turn_id is not None, "a running turn has an id"
            try:
                return row, await self._admit(row)
            except ConversationRefused:
                error = AGENT_CHANGED
            except AdmissionDenied as denied:
                error = (
                    _described(denied)
                    if denied.reason == "membership_unavailable"
                    or denied.detail == SHELL_UNATTENDED
                    else denied.detail or denied.reason
                )
            except Exception as failure:  # the conversation shows it; it never stays running
                log.warning("agent_chat.admit_failed", conversation_id=str(row.id), exc_info=True)
                error = _described(failure)
            row = await self._finish_turn(
                tenant_id=row.tenant_id,
                conversation_id=row.id,
                turn_id=row.turn_id,
                error=error,
                cost_usd=None,
                now=self._clock(),
            )
        return None

    async def _finish_turn(
        self,
        *,
        tenant_id: uuid.UUID,
        conversation_id: uuid.UUID,
        turn_id: str,
        error: str | None,
        cost_usd: Decimal | None,
        now: datetime,
        retain_processed: Callable[[], Sequence[str]] | None = None,
    ) -> AgentChatConversationRow | None:
        """Resolve each locked queue key outside its row lock, then decide from saved proof."""
        while True:
            try:
                async with self._deps.sessionmaker.begin() as db:
                    return await conversations.finish_turn(
                        db,
                        tenant_id=tenant_id,
                        conversation_id=conversation_id,
                        turn_id=turn_id,
                        error=error,
                        cost_usd=cost_usd,
                        now=now,
                        retain_processed=retain_processed,
                    )
            except conversations.UnsettledOffers as pending:
                for offer_key in pending.keys:
                    await steering.resolve_unsettled(offer_key)

    async def _send(
        self,
        row: AgentChatConversationRow,
        admission: Admission,
        caller: ChatCaller,
        message: str,
        *,
        lifecycle: TurnLifecycle | None,
        wait: bool,
    ) -> AgentChatConversationRow:
        turn_id = f"turn_{uuid.uuid4().hex}"
        pending = self._pending_sends.setdefault(row.id, set())
        pending.add(turn_id)
        try:
            return await self._send_with_key(
                row,
                admission,
                caller,
                message,
                turn_id=turn_id,
                lifecycle=lifecycle,
                wait=wait,
            )
        finally:
            pending.discard(turn_id)
            if not pending:
                self._pending_sends.pop(row.id, None)
            # A settled receipt served this sender's locked decision. If it
            # was cancelled before that decision, it no longer has a reader.
            async with self._deps.sessionmaker.begin() as db:
                await conversations.consume_processed_offer(
                    db, tenant_id=row.tenant_id, conversation_id=row.id, key=turn_id
                )

    async def _send_with_key(
        self,
        row: AgentChatConversationRow,
        admission: Admission,
        caller: ChatCaller,
        message: str,
        *,
        turn_id: str,
        lifecycle: TurnLifecycle | None,
        wait: bool,
    ) -> AgentChatConversationRow:
        runner = self._runners.get(row.id)
        person = row.external_user_id
        offer_key = turn_id if runner is not None else None
        if runner is not None:
            reply = runner.reply
            await steering.offer(reply, person, message, turn_id)
            await steering.resolve_unsettled(turn_id)
        key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
        role, role_ids, sender = _role_of(caller), caller.role_ids, _sender_of(caller)
        while True:  # each unresolved key is settled outside the row lock
            try:
                async with self._deps.sessionmaker.begin() as db:
                    # The old reply may have ended since the unlocked check.
                    # Only saved proof determines the fate under this row lock.
                    current = await conversations.get_locked(db, **key)
                    if current is not None:
                        pending = steering.unsettled_keys(
                            tuple(
                                candidate
                                for candidate in (offer_key, current.next_turn_id)
                                if candidate is not None
                            )
                        )
                        if pending:
                            raise conversations.UnsettledOffers(pending)
                    if current is not None and offer_key is not None:
                        session_id = current.session_id
                        processed_offers = current.processed_offers
                        taken, _ = await steering.partition_followups(
                            [turn_id],
                            lambda value: value,
                            receipt_processed=lambda _, proof=processed_offers: turn_id in proof,
                            resolve_unsettled=False,
                            recorded=lambda value, session_id=session_id: (
                                conversations.recorded_taken(db, session_id, value, message)
                            ),
                        )
                        if taken:
                            if turn_id in processed_offers:
                                consumed = await conversations.consume_processed_offer(
                                    db, **key, key=turn_id
                                )
                                assert consumed is not None
                                return consumed
                            return current
                    began = await conversations.begin_turn(
                        db,
                        **key,
                        turn_id=turn_id,
                        message=message,
                        now=self._clock(),
                        role=role,
                        role_ids=role_ids,
                        sender=sender,
                    )
                    if began is None:
                        queued = await conversations.queue_next(
                            db,
                            **key,
                            turn_id=turn_id,
                            message=message,
                            now=self._clock(),
                            role=role,
                            role_ids=role_ids,
                            sender=sender,
                            offer_key=offer_key,
                            receipt_processed=False,
                        )
                        if queued is not None:
                            return queued
                        current = await conversations.get(db, **key)
                        if current is None or current.archived_at is not None:
                            raise ConversationRefused("archived")
                        continue
            except conversations.UnsettledOffers as pending:
                for unresolved in pending.keys:
                    await steering.resolve_unsettled(unresolved)
                continue
            task = self._spawn(began, admission, lifecycle or _Quiet())
            if wait:
                await asyncio.shield(task)
                current = await self.get(row.tenant_id, row.id)
                assert current is not None, "a conversation is never deleted while it runs"
                return current
            return began

    def _spawn(
        self,
        row: AgentChatConversationRow,
        admission: Admission,
        lifecycle: TurnLifecycle,
        *,
        recover_offer: tuple[str, str] | None = None,
    ) -> asyncio.Task[None]:
        assert row.turn_id is not None, "only a running turn is run"
        runner = _Runner(row.turn_id, recover_offer=recover_offer)
        self._runners[row.id] = runner
        # A fresh context: the turn outlives the request that started it.
        task = asyncio.create_task(
            self._run(row, admission, lifecycle, runner), context=contextvars.Context()
        )
        self._tasks[row.id] = task
        return task

    async def _run(
        self,
        row: AgentChatConversationRow,
        admission: Admission,
        lifecycle: TurnLifecycle,
        runner: _Runner,
    ) -> None:
        key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
        beat = asyncio.create_task(self._beat(row, runner))
        try:
            while True:
                runner.reply = steering.begin()

                async def persist_processed(offer_key: str, text: str) -> None:
                    async with self._deps.sessionmaker.begin() as db:
                        await conversations.record_processed_offer(
                            db, **key, key=offer_key, text=text
                        )

                runner.reply.persist_processed = persist_processed
                if runner.recover_offer is not None:
                    offer_key, offer_text = runner.recover_offer

                    async def recover_offer(
                        key: str = offer_key,
                        text: str = offer_text,
                        person: str = _caller_of(row).external_user_id,
                    ) -> None:
                        assert runner.reply is not None
                        await steering.offer(runner.reply, person, text, key)

                    runner.reply.on_open = recover_offer
                    runner.recover_offer = None
                error, state = await self._turn(row, admission, lifecycle, runner)
                await runner.reply.wait_recovery()
                if runner.cancel.is_set():
                    error = None
                cost = None if state is None else self._cost(state, row, runner.turn_id)
                following = await self._finish_turn(
                    **key,
                    turn_id=runner.turn_id,
                    error=error,
                    cost_usd=cost,
                    now=self._clock(),
                    retain_processed=lambda conversation_id=row.id: tuple(
                        self._pending_sends.get(conversation_id, ())
                    ),
                )
                admitted = await self._next(following)
                if admitted is None:
                    return
                row, admission = admitted
                assert row.turn_id is not None, "a running turn has an id"
                runner.turn_id, runner.cancel = row.turn_id, asyncio.Event()
        finally:
            beat.cancel()
            if self._runners.get(row.id) is runner:
                del self._runners[row.id]
                self._tasks.pop(row.id, None)

    async def _turn(
        self,
        row: AgentChatConversationRow,
        admission: Admission,
        lifecycle: TurnLifecycle,
        runner: _Runner,
    ) -> tuple[str | None, TurnState | None]:
        assert row.message is not None, "a running turn has its message"

        async def on_session(session_id: str) -> None:
            async with self._deps.sessionmaker.begin() as db:
                await conversations.set_session(
                    db, tenant_id=row.tenant_id, conversation_id=row.id, session_id=session_id
                )

        async def on_outputs(outputs: OutputRuntime | None) -> None:
            await self._keep_charts(row, outputs)

        try:
            await self._drop_charts(row.tenant_id, row.id)
            files: tuple[WorkspaceFile, ...] = ()
            if row.bundle_id is not None:
                bundle = await self._bundle(row, row.bundle_id)
                if bundle is not None:
                    files = (
                        WorkspaceFile(
                            "bundle.tar.gz",
                            len(bundle),
                            kept(bundle),
                            "application/gzip",
                        ),
                    )
                elif row.session_id is None:  # as Claude: a session gets its bundle or none
                    return BUNDLE_EXPIRED, None
            request = DriveRequest(
                admission=admission,
                caller=_opener_of(row),
                scope=agent_chat_scope(row.id),
                message=row.message,
                operation_key=runner.turn_id,
                reuse_existing=row.session_id is not None,
                cancel=runner.cancel,
                lifecycle=lifecycle,
                on_session=on_session,
                on_outputs=on_outputs,
                files=files,
            )
            state = await self._drive(self._deps, request)
        except Exception as error:  # the conversation shows it; the next message goes on
            if not (
                isinstance(error, AdmissionDenied) and error.reason == "membership_unavailable"
            ):
                log.warning("agent_chat.turn_failed", conversation_id=str(row.id), exc_info=True)
            return _described(error), None
        return (None if state.error is None else _described(state.error)), state

    async def _bundle(self, row: AgentChatConversationRow, bundle_id: uuid.UUID) -> bytes | None:
        """The report bundle's content while it has not expired."""
        agent = str(derive_agent_uuid(tenant_id=row.tenant_id, ma_agent_id=row.agent_id))
        async with self._deps.sessionmaker() as db:
            bundle = await conversations.get_bundle(
                db, tenant_id=row.tenant_id, agent_id=agent, bundle_id=bundle_id, now=self._clock()
            )
        return None if bundle is None else bundle.content

    async def _keep_charts(
        self, row: AgentChatConversationRow, outputs: OutputRuntime | None
    ) -> None:
        """Move the charts the turn left in its session's outputs to the conversation, as a
        chat surface's reply takes its files; other files stay with the agent."""
        if outputs is None:
            return
        title = file_uploads.agent_chat_output_title(row.id)

        async def keep(file: DeliverableFile) -> None:
            try:
                async with self._deps.sessionmaker.begin() as db:
                    await file_uploads.stage_upload(
                        db,
                        tenant_id=row.tenant_id,
                        title=title,
                        display_filename=file.filename,
                        content_type=file.mime_type,
                        content=file.content,
                        now=self._clock(),
                    )
            except Exception:  # this chart only; the reply and its other charts stand
                log.warning("agent_chat.chart_unkept", conversation_id=str(row.id), exc_info=True)

        def charts(names: Sequence[str]) -> list[int]:
            return [
                i
                for i, name in enumerate(names)
                if PurePosixPath(name).suffix.lower() in CHART_SUFFIXES
            ]

        try:
            await sweep_outputs(
                outputs,
                post=keep,
                max_bytes=CHART_MAX_BYTES,
                order=charts,
                tenant_id=row.tenant_id,
                platform=row.platform,
                sessions=self._deps.sessionmaker,
            )
        except Exception:  # the reply stands without its charts; they stay with the agent
            log.warning("agent_chat.charts_unkept", conversation_id=str(row.id), exc_info=True)

    async def _drop_charts(self, tenant_id: uuid.UUID, conversation_id: uuid.UUID) -> None:
        async with self._deps.sessionmaker.begin() as db:
            await file_uploads.delete_uploads(
                db,
                title=file_uploads.agent_chat_output_title(conversation_id),
                tenant_id=tenant_id,
            )

    async def charts(self, row: AgentChatConversationRow) -> list[FileUploadRow]:
        """The charts of the conversation's newest reply, oldest first."""
        async with self._deps.sessionmaker() as db:
            return await file_uploads.list_titled_uploads(
                db, tenant_id=row.tenant_id, title=file_uploads.agent_chat_output_title(row.id)
            )

    def _cost(
        self, state: TurnState, row: AgentChatConversationRow, turn_id: str
    ) -> Decimal | None:
        """The turn's raw provider cost, before markup, as Claude's is; a cost settled after
        the turn ended is written then, while no later turn started."""
        markup = self._deps.markup

        def raw(debit: float) -> Decimal:
            return (Decimal(str(debit)) / markup).quantize(_CENTS)

        async def show(debit: float, *, estimated: bool = False) -> bool:
            async with self._deps.sessionmaker.begin() as db:
                return await conversations.set_cost(
                    db,
                    tenant_id=row.tenant_id,
                    conversation_id=row.id,
                    turn_id=turn_id,
                    cost_usd=raw(debit),
                )

        debit = LATE_TURN_COSTS.turn_debit(state.usage_totals, markup=markup, show=show)
        return None if debit is None else raw(debit)

    async def _beat(self, row: AgentChatConversationRow, runner: _Runner) -> None:
        while True:
            await asyncio.sleep(self._heartbeat_s)
            try:
                async with self._deps.sessionmaker.begin() as db:
                    current = await conversations.heartbeat(
                        db,
                        tenant_id=row.tenant_id,
                        conversation_id=row.id,
                        turn_id=runner.turn_id,
                        now=self._clock(),
                    )
            except Exception:  # the next beat tries again; a long gap lets another claim it
                log.warning("agent_chat.heartbeat_failed", conversation_id=str(row.id))
                continue
            if current is not None and current.cancel_requested:
                runner.cancel.set()

    async def news(
        self, tenant_id: uuid.UUID, conversation_id: uuid.UUID, *, after: int = -1
    ) -> tuple[AgentChatConversationRow, list[Event]] | None:
        """The conversation and its events after `after`; a turn whose runner went silent
        is claimed first (`reattach`)."""
        row = await self.get(tenant_id, conversation_id)
        if row is None:
            return None
        if await self.reattach(row):
            row = await self.get(tenant_id, conversation_id) or row
        return row, await self.events(row, after=after)

    async def events(
        self, row: AgentChatConversationRow, *, after: int = -1, limit: int = 1000
    ) -> list[Event]:
        """The journal of the conversation's session after sequence `after`."""
        if row.session_id is None:
            return []
        async with self._deps.sessionmaker() as db:
            return await mux_state.read_events(db, row.session_id, after=after, limit=limit)

    async def reattach(self, row: AgentChatConversationRow) -> bool:
        """Claim a running turn whose runner has not been seen for `stale_after`: re-run a
        self-hosted one under its own key, which the harness answers with the turn it kept
        running, while its agent is unchanged; fail any other with `RESTARTED` and start
        the follow-up queued behind it. A turn whose conversation was archived or asked to
        stop is ended, not re-run. False when there was none to claim."""
        now = self._clock()
        seen = row.runner_seen_at
        if (
            row.status != "running"
            or row.turn_id is None
            or row.id in self._runners
            or (seen is not None and seen >= now - self._stale_after)
        ):
            return False
        key = {"tenant_id": row.tenant_id, "conversation_id": row.id}
        async with self._deps.sessionmaker.begin() as db:
            claimed = await conversations.heartbeat(
                db, **key, turn_id=row.turn_id, now=now, stale_before=now - self._stale_after
            )
        if claimed is None:
            return False
        profile = row.agent_revision.split("|", 1)[0]
        stopped = claimed.archived_at is not None or claimed.cancel_requested
        if stopped or get_profile(profile).provider != "selfhosted":
            claimed = await self._finish_turn(
                tenant_id=row.tenant_id,
                conversation_id=row.id,
                turn_id=row.turn_id,
                error=None if stopped else RESTARTED,
                cost_usd=None,
                now=now,
            )
        if (admitted := await self._next(claimed)) is not None:
            recover_offer = None
            if (
                claimed is not None
                and admitted[0].turn_id == claimed.turn_id
                and not stopped
                and get_profile(profile).provider == "selfhosted"
            ):
                async with self._deps.sessionmaker() as db:
                    recover_offer = await conversations.recoverable_offer(db, claimed)
            self._spawn(*admitted, _Quiet(), recover_offer=recover_offer)
        return True

    async def reattach_stale(self, *, limit: int = 100) -> int:
        """Claim every stale running turn (`reattach`), so a turn whose process stopped,
        and the follow-up queued behind it, go on with no reader; how many were claimed."""
        now = self._clock()
        async with self._deps.sessionmaker() as db:
            stale = await conversations.list_stale(
                db, stale_before=now - self._stale_after, limit=limit
            )
        claimed = 0
        for row in stale:
            try:
                claimed += await self.reattach(row)
            except Exception:  # the next pass tries again
                log.warning(
                    "agent_chat.reattach_failed", conversation_id=str(row.id), exc_info=True
                )
        return claimed

    async def cancel(self, tenant_id: uuid.UUID, conversation_id: uuid.UUID) -> bool:
        """Stop the running turn, wherever its runner is; False when none runs."""
        async with self._deps.sessionmaker.begin() as db:
            row = await conversations.request_cancel(
                db, tenant_id=tenant_id, conversation_id=conversation_id, now=self._clock()
            )
        runner = self._runners.get(conversation_id)
        if row is not None and runner is not None:
            runner.cancel.set()
        return row is not None

    async def archive(
        self, tenant_id: uuid.UUID, conversation_id: uuid.UUID
    ) -> AgentChatConversationRow | None:
        """Archive the conversation, stop its turn and release every slot of its scope;
        None when there is none. Again on an archived one releases what a failed try left."""
        key = {"tenant_id": tenant_id, "conversation_id": conversation_id}
        async with self._deps.sessionmaker.begin() as db:
            row = await conversations.archive(db, **key, now=self._clock())
            row = row or await conversations.get(db, **key)
            if row is None:
                return None
            slots = await mux_state.slots_of_thread(
                db, tenant_id=tenant_id, thread_id=agent_chat_scope(row.id)
            )
        await self.cancel(tenant_id, conversation_id)
        await self._drop_charts(tenant_id, conversation_id)
        store = self._deps.state_store or mux_state.PostgresStateStore(self._deps.sessionmaker)
        for slot, generation in slots:
            await release_ended(
                store,
                slot,
                generation=generation,
                tenant_id=tenant_id,
                now=self._clock(),
                openai_project=self._deps.openai_project,
            )
        return row

    async def wait(self) -> None:
        """Until every turn this process runs has ended (tests, shutdown). Cancelling the
        wait cancels those turns."""
        # A turn cancelled before it first ran never leaves `_tasks`: skip finished ones.
        while running := [task for task in self._tasks.values() if not task.done()]:
            try:
                await asyncio.wait(running)
            except asyncio.CancelledError:
                for task in running:
                    task.cancel()
                await asyncio.wait(running)
                raise
            for task in running:
                if not task.cancelled():
                    task.exception()  # retrieved: a failed turn is not the waiter's error
