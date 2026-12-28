"""Batched retention deletes for records kept for a bounded time.

Each function removes at most `limit` rows in the caller's transaction and returns
how many it removed, so a sweep can loop in short transactions until a batch
comes back short. Every cutoff is exclusive and timezone-aware. A rule that blanks
a column needs no cursor: a cleared row leaves its condition, so no batch rereads it.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, cast

from daimon.core._models import (
    AgentChatConversation,
    ChannelChange,
    ComputeTaskRecord,
    Connection,
    ConnectorToken,
    CredentialRequest,
    DirectMessageConversation,
    GitHubAccessRequest,
    GithubAsk,
    JournalSession,
    LongJobCancelAuditRecord,
    LongJobRecord,
    McpOAuthFlow,
    MessageFeedback,
    PlatformChannelName,
    ProviderBindingSlot,
    RetentionRun,
    Routine,
    SecretShare,
    SessionSettleState,
    SupportEscalation,
    TaskContinuation,
    Tenant,
    ThreadSession,
    TurnOutcome,
    Watch,
    WebAudit,
    WebIdentity,
    WebLogin,
    WebLoginAccount,
    WebSession,
    WebThread,
)
from sqlalchemy import (
    ColumnElement,
    Text,
    and_,
    delete,
    exists,
    func,
    literal_column,
    null,
    or_,
    select,
    update,
)
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.sql.elements import ColumnClause

_FINISHED_JOB_STATES = ("succeeded", "failed", "timed_out", "cancelled", "lost", "over_budget")
_CLOSED_CONTINUATIONS = ("delivered", "skipped", "cancelled")
_OPEN_CONTINUATIONS = ("pending", "claimed")
_LIVE_WATCHES = ("active", "paused")
_FINISHED_ACCESS_REQUESTS = ("ready", "cancelled", "declined", "expired")


def _check(before: datetime) -> None:
    if before.utcoffset() is None:
        raise ValueError("cutoff must include a timezone")


@dataclass
class Position:
    """Where a drain's next batch starts in the rule's cutoff order.

    Rows a rule keeps (a thread with work pending, a request behind a sign-in) match the
    cutoff but not the rest of the condition. Without a cursor every batch would scan
    them again from the oldest; with one, a batch starts at the last row it deleted.
    """

    after: Any = None


async def _delete_batch(
    session: AsyncSession,
    model: type[Any],
    condition: ColumnElement[bool],
    limit: int,
    *,
    order: ColumnElement[Any] | InstrumentedAttribute[Any],
    cursor: Position | None = None,
) -> int:
    """Delete up to `limit` rows in `order`, oldest first, from where `cursor` left off."""
    ctid: ColumnClause[Any] = literal_column("ctid")
    query = select(ctid).select_from(model).where(condition)
    if cursor is not None and cursor.after is not None:
        query = query.where(order >= cursor.after)
    # Python can't evaluate this condition, so SQLAlchemy would also fetch the primary key to
    # refresh loaded rows. On a cached statement that has not returned a row yet, it then reads
    # the key in the place of `order`.
    statement = (
        delete(model)
        .where(ctid.in_(query.order_by(order).limit(limit)))
        .returning(order)
        .execution_options(synchronize_session=False)
    )
    gone = list((await session.execute(statement)).scalars())
    if cursor is not None and gone:
        cursor.after = max(gone)
    return len(gone)


async def _update_batch(
    session: AsyncSession,
    model: type[Any],
    condition: ColumnElement[bool],
    values: dict[str, Any],
    limit: int,
) -> int:
    ctid: ColumnClause[Any] = literal_column("ctid")
    batch = select(ctid).select_from(model).where(condition).limit(limit)
    result = await session.execute(update(model).where(ctid.in_(batch)).values(**values))
    return cast(CursorResult[Any], result).rowcount


async def claim_rule(
    session: AsyncSession, *, rule: str, now: datetime, every: timedelta, retry: timedelta
) -> bool:
    """Take a rule's turn if it last succeeded over `every` ago and last started over `retry` ago.

    The claim is one statement, so two sweeps never claim a rule at once; a run that
    outlasts `retry` can be claimed again, which only repeats idempotent deletes. A rule
    that keeps failing is retried every `retry`, not on every pass.
    """
    _check(now)
    due = and_(
        or_(RetentionRun.last_success_at.is_(None), RetentionRun.last_success_at <= now - every),
        RetentionRun.last_attempt_at <= now - retry,
    )
    statement = insert(RetentionRun).values(rule=rule, last_attempt_at=now)
    statement = statement.on_conflict_do_update(
        index_elements=[RetentionRun.rule], set_={"last_attempt_at": now}, where=due
    ).returning(RetentionRun.rule)
    return (await session.execute(statement)).scalar_one_or_none() is not None


async def finish_rule(session: AsyncSession, *, rule: str, now: datetime) -> None:
    """Record that a rule ran to the end."""
    _check(now)
    await session.execute(
        update(RetentionRun).where(RetentionRun.rule == rule).values(last_success_at=now)
    )


async def tenant_places(session: AsyncSession) -> list[tuple[uuid.UUID, str]]:
    """Every tenant with its platform, for sweeps that apply a per-tenant policy."""
    rows = await session.execute(select(Tenant.id, Tenant.platform).order_by(Tenant.id))
    return [(row[0], row[1]) for row in rows]


async def delete_web_audit(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    _check(before)
    return await _delete_batch(
        session, WebAudit, WebAudit.at < before, limit, order=WebAudit.at, cursor=cursor
    )


async def delete_channel_changes(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    _check(before)
    return await _delete_batch(
        session,
        ChannelChange,
        ChannelChange.at < before,
        limit,
        order=ChannelChange.at,
        cursor=cursor,
    )


async def delete_turn_outcomes(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID | None,
    before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """A tenant's turn outcomes from before the conversation cutoff, once their
    conversation is gone and their session has no settle pending. `tenant_id`
    None selects outcomes no tenant owns (command-line turns).

    Outcomes attribute usage, date an agent's last use and name the sessions
    a settle reads, so they go with the conversation, never ahead of it.
    """
    _check(before)
    session_id = TurnOutcome.session_id
    live = or_(
        exists().where(
            ThreadSession.tenant_id == TurnOutcome.tenant_id,
            ThreadSession.ma_session_id == session_id,
        ),
        exists().where(JournalSession.session_id == session_id),
        exists().where(
            SessionSettleState.managed_session_id == session_id,
            SessionSettleState.settle_requested_at.is_not(None),
        ),
    )
    owner = (
        TurnOutcome.tenant_id.is_(None) if tenant_id is None else TurnOutcome.tenant_id == tenant_id
    )
    condition = and_(
        owner,
        TurnOutcome.started_at < before,
        or_(session_id.is_(None), ~live),
    )
    return await _delete_batch(
        session, TurnOutcome, condition, limit, order=TurnOutcome.started_at, cursor=cursor
    )


async def delete_task_continuations(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Closed continuations, aged from when they closed."""
    _check(before)
    closed_at = func.coalesce(
        TaskContinuation.delivered_at, TaskContinuation.claimed_at, TaskContinuation.created_at
    )
    condition = and_(TaskContinuation.status.in_(_CLOSED_CONTINUATIONS), closed_at < before)
    return await _delete_batch(
        session, TaskContinuation, condition, limit, order=closed_at, cursor=cursor
    )


async def delete_long_jobs(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Finished background jobs, with their dependent rows by cascade."""
    _check(before)
    condition = and_(
        LongJobRecord.state.in_(_FINISHED_JOB_STATES), LongJobRecord.finished_at < before
    )
    return await _delete_batch(
        session, LongJobRecord, condition, limit, order=LongJobRecord.finished_at, cursor=cursor
    )


async def delete_long_job_cancel_audit(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Cancel requests older than the cutoff, on the audit clock, not the job's."""
    _check(before)
    return await _delete_batch(
        session,
        LongJobCancelAuditRecord,
        LongJobCancelAuditRecord.requested_at < before,
        limit,
        order=LongJobCancelAuditRecord.requested_at,
        cursor=cursor,
    )


async def clear_compute_output(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Blank the output kept from finished compute tasks."""
    _check(before)
    condition = and_(ComputeTaskRecord.finished_at < before, ComputeTaskRecord.output_tail != "")
    return await _update_batch(session, ComputeTaskRecord, condition, {"output_tail": ""}, limit)


async def clear_routine_results(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Blank a routine's last result once its last run is old."""
    _check(before)
    condition = and_(Routine.last_finished_at < before, Routine.last_result_tail.is_not(None))
    return await _update_batch(session, Routine, condition, {"last_result_tail": None}, limit)


async def delete_credential_requests(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Credential requests used or expired before the cutoff.

    A request whose MCP sign-in completed stays: its flow cascades from it, and a
    completed flow is the lasting record of who signed in to which server.
    """
    _check(before)
    signed_in = exists().where(
        McpOAuthFlow.request_token == CredentialRequest.token,
        McpOAuthFlow.completed_at.is_not(None),
    )
    closed_at = func.coalesce(CredentialRequest.used_at, CredentialRequest.expires_at)
    condition = and_(closed_at < before, ~signed_in)
    return await _delete_batch(
        session, CredentialRequest, condition, limit, order=closed_at, cursor=cursor
    )


async def delete_unfinished_sign_in_tokens(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """People's connector tokens stored before the cutoff whose sign-in has no finished mark.

    The person disconnected, or the sign-in failed after its token was stored. A finished
    sign-in keeps its mark as long as its token (`delete_credential_requests` keeps the
    record), and a new one is marked within its callback, so the cutoff must leave that
    time. A sign-in again restarts `created_at`; a refresh does not. The agent's own
    tokens (no account) have no sign-in record and stay. So does a sign-in to a connection:
    it is stored finished or not at all, and signing out deletes it.
    """
    _check(before)
    finished = exists().where(
        McpOAuthFlow.tenant_id == ConnectorToken.tenant_id,
        McpOAuthFlow.account_id == ConnectorToken.account_id,
        McpOAuthFlow.agent_id == ConnectorToken.agent_id,
        func.rtrim(McpOAuthFlow.mcp_server_url, "/") == func.rtrim(ConnectorToken.server_url, "/"),
        McpOAuthFlow.completed_at.is_not(None),
    )
    connection = exists().where(
        Connection.tenant_id == ConnectorToken.tenant_id,
        Connection.id == ConnectorToken.agent_id,
    )
    condition = and_(
        ConnectorToken.account_id.is_not(None),
        ConnectorToken.created_at < before,
        ~finished,
        ~connection,
    )
    return await _delete_batch(
        session, ConnectorToken, condition, limit, order=ConnectorToken.created_at, cursor=cursor
    )


async def delete_github_asks(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Finished review asks, including asks by people without a linked account.

    Keep open deliveries and provider cleanup until both finish. Their ledger debit
    remains in the workspace ledger after the ask and its run rows are removed.
    """
    _check(before)
    condition = and_(
        GithubAsk.state.in_(
            ("done", "stopped", "failed", "over_budget", "timed_out", "refused", "ignored")
        ),
        GithubAsk.finished_at < before,
        GithubAsk.cleanup_pending.is_(False),
    )
    return await _delete_batch(
        session, GithubAsk, condition, limit, order=GithubAsk.finished_at, cursor=cursor
    )


async def delete_github_access_requests(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Access requests that finished before the cutoff and that nothing still needs.

    An open or waiting request stays whatever its expiry: the expiry poller moves it
    to `expired`, and an expired one stays until its channel has had the final notice.
    """
    _check(before)
    condition = and_(
        GitHubAccessRequest.status.in_(_FINISHED_ACCESS_REQUESTS),
        GitHubAccessRequest.updated_at < before,
        or_(
            GitHubAccessRequest.status != "expired",
            GitHubAccessRequest.expiry_notice_sent_at.is_not(None),
        ),
    )
    return await _delete_batch(
        session,
        GitHubAccessRequest,
        condition,
        limit,
        order=GitHubAccessRequest.updated_at,
        cursor=cursor,
    )


async def delete_deleted_web_threads(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Web threads deleted before the cutoff, with their messages by cascade."""
    _check(before)
    return await _delete_batch(
        session,
        WebThread,
        WebThread.deleted_at < before,
        limit,
        order=WebThread.deleted_at,
        cursor=cursor,
    )


async def delete_feedback(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    _check(before)
    return await _delete_batch(
        session,
        MessageFeedback,
        MessageFeedback.created_at < before,
        limit,
        order=MessageFeedback.created_at,
        cursor=cursor,
    )


async def clear_support_notes(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Blank what a person wrote on an old support request.

    The rows are the credit ledger, and some ledgers count over all time, so
    deleting them would refund spent credits; the row and its charge stay.
    """
    _check(before)
    condition = and_(
        SupportEscalation.created_at < before,
        or_(SupportEscalation.note != "", SupportEscalation.answers.is_not(None)),
    )
    values = {"note": "", "answers": null()}  # SQL NULL; a bare None is JSON null
    return await _update_batch(session, SupportEscalation, condition, values, limit)


async def delete_secret_shares(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Share records, kept as audit once their secret is gone, past expiry by the cutoff."""
    _check(before)
    return await _delete_batch(
        session,
        SecretShare,
        SecretShare.expires_at < before,
        limit,
        order=SecretShare.expires_at,
        cursor=cursor,
    )


async def delete_channel_names(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Channel names not seen since the cutoff."""
    _check(before)
    seen = func.coalesce(PlatformChannelName.last_seen_at, PlatformChannelName.updated_at)
    return await _delete_batch(
        session, PlatformChannelName, seen < before, limit, order=seen, cursor=cursor
    )


def still_targeted(
    tenant_id: ColumnElement[uuid.UUID] | InstrumentedAttribute[uuid.UUID],
    platform: ColumnElement[str] | InstrumentedAttribute[str],
    thread_id: ColumnElement[str] | InstrumentedAttribute[str],
) -> ColumnElement[bool]:
    """Work still aims at the thread: a pending continuation, a live watch, or an
    enabled routine that posts into it would otherwise wake with none of its context."""

    def same(model: type[TaskContinuation] | type[Watch]) -> ColumnElement[bool]:
        return and_(
            model.tenant_id == tenant_id, model.platform == platform, model.thread_id == thread_id
        )

    return or_(
        exists().where(same(TaskContinuation), TaskContinuation.status.in_(_OPEN_CONTINUATIONS)),
        exists().where(same(Watch), Watch.status.in_(_LIVE_WATCHES)),
        exists().where(
            Routine.tenant_id == tenant_id,
            Routine.enabled.is_(True),
            Routine.destination_kind == "thread",
            or_(
                Routine.destination_id == thread_id,
                # Slack names a routine's thread `channel:ts`.
                Routine.destination_id.endswith(func.concat(":", thread_id)),
            ),
        ),
    )


async def delete_idle_thread_sessions(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """A tenant's thread mappings with no turn since the cutoff and none running.

    A thread `still_targeted` stays. The thread's next message starts a fresh session.
    """
    _check(before)
    condition = and_(
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.last_turn_at < before,
        ThreadSession.active_turn_message_id.is_(None),
        ~still_targeted(ThreadSession.tenant_id, ThreadSession.platform, ThreadSession.thread_id),
    )
    return await _delete_batch(
        session, ThreadSession, condition, limit, order=ThreadSession.last_turn_at, cursor=cursor
    )


async def delete_idle_web_threads(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """A tenant's web chats not deleted by their owner and untouched since the cutoff,
    with their messages by cascade. Deleted chats keep their own, shorter clock."""
    _check(before)
    condition = and_(
        WebThread.tenant_id == tenant_id,
        WebThread.deleted_at.is_(None),
        WebThread.updated_at < before,
    )
    return await _delete_batch(
        session, WebThread, condition, limit, order=WebThread.updated_at, cursor=cursor
    )


async def delete_idle_dm_conversations(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """A tenant's private conversations with no activity since the cutoff and no reply
    running; the person's next /dm-me starts a new one."""
    _check(before)
    condition = and_(
        DirectMessageConversation.tenant_id == tenant_id,
        DirectMessageConversation.updated_at < before,
        or_(
            DirectMessageConversation.claimed_at.is_(None),
            DirectMessageConversation.claimed_at < before,
        ),
    )
    return await _delete_batch(
        session,
        DirectMessageConversation,
        condition,
        limit,
        order=DirectMessageConversation.updated_at,
        cursor=cursor,
    )


async def delete_idle_agent_chats(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    before: datetime,
    limit: int,
    cursor: Position | None = None,
) -> int:
    """A tenant's agent chat conversations with no turn running and no activity since the
    cutoff, or whose session this pass erases or an earlier one erased (`slot_idle`), as a
    refused turn moves `updated_at` alone. Their charts go with the unowned uploads
    (`delete_stale_unowned_uploads`)."""
    from daimon.core.stores.agent_chat_conversations import SCOPE_PREFIX
    from daimon.core.stores.mux_erasure import slot_idle

    _check(before)
    chat = AgentChatConversation
    slot = ProviderBindingSlot
    session_kept = exists().where(
        slot.tenant_id == chat.tenant_id,
        slot.thread_id == func.concat(SCOPE_PREFIX, chat.id.cast(Text)),
        ~slot_idle(before),
    )
    condition = and_(
        chat.tenant_id == tenant_id,
        chat.status != "running",
        or_(chat.updated_at < before, and_(chat.session_id.is_not(None), ~session_kept)),
    )
    return await _delete_batch(
        session,
        AgentChatConversation,
        condition,
        limit,
        order=AgentChatConversation.updated_at,
        cursor=cursor,
    )


async def delete_unreferenced_logins(
    session: AsyncSession, *, before: datetime, limit: int, cursor: Position | None = None
) -> int:
    """Sign-in records made before the cutoff that no web session uses and whose
    provider accounts no longer match any workspace identity."""
    _check(before)
    in_session = exists().where(WebSession.login_id == WebLogin.id)
    linked = (
        exists()
        .where(
            WebLoginAccount.login_id == WebLogin.id,
            WebIdentity.provider == WebLoginAccount.provider,
            WebIdentity.subject == WebLoginAccount.subject,
        )
        .correlate(WebLogin)
    )
    condition = and_(WebLogin.created_at < before, ~in_session, ~linked)
    return await _delete_batch(
        session, WebLogin, condition, limit, order=WebLogin.created_at, cursor=cursor
    )
