"""Lead intake tells a person itself: mail a person must see, a lead waiting for review,
mail undecided for hours, and failing runs.

The chat adapter that serves lead intake's server runs `run_lead_notice_poller`. Each poll
reads every configured intake and delivers each due notice to each recipient once:

- A delivery is claimed per notice and recipient before it is sent (`sending`), and marked
  `sent` or `refused` after. A claim left `sending` by a process that died is taken again
  after `STALE_SENDING`, so a crash can repeat a notice but never loses one.
- A recipient who cannot get it (not a member, DMs closed, cannot read the sales channel)
  is `refused` and not tried again; any other failure frees the claim for the next poll.
- Late mail and failing runs are episodes, told once each and cleared when they end.
- One tenant, record or delivery failing never stops the others.

Recipients are the policy's owners, else the owner of the bound routine or workflow. A
notice names no mail text: what happened, what to do, a fact in words and a link.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Final, Literal
from uuid import UUID

import structlog
from cryptography.fernet import MultiFernet
from daimon.core._models import (
    LeadIntakeConfig,
    LeadIntakeFailure,
    LeadIntakeNotice,
    LeadIntakeRecord,
    LeadMailboxMessageRecord,
    LeadMailboxScanRecord,
    PlatformPrincipal,
    Routine,
    Workflow,
)
from daimon.core.lead_intake import SERVICE_HOLD_REASONS, IntakeConfig, IntakePolicy, IntakeRecord
from daimon.core.stores.lead_intake import IntakeStore
from sqlalchemy import and_, delete, func, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

POLL_INTERVAL_S: Final = 60.0
#: How long mail may wait undecided before a person is told.
UNDECIDED_AFTER: Final = timedelta(hours=3)
#: How far back failing runs are read.
RUN_LOOKBACK: Final = timedelta(days=2)
#: A delivery left `sending` this long belongs to a process that died; take it again.
STALE_SENDING: Final = timedelta(minutes=10)

#: Refusals the agent caused (a draft it can fix): they do not make a run a failure.
_AGENT_SLIPS: Final = frozenset(
    {
        "classification_unknown",
        "draft_invalid",
        "lead_dossier_required",
        "message_id_required",
        "source_identity_mismatch",
        "source_invalid",
    }
)

#: A review reason, in words a person reads; a code never reaches the card.
_REVIEW_WORDS: Final[dict[str, str]] = {
    "identity_review": "Its sender or company could not be confirmed for HubSpot.",
    "orphan_opportunity_review": "HubSpot already has deals that may be this one.",
    "opportunity_ambiguous": "HubSpot already has deals that may be this one.",
    "company_ambiguous": "HubSpot has more than one company that may be this one.",
    "uncertain_write": "A post or a record may already exist and needs checking.",
    "deal_not_made": "The deal another tool makes for each post did not appear.",
}

Outcome = Literal["sent", "refused", "retry"]


@dataclass(frozen=True)
class LeadNotice:
    """One thing to tell: in which server, the card, and the place a reader must read."""

    tenant_id: UUID
    guild_id: str
    key: str
    recipient_ids: tuple[str, ...]
    #: What is happening, then what to do.
    headline: str
    action: str
    #: One fact per line, apart from each other.
    facts: tuple[str, ...] = ()
    #: A link button: its label and address.
    link: tuple[str, str] | None = None
    #: The sales channel a recipient must be able to read, when the notice is about a lead.
    channel_id: str | None = None
    #: Something failed (an error card), rather than something to act on (a neutral card).
    failure: bool = False

    @property
    def text(self) -> str:
        return "\n\n".join((f"{self.headline}\n{self.action}", *self.facts))


#: Delivers a notice to one recipient.
type SendNotice = Callable[[LeadNotice, str], Awaitable[Outcome]]


def review_words(error_code: str | None) -> str:
    code = (error_code or "").split(".", 1)[0]
    return _REVIEW_WORDS.get(code, "It needs a person's check before CRM records are made.")


def held_words(reason: str | None) -> str:
    """Why a mail was held: the service's own sentence, never an agent's text."""
    if reason in SERVICE_HOLD_REASONS:
        return f"{reason}."
    return "Lead intake's agent marked it for a person."


async def _recipients(
    session: AsyncSession, tenant_id: UUID, config: IntakeConfig, policy: IntakePolicy
) -> tuple[str, ...]:
    if policy.owner_user_ids:
        return policy.owner_user_ids
    if config.routine_id is not None:
        owner = await session.scalar(
            select(Routine.created_by_user_id).where(
                Routine.id == config.routine_id, Routine.tenant_id == tenant_id
            )
        )
        return (owner,) if owner else ()
    if config.workflow_id is not None:
        owners = await session.scalars(
            select(PlatformPrincipal.external_id)
            .join(Workflow, Workflow.owner_account_id == PlatformPrincipal.account_id)
            .where(
                Workflow.id == config.workflow_id,
                PlatformPrincipal.tenant_id == tenant_id,
                PlatformPrincipal.platform == "discord",
            )
        )
        return tuple(owners)
    return ()


def _held_notice(record: IntakeRecord, base: LeadNotice) -> LeadNotice:
    submission = record.submission
    assert submission is not None
    source = submission.source
    link = (
        (
            "Open it in Gmail",
            f"https://mail.google.com/mail/u/{source.mailbox}/#all/{source.message_id}",
        )
        if source.kind == "gmail" and source.mailbox
        else None
    )
    return replace(
        base,
        key=f"held:{record.id}",
        headline="A mail in the shared inbox needs a person.",
        action="Open it and act on it; lead intake leaves it unread in the inbox.",
        facts=(held_words(submission.reason),),
        link=link,
    )


def _review_notice(record: IntakeRecord, config: IntakeConfig, base: LeadNotice) -> LeadNotice:
    code = (record.error_code or "review").split(".", 1)[0]
    thread = record.progress.discord_thread_id
    return replace(
        base,
        key=f"review:{record.id}:{code}",
        headline="A lead waits for a person's review.",
        action=(
            "Ask Daimon in the lead's thread to review it."
            if thread
            else "Run /leads in the sales channel, then ask Daimon to review it."
        ),
        facts=(review_words(record.error_code),),
        link=(
            ("Open the lead's thread", f"https://discord.com/channels/{config.guild_id}/{thread}")
            if thread
            else None
        ),
        channel_id=record.destination.channel_id if record.destination else config.channel_id,
    )


async def _failing(session: AsyncSession, tenant_id: UUID, since: datetime) -> bool:
    """Whether the last two finished runs both failed.

    A run is an execution that scanned the mailbox (every run starts with a resume). It
    failed when its scan failed or a submit in it was refused for a reason the agent did
    not cause. A scan still running is not finished.
    """
    scans = (
        await session.execute(
            select(
                LeadMailboxScanRecord.execution_id,
                func.bool_or(LeadMailboxScanRecord.state == "failed"),
            )
            .where(
                LeadMailboxScanRecord.tenant_id == tenant_id,
                LeadMailboxScanRecord.execution_id.is_not(None),
                LeadMailboxScanRecord.started_at > since,
                LeadMailboxScanRecord.state.in_(("completed", "failed")),
            )
            .group_by(LeadMailboxScanRecord.execution_id)
            .order_by(func.max(LeadMailboxScanRecord.started_at).desc())
            .limit(2)
        )
    ).all()
    if len(scans) < 2:
        return False
    refused = set(
        await session.scalars(
            select(LeadIntakeFailure.execution_id).where(
                LeadIntakeFailure.tenant_id == tenant_id,
                LeadIntakeFailure.execution_id.in_([run for run, _ in scans]),
                LeadIntakeFailure.reason.not_in(_AGENT_SLIPS),
            )
        )
    )
    return all(failed or run in refused for run, failed in scans)


async def _clear_episode(
    sessions: async_sessionmaker[AsyncSession], tenant_id: UUID, kind: str
) -> None:
    """An episode ended: the next one is told again."""
    async with sessions() as session, session.begin():
        await session.execute(
            delete(LeadIntakeNotice).where(
                LeadIntakeNotice.tenant_id == tenant_id, LeadIntakeNotice.key.like(f"{kind}:%")
            )
        )


async def _tenant_notices(
    sessions: async_sessionmaker[AsyncSession],
    store: IntakeStore,
    now: datetime,
    told: Callable[[str, tuple[str, ...]], bool],
) -> list[LeadNotice]:
    """The tenant's due notices; `told` says a notice reached each of its recipients."""
    tenant_id = store.tenant_id
    config, _ = await store.configuration()
    policy = await store.policy()
    async with sessions() as session:
        recipients = await _recipients(session, tenant_id, config, policy)
        if not recipients:
            return []
        rows = (
            await session.execute(
                select(LeadIntakeRecord.id, LeadIntakeRecord.status).where(
                    LeadIntakeRecord.tenant_id == tenant_id,
                    LeadIntakeRecord.expires_at > now,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                    or_(
                        and_(LeadIntakeRecord.status == "rejected", LeadIntakeRecord.needs_person),
                        LeadIntakeRecord.status == "review",
                    ),
                )
            )
        ).all()
        late = await session.scalar(
            select(func.count()).where(
                LeadMailboxMessageRecord.tenant_id == tenant_id,
                LeadMailboxMessageRecord.disposition == "discovered",
                LeadMailboxMessageRecord.expires_at > now,
                LeadMailboxMessageRecord.discovered_at < now - UNDECIDED_AFTER,
            )
        )
        failing = await _failing(session, tenant_id, now - RUN_LOOKBACK)
    base = LeadNotice(tenant_id, config.guild_id, "", recipients, "", "")
    notices: list[LeadNotice] = []
    for identity, status in rows:
        if status == "rejected" and told(f"held:{identity}", recipients):
            continue  # nothing to decrypt for a mail everyone was told about
        try:
            record = await store.get(identity)
        except Exception as exc:  # one unreadable record never stops the rest
            log.warning("lead_intake.notice_record_unreadable", err_type=type(exc).__name__)
            continue
        if record.submission is not None:
            notices.append(
                _review_notice(record, config, base)
                if status == "review"
                else _held_notice(record, base)
            )
    if late:
        notices.append(
            replace(
                base,
                key="undecided:open",
                headline=f"{late} mail(s) have waited over 3 hours without a decision.",
                action="Check that the lead intake routine runs; no mail is lost meanwhile.",
            )
        )
    else:
        await _clear_episode(sessions, tenant_id, "undecided")
    if failing:
        notices.append(
            replace(
                base,
                key="failing:open",
                headline="The last two lead intake runs failed.",
                action="Check the routine's runs; the mail waits and is not lost.",
                failure=True,
            )
        )
    else:
        await _clear_episode(sessions, tenant_id, "failing")
    return notices


async def due_lead_notices(
    sessions: async_sessionmaker[AsyncSession], fernet: MultiFernet, *, now: datetime
) -> list[LeadNotice]:
    """Every notice some recipient has not had yet, across configured intakes."""
    async with sessions() as session:
        tenants = list(await session.scalars(select(LeadIntakeConfig.tenant_id)))
    notices: list[LeadNotice] = []
    for tenant_id in tenants:
        async with sessions() as session:
            claims: dict[str, tuple[str, datetime]] = {
                key: (state, at)
                for key, state, at in (
                    await session.execute(
                        select(
                            LeadIntakeNotice.key,
                            LeadIntakeNotice.state,
                            LeadIntakeNotice.updated_at,
                        ).where(LeadIntakeNotice.tenant_id == tenant_id)
                    )
                ).tuples()
            }

        def settled(key: str, claims: dict[str, tuple[str, datetime]] = claims) -> bool:
            state, at = claims.get(key, ("", now))
            return state in ("sent", "refused") or (state == "sending" and at > now - STALE_SENDING)

        def told(
            key: str, recipients: tuple[str, ...], settled: Callable[[str], bool] = settled
        ) -> bool:
            return all(settled(f"{key}:{r}") for r in recipients)

        try:
            found = await _tenant_notices(
                sessions, IntakeStore(sessions, fernet, tenant_id), now, told
            )
        except Exception as exc:  # one tenant failing never stops the others
            log.warning("lead_intake.notice_tenant_failed", err_type=type(exc).__name__)
            continue
        for notice in found:
            waiting = tuple(r for r in notice.recipient_ids if not settled(f"{notice.key}:{r}"))
            if waiting:
                notices.append(replace(notice, recipient_ids=waiting))
    return notices


async def claim_delivery(
    sessions: async_sessionmaker[AsyncSession], notice: LeadNotice, recipient: str, now: datetime
) -> bool:
    """Whether this poll owns the delivery: no claim yet, or one a dead process left."""
    async with sessions() as session, session.begin():
        claimed = await session.scalar(
            insert(LeadIntakeNotice)
            .values(
                tenant_id=notice.tenant_id,
                key=f"{notice.key}:{recipient}",
                state="sending",
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=["tenant_id", "key"],
                set_={"updated_at": now},
                where=(LeadIntakeNotice.state == "sending")
                & (LeadIntakeNotice.updated_at < now - STALE_SENDING),
            )
            .returning(LeadIntakeNotice.key)
        )
    return claimed is not None


async def settle_delivery(
    sessions: async_sessionmaker[AsyncSession], notice: LeadNotice, recipient: str, outcome: Outcome
) -> None:
    """Record a delivery's outcome; a retry frees the claim for the next poll."""
    where = (
        LeadIntakeNotice.tenant_id == notice.tenant_id,
        LeadIntakeNotice.key == f"{notice.key}:{recipient}",
    )
    async with sessions() as session, session.begin():
        if outcome == "retry":
            await session.execute(delete(LeadIntakeNotice).where(*where))
        else:
            await session.execute(
                update(LeadIntakeNotice)
                .where(*where)
                .values(state=outcome, updated_at=datetime.now(UTC))
            )


async def poll_lead_notices_once(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: SendNotice,
    *,
    now: datetime,
) -> int:
    """Deliver each due notice to each recipient not yet told; how many deliveries landed."""
    sent = 0
    for notice in await due_lead_notices(sessions, fernet, now=now):
        for recipient in notice.recipient_ids:
            if not await claim_delivery(sessions, notice, recipient, now):
                continue
            try:
                outcome = await send(notice, recipient)
            except Exception as exc:  # one delivery failing never stops the rest
                log.warning("lead_intake.notice_send_failed", err_type=type(exc).__name__)
                outcome = "retry"
            await settle_delivery(sessions, notice, recipient, outcome)
            sent += outcome == "sent"
    async with sessions() as session, session.begin():
        await session.execute(
            delete(LeadIntakeNotice).where(LeadIntakeNotice.created_at < now - timedelta(days=90))
        )
    return sent


async def run_lead_notice_poller(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: SendNotice,
    *,
    should_stop: Callable[[], bool],
    interval_s: float = POLL_INTERVAL_S,
) -> None:
    """Poll until `should_stop`; a failed poll is logged and the next one runs."""
    while not should_stop():
        try:
            await poll_lead_notices_once(sessions, fernet, send, now=datetime.now(UTC))
        except Exception as exc:  # poller boundary
            log.warning("lead_intake.notice_poll_failed", err_type=type(exc).__name__)
        await asyncio.sleep(interval_s)
