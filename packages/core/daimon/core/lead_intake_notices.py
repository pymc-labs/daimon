"""Lead intake tells a person itself: mail a person must see, a lead waiting for review,
mail undecided for hours and two failed runs in a row.

The chat adapter that serves lead intake's server runs `run_lead_notice_poller`. Each poll
reads every configured intake, claims each notice's key before sending it (so it goes once,
whichever replica polls), and frees the claim when nobody got it, so the next poll tries
again. Recipients are the policy's owners, else the owner of the bound routine. A notice
names no mail text: what happened, what to do, and where to look.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final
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
    Routine,
)
from daimon.core.lead_intake import IntakeConfig, IntakePolicy, IntakeRecord
from daimon.core.stores.lead_intake import IntakeStore
from sqlalchemy import delete, func, select, true, union_all
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

POLL_INTERVAL_S: Final = 60.0
#: How long mail may wait undecided before a person is told.
UNDECIDED_AFTER: Final = timedelta(hours=3)
#: Notices look back this far, so a deploy never tells about old history.
LOOKBACK: Final = timedelta(days=2)

#: A review reason, in words a person reads; a code never reaches the card.
_REVIEW_WORDS: Final[dict[str, str]] = {
    "identity_review": "Its sender or company could not be confirmed for HubSpot.",
    "orphan_opportunity_review": "HubSpot already has deals that may be this one.",
    "opportunity_ambiguous": "HubSpot already has deals that may be this one.",
    "company_ambiguous": "HubSpot has more than one company that may be this one.",
    "uncertain_write": "A post or a record may already exist and needs checking.",
}


@dataclass(frozen=True)
class LeadNotice:
    """One thing to tell: who, in which server, and the card's lines."""

    tenant_id: UUID
    guild_id: str
    key: str
    recipient_ids: tuple[str, ...]
    #: What happened, then what to do, then one fact per line.
    lines: tuple[str, ...]
    #: Something failed (an error card), rather than something to act on (a neutral card).
    failure: bool = False

    @property
    def text(self) -> str:
        return "\n".join(self.lines)


#: Sends a notice to each recipient; how many got it.
type SendNotice = Callable[[LeadNotice], Awaitable[int]]


def review_words(error_code: str | None) -> str:
    code = (error_code or "").split(".", 1)[0]
    return _REVIEW_WORDS.get(code, "It needs a person's check before CRM records are made.")


def _gmail_link(mailbox: str, message_id: str) -> str:
    return f"https://mail.google.com/mail/u/{mailbox}/#all/{message_id}"


async def _recipients(
    session: AsyncSession, tenant_id: UUID, config: IntakeConfig, policy: IntakePolicy
) -> tuple[str, ...]:
    if policy.owner_user_ids:
        return policy.owner_user_ids
    if config.routine_id is None:
        return ()
    owner = await session.scalar(
        select(Routine.created_by_user_id).where(
            Routine.id == config.routine_id, Routine.tenant_id == tenant_id
        )
    )
    return (owner,) if owner else ()


def _held_notice(record: IntakeRecord, config: IntakeConfig, base: LeadNotice) -> LeadNotice:
    submission = record.submission
    assert submission is not None
    lines = [
        "A mail in the shared inbox needs a person.",
        "Open it and act on it; lead intake leaves it unread in the inbox.",
        f"Why: {submission.reason or 'It needs a person.'}",
    ]
    if submission.source.kind == "gmail":
        lines.append(_gmail_link(config.gmail_mailbox, submission.source.message_id))
    return LeadNotice(
        base.tenant_id, base.guild_id, f"held:{record.id}", base.recipient_ids, tuple(lines)
    )


def _review_notice(record: IntakeRecord, config: IntakeConfig, base: LeadNotice) -> LeadNotice:
    lines = [
        "A lead waits for a person's review.",
        "Ask Daimon in the lead's thread to review it, with the records to use.",
        f"Why: {review_words(record.error_code)}",
    ]
    if record.progress.discord_thread_id:
        lines.append(
            f"https://discord.com/channels/{config.guild_id}/{record.progress.discord_thread_id}"
        )
    code = (record.error_code or "review").split(".", 1)[0]
    return LeadNotice(
        base.tenant_id,
        base.guild_id,
        f"review:{record.id}:{code}",
        base.recipient_ids,
        tuple(lines),
    )


async def _failing_streak(session: AsyncSession, tenant_id: UUID, since: datetime) -> UUID | None:
    """The latest run when it and the run before it both failed, else None.

    A run is an execution that scanned or submitted; it failed when a submit was refused or
    a scan failed in it.
    """
    activity = union_all(
        select(
            LeadIntakeFailure.execution_id.label("run"),
            LeadIntakeFailure.at.label("at"),
            true().label("failed"),
        ).where(
            LeadIntakeFailure.tenant_id == tenant_id,
            LeadIntakeFailure.execution_id.is_not(None),
            LeadIntakeFailure.at > since,
        ),
        select(
            LeadMailboxScanRecord.execution_id.label("run"),
            LeadMailboxScanRecord.started_at.label("at"),
            (LeadMailboxScanRecord.state == "failed").label("failed"),
        ).where(
            LeadMailboxScanRecord.tenant_id == tenant_id,
            LeadMailboxScanRecord.execution_id.is_not(None),
            LeadMailboxScanRecord.started_at > since,
        ),
    ).subquery()
    runs = (
        await session.execute(
            select(activity.c.run, func.bool_or(activity.c.failed))
            .group_by(activity.c.run)
            .order_by(func.max(activity.c.at).desc())
            .limit(2)
        )
    ).all()
    if len(runs) == 2 and all(failed for _, failed in runs):
        return runs[0][0]
    return None


async def due_lead_notices(
    sessions: async_sessionmaker[AsyncSession], fernet: MultiFernet, *, now: datetime
) -> list[LeadNotice]:
    """Every notice due now across configured intakes, claimed or not."""
    since = now - LOOKBACK
    notices: list[LeadNotice] = []
    async with sessions() as session:
        tenants = list(await session.scalars(select(LeadIntakeConfig.tenant_id)))
    for tenant_id in tenants:
        store = IntakeStore(sessions, fernet, tenant_id)
        try:
            config, _ = await store.configuration()
        except ValueError:
            continue
        policy = await store.policy()
        async with sessions() as session:
            recipients = await _recipients(session, tenant_id, config, policy)
            if not recipients:
                continue
            base = LeadNotice(tenant_id, config.guild_id, "", recipients, ())
            rows = list(
                await session.scalars(
                    select(LeadIntakeRecord.id).where(
                        LeadIntakeRecord.tenant_id == tenant_id,
                        LeadIntakeRecord.created_at > since,
                        LeadIntakeRecord.expires_at > now,
                        ((LeadIntakeRecord.status == "rejected") & LeadIntakeRecord.needs_person)
                        | (LeadIntakeRecord.status == "review"),
                    )
                )
            )
            undecided, oldest = (
                await session.execute(
                    select(func.count(), func.min(LeadMailboxMessageRecord.discovered_at)).where(
                        LeadMailboxMessageRecord.tenant_id == tenant_id,
                        LeadMailboxMessageRecord.disposition == "discovered",
                        LeadMailboxMessageRecord.expires_at > now,
                        LeadMailboxMessageRecord.discovered_at < now - UNDECIDED_AFTER,
                    )
                )
            ).one()
            streak = await _failing_streak(session, tenant_id, since)
        for identity in rows:
            record = await store.get(identity)
            if record.submission is None:
                continue
            if record.status == "review":
                notices.append(_review_notice(record, config, base))
            else:
                notices.append(_held_notice(record, config, base))
        if undecided and oldest is not None:
            notices.append(
                LeadNotice(
                    tenant_id,
                    config.guild_id,
                    f"undecided:{oldest.isoformat()}",
                    recipients,
                    (
                        f"{undecided} mail(s) have waited over 3 hours without a decision.",
                        "Check that the lead intake routine runs; no mail is lost meanwhile.",
                    ),
                )
            )
        if streak is not None:
            notices.append(
                LeadNotice(
                    tenant_id,
                    config.guild_id,
                    f"failing:{streak}",
                    recipients,
                    (
                        "The last two lead intake runs failed.",
                        "Check the routine's runs; the mail waits and is not lost.",
                    ),
                    failure=True,
                )
            )
    return notices


async def claim_notice(sessions: async_sessionmaker[AsyncSession], notice: LeadNotice) -> bool:
    """Whether this poll owns `notice`: False when it was claimed or sent before."""
    async with sessions() as session, session.begin():
        claimed = await session.scalar(
            insert(LeadIntakeNotice)
            .values(tenant_id=notice.tenant_id, key=notice.key, created_at=datetime.now(UTC))
            .on_conflict_do_nothing()
            .returning(LeadIntakeNotice.key)
        )
    return claimed is not None


async def release_notice(sessions: async_sessionmaker[AsyncSession], notice: LeadNotice) -> None:
    """Free a claim nobody received, so the next poll tries again."""
    async with sessions() as session, session.begin():
        await session.execute(
            delete(LeadIntakeNotice).where(
                LeadIntakeNotice.tenant_id == notice.tenant_id,
                LeadIntakeNotice.key == notice.key,
            )
        )


async def poll_lead_notices_once(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: SendNotice,
    *,
    now: datetime,
) -> int:
    """Send each due notice not sent before; how many went out."""
    sent = 0
    for notice in await due_lead_notices(sessions, fernet, now=now):
        if not await claim_notice(sessions, notice):
            continue
        try:
            delivered = await send(notice)
        except Exception:
            await release_notice(sessions, notice)
            raise
        if delivered:
            sent += 1
        else:
            await release_notice(sessions, notice)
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
