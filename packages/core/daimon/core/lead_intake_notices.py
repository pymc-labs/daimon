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
from uuid import UUID, uuid4

import structlog
from cryptography.fernet import MultiFernet
from daimon.core._models import (
    LeadIntakeConfig,
    LeadIntakeExecution,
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
from sqlalchemy import and_, delete, exists, false, func, or_, select, true, union_all, update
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
#: How long a scan may run: one still running after its fire ended and this long after it
#: started died with its process. The longest Gmail scan is far shorter.
SCAN_GRACE: Final = timedelta(minutes=30)
#: The most recent held or review leads read per tenant and poll.
_CANDIDATES: Final = 200

#: Refusals the agent caused (a draft it can fix): they do not make a run a failure.
_AGENT_SLIPS: Final = frozenset(
    {
        "classification_unknown",
        "draft_invalid",
        "intake_busy",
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
        # The mailbox's readers are its sales channel's, as for any unclassified mail.
        channel_id=record.destination.channel_id if record.destination else None,
    )


def _review_notice(record: IntakeRecord, config: IntakeConfig, base: LeadNotice) -> LeadNotice:
    thread = record.progress.discord_thread_id
    return replace(
        base,
        # Once per lead: whoever reviews it sees every later reason in the thread.
        key=f"review:{record.id}",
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


async def _failing(session: AsyncSession, tenant_id: UUID, now: datetime) -> bool | None:
    """Whether the last two finished runs both failed; None while the latest is unresolved.

    A run is a routine fire that scanned, submitted or was refused (a workflow run's lanes
    are not judged here). It is finished once its execution grant is gone: the fire ended.
    It failed when a scan of it failed or was left running past `SCAN_GRACE`, or it was
    refused for a reason the agent did not cause and recorded no mail. While either of the
    last two runs has a scan that may still be finishing, nothing is judged and an episode
    stays as it is.
    """
    since = now - RUN_LOOKBACK
    activity = union_all(
        select(
            LeadMailboxScanRecord.execution_id.label("run"),
            LeadMailboxScanRecord.started_at.label("at"),
            # A scan still running well after its run ended died with its process.
            (
                (LeadMailboxScanRecord.state == "failed")
                | (
                    (LeadMailboxScanRecord.state == "running")
                    & (LeadMailboxScanRecord.started_at < now - SCAN_GRACE)
                )
            ).label("broke"),
            false().label("refused"),
            false().label("recorded"),
            (
                (LeadMailboxScanRecord.state == "running")
                & (LeadMailboxScanRecord.started_at >= now - SCAN_GRACE)
            ).label("unsure"),
        ).where(
            LeadMailboxScanRecord.tenant_id == tenant_id,
            LeadMailboxScanRecord.execution_id.is_not(None),
            LeadMailboxScanRecord.started_at > since,
        ),
        select(
            LeadIntakeFailure.execution_id,
            LeadIntakeFailure.at,
            false(),
            LeadIntakeFailure.reason.not_in(_AGENT_SLIPS),
            false(),
            false(),
        ).where(
            LeadIntakeFailure.tenant_id == tenant_id,
            LeadIntakeFailure.routine_id.is_not(None),
            LeadIntakeFailure.execution_id.is_not(None),
            LeadIntakeFailure.at > since,
        ),
        select(
            LeadIntakeRecord.execution_id,
            LeadIntakeRecord.created_at,
            false(),
            false(),
            true(),
            false(),
        ).where(
            LeadIntakeRecord.tenant_id == tenant_id,
            LeadIntakeRecord.execution_id.is_not(None),
            LeadIntakeRecord.created_at > since,
        ),
    ).subquery()
    runs = (
        await session.execute(
            select(
                func.bool_or(activity.c.broke)
                | (func.bool_or(activity.c.refused) & ~func.bool_or(activity.c.recorded)),
                func.bool_or(activity.c.unsure),
            )
            .where(
                ~exists().where(
                    LeadIntakeExecution.tenant_id == tenant_id,
                    LeadIntakeExecution.id == activity.c.run,
                    LeadIntakeExecution.expires_at > now,
                )
            )
            .group_by(activity.c.run)
            .order_by(func.max(activity.c.at).desc())
            .limit(2)
        )
    ).all()
    if any(unsure for _, unsure in runs):
        return None
    return len(runs) == 2 and all(failed for failed, _ in runs)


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
    async with sessions() as session, session.begin():
        # A row an older release wrote has no time: its three hours start when first seen.
        await session.execute(
            update(LeadMailboxMessageRecord)
            .where(
                LeadMailboxMessageRecord.tenant_id == tenant_id,
                LeadMailboxMessageRecord.disposition == "discovered",
                LeadMailboxMessageRecord.discovered_at.is_(None),
            )
            .values(discovered_at=now)
        )
    async with sessions() as session:
        recipients = await _recipients(session, tenant_id, config, policy)
        rows = (
            await session.execute(
                select(LeadIntakeRecord.id, LeadIntakeRecord.status)
                .where(
                    LeadIntakeRecord.tenant_id == tenant_id,
                    LeadIntakeRecord.expires_at > now,
                    LeadIntakeRecord.encrypted_payload.is_not(None),
                    or_(
                        and_(LeadIntakeRecord.status == "rejected", LeadIntakeRecord.needs_person),
                        LeadIntakeRecord.status == "review",
                    ),
                )
                .order_by(LeadIntakeRecord.created_at.desc())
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
        failing = await _failing(session, tenant_id, now)
    if not late:
        await _clear_episode(sessions, tenant_id, "undecided")
    if failing is False:
        await _clear_episode(sessions, tenant_id, "failing")
    if not recipients:
        return []
    base = LeadNotice(tenant_id, config.guild_id, "", recipients, "", "")
    notices: list[LeadNotice] = []
    # Ids alone are read first: only what someone has not been told is decrypted, at most
    # `_CANDIDATES` a poll, so an old one is never crowded out by newer ones already told.
    untold = [
        (identity, status)
        for identity, status in rows
        if not told(f"{'held' if status == 'rejected' else 'review'}:{identity}", recipients)
    ][:_CANDIDATES]
    for identity, status in untold:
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
    sessions: async_sessionmaker[AsyncSession], notice: LeadNotice, recipient: str
) -> UUID | None:
    """The token of this poll's claim on the delivery, or None when another holds it.

    A claim is taken when there is none, or when a `sending` claim is stale (its process
    died); the time is the claim's own, so a long poll never makes a fresh claim stale.
    """
    now, token = datetime.now(UTC), uuid4()
    async with sessions() as session, session.begin():
        claimed = await session.scalar(
            insert(LeadIntakeNotice)
            .values(
                tenant_id=notice.tenant_id,
                key=f"{notice.key}:{recipient}",
                state="sending",
                owner_token=token,
                created_at=now,
                updated_at=now,
            )
            .on_conflict_do_update(
                index_elements=["tenant_id", "key"],
                set_={"updated_at": now, "owner_token": token},
                where=(LeadIntakeNotice.state == "sending")
                & (LeadIntakeNotice.updated_at < now - STALE_SENDING),
            )
            .returning(LeadIntakeNotice.key)
        )
    return token if claimed is not None else None


async def settle_delivery(
    sessions: async_sessionmaker[AsyncSession],
    notice: LeadNotice,
    recipient: str,
    token: UUID,
    outcome: Outcome,
) -> None:
    """Record a delivery's outcome under the claim's token; a retry frees the claim.

    A holder whose claim was taken over settles nothing.
    """
    where = (
        LeadIntakeNotice.tenant_id == notice.tenant_id,
        LeadIntakeNotice.key == f"{notice.key}:{recipient}",
        LeadIntakeNotice.owner_token == token,
        LeadIntakeNotice.state == "sending",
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


async def _deliver(
    sessions: async_sessionmaker[AsyncSession], send: SendNotice, notice: LeadNotice, recipient: str
) -> bool:
    """Claim, send and settle one delivery; whether it landed."""
    token = await claim_delivery(sessions, notice, recipient)
    if token is None:
        return False
    try:
        outcome = await send(notice, recipient)
    except Exception as exc:
        log.warning("lead_intake.notice_send_failed", err_type=type(exc).__name__)
        outcome = "retry"
    await settle_delivery(sessions, notice, recipient, token, outcome)
    return outcome == "sent"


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
            try:
                sent += await _deliver(sessions, send, notice, recipient)
            except Exception as exc:  # one delivery failing never stops the rest
                log.warning("lead_intake.notice_delivery_failed", err_type=type(exc).__name__)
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
