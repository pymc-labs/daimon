"""Lead intake tells a person itself: mail a person must see, a lead waiting for review,
mail undecided for hours, and failing runs.

The chat adapter that serves lead intake's server runs `run_lead_notice_poller`. Each poll
reads every configured intake and delivers each due notice to each recipient once:

- A delivery is claimed per notice and recipient before it is sent (`sending`), and marked
  `sent` or `refused` after. A claim left `sending` by a process that died is taken again
  after `STALE_SENDING`, so a crash can repeat a notice but never loses one.
- A recipient who cannot get it (not a member, DMs closed, cannot read the sales channel)
  is `refused` and not tried again; any other failure frees the claim for the next poll.
- Late mail and failing runs are episodes, told once each and cleared when they end. A
  bound workflow's failing runs are not told here: its own failure card tells them.
- One tenant, record or delivery failing never stops the others.

Recipients are the policy's owners, else the owner of the bound routine or workflow. A
notice names no mail text: what happened, what to do, a fact in words and a link.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Final
from uuid import UUID

import structlog
from cryptography.fernet import MultiFernet
from daimon.core.lead_intake import SERVICE_HOLD_REASONS, IntakeConfig, IntakeRecord
from daimon.core.stores import lead_intake_notices as data
from daimon.core.stores.direct_messages import dm_enabled
from daimon.core.stores.lead_intake import IntakeStore
from daimon.core.stores.lead_intake_notices import Outcome
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

POLL_INTERVAL_S: Final = 60.0
#: How long mail may wait undecided before a person is told.
UNDECIDED_AFTER: Final = timedelta(hours=3)
#: The most recent held or review leads read per tenant and poll.
_CANDIDATES: Final = 200

#: A review reason, in words a person reads; a code never reaches the card.
_REVIEW_WORDS: Final[dict[str, str]] = {
    "identity_review": "Its sender or company could not be confirmed for HubSpot.",
    "orphan_opportunity_review": "HubSpot already has deals that may be this one.",
    "opportunity_ambiguous": "HubSpot already has deals that may be this one.",
    "company_ambiguous": "HubSpot has more than one company that may be this one.",
    "uncertain_write": "A post or a record may already exist and needs checking.",
    "deal_not_made": "The deal another tool makes for each post did not appear.",
    "route_channel_refused": "Daimon may not post in its team's channel.",
    "earlier_thread_unreachable": (
        "It is another mail from the sender of an earlier lead, whose thread Daimon cannot "
        "reach. The mail is still in the inbox."
    ),
}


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
        headline=(
            "An enquiry for another team waits for a person's review."
            if record.route
            else "A lead waits for a person's review."
        ),
        action=(
            "Ask Daimon in its thread to review it."
            if thread
            else "Run /leads in its channel, then ask Daimon to review it."
        ),
        facts=(review_words(record.error_code),),
        link=(
            ("Open the lead's thread", f"https://discord.com/channels/{config.guild_id}/{thread}")
            if thread
            else None
        ),
        channel_id=record.destination.channel_id if record.destination else config.channel_id,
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
    await data.date_undated(sessions, tenant_id, now)
    async with sessions() as session:
        recipients = await data.recipients(session, tenant_id, config, policy)
        rows = await data.candidates(session, tenant_id, now)
        late = await data.late_mail(session, tenant_id, now, UNDECIDED_AFTER)
        # Only a routine's fires are judged here. A workflow's failed run tells the same
        # people itself, on the first failure of a streak (`queue_failure_notice`).
        failing = (
            await data.failing(session, tenant_id, now) if config.workflow_id is None else False
        )
        # The workspace's own switch for private messages, as routine owner notices obey it:
        # nothing is claimed while it is off, so the notices go out once it is on.
        dms = await dm_enabled(session, tenant_id=tenant_id)
    if not late:
        await data.clear_episode(sessions, tenant_id, "undecided")
    if failing is False:
        await data.clear_episode(sessions, tenant_id, "failing")
    if not recipients or not dms:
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
                action=(
                    "Check that the lead intake workflow runs; no mail is lost meanwhile."
                    if config.workflow_id is not None
                    else "Check that the lead intake routine runs; no mail is lost meanwhile."
                ),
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
    notices: list[LeadNotice] = []
    for tenant_id in await data.configured_tenants(sessions):
        claims = await data.deliveries(sessions, tenant_id)

        def settled(key: str, claims: dict[str, tuple[str, datetime]] = claims) -> bool:
            state, at = claims.get(key, ("", now))
            return state in ("sent", "refused") or (
                state == "sending" and at > now - data.STALE_SENDING
            )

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


async def _deliver(
    sessions: async_sessionmaker[AsyncSession], send: SendNotice, notice: LeadNotice, recipient: str
) -> bool:
    """Claim, send and settle one delivery; whether it landed."""
    key = f"{notice.key}:{recipient}"
    token = await data.claim_delivery(sessions, notice.tenant_id, key)
    if token is None:
        return False
    try:
        outcome = await send(notice, recipient)
    except Exception as exc:
        log.warning("lead_intake.notice_send_failed", err_type=type(exc).__name__)
        outcome = "retry"
    await data.settle_delivery(sessions, notice.tenant_id, key, token, outcome)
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
    await data.purge_deliveries(sessions, now)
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
