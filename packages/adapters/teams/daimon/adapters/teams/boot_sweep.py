"""Boot-time retirement of Teams turns the previous process left running.

Managed Agents keeps running (and billing) a turn whose render loop died with
its process. Before admitting a turn, this edits every known card to the
interrupted notice, clears the turn markers, interrupts the orphaned MA
sessions and retires the card intents. A card recorded as an answer or a notice
already shows how its turn ended and is not edited. No late answer is delivered. An intent
whose post never returned an id is looked up by its Cancel key with `find_card`
(Graph, so channel threads only); one not found is retired with a log line, its
card (if any) left frozen. Sends use the SDK's
default service URL. Single-process, like Slack's sweep: a live sibling's
marker looks like a crash's leftover, so gate on an owner id before scaling out.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime

import structlog
from anthropic import AsyncAnthropic
from daimon.adapters.teams import card
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS, TeamsSender
from daimon.core.stores.agent_posts import get_post
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.thread_sessions import list_orphaned_turns
from daimon.core.stores.turn_card_intents import (
    list_recoverable_turn_card_intents,
    retire_turn_card_intent,
)
from daimon.core.teams_threads import conversation_of
from daimon.core.turn.bookkeeping import retire_orphan_marker
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

# A card intent whose post returned no id -> the card's message id, if it can be found.
CardFinder = Callable[[TurnCardIntentRow], Awaitable[str | None]]


async def _interrupt_card(
    sender: TeamsSender,
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    conversation_id: str,
    message_id: str,
) -> None:
    """Edit the card to the interrupted notice unless it is recorded as showing its outcome.

    The turn records each message's role (`TeamsTurnLifecycle`). A card with no record, or
    none of its role, counts as still live: that record is best effort.
    """
    async with sessionmaker() as session:
        post = await get_post(
            session,
            tenant_id=tenant_id,
            platform="teams",
            channel_id=conversation_of(conversation_id),
            message_id=message_id,
        )
    if post is not None and post.role in ("answer", "notice"):
        log.info("teams.turn.orphan_card_ended", message_id=message_id, role=post.role)
        return
    notice = card.notice_card(card.INTERRUPTED_NOTICE)
    notice.id = message_id
    try:
        await sender.send(conversation_id, notice, service_url=None)
    except TEAMS_SEND_ERRORS as err:
        # Deleted message, removed bot: the row is retired either way.
        log.warning("teams.turn.orphan_edit_failed", message_id=message_id, error=str(err))


async def retire_orphaned_turns(
    *,
    anthropic: AsyncAnthropic,
    sessionmaker: async_sessionmaker[AsyncSession],
    sender: TeamsSender,
    now: datetime,
    find_card: CardFinder | None = None,
) -> None:
    """Interrupt every live card, marker and MA turn the previous process left behind."""
    async with sessionmaker() as session:
        orphans = await list_orphaned_turns(session, platform="teams")
        intents = await list_recoverable_turn_card_intents(session, platform="teams")
    if orphans or intents:
        log.info("teams.turn.orphans_found", markers=len(orphans), intents=len(intents))

    handled: set[str] = set()
    for row in orphans:
        message_id = row.active_turn_message_id
        if message_id is None:  # pragma: no cover - list_orphaned_turns filters this out
            continue
        conversation_id = row.active_turn_channel_id or row.thread_id
        await _interrupt_card(
            sender,
            sessionmaker,
            tenant_id=row.tenant_id,
            conversation_id=conversation_id,
            message_id=message_id,
        )
        handled.add(message_id)
        await retire_orphan_marker(sessionmaker, anthropic, row, platform="teams")
        started = row.active_turn_started_at
        log.info(
            "teams.turn.orphan_retired",
            thread_id=row.thread_id,
            message_id=message_id,
            frozen_for_s=None if started is None else (now - started).total_seconds(),
        )

    for intent in intents:
        found = None
        if intent.message_id is None and find_card is not None:
            found = await find_card(intent)
        if intent.message_id is None and found is None:
            log.info("teams.turn_card_intent.unposted", intent_id=str(intent.id))
        elif (message_id := intent.message_id or found) and message_id not in handled:
            await _interrupt_card(
                sender,
                sessionmaker,
                tenant_id=intent.tenant_id,
                conversation_id=intent.channel_id or intent.thread_id,
                message_id=message_id,
            )
        async with sessionmaker.begin() as session:
            await retire_turn_card_intent(
                session, id=intent.id, expected_message_id=intent.message_id
            )
