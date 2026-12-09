"""Cards Daimon answers itself in the web chat: a host call's Approve/Deny, a switch's Confirm.

Raised from the MCP process's notice and pressed here, through the same core presses
as Discord, Slack and Teams (requester, message id, tenant, admin recheck). An approved
call has no wake poller on the web: the press's own reply is the wake turn.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

import structlog
from daimon.adapters.web.cards import CardChoice
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.core import host_calls
from daimon.core.config import Settings
from daimon.core.described.presentation import PRESENTATIONS, Presentation
from daimon.core.described.shape import Described
from daimon.core.described.table import TABLE
from daimon.core.stores import host_call_cards
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import WebApprovalCard, WebCard, WebMessageRow, WebThreadRow
from daimon.core.stores.web_notices import WebControlNotice
from daimon.core.turn.deps import TurnDeps
from daimon.core.web_identity import thread_key
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Presentations = Mapping[tuple[str, str | None], Presentation]

log = structlog.get_logger(__name__)

PREFIXES: Final = ("hcc:", "bsw:")
NOT_YOURS: Final = "Only the person who asked can answer this."
UNAVAILABLE: Final = "This card is unavailable. Ask again to redo it."
#: A fact with a label, "Notebook: q3-forecast": a short label on one line, then its value.
_LABELLED: Final = re.compile(r"[^:\n`]{1,40}: \S")


def approval_card(notice: WebControlNotice) -> WebApprovalCard:
    """The card the web app shows for `notice`, waiting for its answer. A first line with
    no label is the consequence ("Anyone with the link can open it."), shown on its own
    above the facts; the rest are the facts, one each, as the chat apps show them."""
    facts = notice.details
    plain = bool(facts) and "\n" not in facts[0] and not _LABELLED.match(facts[0])
    return WebApprovalCard(
        id=notice.card_id,
        state="pending",
        title=notice.title,
        consequence=facts[0] if plain else None,
        details=facts[1:] if plain else facts,
        footer=notice.footer,
    )


class ControlRefused(Exception):
    """The press closed nothing; the message says why."""


@dataclass(frozen=True)
class ControlAnswered:
    """A closing press: the message showing the settled card, and the agent whose wake
    turn runs the approved call (None when nothing waits)."""

    message: WebMessageRow | None
    wake_agent: str | None
    #: The wake turn's first words to the agent.
    seed: str = host_calls.WAKE_SEED


def is_control_card(card_id: str) -> bool:
    return card_id.startswith(PREFIXES)


def _thread_uuid(thread_key: str) -> uuid.UUID | None:
    try:
        return uuid.UUID(thread_key.removeprefix("web:"))
    except ValueError:
        return None


async def show_card(
    sessionmaker: async_sessionmaker[AsyncSession],
    lifecycle_of: Callable[[uuid.UUID], WebTurnLifecycle | None],
    thread_id: uuid.UUID,
    card: WebCard,
) -> None:
    """Show `card` in the thread's running reply, or on its last reply."""
    lifecycle = lifecycle_of(thread_id)
    if lifecycle is not None and not lifecycle.finished:
        await lifecycle.raise_card(card)
        return
    async with sessionmaker.begin() as session:
        reply = await chat_store.get_last_reply(session, thread_id=thread_id)
        if reply is not None and reply.blocks.card is None:
            await chat_store.update_blocks(
                session, message_id=reply.id, blocks=reply.blocks.model_copy(update={"card": card})
            )


class WebControlCards:
    """Raises and answers this process's call and switch cards."""

    def __init__(
        self,
        settings: Settings,
        deps: TurnDeps,
        lifecycle_of: Callable[[uuid.UUID], WebTurnLifecycle | None],
        *,
        table: Mapping[str, Described] = TABLE,
        presentations: Presentations = PRESENTATIONS,
    ) -> None:
        """`table` and `presentations` are what the press checks an owner card against and
        wakes with; only tests pass them (`press_host_call`)."""
        self._settings = settings
        self._deps = deps
        self._lifecycle_of = lifecycle_of
        self._table = table
        self._presentations = presentations

    async def raise_card(self, notice: WebControlNotice) -> None:
        thread_id = _thread_uuid(notice.thread_id)
        if thread_id is None or not is_control_card(notice.card_id):
            return
        card = approval_card(notice)
        await show_card(self._deps.sessionmaker, self._lifecycle_of, thread_id, card)
        log.info("web.control_card.raised")

    async def answer(
        self,
        *,
        thread: WebThreadRow,
        card_id: str,
        clicker: str,
        is_admin: bool,
        choice: CardChoice,
    ) -> ControlAnswered:
        """Press the card for `clicker`; raises `ControlRefused` when it closes nothing."""
        try:
            kind, raw = card_id.split(":", 1)
            record = uuid.UUID(raw)
        except ValueError:
            raise ControlRefused(UNAVAILABLE) from None
        if choice == "always":
            raise ControlRefused(UNAVAILABLE)

        async def current_admin(user_id: str) -> bool:
            # The web session's role, read for this request.
            return user_id == clicker and is_admin

        now = datetime.now(UTC)
        deps = self._deps
        approved = choice == "approve"
        wake_agent: str | None = None
        seed = host_calls.WAKE_SEED
        if kind == "hcc":
            async with deps.sessionmaker() as session:
                row = await host_call_cards.get_card(
                    session, tenant_id=thread.tenant_id, card_id=record
                )
            if row is None or row.thread_id != thread_key(thread.id):
                # Pressed from another chat: its wake would run in the wrong thread.
                raise ControlRefused(NOT_YOURS)
            press = await host_calls.press_host_call(
                sessionmaker=deps.sessionmaker,
                settings=self._settings,
                platform="web",
                tenant_id=thread.tenant_id,
                card_id=record,
                action="approve" if approved else "deny",
                clicker=clicker,
                message_id=card_id,
                current_admin=current_admin,
                now=now,
                queue_wake=False,
                table=self._table,
                presentations=self._presentations,
            )
            if press is None or not press.closed:
                raise ControlRefused(NOT_YOURS if press is None else press.text)
            text, settled, seed = press.text, press.approved, press.seed
            wake_agent = row.executing_ma_agent_id if press.approved else None
        elif kind == "bsw":
            # Switches apply at once now: an older card only closes as expired.
            text, settled = host_calls.EXPIRED_TEXT, False
        else:
            raise ControlRefused(NOT_YOURS)
        log.info("web.control_card.answered", kind=kind, settled=settled)
        message = await self._settle(thread.id, card_id, text, approved=settled)
        return ControlAnswered(message=message, wake_agent=wake_agent, seed=seed)

    async def _settle(
        self, thread_id: uuid.UUID, card_id: str, text: str, *, approved: bool
    ) -> WebMessageRow | None:
        """Show the card as answered, with what happened in its footer."""
        async with self._deps.sessionmaker.begin() as session:
            message = await chat_store.get_card_message(
                session, thread_id=thread_id, card_id=card_id
            )
            card = None if message is None else message.blocks.card
            if message is None or not isinstance(card, WebApprovalCard):
                return None
            settled = card.model_copy(
                update={"state": "approved" if approved else "denied", "footer": text}
            )
            blocks = message.blocks.model_copy(update={"card": settled})
            await chat_store.update_blocks(session, message_id=message.id, blocks=blocks)
            return message.model_copy(update={"blocks": blocks})
