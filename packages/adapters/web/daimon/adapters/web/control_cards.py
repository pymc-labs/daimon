"""Cards Daimon answers itself in the web chat: a host call's Approve/Deny, a switch's Confirm.

Raised from the MCP process's notice and pressed here, through the same core presses
as Discord, Slack and Teams (requester, message id, tenant, admin recheck). An approved
call has no wake poller on the web: the press's own reply is the wake turn.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Final

import structlog
from daimon.adapters.web.cards import CardChoice
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.core import host_calls
from daimon.core.config import Settings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.features.snapshot import deployment_on
from daimon.core.stores import host_call_cards
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import WebApprovalCard, WebCard, WebMessageRow, WebThreadRow
from daimon.core.stores.web_notices import WebControlNotice
from daimon.core.turn.deps import TurnDeps
from daimon.core.web_identity import thread_key
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

PREFIXES: Final = ("hcc:", "bsw:")
NOT_YOURS: Final = "Only the person who asked can answer this."
UNAVAILABLE: Final = "This card is unavailable. Ask again to redo it."
#: A call's status once a person answered it, and how its card reads then.
_ANSWERED: Final = {
    "denied": False, "approved": True, "executing": True, "applied": True, "failed": True,
}  # fmt: skip


class ControlRefused(Exception):
    """The press closed nothing; the message says why."""


@dataclass(frozen=True)
class ControlAnswered:
    """A closing press: the message showing the settled card, and the wake whose turn runs
    the approved call `call_id` (None when nothing waits)."""

    message: WebMessageRow | None
    follow_up: ContinuationRequest | None
    call_id: uuid.UUID | None = None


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


async def close_unrun(
    sessionmaker: async_sessionmaker[AsyncSession], call_id: uuid.UUID, thread_id: uuid.UUID | None
) -> bool:
    """Close an approved call that never began, and its card with it, so that nothing runs it."""
    try:
        async with sessionmaker.begin() as session:
            closed = await host_call_cards.fail_approved(
                session, card_id=call_id, outcome=host_calls.NOT_RUN_TEXT
            )
            if closed and thread_id is not None:
                card_id = f"{PREFIXES[0]}{call_id}"
                await _write_card(
                    session, thread_id, card_id, host_calls.NOT_RUN_TEXT, approved=False
                )
    except Exception:
        log.exception("web.control_card.close_failed")
        return False
    if closed:
        log.info("web.control_card.not_run")
    return closed


async def close_all_unrun(sessionmaker: async_sessionmaker[AsyncSession]) -> int:
    """`close_unrun` for each call an earlier process left. Before requests are taken, no turn
    can begin one."""
    async with sessionmaker() as session:
        left = await host_call_cards.list_unbegun(session, platform="web")
    return sum([await close_unrun(sessionmaker, c.id, _thread_uuid(c.thread_id)) for c in left])


async def _write_card(
    session: AsyncSession,
    thread_id: uuid.UUID,
    card_id: str,
    text: str,
    *,
    approved: bool,
    won: bool = True,
) -> WebMessageRow | None:
    message = await chat_store.get_card_message(session, thread_id=thread_id, card_id=card_id)
    card = None if message is None else message.blocks.card
    if message is None or not isinstance(card, WebApprovalCard):
        return None
    if not won and card.state != "pending":
        return message
    settled = card.model_copy(
        update={"state": "approved" if approved else "denied", "footer": text}
    )
    blocks = message.blocks.model_copy(update={"card": settled})
    if won:
        await chat_store.update_blocks(session, message_id=message.id, blocks=blocks)
    return message.model_copy(update={"blocks": blocks})


class WebControlCards:
    """Raises and answers this process's call and switch cards."""

    def __init__(
        self,
        settings: Settings,
        deps: TurnDeps,
        lifecycle_of: Callable[[uuid.UUID], WebTurnLifecycle | None],
        spawn: Callable[[Coroutine[Any, Any, None]], asyncio.Task[None]],
    ) -> None:
        self._settings = settings
        self._deps = deps
        self._lifecycle_of = lifecycle_of
        self._spawn = spawn

    async def raise_card(self, notice: WebControlNotice) -> None:
        thread_id = _thread_uuid(notice.thread_id)
        if thread_id is None or not is_control_card(notice.card_id):
            return
        card = WebApprovalCard(
            id=notice.card_id,
            state="pending",
            title=notice.title,
            details=notice.details,
            footer=notice.footer,
        )
        await show_card(self._deps.sessionmaker, self._lifecycle_of, thread_id, card)
        log.info("web.control_card.raised")

    async def _answer(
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
        follow_up: ContinuationRequest | None = None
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
                # Off is a rollback: presses on cards already posted are refused too.
                enabled=deployment_on(self._settings, "host_call_gate", "web"),
                tenant_id=thread.tenant_id,
                card_id=record,
                action="approve" if approved else "deny",
                clicker=clicker,
                message_id=card_id,
                current_admin=current_admin,
                now=now,
                queue_wake=False,
            )
            if press is None or not press.closed:
                raise ControlRefused(NOT_YOURS if press is None else press.text)
            if not press.won and (earlier := await self._answered_before(thread, card_id, record)):
                return earlier
            text, settled = press.text, press.approved
            follow_up = host_calls.build_call_continuation(row) if press.approved else None
        elif kind == "bsw":
            # Switches apply at once now: an older card only closes as expired.
            text, settled = host_calls.EXPIRED_TEXT, False
        else:
            raise ControlRefused(NOT_YOURS)
        log.info("web.control_card.answered", kind=kind, settled=settled)
        try:
            message = await self._settle(thread.id, card_id, text, approved=settled)
        except Exception:
            if follow_up is not None:
                await self.close_unrun(record, thread.id)
            raise
        return ControlAnswered(
            message=message,
            follow_up=follow_up,
            call_id=None if follow_up is None else record,
        )

    async def _answered_before(
        self, thread: WebThreadRow, card_id: str, record: uuid.UUID
    ) -> ControlAnswered | None:
        """The card as the press that answered it left it, or is about to; None when nobody
        answered it and it has only ended."""
        async with self._deps.sessionmaker() as session:
            row = await host_call_cards.get_card(
                session, tenant_id=thread.tenant_id, card_id=record
            )
        if row is None or (approved := _ANSWERED.get(row.status)) is None:
            return None
        text = row.outcome or host_calls.ANSWERED_TEXT
        approved = approved and text != host_calls.NOT_RUN_TEXT
        message = await self._settle(thread.id, card_id, text, approved=approved, won=False)
        return ControlAnswered(message=message, follow_up=None)

    @asynccontextmanager
    async def pressed(
        self,
        *,
        thread: WebThreadRow,
        card_id: str,
        clicker: str,
        is_admin: bool,
        choice: CardChoice,
    ) -> AsyncIterator[ControlAnswered]:
        """Press the card, and close an approved call if the steps to its turn fail or are
        cancelled. One task holds the press until its turn has started or the call is closed:
        cancelling the request never stops it half-way, and a shutdown waits for it."""
        loop = asyncio.get_running_loop()
        answered: asyncio.Future[ControlAnswered] = loop.create_future()
        started: asyncio.Future[bool] = loop.create_future()

        async def hold() -> None:
            try:
                answer = await self._answer(
                    thread=thread,
                    card_id=card_id,
                    clicker=clicker,
                    is_admin=is_admin,
                    choice=choice,
                )
            except Exception as failed:  # a press that failed has closed its own call
                if not answered.done():
                    answered.set_exception(failed)
                return
            except asyncio.CancelledError:  # a shutdown's wait is over
                answered.cancel()
                raise
            if not answered.done():
                answered.set_result(answer)
            if answer.call_id is not None and not await started:
                await self.close_unrun(answer.call_id, thread.id)

        holding = self._spawn(hold())
        try:
            yield await answered
        except BaseException:
            started.set_result(False)
            await asyncio.shield(holding)
            raise
        started.set_result(True)

    async def close_unrun(self, call_id: uuid.UUID, thread_id: uuid.UUID) -> None:
        """The approved call's own turn is over: if it never ran the call, no later one may."""
        await close_unrun(self._deps.sessionmaker, call_id, thread_id)

    async def _settle(
        self, thread_id: uuid.UUID, card_id: str, text: str, *, approved: bool, won: bool = True
    ) -> WebMessageRow | None:
        """Show the card as answered, with what happened in its footer. Only the press that
        `won` writes it; to another it reads as it is, or as it is about to be."""
        async with self._deps.sessionmaker.begin() as session:
            return await _write_card(session, thread_id, card_id, text, approved=approved, won=won)
