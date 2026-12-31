"""The web chat's `ConfirmationHook`: an approval card ends the reply so far, and its
answer carries the same turn on in a new reply.

Cards wait in this process, like the turns they belong to: a restart ends both.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

import structlog
from daimon.adapters.web.lifecycle import WebTurnLifecycle
from daimon.core.authz import Subject
from daimon.core.confirmation import (
    ConfirmationAnswer,
    ConfirmationHook,
    ConfirmationPrompt,
    asked_by_line,
)
from daimon.core.posted_controls.confirmation import ConfirmationCardState
from daimon.core.posted_controls.lifecycle import PostedConfirmations
from daimon.core.posted_controls.tool_rule_confirmation import (
    ONLY_ADMIN_MESSAGE,
    RuleReader,
    RuleScope,
    SaveResult,
    allowed_rule_scope,
    save_always_allow,
    save_and_present,
    snapshot_tool_rule,
    start_rule_save,
)
from daimon.core.stores import web_chat as chat_store
from daimon.core.stores.domain import WebApprovalCard, WebMessageRow
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

CardChoice = Literal["approve", "always", "deny"]
_ENDED = {"expired": "Ended without an answer", "stopped": "Stopped"}


@dataclass
class _PostedCard:
    prompt: ConfirmationPrompt
    thread_id: uuid.UUID
    card: WebApprovalCard
    row: WebMessageRow
    rule_scope: RuleScope | None
    retired: bool = False
    edit_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def settle(
        self, factory: async_sessionmaker[AsyncSession], card: WebApprovalCard
    ) -> None:
        async with self.edit_lock:
            if self.retired and card.state != "denied":
                return
            async with factory.begin() as session:
                await chat_store.update_blocks(
                    session,
                    message_id=self.row.id,
                    blocks=self.row.blocks.model_copy(update={"card": card}),
                )
            self.card = card


class WebCards:
    """Approval cards awaiting their requester, keyed by card id."""

    def __init__(
        self, sessionmaker: async_sessionmaker[AsyncSession], *, post_wait_s: float | None = None
    ) -> None:
        self._sessionmaker = sessionmaker
        self._controls = (
            PostedConfirmations[_PostedCard]()
            if post_wait_s is None
            else PostedConfirmations[_PostedCard](post_wait_s=post_wait_s)
        )

    def hook(
        self, *, thread_id: uuid.UUID, lifecycle: Callable[[], WebTurnLifecycle], subject: Subject
    ) -> ConfirmationHook:
        """A hook for one turn in `thread_id`; `subject` is the person, for Always allow."""

        async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
            if prompt.admin:
                return "denied"  # Admin changes are confirmed in a workspace chat.
            scope: RuleScope | None = None
            if prompt.tool_rule is not None:
                prompt = await snapshot_tool_rule(prompt, self._sessionmaker)
                if prompt.tool_rule is not None:
                    scope = allowed_rule_scope(prompt.tool_rule, subject)

            async def post(token: str) -> _PostedCard:
                card = WebApprovalCard(
                    id=token,
                    state="pending",
                    title=prompt.title,
                    consequence=prompt.consequence,
                    details=prompt.detail_lines,
                    fold_details=prompt.fold_details,
                    always_allowed=scope is not None,
                    buttons=prompt.buttons,
                    note=asked_by_line(prompt.asked_by),
                )
                row = await lifecycle().end_segment(card)
                return _PostedCard(prompt, thread_id, card, row, scope)

            async def retire(posted: _PostedCard, state: ConfirmationCardState) -> None:
                posted.retired = True
                ended = posted.card.model_copy(
                    update={"state": "denied", "footer": _ENDED.get(state)}
                )
                await posted.settle(self._sessionmaker, ended)

            answer = await self._controls.confirm(prompt, post=post, retire=retire)
            lifecycle().next_segment()
            return answer

        return confirm

    async def ready(self, card_id: str) -> bool:
        """Wait for a card whose post is under way to be posted and saved; whether it is there."""
        return await self._controls.card(card_id) is not None

    def missing_message(self, card_id: str) -> str:
        return self._controls.missing_message(card_id)

    def open_card(self, thread_id: uuid.UUID) -> str | None:
        return next((t for t, c in self._controls.cards.items() if c.thread_id == thread_id), None)

    async def answer(
        self,
        *,
        thread_id: uuid.UUID,
        card_id: str,
        clicker: str,
        choice: CardChoice,
        subject: Subject | None = None,
        reload_subject: RuleReader | None = None,
    ) -> str | None:
        """Answer an open card, retaining an authorized rule save and its settlement."""
        posted = await self._controls.card(card_id)
        if posted is None or posted.thread_id != thread_id:
            return self._controls.missing_message(card_id)
        if choice == "always":
            reference = posted.prompt.tool_rule
            scope = posted.rule_scope
            if (
                reference is None
                or scope is None
                or subject is None
                or reload_subject is None
                or subject.platform_user_id != clicker
                or allowed_rule_scope(reference, subject) != scope
            ):
                return ONLY_ADMIN_MESSAGE
            if refusal := self._controls.claim(card_id, clicker, "approved"):
                return refusal

            async def present(result: SaveResult) -> None:
                if posted.retired:
                    return
                state = "always" if result == "saved" else "approved"
                if result != "saved":
                    log.info("web.card.always_not_saved", result=result)
                await posted.settle(
                    self._sessionmaker, posted.card.model_copy(update={"state": state})
                )

            save = start_rule_save(
                save_and_present(
                    save_always_allow(
                        self._sessionmaker,
                        reference=reference,
                        scope=scope,
                        subject=subject,
                        clicker=clicker,
                        reload_subject=reload_subject,
                    ),
                    present,
                )
            )
            await asyncio.shield(save)
            return None

        answer: ConfirmationAnswer = "denied" if choice == "deny" else "approved"
        if refusal := self._controls.claim(card_id, clicker, answer):
            return refusal
        await posted.settle(self._sessionmaker, posted.card.model_copy(update={"state": answer}))
        return None

    async def deny_open(self, thread_id: uuid.UUID, clicker: str) -> None:
        """A stop while a card waits answers it with Deny, so the turn can end."""
        if (card_id := self.open_card(thread_id)) is not None:
            await self.answer(thread_id=thread_id, card_id=card_id, clicker=clicker, choice="deny")

    async def deny_all_open(self) -> None:
        """Answer every open card with Deny for its requester: a restart would otherwise
        wait out each turn that is stuck on one."""
        for card_id, posted in list(self._controls.cards.items()):
            await self.answer(
                thread_id=posted.thread_id,
                card_id=card_id,
                clicker=posted.prompt.requester_platform_user_id,
                choice="deny",
            )
