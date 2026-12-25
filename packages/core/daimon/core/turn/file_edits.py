"""Ask a person once, in their private chat, before edits to one file run for a while."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final, Protocol

import structlog
from daimon.core.door_arguments import edit_words, prepare_edit_arguments
from daimon.core.stores.file_grants import (
    CARDS_PER_MESSAGE,
    Asking,
    Conversation,
    End,
    NotAsked,
    Permission,
)
from daimon.core.tool_safety import ToolCall
from daimon.core.turn.posture import ToolConfirmationResult

log = structlog.get_logger(__name__)

_NOT_SHOWN: Final = "I couldn't show the question here. Ask again."
UNANSWERED: Final = "The question about this file wasn't answered in time. Ask again."
ACCESS_LOST: Final = "You lost access through this Discord server."
_UNAVAILABLE: Final = "I couldn't check that just now. Nothing was changed. Try again."

_WORDS: Final[dict[NotAsked | End, str]] = {
    "unread": "Read the file first, then send the edit again.",
    "view_only": "You can open this file but not change it. Ask its owner for edit access.",
    "too_many": f"I already asked about {CARDS_PER_MESSAGE} files for this message."
    " Send another message to go on with the next one.",
    "cancelled": "You chose not to allow this. Ask again if you change your mind.",
    "stopped": "You stopped the edits. Ask again to continue.",
    "unanswered": UNANSWERED,
    "switched_off": "Daimon can't edit files right now. Nothing was changed.",
    "access_lost": f"Daimon can no longer edit this file. {ACCESS_LOST}",
}


@dataclass(frozen=True, slots=True)
class FileQuestion:
    where: Conversation
    asking: Asking
    tool: str
    file: str


class FileEditCards(Protocol):
    """The cards of one bot process. It answers with the permission, or why there is none."""

    @property
    def process(self) -> str: ...

    async def ask(
        self, question: FileQuestion, stopped: asyncio.Event
    ) -> Permission | NotAsked | End: ...


async def decide_file_edit(
    call: ToolCall,
    *,
    cards: FileEditCards,
    where: Conversation,
    workspace_id: str,
    channel_id: str,
    message_id: str,
    stopped: asyncio.Event,
    wait_s: float,
) -> ToolConfirmationResult:
    """Let this edit go on to the relay, which checks the permission again and records it."""
    try:
        edit = prepare_edit_arguments(
            where.server,
            call.tool_name,
            # Compact, as the relay counts it: spaces must not make an edit too large.
            json.dumps(call.input, ensure_ascii=False, separators=(",", ":")).encode(),
        )
    except (ValueError, RecursionError) as wrong:
        return _no(edit_words(wrong))
    if wait_s <= 0 or stopped.is_set():
        return _no(UNANSWERED)
    question = FileQuestion(
        where,
        Asking(
            workspace_id,
            channel_id,
            message_id,
            discord_sent_at(message_id),
            cards.process,
            timedelta(seconds=wait_s),
        ),
        call.tool_name,
        edit.file,
    )
    try:
        answer = await cards.ask(question, stopped)
    except Exception as error:
        # As for an exact card: the call is refused and the reply goes on.
        log.warning("file_edit.question_unavailable", error_type=type(error).__name__)
        return _no(_UNAVAILABLE)
    if isinstance(answer, Permission):
        return ToolConfirmationResult(allow=True)
    log.info("file_edit.not_allowed", reason=answer)
    return _no(_WORDS.get(answer, _NOT_SHOWN))


def discord_sent_at(message_id: str) -> datetime:
    """When the person sent it, from the id Discord gave it."""
    return datetime.fromtimestamp(((int(message_id) >> 22) + 1_420_070_400_000) / 1000, UTC)


def _no(words: str) -> ToolConfirmationResult:
    return ToolConfirmationResult(allow=False, deny_message=words)
