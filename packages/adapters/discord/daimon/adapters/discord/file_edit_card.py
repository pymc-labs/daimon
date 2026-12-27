"""The card in a private chat that asks once before edits to one file, counts them and stops them.

The row in `file_grants` is the truth. A press changes the row, and every drawing reads it at the
moment it is sent, so a restart, a slow edit or two presses can't leave an old card as the last.
"""

from __future__ import annotations

import asyncio
import contextlib
import re
import unicodedata
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass, field
from typing import Final
from uuid import UUID
from weakref import WeakValueDictionary

import aiohttp
import structlog
from daimon.adapters.discord.card import card_rows, card_view, notice_card
from daimon.adapters.discord.errors import log_bg_task_exception
from daimon.core.config import DoorServer
from daimon.core.db_transient import is_database_io_failure
from daimon.core.door_execution import Sessions
from daimon.core.posted_controls.lifecycle import queue_card_edit
from daimon.core.stores import file_grants as grants
from daimon.core.stores.file_grants import Card, End, NotAsked, Permission
from daimon.core.turn.file_edits import ACCESS_LOST, FileQuestion
from daimon_door import may_run_under_sitting

import discord

__all__ = ["FileEditCards", "card_text", "file_edit_view"]

log = structlog.get_logger(__name__)

_NOT_YOURS: Final = "Only the person who asked can answer this."
_OVER: Final = "This request has ended. Ask again."
_TRY_AGAIN: Final = "That didn't go through. Press it again."
_CONTROL: Final = re.compile(r"file-edit:([0-9a-f]{32}):(allow|cancel|stop)")
_EVERY_S: Final = 2.0
_TITLE: Final = 80
_KINDS: Final = {
    "document": ("document", "document"),
    "spreadsheet": ("spreadsheet", "spreadsheets"),
    "presentation": ("presentation", "presentation"),
}
_AFTER: Final = {
    "stopped": ("Stopped editing", None),
    "expired": ("Finished editing", "Ask again to continue."),
    "limit": ("Paused editing", "Daimon will ask before it continues."),
    "switched_off": ("Stopped editing", "Daimon can't edit files right now."),
    "agent_changed": ("Stopped editing", "This agent was changed. Ask again to continue."),
    "agent_gone": ("Stopped editing", "This agent is no longer here."),
    "access_lost": ("Daimon can no longer edit", ACCESS_LOST),
}
_DISCORD: Final = (discord.HTTPException, discord.RateLimited, aiohttp.ClientError, OSError)


def _title(card: Card) -> str:
    """The file's own title on one line, with nothing in it that Discord would act on."""
    spaced = " ".join(card.title.split())
    shown = "".join(c for c in spaced if not unicodedata.category(c).startswith("C")).strip()
    if len(shown) > _TITLE:
        shown = shown[: _TITLE - 1].rstrip() + "…"
    shown = shown or f"Untitled {_KINDS[card.file_kind][0]}"
    escaped = discord.utils.escape_markdown(shown, ignore_links=False).replace("<", "\\<")
    return f'"{discord.utils.escape_mentions(escaped)}"'


def _edits(count: int, one: str, many: str) -> str:
    return f"1 edit {one}" if count == 1 else f"{count} edits {many}"


def card_text(card: Card) -> str:
    title, word = _title(card), _KINDS[card.file_kind][0]
    confirmed, unsure = card.edits.get("confirmed", 0), card.edits.get("uncertain", 0)
    lines: list[str] = []
    if card.status == "asking":
        lines = [
            f"**Allow edits to the {word} {title} for 30 minutes?**",
            "Everyone who can open this file will see the changes.",
        ]
        if card.file_kind == "spreadsheet":
            # Google Sheets has no version check, so a change in the same moment is not noticed.
            lines.append(
                "If someone changes the same cells at the same moment, their change can be lost."
            )
        return "\n".join(lines)
    if card.status == "live":
        assert card.expires_at is not None
        lines = [
            f"**Daimon can edit {title}**",
            f"Until <t:{int(card.expires_at.timestamp())}:t>",
            _edits(confirmed, "so far", "so far") if confirmed else "No edits yet",
        ]
    elif card.end_reason == "cancelled":
        return f"**Not editing {title}**\nNothing was changed."
    elif card.end_reason in _AFTER:
        lead, after = _AFTER[card.end_reason]
        lines = [
            f"**{lead} {title}**",
            _edits(confirmed, "confirmed.", "confirmed.") if confirmed else "No edits confirmed.",
        ]
        if after is not None:
            lines.append(after)
        if finishing := card.edits.get("open", 0):
            lines.append(
                "One edit is still finishing."
                if finishing == 1
                else f"{finishing} edits are still finishing."
            )
    else:
        return "**This request has ended**\nAsk again."
    if unsure:
        could_not = _edits(unsure, "could not be confirmed.", "could not be confirmed.")
        lines.append(f"{could_not} Check the file.")
    return "\n".join(lines)


def file_edit_view(card: Card) -> discord.ui.LayoutView:
    word, path = _KINDS[card.file_kind]

    def button(
        label: str, press: str, style: discord.ButtonStyle
    ) -> discord.ui.Button[discord.ui.LayoutView]:
        # Buttons work only once the row knows their message.
        on = card.message_id is not None
        name = f"file-edit:{card.id.hex}:{press}" if on else f"waiting:{press}"
        return discord.ui.Button(label=label, style=style, custom_id=name, disabled=not on)

    controls: list[discord.ui.Button[discord.ui.LayoutView]] = []
    if card.status == "asking":
        controls = [
            button("Allow", "allow", discord.ButtonStyle.success),
            button("Cancel", "cancel", discord.ButtonStyle.secondary),
        ]
    elif card.status == "live":
        controls = [button("Stop", "stop", discord.ButtonStyle.danger)]
    controls.append(
        discord.ui.Button(
            label=f"Open {word}", url=f"https://docs.google.com/{path}/d/{card.file_id}/edit"
        )
    )
    view = card_view(card_text(card), controls=card_rows(controls))
    # discord.py still dispatches on_interaction for a component no view listens for.
    view.stop()
    return view


@dataclass(eq=False)
class _Question:
    """One card that waits, shared by every edit of the same file that came up meanwhile."""

    id: UUID
    account_id: UUID
    channel_id: int
    ends_at: float
    callers: int = 0
    settled: asyncio.Event = field(default_factory=asyncio.Event)
    """Answered, ended elsewhere, or nobody waits any more."""
    task: asyncio.Task[Card | None] | None = None


class FileEditCards:
    """One registry per Discord process, shared by its turns, its presses and its watch."""

    def __init__(
        self,
        client: discord.Client,
        sessions: Sessions,
        *,
        process: str,
        servers: Callable[[], tuple[DoorServer, ...]],
        may_draw: Callable[[], bool],
        workspace_ids: Collection[str] | None = None,
    ) -> None:
        self._client, self._sessions = client, sessions
        self.process = process
        self._servers, self._may_draw = servers, may_draw
        self._workspace_ids = workspace_ids
        self._questions: dict[UUID, _Question] = {}
        self._asking: WeakValueDictionary[str, asyncio.Lock] = WeakValueDictionary()
        self._drawing: dict[UUID, asyncio.Future[object]] = {}

    # --- the turn that asks -------------------------------------------------------------------

    async def ask(
        self, question: FileQuestion, stopped: asyncio.Event
    ) -> Permission | NotAsked | End:
        """Post one card and wait, or join the card that already asks about this file."""
        asking, place = question.asking, question.where.id
        assert place is not None, "only a chat shows this card"
        # The first caller must be on the list before a second one reads the row.
        async with self._asking.setdefault(place, asyncio.Lock()):
            async with self._sessions.begin() as db:
                found = await grants.ask_once(
                    db,
                    question.where,
                    asking,
                    tool=question.tool,
                    file=question.file,
                    waiting=self._questions.keys(),
                )
            if not isinstance(found, UUID):
                return found
            waiting = self._questions.get(found)
            if waiting is None:
                ends_at = asyncio.get_running_loop().time() + asking.wait.total_seconds()
                waiting = _Question(
                    found, question.where.account_id, int(asking.channel_id), ends_at
                )
                self._questions[found] = waiting
                waiting.task = asyncio.create_task(self._run(waiting), name="file_edit.question")
                waiting.task.add_done_callback(log_bg_task_exception)
            waiting.callers += 1
        assert waiting.task is not None
        stop = asyncio.create_task(stopped.wait())
        try:
            await asyncio.wait({waiting.task, stop}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stop.cancel()
            waiting.callers -= 1
            if not waiting.callers:
                waiting.settled.set()
        if not waiting.task.done():
            return "unanswered"
        card = waiting.task.result()
        if card is None:
            return "not_shown"
        if card.status == "live" and card.expires_at is not None:
            return Permission(card.id, card.expires_at, card.title)
        return card.end_reason or "unanswered"

    async def _run(self, question: _Question) -> Card | None:
        """Post the card, wait for the row to change, and end the question if it never did."""
        reason: End = "not_shown"
        try:
            if await self._post(question):
                reason = "unanswered"
                left = question.ends_at - asyncio.get_running_loop().time()
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(question.settled.wait(), max(0.0, left))
        finally:
            try:
                async with self._sessions.begin() as db:
                    await grants.close_question(
                        db, question.id, reason, account_id=question.account_id
                    )
                    card = await grants.read_card(db, question.id)
            finally:
                self._questions.pop(question.id, None)
        if card is not None and card.message_id is not None:
            self.draw(question.id)
        return card

    async def _post(self, question: _Question) -> bool:
        async with self._sessions() as db:
            card = await grants.read_card(db, question.id)
        if card is None or not self._may_draw():
            return False
        channel = self._client.get_partial_messageable(question.channel_id)
        try:
            message = await channel.send(
                view=file_edit_view(card), allowed_mentions=discord.AllowedMentions.none()
            )
        except _DISCORD as error:
            log.info("file_edit.card_not_shown", error_type=type(error).__name__)
            return False
        try:
            async with self._sessions.begin() as db:
                saved = await grants.save_card(db, question.id, str(message.id))
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            saved = False
        if not saved:
            # Nothing would ever find this card again.
            try:
                await message.delete()
            except _DISCORD as error:
                log.info("file_edit.card_not_removed", error_type=type(error).__name__)
            return False
        self.draw(question.id)
        return True

    # --- drawing ------------------------------------------------------------------------------

    def draw(self, grant_id: UUID) -> asyncio.Future[object]:
        """Bring the card up to date, after any drawing of it that is still under way."""
        done = queue_card_edit(
            self._draw(grant_id),
            card_key=("file-edit", grant_id),
            failure_errors=_DISCORD,
            failed_event="file_edit.card_draw_failed",
        )

        self._drawing[grant_id] = done

        def finished(current: asyncio.Future[object]) -> None:
            if self._drawing.get(grant_id) is current:
                del self._drawing[grant_id]

        done.add_done_callback(finished)
        return done

    async def _draw(self, grant_id: UUID) -> None:
        async with self._sessions() as db:
            card = await grants.read_card(db, grant_id)
        if card is None:
            return
        if card.status != "asking" and (waiting := self._questions.get(grant_id)) is not None:
            waiting.settled.set()
        if card.message_id is None or card.shown_version >= card.version or not self._may_draw():
            return
        channel = self._client.get_partial_messageable(int(card.channel_id))
        message = channel.get_partial_message(int(card.message_id))
        try:
            await message.edit(
                view=file_edit_view(card), allowed_mentions=discord.AllowedMentions.none()
            )
        except _DISCORD as error:
            gone = isinstance(error, discord.HTTPException) and error.status in (403, 404)
            log.info("file_edit.card_not_drawn", gone=gone, error_type=type(error).__name__)
            async with self._sessions.begin() as db:
                if gone:
                    await grants.card_lost(db, grant_id, account_id=card.account_id)
                else:
                    await grants.card_not_drawn(db, grant_id)
            if gone and (waiting := self._questions.get(grant_id)) is not None:
                waiting.settled.set()
            return
        async with self._sessions.begin() as db:
            await grants.card_drawn(db, grant_id, card.version)
        log.info(
            "file_edit.card_drawn",
            grant_id=str(grant_id),
            status=card.status,
            reason=card.end_reason,
            version=card.version,
        )

    async def look(self) -> None:
        """End what is over and draw what changed: another process counts the edits."""
        offered = {
            (server.name, name)
            for server in self._servers()
            for name, kind in server.door.tools
            if may_run_under_sitting(kind)
        }
        after = None
        while True:
            async with self._sessions() as db:
                due = await grants.cards_due(
                    db,
                    process=self.process,
                    offered=offered,
                    workspace_ids=self._workspace_ids,
                    after=after,
                )
            if not due:
                return
            for card in due:
                if card.reason is not None:
                    close = grants.close_question if card.reason == "unanswered" else grants.end
                    async with self._sessions.begin() as db:
                        await close(db, card.id, card.reason, account_id=card.account_id)
                if card.id not in self._drawing:
                    self.draw(card.id)
            after = due[-1].id

    async def watch(
        self,
        *,
        should_stop: Callable[[], bool],
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        while not should_stop():
            if self._may_draw():
                try:
                    await self.look()
                except Exception as error:
                    # The rows keep what is left to do, so the next look finds it again.
                    log.warning("file_edit.watch_failed", error_type=type(error).__name__)
            await sleep(_EVERY_S)

    # --- presses ------------------------------------------------------------------------------

    async def handle_press(self, interaction: discord.Interaction) -> bool:
        """Only the turn that asked can accept an answer. Anyone ending their live permission
        can use the card alone."""
        data = interaction.data
        if interaction.type is not discord.InteractionType.component or data is None:
            return False
        custom_id = data.get("custom_id")
        match = _CONTROL.fullmatch(custom_id) if isinstance(custom_id, str) else None
        if match is None:
            return False
        grant_id, press = UUID(hex=match[1]), match[2]
        try:
            refused = await self._press(interaction, grant_id, press)
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            refused = _TRY_AGAIN
        log.info(
            "file_edit.pressed",
            grant_id=str(grant_id),
            press=press,
            taken=refused is None,
            server_id_absent=interaction.guild_id is None,
        )
        try:
            if refused is None:
                await interaction.response.defer()
            else:
                await interaction.response.send_message(view=notice_card(refused), ephemeral=True)
        except _DISCORD as error:
            # The press is stored all the same, so the card still changes.
            log.info("file_edit.press_not_answered", error_type=type(error).__name__)
        if refused is None:
            self.draw(grant_id)
        return True

    async def _press(
        self, interaction: discord.Interaction, grant_id: UUID, press: str
    ) -> str | None:
        user = str(interaction.user.id)
        async with self._sessions.begin() as db:
            card = await grants.read_card(db, grant_id)
            if (
                card is None
                or interaction.guild_id is not None
                or interaction.message is None
                or (card.channel_id, card.message_id)
                != (str(interaction.channel_id), str(interaction.message.id))
            ):
                return _OVER
            if user != card.platform_user_id:
                return _NOT_YOURS
            account = card.account_id
            waiting = self._questions.get(grant_id)
            asked = card.status == "asking" and waiting is not None and not waiting.settled.is_set()
            if press == "stop" or (press == "cancel" and not asked):
                # The row decides: Allow may have landed after the card was read above.
                done = await grants.end(db, grant_id, "stopped", account_id=account, only_live=True)
            elif not asked:
                return _OVER
            elif press == "allow":
                if not self._may_draw():
                    return _OVER
                allowed = await grants.allow(
                    db, grant_id, account_id=account, asked_by=self.process, opened_by=user
                )
                done = allowed is not None
            else:
                # Cancel pressed just as Allow landed stops what Allow began.
                done = await grants.close_question(
                    db, grant_id, "cancelled", account_id=account
                ) or await grants.end(db, grant_id, "stopped", account_id=account)
        if not done:
            return _OVER
        if waiting is not None:
            waiting.settled.set()
        return None
