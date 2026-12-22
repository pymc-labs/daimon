"""Show and answer a committed write approval in the Discord thread that asked."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

import structlog
from daimon.adapters.discord.card import CardView, card_rows, notice_card
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer
from daimon.core.db_transient import is_database_io_failure
from daimon.core.door_execution import ExecutionRefused, Sessions
from daimon.core.door_issue import IssuedApproval
from daimon.core.door_write_face import Card, Facts, Notice, Quote, Requester, render_write_face
from daimon.core.posted_controls.lifecycle import edit_card_within
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.domain import WriteProofRow
from daimon.core.stores.mux_state import Clock, database_clock
from daimon.core.turn.approvals import not_approved_message
from daimon.core.turn.posture import ToolConfirmationResult

import discord

__all__ = ["RoomWriteApprovals"]

log = structlog.get_logger(__name__)

_NOT_YOURS = "Only the person who asked can answer this."
_ENDED = "This request has ended. Ask again."
_CONTROL = re.compile(r"room-write:([0-9a-f]{32}):(approve|deny)")
_DENIED = ToolConfirmationResult(allow=False, deny_message=REFUSE_WRITE_NEEDS_PERSON)
_EDIT_BUDGET_S = 2.0
# Leave space in Discord's 4,000-unit message budget for the notice and its timestamp.
_PAGE_UNITS = 3400
_MAX_PAGES = 6

type LiveEvent = proofs.Post | proofs.EnableAck | proofs.Press
type ApplyLive = Callable[
    [Callable[[proofs.CompareAuthority], LiveEvent]], Awaitable[proofs.Result]
]


class _Unshowable(ValueError):
    pass


@dataclass(frozen=True)
class _Press:
    user: str
    guild: str
    thread: str
    message: str
    answer: proofs.Answer

    def event(self, proof: UUID, compare: proofs.CompareAuthority) -> proofs.Press:
        return proofs.Press(
            proof,
            self.user,
            self.guild,
            self.thread,
            self.message,
            True,
            self.answer,
            compare=compare,
        )


@dataclass(frozen=True)
class _Waiter:
    row: WriteProofRow
    message: str
    stopped: asyncio.Event
    receive: asyncio.Future[_Press]


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _literal(quote: Quote) -> str:
    # Discord parses Markdown and autolinks in text displays. A fenced block shows
    # recorded values literally, including whitespace. Reject an embedded fence.
    if any("```" in row for row in quote.rows):
        raise _Unshowable
    return "```\n" + "\n".join(f"\u2068{row}\u2069" for row in quote.rows) + "\n```"


def _words(text: str | Quote) -> str:
    # The registration constrains titles, labels and button words to plain text.
    if isinstance(text, Quote):
        return "\n".join(row.removeprefix("│ ") for row in text.rows)
    return text


def _pages(card: Card) -> list[str]:
    parts = [f"**{discord.utils.escape_markdown(_words(card.title))}**"]
    for line in card.lines:
        label = discord.utils.escape_markdown(_words(line.label))
        parts.append(f"{label}\n{_literal(line.value)}")
    if card.warning:
        parts.append(card.warning)
    pages = [""]
    for part in parts:
        if len(part.encode("utf-16-le")) // 2 > _PAGE_UNITS:
            raise _Unshowable
        joined = "\n".join(filter(None, (pages[-1], part)))
        if len(joined.encode("utf-16-le")) // 2 <= _PAGE_UNITS:
            pages[-1] = joined
        else:
            pages.append(part)
    if len(pages) > _MAX_PAGES:
        raise _Unshowable
    return pages


def _view(
    page: str,
    *,
    notice: Notice | None = None,
    card: Card | None = None,
    proof: UUID,
    enabled: bool = False,
) -> discord.ui.LayoutView:
    controls: list[discord.ui.Button[discord.ui.LayoutView]] = []
    if card is not None:
        styles = {
            "primary": discord.ButtonStyle.success,
            "danger": discord.ButtonStyle.danger,
            "secondary": discord.ButtonStyle.secondary,
        }
        for button, answer in zip(card.buttons, proofs.Answer, strict=True):
            label = _words(button.label)
            if len(label.encode("utf-16-le")) // 2 > 80:
                raise _Unshowable
            control = f"room-write:{proof.hex}:{answer}" if enabled else f"waiting:{answer}"
            controls.append(
                discord.ui.Button(
                    label=label, style=styles[button.style], custom_id=control, disabled=not enabled
                )
            )
    if notice is not None:
        lead = _literal(notice.lead) if isinstance(notice.lead, Quote) else notice.lead
        detail = notice.detail
        if notice.when is not None:
            detail += f" <t:{notice.when}:R>"
        page = "\n\n".join(filter(None, (page, lead, detail)))
    # Use the same unaccented container, separator and action row as the turn card.
    view = CardView(timeout=None)
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        discord.ui.TextDisplay(page)
    )
    if controls:
        container.add_item(discord.ui.Separator())
        for control_row in card_rows(controls):
            container.add_item(control_row)
    view.add_item(container)
    return view


def _stored_notice(row: WriteProofRow, server: DoorServer, pending: Card) -> Notice:
    # Use the name that was actually shown, even if the requester's display name changed.
    requester = next(line.value for line in pending.lines if line.label == "Requester")
    name = requester.rows[0].removeprefix("┃ ")
    face = render_write_face(
        server=server,
        tool=row.tool,
        arguments=row.arguments,
        facts=Facts(
            Requester(row.platform_user_id, name),
            row.status,
            int(row.expires_at.timestamp()),
            int(row.finished_at.timestamp()) if row.finished_at is not None else None,
        ),
    )
    return face.decision if isinstance(face, Card) else Notice(_ENDED)


async def _close_unanswered(
    sessions: Sessions,
    row: WriteProofRow,
    *,
    stop: bool = False,
    expired: bool = False,
    confirmation_failed: bool = False,
    clock: Clock,
) -> WriteProofRow | None:
    async with asyncio.timeout(_EDIT_BUDGET_S):
        while True:
            try:
                async with sessions.begin() as db:
                    if stop:
                        await proofs.apply(
                            db,
                            tenant=row.tenant_id,
                            run=row.run_id,
                            event=proofs.Stop(row.evidence.execution),
                            clock=clock,
                        )
                    if expired:
                        result = await proofs.apply(
                            db,
                            tenant=row.tenant_id,
                            run=row.run_id,
                            event=proofs.Expire(row.id),
                            clock=clock,
                        )
                        if result.row is not None:
                            return result.row
                    # Close controls that can no longer be used. This also returns the
                    # stored outcome when Stop or the expiry sweep already ended the row.
                    result = await proofs.apply(
                        db,
                        tenant=row.tenant_id,
                        run=row.run_id,
                        event=(
                            proofs.ConfirmFailed(row.id)
                            if confirmation_failed and not stop
                            else proofs.EnableFailed(row.id)
                        ),
                        clock=clock,
                    )
                    return result.row
            except proofs.Rediscover:
                continue


async def _show_notice(
    message: discord.Message,
    page: str,
    row: WriteProofRow,
    server: DoorServer,
    card: Card,
) -> None:
    notice = _stored_notice(row, server, card) if row.status != "pending" else Notice(_ENDED)
    await edit_card_within(
        message.edit(
            view=_view(page, notice=notice, proof=row.id),
            allowed_mentions=discord.AllowedMentions.none(),
        ),
        card_key=("discord", message.id),
        budget_s=_EDIT_BUDGET_S,
        failure_errors=(discord.HTTPException,),
        failed_event="door.approval_notice_edit_failed",
    )


class RoomWriteApprovals:
    """One registry per Discord process, shared by its turn and interaction routes."""

    def __init__(self) -> None:
        self._running: set[UUID] = set()
        self._waiters: dict[UUID, _Waiter] = {}

    async def handle_press(self, interaction: discord.Interaction) -> bool:
        """Handle this card's controls, even if this process has no matching turn."""
        data = interaction.data
        if interaction.type is not discord.InteractionType.component or data is None:
            return False
        custom_id = data.get("custom_id")
        match = _CONTROL.fullmatch(custom_id) if isinstance(custom_id, str) else None
        if match is None:
            return False

        waiter = self._waiters.get(UUID(hex=match[1]))
        user = str(interaction.user.id)
        guild, thread = str(interaction.guild_id), str(interaction.channel_id)
        message = str(interaction.message.id) if interaction.message else ""
        if (
            waiter is None
            or waiter.stopped.is_set()
            or (guild, thread, message)
            != (
                waiter.row.evidence.source.guild_id,
                waiter.row.evidence.source.thread_id,
                waiter.message,
            )
        ):
            await interaction.response.send_message(view=notice_card(_ENDED), ephemeral=True)
        elif user != waiter.row.platform_user_id:
            await interaction.response.send_message(view=notice_card(_NOT_YOURS), ephemeral=True)
        else:
            if not waiter.receive.done():
                waiter.receive.set_result(
                    _Press(user, guild, thread, message, proofs.Answer(match[2]))
                )
            await interaction.response.defer()
        return True

    async def wait_for_answer(
        self,
        issued: IssuedApproval,
        *,
        server: DoorServer,
        thread: discord.Thread,
        sessions: Sessions,
        apply_live: ApplyLive,
        stopped: asyncio.Event,
        clock: Callable[[], datetime] = _utc_now,
        db_clock: Clock = database_clock,
    ) -> ToolConfirmationResult:
        """Post once, then apply an answer from the owning turn.

        Bind apply_live to the issuing acquisition and its live authority checks
        using run_proof_transaction. The interaction callback never writes a proof.
        """
        row, approval = issued.row, issued.approval
        source = row.evidence.source
        if (
            approval is None
            or row.id in self._running
            or row.status != "pending"
            or row.card.message_ids
            or (str(thread.guild.id), str(thread.parent_id), str(thread.id))
            != (source.guild_id, source.parent_channel_id, source.thread_id)
            or approval.thread_id != source.thread_id
        ):
            return _DENIED

        self._running.add(row.id)
        receive = asyncio.get_running_loop().create_future()
        stop_task = asyncio.create_task(stopped.wait())
        message: discord.Message | None = None
        page = ""
        current = row
        allowed = False
        press_started = False
        try:
            # An unshowable card, or an uncertain first send, retires the committed
            # row below, so it does not block this person's next request.
            pages = _pages(approval.card)
            disabled = _view(
                pages[-1], notice=approval.card.decision, card=approval.card, proof=row.id
            )
            enabled = _view(
                pages[-1],
                notice=approval.card.decision,
                card=approval.card,
                proof=row.id,
                enabled=True,
            )
            async with asyncio.timeout(max(0, (row.expires_at - clock()).total_seconds())):
                for position, page in enumerate(pages):
                    if stopped.is_set() or clock() >= row.expires_at:
                        break
                    last = position == len(pages) - 1
                    message = await thread.send(
                        view=disabled if last else _view(page, proof=row.id),
                        allowed_mentions=discord.AllowedMentions.none(),
                    )
                    posted = await apply_live(
                        lambda compare, pos=position, mid=str(message.id), complete=last: (
                            proofs.Post(row.id, pos, mid, complete, compare=compare)
                        )
                    )
                    current = posted.row or current
                    if posted.outcome is not (
                        proofs.Outcome.POSTED if last else proofs.Outcome.FRAGMENT_RECORDED
                    ):
                        break
                else:
                    assert message is not None
                    if not stopped.is_set() and clock() < row.expires_at:
                        self._waiters[row.id] = _Waiter(row, str(message.id), stopped, receive)
                        await message.edit(
                            view=enabled, allowed_mentions=discord.AllowedMentions.none()
                        )
                        ack = await apply_live(
                            lambda compare: proofs.EnableAck(row.id, compare=compare)
                        )
                        current = ack.row or current
                        if ack.outcome is proofs.Outcome.ENABLED:
                            await asyncio.wait(
                                (receive, stop_task), return_when=asyncio.FIRST_COMPLETED
                            )
                            if receive.done() and not stopped.is_set() and clock() < row.expires_at:
                                press = receive.result()
                                press_started = True
                                answer = await apply_live(
                                    lambda compare, pressed=press: pressed.event(row.id, compare)
                                )
                                current = answer.row or current
                                allowed = (
                                    answer.outcome is proofs.Outcome.ANSWERED
                                    and current.status == "approved"
                                )
        except _Unshowable:
            log.info("door.approval_refused", reason="card_unshowable")
        except (discord.HTTPException, ExecutionRefused, TimeoutError) as error:
            log.info("door.approval_card_interrupted", error_type=type(error).__name__)
        except Exception as error:
            if not is_database_io_failure(error):
                raise
            log.info("door.approval_card_interrupted", error_type=type(error).__name__)
        finally:
            receive.cancel()
            stop_task.cancel()
            # Stop and timeout are already visible to the interaction route. Keep
            # an accepted answer registered through the notice edit for duplicate clicks.
            if receive.cancelled():
                self._waiters.pop(row.id, None)
            try:
                if stopped.is_set() or current.status == "pending":
                    allowed = False
                    closed = await _close_unanswered(
                        sessions,
                        row,
                        stop=stopped.is_set(),
                        expired=clock() >= row.expires_at,
                        confirmation_failed=press_started and not stopped.is_set(),
                        clock=db_clock,
                    )
                    current = closed or current
            except Exception as error:
                if not isinstance(error, TimeoutError) and not is_database_io_failure(error):
                    raise
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
            finally:
                try:
                    if message is not None:
                        await _show_notice(message, page, current, server, approval.card)
                finally:
                    self._waiters.pop(row.id, None)
                    self._running.remove(row.id)
                    await asyncio.gather(stop_task, return_exceptions=True)
        if not allowed or message is None:
            if current.status not in ("denied", "expired"):
                return _DENIED
            return ToolConfirmationResult(
                allow=False,
                deny_message=not_approved_message(
                    f"{row.server}/{row.tool}", expired=current.status == "expired"
                ),
            )

        visible_message = message
        visible_card = approval.card

        async def retire_unsent() -> None:
            closed = await _close_unanswered(
                sessions, row, stop=stopped.is_set(), confirmation_failed=True, clock=db_clock
            )
            if closed is not None:
                await _show_notice(visible_message, page, closed, server, visible_card)

        if stopped.is_set():
            await retire_unsent()
            return _DENIED
        return ToolConfirmationResult(allow=True, on_card=True, retire_unsent=retire_unsent)
