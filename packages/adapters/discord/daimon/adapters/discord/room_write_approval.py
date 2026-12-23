"""Show and answer a committed write approval in the Discord thread or private chat that asked."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID
from weakref import WeakValueDictionary

import aiohttp
import structlog
from daimon.adapters.discord.card import CardView, card_rows, notice_card
from daimon.adapters.discord.post_transport import discord_retry_after
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer
from daimon.core.db_transient import is_database_io_failure
from daimon.core.door_execution import ExecutionRefused, Sessions
from daimon.core.door_issue import ApplyCardEvent, IssuedApproval
from daimon.core.door_registration import registration_digest
from daimon.core.door_write_face import (
    WAITING_APPROVAL_NOTICE,
    Card,
    Notice,
    PrivateApproval,
    Quote,
    ThreadApproval,
    write_notices,
)
from daimon.core.posted_controls.lifecycle import edit_card_within, queue_card_edit
from daimon.core.session_fence_retry import FenceUnavailable, retry_fences
from daimon.core.stores import write_proofs as proofs
from daimon.core.stores.access_policy import PolicyBusyError
from daimon.core.stores.domain import ProofSource, WriteProofRow
from daimon.core.stores.mux_state import Clock, database_clock
from daimon.core.turn.approvals import not_approved_message
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn.posture import (
    ToolConfirmationResult,
    other_tool_decisions_pending,
    tool_approval_may_wait,
)
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

import discord

__all__ = ["RoomWriteApprovals"]

log = structlog.get_logger(__name__)

_NOT_YOURS = "Only the person who asked can answer this."
_ENDED = "This request has ended. Ask again."
_CONTROL = re.compile(r"room-write:([0-9a-f]{32}):(approve|deny)")
_DENIED = ToolConfirmationResult(allow=False, deny_message=REFUSE_WRITE_NEEDS_PERSON)
_EDIT_BUDGET_S = 2.0
_SETTLEMENT_WATCH_S = 90
# Leave space in Discord's 4,000-unit message budget for the notice and its timestamp.
_PAGE_UNITS = 3400
_MAX_PAGES = 6
_EDIT_RETRY_DELAYS_S = (0.25, 0.5, 1.0)


class _Unshowable(ValueError):
    pass


@dataclass(frozen=True)
class _Press:
    user: str
    guild: str | None
    thread: str
    message: str
    answer: proofs.Answer

    def event(
        self, proof: UUID, compare: proofs.CompareAuthority, hold_until: datetime | None
    ) -> proofs.Press:
        return proofs.Press(
            proof,
            self.user,
            self.guild,
            self.thread,
            self.message,
            True,
            self.answer,
            hold_until,
            compare=compare,
        )


@dataclass(frozen=True)
class _Waiter:
    row: WriteProofRow
    message: str
    stopped: asyncio.Event
    receive: asyncio.Future[_Press]


def _posts_to(
    channel: discord.Thread | discord.DMChannel,
    source: ProofSource,
    approval: ThreadApproval | PrivateApproval | None,
) -> bool:
    """Whether `channel` is the one place this row and its card were issued for.

    A gateway message's DMChannel has no recipient, so the channel id is the only route
    fact. The press check then ties the answer to the person.
    """
    match approval:
        case PrivateApproval():
            return (
                source.private
                and isinstance(channel, discord.DMChannel)
                and str(channel.id) == source.parent_channel_id == approval.channel_id
            )
        case ThreadApproval():
            return (
                not source.private
                and not isinstance(channel, discord.DMChannel)
                and (str(channel.guild.id), str(channel.parent_id), str(channel.id))
                == (source.guild_id, source.parent_channel_id, source.thread_id)
                and approval.thread_id == source.thread_id
            )
        case None:
            return False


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


def _units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


def _field_parts(label: str, value: Quote, first_budget: int, page_budget: int) -> list[str]:
    # Account for the repeated label, fence and direction marks in each piece.
    overhead = _units(f"{label}\n{_literal(Quote(('',)))}")
    capacity = page_budget - overhead
    if capacity < 2:
        raise _Unshowable
    # Leave room for the gutter, an opening quote and a visible character.
    remaining = first_budget - overhead
    if remaining < 5:
        remaining = capacity
    parts: list[str] = []
    rows: list[str] = []

    def flush() -> None:
        nonlocal remaining
        parts.append(f"{label}\n{_literal(Quote(tuple(rows)))}")
        rows.clear()
        remaining = capacity

    for row in value.rows:
        if rows:
            if remaining < 5:
                flush()
            else:
                remaining -= 3  # LF and the two direction marks for another row.
        start = 0
        for index, character in enumerate(row):
            width = 2 if ord(character) > 0xFFFF else 1
            if width > remaining:
                rows.append(row[start:index])
                flush()
                start = index
            remaining -= width
        rows.append(row[start:])
    if rows:
        flush()
    return parts


def _split_pages(card: Card, page_budget: int) -> list[str]:
    title = f"**{discord.utils.escape_markdown(_words(card.title))}**"
    pages = [title]

    def append(part: str) -> None:
        if _units(part) > page_budget:
            raise _Unshowable
        joined = f"{pages[-1]}\n{part}"
        if _units(joined) <= page_budget:
            pages[-1] = joined
        else:
            pages.append(part)

    for line in card.lines:
        label = discord.utils.escape_markdown(_words(line.label))
        field = f"{label}\n{_literal(line.value)}"
        remaining = page_budget - _units(pages[-1]) - 1
        if _units(field) > page_budget or (pages == [title] and _units(field) > remaining):
            for part in _field_parts(label, line.value, remaining, page_budget):
                append(part)
        else:
            append(field)
    if card.warning:
        append(card.warning)
    if len(pages) > _MAX_PAGES:
        raise _Unshowable
    return pages


def _pages(card: Card, proof: UUID) -> list[str]:
    pages = _split_pages(card, _PAGE_UNITS)
    if len(pages) == 1:
        return pages

    def heading(number: int, total: int) -> str:
        return f"Request {proof.hex[:8]}. Page {number} of {total}\n"

    pages = _split_pages(card, _PAGE_UNITS - _units(heading(_MAX_PAGES, _MAX_PAGES)))
    return [heading(number, len(pages)) + page for number, page in enumerate(pages, 1)]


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
            if _units(label) > 80:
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
            time_format = "F" if notice.detail == "at" else "R"
            detail += f" <t:{notice.when}:{time_format}>"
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
    # discord.py still dispatches on_interaction for unregistered component IDs.
    view.stop()
    return view


def _stored_notice(
    row: WriteProofRow, server: DoorServer | None, *, after_restart: bool = False
) -> Notice:
    never_sent = row.status == "retired" and row.claimed_at is None and row.unconfirmed_at is None
    if never_sent or (
        row.status == "failed"
        and row.receipt is not None
        and row.receipt.reason == proofs.WriteResolution.SUPPRESSED
    ):
        return Notice("Nothing changed.", "Ask again if you still want this.")
    status = (
        "unconfirmed"
        if row.status == "retired" or (after_restart and row.status == "claimed")
        else row.status
    )
    words = (
        server.door.card_in(row.tool, private=row.evidence.source.private)
        if server is not None
        else None
    )
    notices = write_notices(
        words.done if words is not None else "Change saved",
        int(row.expires_at.timestamp()),
        int(row.finished_at.timestamp()) if row.finished_at is not None else 0,
    )
    return notices[status]


def _startup_notice_ready(row: WriteProofRow, now: datetime) -> bool:
    if row.status == "claimed" and row.claimed_at is not None:
        return now >= row.claimed_at + proofs.CLAIM_ABANDON_AFTER
    return row.status != "approved"


async def _close_unanswered(
    sessions: Sessions,
    row: WriteProofRow,
    *,
    stop: bool = False,
    expired: bool = False,
    confirmation_failed: bool = False,
    recover_approved: bool = False,
    clock: Clock,
) -> WriteProofRow | None:
    async def attempt() -> tuple[WriteProofRow | None, float]:
        async with sessions.begin() as db:
            if stop:
                await proofs.apply(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    event=proofs.Stop(row.evidence.execution),
                    clock=clock,
                )
            elif expired:
                # The monotonic timer only wakes us. PostgreSQL decides expiry.
                observed: datetime | None = None

                async def sample(session: AsyncSession) -> datetime:
                    nonlocal observed
                    observed = await clock(session)
                    return observed

                result = await proofs.apply(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    event=proofs.Expire(row.id),
                    clock=sample,
                )
                if result.row is not None:
                    return result.row, 0
                if observed is not None and observed < row.expires_at:
                    return None, (row.expires_at - observed).total_seconds()
            elif confirmation_failed:
                result = await proofs.apply(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    event=proofs.ConfirmFailed(row.id),
                    clock=clock,
                )
                if result.row is not None:
                    return result.row, 0
            elif recover_approved:
                result = await proofs.recover_approved(db, row, clock=clock)
                return result.row, 0
            # Disable the controls and get the stored outcome if another event
            # (Stop, the expiry sweep, or an earlier retirement) already ended it.
            result = await proofs.apply(
                db,
                tenant=row.tenant_id,
                run=row.run_id,
                event=proofs.EnableFailed(row.id),
                clock=clock,
            )
            return result.row, 0

    try:
        async with asyncio.timeout(_EDIT_BUDGET_S):
            while True:
                try:
                    closed, remaining = await retry_fences(attempt, label="room_write_card_close")
                except proofs.Rediscover:
                    continue
                if remaining <= 0:
                    return closed
                await asyncio.sleep(remaining)
    except Exception as error:
        if not isinstance(
            error,
            (TimeoutError, FenceUnavailable, PolicyBusyError, SessionBusyError, NoResultFound),
        ) and not is_database_io_failure(error):
            raise
        log.info("door.approval_card_interrupted", error_type=type(error).__name__)
        return None


async def _wait_for_poll() -> None:
    await asyncio.sleep(2)


class RoomWriteApprovals:
    """One registry per Discord process, shared by its turn and interaction routes."""

    def __init__(
        self,
        *,
        timeout_at: Callable[[float], asyncio.Timeout] = asyncio.timeout_at,
        wait_for_poll: Callable[[], Awaitable[None]] = _wait_for_poll,
        wait_for_edit_retry: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        self._timeout_at = timeout_at
        self._wait_for_poll = wait_for_poll
        self._wait_for_edit_retry = wait_for_edit_retry
        self._running: set[UUID] = set()
        self._waiters: dict[UUID, _Waiter] = {}
        self._refreshing: dict[UUID, asyncio.Task[None]] = {}
        self._startup_refreshes: set[asyncio.Task[None]] = set()
        self._startup_reads = asyncio.Semaphore(5)
        self._posting: WeakValueDictionary[int, asyncio.Lock] = WeakValueDictionary()

    async def _retry_edit(
        self,
        edit: Callable[[], Awaitable[None]],
        *,
        first_attempt: asyncio.Future[None] | None = None,
    ) -> None:
        for backoff in (*_EDIT_RETRY_DELAYS_S, None):
            delay = backoff
            try:
                await edit()
                return
            except discord.RateLimited as error:
                # discord.py normally waits itself and exposes this if it cannot.
                delay = error.retry_after
            except discord.HTTPException as error:
                if error.status == 429:
                    delay = discord_retry_after(error)
                elif 400 <= error.status < 500:
                    return
            except Exception as error:
                if not isinstance(
                    error, (aiohttp.ClientError, OSError)
                ) and not is_database_io_failure(error):
                    raise
            finally:
                if first_attempt is not None:
                    first_attempt.set_result(None)
                    first_attempt = None
            if backoff is None or delay is None:
                log.warning("door.approval_notice_edit_failed")
                return
            await self._wait_for_edit_retry(delay)

    async def _remove_refused_page(self, message: discord.Message) -> None:
        try:
            async with asyncio.timeout(_EDIT_BUDGET_S):
                await message.delete()
            return
        except discord.NotFound:
            return
        except (discord.HTTPException, discord.RateLimited, aiohttp.ClientError, OSError):
            pass

        view = notice_card(_ENDED)
        view.stop()

        async def edit() -> None:
            await message.edit(view=view, allowed_mentions=discord.AllowedMentions.none())

        await self._queued_edit_with_retry(message, edit, "door.approval_page_cleanup_failed")

    async def _queued_edit_with_retry(
        self, message: discord.Message, edit: Callable[[], Awaitable[None]], failed_event: str
    ) -> None:
        # Keep retries ordered with other edits. Wait only for the first attempt.
        first_attempt = asyncio.get_running_loop().create_future()
        task = queue_card_edit(
            self._retry_edit(edit, first_attempt=first_attempt),
            card_key=("discord", message.id),
            failure_errors=(discord.HTTPException, discord.RateLimited),
            failed_event=failed_event,
        )
        await asyncio.wait(
            {task, first_attempt}, timeout=_EDIT_BUDGET_S, return_when=asyncio.FIRST_COMPLETED
        )

    async def _show_notice(
        self,
        message: discord.Message,
        page: str,
        proof: UUID,
        row: WriteProofRow | None,
        server: DoorServer,
        *,
        waiting: bool = False,
    ) -> None:
        if waiting and row is not None and row.status == "approved":
            notice = WAITING_APPROVAL_NOTICE
        elif row is not None and row.status != "pending":
            notice = _stored_notice(row, server)
        else:
            notice = Notice(_ENDED)
        view = _view(page, notice=notice, proof=proof)

        async def edit() -> None:
            await message.edit(view=view, allowed_mentions=discord.AllowedMentions.none())

        if row is not None and row.status in ("approved", "claimed"):
            await edit_card_within(
                edit(),
                card_key=("discord", message.id),
                budget_s=_EDIT_BUDGET_S,
                failure_errors=(discord.HTTPException, discord.RateLimited),
                failed_event="door.approval_notice_edit_failed",
            )
            return

        await self._queued_edit_with_retry(message, edit, "door.approval_notice_edit_failed")

    async def _observe_card(
        self, sessions: Sessions, row: WriteProofRow, *, startup_clock: Clock | None = None
    ) -> tuple[WriteProofRow, datetime] | None:
        async with (
            self._startup_reads if startup_clock is not None else nullcontext(),
            sessions() as db,
        ):
            observed = await proofs.read_card_proof(
                db,
                tenant=row.tenant_id,
                run=row.run_id,
                proof=row.id,
                clock=startup_clock or database_clock,
            )
            if observed is None or startup_clock is None:
                return observed
            current, now = observed
            needs_recovery = await proofs.startup_approval_needs_recovery(
                db, current, now=now, clock=startup_clock
            )
        if needs_recovery:
            # Recheck under the store's locks. A relay that claimed first keeps its claim.
            recovered = await _close_unanswered(
                sessions, current, recover_approved=True, clock=startup_clock
            )
            return recovered or current, now
        return observed

    def stop_startup_refreshes(self) -> None:
        """Cancel startup watches without waiting for a poll or Discord edit."""
        for task in self._startup_refreshes:
            task.cancel()

    def _start_settlement_refresh(
        self,
        row: WriteProofRow,
        *,
        sessions: Sessions,
        show: Callable[[WriteProofRow], Awaitable[None]],
        may_edit: Callable[[], bool] | None = None,
        observed_at_startup: datetime | None = None,
        db_clock: Clock = database_clock,
    ) -> None:
        watched = ("claimed", "unconfirmed")
        startup = observed_at_startup is not None
        if startup:
            watched += ("approved",)
        if row.status not in watched or row.id in self._refreshing:
            return
        if (
            observed_at_startup is not None
            and row.status == "unconfirmed"
            and row.claimed_at is not None
            and observed_at_startup >= row.claimed_at + timedelta(seconds=_SETTLEMENT_WATCH_S)
        ):
            return

        approval_wait = (
            max(0.0, (row.expires_at - observed_at_startup).total_seconds())
            if row.status == "approved" and observed_at_startup is not None
            else 0.0
        )

        async def refresh() -> None:
            # Relay settlement and its recovery sweep can run in other processes.
            last = row
            notice_ready = observed_at_startup is None or _startup_notice_ready(
                row, observed_at_startup
            )
            loop = asyncio.get_running_loop()
            timer = self._timeout_at(loop.time() + approval_wait + _SETTLEMENT_WATCH_S)
            async with timer:
                while last.status in watched:
                    await self._wait_for_poll()
                    if may_edit is not None and not may_edit():
                        return
                    try:
                        observed = await self._observe_card(
                            sessions, row, startup_clock=db_clock if startup else None
                        )
                    except Exception as error:
                        if not is_database_io_failure(error):
                            raise
                        continue
                    if observed is None:
                        return
                    latest, now = observed
                    if last.status == "approved" and latest.status in ("claimed", "unconfirmed"):
                        timer.reschedule(loop.time() + _SETTLEMENT_WATCH_S)
                    ready = not startup or _startup_notice_ready(latest, now)
                    if ready and (latest.status != last.status or not notice_ready):
                        await show(latest)
                    notice_ready = ready
                    last = latest

        def finished(task: asyncio.Task[None]) -> None:
            self._refreshing.pop(row.id, None)
            self._startup_refreshes.discard(task)
            if (
                not task.cancelled()
                and (error := task.exception()) is not None
                and not isinstance(error, TimeoutError)
            ):
                log.warning("door.approval_notice_read_failed", error_type=type(error).__name__)

        task = asyncio.create_task(refresh(), name="door.approval_notice")
        self._refreshing[row.id] = task
        if startup:
            self._startup_refreshes.add(task)
        task.add_done_callback(finished)

    async def reconcile_startup(
        self,
        rows: Sequence[WriteProofRow],
        *,
        client: discord.Client,
        servers: Sequence[DoorServer],
        may_edit: Callable[[], bool],
        sessions: Sessions,
        db_clock: Clock = database_clock,
    ) -> None:
        """Recover card outcomes using the pre-gateway snapshot of message locators."""
        registered = {server.name: (server, registration_digest(server)) for server in servers}

        async def close_card(candidate: WriteProofRow) -> None:
            user = client.user
            if not may_edit() or user is None:
                return
            source = candidate.evidence.source
            try:
                guild, place = proofs.press_route(source)
                channel_id = int(place)
                guild_id = int(guild) if guild is not None else None
                message_id = int(candidate.card.message_ids[-1])
            except ValueError:
                return
            channel = client.get_partial_messageable(channel_id, guild_id=guild_id)
            message = await channel.fetch_message(message_id)
            if (
                message.author.id != user.id
                or len(message.components) != 1
                or not isinstance(container := message.components[0], discord.Container)
                or not container.children
                or not isinstance(display := container.children[0], discord.TextDisplay)
            ):
                return

            observed = await self._observe_card(sessions, candidate, startup_clock=db_clock)
            if observed is None or not may_edit():
                return
            row, now = observed
            # Request pages use single newlines. The displayed outcome follows a
            # blank line, including on cards posted before pagination labels.
            page = display.content.partition("\n\n")[0]
            current_text = display.content
            has_controls = len(container.children) > 1

            async def show(latest: WriteProofRow, *, after_restart: bool = True) -> None:
                nonlocal current_text, has_controls
                server, digest = registered.get(latest.server, (None, None))
                if digest != latest.evidence.attachment.registration_digest:
                    server = None
                if (
                    latest.status == "done"
                    and server is None
                    and not has_controls
                    and latest.finished_at is not None
                    and current_text.endswith(f"\n\nat <t:{int(latest.finished_at.timestamp())}:F>")
                ):
                    # The original registration may be gone, but its receipt is still on the card.
                    return
                notice = (
                    Notice(_ENDED)
                    if latest.status == "pending"
                    else _stored_notice(latest, server, after_restart=after_restart)
                )
                view = _view(page, notice=notice, proof=latest.id)
                text = next(
                    item.content
                    for item in view.walk_children()
                    if isinstance(item, discord.ui.TextDisplay)
                )
                if text == current_text and not has_controls:
                    return

                async def edit() -> None:
                    nonlocal current_text, has_controls
                    if may_edit():
                        await message.edit(
                            view=view, allowed_mentions=discord.AllowedMentions.none()
                        )
                        current_text = text
                        has_controls = False

                await self._retry_edit(edit)

            notice_ready = _startup_notice_ready(row, now)
            if notice_ready or has_controls:
                await show(row, after_restart=notice_ready)
            if may_edit():
                self._start_settlement_refresh(
                    row,
                    sessions=sessions,
                    show=show,
                    may_edit=may_edit,
                    observed_at_startup=now,
                    db_clock=db_clock,
                )

        for row in rows:
            if not may_edit():
                return
            await self._retry_edit(lambda row=row: close_card(row))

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
        # Keep an absent server absent. str(None) would look like a server id.
        guild = str(interaction.guild_id) if interaction.guild_id is not None else None
        thread = str(interaction.channel_id)
        message = str(interaction.message.id) if interaction.message else ""
        if (
            waiter is None
            or waiter.stopped.is_set()
            or (guild, thread) != proofs.press_route(waiter.row.evidence.source)
            or message != waiter.message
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
        thread: discord.Thread | discord.DMChannel,
        sessions: Sessions,
        apply_live: ApplyCardEvent,
        stopped: asyncio.Event,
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
            or not _posts_to(thread, source, approval)
        ):
            return _DENIED

        card = approval.card
        self._running.add(row.id)
        receive = asyncio.get_running_loop().create_future()
        stop_task = asyncio.create_task(stopped.wait())
        message: discord.Message | None = None
        posted_page = ""
        posted_messages: list[discord.Message] = []
        posting_refused = False
        current = row
        allowed = False
        press_started = False
        hold_until: datetime | None = None
        timer: asyncio.Timeout | None = None
        deadline: float | None = None

        async def close_unsent() -> WriteProofRow | None:
            closed = None
            try:
                closed = await _close_unanswered(
                    sessions, row, stop=stopped.is_set(), confirmation_failed=True, clock=db_clock
                )
            finally:
                if message is not None and not posting_refused:
                    await self._show_notice(message, posted_page, row.id, closed, server)
            return closed

        async def show_settlement(latest: WriteProofRow) -> None:
            if message is not None:
                await self._show_notice(message, posted_page, row.id, latest, server)

        retired = False
        retirement_lock = asyncio.Lock()

        async def retire_unsent() -> None:
            nonlocal retired
            async with retirement_lock:
                if retired:
                    return
                closed = await close_unsent()
                retired = closed is not None
                if closed is not None:
                    self._start_settlement_refresh(closed, sessions=sessions, show=show_settlement)

        async def recheck_before_send() -> str | None:
            try:
                checked = await apply_live(
                    lambda compare: proofs.CheckApproved(row.id, compare=compare)
                )
            except Exception as error:
                if not isinstance(error, ExecutionRefused | TimeoutError) and not (
                    is_database_io_failure(error)
                ):
                    raise
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
            else:
                if checked.row is not None and checked.row.status == "approved":
                    await show_settlement(checked.row)
                    return None
            await retire_unsent()
            return REFUSE_WRITE_NEEDS_PERSON

        try:
            try:
                # An unshowable card, or an uncertain first send, retires the committed
                # row below, so it does not block this person's next request.
                pages = _pages(card, row.id)
                disabled = _view(pages[-1], notice=card.decision, card=card, proof=row.id)
                enabled = _view(
                    pages[-1],
                    notice=card.decision,
                    card=card,
                    proof=row.id,
                    enabled=True,
                )
                async with asyncio.timeout(_EDIT_BUDGET_S), sessions() as db:
                    now = await db_clock(db)
                deadline = (
                    asyncio.get_running_loop().time() + (row.expires_at - now).total_seconds()
                )
                timer = self._timeout_at(deadline)

                async def post_pages() -> bool:
                    nonlocal message, posted_page, current, posting_refused
                    lock = self._posting.setdefault(thread.id, asyncio.Lock())
                    async with lock:
                        for position, page in enumerate(pages):
                            if stopped.is_set() or asyncio.get_running_loop().time() >= deadline:
                                return False
                            # Issuing the card established authority for the first page.
                            if position:
                                posting_refused = True
                                ready = await apply_live(
                                    lambda compare, pos=position: proofs.BeforePost(
                                        row.id, pos, compare=compare
                                    )
                                )
                                current = ready.row or current
                                if ready.outcome is not proofs.Outcome.POST_READY:
                                    return False
                                posting_refused = False
                                if (
                                    stopped.is_set()
                                    or asyncio.get_running_loop().time() >= deadline
                                ):
                                    return False
                            last = position == len(pages) - 1
                            message = await thread.send(
                                view=disabled if last else _view(page, proof=row.id),
                                allowed_mentions=discord.AllowedMentions.none(),
                            )
                            posted_page = page
                            posted_messages.append(message)
                            posting_refused = True
                            posted = await apply_live(
                                lambda compare, pos=position, mid=str(message.id), complete=last: (
                                    proofs.Post(row.id, pos, mid, complete, compare=compare)
                                )
                            )
                            current = posted.row or current
                            if posted.outcome is not (
                                proofs.Outcome.POSTED if last else proofs.Outcome.FRAGMENT_RECORDED
                            ):
                                return False
                            posting_refused = False
                    return True

                async with timer:
                    posting = asyncio.create_task(post_pages())
                    try:
                        done, _ = await asyncio.wait(
                            (posting, stop_task), return_when=asyncio.FIRST_COMPLETED
                        )
                        complete = posting in done and posting.result()
                    finally:
                        if not posting.done():
                            posting.cancel()
                        await asyncio.gather(posting, return_exceptions=True)
                    if complete:
                        assert message is not None
                        if not stopped.is_set() and asyncio.get_running_loop().time() < deadline:
                            self._waiters[row.id] = _Waiter(row, str(message.id), stopped, receive)
                            await asyncio.shield(
                                queue_card_edit(
                                    message.edit(
                                        view=enabled,
                                        allowed_mentions=discord.AllowedMentions.none(),
                                    ),
                                    card_key=("discord", message.id),
                                    failure_errors=(discord.HTTPException,),
                                    failed_event="door.approval_enable_edit_failed",
                                )
                            )
                            ack = await apply_live(
                                lambda compare: proofs.EnableAck(row.id, compare=compare)
                            )
                            current = ack.row or current
                            if ack.outcome is proofs.Outcome.ENABLED:
                                await asyncio.wait(
                                    (receive, stop_task), return_when=asyncio.FIRST_COMPLETED
                                )
                                if (
                                    receive.done()
                                    and not stopped.is_set()
                                    and asyncio.get_running_loop().time() < deadline
                                ):
                                    press = receive.result()
                                    press_started = True
                                    if (
                                        press.answer is proofs.Answer.APPROVE
                                        and tool_approval_may_wait.get()()
                                    ):
                                        hold_until = issued.hold_until
                                    answer = await apply_live(
                                        lambda compare, pressed=press: pressed.event(
                                            row.id, compare, hold_until
                                        )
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

            self._waiters.pop(row.id, None)
            receive.cancel()
            notice_row: WriteProofRow | None = current
            if stopped.is_set() or current.status == "pending":
                allowed = False
                notice_row = await _close_unanswered(
                    sessions,
                    row,
                    stop=stopped.is_set(),
                    expired=(
                        (timer is not None and timer.expired())
                        or (deadline is not None and asyncio.get_running_loop().time() >= deadline)
                    ),
                    confirmation_failed=press_started,
                    clock=db_clock,
                )
            if message is not None and not posting_refused:
                await self._show_notice(
                    message,
                    posted_page,
                    row.id,
                    notice_row,
                    server,
                    waiting=allowed
                    and hold_until is not None
                    and other_tool_decisions_pending.get()(),
                )
            if allowed and stopped.is_set():
                allowed = False
                notice_row = await close_unsent()
        except asyncio.CancelledError:
            # The driver cannot retire an allow it has not received yet. This
            # also covers a Press commit whose acknowledgement was interrupted.
            self._waiters.pop(row.id, None)
            if current.status in ("pending", "approved"):
                cleanup = asyncio.create_task(retire_unsent())
                # A second cancellation cannot interrupt proof retirement or
                # leave a late Approved edit as the last edit on the card.
                while not cleanup.done():
                    try:
                        await asyncio.wait({cleanup})
                    except asyncio.CancelledError:
                        continue
                cleanup.result()
            raise
        except Exception:
            self._waiters.pop(row.id, None)
            await retire_unsent()
            raise
        finally:
            self._waiters.pop(row.id, None)
            receive.cancel()
            stop_task.cancel()
            try:
                if posting_refused:
                    results = await asyncio.gather(
                        *(self._remove_refused_page(page) for page in posted_messages),
                        return_exceptions=True,
                    )
                    for page, result in zip(posted_messages, results, strict=True):
                        if isinstance(result, BaseException):
                            log.warning(
                                "door.approval_page_cleanup_failed",
                                message_id=page.id,
                                error_type=type(result).__name__,
                            )
            finally:
                self._running.remove(row.id)

        if allowed:
            return ToolConfirmationResult(
                allow=True,
                on_card=True,
                retire_unsent=retire_unsent,
                recheck_before_send=recheck_before_send if hold_until is not None else None,
            )
        if notice_row is None:
            if press_started and stopped.is_set():
                return ToolConfirmationResult(
                    allow=False, deny_message=REFUSE_WRITE_NEEDS_PERSON, retire_unsent=retire_unsent
                )
            return _DENIED
        if notice_row.status not in ("denied", "expired"):
            return _DENIED
        return ToolConfirmationResult(
            allow=False,
            deny_message=not_approved_message(
                f"{row.server}/{row.tool}", expired=notice_row.status == "expired"
            ),
        )
