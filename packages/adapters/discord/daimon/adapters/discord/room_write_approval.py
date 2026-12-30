"""Show and answer a committed write approval in the Discord thread or private chat that asked."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable, Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from uuid import UUID
from weakref import WeakValueDictionary

import aiohttp
import structlog
from daimon.adapters.discord.card import CardView, card_rows, notice_card
from daimon.adapters.discord.embed import escape_markdown
from daimon.adapters.discord.post_transport import discord_retry_after
from daimon.adapters.discord.press import tell_presser
from daimon.core.caller_proof import REFUSE_WRITE_NEEDS_PERSON
from daimon.core.config import DoorServer, card_reading
from daimon.core.db_transient import is_database_io_failure
from daimon.core.door_approval import (
    APPROVAL_UNAVAILABLE,
    WRITE_ALREADY_DONE,
    WRITE_CHECK_FIRST,
    approval_refusal_message,
    approval_refusal_notices,
)
from daimon.core.door_execution import ExecutionRefused, Sessions
from daimon.core.door_issue import WRITE_EXECUTION_REFUSALS, ApplyCardEvent, IssuedApproval
from daimon.core.door_registration import registration_digest
from daimon.core.door_teams import TEAM_LEFT, TEAM_LEFT_NOTICE
from daimon.core.door_write_face import (
    CANCEL,
    NO_UNDO,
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
_ONLY = "Only"
_CAN_ANSWER = "can answer"
_ASKED_BY = "Asked by"
_REQUEST = "Request"
_PAGE = "Page"
_ALREADY_HANDLED = Notice("Already handled.", "This request was not sent again.")
_UNSENT = Notice("Nothing changed.", "Ask again if you still want this.")
_DONE_FALLBACK = "Change saved"
_CONTROL = re.compile(r"room-write:([0-9a-f]{32}):(approve|deny)")
_DENIED = ToolConfirmationResult(allow=False, deny_message=REFUSE_WRITE_NEEDS_PERSON)
_EDIT_BUDGET_S = 2.0
_SETTLEMENT_WATCH_S = 90
# Leave space in Discord's 4,000-unit message budget for the notice and its timestamp.
_PAGE_UNITS = 3400
_MAX_PAGES = 6
_EDIT_RETRY_DELAYS_S = (0.25, 0.5, 1.0)

# A plain value is Latin words and digits, one space apart, with only the marks that labels
# may hold too, less the colon and slash. Discord formats none of them. A full stop only ends
# a word, so nothing reads as a web address, and the start cannot open a list.
_LETTER = "A-Za-z0-9À-ÖØ-öø-ſƠơƯưȘ-țḀ-ỿ"
_WORD = rf"[{_LETTER},'’()&–—-]+\.?"
_PLAIN = re.compile(rf"(?!\d+[.)](?: |$))(?=[{_LETTER}]){_WORD}(?: {_WORD})*")
_DATE = re.compile(r"(?<!\d)\d{4}-\d\d-\d\d(?!\d)")
_DATE_TIME = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}"
    r"(?::[0-9]{2}(?:\.[0-9]{1,6})?)?(?:Z|[+-][0-9]{2}:[0-5][0-9])?"
)
# Text keeps its quotes when its reading looks like a typed value.
_NOT_TEXT = frozenset(
    map(
        card_reading,
        ("true", "false", "null", "none", "nil", "undefined", "empty", "nan", "inf", "infinity"),
    )
)
_DIGIT_READING = card_reading("0123456789")
assert _DIGIT_READING is not None
_NOT_TEXT_NUMBER = re.compile(
    rf"-?[{_DIGIT_READING}.,]+(?:e[–—-]?[{_DIGIT_READING}]+)?"
    rf"|{card_reading('0x')}[{_DIGIT_READING}a-f]+"
)
_NUMBER_GLYPHS = re.compile(r"[IlO0-9.,-]+")
_SCALAR = re.compile(r"true|false|null|-?\d+(?:\.\d+)?")
# A phone may turn this many digits into a link to call.
_PHONE = re.compile(r"(?:\d\D{0,2}){7}")
# About two lines on a phone.
_PLAIN_UNITS = 60
# Discord allows 40 components. Nine are not fields: the container, the question, the page
# line, who can answer, the warning, the separator, the button row and its two buttons.
_FIELD_BLOCKS = 40 - 9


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


def _escaped(text: str | Quote) -> str:
    """Declared words as plain text. A label such as "1. Name" would start a numbered list."""
    return re.sub(r"^(\d+)\.", r"\1\\.", escape_markdown(_words(text)))


def _own_words(card: Card) -> re.Pattern[str]:
    """Words of the card in any state. No plain value may hold them."""
    texts = [
        card.title,
        card.done,
        NO_UNDO,
        CANCEL,
        _ENDED,
        _NOT_YOURS,
        "Requester",
        _ONLY,
        _CAN_ANSWER,
        _ASKED_BY,
        _REQUEST,
        _PAGE,
        _DONE_FALLBACK,
        WRITE_CHECK_FIRST,
        WRITE_ALREADY_DONE,
        TEAM_LEFT_NOTICE,
        *approval_refusal_notices(),
    ]
    texts += [part.label for part in (*card.lines, *card.buttons)]
    notices = write_notices("", 0, 0)
    # The receipt's declared wording is in card.done. Its only fixed detail joins the time.
    del notices["done"]
    for notice in (*notices.values(), WAITING_APPROVAL_NOTICE, _ALREADY_HANDLED, _UNSENT):
        texts += [notice.lead, notice.detail]
    sentences = (part for text in texts for part in re.split(r"(?<=[.?!…])\s+", _words(text)))
    words = {
        reading
        for sentence in sentences
        if (reading := card_reading(sentence.rstrip(".?!…"), allow_unnamed=True))
    }
    return re.compile(rf"(?<!\w)(?:{'|'.join(map(re.escape, words))})(?!\w)")


def _is_calendar_date(text: str) -> bool:
    try:
        date.fromisoformat(text)
    except ValueError:
        return False
    return True


def _without_dates(text: str) -> str:
    """Keep false dates in the text so the phone number check still sees their digits."""
    return _DATE.sub(lambda match: "" if _is_calendar_date(match[0]) else match[0], text)


def _is_calendar_datetime(text: str) -> bool:
    if (match := _DATE_TIME.fullmatch(text)) is None:
        return False
    try:
        datetime.fromisoformat(match[0])
    except ValueError:
        return False
    return True


def _looks_typed(text: str, reading: str) -> bool:
    reading = reading.rstrip(".,")
    if reading in _NOT_TEXT:
        return True
    text = text.rstrip(".,")
    # Require a written digit or only digit glyphs, except title-case words over two letters.
    word_case = len(text) > 2 and text.isalpha() and text.istitle()
    has_digit_glyphs = re.search(r"[0-9]", text) or (
        _NUMBER_GLYPHS.fullmatch(text) and not word_case
    )
    return bool(has_digit_glyphs and _NOT_TEXT_NUMBER.fullmatch(reading))


def _plain(value: Quote, own_words: re.Pattern[str]) -> str | None:
    """A simple value as plain text, or None when it needs its box.

    A recorded string has quotation marks in the box. Plain text drops them, so a string that
    reads as a number, a truth value or nothing keeps its box.
    """
    if len(value.rows) != 1:
        return None
    shown = value.rows[0].removeprefix("┃ ")
    is_text = shown.startswith('"')
    is_datetime = False
    if is_text:
        text = shown[1:-1]
        is_datetime = _is_calendar_datetime(text)
        if not is_datetime:
            worded = re.search(r"[^\W\d]", text) or (
                _DATE.fullmatch(text) and _is_calendar_date(text)
            )
            if not worded or not _PLAIN.fullmatch(text):
                return None
    elif _SCALAR.fullmatch(shown):
        text = shown
    else:
        return None
    if _units(text) > _PLAIN_UNITS:
        return None
    reading = card_reading(text)
    if (
        reading is None
        or (is_text and _looks_typed(text, reading))
        or (not is_datetime and _PHONE.search(_without_dates(text)))
        or own_words.search(reading)
    ):
        return None
    return f"\u2068{text}\u2069"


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


def _split_private_pages(card: Card, page_budget: int) -> list[str]:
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


def _private_pages(card: Card, proof: UUID) -> list[str]:
    pages = _split_private_pages(card, _PAGE_UNITS)
    if len(pages) == 1:
        return pages

    def heading(number: int, total: int) -> str:
        return f"{_REQUEST} {proof.hex[:8]}. {_PAGE} {number} of {total}\n"

    pages = _split_private_pages(card, _PAGE_UNITS - _units(heading(_MAX_PAGES, _MAX_PAGES)))
    return [heading(number, len(pages)) + page for number, page in enumerate(pages, 1)]


def _split_pages(card: Card, page_budget: int) -> list[list[str]]:
    # The question leads every page, as a small heading like other Daimon cards.
    title = f"### {_escaped(card.title)}"
    room = page_budget - _units(title) - 2
    pages = [[title]]

    def used() -> int:
        # Two more for a blank line, which separates fields that share a block.
        return sum(_units(part) + 2 for part in pages[-1])

    def append(part: str) -> None:
        if _units(part) > room:
            raise _Unshowable
        if used() + _units(part) <= page_budget:
            pages[-1].append(part)
        else:
            pages.append([title, part])

    own_words = _own_words(card)
    for line in card.lines:
        # A plain value can hold no star, so only a label is bold.
        label = f"**{_escaped(line.label)}**"
        plain = _plain(line.value, own_words)
        if plain is not None and _units(f"{label}\n{plain}") <= room:
            append(f"{label}\n{plain}")
            continue
        field = f"{label}\n{_literal(line.value)}"
        if _units(field) > room:
            for part in _field_parts(label, line.value, page_budget - used(), room):
                append(part)
        else:
            append(field)
    if len(pages) > _MAX_PAGES:
        raise _Unshowable
    return pages


def _pages(card: Card, proof: UUID) -> list[tuple[str, ...]]:
    """The text blocks of each page: the question, the fields, and a page line if it needs one."""

    def footer(number: int, total: int) -> str:
        return f"-# {_REQUEST} {proof.hex[:8]}. {_PAGE} {number} of {total}"

    pages = _split_pages(card, _PAGE_UNITS)
    if len(pages) > 1:
        pages = _split_pages(card, _PAGE_UNITS - _units(footer(_MAX_PAGES, _MAX_PAGES)) - 2)
    blocks: list[tuple[str, ...]] = []
    for number, (title, *fields) in enumerate(pages, 1):
        size = max(1, -(-len(fields) // _FIELD_BLOCKS))
        groups = ["\n\n".join(fields[at : at + size]) for at in range(0, len(fields), size)]
        last = [footer(number, len(pages))] if len(pages) > 1 else []
        blocks.append((title, *groups, *last))
    return blocks


def _posted_request(texts: Sequence[str]) -> tuple[tuple[str, ...], bool]:
    """The request on a posted card, and whether the card is in the form that tags the asker.

    A field starts with its bold label, so no value can start one of these later blocks.
    Older cards held everything in one text, with the outcome after a blank line.
    """
    if not texts[0].startswith("### "):
        return (texts[0].partition("\n\n")[0],), False
    later = (
        index
        for index, text in enumerate(texts)
        if text == NO_UNDO or text.startswith((f"-# {_ONLY} <@", f"-# {_ASKED_BY} <@"))
    )
    return tuple(texts[: next(later, len(texts))]), True


def _tag(asker: str) -> str:
    # From the recorded id, never a name. Every send and edit allows no mentions.
    if not re.fullmatch(r"[0-9]{1,20}", asker):
        raise _Unshowable
    return f"<@{asker}>"


def _outcome(notice: Notice) -> str:
    if isinstance(notice.lead, Quote):
        # The receiver's words are constrained like its labels. "at" would join a finished
        # sentence to the time.
        words = _escaped(notice.lead)
        joined = "" if words.endswith((".", "!", "?")) else " at"
        return f"**{words}**{joined} <t:{notice.when}:F>"
    lead, *more = re.split(r"(?<=[.?!…]) ", notice.lead, maxsplit=1)
    return "\n".join(filter(None, (f"**{lead}**" if lead else "", *more, notice.detail)))


def _view(
    page: str | Sequence[str],
    *,
    asker: str | None = None,
    warning: str = "",
    notice: Notice | None = None,
    card: Card | None = None,
    proof: UUID,
    enabled: bool = False,
) -> discord.ui.LayoutView:
    controls: list[discord.ui.Button[discord.ui.LayoutView]] = []
    if card is not None:
        warning = card.warning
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
    if isinstance(page, str):
        if notice is not None:
            lead = _literal(notice.lead) if isinstance(notice.lead, Quote) else notice.lead
            detail = notice.detail
            if notice.when is not None:
                time_format = "F" if notice.detail == "at" else "R"
                detail += f" <t:{notice.when}:{time_format}>"
            page = "\n\n".join(filter(None, (page, lead, detail)))
        texts = [page]
    else:
        texts = list(page)
        if notice is not None and card is not None and asker is not None:
            texts.extend(
                (
                    f"-# {_ONLY} {_tag(asker)} {_CAN_ANSWER}. {notice.detail} <t:{notice.when}:R>",
                    warning,
                )
            )
        elif notice is not None:
            texts.extend(
                (warning, f"-# {_ASKED_BY} {_tag(asker)}" if asker else "", _outcome(notice))
            )
    # Use the same unaccented container, separator and action row as the turn card.
    view = CardView(timeout=None)
    container: discord.ui.Container[discord.ui.LayoutView] = discord.ui.Container(
        *map(discord.ui.TextDisplay[discord.ui.LayoutView], filter(None, texts))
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
    row: WriteProofRow,
    server: DoorServer | None,
    *,
    after_restart: bool = False,
    observation: proofs.CardObservation | None = None,
) -> Notice:
    status = row.status
    if proofs.unsent_card(row) or status == "pending":
        if observation is not None and observation.check_before_retry:
            status = "unconfirmed"
        elif observation is not None and observation.already_handled:
            return _ALREADY_HANDLED
        elif status == "pending":
            return Notice(_ENDED)
        elif status != "expired":
            return _UNSENT
    elif status == "retired" or (after_restart and status == "claimed"):
        status = "unconfirmed"
    words = (
        server.door.card_in(row.tool, private=row.evidence.source.private)
        if server is not None
        else None
    )
    notices = write_notices(
        words.done if words is not None else _DONE_FALLBACK,
        int(row.expires_at.timestamp()),
        int(row.finished_at.timestamp()) if row.finished_at is not None else 0,
    )
    if status == "expired" and row.answered_at is not None:
        return Notice("Expired", approval_refusal_message("expired"))
    if status == "expired" and row.evidence.source.private:
        # One person, and they never answered: say so as the other direct-message cards do.
        return Notice("Not answered in time.", notices[status].detail)
    return notices[status]


def _startup_notice_ready(row: WriteProofRow, now: datetime) -> bool:
    if row.status == "claimed" and row.claimed_at is not None:
        return now >= row.claimed_at + proofs.CLAIM_ABANDON_AFTER
    return row.status != "approved"


def _confirmed_refusal(
    row: WriteProofRow | None, observation: proofs.CardObservation | None, refusal: str | None
) -> str | None:
    if observation is not None:
        row = observation.row
    if (row is not None and row.status in ("claimed", "unconfirmed")) or (
        observation is not None and observation.check_before_retry
    ):
        return WRITE_CHECK_FIRST
    if (row is not None and row.status == "done") or (
        observation is not None and observation.already_handled
    ):
        return WRITE_ALREADY_DONE
    return refusal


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
            elif confirmation_failed:
                # The press may have committed with a later expiry before
                # its acknowledgement was interrupted.
                result = await proofs.apply(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    event=proofs.ConfirmFailed(row.id),
                    clock=clock,
                )
                if result.row is not None:
                    return result.row, 0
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
        may_edit: Callable[[], bool] = lambda: True,
    ) -> None:
        self._timeout_at = timeout_at
        self._wait_for_poll = wait_for_poll
        self._wait_for_edit_retry = wait_for_edit_retry
        self._may_edit = may_edit
        self._running: set[UUID] = set()
        self._waiters: dict[UUID, _Waiter] = {}
        self._refreshing: dict[UUID, asyncio.Task[None]] = {}
        self._refreshes_stopped = False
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
        if not self._may_edit():
            return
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
            if self._may_edit():
                await message.edit(view=view, allowed_mentions=discord.AllowedMentions.none())

        await self._queued_edit_with_retry(message, edit, "door.approval_page_cleanup_failed")

    async def _queued_edit_with_retry(
        self,
        message: discord.Message,
        edit: Callable[[], Awaitable[None]],
        failed_event: str,
        *,
        watching: bool = False,
    ) -> None:
        # Keep retries ordered with other edits. Wait only for the first attempt.
        first_attempt = None if watching else asyncio.get_running_loop().create_future()
        task = queue_card_edit(
            self._retry_edit(edit, first_attempt=first_attempt),
            card_key=("discord", message.id),
            failure_errors=(discord.HTTPException, discord.RateLimited),
            failed_event=failed_event,
        )
        if first_attempt is None:
            await task
        else:
            await asyncio.wait(
                {task, first_attempt}, timeout=_EDIT_BUDGET_S, return_when=asyncio.FIRST_COMPLETED
            )

    async def _show_notice(
        self,
        message: discord.Message,
        page: str | Sequence[str],
        proof: UUID,
        result: WriteProofRow | proofs.CardObservation | None,
        server: DoorServer,
        *,
        asker: str | None,
        warning: str,
        watching: bool = False,
        waiting: bool = False,
        refusal: str | None = None,
    ) -> None:
        row, observation = (
            (result.row, result) if isinstance(result, proofs.CardObservation) else (result, None)
        )
        if (
            refusal is not None
            and (row is None or row.status == "pending" or proofs.unsent_card(row))
            and (
                observation is None
                or not (observation.check_before_retry or observation.already_handled)
            )
        ):
            notice = Notice(TEAM_LEFT_NOTICE if refusal == TEAM_LEFT else refusal)
        elif waiting and row is not None and row.status == "approved":
            notice = WAITING_APPROVAL_NOTICE
        elif row is not None and row.status != "pending":
            notice = _stored_notice(row, server, observation=observation)
        else:
            notice = Notice(_ENDED)
        view = _view(page, asker=asker, warning=warning, notice=notice, proof=proof)

        async def edit() -> None:
            if self._may_edit():
                await message.edit(view=view, allowed_mentions=discord.AllowedMentions.none())

        if not watching and row is not None and row.status in ("approved", "claimed"):
            await edit_card_within(
                edit(),
                card_key=("discord", message.id),
                budget_s=_EDIT_BUDGET_S,
                failure_errors=(discord.HTTPException, discord.RateLimited),
                failed_event="door.approval_notice_edit_failed",
            )
            return

        await self._queued_edit_with_retry(
            message, edit, "door.approval_notice_edit_failed", watching=watching
        )

    async def _observe_card(
        self,
        sessions: Sessions,
        row: WriteProofRow,
        *,
        clock: Clock,
        startup: bool = False,
    ) -> proofs.CardObservation | None:
        for recover in (startup, False):
            async with (
                asyncio.timeout(_EDIT_BUDGET_S),
                self._startup_reads if startup else nullcontext(),
                sessions() as db,
            ):
                observed = await proofs.observe_card_proof(
                    db,
                    tenant=row.tenant_id,
                    run=row.run_id,
                    proof=row.id,
                    clock=clock,
                    include_pending=not startup,
                )
                if observed is None or not recover:
                    return observed
                row = observed.row
                if not await proofs.startup_approval_needs_recovery(
                    db, row, now=observed.now, clock=clock
                ):
                    return observed
            # Re-read after the locked recovery. The relay may have claimed
            # first, or the row may have been deleted.
            row = await _close_unanswered(sessions, row, recover_approved=True, clock=clock) or row

    def stop_refreshes(self) -> None:
        self._refreshes_stopped = True
        for task in self._refreshing.values():
            task.cancel()

    def _start_settlement_refresh(
        self,
        initial: proofs.CardObservation,
        *,
        sessions: Sessions,
        show: Callable[[proofs.CardObservation], Awaitable[None]],
        startup: bool = False,
        db_clock: Clock = database_clock,
        retry_close: Callable[[], Awaitable[WriteProofRow | None]] | None = None,
        notice_uncertain: bool = False,
    ) -> None:
        row = initial.row
        watch_window = timedelta(seconds=_SETTLEMENT_WATCH_S)

        def watch_end(observed: proofs.CardObservation) -> datetime | None:
            current = observed.row
            anchors = [observed.twin_watch_at]
            if current.status in ("claimed", "unconfirmed"):
                anchors.append(current.claimed_at)
            if startup and current.status == "approved":
                anchors.append(current.expires_at)
            latest = max((anchor for anchor in anchors if anchor is not None), default=None)
            return latest + watch_window if latest is not None else None

        end = watch_end(initial)
        if (
            self._refreshes_stopped
            or end is None
            or end <= initial.now
            or row.id in self._refreshing
            or not self._may_edit()
        ):
            return

        async def refresh(watch_until: datetime) -> None:
            # Relay settlement and its recovery sweep can run in other processes.
            last = initial
            notice_ready = not notice_uncertain and (
                not startup or _startup_notice_ready(row, initial.now)
            )
            loop = asyncio.get_running_loop()
            timer = self._timeout_at(loop.time() + (watch_until - initial.now).total_seconds())
            async with timer:
                while True:
                    await self._wait_for_poll()
                    if not self._may_edit():
                        return
                    try:
                        observed = await self._observe_card(
                            sessions, row, clock=db_clock, startup=startup
                        )
                        if (
                            retry_close is not None
                            and observed is not None
                            and observed.row.status in ("pending", "approved")
                        ):
                            if await retry_close() is None:
                                continue
                            observed = await self._observe_card(sessions, row, clock=db_clock)
                            if observed is not None and observed.row.status in (
                                "pending",
                                "approved",
                            ):
                                continue
                    except Exception as error:
                        if not is_database_io_failure(error):
                            raise
                        continue
                    if observed is None or not self._may_edit():
                        return
                    latest, now = observed.row, observed.now
                    ready = not startup or _startup_notice_ready(latest, now)
                    if ready and (
                        not notice_ready
                        or latest.status != last.row.status
                        or observed.check_before_retry != last.check_before_retry
                        or observed.already_handled != last.already_handled
                    ):
                        await show(observed)
                    notice_ready = ready
                    last = observed
                    next_end = watch_end(observed)
                    if next_end is None or next_end <= now:
                        return
                    if next_end != watch_until:
                        timer.reschedule(loop.time() + (next_end - now).total_seconds())
                        watch_until = next_end

        def finished(task: asyncio.Task[None]) -> None:
            self._refreshing.pop(row.id, None)
            if (
                not task.cancelled()
                and (error := task.exception()) is not None
                and not isinstance(error, TimeoutError)
            ):
                log.warning("door.approval_notice_read_failed", error_type=type(error).__name__)

        task = asyncio.create_task(refresh(end), name="door.approval_notice")
        self._refreshing[row.id] = task
        task.add_done_callback(finished)

    async def reconcile_startup(
        self,
        rows: Sequence[WriteProofRow],
        *,
        client: discord.Client,
        servers: Sequence[DoorServer],
        sessions: Sessions,
        db_clock: Clock = database_clock,
    ) -> None:
        """Recover card outcomes using the pre-gateway snapshot of message locators."""
        registered = {server.name: (server, registration_digest(server)) for server in servers}

        async def close_card(candidate: WriteProofRow) -> None:
            user = client.user
            if not self._may_edit() or user is None:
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
                or not isinstance(container.children[0], discord.TextDisplay)
            ):
                return

            observed = await self._observe_card(sessions, candidate, clock=db_clock, startup=True)
            if observed is None or not self._may_edit():
                return
            row, now = observed.row, observed.now
            current_texts = [
                item.content for item in container.children if isinstance(item, discord.TextDisplay)
            ]
            blocks, tagged = _posted_request(current_texts)
            page = blocks if tagged else blocks[0]
            warning = NO_UNDO if tagged and NO_UNDO in current_texts else ""
            asker = row.platform_user_id if tagged else None
            has_controls = any(isinstance(item, discord.ActionRow) for item in container.children)

            async def show(
                observation: proofs.CardObservation, *, after_restart: bool = True
            ) -> None:
                nonlocal current_texts, has_controls
                latest = observation.row
                server, digest = registered.get(latest.server, (None, None))
                if digest != latest.evidence.attachment.registration_digest:
                    server = None
                if (
                    latest.status == "done"
                    and server is None
                    and not has_controls
                    and latest.finished_at is not None
                    and current_texts[-1].endswith(
                        f" <t:{int(latest.finished_at.timestamp())}:F>"
                        if tagged
                        else f"\n\nat <t:{int(latest.finished_at.timestamp())}:F>"
                    )
                ):
                    # The original registration may be gone, but its receipt is still on the card.
                    return
                notice = _stored_notice(
                    latest, server, after_restart=after_restart, observation=observation
                )
                try:
                    view = _view(page, asker=asker, warning=warning, notice=notice, proof=latest.id)
                except _Unshowable:
                    return
                texts = [
                    item.content
                    for item in view.walk_children()
                    if isinstance(item, discord.ui.TextDisplay)
                ]
                if texts == current_texts and not has_controls:
                    return

                async def edit() -> None:
                    nonlocal current_texts, has_controls
                    if self._may_edit():
                        await message.edit(
                            view=view, allowed_mentions=discord.AllowedMentions.none()
                        )
                        current_texts = texts
                        has_controls = False

                await self._retry_edit(edit)

            notice_ready = _startup_notice_ready(row, now)
            if notice_ready or has_controls:
                await show(observed, after_restart=notice_ready)
            self._start_settlement_refresh(
                observed, sessions=sessions, show=show, startup=True, db_clock=db_clock
            )

        # Settle interrupted approvals before repeats read their outcomes.
        for row in sorted(rows, key=lambda candidate: candidate.status != "approved"):
            if not self._may_edit():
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
        if not self._may_edit():
            return True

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
            await tell_presser(interaction, _ENDED, done=True)
        elif user != waiter.row.platform_user_id:
            await tell_presser(interaction, _NOT_YOURS)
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
        posted_page: str | Sequence[str] = ""
        asker = row.platform_user_id if isinstance(approval, ThreadApproval) else None
        posted_messages: list[discord.Message] = []
        posting_refused = False
        current = row
        allowed = False
        press_started = False
        pressed_approve = False
        refusal: str | None = None
        hold_until: datetime | None = None
        timer: asyncio.Timeout | None = None
        deadline: float | None = None

        async def show_current(
            current_row: WriteProofRow | None,
            *,
            allow_approved: bool = False,
            waiting: bool = False,
            retry_close: Callable[[], Awaitable[WriteProofRow | None]] | None = None,
        ) -> str | None:
            if message is None or posting_refused:
                return refusal
            posted = message

            async def show_settlement(observed: proofs.CardObservation) -> None:
                await self._show_notice(
                    posted,
                    posted_page,
                    row.id,
                    observed,
                    server,
                    asker=asker,
                    warning=card.warning,
                    watching=True,
                    refusal=refusal,
                )

            observation = None
            uncertain = False
            if (
                current_row is None
                or proofs.unsent_card(current_row)
                or current_row.status in ("claimed", "unconfirmed")
            ):
                try:
                    observation = await self._observe_card(
                        sessions, current_row or row, clock=db_clock
                    )
                except Exception as error:
                    if not is_database_io_failure(error):
                        raise
                    log.info("door.approval_notice_read_failed", error_type=type(error).__name__)
                uncertain = observation is None or (
                    current_row is None and observation.row.status in ("pending", "approved")
                )
            known = observation.row if observation is not None else current_row
            uncertain = uncertain or (
                not allow_approved and known is not None and known.status == "approved"
            )
            shown_refusal = (
                APPROVAL_UNAVAILABLE
                if uncertain
                else _confirmed_refusal(current_row, observation, refusal)
            )
            if uncertain:
                # The close or sibling read could not confirm what happened.
                now = datetime.now(UTC)
                observation = proofs.CardObservation(known or row, now, twin_watch_at=now)
            if not self._may_edit():
                return shown_refusal
            await self._show_notice(
                posted,
                posted_page,
                row.id,
                None if uncertain else observation or current_row,
                server,
                asker=asker,
                warning=card.warning,
                waiting=waiting,
                refusal=shown_refusal,
            )
            if observation is not None:
                self._start_settlement_refresh(
                    observation,
                    sessions=sessions,
                    show=show_settlement,
                    db_clock=db_clock,
                    retry_close=retry_close if uncertain else None,
                    notice_uncertain=uncertain,
                )
            return shown_refusal

        async def close_failed() -> WriteProofRow | None:
            return await _close_unanswered(
                sessions, row, stop=stopped.is_set(), confirmation_failed=True, clock=db_clock
            )

        retirement: tuple[WriteProofRow | None, str | None] = (None, None)
        retirement_lock = asyncio.Lock()

        async def retire() -> tuple[WriteProofRow | None, str | None]:
            nonlocal retirement
            async with retirement_lock:
                if retirement[0] is None or retirement[0].status == "approved":
                    closed = None
                    try:
                        closed = await close_failed()
                    finally:
                        shown_refusal = await show_current(closed, retry_close=close_failed)
                    retirement = closed, shown_refusal
                return retirement

        async def retire_unsent() -> None:
            await retire()

        async def recheck_before_send() -> str | None:
            nonlocal refusal
            reason = "ended"
            try:
                checked = await apply_live(
                    lambda compare: proofs.CheckApproved(row.id, compare=compare)
                )
            except WRITE_EXECUTION_REFUSALS as error:
                reason = error.reason
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
            except Exception as error:
                if not is_database_io_failure(error):
                    raise
                reason = "unavailable"
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
            else:
                if checked.row is not None and checked.row.status == "approved":
                    if message is not None:
                        await self._show_notice(
                            message,
                            posted_page,
                            row.id,
                            checked.row,
                            server,
                            asker=asker,
                            warning=card.warning,
                        )
                    return None
                if checked.row is not None and checked.row.status == "expired":
                    reason = "expired"
            refusal = approval_refusal_message(reason)
            _, shown_refusal = await retire()
            return shown_refusal

        try:
            try:
                # An unshowable card, or an uncertain first send, retires the committed
                # row below, so it does not block this person's next request.
                pages = _private_pages(card, row.id) if asker is None else _pages(card, row.id)
                disabled = _view(
                    pages[-1],
                    asker=asker,
                    notice=card.decision,
                    card=card,
                    proof=row.id,
                )
                enabled = _view(
                    pages[-1],
                    asker=asker,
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
                            if (
                                not self._may_edit()
                                or stopped.is_set()
                                or asyncio.get_running_loop().time() >= deadline
                            ):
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
                                    not self._may_edit()
                                    or stopped.is_set()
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

                async def enable(posted: discord.Message) -> bool:
                    if not self._may_edit():
                        return False
                    await posted.edit(view=enabled, allowed_mentions=discord.AllowedMentions.none())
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
                        if (
                            self._may_edit()
                            and not stopped.is_set()
                            and asyncio.get_running_loop().time() < deadline
                        ):
                            self._waiters[row.id] = _Waiter(row, str(message.id), stopped, receive)
                            enabled_on_card = await asyncio.shield(
                                queue_card_edit(
                                    enable(message),
                                    card_key=("discord", message.id),
                                    failure_errors=(discord.HTTPException,),
                                    failed_event="door.approval_enable_edit_failed",
                                )
                            )
                            if not enabled_on_card or not self._may_edit():
                                raise ExecutionRefused("changed")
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
                                    and self._may_edit()
                                    and not stopped.is_set()
                                    and asyncio.get_running_loop().time() < deadline
                                ):
                                    press = receive.result()
                                    press_started = True
                                    pressed_approve = press.answer is proofs.Answer.APPROVE
                                    if pressed_approve and tool_approval_may_wait.get()():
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
                                    if pressed_approve and not allowed:
                                        reason = (
                                            "expired" if current.status == "expired" else "ended"
                                        )
                                        refusal = approval_refusal_message(reason)
            except _Unshowable:
                log.info("door.approval_refused", reason="card_unshowable")
            except (
                discord.HTTPException,
                *WRITE_EXECUTION_REFUSALS,
                TimeoutError,
            ) as error:
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
                if pressed_approve:
                    reason = (
                        error.reason
                        if isinstance(error, WRITE_EXECUTION_REFUSALS)
                        else "unavailable"
                    )
                    refusal = approval_refusal_message(reason)
            except Exception as error:
                if not is_database_io_failure(error):
                    raise
                log.info("door.approval_card_interrupted", error_type=type(error).__name__)
                if pressed_approve:
                    refusal = approval_refusal_message("unavailable")

            self._waiters.pop(row.id, None)
            receive.cancel()
            notice_row: WriteProofRow | None = current
            retry_close = None
            if stopped.is_set() or current.status == "pending":
                if pressed_approve and stopped.is_set() and refusal is None:
                    refusal = approval_refusal_message("ended")
                allowed = False
                expired = (timer is not None and timer.expired()) or (
                    deadline is not None and asyncio.get_running_loop().time() >= deadline
                )

                async def close_card() -> WriteProofRow | None:
                    return await _close_unanswered(
                        sessions,
                        row,
                        stop=stopped.is_set(),
                        expired=expired,
                        confirmation_failed=press_started,
                        clock=db_clock,
                    )

                notice_row = await close_card()
                retry_close = close_card
            shown_refusal = await show_current(
                notice_row,
                allow_approved=allowed,
                waiting=allowed and hold_until is not None and other_tool_decisions_pending.get()(),
                retry_close=retry_close,
            )
            if allowed and stopped.is_set():
                allowed = False
                refusal = approval_refusal_message("ended")
                notice_row, shown_refusal = await retire()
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
        if shown_refusal is not None:
            return ToolConfirmationResult(
                allow=False,
                deny_message=shown_refusal,
                retire_unsent=(
                    retire_unsent
                    if stopped.is_set() and (notice_row is None or notice_row.status == "approved")
                    else None
                ),
            )
        if notice_row is None:
            return _DENIED
        if notice_row.status not in ("denied", "expired"):
            return _DENIED
        return ToolConfirmationResult(
            allow=False,
            deny_message=not_approved_message(
                f"{row.server}/{row.tool}",
                expired=notice_row.status == "expired",
                reviewed_titles={server.name: server.door.titles},
            ),
        )
