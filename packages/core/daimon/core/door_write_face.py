"""Render one complete approval from the registration and the recorded arguments.

A receiver declares the words. Daimon adds the values exactly as recorded, the requester,
the warning and Cancel. A value that cannot be shown refuses the whole card, with a
fixed reason that never holds a value or a name.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Literal, cast

from daimon.core.config import DoorCard, DoorServer
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_registration import registration_digest
from daimon.core.stores.domain import WriteProofRow, WriteProofStatus


@dataclass(frozen=True)
class Requester:
    discord_id: str
    name: str


@dataclass(frozen=True)
class Facts:
    requester: Requester
    status: WriteProofStatus
    expires_at: int
    finished_at: int | None = None


@dataclass(frozen=True)
class Quote:
    """Words that are not Daimon's own: declared by a receiver, recorded, or a person's name.

    Isolate direction and render every row literally, including wraps. Never parse markup,
    links, mentions or emoji. Refuse if the client cannot preserve it.
    """

    rows: tuple[str, ...]


@dataclass(frozen=True)
class Line:
    """A plain label is Daimon's own. A value's rows have a gutter that no label has."""

    label: str | Quote
    value: Quote


@dataclass(frozen=True)
class Notice:
    lead: str | Quote
    detail: str = ""
    when: int | None = None


@dataclass(frozen=True)
class Button:
    label: str | Quote
    style: Literal["primary", "danger", "secondary"]


@dataclass(frozen=True)
class Card:
    title: Quote
    lines: tuple[Line, ...]
    warning: str
    decision: Notice
    buttons: tuple[Button, ...]


@dataclass(frozen=True)
class ThreadApproval:
    thread_id: str
    card: Card


@dataclass(frozen=True)
class PrivateApproval:
    """A card for the asker's own chat, addressed by its real channel."""

    channel_id: str
    card: Card


@dataclass(frozen=True)
class Refusal:
    title: str
    detail: str


Reason = Literal[
    "It has no approval card for a shared thread.",
    "It has no approval card.",
    "The request is too long to show in full.",
    "The receiver declares no label for one of the arguments.",
    "The request has text that can’t be shown safely.",
    "The requester’s name can’t be shown safely.",
    "The recorded arguments can’t be read back exactly.",
    "The approval has no valid time.",
    "This approval was already posted or answered.",
    "The request doesn’t match its requester or the current registration.",
]


class Unshowable(Exception):
    def __init__(self, reason: Reason) -> None:
        super().__init__(reason)
        self.reason: Reason = reason


def _require(condition: bool, reason: Reason) -> None:
    if not condition:
        raise Unshowable(reason)


def _refusal(server: DoorServer, tool: str, reason: Reason) -> Refusal:
    """Name the write only as the receiver declares it."""
    write = f'"{tool}"' if tool in dict(server.door.tools) else "This tool"
    return Refusal(f"{write} can’t be approved here.", reason)


_LAST_INSTANT = 253402300799
WAITING_APPROVAL_NOTICE = Notice(
    "Approved.", "It starts when every other request is answered or expires."
)


def write_notices(
    done: str, expires_at: int, finished_at: int, *, private: bool = False
) -> dict[WriteProofStatus, Notice]:
    return {
        "pending": Notice(
            "",
            "Expires" if private else "Only the person who asked can answer. Expires",
            expires_at,
        ),
        "approved": Notice("Approved.", "The change will start in a moment."),
        "claimed": Notice("Making the change…"),
        "done": Notice(_quote(done), "at", finished_at),
        "failed": Notice("Couldn't save the change.", "Ask again to retry."),
        "unconfirmed": Notice(
            "I couldn't confirm whether the change was saved.",
            "Check whether it was saved before asking again.",
        ),
        "denied": Notice("Cancelled"),
        "expired": Notice("Expired", "Nothing changed. Ask again if you still want this."),
        "retired": Notice("", "This approval is no longer available."),
    }


def _quote(words: str, gutter: str = "│ ") -> Quote:
    return Quote(tuple(f"{gutter}{row}" for row in words.split("\n")))


def _value(text: str) -> Quote:
    """A value has its own gutter, so no row of it can pass for a label."""
    return _quote(text, "┃ ")


#: Characters that override or isolate direction, and could close the quote's own isolation.
_DIRECTION = frozenset({"LRE", "RLE", "LRO", "RLO", "PDF", "LRI", "RLI", "FSI", "PDI"})


#: Letters and symbols that show nothing: the Hangul fillers and the empty braille cell.
_BLANK = frozenset("\u115f\u1160\u2800\u3164\uffa0")


#: Unassigned and private characters, unusual spaces and line separators.
_UNSEEN = frozenset({"Cn", "Co", "Zs", "Zl", "Zp"})


def shown_string(value: str) -> str:
    """A recorded string that can be shown; quotation marks keep "", "null" and null apart."""
    unsafe: Reason = "The request has text that can’t be shown safely."
    directions: set[str] = set()
    for line in value.split("\n"):
        marks = 0
        base = False
        for char in line:
            category = unicodedata.category(char)
            # Hidden and control characters never get this far: `prepare_arguments` refuses them.
            _require(char not in _BLANK and (char in " \u00a0" or category not in _UNSEEN), unsafe)
            if category.startswith("M"):
                marks += 1
                _require(base and marks <= 3, unsafe)
            else:
                marks = 0
                base = not char.isspace()
            direction = unicodedata.bidirectional(char)
            if direction in ("R", "AL", "L"):
                directions.add("L" if direction == "L" else "R")
    _require(len(directions) < 2 and unicodedata.is_normalized("NFC", value), unsafe)
    return value


def _visible(char: str) -> bool:
    category = unicodedata.category(char)
    return category[0] not in "MZ" and category != "Cf" and char not in _BLANK


def _requester_name(facts: Facts) -> Quote:
    """The requester's name as their chat app shows it, in any script.

    It is a person's own name and not a proposed value, so only what could leave the quote
    is refused, with a name that shows nothing or carries an address.
    """
    name = facts.requester.name
    unsafe: Reason = "The requester’s name can’t be shown safely."
    _require(any(map(_visible, name)) and not re.search(r"\S+@\S+\.\S+", name), unsafe)
    for char in name:
        _require(unicodedata.category(char) not in ("Cc", "Cs", "Zl", "Zp"), unsafe)
        _require(unicodedata.bidirectional(char) not in _DIRECTION, unsafe)
    return _value(name)


def _lines(card: DoorCard, ordered: str) -> list[Line]:
    return [
        Line(_quote(label), _value(f'"{shown}"' if text else shown))
        for _, label, shown, text in card_values(card, ordered)
    ]


type CardValue = tuple[str, str, str, bool]
"""An argument's path, its label, its value, and whether the value is text."""


def card_values(card: DoorCard, ordered: str) -> list[CardValue]:
    """Every recorded value under its declared label, in declared order.

    A list sits where its first label is, with each item's lines together.
    """
    labels = dict(card.fields)
    unlabelled: Reason = "The receiver declares no label for one of the arguments."
    order = {path: index for index, path in enumerate(labels)}
    first: dict[str, int] = {}
    for path, index in order.items():
        first.setdefault(path.partition("[]")[0], index)
    found: list[tuple[tuple[int, int, int], CardValue]] = []

    def visit(value: object, path: str, number: int = 0) -> None:
        if isinstance(value, dict) and (value or not path):
            for key, child in cast("dict[str, object]", value).items():
                _require(bool(key) and "." not in key, unlabelled)
                visit(child, f"{path}.{key}" if path else key, number)
            return
        if isinstance(value, list):
            path += "[]"
            if value:
                for index, item in enumerate(cast("list[object]", value), 1):
                    visit(item, path, number or index)
                return
        _require(path in labels, unlabelled)
        label = " ".join(labels[path].replace("{n}", str(number or "")).split())
        if isinstance(value, str):
            shown = shown_string(value)
        elif isinstance(value, Decimal):
            shown = format(value, "f")
        else:
            shown = json.dumps(value)
        place = (first[path.partition("[]")[0]], number, order[path])
        found.append((place, (path, label, shown, isinstance(value, str))))

    visit(json.loads(ordered, parse_float=Decimal), "")
    return [line for _, line in sorted(found, key=lambda item: item[0])]


def _units(*texts: str | Quote) -> int:
    """UTF-16 code units, as the chat app counts them, with one more for each row."""
    rows = (row for text in texts for row in (text.rows if isinstance(text, Quote) else (text,)))
    return sum(len(row.encode("utf-16-le")) // 2 + 1 for row in rows)


def _largest(card: Card, notices: Mapping[WriteProofStatus, Notice]) -> int:
    """The size of the card in its longest state, so an approved card never stops fitting.

    Each state counts what it shows: buttons while pending, and a time only where it has one.
    """
    parts = (part for line in card.lines for part in (line.label, line.value))
    buttons = _units(*(button.label for button in card.buttons))
    when = _units(f"<t:{_LAST_INSTANT}:F>")
    notice_sizes = (
        _units(notice.lead, notice.detail)
        + (buttons if status == "pending" else 0)
        + (when if notice.when is not None else 0)
        for status, notice in notices.items()
    )
    waiting_size = _units(WAITING_APPROVAL_NOTICE.lead, WAITING_APPROVAL_NOTICE.detail)
    return _units(card.title, card.warning, *parts) + max(waiting_size, max(notice_sizes))


def render_write_face(
    *, server: DoorServer, tool: str, arguments: str, facts: Facts, private: bool = False
) -> Card | Refusal:
    """Show the recorded `arguments` on a card this place may show, whole or not at all.

    A room keeps the same requester's name across card states.
    """
    words = server.door.card_in(tool, private=private)
    if words is None:
        return _refusal(
            server,
            tool,
            "It has no approval card."
            if private
            else "It has no approval card for a shared thread.",
        )
    try:
        exact = prepare_arguments(server.name, tool, arguments.encode()).ordered == arguments
    except (ArithmeticError, LookupError, RecursionError, TypeError, ValueError):
        exact = False
    try:
        _require(exact, "The recorded arguments can’t be read back exactly.")
        notices = write_notices(
            words.done, facts.expires_at, facts.finished_at or 0, private=private
        )
        decision = notices[facts.status]
        _require(
            decision.when is None or 0 < decision.when <= _LAST_INSTANT,
            "The approval has no valid time.",
        )
        irreversible = tool in server.door.cannot_undo
        accept = Button(_quote(words.button), "danger" if irreversible else "primary")
        lines = tuple(_lines(words, arguments))
        if not private:
            lines = (*lines, Line("Requester", _requester_name(facts)))
        card = Card(
            _quote(words.question),
            lines,
            "You can't undo this change." if irreversible else "",
            decision,
            (accept, Button("Cancel", "secondary")),
        )
        # Six messages, each with room for 2,000 UTF-16 code units.
        _require(_largest(card, notices) <= 6 * 2_000, "The request is too long to show in full.")
        return card if facts.status == "pending" else replace(card, buttons=())
    except Unshowable as error:
        return _refusal(server, tool, error.reason)


def render_stored_approval(
    row: WriteProofRow, *, server: DoorServer, facts: Facts
) -> ThreadApproval | PrivateApproval | Refusal:
    """The first message of a pending approval, built from its own record. No other has one."""
    if row.status != "pending" or row.card.message_ids:
        return _refusal(server, row.tool, "This approval was already posted or answered.")
    if (
        row.platform_user_id != facts.requester.discord_id
        or row.server != server.name
        # The digest covers the card words, the tool's kind and its undo mark.
        or row.evidence.attachment.registration_digest != registration_digest(server)
    ):
        return _refusal(
            server,
            row.tool,
            "The request doesn’t match its requester or the current registration.",
        )
    face = render_write_face(
        server=server,
        tool=row.tool,
        arguments=row.arguments,
        facts=replace(facts, status=row.status, expires_at=int(row.expires_at.timestamp())),
        private=row.evidence.source.private,
    )
    if isinstance(face, Refusal):
        return face
    source = row.evidence.source
    if source.private:
        return PrivateApproval(source.parent_channel_id, face)
    return ThreadApproval(source.thread_id, face)
