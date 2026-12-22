"""Render one complete approval from the registration and the recorded arguments.

A receiver declares the words. Daimon adds the values exactly as recorded, the requester,
the warning and Cancel. A value that cannot be shown refuses the whole card.
"""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, replace
from decimal import Decimal
from typing import Literal, cast

from daimon.core.config import DoorCard, DoorServer
from daimon.core.door_arguments import ExactArguments, prepare_arguments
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
    """Show the label and the value differently, and never join them into one text.

    A plain label is Daimon's own and must not look like a quoted one.
    """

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
class Refusal:
    title: str = "I can’t show this request safely."
    detail: str = "Nothing can be approved."


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("undisplayable")


def _instant(value: int | None) -> int:
    if value is None or not 0 < value <= 253402300799:
        raise ValueError("undisplayable time")
    return value


def _decision(facts: Facts, done: str) -> Notice:
    expiry = _instant(facts.expires_at)
    if facts.status == "done":
        return Notice(_quote(done), "at", _instant(facts.finished_at))
    return {
        "pending": Notice("", "Only the person who asked can answer. Expires", expiry),
        "approved": Notice("Approved.", "The change will start in a moment."),
        "claimed": Notice("Making the change…"),
        "failed": Notice("Couldn't save the change.", "Ask again to retry."),
        "unconfirmed": Notice("I couldn't confirm whether the change was saved."),
        "denied": Notice("Cancelled"),
        "expired": Notice("Expired"),
        "retired": Notice("", "This approval is no longer available."),
    }[facts.status]


def _quote(value: str) -> Quote:
    return Quote(tuple(f"│ {row}" for row in value.split("\n")))


#: Characters that override or isolate direction, and could close the quote's own isolation.
_DIRECTION = frozenset({"LRE", "RLE", "LRO", "RLO", "PDF", "LRI", "RLI", "FSI", "PDI"})


#: Letters and symbols that show nothing: the Hangul fillers and the empty braille cell.
_BLANK = frozenset("\u115f\u1160\u2800\u3164\uffa0")


def _string(value: str) -> str:
    """A recorded string in quotation marks, which keep "", "null" and null apart."""
    directions: set[str] = set()
    for line in value.split("\n"):
        marks = 0
        base = False
        for char in line:
            category = unicodedata.category(char)
            _require(char not in _BLANK and (char == " " or category[0] not in "CZ"))
            if category.startswith("M"):
                marks += 1
                _require(base and marks <= 3)
            else:
                marks = 0
                base = char != " "
            direction = unicodedata.bidirectional(char)
            if direction in ("R", "AL", "L"):
                directions.add("L" if direction == "L" else "R")
    _require(len(directions) < 2)
    return f'"{value}"'


def _visible(char: str) -> bool:
    category = unicodedata.category(char)
    return category[0] not in "MZ" and category != "Cf" and char not in _BLANK


def _requester_name(facts: Facts) -> Quote:
    """The requester's name as their chat app shows it, in any script.

    It is a person's own name and not a proposed value, so only what could leave the quote
    is refused, with a name that shows nothing or carries an address.
    """
    name = facts.requester.name
    _require(any(map(_visible, name)) and not re.search(r"\S+@\S+\.\S+", name))
    for char in name:
        _require(unicodedata.category(char) not in ("Cc", "Cs", "Zl", "Zp"))
        _require(unicodedata.bidirectional(char) not in _DIRECTION)
    return _quote(name)


def _lines(card: DoorCard, ordered: str) -> list[Line]:
    """Every recorded value under its declared label, in declared order.

    A list sits where its first label is, with each item's lines together.
    """
    labels = dict(card.fields)
    order = {path: index for index, path in enumerate(labels)}
    first: dict[str, int] = {}
    for path, index in order.items():
        first.setdefault(path.partition("[]")[0], index)
    found: list[tuple[tuple[int, int, int], Line]] = []

    def visit(value: object, path: str, number: int = 0) -> None:
        if isinstance(value, dict) and (value or not path):
            for key, child in cast("dict[str, object]", value).items():
                _require(bool(key) and "." not in key)
                visit(child, f"{path}.{key}" if path else key, number)
            return
        if isinstance(value, list):
            path += "[]"
            if value:
                for index, item in enumerate(cast("list[object]", value), 1):
                    visit(item, path, number or index)
                return
        # A path without a label is a KeyError, which refuses the card.
        label = " ".join(labels[path].replace("{n}", str(number or "")).split())
        if isinstance(value, str):
            shown = _string(value)
        elif isinstance(value, Decimal):
            shown = format(value, "f")
        else:
            shown = json.dumps(value)
        place = (first[path.partition("[]")[0]], number, order[path])
        found.append((place, Line(_quote(label), _quote(shown))))

    visit(json.loads(ordered, parse_float=Decimal), "")
    return [line for _, line in sorted(found, key=lambda item: item[0])]


def _fits(card: Card) -> bool:
    notice = card.decision
    texts: list[str | Quote] = [card.title, card.warning, notice.lead, notice.detail]
    for line in card.lines:
        texts += (line.label, line.value)
    if notice.when is not None:
        texts.append(f"<t:{notice.when}:F>")
    texts += (button.label for button in card.buttons)
    rows = [row for text in texts for row in (text.rows if isinstance(text, Quote) else (text,))]
    # Six messages, each with room for 2,000 UTF-16 code units.
    return len("\n".join(rows).encode("utf-16-le")) // 2 <= 6 * 2_000


def render_write_face(
    *, server: DoorServer, tool: str, arguments: ExactArguments, facts: Facts
) -> Card | Refusal:
    """No fallback. Only a declared public card that shows every recorded value is a face."""
    try:
        words = server.door.public_card(tool)
        if words is None:
            return Refusal()
        _require(prepare_arguments(server.name, tool, arguments.ordered.encode()) == arguments)
        irreversible = tool in server.door.cannot_undo
        buttons: tuple[Button, ...] = ()
        if facts.status == "pending":
            accept = Button(_quote(words.button), "danger" if irreversible else "primary")
            buttons = (accept, Button("Cancel", "secondary"))
        card = Card(
            _quote(words.question),
            (*_lines(words, arguments.ordered), Line("Requester", _requester_name(facts))),
            "You can't undo this change." if irreversible else "",
            _decision(facts, words.done),
            buttons,
        )
        return card if _fits(card) else Refusal()
    except (ArithmeticError, LookupError, RecursionError, TypeError, ValueError):
        return Refusal()


def render_stored_approval(
    row: WriteProofRow, *, server: DoorServer, facts: Facts
) -> ThreadApproval | Refusal:
    """The first message of a pending approval, built from its own record. No other has one."""
    try:
        _require(row.status == "pending" and not row.card.message_ids)
        _require(row.platform_user_id == facts.requester.discord_id)
        _require(row.evidence.attachment.registration_digest == registration_digest(server))
        declared = row.evidence.declaration
        _require(declared.kind == dict(server.door.tools).get(row.tool))
        _require(declared.cannot_undo is (row.tool in server.door.cannot_undo))
        arguments = prepare_arguments(row.server, row.tool, row.arguments.encode())
        _require(arguments.ordered == row.arguments)
        face = render_write_face(
            server=server,
            tool=row.tool,
            arguments=arguments,
            facts=replace(facts, status=row.status, expires_at=int(row.expires_at.timestamp())),
        )
        if isinstance(face, Refusal):
            return face
        return ThreadApproval(row.evidence.source.thread_id, face)
    except (ArithmeticError, LookupError, RecursionError, TypeError, ValueError):
        return Refusal()
