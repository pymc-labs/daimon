"""Build the complete review of a signed operation from its recorded values."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass, replace
from decimal import Decimal
from enum import StrEnum
from typing import Final, Literal, cast

from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.stores.domain import ProofDeclaration, WriteProofRow, WriteProofStatus

type Kind = Literal[
    "calendar_change",
    "record_change",
    "batch_change",
    "delete_item",
    "generic_change",
]
type Roles = tuple[tuple[tuple[str, ...], str], ...]


@dataclass(frozen=True)
class Review:
    server: str
    tool: str
    action: str
    declaration: ProofDeclaration
    schema: str
    revision: int
    roles: Roles


@dataclass(frozen=True)
class Requester:
    discord_id: str
    name: str


@dataclass(frozen=True)
class Facts:
    """Verified independently of the proposed values. Times are recorded Unix seconds."""

    op: str
    requester: Requester
    account: str
    action: str
    schema: str
    revision: int
    effect: Literal["local", "invite", "settings"]
    private_chat: bool
    status: WriteProofStatus
    expires_at: int
    finished_at: int | None = None
    notifications: tuple[str, ...] = ()
    insiders: tuple[str, ...] = ()


@dataclass(frozen=True)
class Quote:
    """One bounded, direction-isolated block of literal rows, including wraps.

    Render each row as inert text. Never parse markup, links, mentions or emoji.
    If the client cannot preserve the entire block, refuse the approval.
    """

    rows: tuple[str, ...]


@dataclass(frozen=True)
class Line:
    label: str
    value: Quote | str
    when: int | None = None
    outside: bool = False

    @property
    def annotation(self) -> str:
        return _OUTSIDE if self.outside else ""


@dataclass(frozen=True)
class Group:
    lines: tuple[Line, ...]
    heading: str = ""
    outgoing: bool = False


@dataclass(frozen=True)
class Notice:
    lead: str
    detail: str = ""
    when: int | None = None


@dataclass(frozen=True)
class Button:
    label: str
    style: Literal["primary", "danger", "secondary"]


@dataclass(frozen=True)
class Card:
    kind: Kind
    title: str
    groups: tuple[Group, ...]
    warning: str
    decision: Notice
    buttons: tuple[Button, ...]


@dataclass(frozen=True)
class ThreadApproval:
    thread_id: str
    card: Card


@dataclass(frozen=True)
class DirectApproval:
    """The card goes to the requester alone. The thread gets `THREAD_LINE` and nothing else."""

    requester_id: str
    private_card: Card
    thread_id: str
    requester: Quote


#: The words around the requester's quoted name, which is never parsed as part of them.
THREAD_LINE: Final = "waiting for {requester}'s approval"


@dataclass(frozen=True)
class Refusal:
    title: str = "I can’t show this request safely."
    detail: str = "Nothing can be approved."


@dataclass(frozen=True)
class _Plan:
    kind: Kind
    question: str
    heading: str
    button: str
    required: tuple[str, ...]
    optional: tuple[str, ...] = ()
    destructive: bool = False
    effect: Literal["local", "invite", "settings"] = "local"


_STOCK = ("item", "location", "quantity")
_OPTIONS = ("tracked", "max_tokens", "note")
_FILTER = ("sender", "label")
_PLANS = {
    "invite": _Plan(
        "calendar_change",
        "Send this calendar invite?",
        "Calendar invite",
        "Send invite",
        ("event", "start", "minutes", "guests", "updates"),
        ("location", "description", "attachments"),
        effect="invite",
    ),
    "guests": _Plan(
        "calendar_change",
        "Change the guests for this event?",
        "Guest changes",
        "Update guests",
        ("event", "start", "minutes", "guests", "updates", "previous", "event_id", "version"),
        effect="invite",
    ),
    "log": _Plan(
        "record_change",
        "Log {duration}?",
        "Time entry for {duration}",
        "Log time",
        ("description", "start", "minutes", "billable", "project", "team"),
    ),
    "shelves": _Plan(
        "batch_change",
        "Update these shelves?",
        "Shelf categories",
        "Update shelves",
        ("aisle", "changes"),
    ),
    "delete": _Plan(
        "delete_item",
        "Delete this item from Inventory?",
        "Inventory deletion",
        "Delete item",
        ("item", "location", "contents"),
        destructive=True,
    ),
    "add": _Plan(
        "generic_change",
        "Add stock in Inventory?",
        "Stock addition",
        "Add stock",
        _STOCK,
        _OPTIONS,
    ),
    "remove": _Plan(
        "generic_change",
        "Remove stock from Inventory?",
        "Stock removal",
        "Remove stock",
        _STOCK,
        _OPTIONS,
        destructive=True,
    ),
    "set": _Plan(
        "generic_change",
        "Set the stock level in Inventory?",
        "Stock level",
        "Set stock",
        (*_STOCK, "before"),
        _OPTIONS,
    ),
    "filter": _Plan(
        "generic_change",
        "Create this mail filter?",
        "New mail filter",
        "Create filter",
        _FILTER,
        effect="settings",
    ),
    "delete_filter": _Plan(
        "delete_item",
        "Delete this mail filter?",
        "Mail filter deletion",
        "Delete filter",
        (*_FILTER, "filter"),
        destructive=True,
        effect="settings",
    ),
    "preference": _Plan(
        "record_change",
        "Change this mail preference?",
        "Mail preference",
        "Save preference",
        ("setting", "before", "after"),
        effect="settings",
    ),
}


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("undisplayable")


class _Heading(StrEnum):
    KEEPING = "Keeping"
    ADDING = "Adding"
    REMOVING = "Removing"
    GUESTS = "Guests"
    ATTACHMENTS = "Attachments"
    DESCRIPTION = "Description"
    CURRENT = "Current primary signature"
    NEW = "New primary signature"


_CANCEL = "Cancel"
_OUTSIDE = "outside the company"
_UNDO = "You can't undo this change."
_NO_SIGNATURE = "There is no current primary signature."
_REMOVE_SIGNATURE = "Remove the primary signature."
_DELIVERY = {1: "The guest will get an email.", 2: "Both guests will get an email."}
_MANY = "All {count} guests will get an email."
_NOTIFY_ALL = "Everyone listed will get an email."
_UNSEND_INVITE = "You can't unsend the invite."
_UNSEND_CHANGES = "You can't unsend these notifications."
_RESTRICTION = "Only the person who asked can answer."
_EXPIRY = "Expires"


def _notices(action: str) -> dict[WriteProofStatus, Notice]:
    invite = action == "invite"
    log = action == "log"
    verb = "send" if invite else "log" if log else "apply"
    progress = "Sending…" if invite else "Logging…" if log else "Applying…"
    success = "Event created" if invite else "Time logged" if log else "Change saved"
    what = "create the event" if invite else "log the time" if log else "save the change"
    if invite:
        uncertain = Notice("I couldn't confirm whether the event was created.", "Check Calendar.")
    elif action == "guests":
        uncertain = Notice("I couldn't confirm whether the guest list changed.", "Check Calendar.")
    elif log:
        uncertain = Notice(
            "I couldn't confirm whether the time was logged.", "Check your time log."
        )
    else:
        uncertain = Notice("I couldn't confirm whether the change was saved.")
    return {
        "pending": Notice("", f"{_RESTRICTION} {_EXPIRY}"),
        "approved": Notice("Approved.", f"It will {verb} in a moment."),
        "claimed": Notice(progress),
        "done": Notice(success, "at"),
        "failed": Notice(f"Couldn't {what}.", "Ask again to retry."),
        "unconfirmed": uncertain,
        "denied": Notice("Cancelled"),
        "expired": Notice("Expired"),
        "retired": Notice("", "This approval is no longer available."),
    }


_NOTICES = {action: _notices(action) for action in _PLANS}


def _quote(value: str) -> Quote:
    return Quote(tuple(f"│ {row}" for row in value.split("\n")))


def _text(value: object, *, prose: bool = False) -> Quote:
    if not isinstance(value, str) or not value.strip():
        raise ValueError
    _require(prose or "\n" not in value)
    directions: set[str] = set()
    for line in value.split("\n"):
        _require("\u2800" not in line)
        marks = 0
        base = False
        for char in line:
            category = unicodedata.category(char)
            _require(char == " " or category[0] not in "CZ")
            if category.startswith("M"):
                marks += 1
                _require(base and marks <= 3)
            else:
                marks = 0
                base = char != " "
            direction = unicodedata.bidirectional(char)
            if direction in ("R", "AL", "L"):
                directions.add("L" if direction == "L" else "R")
    _require("R" not in directions or (prose and "L" not in directions))
    return _quote(value)


#: Characters that override or isolate direction, and could close the quote's own isolation.
_DIRECTION = frozenset({"LRE", "RLE", "LRO", "RLO", "PDF", "LRI", "RLI", "FSI", "PDI"})


def _requester_name(facts: Facts) -> str:
    """The requester's name as their chat app shows it, in any script, for a `Quote`.

    It is a person's own name and not a proposed value, so only what could leave the quote
    is refused, and their address, which must not stand in for a name.
    """
    name = facts.requester.name
    _require(bool(name.strip()) and facts.account.casefold() not in name.casefold())
    for char in name:
        _require(unicodedata.category(char) not in ("Cc", "Cs", "Zl", "Zp"))
        _require(unicodedata.bidirectional(char) not in _DIRECTION)
    return name


def _address(value: object) -> str:
    if not isinstance(value, str) or not value.isascii():
        raise ValueError
    local, host = value.split("@")
    _require(len(value) <= 254 and len(local) <= 64)
    _require(bool(re.fullmatch(r"[a-zA-Z0-9_+-]+(?:\.[a-zA-Z0-9_+-]+)*", local)))
    labels = host.lower().split(".")
    _require(len(labels) > 1 and labels[-1].isalpha() and len(labels[-1]) >= 2)
    for label in labels:
        _require(not label.startswith("xn--"))
        _require(bool(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)))
    return value


def _positive(value: object) -> int:
    if type(value) is not int or value <= 0:
        raise ValueError
    return value


def _instant(value: object) -> int:
    seconds = _positive(value)
    _require(seconds <= 253402300799)
    return seconds


def _minutes(value: object) -> str:
    count = _positive(value)
    return f"{count} minute" if count == 1 else f"{count} minutes"


def _items(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError
    return cast("list[object]", value)


def _members(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not value:
        raise ValueError
    return cast("dict[str, object]", value)


def _fields(review: Review, plan: _Plan, ordered: str) -> dict[str, object]:
    paths = dict(review.roles)
    required = {"account", *plan.required}
    _require(len(paths) == len(review.roles) == len(set(paths.values())))
    _require(set(paths.values()) == required.union(plan.optional))
    for path in paths:
        _require(bool(path) and all(path))
        _require(all(path[:i] not in paths for i in range(1, len(path))))
    fields: dict[str, object] = {}

    def visit(node: object, parent: tuple[str, ...]) -> None:
        for name, value in _members(node).items():
            path = (*parent, name)
            if path in paths:
                fields[paths[path]] = value
            else:
                visit(value, path)

    visit(json.loads(ordered, parse_float=Decimal), ())
    _require(required <= fields.keys())
    return fields


def _invite(fields: dict[str, object], facts: Facts) -> tuple[tuple[Group, ...], str]:
    guests = tuple(_address(item) for item in _items(fields["guests"]))
    _require(fields["updates"] == "all")
    previous = tuple(_address(item) for item in _items(fields.get("previous", list[str]())))
    current, old = set(guests), set(previous)
    _require(len(current) == len(guests) and len(old) == len(previous))
    _require(len({g.lower() for g in current | old}) == len(current | old))
    _require(current != old)
    removed = tuple(g for g in previous if g not in current)
    recipients = set(facts.notifications)
    _require(len(recipients) == len(facts.notifications))
    _require(recipients == current | old)
    _require(set(facts.insiders) <= current | old)
    duration = _minutes(fields["minutes"])
    lines = [
        Line("Event", _text(fields["event"])),
        Line("", f"({duration})", _instant(fields["start"])),
        Line("Calendar", _quote(facts.account)),
    ]
    if "location" in fields:
        lines.append(Line("Location", _text(fields["location"])))
    inside = set(facts.insiders)

    def people(names: tuple[str, ...], title: str) -> Group:
        members = tuple(Line("", _quote(g), outside=g not in inside) for g in names)
        return Group(members, title)

    if facts.action == "guests":
        lines.append(Line("Event ID", _text(fields["event_id"])))
        lines.append(Line("Version", _text(fields["version"])))
        groups = [Group(tuple(lines))]
        for label, names in (
            (_Heading.KEEPING, tuple(g for g in guests if g in old)),
            (_Heading.ADDING, tuple(g for g in guests if g not in old)),
            (_Heading.REMOVING, removed),
        ):
            if names:
                groups.append(people(names, label))
        return tuple(groups), f"{_NOTIFY_ALL} {_UNSEND_CHANGES}"
    groups = [Group(tuple(lines)), people(guests, _Heading.GUESTS)]
    if "attachments" in fields:
        files = tuple(Line("", _text(name)) for name in _items(fields["attachments"]))
        _require(bool(files))
        groups.append(Group(files, _Heading.ATTACHMENTS))
    if "description" in fields:
        description = Line("", _text(fields["description"], prose=True))
        groups.append(Group((description,), _Heading.DESCRIPTION, outgoing=True))
    count = len(guests)
    delivery = _DELIVERY.get(count, _MANY).format(count=count)
    return tuple(groups), f"{delivery} {_UNSEND_INVITE}"


def _log(fields: dict[str, object], requester: Line) -> tuple[Group, ...]:
    _require(type(fields["billable"]) is bool)
    billing = "billable" if fields["billable"] else "non-billable"
    description = Line("Description", _text(fields["description"]))
    start = Line("", f"({billing})", _instant(fields["start"]))
    project = Line("Project", _text(fields["project"]))
    team = Line("Team", _text(fields["team"]))
    return Group((description, start)), Group((project, team, requester))


def _batch(fields: dict[str, object], account: Line) -> tuple[Group, ...]:
    rows = _items(fields["changes"])
    _require(bool(rows))
    seen: set[Quote] = set()
    aisle = Line("Aisle", _text(fields["aisle"]))
    groups = [Group((account, aisle, Line("Shelves", str(len(rows)))))]
    for item in rows:
        row = _members(item)
        _require(row.keys() == {"shelf", "before", "after"})
        shelf = _text(row["shelf"])
        _require(shelf not in seen)
        seen.add(shelf)
        before = Line("Current category", _text(row["before"]))
        after = Line("New category", _text(row["after"]))
        groups.append(Group((Line("Shelf", shelf), before, after)))
    return tuple(groups)


def _quantity(value: object) -> int | Decimal:
    if not isinstance(value, int | Decimal) or isinstance(value, bool) or value < 0:
        raise ValueError
    return value


def _units(value: object) -> str:
    amount = _quantity(value)
    number = format(amount, "f") if isinstance(amount, Decimal) else str(amount)
    return f"{number} unit" if amount == 1 else f"{number} units"


def _inventory(action: str, fields: dict[str, object], account: Line) -> tuple[Group, ...]:
    lines = [account]
    for role, value in fields.items():
        match role:
            case "item" | "location" | "note":
                lines.append(Line(role.capitalize(), _text(value)))
            case "quantity":
                label = "New quantity" if action == "set" else "Quantity"
                lines.append(Line(label, _units(value)))
            case "before":
                lines.append(Line("Current quantity", _units(value)))
            case "tracked":
                _require(type(value) is bool)
                lines.append(Line("Track inventory", "Yes" if value else "No"))
            case "max_tokens":
                lines.append(Line("Token limit", str(_positive(value))))
            case "contents":
                contents = _items(value)
                if not contents:
                    lines.append(Line("Contents", "Empty"))
                lines.extend(Line("Also deleted", _text(item)) for item in contents)
            case _:
                raise ValueError
    return (Group(tuple(lines)),)


def _settings(action: str, fields: dict[str, object], account: Line) -> tuple[Group, ...]:
    if action == "preference":
        setting = fields["setting"]
        _require(setting in ("language", "signature"))
        before, after = fields["before"], fields["after"]
        if setting == "language":
            return (
                Group((account, Line("Current display language", _text(before)))),
                Group((Line("New display language", _text(after)),)),
            )
        _require(before != "" or after != "")
        old = Group((Line("", _NO_SIGNATURE),))
        new = Group((Line("", _REMOVE_SIGNATURE),))
        if before != "":
            old = Group((Line("", _text(before, prose=True)),), _Heading.CURRENT)
        if after != "":
            new = Group((Line("", _text(after, prose=True)),), _Heading.NEW)
        return Group((account,)), old, new
    lines = [account, Line("Incoming mail from", _quote(_address(fields["sender"])))]
    if action == "delete_filter":
        lines.append(Line("Filter to delete", _text(fields["filter"])))
        label = "Stop applying this label"
    else:
        label = "Apply this label"
    lines.append(Line(label, _text(fields["label"])))
    return (Group(tuple(lines)),)


def _removes_value(action: str, fields: dict[str, object]) -> bool:
    if action == "set":
        return _quantity(fields["quantity"]) < _quantity(fields["before"])
    return action == "preference" and fields["setting"] == "signature" and fields["after"] == ""


def _decision(facts: Facts) -> Notice:
    notice = _NOTICES[facts.action][facts.status]
    if facts.status == "pending":
        return Notice(notice.lead, notice.detail, facts.expires_at)
    if facts.status == "done":
        return Notice(notice.lead, notice.detail, _instant(facts.finished_at))
    return notice


def _card(review: Review, facts: Facts, ordered: str) -> Card:
    plan = _PLANS[review.action]
    _require(review.action == facts.action and plan.effect == facts.effect)
    _require(bool(review.schema) and review.schema == facts.schema)
    _require(_positive(review.revision) == _positive(facts.revision))
    _instant(facts.expires_at)
    if plan.effect != "local":
        _require(facts.private_chat is True and review.declaration.kind == "needs_a_person")
    if plan.effect != "invite":
        _require(facts.notifications == () and facts.insiders == ())
    fields = _fields(review, plan, ordered)
    _require(_address(fields.pop("account")) == facts.account)
    account = Line("Account", _quote(facts.account))
    irreversible = review.declaration.cannot_undo
    warning = _UNDO if irreversible else ""
    question, heading = plan.question, plan.heading
    if plan.effect == "invite":
        _require(irreversible)
        groups, warning = _invite(fields, facts)
    elif plan.effect == "settings":
        groups = _settings(review.action, fields, account)
    elif review.action == "log":
        duration = _minutes(fields["minutes"])
        heading = plan.heading.format(duration=duration)
        question = plan.question.format(duration=duration)
        groups = _log(fields, Line("Requester", _quote(_requester_name(facts))))
    elif review.action == "shelves":
        groups = _batch(fields, account)
    else:
        groups = _inventory(review.action, fields, account)
    buttons: tuple[Button, ...] = ()
    if facts.status == "pending":
        danger = irreversible or plan.destructive or _removes_value(review.action, fields)
        accept = Button(plan.button, "danger" if danger else "primary")
        buttons = (accept, Button(_CANCEL, "secondary"))
    elif plan.effect == "invite":
        warning = ""
    title = question if buttons else heading
    return Card(plan.kind, title, groups, warning, _decision(facts), buttons)


def render_write_face(
    *,
    server: str,
    tool: str,
    arguments: ExactArguments,
    declaration: ProofDeclaration,
    reviews: tuple[Review, ...],
    facts: Facts,
) -> Card | Refusal:
    """No fallback. Only a complete, uniquely reviewed interpretation can yield a card."""
    try:
        matches = [r for r in reviews if (r.server, r.tool) == (server, tool)]
        _require(len(matches) == 1)
        review = matches[0]
        _require(declaration == review.declaration)
        _require(type(review.declaration.cannot_undo) is bool)
        _require(declaration.kind in ("write", "needs_a_person"))
        _require(type(declaration.cannot_undo) is bool)
        _require(prepare_arguments(server, tool, arguments.ordered.encode()) == arguments)
        _require(arguments.op == facts.op)
        return _card(review, facts, arguments.ordered)
    except (ArithmeticError, AttributeError, LookupError, RecursionError, TypeError, ValueError):
        return Refusal()


def render_stored_approval(
    row: WriteProofRow, *, reviews: tuple[Review, ...], facts: Facts
) -> ThreadApproval | DirectApproval | Refusal:
    """The first message of a pending approval, built from its own record and for one place."""
    try:
        _require(row.status == "pending" and not row.card.message_ids)
        _require(row.platform_user_id == facts.requester.discord_id)
        arguments = prepare_arguments(row.server, row.tool, row.arguments.encode())
        _require(arguments.ordered == row.arguments)
        face = render_write_face(
            server=row.server,
            tool=row.tool,
            arguments=arguments,
            declaration=row.evidence.declaration,
            reviews=reviews,
            facts=replace(facts, status=row.status, expires_at=int(row.expires_at.timestamp())),
        )
        if isinstance(face, Refusal):
            return face
        thread = row.evidence.source.thread_id
        if facts.effect != "local":
            name = Quote((_requester_name(facts),))
            return DirectApproval(row.platform_user_id, face, thread, name)
        _require(facts.action == "log")
        return ThreadApproval(thread, face)
    except (ArithmeticError, AttributeError, LookupError, RecursionError, TypeError, ValueError):
        return Refusal()
