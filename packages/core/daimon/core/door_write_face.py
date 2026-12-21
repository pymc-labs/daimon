"""Build the complete review of a signed operation from its recorded values."""

from __future__ import annotations

import json
import re
import unicodedata
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal, cast

from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.stores.domain import ProofDeclaration, WriteProofStatus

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
class Facts:
    """Verified independently of the proposed values. Times are recorded Unix seconds."""

    op: str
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
class Line:
    label: str
    value: str
    when: int | None = None
    outside: bool = False

    @property
    def annotation(self) -> str:
        return "outside the company" if self.outside else ""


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
        "Log time in Toggl?",
        "Time in Toggl",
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
        "Create this Gmail filter?",
        "New Gmail filter",
        "Create filter",
        _FILTER,
        effect="settings",
    ),
    "delete_filter": _Plan(
        "delete_item",
        "Delete this Gmail filter?",
        "Gmail filter deletion",
        "Delete filter",
        (*_FILTER, "filter"),
        destructive=True,
        effect="settings",
    ),
    "preference": _Plan(
        "record_change",
        "Change this Gmail preference?",
        "Gmail preference",
        "Save preference",
        ("setting", "before", "after"),
        effect="settings",
    ),
}


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("undisplayable")


def _normal(value: str) -> str:
    return " ".join(unicodedata.normalize("NFKC", value).casefold().split())


_RESERVED = {
    _normal(text)
    for plan in _PLANS.values()
    for text in (plan.question.rstrip("?"), plan.heading, plan.button)
}
_IMPERSONATION = re.compile(
    r"(?:(?:approved|cancelled|expired|stopped|denied|outside the company)\b.*"
    r"|.+ (?:approved|cancelled|denied)(?:[.!]| at .*)?|.*\(outside the company\)"
    r"|(?:change saved|everyone listed|nothing was sent|i can't show this request|"
    r"there is no current primary signature|remove the primary signature)\b.*"
    r"|(?:only .+ can (?:answer|decide)|expires?|sending|logging|applying|couldn't|"
    r"i couldn't confirm|ask again to retry|this approval|nothing can be approved|"
    r"event created|time logged|change saved|you can't|read the full change|"
    r"(?:both|all \d+|the) guests? will get|review all|there's more to this invitation)\b.*"
    r"|guests|adding|keeping|removing|attachments|description|cancel[.!]?"
    r"|(?:log )?\d+ minutes? in toggl\??)"
)
_UNSAFE = re.compile(
    r"[\\<>@*_~|\x60\[\]\t\u2500-\u257f\u2800\u26a0\u25b6\u25bc\U0001d400-\U0001d7ff]"
    r"|^\s*(?:#|-#|[-+]($|\s)|\d+[.)]\s)|://|:\w+:|[:;=][-^]?[()DPp/]"
    r"|\bxn--|\bwww\.|\w\.[^\W\d_]|//|[⚠▶▼🔽🔻⬇]",
    re.IGNORECASE,
)


def _text(value: object, *, prose: bool = False) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError
    _require(prose or "\n" not in value)
    directions: set[str] = set()
    for line in value.split("\n"):
        plain = _normal(line).replace("’", "'")
        _require(line == line.strip() and not _UNSAFE.search(line))
        _require(plain.rstrip(".!?") not in _RESERVED)
        _require(not _IMPERSONATION.fullmatch(plain))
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
    return value


def _address(value: object) -> str:
    if not isinstance(value, str) or not value.isascii():
        raise ValueError
    local, host = value.split("@")
    _require(len(value) <= 254 and len(local) <= 64)
    _require(bool(re.fullmatch(r"[a-zA-Z0-9+-]+(?:\.[a-zA-Z0-9+-]+)*", local)))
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
    _require(facts.notifications == guests + removed)
    _require(set(facts.insiders) <= current | old)
    duration = _minutes(fields["minutes"])
    lines = [
        Line("Event", _text(fields["event"])),
        Line("", f"({duration})", _instant(fields["start"])),
        Line("Calendar", facts.account),
    ]
    if "location" in fields:
        lines.append(Line("Location", _text(fields["location"])))
    inside = set(facts.insiders)

    def people(names: tuple[str, ...], title: str) -> Group:
        return Group(tuple(Line("", g, outside=g not in inside) for g in names), title)

    if facts.action == "guests":
        lines.append(Line("Event ID", _text(fields["event_id"])))
        lines.append(Line("Version", _text(fields["version"])))
        groups = [Group(tuple(lines))]
        for label, names in (
            ("Keeping", tuple(g for g in guests if g in old)),
            ("Adding", tuple(g for g in guests if g not in old)),
            ("Removing", removed),
        ):
            if names:
                groups.append(people(names, label))
        groups.append(Group((Line("", "Everyone listed will get an email."),)))
        return tuple(groups), "You can't unsend these notifications."
    groups = [Group(tuple(lines)), people(guests, "Guests")]
    if "attachments" in fields:
        files = tuple(Line("", _text(name)) for name in _items(fields["attachments"]))
        _require(bool(files))
        groups.append(Group(files, "Attachments"))
    if "description" in fields:
        description = Line("", _text(fields["description"], prose=True))
        groups.append(Group((description,), "Description", outgoing=True))
    count = len(guests)
    audience = {1: "The guest", 2: "Both guests"}.get(count, f"All {count} guests")
    return tuple(groups), f"{audience} will get an email. You can't unsend the invite."


def _log(fields: dict[str, object], account: Line) -> tuple[Group, ...]:
    _require(type(fields["billable"]) is bool)
    billing = "billable" if fields["billable"] else "non-billable"
    description = Line("Description", _text(fields["description"]))
    start = Line("", f"({billing})", _instant(fields["start"]))
    project = Line("Project", _text(fields["project"]))
    team = Line("Team", _text(fields["team"]))
    return Group((description, start)), Group((project, team, account))


def _batch(fields: dict[str, object], account: Line) -> tuple[Group, ...]:
    rows = _items(fields["changes"])
    _require(bool(rows))
    seen: set[str] = set()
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


def _units(value: object) -> str:
    if not isinstance(value, int | Decimal) or isinstance(value, bool) or value < 0:
        raise ValueError
    number = format(value, "f") if isinstance(value, Decimal) else str(value)
    return f"{number} unit" if value == 1 else f"{number} units"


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
        setting = _text(fields["setting"])
        _require(setting in ("language", "signature"))
        before, after = fields["before"], fields["after"]
        if setting == "language":
            return (
                Group((account, Line("Current display language", _text(before)))),
                Group((Line("New display language", _text(after)),)),
            )
        old = Group((Line("", "There is no current primary signature."),))
        new = Group((Line("", "Remove the primary signature."),))
        if before != "":
            old = Group((Line("", _text(before, prose=True)),), "Current primary signature")
        if after != "":
            new = Group((Line("", _text(after, prose=True)),), "New primary signature")
        return Group((account,)), old, new
    lines = [account, Line("Incoming mail from", _address(fields["sender"]))]
    if action == "delete_filter":
        lines.append(Line("Filter to delete", _text(fields["filter"])))
        label = "Stop applying this label"
    else:
        label = "Apply this label"
    lines.append(Line(label, _text(fields["label"])))
    return (Group(tuple(lines)),)


def _decision(facts: Facts) -> Notice:
    invite = facts.action == "invite"
    log = facts.action == "log"
    verb = "send" if invite else "log" if log else "apply"
    match facts.status:
        case "pending":
            return Notice("", "Only the person who asked can answer. Expires", facts.expires_at)
        case "approved":
            return Notice("Approved.", f"It will {verb} in a moment.")
        case "claimed":
            return Notice("Sending…" if invite else "Logging…" if log else "Applying…")
        case "done":
            success = "Event created" if invite else "Time logged" if log else "Change saved"
            return Notice(success, "at", _instant(facts.finished_at))
        case "failed":
            what = "create the event" if invite else "log the time" if log else "save the change"
            return Notice(f"Couldn't {what}.", "Ask again to retry.")
        case "unconfirmed":
            if invite:
                message = "I couldn't confirm whether the event was created."
                return Notice(message, "Check Calendar.")
            if log:
                return Notice("I couldn't confirm whether the time was logged.", "Check Toggl.")
            return Notice("I couldn't confirm whether the change was saved.")
        case "denied":
            return Notice("Cancelled")
        case "expired":
            return Notice("Expired")
        case "retired":
            return Notice("", "This approval is no longer available.")
    raise ValueError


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
    account = Line("Account", facts.account)
    irreversible = review.declaration.cannot_undo
    warning = "You can't undo this change." if irreversible else ""
    question, heading = plan.question, plan.heading
    if plan.effect == "invite":
        _require(irreversible)
        groups, warning = _invite(fields, facts)
    elif plan.effect == "settings":
        groups = _settings(review.action, fields, account)
    elif review.action == "log":
        duration = _minutes(fields["minutes"])
        heading = f"{duration} in Toggl"
        question = f"Log {heading}?"
        groups = _log(fields, account)
    elif review.action == "shelves":
        groups = _batch(fields, account)
    else:
        groups = _inventory(review.action, fields, account)
    buttons: tuple[Button, ...] = ()
    if facts.status == "pending":
        danger = irreversible or plan.destructive
        accept = Button(plan.button, "danger" if danger else "primary")
        buttons = (accept, Button("Cancel", "secondary"))
    elif review.action == "invite":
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
