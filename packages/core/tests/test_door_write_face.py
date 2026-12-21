"""The complete change must be recognizable before the person decides."""

from __future__ import annotations

import ast
import inspect
import sys
from dataclasses import dataclass, replace
from itertools import permutations
from typing import TYPE_CHECKING

import pytest
from daimon.core.door_arguments import ExactArguments, prepare_arguments
from daimon.core.stores.domain import ProofDeclaration, WriteProofStatus

if TYPE_CHECKING:
    from daimon.core.door_write_face import Card, Facts, Refusal, Review

_ACCOUNT = "alex@example.org"
_CALENDAR = "team@example.org"
_ANA = "ana@example.org"
_JO = "jo@outside.example.org"
_EXPIRY = 1799373600
_SETTLED = 1799373420
_INVITE: dict[str, object] = {
    "account": _CALENDAR,
    "event": "Draft review",
    "start": 1799375400,
    "minutes": 30,
    "guests": [_ANA, _JO],
    "updates": "all",
}
_LOG: dict[str, object] = {
    "account": _ACCOUNT,
    "description": "Draft review",
    "start": 1799370000,
    "minutes": 45,
    "project": "Website redesign",
    "team": "Studio",
    "billable": False,
}
_STOCK: dict[str, object] = {
    "account": _ACCOUNT,
    "item": "001",
    "bin": {"place": "North", "quantity": 3},
}
_STOCK_ROLES = ("item", "location", "quantity", "note", "tracked", "max_tokens")
_ROLES = {
    "invite": (
        "event",
        "start",
        "minutes",
        "guests",
        "updates",
        "location",
        "description",
        "attachments",
    ),
    "guests": ("event", "start", "minutes", "guests", "updates", "previous", "event_id", "version"),
    "log": ("description", "start", "minutes", "project", "team", "billable"),
    "shelves": ("aisle", "changes"),
    "delete": ("item", "location", "contents"),
    "add": _STOCK_ROLES,
    "remove": _STOCK_ROLES,
    "set": (*_STOCK_ROLES, "before"),
    "filter": ("sender", "label"),
    "delete_filter": ("sender", "label", "filter"),
    "preference": ("setting", "before", "after"),
}


@dataclass(frozen=True)
class Case:
    arguments: ExactArguments
    declaration: ProofDeclaration
    reviews: tuple[Review, ...]
    facts: Facts

    def render(self) -> Card | Refusal:
        from daimon.core.door_write_face import render_write_face

        return render_write_face(
            server="sample",
            tool="change",
            arguments=self.arguments,
            declaration=self.declaration,
            reviews=self.reviews,
            facts=self.facts,
        )

    def card(self) -> Card:
        from daimon.core.door_write_face import Card

        result = self.render()
        assert isinstance(result, Card)
        return result

    def refused(self) -> None:
        from daimon.core.door_write_face import Refusal

        expected = Refusal("I can’t show this request safely.", "Nothing can be approved.")
        assert self.render() == expected


def _case(
    action: str,
    data: object,
    *,
    status: WriteProofStatus = "pending",
    notifications: tuple[str, ...] = (),
    irreversible: bool = False,
) -> Case:
    from daimon.core.door_write_face import Facts, Review

    invite = action in ("invite", "guests")
    settings = action in ("filter", "delete_filter", "preference")
    declaration = ProofDeclaration(
        kind="needs_a_person" if invite or settings else "write",
        cannot_undo=invite or irreversible,
    )
    paths: dict[str, tuple[str, ...]] = {}
    if action in ("add", "remove", "set"):
        paths = {"location": ("bin", "place"), "quantity": ("bin", "quantity")}
    roles = tuple((paths.get(role, (role,)), role) for role in ("account", *_ROLES[action]))
    review = Review("sample", "change", action, declaration, "closed", 1, roles)
    args = prepare_arguments("sample", "change", data)
    facts = Facts(
        op=args.op,
        account=_CALENDAR if invite else _ACCOUNT,
        action=action,
        schema="closed",
        revision=1,
        effect="invite" if invite else "settings" if settings else "local",
        private_chat=True,
        status=status,
        expires_at=_EXPIRY,
        finished_at=_SETTLED if status in ("done", "failed", "unconfirmed") else None,
        notifications=notifications,
        insiders=(_ANA,) if _ANA in notifications else (),
    )
    return Case(args, declaration, (review,), facts)


@pytest.mark.parametrize("status", ["pending", "approved", "done", "failed"])
def test_invitation(status: WriteProofStatus) -> None:
    from daimon.core.door_write_face import Button, Card, Group, Line, Notice

    case = _case("invite", _INVITE, status=status, notifications=(_ANA, _JO))
    event = Line("Event", "Draft review")
    start = Line("", "(30 minutes)", 1799375400)
    calendar = Line("Calendar", _CALENDAR)
    guests = Group((Line("", _ANA), Line("", _JO, outside=True)), "Guests")
    pending = status == "pending"
    notice = {
        "pending": Notice("", "Only the person who asked can answer. Expires", _EXPIRY),
        "approved": Notice("Approved.", "It will send in a moment."),
        "done": Notice("Event created", "at", _SETTLED),
        "failed": Notice("Couldn't create the event.", "Ask again to retry."),
    }
    warning = "Both guests will get an email. You can't unsend the invite."
    assert case.render() == Card(
        "calendar_change",
        "Send this calendar invite?" if pending else "Calendar invite",
        (Group((event, start, calendar)), guests),
        warning if pending else "",
        notice[status],
        (Button("Send invite", "danger"), Button("Cancel", "secondary")) if pending else (),
    )
    assert case.card().groups[1].lines[1].annotation == "outside the company"


@pytest.mark.parametrize("status", ["pending", "approved", "done", "failed"])
def test_time_entry(status: WriteProofStatus) -> None:
    from daimon.core.door_write_face import Button, Card, Group, Line, Notice

    case = _case("log", _LOG, status=status)
    description = Line("Description", "Draft review")
    start = Line("", "(non-billable)", 1799370000)
    project = Line("Project", "Website redesign")
    team = Line("Team", "Studio")
    pending = status == "pending"
    notice = {
        "pending": Notice("", "Only the person who asked can answer. Expires", _EXPIRY),
        "approved": Notice("Approved.", "It will log in a moment."),
        "done": Notice("Time logged", "at", _SETTLED),
        "failed": Notice("Couldn't log the time.", "Ask again to retry."),
    }
    assert case.render() == Card(
        "record_change",
        "Log 45 minutes in Toggl?" if pending else "45 minutes in Toggl",
        (Group((description, start)), Group((project, team, Line("Account", _ACCOUNT)))),
        "",
        notice[status],
        (Button("Log time", "primary"), Button("Cancel", "secondary")) if pending else (),
    )


def test_remaining_states() -> None:
    from daimon.core.door_write_face import Notice

    states: tuple[WriteProofStatus, ...] = (
        "claimed",
        "unconfirmed",
        "denied",
        "expired",
        "retired",
    )
    for action, data, audience in (("invite", _INVITE, (_ANA, _JO)), ("log", _LOG, ())):
        case = _case(action, data, notifications=audience)
        for status in states:
            card = replace(case, facts=replace(case.facts, status=status)).card()
            assert card.groups == case.card().groups
            assert not card.buttons and card.decision.when is None
            if status == "unconfirmed":
                assert "couldn't confirm" in card.decision.lead
                assert "retry" not in repr(card).lower()
            elif status == "retired":
                assert card.decision == Notice("", "This approval is no longer available.")
            elif status == "claimed":
                assert card.decision.lead == ("Sending…" if action == "invite" else "Logging…")
            else:
                assert card.decision.lead == ("Cancelled" if status == "denied" else "Expired")
        replace(case, facts=replace(case.facts, status="done")).refused()


def test_minutes_and_billing() -> None:
    card = _case("log", _LOG | {"minutes": 1, "billable": True}).card()
    assert card.title == "Log 1 minute in Toggl?"
    assert card.groups[0].lines[1].value == "(billable)"
    for change in ({"billable": 1}, {"minutes": True}, {"start": 1.5}, {"minutes": 0}):
        _case("log", _LOG | change).refused()


def test_audience() -> None:
    case = _case("invite", _INVITE, notifications=(_ANA, _JO))
    replace(case, facts=replace(case.facts, private_chat=False)).refused()
    replace(case, facts=replace(case.facts, insiders=("other@example.org",))).refused()
    for audience in ((), (_ANA,), (_ANA, _JO, "hidden@example.org")):
        _case("invite", _INVITE, notifications=audience).refused()
    _case("invite", _INVITE | {"updates": "none"}, notifications=(_ANA, _JO)).refused()
    for bad in ("а@example.org", "a@xn--bad.org", "a@a%2eb.org", "a@x@y.org", _ANA.upper()):
        pair = (_ANA, bad)
        _case("invite", _INVITE | {"guests": list(pair)}, notifications=pair).refused()


def test_guest_changes() -> None:
    new = "new@example.org"
    event = _INVITE | {
        "previous": [_ANA, _JO],
        "guests": [_ANA, new],
        "event_id": "001",
        "version": "v3",
    }
    _case("guests", event, notifications=(_ANA, new)).refused()
    card = _case("guests", event, notifications=(_ANA, new, _JO)).card()
    groups = card.groups[1:4]
    assert [g.heading for g in groups] == ["Keeping", "Adding", "Removing"]
    assert [g.lines[0].value for g in groups] == [_ANA, new, _JO]
    assert [g.lines[0].outside for g in groups] == [False, True, True]
    assert card.groups[-1].lines[0].value == "Everyone listed will get an email."
    empty = event | {"guests": list[str]()}
    removed = _case("guests", empty, notifications=(_ANA, _JO)).card()
    assert removed.groups[1].heading == "Removing"
    assert tuple(line.value for line in removed.groups[1].lines) == (_ANA, _JO)


def test_full_invitation() -> None:
    guests = tuple(f"person{i}@example.org" for i in range(40))
    text = "First\n\nSecond\nThird\n" + "雪" * 7980
    data = _INVITE | {
        "guests": list(guests),
        "location": "Studio",
        "description": text,
        "attachments": ["Plan", "Notes"],
    }
    card = _case("invite", data, notifications=guests).card()
    assert card.groups[0].lines[-1].value == "Studio"
    assert tuple(line.value for line in card.groups[1].lines) == guests
    assert all(line.outside for line in card.groups[1].lines)
    assert [line.value for line in card.groups[2].lines] == ["Plan", "Notes"]
    assert card.groups[-1].outgoing and card.groups[-1].lines[0].value == text
    assert card.warning.startswith("All 40 guests")
    _case("invite", data | {"quoted": True}, notifications=guests).refused()


def test_stock_order() -> None:
    raw = (
        b'{"account":"alex@example.org","tracked":false,"bin":{"quantity":1.2300,'
        b'"place":"North"},"item":"001","max_tokens":20,"note":"A/B"}'
    )
    case = _case("remove", raw)
    card = case.card()
    assert card == case.render() and hash(card) == hash(case.card())
    assert card.kind == "generic_change"
    assert card.title == "Remove stock from Inventory?"
    assert [(b.label, b.style) for b in card.buttons] == [
        ("Remove stock", "danger"),
        ("Cancel", "secondary"),
    ]
    assert [(line.label, line.value) for line in card.groups[0].lines] == [
        ("Account", _ACCOUNT),
        ("Track inventory", "No"),
        ("Quantity", "1.2300 units"),
        ("Location", "North"),
        ("Item", "001"),
        ("Token limit", "20"),
        ("Note", "A/B"),
    ]
    for number in ("-0.00", "0.00000001", "1000000000000000100"):
        changed = _case("remove", raw.replace(b"1.2300", number.encode())).card()
        assert changed.groups[0].lines[2].value == f"{number} units"


def test_permutations() -> None:
    for pairs in permutations(_STOCK.items()):
        data = dict(pairs)
        card = _case("add", data).card()
        expected = [_ACCOUNT]
        for name in data:
            if name == "item":
                expected.append("001")
            elif name == "bin":
                expected.extend(("North", "3 units"))
        assert [line.value for line in card.groups[0].lines] == expected
        for key in data:
            _case("add", {k: v for k, v in data.items() if k != key}).refused()


def test_effects() -> None:
    add = _case("add", _STOCK).card()
    assert add.title == "Add stock in Inventory?" and add.buttons[0].label == "Add stock"
    assert add.buttons[0].style == "primary" and not add.warning
    final = _case("add", _STOCK, irreversible=True).card()
    assert final.buttons[0].style == "danger" and final.warning == "You can't undo this change."
    _case("set", _STOCK).refused()
    change = _case("set", _STOCK | {"before": 2}).card()
    assert change.title == "Set the stock level in Inventory?"
    assert change.buttons[0].label == "Set stock"
    assert [(line.label, line.value) for line in change.groups[0].lines[-2:]] == [
        ("New quantity", "3 units"),
        ("Current quantity", "2 units"),
    ]
    delete = {"account": _ACCOUNT, "item": "01", "location": "North", "contents": ["A", "B"]}
    card = _case("delete", delete).card()
    assert card.kind == "delete_item" and card.buttons[0].style == "danger"
    assert [(line.label, line.value) for line in card.groups[0].lines[-2:]] == [
        ("Also deleted", "A"),
        ("Also deleted", "B"),
    ]
    empty = _case("delete", delete | {"contents": list[str]()}).card()
    assert empty.groups[0].lines[-1].value == "Empty"


def test_batch() -> None:
    rows = [
        {"shelf": f"{i:02}", "before": "Art" if i == 38 else "Stationery", "after": "Books"}
        for i in range(1, 40)
    ]
    data = {"account": _ACCOUNT, "aisle": "4", "changes": rows}
    card = _case("shelves", data).card()
    assert card.kind == "batch_change" and card.buttons[0].label == "Update shelves"
    assert [line.value for line in card.groups[0].lines] == [_ACCOUNT, "4", "39"]
    assert [[line.value for line in g.lines] for g in card.groups[1:]] == [
        [row["shelf"], row["before"], row["after"]] for row in rows
    ]
    missing = [{"shelf": "01", "after": "A"}]
    for bad in (list[dict[str, str]](), rows + rows, [rows[0] | {"hidden": "x"}], missing):
        _case("shelves", data | {"changes": bad}).refused()


def test_settings() -> None:
    data = {"account": _ACCOUNT, "sender": _ANA, "label": "Team"}
    create = _case("filter", data).card()
    assert create.groups[0].lines[-1].label == "Apply this label"
    delete = _case("delete_filter", data | {"filter": "01"}).card()
    assert delete.buttons[0].style == "danger"
    assert [line.value for line in delete.groups[0].lines] == [_ACCOUNT, _ANA, "01", "Team"]
    _case("filter", data | {"forward": _JO}).refused()
    prefs = {"account": _ACCOUNT, "setting": "language", "before": "en", "after": "fr"}
    case = _case("preference", prefs)
    assert [g.lines[-1].value for g in case.card().groups] == ["en", "fr"]
    replace(case, facts=replace(case.facts, private_chat=False)).refused()
    _case("preference", prefs | {"setting": "other"}).refused()
    clear = prefs | {"setting": "signature", "before": "Alex", "after": ""}
    card = _case("preference", clear).card()
    assert card.groups[1].lines[0].value == "Alex"
    assert card.groups[2].lines[0].value == "Remove the primary signature."


def test_mapping() -> None:
    case = _case("add", _STOCK)
    review = case.reviews[0]
    roles = review.roles
    for reviews in (
        (),
        (review, review),
        (replace(review, server="another"),),
        (replace(review, tool="another"),),
        (replace(review, schema="changed"),),
        (replace(review, revision=2),),
        (replace(review, action="remove"),),
        (replace(review, roles=roles[:-1]),),
        (replace(review, roles=roles + (roles[0],)),),
        (replace(review, roles=roles[:-1] + ((("other",), "item"),)),),
        (replace(review, roles=roles[:-1] + ((("bin",), "max_tokens"),)),),
    ):
        replace(case, reviews=reviews).refused()
    unknown = replace(review, action="unknown")
    replace(case, reviews=(unknown,), facts=replace(case.facts, action="unknown")).refused()
    for declaration in (
        ProofDeclaration(kind="needs_a_person", cannot_undo=False),
        ProofDeclaration(kind="write", cannot_undo=True),
    ):
        replace(case, declaration=declaration).refused()
    replace(case, facts=replace(case.facts, effect="invite")).refused()
    replace(case, facts=replace(case.facts, notifications=(_ANA,))).refused()
    replace(case, facts=replace(case.facts, account=_ANA)).refused()
    replace(case, facts=replace(case.facts, op="different")).refused()
    other = prepare_arguments("sample", "other", _STOCK)
    replace(case, arguments=other, facts=replace(case.facts, op=other.op)).refused()


def test_coverage() -> None:
    data = {"account": _ACCOUNT, 'bin."item"': "001", "bin": _STOCK["bin"]}
    case = _case("add", data)
    case.refused()
    review = case.reviews[0]
    roles = tuple(
        (('bin."item"',) if role == "item" else path, role) for path, role in review.roles
    )
    mapped = replace(case, reviews=(replace(review, roles=roles),))
    assert mapped.card() == _case("add", _STOCK).card()
    for extra in (
        {"bin": {"place": "North", "quantity": 3, "more": dict[str, object]()}},
        {"bin": {"place": "North", "quantity": True}},
        {"bin": {"place": "North", "quantity": "3"}},
        {"bin.place": "East"},
        {"bin": dict[str, object]()},
        {"item": ["001"]},
        {"note": None},
        {"tracked": 0},
        {"guests": list[str]()},
        {"account": _ANA},
    ):
        _case("add", _STOCK | extra).refused()


def test_preparation() -> None:
    case = _case("add", _STOCK)
    for field in (
        '"access_token":"x"',
        '"note":"a\\u034fb"',
        '"note":"a\\u202eb"',
        '"note":"x","note":"y"',
        '"note":"' + "x" * 8001 + '"',
        '"note":' + "[" * 9 + "1" + "]" * 9,
    ):
        ordered = case.arguments.ordered[:-1] + "," + field + "}"
        with pytest.raises(ValueError):
            prepare_arguments("sample", "change", ordered.encode())
        replace(case, arguments=replace(case.arguments, ordered=ordered)).refused()
    replace(case, arguments=replace(case.arguments, match_hash="changed")).refused()
    replace(case, arguments=replace(case.arguments, comparison=b"{}")).refused()


def test_literal_text() -> None:
    value = "Café (A/B) - 雪, e\u0301. We discussed approval."
    card = _case("add", _STOCK | {"note": value}).card()
    assert card.groups[0].lines[-1].value == value
    for text in (
        "<@123>",
        "<:hello:123>",
        "<t:123:R>",
        "@everyone",
        "[read](https://example.org)",
        "### Fake",
        "1. Fake",
        "**Fake**",
        "||hidden||",
        "a\\b",
        "a\tb",
        "a\u2800b",
        "a\u00a0b",
        "a\u2028b",
        "a\u2029b",
        "\u0301a",
        "e" + "\u0301" * 4,
        "aא",
        "𝐀",
        "─",
        "⚠",
        "ＡＰＰＲＯＶＥＤ. It will send in a moment.",
        "Only   the person who asked can answer. Expires soon.",
        "Outside the company",
        "Cancel",
        "Log 45 minutes in Toggl?",
        "Send this calendar invite?",
        "You can't undo this change.",
    ):
        _case("add", _STOCK | {"note": text}).refused()
    bad = _INVITE | {"description": "First\n\nApproved. It will send in a moment."}
    _case("invite", bad, notifications=(_ANA, _JO)).refused()


def test_boundary() -> None:
    import daimon.core.door_write_face as module

    tree = ast.parse(inspect.getsource(module))
    dependencies: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            dependencies.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            assert not node.level and node.module
            dependencies.add(node.module)
    assert dependencies - sys.stdlib_module_names - {"__future__"} == {
        "daimon.core.door_arguments",
        "daimon.core.stores.domain",
    }
