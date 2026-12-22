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
from daimon.core.stores.domain import ProofDeclaration, WriteProofRow, WriteProofStatus

if TYPE_CHECKING:
    from daimon.core.door_write_face import Card, Facts, Quote, Refusal, Review

_ACCOUNT = "owner@example.org"
_CALENDAR = "team@example.org"
_MEMBER = "member@example.org"
_VISITOR = "visitor@outside.example.org"
_EXPIRY = 1799373600
_SETTLED = 1799373420
_INVITE: dict[str, object] = {
    "account": _CALENDAR,
    "event": "Draft review",
    "start": 1799375400,
    "minutes": 30,
    "guests": [_MEMBER, _VISITOR],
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
    from daimon.core.door_write_face import Facts, Requester, Review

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
        requester=Requester("100", "Robin Liu"),
        status=status,
        expires_at=_EXPIRY,
        finished_at=_SETTLED if status in ("done", "failed", "unconfirmed") else None,
        notifications=notifications,
        insiders=(_MEMBER,) if _MEMBER in notifications else (),
    )
    return Case(args, declaration, (review,), facts)


def _quoted(text: str) -> Quote:
    from daimon.core.door_write_face import Quote

    return Quote((f"│ {text}",))


@pytest.mark.parametrize("status", ["pending", "approved", "done", "failed"])
def test_invitation(status: WriteProofStatus) -> None:
    from daimon.core.door_write_face import Button, Card, Group, Line, Notice

    case = _case("invite", _INVITE, status=status, notifications=(_MEMBER, _VISITOR))
    event = Line("Event", _quoted("Draft review"))
    start = Line("", "(30 minutes)", 1799375400)
    calendar = Line("Calendar", _quoted(_CALENDAR))
    member = Line("", _quoted(_MEMBER))
    visitor = Line("", _quoted(_VISITOR), outside=True)
    guests = Group((member, visitor), "Guests")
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
    description = Line("Description", _quoted("Draft review"))
    start = Line("", "(non-billable)", 1799370000)
    project = Line("Project", _quoted("Website redesign"))
    team = Line("Team", _quoted("Studio"))
    pending = status == "pending"
    notice = {
        "pending": Notice("", "Only the person who asked can answer. Expires", _EXPIRY),
        "approved": Notice("Approved.", "It will log in a moment."),
        "done": Notice("Time logged", "at", _SETTLED),
        "failed": Notice("Couldn't log the time.", "Ask again to retry."),
    }
    assert case.render() == Card(
        "record_change",
        "Log 45 minutes?" if pending else "Time entry for 45 minutes",
        (
            Group((description, start)),
            Group((project, team, Line("Requester", _quoted("Robin Liu")))),
        ),
        "",
        notice[status],
        (Button("Log time", "primary"), Button("Cancel", "secondary")) if pending else (),
    )


def _pending_row(case: Case) -> WriteProofRow:
    from uuid import uuid4

    from .factories.write_proofs import proof_values

    row = WriteProofRow.model_validate(
        proof_values(uuid4(), uuid4(), uuid4(), platform_user_id="100")
    )
    evidence = row.evidence.model_copy(update={"declaration": case.declaration})
    return row.model_copy(update={"arguments": case.arguments.ordered, "evidence": evidence})


def test_time_entry_card_goes_to_the_thread_with_the_recorded_values() -> None:
    from daimon.core.door_write_face import (
        Refusal,
        Requester,
        ThreadApproval,
        render_stored_approval,
    )

    case = _case("log", _LOG)
    row = _pending_row(case)
    stale = replace(case.facts, status="approved", expires_at=1)
    result = render_stored_approval(row, reviews=case.reviews, facts=stale)
    assert isinstance(result, ThreadApproval)
    assert result.thread_id == row.evidence.source.thread_id
    assert result.card.groups == case.card().groups
    assert result.card.buttons == case.card().buttons
    assert result.card.decision.when == int(row.expires_at.timestamp())
    assert _ACCOUNT not in repr(result)
    assert "Robin Liu" in repr(result)

    changed = prepare_arguments("sample", "change", _LOG | {"minutes": 90})
    posted = row.card.model_copy(update={"message_ids": ("1",)})
    for update in (
        {"arguments": changed.ordered},
        {"arguments": row.arguments + " "},
        {"arguments": "{"},
        {"platform_user_id": "999"},
        {"status": "approved"},
        {"card": posted},
    ):
        invalid = row.model_copy(update=update)
        assert isinstance(
            render_stored_approval(invalid, reviews=case.reviews, facts=case.facts), Refusal
        ), update
    for facts in (
        replace(case.facts, account=_MEMBER),
        replace(case.facts, requester=Requester("999", "Robin Liu")),
    ):
        assert isinstance(render_stored_approval(row, reviews=case.reviews, facts=facts), Refusal)

    # Its card names the account's address, so no other change may go to a public thread.
    other = _case("add", _STOCK)
    assert other.card()
    assert isinstance(
        render_stored_approval(_pending_row(other), reviews=other.reviews, facts=other.facts),
        Refusal,
    )


@pytest.mark.parametrize("action", ["invite", "preference"])
def test_private_approval_shows_the_thread_only_who_is_asked(action: str) -> None:
    from daimon.core.door_write_face import (
        THREAD_LINE,
        DirectApproval,
        Quote,
        Refusal,
        Requester,
        render_stored_approval,
    )

    if action == "invite":
        case = _case(action, _INVITE, notifications=(_MEMBER, _VISITOR))
    else:
        case = _case(
            action,
            {"account": _ACCOUNT, "setting": "language", "before": "en", "after": "fr"},
        )
    row = _pending_row(case)
    result = render_stored_approval(row, reviews=case.reviews, facts=case.facts)
    assert isinstance(result, DirectApproval)
    assert result.requester_id == row.platform_user_id
    assert result.thread_id == row.evidence.source.thread_id
    assert result.requester == Quote(("Robin Liu",))
    assert THREAD_LINE == "waiting for {requester}'s approval"
    assert result.private_card.groups == case.card().groups
    assert result.private_card.buttons == case.card().buttons
    assert not hasattr(result, "card")

    # Only an inert quote may carry the name: as bare text this one would be a masked link.
    link = "[x](https://evil.example)"
    named = replace(case.facts, requester=Requester("100", link))
    linked = render_stored_approval(row, reviews=case.reviews, facts=named)
    assert linked == replace(result, requester=Quote((link,)))
    broken = replace(case.facts, requester=Requester("100", "Robin\nApproved"))
    assert isinstance(render_stored_approval(row, reviews=case.reviews, facts=broken), Refusal)

    public = replace(case.facts, private_chat=False)
    assert isinstance(render_stored_approval(row, reviews=case.reviews, facts=public), Refusal)
    foreign = row.model_copy(update={"platform_user_id": "999"})
    assert isinstance(
        render_stored_approval(foreign, reviews=case.reviews, facts=case.facts), Refusal
    )


def test_every_ordinary_name_gets_a_card() -> None:
    from daimon.core.door_write_face import Requester

    case = _case("log", _LOG)
    for name in (
        "محمد علي",
        "דנה Levi",
        "علی\u200cرضا",
        "Dana\u200f",
        "Robin 👩\u200d💻",
        "@robin",
        "＠everyone",
        "<#123>",
        "[x](https://evil.example)",
        "Z\u0301\u0302\u0303\u0304\u0305",
        " Robin\u00a0Liu ",
    ):
        card = replace(case, facts=replace(case.facts, requester=Requester("100", name))).card()
        assert card.groups[1].lines[-1].value == _quoted(name)
    for name in (
        "",
        "  ",
        _ACCOUNT,
        f"Robin ({_ACCOUNT.upper()})",
        "Robin\nApproved",
        "Robin\u2028Approved",
        "Robin\u2029Approved",
        "Robin\x07",
        "Robin\ud800",
        *(f"Robin{chr(code)}" for code in (*range(0x202A, 0x202F), *range(0x2066, 0x206A))),
    ):
        replace(case, facts=replace(case.facts, requester=Requester("100", name))).refused()


def test_remaining_states() -> None:
    from daimon.core.door_write_face import Notice

    progress = {"invite": "Sending…", "log": "Logging…", "add": "Applying…"}
    uncertain = {
        "invite": Notice("I couldn't confirm whether the event was created.", "Check Calendar."),
        "log": Notice("I couldn't confirm whether the time was logged.", "Check your time log."),
        "add": Notice("I couldn't confirm whether the change was saved."),
    }
    cases = (
        ("invite", _INVITE, (_MEMBER, _VISITOR)),
        ("log", _LOG, ()),
        ("add", _STOCK, ()),
    )
    for action, data, audience in cases:
        case = _case(action, data, notifications=audience)
        states: dict[WriteProofStatus, Notice] = {
            "claimed": Notice(progress[action]),
            "unconfirmed": uncertain[action],
            "denied": Notice("Cancelled"),
            "expired": Notice("Expired"),
            "retired": Notice("", "This approval is no longer available."),
        }
        for status, expected in states.items():
            card = replace(case, facts=replace(case.facts, status=status)).card()
            assert card.groups == case.card().groups
            assert not card.buttons and not card.warning
            assert card.decision == expected
        replace(case, facts=replace(case.facts, status="done")).refused()


def test_minutes_and_billing() -> None:
    card = _case("log", _LOG | {"minutes": 1, "billable": True}).card()
    assert card.title == "Log 1 minute?"
    assert card.groups[0].lines[1].value == "(billable)"
    for change in ({"billable": 1}, {"minutes": True}, {"start": 1.5}, {"minutes": 0}):
        _case("log", _LOG | change).refused()


def test_audience() -> None:
    pair = (_MEMBER, _VISITOR)
    case = _case("invite", _INVITE, notifications=pair)
    replace(case, facts=replace(case.facts, private_chat=False)).refused()
    replace(case, facts=replace(case.facts, insiders=("other@example.org",))).refused()
    for audience in ((), (_MEMBER,), (*pair, "hidden@example.org"), (*pair, _VISITOR)):
        _case("invite", _INVITE, notifications=audience).refused()
    _case("invite", _INVITE | {"updates": "none"}, notifications=pair).refused()
    _case("invite", _INVITE | {"guests": list[str]()}).refused()
    _case("invite", _INVITE | {"attachments": list[str]()}, notifications=pair).refused()
    for bad in ("а@example.org", "a@xn--bad.org", "a@a%2eb.org", "a@x@y.org", _MEMBER.upper()):
        invalid = (_MEMBER, bad)
        _case("invite", _INVITE | {"guests": list(invalid)}, notifications=invalid).refused()
    one = _case("invite", _INVITE | {"guests": [_MEMBER]}, notifications=(_MEMBER,)).card()
    assert one.warning == "The guest will get an email. You can't unsend the invite."
    underscore = ("jane_doe@example.org",)
    _case("invite", _INVITE | {"guests": list(underscore)}, notifications=underscore).card()
    assert _case("invite", _INVITE, notifications=pair[::-1]).card() == case.card()


_NEW = "new@example.org"
_CHANGE = _INVITE | {
    "previous": [_MEMBER, _VISITOR],
    "guests": [_MEMBER, _NEW],
    "event_id": "001",
    "version": "v3",
}


def test_guest_audience() -> None:
    audience = (_MEMBER, _NEW, _VISITOR)
    for bad in (audience[:-1], (*audience, _VISITOR), (*audience, "other@example.org")):
        _case("guests", _CHANGE, notifications=bad).refused()
    unchanged = _CHANGE | {"guests": [_VISITOR, _MEMBER]}
    _case("guests", unchanged, notifications=(_VISITOR, _MEMBER)).refused()
    empty = _CHANGE | {"guests": list[str]()}
    removed = _case("guests", empty, notifications=(_MEMBER, _VISITOR)).card()
    assert removed.groups[1].heading == "Removing"
    assert tuple(line.value for line in removed.groups[1].lines) == (
        _quoted(_MEMBER),
        _quoted(_VISITOR),
    )
    card = _case("guests", _CHANGE, notifications=audience).card()
    for order in permutations(audience):
        assert _case("guests", _CHANGE, notifications=order).card() == card


@pytest.mark.parametrize(
    "status",
    [
        "pending",
        "approved",
        "claimed",
        "done",
        "failed",
        "unconfirmed",
        "denied",
        "expired",
        "retired",
    ],
)
def test_guest_changes(status: WriteProofStatus) -> None:
    from daimon.core.door_write_face import Button, Card, Group, Line, Notice

    case = _case("guests", _CHANGE, status=status, notifications=(_MEMBER, _NEW, _VISITOR))
    event = (
        Line("Event", _quoted("Draft review")),
        Line("", "(30 minutes)", 1799375400),
        Line("Calendar", _quoted(_CALENDAR)),
        Line("Event ID", _quoted("001")),
        Line("Version", _quoted("v3")),
    )
    pending = status == "pending"
    notice = {
        "pending": Notice("", "Only the person who asked can answer. Expires", _EXPIRY),
        "approved": Notice("Approved.", "It will apply in a moment."),
        "claimed": Notice("Applying…"),
        "done": Notice("Change saved", "at", _SETTLED),
        "failed": Notice("Couldn't save the change.", "Ask again to retry."),
        "unconfirmed": Notice(
            "I couldn't confirm whether the guest list changed.", "Check Calendar."
        ),
        "denied": Notice("Cancelled"),
        "expired": Notice("Expired"),
        "retired": Notice("", "This approval is no longer available."),
    }
    warning = "Everyone listed will get an email. You can't unsend these notifications."
    assert case.render() == Card(
        "calendar_change",
        "Change the guests for this event?" if pending else "Guest changes",
        (
            Group(event),
            Group((Line("", _quoted(_MEMBER)),), "Keeping"),
            Group((Line("", _quoted(_NEW), outside=True),), "Adding"),
            Group((Line("", _quoted(_VISITOR), outside=True),), "Removing"),
        ),
        warning if pending else "",
        notice[status],
        (Button("Update guests", "danger"), Button("Cancel", "secondary")) if pending else (),
    )


def test_full_invitation() -> None:
    guests = tuple(f"person{i}@example.org" for i in range(40))
    text = "First\n\nSecond\nThird\n" + "雪" * 7980
    data = _INVITE | {
        "guests": list(guests),
        "location": "Studio",
        "description": text,
        "attachments": ["agenda.pdf", "notes.txt", "budget.xlsx"],
    }
    card = _case("invite", data, notifications=guests).card()
    assert card.groups[0].lines[-1].value == _quoted("Studio")
    assert tuple(line.value for line in card.groups[1].lines) == tuple(map(_quoted, guests))
    assert all(line.outside for line in card.groups[1].lines)
    assert [line.value for line in card.groups[2].lines] == [
        _quoted("agenda.pdf"),
        _quoted("notes.txt"),
        _quoted("budget.xlsx"),
    ]
    assert card.groups[-1].outgoing
    value = card.groups[-1].lines[0].value
    assert not isinstance(value, str)
    assert value.rows == ("│ First", "│ ", "│ Second", "│ Third", "│ " + "雪" * 7980)
    assert card.warning == "All 40 guests will get an email. You can't unsend the invite."
    _case("invite", data | {"quoted": True}, notifications=guests).refused()


def test_stock_order() -> None:
    raw = (
        b'{"account":"owner@example.org","tracked":false,"bin":{"quantity":1.2300,'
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
        ("Account", _quoted(_ACCOUNT)),
        ("Track inventory", "No"),
        ("Quantity", "1.2300 units"),
        ("Location", _quoted("North")),
        ("Item", _quoted("001")),
        ("Token limit", "20"),
        ("Note", _quoted("A/B")),
    ]
    for number in ("-0.00", "0.00000001", "1000000000000000100"):
        changed = _case("remove", raw.replace(b"1.2300", number.encode())).card()
        assert changed.groups[0].lines[2].value == f"{number} units"


def test_permutations() -> None:
    for pairs in permutations(_STOCK.items()):
        data = dict(pairs)
        card = _case("add", data).card()
        expected: list[Quote | str] = [_quoted(_ACCOUNT)]
        for name in data:
            if name == "item":
                expected.append(_quoted("001"))
            elif name == "bin":
                expected.extend((_quoted("North"), "3 units"))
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
    assert change.buttons[0].style == "primary"
    lower = _case("set", _STOCK | {"before": 4}).card()
    assert lower.buttons[0].style == "danger" and not lower.warning
    assert [(line.label, line.value) for line in change.groups[0].lines[-2:]] == [
        ("New quantity", "3 units"),
        ("Current quantity", "2 units"),
    ]
    delete = {"account": _ACCOUNT, "item": "01", "location": "North", "contents": ["A", "B"]}
    card = _case("delete", delete).card()
    assert card.kind == "delete_item" and card.buttons[0].style == "danger"
    assert [(line.label, line.value) for line in card.groups[0].lines[-2:]] == [
        ("Also deleted", _quoted("A")),
        ("Also deleted", _quoted("B")),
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
    assert [line.value for line in card.groups[0].lines] == [_quoted(_ACCOUNT), _quoted("4"), "39"]
    assert [[line.value for line in g.lines] for g in card.groups[1:]] == [
        [_quoted(row["shelf"]), _quoted(row["before"]), _quoted(row["after"])] for row in rows
    ]
    missing = [{"shelf": "01", "after": "A"}]
    for bad in (list[dict[str, str]](), rows + rows, [rows[0] | {"hidden": "x"}], missing):
        _case("shelves", data | {"changes": bad}).refused()


def test_mail_titles() -> None:
    rule = {"account": _ACCOUNT, "sender": _MEMBER, "label": "Team"}
    prefs = {"account": _ACCOUNT, "setting": "language", "before": "en", "after": "fr"}
    deletion = rule | {"filter": "01"}
    cases = (
        ("filter", rule, "Create this mail filter?", "New mail filter"),
        ("delete_filter", deletion, "Delete this mail filter?", "Mail filter deletion"),
        ("preference", prefs, "Change this mail preference?", "Mail preference"),
    )
    for action, data, question, heading in cases:
        assert _case(action, data).card().title == question
        assert _case(action, data, status="denied").card().title == heading


def test_settings() -> None:
    from daimon.core.door_write_face import Button, Group, Line

    data = {"account": _ACCOUNT, "sender": _MEMBER, "label": "Team"}
    create = _case("filter", data).card()
    assert create.groups[0].lines[-1].label == "Apply this label"
    delete = _case("delete_filter", data | {"filter": "01"}).card()
    assert delete.buttons[0].style == "danger"
    assert [line.value for line in delete.groups[0].lines] == [
        _quoted(_ACCOUNT),
        _quoted(_MEMBER),
        _quoted("01"),
        _quoted("Team"),
    ]
    _case("filter", data | {"forward": _VISITOR}).refused()
    prefs = {"account": _ACCOUNT, "setting": "language", "before": "en", "after": "fr"}
    case = _case("preference", prefs)
    assert [g.lines[-1].value for g in case.card().groups] == [_quoted("en"), _quoted("fr")]
    assert case.card().buttons[0].style == "primary"
    replace(case, facts=replace(case.facts, private_chat=False)).refused()
    _case("preference", prefs | {"setting": "other"}).refused()
    clear = prefs | {"setting": "signature", "before": "Support desk", "after": ""}
    card = _case("preference", clear).card()
    assert card.groups == (
        Group((Line("Account", _quoted(_ACCOUNT)),)),
        Group((Line("", _quoted("Support desk")),), "Current primary signature"),
        Group((Line("", "Remove the primary signature."),)),
    )
    assert card.buttons == (Button("Save preference", "danger"), Button("Cancel", "secondary"))
    assert not card.warning
    added = _case("preference", clear | {"before": "", "after": "Help desk"}).card()
    assert added.groups[1] == Group((Line("", "There is no current primary signature."),))
    assert added.groups[2] == Group((Line("", _quoted("Help desk")),), "New primary signature")
    assert added.buttons[0].style == "primary"
    _case("preference", clear | {"before": ""}).refused()


def test_signature_headings() -> None:
    data = {"account": _ACCOUNT, "setting": "signature", "before": "Old", "after": "New"}
    original = _case("preference", data).card()
    for side, index in (("after", 2), ("before", 1)):
        for heading in (
            "New primary signature :",
            "Current primary signature",
            "Ｎｅｗ   PRIMARY signature:",
        ):
            text = f"New text\n{heading}\nOther text"
            case = _case("preference", data | {side: text})
            card = case.card()
            groups = list(card.groups)
            group = groups[index]
            assert len(group.lines) == 1
            line = group.lines[0]
            assert not isinstance(line.value, str)
            assert line.value.rows == ("│ New text", f"│ {heading}", "│ Other text")
            old = original.groups[index].lines[0]
            groups[index] = replace(group, lines=(replace(line, value=old.value),))
            assert replace(card, groups=tuple(groups)) == original
            settled = replace(case, facts=replace(case.facts, status="denied")).card()
            assert settled.groups == card.groups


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
    # Both optional values are absent. Only the map itself can be ambiguous.
    for root in ("limits", "note"):
        paths = roles[:-1] + (((root, "count"), "max_tokens"),)
        mapped = replace(case, reviews=(replace(review, roles=paths),))
        if root == "limits":
            assert mapped.card() == case.card()
        else:
            mapped.refused()
    unknown = replace(review, action="unknown")
    replace(case, reviews=(unknown,), facts=replace(case.facts, action="unknown")).refused()
    for declaration in (
        ProofDeclaration(kind="needs_a_person", cannot_undo=False),
        ProofDeclaration(kind="write", cannot_undo=True),
    ):
        replace(case, declaration=declaration).refused()
    replace(case, facts=replace(case.facts, effect="invite")).refused()
    replace(case, facts=replace(case.facts, notifications=(_MEMBER,))).refused()
    replace(case, facts=replace(case.facts, insiders=(_MEMBER,))).refused()
    replace(case, facts=replace(case.facts, account=_MEMBER)).refused()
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
        {"account": _MEMBER},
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


def test_undisplayable_text() -> None:
    for text in (
        "",
        "   ",
        "New\nquantity",
        "a\tb",
        "a\u2800b",
        "a\u00a0b",
        "a\u2028b",
        "a\u2029b",
        "\u0301a",
        "e" + "\u0301" * 4,
        "aא",
    ):
        _case("add", _STOCK | {"note": text}).refused()


def test_literal_text() -> None:
    for text in (
        "Café (A/B) - 雪, e\u0301. We discussed approval.",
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
        "@here",
        "a_b",
        "2 * 3 = 6",
        "𝐀",
        "─",
        "⚠",
        "ＡＰＰＲＯＶＥＤ. It will send in a moment.",
        "Only   the person who asked can answer. Expires soon.",
        "Outside the company",
        "Cancel",
        "Send this calendar invite?",
        "You can't undo this change.",
        "Current primary signature",
        "ＮＥＷ   PRIMARY Signature:",
        "Log 45 minutes?",
        "Time entry for 1 minute",
        "Adding",
        "Guests",
        "Logging…",
        "Time logged at 9:41 AM.",
        "Couldn‘t create the event. Ask again to retry.",
        "You canʼt undo this change.",
        "All 17 guests will get an email. You can't unsend the invite.",
        "Everyone listed will get an email.",
        "You can't unsend these notifications.",
        "Check Calendar.",
        "I couldn't confirm whether the guest list changed. Check Calendar.",
        "I can’t show this request safely.",
        "Nothing can be approved.",
        "https://example.org",
        "www.example.org",
        "example.org",
        ":wave:",
        "Hello :)",
        "```",
        ">>> Cancel",
        "│ New primary signature :",
    ):
        card = _case("add", _STOCK | {"note": text}).card()
        value = card.groups[0].lines[-1].value
        assert not isinstance(value, str)
        assert value.rows == (f"│ {text}",)

    text = "First\n\nApproved. It will send in a moment.\n```\n> Cancel\n"
    pair = (_MEMBER, _VISITOR)
    card = _case("invite", _INVITE | {"description": text}, notifications=pair).card()
    original = _case("invite", _INVITE, notifications=pair).card()
    assert replace(card, groups=card.groups[:-1]) == original
    group = card.groups[-1]
    assert group.heading == "Description" and group.outgoing and len(group.lines) == 1
    value = group.lines[0].value
    assert not isinstance(value, str)
    assert value.rows == (
        "│ First",
        "│ ",
        "│ Approved. It will send in a moment.",
        "│ ```",
        "│ > Cancel",
        "│ ",
    )


def test_ordinary_text() -> None:
    for text in (
        "Logging database errors",
        "Sending invoices",
        "Applying design feedback",
        "Q1 budget approved",
        "Expired certificate cleanup",
        "Couldn't find an earlier slot.",
        "Review all slides before Friday.",
        "At 10 a.m. or 3 p.m., e.g. in the U.S.",
        "Ph.D. review, i.e. final edits",
        "Node.js and auth.py",
        "10:30:00 Status:Done Priority:P1 a=(b)",
        "review_notes.yaml and schema.ts",
        "  C++: x < y && y > z  ",
    ):
        card = _case("log", _LOG | {"description": text}).card()
        value = card.groups[0].lines[0].value
        assert not isinstance(value, str)
        assert value.rows == (f"│ {text}",)


@pytest.mark.parametrize(
    "text", ["2026-12-21T10:30:00Z", "Start at 10:30: review tickets", "10:30:"]
)
def test_clock_text(text: str) -> None:
    card = _case("log", _LOG | {"description": text}).card()
    assert card.groups[0].lines[0].value == _quoted(text)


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
