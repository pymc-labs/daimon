"""A receiver supplies the words. Only the recorded values can fill them."""

import ast
import re
from dataclasses import replace
from inspect import getsource
from itertools import product
from typing import get_args
from uuid import uuid4

import pytest
from daimon.core import door_comparison, door_issue, door_private, door_routine, door_write_face
from daimon.core.authz import DenyReason
from daimon.core.caller_proof import REFUSE_UNVERIFIED_COMPANY_EMAIL
from daimon.core.config import DoorServer, McpIdentitySettings
from daimon.core.discord_admission import DiscordFailure
from daimon.core.dm_access import private_chat_refusal, private_turn_hold_refusal
from daimon.core.door_approval import (
    APPROVAL_ACCESS_CHANGED,
    APPROVAL_ENDED,
    APPROVAL_EXPIRED,
    APPROVAL_UNAVAILABLE,
    NO_COMPANY_EMAIL,
    REFUSE_WRITE_RETRY,
    approval_refusal_message,
)
from daimon.core.door_arguments import prepare_arguments
from daimon.core.door_decision import ReadRefusalReason
from daimon.core.door_execution import RefusalReason
from daimon.core.door_registration import registration_digest
from daimon.core.door_teams import TEAM_LEFT
from daimon.core.door_write_face import (
    Button,
    Card,
    Facts,
    Line,
    Notice,
    PrivateApproval,
    Quote,
    Refusal,
    Requester,
    ThreadApproval,
    render_stored_approval,
    render_write_face,
)
from daimon.core.signed_evidence import EvidenceReason
from daimon.core.stores import write_proofs
from daimon.core.stores.domain import WriteProofRow, WriteProofStatus
from pydantic import ValidationError
from structlog.testing import capture_logs

from .factories.write_proofs import proof_values

_FIELDS = [
    ["name", "Name"],
    ["change.before", "Before"],
    ["items[]", "Item {n}"],
    ["items[].value", "Value of item {n}"],
    ["account", "Account"],
    ["items[].value[]", "Value of item {n}, in a list"],
    ["items[].active", "Active {n}"],
    ["tags[]", "Tag {n}"],
]
_WORDS: dict[str, object] = {
    "question": "Revise this record?",
    "button": "Revise",
    "done": "Record updated.",
    "private": False,
    "fields": _FIELDS,
}
_SERVER = {
    "name": "sample",
    "url": "https://receiver.example/tools",
    "issuer": "example",
    "audience": "sample",
    "workspaces": ["discord:400"],
}
_TOOLS = [["find", "read"], ["change", "write"], ["remove", "needs_a_person"]]
_FACTS = Facts(Requester("requester", "Sample Person"), "pending", 100)
_REQUESTER = Line("Requester", Quote(("┃ Sample Person",)))


def _server(**changes: object) -> DoorServer:
    door = {"tools": _TOOLS, "cards": {"change": _WORDS}, **changes}
    return DoorServer.model_validate({**_SERVER, "door": door})


def _render(data: object, facts: Facts = _FACTS, **changes: object) -> Card | Refusal:
    return render_write_face(
        server=_server(**changes),
        tool="change",
        arguments=prepare_arguments("sample", "change", data).ordered,
        facts=facts,
    )


def _refused(reason: str, write: str = '"change"') -> Refusal:
    return Refusal(f"{write} can’t be approved here.", reason)


_TOO_LONG = _refused("The request is too long to show in full.")
_UNLABELLED = _refused("The receiver declares no label for one of the arguments.")
_UNSAFE = _refused("The request has text that can’t be shown safely.")
_NO_CARD = _refused("It has no approval card for a shared thread.")
_DAMAGED = _refused("The recorded arguments can’t be read back exactly.")
_NO_NAME = _refused("The requester’s name can’t be shown safely.")
_NO_TIME = _refused("The approval has no valid time.")
_NOT_NEW = _refused("This approval was already posted or answered.")
_STALE = _refused("The request doesn’t match its requester or the current registration.")


def _q(text: str) -> Quote:
    return Quote((f"│ {text}",))


def _v(text: str) -> Quote:
    return Quote((f"┃ {text}",))


def _seen(card: Card) -> str:
    """The text a person reads, without the fields that keep its parts apart."""
    parts = [part for line in card.lines for part in (line.label, line.value)]
    return "\n".join("\n".join(p.rows) if isinstance(p, Quote) else p for p in parts)


def _lines(*pairs: tuple[str, str]) -> tuple[Line, ...]:
    return tuple(Line(_q(label), _v(value)) for label, value in pairs)


def test_reviewed_words_round_trip_and_bind_the_registration() -> None:
    note = "The team is told."
    raw = {"remove": _WORDS | {"private": True, "app_note": note}, "change": _WORDS}
    server = _server(cards=raw)
    assert server.model_dump(mode="json")["door"]["cards"] == raw
    assert DoorServer.model_validate(server.model_dump()) == server
    reordered = _server(cards=dict(reversed(raw.items())))
    assert registration_digest(server) == registration_digest(reordered)
    original = registration_digest(_server())
    for change in (
        {"question": "Save this record?"},
        {"button": "Save"},
        {"done": "Saved."},
        {"private": True},
        {"app_note": note},
        {"fields": _FIELDS[::-1]},
        {"fields": [["name", "Title"], *_FIELDS[1:]]},
        {"fields": [["title", "Name"], *_FIELDS[1:]]},
    ):
        assert registration_digest(_server(cards={"change": _WORDS | change})) != original
    read = _server(tools=[["find", "read"]], cards={})
    assert "cards" not in read.model_dump(mode="json")["door"]
    assert registration_digest(read) == "ZBxeVTE3puIWpS2jw1ZK7V5AhwhoqRmMPJYrX6LvvjU"


def test_titles_are_optional_words_that_do_not_bind_the_registration() -> None:
    """An entry written before titles loads as it did, and rewording one closes no approval."""
    without, titled = _server(), _server(titles={"find": "Find a record"})
    assert without.door.titles == {}
    assert "titles" not in without.model_dump(mode="json")["door"]
    assert titled.door.titles == {"find": "Find a record"}, "a tool may be left out"
    assert DoorServer.model_validate(titled.model_dump()) == titled
    assert registration_digest(titled) == registration_digest(without)


_WORDING = "use only Latin letters"
_CANCEL = "reads like Daimon's own Cancel"
_PATH = "must name one argument"
_NUMBER = "needs {n} once"
_SAME = "must differ in its letters"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"private": "false"}, "valid boolean"),
        ({"extra": True}, "not permitted"),
        ({"question": "Save this"}, "must end with ?"),
        ({"question": "Save? Really?"}, _WORDING),
        ({"question": "x" * 254 + "?"}, "at most 254"),
        ({"button": "x" * 79}, "at most 78"),
        ({"button": " "}, _WORDING),
        ({"button": "<@123>"}, _WORDING),
        ({"button": "\u0421ancel"}, _WORDING),
        ({"button": "Ｃancel"}, _WORDING),
        ({"question": "Zapisz zmiane\u0328?"}, _WORDING),
        *(
            ({"button": text}, _CANCEL)
            for text in (
                "Cancel",
                "CanceI.",
                "Cance1",
                "cáncel",
                "ᴄancel",
                "Canceł",
                "Cɑnceǀ",
                "Cᶐŋcəl",
            )
        ),
        ({"done": "x" * 255}, "at most 254"),
        ({"done": "a\nb"}, _WORDING),
        ({"app_note": "x" * 121}, "at most 120"),
        ({"app_note": "<@123>"}, _WORDING),
        ({"fields": [["name"]]}, "Field required"),
        ({"fields": [["name", "a\u202eb"]]}, _WORDING),
        ({"fields": [["name", "REQUESTER"]]}, _SAME),
        ({"fields": [["people[]", "Reque{n}ster"]]}, _SAME),
        ({"fields": [["name", "Name {n}"]]}, _NUMBER),
        ({"fields": [["tags[]", "Tag"]]}, _NUMBER),
        ({"fields": [["tags[]", "Tag {n} of {n}"]]}, _NUMBER),
        ({"fields": [["a[].x", "Value"], ["a[].y", "Other {n}"]]}, _NUMBER),
        ({"fields": [["name", "A"], ["name", "B"]]}, "one label"),
        ({"fields": [["now[]", "Now {n}"], ["now", "Now"]]}, _SAME),
        ({"fields": [["tags[]", "Tag {n}"], ["other", "Tag 1"]]}, _SAME),
        ({"fields": [["tags[]", "Tag {n}"], ["other", "Tag I"]]}, _SAME),
        ({"fields": [["a[]", "Set {n} 1"], ["b[].c[]", "Set {n}"]]}, _SAME),
        ({"fields": [["a", "Now"], ["b", "now."]]}, _SAME),
        ({"fields": [["a", "Al"], ["b", "AI"]]}, _SAME),
        ({"fields": [["a", "Skrót"], ["b", "Skrot"]]}, _SAME),
        ({"fields": [["a", "Straße"], ["b", "Strasse"]]}, _SAME),
        ({"fields": [["a", "Dıl"], ["b", "Dil"]]}, _SAME),
        ({"fields": [["a", "12"]]}, _SAME),
        *(
            ({"fields": [[path, "Name {n}"]]}, _PATH)
            for path in ("", ".x", "x.", "x..y", "x[0]", "x[]y", "x[][]", "a[].b[].c", "é")
        ),
    ],
)
def test_misleading_words_fail_at_load(change: dict[str, object], reason: str) -> None:
    assert _server().door.cards
    with pytest.raises(ValidationError, match=re.escape(reason)):
        _server(cards={"change": _WORDS | change})


@pytest.mark.parametrize(
    "change",
    [
        {"question": "Publish the U.S. report?"},
        {"question": "This cannot be undone. Remove it?"},
        {"question": "Zapisz zmianę?", "button": "Zapisz", "done": "Größe geändert, œuvre à jour."},
        {
            "fields": [
                ["name", "Załącznik"],
                ["other", "Æsir"],
                ["third", "Esir"],
                ["fourth", "Đạt"],
            ]
        },
        {"button": "Cancel event"},
        {"button": "Undo this"},
        {"done": "You can undo this. The event was cancelled."},
        {"fields": [["name", "Ticket requester"], ["other", "Requested by"]]},
    ],
)
def test_honest_words_load(change: dict[str, object]) -> None:
    assert _server(cards={"change": _WORDS | change}).door.public_card("change")


@pytest.mark.parametrize(
    ("cards", "refusal"),
    [
        ({"find": _WORDS}, 'The cards are refused: "find" is not a declared write.'),
        ({"absent": _WORDS}, 'The cards are refused: "absent" is not a declared write.'),
        ([], "The cards are refused: Input should be a valid dictionary."),
        (
            {"change": _WORDS | {"button": "x" * 79}},
            'The card for "change" is refused at "button": String should have at most 78 characters.',
        ),
        (
            {"change": _WORDS | {"button": "Cancel"}},
            'The card for "change" is refused: '
            'the button "Cancel" reads like Daimon\'s own Cancel.',
        ),
    ],
)
def test_a_refusal_names_the_write_and_the_rule(cards: object, refusal: str) -> None:
    entry = {**_SERVER, "door": {"tools": _TOOLS, "cards": cards}}
    with pytest.raises(ValidationError, match=re.escape(f"Value error, {refusal}")):
        McpIdentitySettings.model_validate({"servers": [entry]})


def test_every_value_is_shown_with_each_list_item_together() -> None:
    data = (
        b'{"items":[{"active":false,"value":["a","b"]},{"active":true,"value":null},'
        b'{"value":["c"]},{}],"change":{"before":-0.0000},"name":"001","tags":["x","y"]}'
    )
    assert _render(data, cannot_undo=["change"]) == Card(
        _q("Revise this record?"),
        (
            *_lines(
                ("Name", '"001"'),
                ("Before", "-0.0000"),
                ("Value of item 1, in a list", '"a"'),
                ("Value of item 1, in a list", '"b"'),
                ("Active 1", "false"),
                ("Value of item 2", "null"),
                ("Active 2", "true"),
                ("Value of item 3, in a list", '"c"'),
                ("Item 4", "{}"),
                ("Tag 1", '"x"'),
                ("Tag 2", '"y"'),
            ),
            _REQUESTER,
        ),
        "You can't undo this change.",
        Notice("", "Only the person who asked can answer. Expires", 100),
        (Button(_q("Revise"), "danger"), Button("Cancel", "secondary")),
    )


def test_different_arguments_never_share_a_card() -> None:
    """Every small request a card can show, including the shapes that look most alike."""
    absent = object()

    def record(**members: object) -> dict[str, object]:
        return {name: value for name, value in members.items() if value is not absent}

    values = (absent, None, "a", "[]", [], ["a"], ["a", "a"], ["a\na"], [None])
    items = [record(value=value, active=active) for value in values for active in (absent, 1)]
    lists = (absent, [], *([one] for one in items), *(list(pair) for pair in product(items, items)))
    texts = (["a", "b"], ['a"\nTag 2\n"b'], ["1"], [1], [1.0], ["0"], [0], ["null"], [None])
    tags = (absent, [], *texts)
    names = (absent, "", " ", "{}", '"', '"\n"', 0, -0.0, False)
    requests = [
        *(record(items=item, tags=tag) for item in lists for tag in tags),
        *(record(name=name, tags=tag) for name in names[1:] for tag in tags),
    ]
    server = _server()
    seen: dict[str, str] = {}
    for request in requests:
        arguments = prepare_arguments("sample", "change", request).ordered
        card = render_write_face(server=server, tool="change", arguments=arguments, facts=_FACTS)
        assert isinstance(card, Card), arguments
        assert seen.setdefault(_seen(card), arguments) == arguments
    assert len(seen) == len(requests)


def test_values_are_literal_and_only_a_supplied_account_appears() -> None:
    data = {
        "name": '<@123>\n\n**Cancel**\nRequester\n"',
        "account": "me@example.org",
        "tags": [],
    }
    card = _render(data)
    assert isinstance(card, Card)
    literal = ('┃ "<@123>', "┃ ", "┃ **Cancel**", "┃ Requester", '┃ ""')
    assert card.lines == (
        Line(_q("Name"), Quote(literal)),
        *_lines(("Account", '"me@example.org"'), ("Tag", "[]")),
        _REQUESTER,
    )
    assert card.warning == "" and card.buttons[0] == Button(_q("Revise"), "primary")
    for value in (
        "",
        " ",
        "a\u00a0b\tc",
        "Thanks ❤️ 1️⃣ 👩🏽\u200d💻",
        "null",
        "שלום",
        "2026-01-15T10:00:00Z",
        "x" * 8000,
    ):
        face = _render({"name": value})
        assert isinstance(face, Card)
        assert face.lines == (Line(_q("Name"), _v(f'"{value}"')), _REQUESTER)


_REFUSED_ARGUMENTS: list[tuple[Refusal, list[dict[str, object]]]] = [
    (
        _UNLABELLED,
        [
            {"other": 1},
            {"other": []},
            {"other": {}},
            {"change.before": 1},
            {"": {"name": 1}},
            {"change": {}},
            {"change": {"before": 1, "other": 2}},
            {"items": [{"active": True}, {"other": None}]},
            {"items": [{"value": [["a"]]}]},
            {"tags": "x"},
            {"tags": [["x"]]},
        ],
    ),
    (
        _TOO_LONG,
        [{"tags": ["x" * 6000, "y" * 6000]}, {"name": "😀" * 6000}, {"tags": ["v"] * 1000}],
    ),
    (
        _UNSAFE,
        [
            {"tags": ["aא"]},
            {"tags": ["\u0301a"]},
            {"tags": ["a\u2800b"]},
            {"tags": ["e\u0301"]},
            {"tags": ["x" + "\u0301" * 4]},
            {"tags": ["a\u2028b"]},
            {"tags": ["a\u2003b"]},
        ],
    ),
]


@pytest.mark.parametrize(
    ("extra", "refusal"),
    [(extra, refusal) for refusal, extras in _REFUSED_ARGUMENTS for extra in extras],
)
def test_a_value_that_cannot_be_shown_refuses_the_whole_card(
    extra: dict[str, object], refusal: Refusal
) -> None:
    assert isinstance(_render({"name": "first"}), Card)
    assert _render({"name": "first", **extra}) == refusal


def test_a_long_path_or_label_is_shown() -> None:
    fields = [["x" * 257, "y" * 300], ["name", "Name"]]
    card = _render({"x" * 257: 1}, cards={"change": _WORDS | {"fields": fields}})
    assert isinstance(card, Card)
    assert card.lines == (*_lines(("y" * 300, "1")), _REQUESTER)


def test_a_write_without_a_public_card_has_no_face() -> None:
    assert _render({}, cards={}) == _NO_CARD
    assert _render({}, cards={"change": _WORDS | {"private": True}}) == _NO_CARD
    unknown = render_write_face(server=_server(), tool="<@123>", arguments="{}", facts=_FACTS)
    assert unknown == _refused("It has no approval card for a shared thread.", "This tool")
    private = render_write_face(
        server=_server(cards={}), tool="change", arguments="{}", facts=_FACTS, private=True
    )
    assert private == _refused("It has no approval card.")


def test_record_and_requester_must_be_displayable() -> None:
    server = _server()
    for bad in ('{"name": "x"}', '{"name":"x","name":"y"}', "{", "[]", '"x"', '{"name":"\ud800"}'):
        result = render_write_face(server=server, tool="change", arguments=bad, facts=_FACTS)
        assert result == _DAMAGED
    for name in ("שלום Sample", "نمونه\u200cها", "@sample", "Sample 👩\u200d💻"):
        face = _render({}, replace(_FACTS, requester=Requester("requester", name)))
        assert isinstance(face, Card)
        assert face.lines == (Line("Requester", _v(name)),)
    for name in ("", " ", "\u200b\u3164", "A\u202e", "A\nB", "A (me@example.org)"):
        assert _render({}, replace(_FACTS, requester=Requester("requester", name))) == _NO_NAME

    private = render_write_face(
        server=_server(cards={"change": _WORDS | {"private": True}}),
        tool="change",
        arguments="{}",
        facts=replace(_FACTS, requester=Requester("requester", "")),
        private=True,
    )
    assert isinstance(private, Card)
    assert private.lines == ()
    assert private.decision == Notice("", "Expires", 100)


def test_status_is_distinct_from_success() -> None:
    states: dict[WriteProofStatus, Notice] = {
        "approved": Notice("Approved.", "The change will start in a moment."),
        "claimed": Notice("Making the change…"),
        "done": Notice(_q("Record updated."), "at", 90),
        "failed": Notice("Couldn't save the change.", "Ask again to retry."),
        "unconfirmed": Notice(
            "I couldn't confirm whether the change was saved.",
            "Check whether it was saved before asking again.",
        ),
        "denied": Notice("Cancelled"),
        "expired": Notice("Expired", "Nothing changed. Ask again if you still want this."),
        "retired": Notice("", "This approval is no longer available."),
    }
    for status, notice in states.items():
        face = _render({}, replace(_FACTS, status=status, finished_at=90))
        assert isinstance(face, Card) and face.decision == notice and not face.buttons
        assert face.lines == (_REQUESTER,)
    assert _render({}, replace(_FACTS, status="done")) == _NO_TIME
    assert _render({}, replace(_FACTS, expires_at=0)) == _NO_TIME


def test_every_approval_refusal_has_words() -> None:
    reasons = {
        *get_args(RefusalReason.__value__),
        *get_args(ReadRefusalReason.__value__),
        *get_args(DiscordFailure.__value__),
        *get_args(EvidenceReason.__value__),
        *(f"delivery_{reason}" for reason in get_args(DenyReason)),
        # The adapter's local end state and a stale evidence check.
        "ended",
        "stale",
        # Permission failures from require_public_discord_permission.
        "writers_none",
        "own_agents_only",
        "runs_elsewhere",
        NO_COMPANY_EMAIL,
    }
    # The write path also forwards literal reasons from these shared checks.
    for source in (door_issue, door_private, door_comparison, door_routine.live_private_proof):
        for node in ast.walk(ast.parse(getsource(source))):
            if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                continue
            if node.func.id in ("WriteAuthorityRefused", "CallerRefused") and node.args:
                reason = node.args[0]
                if isinstance(reason, ast.Constant) and isinstance(reason.value, str):
                    reasons.add(reason.value)
            if node.func.id == "AdmissionDenied":
                for keyword in node.keywords:
                    if (
                        keyword.arg == "reason"
                        and isinstance(keyword.value, ast.Constant)
                        and isinstance(keyword.value.value, str)
                    ):
                        reasons.add(keyword.value.value)
    for check in (private_chat_refusal, private_turn_hold_refusal):
        for node in ast.walk(ast.parse(getsource(check))):
            if isinstance(node, ast.Return) and isinstance(node.value, ast.Constant):
                if isinstance(node.value.value, str):
                    reasons.add(node.value.value)
            elif isinstance(node, ast.IfExp):
                for answer in (node.body, node.orelse):
                    if isinstance(answer, ast.Constant) and isinstance(answer.value, str):
                        reasons.add(answer.value)

    claim_outcomes = {
        write_proofs.Outcome[node.attr].value
        for node in ast.walk(ast.parse(getsource(write_proofs._claim)))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "Outcome"
    }
    # These outcomes have their own route in claim_write.
    reasons.update(claim_outcomes - {"already_done", "claimed", "unconfirmed", "wait"})

    with capture_logs() as logs:
        for reason in sorted(reasons):
            assert approval_refusal_message(reason)
    assert logs == []

    expected = {
        "no_eligible_space": APPROVAL_ACCESS_CHANGED,
        "not_internal": APPROVAL_ACCESS_CHANGED,
        "delivery_invoker_not_allowed": APPROVAL_ACCESS_CHANGED,
        "changed": APPROVAL_ACCESS_CHANGED,
        "cancelled": APPROVAL_ENDED,
        "invocation": APPROVAL_ENDED,
        "expired": APPROVAL_EXPIRED,
        "unavailable": REFUSE_WRITE_RETRY,
        "synchronizing": REFUSE_WRITE_RETRY,
        "stale": REFUSE_WRITE_RETRY,
        NO_COMPANY_EMAIL: REFUSE_UNVERIFIED_COMPANY_EMAIL,
        "team_left": TEAM_LEFT,
    }
    assert {reason: approval_refusal_message(reason) for reason in expected} == expected
    with capture_logs() as logs:
        assert approval_refusal_message("unknown_reason") == APPROVAL_UNAVAILABLE
    assert [(entry["event"], entry["reason"]) for entry in logs] == [
        ("door.unknown_approval_refusal", "unknown_reason")
    ]


def test_a_card_that_was_offered_still_shows_everything_afterwards() -> None:
    cards = {"change": _WORDS | {"done": "x" * 88}}
    statuses = get_args(WriteProofStatus.__value__)
    for size, fits in ((5904, True), (5906, True), (5907, False), (5920, False)):
        data = {"name": "x" * size, "change": {"before": "y" * size}}
        faces = [
            _render(data, replace(_FACTS, status=status, finished_at=90), cards=cards)
            for status in statuses
        ]
        if fits:
            shown = {face.lines for face in faces if isinstance(face, Card)}
            assert len(shown) == 1 and _TOO_LONG not in faces, "every state shows every value"
        else:
            assert faces == [_TOO_LONG] * len(statuses), "no state was ever offered"


def test_waiting_notice_counts_toward_card_size(monkeypatch: pytest.MonkeyPatch) -> None:
    data = {"name": "x" * 5906, "change": {"before": "y" * 5906}}
    assert isinstance(_render(data), Card)
    monkeypatch.setattr(door_write_face, "WAITING_APPROVAL_NOTICE", Notice("Approved.", "x" * 200))
    assert _render(data) == _TOO_LONG


def test_first_post_uses_the_stored_request_and_current_registration() -> None:
    original = WriteProofRow.model_validate(proof_values(uuid4(), uuid4(), uuid4()))
    server = _server()
    evidence = original.evidence
    attachment = evidence.attachment.model_copy(
        update={"registration_digest": registration_digest(server)}
    )
    evidence = evidence.model_copy(update={"attachment": attachment})
    row = original.model_copy(update={"evidence": evidence})
    stale = replace(_FACTS, status="approved", expires_at=1)
    result = render_stored_approval(row, server=server, facts=stale)
    current = replace(_FACTS, expires_at=int(row.expires_at.timestamp()))
    card = _render({"name": "example"}, current)
    assert isinstance(card, Card)
    assert result == ThreadApproval("thread", card)
    assert render_stored_approval(original, server=server, facts=_FACTS) == _STALE
    partial = row.card.model_copy(update={"message_ids": ("1",)})
    for changed in (
        {"cannot_undo": ["change"]},
        {"tools": [["find", "read"], ["change", "needs_a_person"], ["remove", "needs_a_person"]]},
        {"cards": {"change": _WORDS | {"button": "Save"}}},
    ):
        assert render_stored_approval(row, server=_server(**changed), facts=_FACTS) == _STALE
    for update, refusal in (
        ({"arguments": row.arguments + " "}, _DAMAGED),
        ({"arguments": "{"}, _DAMAGED),
        ({"platform_user_id": "other"}, _STALE),
        ({"server": "other"}, _STALE),
        ({"status": "approved"}, _NOT_NEW),
        ({"card": partial}, _NOT_NEW),
    ):
        invalid = row.model_copy(update=update)
        assert render_stored_approval(invalid, server=server, facts=_FACTS) == refusal


_ENTRY = [
    ["action", "Action"],
    ["entry_ids", "Entries"],
    ["entry_ids[]", "Entry {n}"],
    ["project", "Project"],
    ["tags", "All tags"],
    ["tags[]", "Tag {n}"],
    ["billable", "Billable"],
    ["seconds", "Seconds"],
    ["was.project", "Current project"],
    ["was.tags", "All current tags"],
    ["was.tags[]", "Current tag {n}"],
    ["edits[].op", "Change {n} — operation"],
    ["edits[].path", "Change {n} — field"],
    ["edits[].value", "Change {n} — value"],
    ["edits[].value[]", "Change {n} — tag"],
]
_RECORD = [
    ["record_name", "Record"],
    ["record_id", "Record id"],
    ["changes[].label", "Field {n}"],
    ["changes[].field", "Field {n}, as the receiver names it"],
    ["changes[].now", "Now {n}"],
    ["changes[].now[]", "Now {n}, one of several"],
    ["changes[].new", "Change to {n}"],
    ["changes[].new[]", "Change to {n}, one of several"],
]
_EVENT = [
    ["change.action", "Action"],
    ["change.before.title", "Current title"],
    ["change.before.location", "Current location"],
    ["change.before.time.start", "Current start"],
    ["change.before.reminders[]", "Current reminder {n}"],
    ["change.before.reminders[].minutes", "Current reminder {n}, minutes before"],
    ["change.after.title", "New title"],
    ["change.after.time.start", "New start"],
    ["change.after.reminders[].method", "New reminder {n} by"],
    ["change.after.reminders[].minutes", "New reminder {n} minutes before"],
    ["change.clear[]", "Clear field {n}"],
    ["audience.links[]", "Link {n}"],
    ["audience.links[].text", "Link {n} text"],
    ["audience.notification", "Guest update"],
]


@pytest.mark.parametrize(
    ("fields", "data", "expected"),
    [
        pytest.param(
            _ENTRY,
            {
                "action": "edit",
                "entry_ids": None,
                "project": "Garden",
                "tags": [],
                "billable": False,
                "seconds": 5400,
                "was": {"project": None, "tags": ["soil", "tools"]},
            },
            (
                ("Action", '"edit"'),
                ("Entries", "null"),
                ("Project", '"Garden"'),
                ("Tag", "[]"),
                ("Billable", "false"),
                ("Seconds", "5400"),
                ("Current project", "null"),
                ("Current tag 1", '"soil"'),
                ("Current tag 2", '"tools"'),
            ),
            id="one-entry",
        ),
        pytest.param(
            _ENTRY,
            {
                "action": "bulk_edit",
                "entry_ids": ["11", "12"],
                "edits": [
                    {"op": "replace", "path": "/tags", "value": ["soil", "tools"]},
                    {"op": "remove", "path": "/task"},
                    {"op": "replace", "path": "/tags", "value": []},
                    {"op": "add", "path": "/billable", "value": True},
                ],
            },
            (
                ("Action", '"bulk_edit"'),
                ("Entry 1", '"11"'),
                ("Entry 2", '"12"'),
                ("Change 1 — operation", '"replace"'),
                ("Change 1 — field", '"/tags"'),
                ("Change 1 — tag", '"soil"'),
                ("Change 1 — tag", '"tools"'),
                ("Change 2 — operation", '"remove"'),
                ("Change 2 — field", '"/task"'),
                ("Change 3 — operation", '"replace"'),
                ("Change 3 — field", '"/tags"'),
                ("Change 3 — tag", "[]"),
                ("Change 4 — operation", '"add"'),
                ("Change 4 — field", '"/billable"'),
                ("Change 4 — value", "true"),
            ),
            id="many-entries",
        ),
        pytest.param(
            _RECORD,
            {
                "changes": [
                    {"field": "stage", "label": "Stage", "now": None, "new": "won"},
                    {"field": "areas", "label": "Areas", "now": ["north"], "new": []},
                ],
                "record_id": "42",
                "record_name": "Example garden",
            },
            (
                ("Record", '"Example garden"'),
                ("Record id", '"42"'),
                ("Field 1", '"Stage"'),
                ("Field 1, as the receiver names it", '"stage"'),
                ("Now 1", "null"),
                ("Change to 1", '"won"'),
                ("Field 2", '"Areas"'),
                ("Field 2, as the receiver names it", '"areas"'),
                ("Now 2, one of several", '"north"'),
                ("Change to 2, one of several", "[]"),
            ),
            id="record",
        ),
        pytest.param(
            _EVENT,
            {
                "change": {
                    "action": "change",
                    "before": {
                        "title": "Planting",
                        "location": None,
                        "time": {"start": "2026-01-15T10:00:00+01:00"},
                        "reminders": [],
                    },
                    "after": {
                        "title": "Planting day",
                        "time": {"start": "2026-01-16T10:00:00+01:00"},
                        "reminders": [
                            {"minutes": 10, "method": "popup"},
                            {"minutes": 60, "method": "email"},
                        ],
                    },
                    "clear": [],
                },
                "audience": {"notification": "none", "links": []},
            },
            (
                ("Action", '"change"'),
                ("Current title", '"Planting"'),
                ("Current location", "null"),
                ("Current start", '"2026-01-15T10:00:00+01:00"'),
                ("Current reminder", "[]"),
                ("New title", '"Planting day"'),
                ("New start", '"2026-01-16T10:00:00+01:00"'),
                ("New reminder 1 by", '"popup"'),
                ("New reminder 1 minutes before", "10"),
                ("New reminder 2 by", '"email"'),
                ("New reminder 2 minutes before", "60"),
                ("Clear field", "[]"),
                ("Link", "[]"),
                ("Guest update", '"none"'),
            ),
            id="event",
        ),
    ],
)
def test_realistic_requests_show_every_argument(
    fields: list[list[str]], data: object, expected: tuple[tuple[str, str], ...]
) -> None:
    card = _render(data, cards={"change": _WORDS | {"fields": fields}})
    assert isinstance(card, Card)
    assert card.lines == (*_lines(*expected), _REQUESTER)


def test_a_private_row_shows_a_private_card_for_its_real_channel() -> None:
    server = _server(cards={"change": _WORDS | {"private": True}})
    row = WriteProofRow.model_validate(proof_values(uuid4(), uuid4(), uuid4()))
    evidence = row.evidence.model_copy(
        update={
            "attachment": row.evidence.attachment.model_copy(
                update={"registration_digest": registration_digest(server)}
            )
        }
    )
    in_room = row.model_copy(update={"evidence": evidence})
    assert render_stored_approval(in_room, server=server, facts=_FACTS) == _NO_CARD
    source = evidence.source.model_copy(update={"thread_id": "dm:chat", "parent_channel_id": "777"})
    private = row.model_copy(update={"evidence": evidence.model_copy(update={"source": source})})
    shown = render_stored_approval(private, server=server, facts=_FACTS)
    assert isinstance(shown, PrivateApproval) and shown.channel_id == "777"
