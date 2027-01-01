"""The version-2 audience document (CONTRACT section 3), read and written by the one model both
sides use. The oracle is the contract's own wording: generated documents are drawn as wire JSON
beside the typed value they mean (`support.documents`), and every change the contract forbids is
made to them by rule (a key removed or added, a value of another JSON type), never by asking the
package what it would accept."""

from __future__ import annotations

import hashlib
import itertools
import sys
import unicodedata
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any

import daimon_door
import pytest
from daimon_door import (
    AgentCaller,
    CardWrite,
    Document,
    FileGrantWrite,
    GateOff,
    History,
    LiveCaller,
    ObserverCaller,
    Off,
    Own,
    OwnerRead,
    Person,
    PersonalCaller,
    Placed,
    Read,
    Refused,
    Space,
    UnattendedCaller,
    Unplaced,
    Unreadable,
    document_text,
    read_document,
)
from hypothesis import given, settings
from hypothesis import strategies as st

from . import write_unicode_table
from .support import (
    DIGESTS,
    EMAILS,
    GITHUB_IDS,
    JSON,
    KEYS,
    NAME,
    WORDS,
    Drawn,
    add_a_key,
    documents,
    remove_a_key,
    retype_a_value,
    text_of,
)

ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
NULL_PAIR = {"account": ACCOUNT, "email": None, "email_how": None, "github_id": None}
ABSENT = object()
"""A key left out."""
ROOM_HISTORY = {
    "rooms": ["chat:w:room-1"],
    "closed_threads": [],
    "open_threads": [],
    "unlisted_threads": "closed",
}
DIGEST = "A" * 43
UUIDS = st.uuids().map(str)
LIMIT = sys.get_int_max_str_digits()
"""The most digits this interpreter reads and writes an integer with; 0 when the limit is off."""


def refusal(text: str) -> str:
    with pytest.raises(Refused) as refused:
        read_document(text)
    assert refused.value.stage == "document", refused.value.code
    return refused.value.code


@given(documents())
def test_a_valid_document_reads_as_the_value_it_means_and_is_written_as_its_exact_string(
    drawn: Drawn,
) -> None:
    """Oracle: the contract's table and its exact-string rule, built beside the draw."""
    wire, meant = drawn
    assert read_document(text_of(wire)) == meant, "read as the contract says it means"
    assert document_text(meant) == text_of(wire), "written as the one exact string"


@given(documents(), st.data())
def test_a_document_without_one_of_its_keys_is_refused(drawn: Drawn, data: st.DataObject) -> None:
    """Oracle: section 3, "every key is required"."""
    wire, _ = drawn
    code = remove_a_key(wire, data)
    assert refusal(text_of(wire)) == code


@given(documents(), st.data())
def test_a_document_with_a_key_it_does_not_define_is_refused(
    drawn: Drawn, data: st.DataObject
) -> None:
    """Oracle: section 3, "no other key is read": an unknown authority field is refused, at any
    level of the document's own shape."""
    wire, _ = drawn
    code = add_a_key(wire, data)
    assert refusal(text_of(wire)) == code


@given(documents(), st.data())
def test_a_value_of_another_json_type_is_refused(drawn: Drawn, data: st.DataObject) -> None:
    """Oracle: section 3's types, never coerced (`retype_a_value`)."""
    wire, _ = drawn
    code = retype_a_value(wire, data)
    assert refusal(text_of(wire)) == code


@pytest.mark.parametrize(
    "version", [1, 4, 2.0, 3.0, "2", True, None, [2]], ids=lambda v: f"v={v!r}"
)
def test_a_version_other_than_the_integers_2_and_3_is_refused_as_unknown(version: object) -> None:
    assert refusal(text_of({**_valid(), "v": version})) == "unknown_version"


def test_a_document_without_a_version_or_not_an_object_is_refused() -> None:
    no_version = _valid()
    del no_version["v"]
    assert refusal(text_of(no_version)) == "unknown_version", "no v is not version 2"
    for text in ("[2]", "2", "null", "not json", ""):
        assert refusal(text) == "document_unreadable", text


def test_a_private_routine_can_read_as_its_owner() -> None:
    wire = _valid()
    wire["caller"] = {"kind": "unattended", "entry": "routine", "person": dict(NULL_PAIR)}
    wire["operation"] = {"kind": "owner_read"}
    wire["place"] = {
        **wire["place"],
        "kind": "private",
        "room": None,
        "spaces": [],
        "private_coverage": "checked",
    }
    document = read_document(text_of(wire))
    assert document_text(document) == text_of(wire)


def _valid(**place: Any) -> dict[str, Any]:
    return {
        "v": 2,
        "server": NAME,
        "caller": {"kind": "live", "person": dict(NULL_PAIR)},
        "operation": {"kind": "read"},
        "place": place
        or {
            "outcome": "placed",
            "kind": "space",
            "room": "room-1",
            "thread": None,
            "policy_rev": 3,
            "spaces": [{"name": "alpha", "standing": "member", "settings": {"folders": ["a"]}}],
            "history": dict(ROOM_HISTORY),
            "all_readers_internal": False,
            "reader_emails": None,
            "own": None,
            "private_coverage": None,
        },
    }


def _placed(**change: Any) -> dict[str, Any]:
    return _valid(**{**_valid()["place"], **change})


def _person(**change: Any) -> dict[str, Any]:
    """A valid document whose caller's person has `change` (`ABSENT` leaves a key out)."""
    person = {key: value for key, value in {**NULL_PAIR, **change}.items() if value is not ABSENT}
    return {**_valid(), "caller": {"kind": "live", "person": person}}


def _history(**change: Any) -> dict[str, Any]:
    return _placed(history={**ROOM_HISTORY, **change})


def _space(name: str = "a", **change: Any) -> dict[str, Any]:
    return {"name": name, "standing": "member", "settings": {}, **change}


IMPOSSIBLE: dict[str, dict[str, Any]] = {
    "private-with-a-room": _placed(kind="private"),
    "private-with-a-thread": _placed(kind="private", room=None, thread="t-1"),
    "space-without-a-room": _placed(room=None),
    "outside-without-a-room": _placed(kind="outside", room=None, spaces=[]),
    "thread-is-its-room": _placed(thread="room-1"),
    "outside-with-a-space": _placed(kind="outside"),
    "a-space-twice": _placed(spaces=[_space(), _space()]),
    "space-named-star": _placed(spaces=[_space("*")]),
    "space-named-empty": _placed(spaces=[_space("")]),
    "space-name-with-a-space": _placed(spaces=[_space("two words")]),
    "room-with-a-space": _placed(room="room 1"),
    "room-empty": _placed(room=""),
    "thread-with-a-hidden-character": _placed(thread="t\u200b1"),
    "history-key-two-parts": _history(rooms=["chat:w"]),
    "history-key-empty-part": _history(rooms=["chat:w:"]),
    "history-key-four-parts": _history(rooms=["chat:w:r:x"]),
    "history-key-twice": _history(rooms=["chat:w:r", "chat:w:r"]),
    "thread-closed-and-open": _history(closed_threads=["chat:w:t"], open_threads=["chat:w:t"]),
    "unknown-place-kind": _placed(kind="team"),
    "server-empty": {**_valid(), "server": ""},
    "routine-caller": {**_valid(), "caller": {"kind": "routine", "person": NULL_PAIR}},
    "account-upper-case": _person(account=ACCOUNT.upper()),
    "account-in-braces": _person(account="{" + ACCOUNT + "}"),
    "account-without-dashes": _person(account=ACCOUNT.replace("-", "")),
    "account-not-a-uuid": _person(account="chat:1"),
    "unknown-operation": {
        **_valid(),
        "operation": {"kind": "authorized_write", "id": "p", "op": DIGEST},
    },
    "card-without-id": {**_valid(), "operation": {"kind": "card_write", "id": "", "op": DIGEST}},
    "card-digest-short": {
        **_valid(),
        "operation": {"kind": "card_write", "id": "p", "op": "A" * 42},
    },
    "card-digest-padded": {
        **_valid(),
        "operation": {"kind": "card_write", "id": "p", "op": "A" * 42 + "="},
    },
    "read-with-an-id": {**_valid(), "operation": {"kind": "read", "id": "p"}},
    "off-with-spaces": _valid(outcome="off", spaces=[]),
    "unplaced-unknown-evidence": _valid(outcome="unplaced", evidence="later"),
    "unreadable-retryable-number": _valid(outcome="unreadable", retryable=0),
    "unknown-outcome": _valid(outcome="closed"),
    "staff-fact-at-the-root": {**_valid(), "all_readers_internal": False},
    "reader-emails-at-the-root": {**_valid(), "reader_emails": None},
    "email-at-the-root": {**_valid(), "email": None, "email_how": None},
}
"""Section 3's impossible combinations and malformed identifiers, one document each."""


@pytest.mark.parametrize("wire", IMPOSSIBLE.values(), ids=IMPOSSIBLE.keys())
def test_an_impossible_or_malformed_document_is_refused(wire: dict[str, Any]) -> None:
    """Section 3's combinations and identifiers: a private place has no room or thread, a room
    place needs its room, a thread is not its room, outside opens no Space, a Space is named
    once and never `*`, identifiers are one printable word, history keys have three parts and
    no repeats, a thread is not both closed and open, the account is a canonical UUID, a card
    write has its id and a SHA-256 digest, and nothing beyond version 2's kinds."""
    assert refusal(text_of(wire)) == "document_unreadable"


def test_the_document_text_has_one_meaning() -> None:
    """Section 3: no repeated key, no NaN or Infinity, even inside settings, nor a number too
    large to be finite."""
    text = text_of(_valid())
    for changed in (
        text.replace('"v":2', '"v":2,"v":2'),
        text.replace('"folders":["a"]', '"folders":["a"],"folders":[]'),
        text.replace('["a"]', "[NaN]"),
        text.replace('["a"]', "[Infinity]"),
        text.replace('["a"]', "[1e400]"),
        text.replace('["a"]', "[-1e400]"),
        "[" * 5000 + "]" * 5000,
    ):
        assert refusal(changed) == "document_unreadable", changed[:60]


def test_a_space_place_may_open_no_space_and_settings_are_opaque() -> None:
    """Placement survives filtering: a room in a Space whose Spaces attach no server here is
    still `space`, with no Space. A settings block is the server's: any keys it holds are read."""
    rooms = History(rooms=("chat:w:room-1",))
    assert read_document(text_of(_placed(spaces=[]))).place == Placed(
        "space", "room-1", None, 3, history=rooms
    ), "a space place with no attached Space keeps its room and history"
    settings = {"anything": {"the": ["server", 1, None]}, "v": 9}
    read = read_document(text_of(_placed(spaces=[_space("alpha", settings=settings)])))
    assert isinstance(read.place, Placed)
    assert read.place.spaces == (Space("alpha", "member", settings),)
    given: dict[str, Any] = {"folders": ["f1"], "inner": MappingProxyType({"k": [1]})}
    space = Space("alpha", "member", MappingProxyType(given))
    assert type(space.settings) is dict and type(space.settings["inner"]) is dict, "plain JSON"
    given["folders"].append("f2")
    given["added"] = True
    assert space.settings == {"folders": ["f1"], "inner": {"k": [1]}}, "a copy of its own"
    longest = 10 ** (LIMIT - 1) if LIMIT else 10**5000
    assert Space("alpha", "guest", {"n": longest}).settings == {"n": longest}, "the most digits"


def test_each_kind_of_document_is_read_whole() -> None:
    """A hand-written reading of each kind, as a second check beside the generated ones."""
    card = {"kind": "card_write", "id": "p-1", "op": DIGEST}
    thread = _placed(
        thread="t-1",
        history={
            "rooms": ["chat:w:room-1"],
            "closed_threads": ["chat:w:t-9"],
            "open_threads": ["chat:w:t-1"],
            "unlisted_threads": "public_only",
        },
    )
    person = LiveCaller(Person(ACCOUNT))
    cases = [
        ({**_valid(outcome="off"), "operation": card}, CardWrite("p-1", DIGEST), Off()),
        (_valid(outcome="unplaced", evidence="missing"), Read(), Unplaced("missing")),
        (
            thread,
            Read(),
            Placed(
                "space",
                "room-1",
                "t-1",
                3,
                (Space("alpha", "member", {"folders": ["a"]}),),
                History(("chat:w:room-1",), ("chat:w:t-9",), ("chat:w:t-1",), "public_only"),
            ),
        ),
    ]
    for wire, operation, place in cases:
        assert read_document(text_of(wire)) == Document(NAME, person, operation, place), wire


def test_printing_a_document_shows_neither_the_address_nor_a_spaces_settings() -> None:
    person = Person(ACCOUNT, "reader@example.com", "imported")
    place = Placed("space", "room-1", None, 1, (Space("north", "member", {"folder": "f-1"}),))
    printed = repr(Document("tools", LiveCaller(person), Read(), place))
    assert ACCOUNT in printed and "north" in printed
    assert "reader@example.com" not in printed and "f-1" not in printed


@pytest.mark.parametrize(
    ("email", "how"),
    [(None, None), ("ana@example.test", "imported")],
    ids=["two-nulls", "imported"],
)
def test_person_email_is_an_imported_pair_or_two_nulls(email: Any, how: Any) -> None:
    """Section 3: the caller's email comes with its `imported` evidence, or both are null. Each
    form is read as the person it means and written back as the same exact string, both keys
    written even when null."""
    text = text_of(_person(email=email, email_how=how))
    read = read_document(text)
    assert read.caller == LiveCaller(Person(ACCOUNT, email, how)), "read as the person it means"
    assert document_text(read) == text, "written back as its exact string"
    assert Person(ACCOUNT) == Person(ACCOUNT, None, None), "built without an email, it has neither"


def _place_without(key: str, value: object, place: dict[str, Any]) -> dict[str, Any]:
    """`place` with `key` set to `value`, or left out when it is `ABSENT`."""
    changed = {k: v for k, v in place.items() if k != key}
    return changed if value is ABSENT else {**changed, key: value}


# The test's own reading of a wire document, field by field from section 3's grammar, to build
# the record Daimon would build for it: never the package's reader.


def _typed_history(wire: dict[str, Any]) -> History:
    keys = (tuple(wire[k]) for k in ("rooms", "closed_threads", "open_threads"))
    return History(*keys, wire["unlisted_threads"])


def _typed_spaces(wire: list[dict[str, Any]]) -> tuple[Space, ...]:
    return tuple(Space(space["name"], space["standing"], space["settings"]) for space in wire)


def _typed_place(wire: dict[str, Any]) -> Any:
    if wire["outcome"] != "placed":
        return {
            "off": lambda: Off(),
            "unreadable": lambda: Unreadable(wire["retryable"]),
            "unplaced": lambda: Unplaced(wire["evidence"]),
        }[wire["outcome"]]()
    emails, own = wire["reader_emails"], wire["own"]
    return Placed(
        wire["kind"],
        wire["room"],
        wire["thread"],
        wire["policy_rev"],
        _typed_spaces(wire["spaces"]),
        _typed_history(wire["history"]),
        wire["all_readers_internal"],
        tuple(emails) if isinstance(emails, list) else emails,
        None if own is None else Own(_typed_spaces(own["spaces"]), _typed_history(own["history"])),
        wire["private_coverage"],
    )


def _typed_person(wire: dict[str, Any] | None) -> Person | None:
    if wire is None:
        return None
    return Person(wire["account"], wire["email"], wire["email_how"], wire["github_id"])


def _typed(wire: dict[str, Any]) -> Document:
    caller, operation = wire["caller"], wire["operation"]
    typed_caller: Any = {
        "live": lambda: LiveCaller(_typed_person(caller["person"])),
        "personal": lambda: PersonalCaller(_typed_person(caller["person"])),
        "unattended": lambda: UnattendedCaller(caller["entry"], _typed_person(caller["person"])),
        "observer": lambda: ObserverCaller(caller["entry"], _typed_person(caller["person"])),
        "agent": lambda: AgentCaller(),
    }[caller["kind"]]()
    typed_operation: Any = {
        "read": lambda: Read(),
        "owner_read": lambda: OwnerRead(),
        "card_write": lambda: CardWrite(operation["id"], operation["op"]),
        "gate_off": lambda: GateOff(operation["by"], operation["op"]),
        "file_grant": lambda: FileGrantWrite(
            operation["id"], operation["op"], operation["file"], operation["until"]
        ),
    }[operation["kind"]]()
    return Document(wire["server"], typed_caller, typed_operation, _typed_place(wire["place"]))


def _built(place: dict[str, Any]) -> str:
    """Whether the record of a live person's read in the wire place `place` builds ("read") or
    not ("refused")."""
    try:
        _typed(_valid(**place))
    except ValueError:
        return "refused"
    return "read"


def _read(place: dict[str, Any]) -> str:
    """Whether a document in `place` is read ("read", and written back as itself) or refused."""
    return _reads(text_of(_valid(**place)))


def _reads(text: str) -> str:
    """Whether the document `text` is read ("read", and written back as itself) or refused."""
    try:
        read = read_document(text)
    except Refused as refused:
        assert (refused.stage, refused.code) == ("document", "document_unreadable"), text[:80]
        return "refused"
    assert document_text(read) == text, "written back as its exact string"
    return "read"


ROOM = _valid()["place"]
PLACES: dict[str, dict[str, Any]] = {
    "off": {"outcome": "off"},
    "unreadable": {"outcome": "unreadable", "retryable": True},
    "unplaced": {"outcome": "unplaced", "evidence": "established"},
    "private": {
        **ROOM,
        "kind": "private",
        "room": None,
        "spaces": [],
        "private_coverage": "checked",
    },
    "outside": {**ROOM, "kind": "outside", "spaces": []},
    "space-room-without-a-space": {**ROOM, "spaces": []},
    "space-room-with-a-space": ROOM,
}
INTERNAL: dict[str, tuple[str, str, str]] = {
    # The place: what a document there gets with `all_readers_internal` absent, false, true.
    "off": ("read", "refused", "refused"),
    "unreadable": ("read", "refused", "refused"),
    "unplaced": ("read", "refused", "refused"),
    "private": ("refused", "read", "refused"),
    "outside": ("refused", "read", "refused"),
    "space-room-without-a-space": ("refused", "read", "refused"),
    "space-room-with-a-space": ("refused", "read", "read"),
}


@pytest.mark.parametrize("place", PLACES)
def test_only_an_attached_space_room_can_assert_internal_readers(place: str) -> None:
    """Section 3: only a placed place carries `all_readers_internal`, and it may be true only
    in a `space` room with at least one Space (a Space list emptied by filtering keeps it
    false). Each place is read with the key left out, false and true; a `Placed` built with
    each value refuses exactly what reading refuses."""
    for value, expected in zip((ABSENT, False, True), INTERNAL[place], strict=True):
        wire = _place_without("all_readers_internal", value, PLACES[place])
        assert _read(wire) == expected, (place, value)
        if wire["outcome"] == "placed" and value is not ABSENT:
            assert _built(wire) == expected, ("built", place, value)


NOT_BOOLEANS = {"absent": ABSENT, "null": None, "0": 0, "1": 1, "1.0": 1.0, "text": "true"}


@pytest.mark.parametrize("value", NOT_BOOLEANS.values(), ids=NOT_BOOLEANS.keys())
def test_internal_readers_requires_a_boolean(value: object) -> None:
    """Section 3: `all_readers_internal` is true or false, never missing, null, a number or a
    string, in reading and in building."""
    wire = _place_without("all_readers_internal", value, ROOM)
    assert _read(wire) == "refused", "read"
    if value is not ABSENT:
        assert _built(wire) == "refused", "built"


ANA, BEN = "ana@example.test", "ben@example.test"
WIDE = ["\uff5a@example.test", "\U0001d44e@example.test"]
"""Two addresses sorted by Unicode code point (U+FF5A before U+1D44E); UTF-16 sorts them the
other way round."""
READER_EMAILS: dict[str, tuple[str, object, str]] = {
    # name: (the place, its `reader_emails`, what a document there gets)
    "null": ("space-room-with-a-space", None, "read"),
    "one": ("space-room-with-a-space", [ANA], "read"),
    "two": ("space-room-with-a-space", [ANA, BEN], "read"),
    "by-code-point": ("space-room-with-a-space", WIDE, "read"),
    "absent": ("space-room-with-a-space", ABSENT, "refused"),
    "empty": ("space-room-with-a-space", [], "refused"),
    "unsorted": ("space-room-with-a-space", [BEN, ANA], "refused"),
    "by-utf-16": ("space-room-with-a-space", WIDE[::-1], "refused"),
    "twice": ("space-room-with-a-space", [ANA, ANA], "refused"),
    "upper-case": ("space-room-with-a-space", ["Ana@example.test"], "refused"),
    "not-an-address": ("space-room-with-a-space", ["ana"], "refused"),
    "a-number": ("space-room-with-a-space", [7], "refused"),
    "a-null": ("space-room-with-a-space", [None], "refused"),
    "one-string": ("space-room-with-a-space", ANA, "refused"),
    "an-object": ("space-room-with-a-space", {}, "refused"),
    "in-private": ("private", [ANA], "refused"),
    "in-outside": ("outside", [ANA], "refused"),
    "in-a-room-without-a-space": ("space-room-without-a-space", [ANA], "refused"),
    "null-in-private": ("private", None, "read"),
    "null-when-off": ("off", None, "refused"),
    "null-when-unplaced": ("unplaced", None, "refused"),
    "null-when-unreadable": ("unreadable", None, "refused"),
}


@pytest.mark.parametrize(
    ("place", "emails", "expected"), READER_EMAILS.values(), ids=READER_EMAILS.keys()
)
def test_reader_emails_are_complete_or_unknown(place: str, emails: object, expected: str) -> None:
    """Section 3: `reader_emails` is null, or a nonempty list of addresses sorted by code point,
    each once, in a `space` room with at least one Space; only a placed place has the key.
    Null and a valid made-up list are read and written back exactly; a `Placed` built with each
    value refuses exactly what reading refuses."""
    wire = _place_without("reader_emails", emails, PLACES[place])
    assert _read(wire) == expected, "read"
    if wire["outcome"] == "placed" and emails is not ABSENT:
        assert _built(wire) == expected, "built"


ADDRESSES: dict[str, tuple[str, str]] = {
    # Section 3's table: an address, and what a document holding it gets on every receiver.
    "lowercase-non-ascii": ("\u00e9mile@example.test", "read"),
    "combining-accent": ("e\u0301mile@example.test", "read"),
    "capital-with-no-lowercase": ("\u2102@example.test", "read"),
    "local-part-of-64-code-points": ("\U0001d44e" * 64 + "@example.test", "read"),
    "domain-of-255-code-points": ("ana@" + "\u00e9" * 255, "read"),
    "a-letter-new-in-unicode-15-1": ("\U0002ebf0@example.test", "read"),
    "a-symbol-new-in-unicode-16": ("\U0001fae9@example.test", "read"),
    "upper-case-non-ascii": ("\u00c9mile@example.test", "refused"),
    "a-symbol-with-a-lowercase": ("\u24b6@example.test", "refused"),
    "a-no-break-space": ("ana\u00a0@example.test", "refused"),
    "a-private-use-character": ("ana\ue000@example.test", "refused"),
    "an-unassigned-character": ("ana\u0378@example.test", "refused"),
    "local-part-of-65-code-points": ("\u00e9" * 65 + "@example.test", "refused"),
    "domain-of-256-code-points": ("ana@" + "\u00e9" * 256, "refused"),
}


@pytest.mark.parametrize(("address", "expected"), ADDRESSES.values(), ids=ADDRESSES.keys())
def test_an_address_is_read_by_one_fixed_unicode_16_rule(address: str, expected: str) -> None:
    """Section 3: an address is read or refused by Unicode 16.0.0, whatever Unicode version this
    Python has, as the caller's email and as a reader's, when read and when built. Lengths count
    code points: 64 of U+1D44E are 128 UTF-16 units and 256 UTF-8 bytes."""
    assert _reads(text_of(_person(email=address, email_how="imported"))) == expected, "caller"
    try:
        Person(ACCOUNT, address, "imported")
        built = "read"
    except ValueError:
        built = "refused"
    assert built == expected, "the caller, built"
    reader = _place_without("reader_emails", [address], ROOM)
    assert _read(reader) == expected, "a reader"
    assert _built(reader) == expected, "a reader, built"


NAMED = dict(NULL_PAIR)
MATRIX_CALLERS: dict[str, dict[str, Any]] = {
    "live": {"kind": "live", "person": NAMED},
    "personal": {"kind": "personal", "person": NAMED},
    **{
        f"{kind}-{entry}{'-named' if named else ''}": {
            "kind": kind,
            "entry": entry,
            "person": NAMED if named else None,
        }
        for kind, entries in (
            ("unattended", ("routine", "turn", "run")),
            ("observer", ("turn", "handle", "run")),
        )
        for entry in entries
        for named in (False, True)
    },
    "agent": {"kind": "agent"},
}
MATRIX_OPERATIONS: dict[str, dict[str, Any]] = {
    "read": {"kind": "read"},
    "owner_read": {"kind": "owner_read"},
    "card": {"kind": "card_write", "id": "card-1", "op": DIGEST},
    **{by: {"kind": "gate_off", "by": by, "op": DIGEST} for by in ("operator", "rule", "admin")},
    "routine": {"kind": "gate_off", "by": "routine", "op": DIGEST},
    "file": {"kind": "file_grant", "id": "grant-1", "op": DIGEST, "file": "1AbC", "until": 9},
}
MATRIX_PLACES: dict[str, dict[str, Any]] = {
    "off": {"outcome": "off"},
    "unreadable": {"outcome": "unreadable", "retryable": False},
    "unplaced": {"outcome": "unplaced", "evidence": "established"},
    "private": {**_valid()["place"], "kind": "private", "room": None, "spaces": []},
    "space": _valid()["place"],
    "outside": {**_valid()["place"], "kind": "outside", "spaces": []},
}
EMPTY_OWN = {"spaces": [], "history": {**ROOM_HISTORY, "rooms": []}}


def contract_allows(caller: str, operation: str, place: str, own: bool, coverage: bool) -> bool:
    """Section 3, "The caller", in its words: a live person may have any proof but a routine's;
    a person's own client reads, placed only in their private place, or makes one approved change
    or an edit of an allowed file there; a live person edits an allowed file there too; an
    unattended run
    reads, or writes as a routine in a decided place; an observer only reads; an unverified
    agent only reads, never placed. A run names a person exactly on a read in their private
    place. Every private read says its coverage, and nothing else does; only a live person's
    read in a shared room carries their own scope."""
    kind = caller.split("-")[0]
    named = kind in ("live", "personal") or caller.endswith("-named")
    read = operation in ("read", "owner_read")
    placed = place in ("private", "space", "outside")
    private_read = read and place == "private"
    allowed = {
        "live": operation != "routine" and (operation != "file" or place == "private"),
        "personal": (read and place in ("off", "unreadable", "unplaced", "private"))
        or (operation in ("card", "file") and place == "private"),
        "unattended": (read or (operation == "routine" and placed)) and named == private_read,
        "observer": read
        and named == private_read
        and not (caller.startswith("observer-handle") and (named or place == "private")),
        "agent": read and not placed,
    }[kind]
    if operation == "owner_read":
        allowed = caller == "unattended-routine-named" and place == "private"
    if placed:
        allowed = allowed and coverage == private_read
        if own:
            allowed = allowed and kind == "live" and read and place != "private"
    return allowed


def test_who_may_be_authorized_for_what_and_where_is_the_contracts_matrix() -> None:
    """Exhaustive: every caller (each entry, with and without a person), every operation and
    every place, placed ones with and without an own scope and a coverage. Each document is read
    exactly when the contract allows it, and its record built exactly then."""
    wrong = []
    for (caller, caller_wire), (operation, operation_wire), (
        place,
        place_wire,
    ) in itertools.product(
        MATRIX_CALLERS.items(), MATRIX_OPERATIONS.items(), MATRIX_PLACES.items()
    ):
        placed = place_wire["outcome"] == "placed"
        for own, coverage in itertools.product((False, True), repeat=2) if placed else [(0, 0)]:
            wire = {**_valid(), "caller": caller_wire, "operation": operation_wire}
            wire["place"] = place_wire
            if placed:
                wire["place"] = {
                    **place_wire,
                    "own": EMPTY_OWN if own else None,
                    "private_coverage": "checked" if coverage else None,
                }
            expected = (
                "read" if contract_allows(caller, operation, place, own, coverage) else "refused"
            )
            try:
                _typed(wire)
                built = "read"
            except ValueError:
                built = "refused"
            if (_reads(text_of(wire)), built) != (expected, expected):
                wrong.append((caller, operation, place, own, coverage, expected))
    assert wrong == []


def test_a_room_observer_names_nobody_and_has_no_private_place() -> None:
    with pytest.raises(ValueError):
        ObserverCaller("handle", Person(ACCOUNT))
    wire = {**_valid(), "caller": {"kind": "observer", "entry": "handle", "person": None}}
    wire["place"] = MATRIX_PLACES["private"] | {"private_coverage": "checked"}
    assert refusal(text_of(wire)) == "document_unreadable"


DERIVED: dict[str, tuple[Any, str, bool]] = {
    "live": (LiveCaller(Person(ACCOUNT)), "turn", True),
    "personal": (PersonalCaller(Person(ACCOUNT)), "handle", False),
    **{f"unattended-{e}": (UnattendedCaller(e), e, False) for e in ("routine", "turn", "run")},
    **{f"observer-{e}": (ObserverCaller(e), e, False) for e in ("turn", "handle", "run")},
    "agent": (AgentCaller(), "unknown", False),
}


@pytest.mark.parametrize(("caller", "entry", "attended"), DERIVED.values(), ids=DERIVED.keys())
def test_each_caller_says_how_it_came_in_and_whether_a_person_is_there(
    caller: Any, entry: str, attended: bool
) -> None:
    """Section 3: `entry` and `attended` are never sent; each caller derives them."""
    assert (caller.entry, caller.attended) == (entry, attended)


GITHUB: dict[str, tuple[object, str]] = {
    # `person.github_id`, and what a document holding it gets; `ABSENT` leaves the key out.
    "null": (None, "read"),
    "one": ("1", "read"),
    "a-number": ("456", "read"),
    "the-largest": ("9223372036854775807", "read"),
    "one-too-large": ("9223372036854775808", "refused"),
    "zero": ("0", "refused"),
    "leading-zero": ("0456", "refused"),
    "signed": ("+456", "refused"),
    "negative": ("-456", "refused"),
    "spaced": (" 456", "refused"),
    "trailing-newline": ("456\n", "refused"),
    "arabic-indic-digits": ("\u0664\u0665\u0666", "refused"),
    "fullwidth-digits": ("\uff14\uff15\uff16", "refused"),
    "exponent": ("4e2", "refused"),
    "empty": ("", "refused"),
    "a-json-number": (456, "refused"),
    "absent": (ABSENT, "refused"),
}


@pytest.mark.parametrize(("github_id", "expected"), GITHUB.values(), ids=GITHUB.keys())
def test_a_github_id_is_a_canonical_decimal_string_or_null(
    github_id: object, expected: str
) -> None:
    """Section 3: a reserved GitHub account number is the ASCII decimal string of an integer
    from 1 to 9223372036854775807, no sign, leading zero or whitespace, never a JSON number;
    read and built alike."""
    assert _reads(text_of(_person(github_id=github_id))) == expected, "read"
    if github_id is not ABSENT:
        assert _built_person(github_id) == expected, "built"


def _built_person(github_id: object) -> str:
    try:
        Person(ACCOUNT, github_id=github_id)  # pyright: ignore[reportArgumentType]
    except ValueError:
        return "refused"
    return "read"


STANDINGS: dict[str, tuple[object, str]] = {
    "member": ("member", "read"),
    "guest": ("guest", "read"),
    "owner": ("owner", "refused"),
    "capitalized": ("Member", "refused"),
    "null": (None, "refused"),
    "absent": (ABSENT, "refused"),
}
REVISIONS: dict[str, tuple[object, str]] = {
    "zero": (0, "read"),
    "seven": (7, "read"),
    "past-64-bits": (2**70, "read"),
    "negative": (-1, "refused"),
    "true": (True, "refused"),
    "a-float": (1.0, "refused"),
    "a-string": ("1", "refused"),
    "null": (None, "refused"),
    "absent": (ABSENT, "refused"),
}
UNLISTED: dict[str, tuple[object, str]] = {
    "closed": ("closed", "read"),
    "public-only": ("public_only", "read"),
    "open": ("open", "refused"),
    "capitalized": ("Closed", "refused"),
    "null": (None, "refused"),
    "absent": (ABSENT, "refused"),
}


def _without(mapping: dict[str, Any], key: str, value: object) -> dict[str, Any]:
    changed = {k: v for k, v in mapping.items() if k != key}
    return changed if value is ABSENT else {**changed, key: value}


@pytest.mark.parametrize(("standing", "expected"), STANDINGS.values(), ids=STANDINGS.keys())
def test_every_space_says_the_askers_standing(standing: object, expected: str) -> None:
    """Section 3: each Space, in the place and in the own scope, is `member` or `guest`."""
    space = _without(_space("alpha"), "standing", standing)
    for wire in (_placed(spaces=[space]), _placed(own={**EMPTY_OWN, "spaces": [space]})):
        assert _reads(text_of(wire)) == expected, wire["place"]["own"]
        if standing is not ABSENT:
            assert _built(wire["place"]) == expected, "built"


@pytest.mark.parametrize(("revision", "expected"), REVISIONS.values(), ids=REVISIONS.keys())
def test_a_placed_decision_carries_its_policy_revision(revision: object, expected: str) -> None:
    """Section 3: `policy_rev` is a whole number from 0, never a boolean, float or string."""
    place = _without(ROOM, "policy_rev", revision)
    assert _read(place) == expected, "read"
    if revision is not ABSENT:
        assert _built(place) == expected, "built"


@pytest.mark.parametrize(("unlisted", "expected"), UNLISTED.values(), ids=UNLISTED.keys())
def test_every_history_says_what_an_unlisted_thread_gets(unlisted: object, expected: str) -> None:
    """Section 3: `unlisted_threads` is `closed` or `public_only` in the place's history and in
    the own scope's; the old open fallback is gone."""
    history = _without(ROOM_HISTORY, "unlisted_threads", unlisted)
    for wire in (_placed(history=history), _placed(own={"spaces": [], "history": history})):
        assert _reads(text_of(wire)) == expected, wire["place"]["own"]
        if unlisted is not ABSENT:
            assert _built(wire["place"]) == expected, "built"


PRIVATE_READ = MATRIX_PLACES["private"]
NO_CHAT = {**ROOM_HISTORY, "rooms": []}
COVERAGE: dict[str, tuple[dict[str, Any], str]] = {
    "checked-with-chat": ({**PRIVATE_READ, "private_coverage": "checked"}, "read"),
    "checked-without-chat": (
        {**PRIVATE_READ, "private_coverage": "checked", "history": NO_CHAT},
        "read",
    ),
    **{
        reason: ({**PRIVATE_READ, "private_coverage": reason, "history": NO_CHAT}, "read")
        for reason in ("unsupported", "unlinked", "stale")
    },
    **{
        f"{reason}-with-{name}": (
            {**PRIVATE_READ, "private_coverage": reason, "history": {**NO_CHAT, **change}},
            "refused",
        )
        for reason in ("unsupported", "unlinked", "stale")
        for name, change in (
            ("a-room", {"rooms": ["chat:w:r"]}),
            ("a-closed-thread", {"closed_threads": ["chat:w:t"]}),
            ("an-open-thread", {"open_threads": ["chat:w:t"]}),
            ("public-only", {"unlisted_threads": "public_only"}),
        )
    },
    "unknown-reason": ({**PRIVATE_READ, "private_coverage": "later"}, "refused"),
    "none-on-a-private-read": ({**PRIVATE_READ, "private_coverage": None}, "refused"),
    "absent": (_without(PRIVATE_READ, "private_coverage", ABSENT), "refused"),
    "in-a-room": ({**ROOM, "private_coverage": "checked"}, "refused"),
}


@pytest.mark.parametrize(("place", "expected"), COVERAGE.values(), ids=COVERAGE.keys())
def test_a_private_read_says_whether_its_chat_could_be_checked(
    place: dict[str, Any], expected: str
) -> None:
    """Section 3, "Private coverage": a private read carries one of four values; the three that
    say the chat could not be checked carry no chat at all."""
    assert _read(place) == expected, "read"
    if "private_coverage" in place:
        assert _built(place) == expected, "built"


OWN_SHAPES: dict[str, tuple[object, str]] = {
    "empty": (EMPTY_OWN, "read"),
    "same-space-in-both-scopes": ({**EMPTY_OWN, "spaces": [_space("alpha")]}, "read"),
    "a-space-and-history": (
        {
            "spaces": [_space("beta", standing="guest", settings={"k": [1]})],
            "history": {**ROOM_HISTORY, "unlisted_threads": "public_only"},
        },
        "read",
    ),
    "a-space-twice": ({**EMPTY_OWN, "spaces": [_space(), _space()]}, "refused"),
    "the-workspace-space": ({**EMPTY_OWN, "spaces": [_space("*")]}, "refused"),
    "a-history-key-of-two-parts": (
        {**EMPTY_OWN, "history": {**ROOM_HISTORY, "rooms": ["chat:w"]}},
        "refused",
    ),
    "a-person": ({**EMPTY_OWN, "person": NULL_PAIR}, "refused"),
    "a-place": ({**EMPTY_OWN, "kind": "private"}, "refused"),
    "a-revision": ({**EMPTY_OWN, "policy_rev": 3}, "refused"),
    "readers": ({**EMPTY_OWN, "reader_emails": None}, "refused"),
    "a-nested-own": ({**EMPTY_OWN, "own": None}, "refused"),
    "no-history": ({"spaces": []}, "refused"),
    "a-list": ([], "refused"),
}


@pytest.mark.parametrize(("own", "expected"), OWN_SHAPES.values(), ids=OWN_SHAPES.keys())
def test_the_own_scope_holds_exactly_spaces_and_history(own: object, expected: str) -> None:
    """Section 3, "The comparison scope": exactly `spaces` and `history`, checked as the place's
    are; no person, place, readers, revision or further scope."""
    assert _read({**ROOM, "own": own}) == expected


UNICODE_TABLE = Path(daimon_door.__file__).parent / "_unicode_table.py"
UNICODE_TABLE_SHA256 = "b92680729590ef6907e1ecee03c3b4bd181602972a61485f5021cc1295786cb3"
"""The SHA-256 of the table `write_unicode_table.py` writes, so an edit by hand fails here."""
ON_UNICODE_16 = pytest.mark.skipif(
    unicodedata.unidata_version != write_unicode_table.UNICODE_VERSION,
    reason="needs a Python whose Unicode database is 16.0.0 (Python 3.14)",
)


def test_the_unicode_table_is_the_generated_one() -> None:
    """Section 3: the package's table of the code points an address and identifier may hold is
    exactly the
    generated one, on any Python."""
    text = UNICODE_TABLE.read_text(encoding="utf-8")
    assert hashlib.sha256(text.encode()).hexdigest() == UNICODE_TABLE_SHA256


@ON_UNICODE_16
def test_the_unicode_table_is_written_again_unchanged() -> None:
    """On Unicode 16.0.0, the generator writes the package's table again unchanged."""
    assert write_unicode_table.written() == UNICODE_TABLE.read_text(encoding="utf-8")


@pytest.mark.parametrize(
    "character,allowed",
    [
        ("\U0002ebf0", True),
        ("\U0001fae9", True),
        ("A", True),
        ("-", True),
        (" ", False),
        ("\u2028", False),
        ("\n", False),
        ("\ue000", False),
        ("\u0378", False),
    ],
)
@pytest.mark.parametrize(
    "field",
    [
        "server",
        "room",
        "thread",
        "space",
        "own-space",
        "rooms",
        "closed_threads",
        "open_threads",
        "own-rooms",
        "own-closed_threads",
        "own-open_threads",
        "card-id",
    ],
)
def test_identifiers_follow_frozen_unicode_in_construction_and_reading(
    field: str, character: str, allowed: bool
) -> None:
    wire = _valid()
    place = wire["place"]
    if field == "server":
        wire["server"] = character
    elif field == "room":
        place["room"] = character
    elif field == "thread":
        place["thread"] = character
    elif field == "space":
        place["spaces"][0]["name"] = character
    elif field == "card-id":
        wire["operation"] = {"kind": "card_write", "id": character, "op": DIGEST}
    elif field.startswith("own-"):
        place["own"] = {
            "spaces": [{"name": "own", "standing": "member", "settings": {}}],
            "history": {
                "rooms": [],
                "closed_threads": [],
                "open_threads": [],
                "unlisted_threads": "closed",
            },
        }
        if field == "own-space":
            place["own"]["spaces"][0]["name"] = character
        else:
            place["own"]["history"][field.removeprefix("own-")] = [f"chat:w:{character}"]
    else:
        place["history"][field] = [f"chat:w:{character}"]
    expected = "read" if allowed else "refused"
    assert _reads(text_of(wire)) == expected
    assert ("read" if _constructs(wire) else "refused") == expected


def _constructs(wire: dict[str, Any]) -> bool:
    try:
        built = _typed(wire)
    except ValueError:
        return False
    assert read_document(document_text(built)) == built
    return True


def test_history_colons_keep_exactly_three_nonempty_identifier_parts() -> None:
    assert _constructs({**_valid(), "server": ":"})
    for key in ("a:b", "a:b:c:d", "a::c", ":b:c", "a:b:"):
        wire = _valid()
        wire["place"]["history"]["rooms"] = [key]
        assert _reads(text_of(wire)) == "refused"
        assert not _constructs(wire)


def test_space_and_history_lists_keep_their_order_in_both_scopes() -> None:
    wire = _valid()
    place = wire["place"]
    places = [_space("zeta"), _space("alpha")]
    history = {
        "rooms": ["chat:w:z", "chat:w:a"],
        "closed_threads": ["chat:w:z2", "chat:w:a2"],
        "open_threads": ["chat:w:z3", "chat:w:a3"],
        "unlisted_threads": "closed",
    }
    place["spaces"] = places
    place["history"] = history
    place["own"] = {"spaces": places, "history": history}
    built = _typed(wire)
    assert read_document(text_of(wire)) == built
    assert document_text(built) == text_of(wire)
    assert [space.name for space in built.place.spaces] == ["zeta", "alpha"]
    assert built.place.history.rooms == ("chat:w:z", "chat:w:a")
    assert built.place.own is not None
    assert [space.name for space in built.place.own.spaces] == ["zeta", "alpha"]
    assert built.place.own.history.closed_threads == ("chat:w:z2", "chat:w:a2")


def _rule(address: str) -> str:
    """Section 3's words, on this Python's Unicode 16.0.0 database: one `@`, 1 to 64 code
    points before it and 1 to 255 after it, no general category in `Z` or `C`, and the whole
    address unchanged by lowercasing."""
    local, at, domain = address.partition("@")
    return (
        "read"
        if at
        and "@" not in domain
        and 1 <= len(local) <= 64
        and 1 <= len(domain) <= 255
        and all(unicodedata.category(c)[0] not in "ZC" for c in address)
        and address.lower() == address
        else "refused"
    )


def _person_built(address: str) -> str:
    try:
        Person(ACCOUNT, address, "imported")
    except ValueError:
        return "refused"
    return "read"


@ON_UNICODE_16
@pytest.mark.parametrize("plane", range(17))
def test_one_table_of_code_points_is_the_whole_address_rule(plane: int) -> None:
    """Section 3: lowercasing leaves an address unchanged exactly when it leaves each of its
    code points unchanged, so the package's one table decides the rule. Every code point of
    the plane is tried inside an address."""
    differ = [
        f"U+{code_point:04X}"
        for code_point in range(plane << 16, (plane + 1) << 16)
        if _person_built(address := f"a{chr(code_point)}@example.test") != _rule(address)
    ]
    assert differ == []


CASED = "\u03a3\u03c3\u03c2\u0130iI\u0307\u00c9\u00e9\u2102\u24b6@."
"""Code points whose lowercase depends on context or is longer than one, or that are cased."""


PARTS = st.text(st.sampled_from(CASED) | st.characters(), max_size=70)


@ON_UNICODE_16
@settings(max_examples=500)
@given(PARTS, PARTS)
def test_one_table_is_the_whole_address_rule_for_any_text(local: str, domain: str) -> None:
    """Section 3: the same for any text around an `@`, the final sigma, the dotted capital I and
    further `@` drawn often."""
    address = f"{local}@{domain}"
    assert _person_built(address) == _rule(address)


PERSON = LiveCaller(Person(ACCOUNT))
PRIVATE = Placed("private", None, None, 0, private_coverage="checked")


BUILT_WRONG: dict[str, Callable[[], object]] = {
    "person-not-a-uuid": lambda: Person("not-a-uuid"),
    "person-number": lambda: Person(7),
    "live-caller-from-text": lambda: LiveCaller(ACCOUNT),
    "card-without-id": lambda: CardWrite("", DIGEST),
    "card-digest-number": lambda: CardWrite("p", 7),
    "space-named-star": lambda: Space("*", "member"),
    "space-name-number": lambda: Space(7, "member"),
    "settings-text": lambda: Space("alpha", "member", "folders"),
    "settings-nan": lambda: Space("alpha", "member", {"n": float("nan")}),
    "settings-infinity": lambda: Space("alpha", "member", {"n": float("inf")}),
    "settings-number-key": lambda: Space("alpha", "member", {1: "x"}),
    "settings-tuple": lambda: Space("alpha", "member", {"pair": (1, 2)}),
    # More digits than this interpreter reads or writes a JSON integer with, when it has a
    # limit:
    **(
        {"settings-long-integer": lambda: Space("alpha", "member", {"n": 10**LIMIT})}
        if LIMIT
        else {}
    ),
    # A string or key with no UTF-8 bytes (an unpaired surrogate):
    "settings-surrogate": lambda: Space("alpha", "member", {"k": "\ud800"}),
    "settings-surrogate-key": lambda: Space("alpha", "member", {"\udc00": 1}),
    "settings-nested-surrogate": lambda: Space("alpha", "member", {"k": [{"k": "a\udfffb"}]}),
    "settings-not-json": lambda: Space("alpha", "member", {"when": object()}),
    "history-closed-and-open": lambda: History(closed_threads=("a:b:c",), open_threads=("a:b:c",)),
    "history-rooms-list": lambda: History(rooms=["a:b:c"]),
    "history-key-two-parts": lambda: History(rooms=("a:b",)),
    "history-key-number": lambda: History(rooms=(7,)),
    "unreadable-retryable-number": lambda: Unreadable(1),
    "unreadable-retryable-text": lambda: Unreadable("yes"),
    "unplaced-unknown-evidence": lambda: Unplaced("later"),
    "private-with-a-room": lambda: Placed("private", "room-1", None, 0),
    "outside-with-a-space": lambda: Placed(
        "outside", "room-1", None, 0, (Space("alpha", "member"),)
    ),
    "unknown-place-kind": lambda: Placed("team", "room-1", None, 0),
    "room-number": lambda: Placed("space", 7, None, 0),
    "spaces-list": lambda: Placed("space", "room-1", None, 0, [Space("alpha", "member")]),
    "space-as-text": lambda: Placed("space", "room-1", None, 0, ("alpha",)),
    "history-as-mapping": lambda: Placed("space", "room-1", None, 0, history={"rooms": []}),
    "space-without-standing": lambda: Space("alpha", None),
    "space-standing-owner": lambda: Space("alpha", "owner"),
    "github-id-number": lambda: Person(ACCOUNT, github_id=456),
    "github-id-leading-zero": lambda: Person(ACCOUNT, github_id="0456"),
    "github-id-too-large": lambda: Person(ACCOUNT, github_id=str(2**63)),
    "history-unlisted-open": lambda: History(unlisted_threads="open"),
    "policy-rev-negative": lambda: Placed("space", "room-1", None, -1),
    "policy-rev-true": lambda: Placed("space", "room-1", None, True),
    "policy-rev-text": lambda: Placed("space", "room-1", None, "1"),
    **(
        {"policy-rev-long-integer": lambda: Placed("space", "room-1", None, 10**LIMIT)}
        if LIMIT
        else {}
    ),
    "own-as-mapping": lambda: Placed("space", "room-1", None, 0, own={"spaces": []}),
    "own-spaces-list": lambda: Own([Space("alpha", "member")]),
    "own-space-twice": lambda: Own((Space("a", "member"), Space("a", "guest"))),
    "own-in-private": lambda: Placed("private", None, None, 0, own=Own()),
    "coverage-in-a-room": lambda: Placed("space", "room-1", None, 0, private_coverage="checked"),
    "coverage-unknown": lambda: Placed("private", None, None, 0, private_coverage="later"),
    "unlinked-with-chat": lambda: Placed(
        "private", None, None, 0, history=History(("a:b:c",)), private_coverage="unlinked"
    ),
    "gate-off-by-nobody": lambda: GateOff("nobody", DIGEST),
    "gate-off-digest-short": lambda: GateOff("rule", "A" * 42),
    "unattended-entry-handle": lambda: UnattendedCaller("handle"),
    "observer-entry-routine": lambda: ObserverCaller("routine"),
    "unattended-person-as-text": lambda: UnattendedCaller("routine", ACCOUNT),
    "personal-without-person": lambda: PersonalCaller(None),
    "live-by-routine": lambda: Document(NAME, PERSON, GateOff("routine", DIGEST), Off()),
    "agent-placed": lambda: Document(NAME, AgentCaller(), Read(), PRIVATE),
    "server-empty": lambda: Document("", PERSON, Read(), Off()),
    "caller-as-text": lambda: Document(NAME, ACCOUNT, Read(), Off()),
    "operation-as-text": lambda: Document(NAME, PERSON, "read", Off()),
    "place-as-text": lambda: Document(NAME, PERSON, Read(), "off"),
}
"""Values Daimon cannot build: each record refuses what the reader refuses."""


@pytest.mark.parametrize("make", BUILT_WRONG.values(), ids=BUILT_WRONG.keys())
def test_daimon_cannot_build_a_document_the_receiver_would_refuse(make: Any) -> None:
    """The rules are kept when a record is made, by the same checks the reader uses, so the
    signer and the reader share them: a value of the wrong type, a settings block that is not a
    JSON object of finite values, and every malformed or impossible field."""
    with pytest.raises(ValueError):
        make()


ANY = st.none() | st.booleans() | st.integers() | st.floats() | st.text(max_size=4)
"""Any value at all for a field, right or wrong."""
TEXT = st.text(st.characters(exclude_categories=()) | st.characters(categories=["Cs"]), max_size=3)
"""Any text, unpaired surrogates included."""
EDGE = st.sampled_from([10 ** (LIMIT - 1), 10**LIMIT] if LIMIT else [10**5000])
"""Integers at the interpreter's digit limit and one digit past it."""
SETTINGS = (
    st.dictionaries(st.text(max_size=4), JSON, max_size=3)
    | st.dictionaries(TEXT, TEXT | EDGE, max_size=2)
    | ANY
    | st.dictionaries(st.integers() | st.text(max_size=2), ANY | st.tuples(ANY), max_size=2)
)


@given(st.data())
def test_every_document_daimon_can_build_is_read_back_as_itself(data: st.DataObject) -> None:
    """A record that builds is one the receiver reads as exactly that record: drawn from
    right and wrong values alike, each either refuses to be built or survives writing and
    reading unchanged."""
    words = WORDS | st.sampled_from(["*", "", "a b", "a:b:c"]) | ANY
    keys = st.lists(KEYS | words, max_size=3).map(tuple)
    draw = data.draw

    def history() -> History:
        unlisted = draw(st.sampled_from(["closed", "public_only"]) | ANY)
        return (
            draw(st.just(History()) | st.just(History(("a:b:c",))))
            if draw(st.booleans())
            else History(draw(keys), draw(keys), draw(keys), unlisted)
        )

    def spaces() -> tuple[Space, ...]:
        standing = st.sampled_from(["member", "guest"]) | ANY
        return tuple(
            Space(draw(words), draw(standing), draw(SETTINGS))
            for _ in range(draw(st.integers(0, 2)))
        )

    try:
        place = draw(st.sampled_from(["off", "unreadable", "unplaced", "placed"]))
        made: Any
        if place == "off":
            made = Off()
        elif place == "unreadable":
            made = Unreadable(draw(ANY))
        elif place == "unplaced":
            made = Unplaced(draw(st.sampled_from(["established", "missing"]) | ANY))
        else:
            kind = draw(st.sampled_from(["private", "space", "outside"]) | ANY)
            readers = draw(
                st.lists(EMAILS, min_size=1, max_size=3).map(lambda found: tuple(sorted(found)))
                | st.lists(EMAILS | words, max_size=3).map(tuple)
                | ANY
            )
            own = Own(spaces(), history()) if draw(st.booleans()) else None
            coverage = st.sampled_from(["checked", "unsupported", "unlinked", "stale"])
            made = Placed(
                kind,
                draw(st.none() | words),
                draw(st.none() | words),
                draw(st.integers(0, 2**70) | ANY),
                spaces(),
                history(),
                draw(st.booleans() | ANY),
                readers,
                own,
                draw(st.none() | coverage | ANY),
            )
        op = draw(DIGESTS | ANY)
        operation = draw(
            st.sampled_from([Read(), OwnerRead(), CardWrite(draw(words), op)])
            | st.builds(
                GateOff,
                st.sampled_from(["operator", "rule", "admin", "routine"]) | ANY,
                st.just(op),
            )
        )
        email = draw(
            st.none() | EMAILS | words | st.sampled_from(["Ana@example.test", "a\u200b@b"])
        )
        how = draw(st.none() | st.just("imported") | ANY)
        github = draw(st.none() | GITHUB_IDS | st.sampled_from(["0", "01", " 1"]) | ANY)
        person = Person(draw(UUIDS | ANY), email, how, github)
        entry = draw(st.sampled_from(["routine", "turn", "run", "handle"]) | ANY)
        someone = draw(st.none() | st.just(person))
        caller = draw(
            st.sampled_from(
                [
                    LiveCaller(person),
                    PersonalCaller(person),
                    AgentCaller(),
                ]
            )
            | st.builds(UnattendedCaller, st.just(entry), st.just(someone))
            | st.builds(ObserverCaller, st.just(entry), st.just(someone))
        )
        document = Document(draw(words), caller, operation, made)
    except ValueError:
        return
    assert read_document(document_text(document)) == document, "read back as itself"
