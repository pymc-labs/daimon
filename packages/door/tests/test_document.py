"""The version-2 audience document (CONTRACT section 3), read and written by the one model both
sides use. The oracle is the contract's own wording: generated documents are drawn as wire JSON
beside the typed value they mean (`support.documents`), and every change the contract forbids is
made to them by rule (a key removed or added, a value of another JSON type), never by asking the
package what it would accept."""

from __future__ import annotations

import hashlib
import sys
import unicodedata
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType
from typing import Any

import daimon_door
import pytest
from daimon_door import (
    CardWrite,
    Document,
    History,
    LiveCaller,
    Off,
    Person,
    Placed,
    Read,
    Refused,
    Space,
    Unplaced,
    Unreadable,
    document_text,
    read_document,
)
from hypothesis import given, settings
from hypothesis import strategies as st

from . import write_email_table
from .support import (
    DIGESTS,
    EMAILS,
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
NULL_PAIR = {"account": ACCOUNT, "email": None, "email_how": None}
ABSENT = object()
"""A key left out."""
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


@pytest.mark.parametrize("version", [1, 3, 2.0, "2", True, None, [2]], ids=lambda v: f"v={v!r}")
def test_a_version_other_than_the_integer_2_is_refused_as_unknown(version: object) -> None:
    assert refusal(text_of({**_valid(), "v": version})) == "unknown_version"


def test_a_document_without_a_version_or_not_an_object_is_refused() -> None:
    no_version = _valid()
    del no_version["v"]
    assert refusal(text_of(no_version)) == "unknown_version", "no v is not version 2"
    for text in ("[2]", "2", "null", "not json", ""):
        assert refusal(text) == "document_unreadable", text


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
            "spaces": [{"name": "alpha", "settings": {"folders": ["a"]}}],
            "history": {"rooms": ["chat:w:room-1"], "closed_threads": [], "open_threads": []},
            "all_readers_internal": False,
            "reader_emails": None,
        },
    }


def _placed(**change: Any) -> dict[str, Any]:
    return _valid(**{**_valid()["place"], **change})


def _person(**change: Any) -> dict[str, Any]:
    """A valid document whose caller's person has `change` (`ABSENT` leaves a key out)."""
    person = {key: value for key, value in {**NULL_PAIR, **change}.items() if value is not ABSENT}
    return {**_valid(), "caller": {"kind": "live", "person": person}}


def _history(**change: Any) -> dict[str, Any]:
    history = {"rooms": ["chat:w:room-1"], "closed_threads": [], "open_threads": [], **change}
    return _placed(history=history)


IMPOSSIBLE: dict[str, dict[str, Any]] = {
    "private-with-a-room": _placed(kind="private"),
    "private-with-a-thread": _placed(kind="private", room=None, thread="t-1"),
    "space-without-a-room": _placed(room=None),
    "outside-without-a-room": _placed(kind="outside", room=None, spaces=[]),
    "thread-is-its-room": _placed(thread="room-1"),
    "outside-with-a-space": _placed(kind="outside"),
    "a-space-twice": _placed(spaces=[{"name": "a", "settings": {}}, {"name": "a", "settings": {}}]),
    "space-named-star": _placed(spaces=[{"name": "*", "settings": {}}]),
    "space-named-empty": _placed(spaces=[{"name": "", "settings": {}}]),
    "space-name-with-a-space": _placed(spaces=[{"name": "two words", "settings": {}}]),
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
        "space", "room-1", None, history=rooms
    ), "a space place with no attached Space keeps its room and history"
    settings = {"anything": {"the": ["server", 1, None]}, "v": 9}
    read = read_document(text_of(_placed(spaces=[{"name": "alpha", "settings": settings}])))
    assert isinstance(read.place, Placed) and read.place.spaces == (Space("alpha", settings),)
    given: dict[str, Any] = {"folders": ["f1"], "inner": MappingProxyType({"k": [1]})}
    space = Space("alpha", MappingProxyType(given))
    assert type(space.settings) is dict and type(space.settings["inner"]) is dict, "plain JSON"
    given["folders"].append("f2")
    given["added"] = True
    assert space.settings == {"folders": ["f1"], "inner": {"k": [1]}}, "a copy of its own"
    longest = 10 ** (LIMIT - 1) if LIMIT else 10**5000
    assert Space("alpha", {"n": longest}).settings == {"n": longest}, "the most digits it reads"


def test_each_kind_of_document_is_read_whole() -> None:
    """A hand-written reading of each kind, as a second check beside the generated ones."""
    card = {"kind": "card_write", "id": "p-1", "op": DIGEST}
    thread = _placed(
        thread="t-1",
        history={
            "rooms": ["chat:w:room-1"],
            "closed_threads": ["chat:w:t-9"],
            "open_threads": ["chat:w:t-1"],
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
                (Space("alpha", {"folders": ["a"]}),),
                History(("chat:w:room-1",), ("chat:w:t-9",), ("chat:w:t-1",)),
            ),
        ),
    ]
    for wire, operation, place in cases:
        assert read_document(text_of(wire)) == Document(NAME, person, operation, place), wire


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
    assert read.caller.person == Person(ACCOUNT, email, how), "read as the person it means"
    assert document_text(read) == text, "written back as its exact string"
    assert Person(ACCOUNT) == Person(ACCOUNT, None, None), "built without an email, it has neither"


def _place_without(key: str, value: object, place: dict[str, Any]) -> dict[str, Any]:
    """`place` with `key` set to `value`, or left out when it is `ABSENT`."""
    changed = {k: v for k, v in place.items() if k != key}
    return changed if value is ABSENT else {**changed, key: value}


def _built(place: dict[str, Any]) -> str:
    """Whether a `Placed` made from the wire place `place` builds ("read") or not ("refused")."""
    emails = place["reader_emails"]
    history = place["history"]
    try:
        Placed(
            place["kind"],
            place["room"],
            place["thread"],
            tuple(Space(space["name"], space["settings"]) for space in place["spaces"]),
            History(*(tuple(history[k]) for k in ("rooms", "closed_threads", "open_threads"))),
            place["all_readers_internal"],
            tuple(emails) if isinstance(emails, list) else emails,
        )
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
    "private": {**ROOM, "kind": "private", "room": None, "spaces": []},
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


EMAIL_TABLE = Path(daimon_door.__file__).parent / "_email_table.py"
EMAIL_TABLE_SHA256 = "65433ff7004e69155e5b8db3b57fd6ff106afa515eaff418c024e3465aae7381"
"""The SHA-256 of the table `write_email_table.py` writes, so an edit by hand fails here."""
ON_UNICODE_16 = pytest.mark.skipif(
    unicodedata.unidata_version != write_email_table.UNICODE_VERSION,
    reason="needs a Python whose Unicode database is 16.0.0 (Python 3.14)",
)


def test_the_email_table_is_the_generated_one() -> None:
    """Section 3: the package's table of the code points an address may hold is exactly the
    generated one, on any Python."""
    text = EMAIL_TABLE.read_text(encoding="utf-8")
    assert hashlib.sha256(text.encode()).hexdigest() == EMAIL_TABLE_SHA256


@ON_UNICODE_16
def test_the_email_table_is_written_again_unchanged() -> None:
    """On Unicode 16.0.0, `write_email_table.py` writes the package's table again unchanged."""
    assert write_email_table.written() == EMAIL_TABLE.read_text(encoding="utf-8")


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


BUILT_WRONG: dict[str, Callable[[], object]] = {
    "person-not-a-uuid": lambda: Person("not-a-uuid"),
    "person-number": lambda: Person(7),
    "live-caller-from-text": lambda: LiveCaller(ACCOUNT),
    "card-without-id": lambda: CardWrite("", DIGEST),
    "card-digest-number": lambda: CardWrite("p", 7),
    "space-named-star": lambda: Space("*"),
    "space-name-number": lambda: Space(7),
    "settings-text": lambda: Space("alpha", "folders"),
    "settings-nan": lambda: Space("alpha", {"n": float("nan")}),
    "settings-infinity": lambda: Space("alpha", {"n": float("inf")}),
    "settings-number-key": lambda: Space("alpha", {1: "x"}),
    "settings-tuple": lambda: Space("alpha", {"pair": (1, 2)}),
    # More digits than this interpreter reads or writes a JSON integer with, when it has a
    # limit:
    **({"settings-long-integer": lambda: Space("alpha", {"n": 10**LIMIT})} if LIMIT else {}),
    # A string or key with no UTF-8 bytes (an unpaired surrogate):
    "settings-surrogate": lambda: Space("alpha", {"k": "\ud800"}),
    "settings-surrogate-key": lambda: Space("alpha", {"\udc00": 1}),
    "settings-nested-surrogate": lambda: Space("alpha", {"k": [{"k": "a\udfffb"}]}),
    "settings-not-json": lambda: Space("alpha", {"when": object()}),
    "history-closed-and-open": lambda: History(closed_threads=("a:b:c",), open_threads=("a:b:c",)),
    "history-rooms-list": lambda: History(rooms=["a:b:c"]),
    "history-key-two-parts": lambda: History(rooms=("a:b",)),
    "history-key-number": lambda: History(rooms=(7,)),
    "unreadable-retryable-number": lambda: Unreadable(1),
    "unreadable-retryable-text": lambda: Unreadable("yes"),
    "unplaced-unknown-evidence": lambda: Unplaced("later"),
    "private-with-a-room": lambda: Placed("private", "room-1", None),
    "outside-with-a-space": lambda: Placed("outside", "room-1", None, (Space("alpha"),)),
    "unknown-place-kind": lambda: Placed("team", "room-1", None),
    "room-number": lambda: Placed("space", 7, None),
    "spaces-list": lambda: Placed("space", "room-1", None, [Space("alpha")]),
    "space-as-text": lambda: Placed("space", "room-1", None, ("alpha",)),
    "history-as-mapping": lambda: Placed("space", "room-1", None, history={"rooms": []}),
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
            spaces = tuple(
                Space(draw(words), draw(SETTINGS)) for _ in range(draw(st.integers(0, 2)))
            )
            history = History(draw(keys), draw(keys), draw(keys))
            kind = draw(st.sampled_from(["private", "space", "outside"]) | ANY)
            readers = draw(
                st.lists(EMAILS, min_size=1, max_size=3).map(lambda found: tuple(sorted(found)))
                | st.lists(EMAILS | words, max_size=3).map(tuple)
                | ANY
            )
            made = Placed(
                kind,
                draw(st.none() | words),
                draw(st.none() | words),
                spaces,
                history,
                draw(st.booleans() | ANY),
                readers,
            )
        operation = Read() if draw(st.booleans()) else CardWrite(draw(words), draw(DIGESTS | ANY))
        email = draw(
            st.none() | EMAILS | words | st.sampled_from(["Ana@example.test", "a\u200b@b"])
        )
        how = draw(st.none() | st.just("imported") | ANY)
        person = Person(draw(UUIDS | ANY), email, how)
        document = Document(draw(words), LiveCaller(person), operation, made)
    except ValueError:
        return
    assert read_document(document_text(document)) == document, "read back as itself"
