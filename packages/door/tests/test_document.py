"""The version-2 audience document (CONTRACT section 3), read and written by the one model both
sides use. The oracle is the contract's own wording: generated documents are drawn as wire JSON
beside the typed value they mean (`support.documents`), and every change the contract forbids is
made to them by rule (a key removed or added, a value of another JSON type), never by asking the
package what it would accept."""

from __future__ import annotations

import json
from typing import Any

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
    document_text,
    read_document,
)
from hypothesis import given
from hypothesis import strategies as st

from .support import NAME, Drawn, add_a_key, documents, remove_a_key, retype_a_value, text_of

ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
DIGEST = "A" * 43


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
        "caller": {"kind": "live", "person": {"account": ACCOUNT}},
        "operation": {"kind": "read"},
        "place": place
        or {
            "outcome": "placed",
            "kind": "space",
            "room": "room-1",
            "thread": None,
            "spaces": [{"name": "alpha", "settings": {"folders": ["a"]}}],
            "history": {"rooms": ["chat:w:room-1"], "closed_threads": [], "open_threads": []},
        },
    }


def _placed(**change: Any) -> dict[str, Any]:
    return _valid(**{**_valid()["place"], **change})


def _history(**change: Any) -> dict[str, Any]:
    history = {"rooms": ["chat:w:room-1"], "closed_threads": [], "open_threads": [], **change}
    return _placed(history=history)


@pytest.mark.parametrize(
    "wire",
    [
        _placed(kind="private"),
        _placed(kind="private", room=None, thread="t-1"),
        _placed(room=None),
        _placed(kind="outside", room=None, spaces=[]),
        _placed(thread="room-1"),
        _placed(kind="outside"),
        _placed(spaces=[{"name": "a", "settings": {}}, {"name": "a", "settings": {}}]),
        _placed(spaces=[{"name": "*", "settings": {}}]),
        _placed(spaces=[{"name": "", "settings": {}}]),
        _placed(spaces=[{"name": "two words", "settings": {}}]),
        _placed(room="room 1"),
        _placed(room=""),
        _placed(thread="t\u200b1"),
        _history(rooms=["chat:w"]),
        _history(rooms=["chat:w:"]),
        _history(rooms=["chat:w:r:x"]),
        _history(rooms=["chat:w:r", "chat:w:r"]),
        _history(closed_threads=["chat:w:t"], open_threads=["chat:w:t"]),
        _placed(kind="team"),
        {**_valid(), "server": ""},
        {**_valid(), "caller": {"kind": "routine", "person": {"account": ACCOUNT}}},
        {**_valid(), "caller": {"kind": "live", "person": {"account": ACCOUNT.upper()}}},
        {**_valid(), "caller": {"kind": "live", "person": {"account": "{" + ACCOUNT + "}"}}},
        {**_valid(), "caller": {"kind": "live", "person": {"account": ACCOUNT.replace("-", "")}}},
        {**_valid(), "caller": {"kind": "live", "person": {"account": "chat:1"}}},
        {**_valid(), "operation": {"kind": "authorized_write", "id": "p", "op": DIGEST}},
        {**_valid(), "operation": {"kind": "card_write", "id": "", "op": DIGEST}},
        {**_valid(), "operation": {"kind": "card_write", "id": "p", "op": "A" * 42}},
        {**_valid(), "operation": {"kind": "card_write", "id": "p", "op": "A" * 42 + "="}},
        {**_valid(), "operation": {"kind": "read", "id": "p"}},
        _valid(outcome="off", spaces=[]),
        _valid(outcome="unplaced", evidence="later"),
        _valid(outcome="unreadable", retryable=0),
        _valid(outcome="closed"),
    ],
    ids=lambda wire: json.dumps(wire)[-120:],
)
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
    "make",
    [
        lambda: Person("not-a-uuid"),
        lambda: CardWrite("", DIGEST),
        lambda: Space("*"),
        lambda: History(closed_threads=("a:b:c",), open_threads=("a:b:c",)),
        lambda: Placed("private", "room-1", None),
        lambda: Placed("outside", "room-1", None, (Space("alpha"),)),
    ],
)
def test_daimon_cannot_build_a_document_the_receiver_would_refuse(make: Any) -> None:
    """The rules are kept when a record is made, so the signer and the reader share them."""
    with pytest.raises(ValueError):
        make()
