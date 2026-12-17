"""What the package's tests share: where the contract and its examples are (by path, in the
Daimon repository, so the tests need nothing installed but the package and the test tools), and
generated version-2 documents, each drawn as the wire JSON together with the typed value the
contract says it means. The two are built side by side from the same draws, never one from the
other by the package, so a reader or writer that maps a field wrongly disagrees with them."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from daimon_door import (
    CardWrite,
    Document,
    History,
    LiveCaller,
    Off,
    Person,
    Place,
    Placed,
    Read,
    Space,
    Unplaced,
    Unreadable,
)
from hypothesis import strategies as st

FOLDER = Path(__file__).parents[2] / "testing" / "daimon" / "testing" / "door_fixtures"
"""The contract (`CONTRACT.md`) and its examples."""

NAME = "acme-records"
"""The made-up server the tests and the examples are for."""

JSON = st.recursive(
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(max_size=8),
    lambda inner: (
        st.lists(inner, max_size=4) | st.dictionaries(st.text(max_size=8), inner, max_size=5)
    ),
    max_leaves=20,
)
WORDS = st.text(st.characters(categories=("L", "N")), min_size=1, max_size=6)
"""Identifiers: one word of letters and digits, never `*` and never a colon."""
KEYS = st.builds(lambda *parts: ":".join(parts), WORDS, WORDS, WORDS)
"""History keys, `<platform>:<workspace>:<id>`."""
LOWERCASE = st.text(
    st.characters(categories=("Ll", "Nd"), include_characters="._+-"), min_size=1, max_size=8
).filter(lambda text: text == text.lower())
EMAILS = st.builds(lambda local, domain: f"{local}@{domain}", LOWERCASE, LOWERCASE)
"""Email addresses the contract reads: lowercase letters, digits and `._+-`, one `@`."""
DIGESTS = st.text(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_", min_size=43, max_size=43
)


def text_of(wire: dict[str, Any]) -> str:
    """A document's exact string as the contract states it (section 3): keys sorted, `,` and `:`
    with no spaces, UTF-8 as it is."""
    return json.dumps(wire, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


Drawn = tuple[dict[str, Any], Any]
"""A part of a document: its wire JSON and the typed value it means."""


@st.composite
def _history(draw: st.DrawFn) -> Drawn:
    rooms = draw(st.lists(KEYS, unique=True, max_size=3))
    threads = draw(st.lists(KEYS, unique=True, max_size=4))
    split = draw(st.integers(0, len(threads)))
    closed, opened = threads[:split], threads[split:]
    wire = {"rooms": rooms, "closed_threads": closed, "open_threads": opened}
    return wire, History(tuple(rooms), tuple(closed), tuple(opened))


@st.composite
def _placed(draw: st.DrawFn) -> Drawn:
    kind = draw(st.sampled_from(["private", "space", "outside"]))
    room = None if kind == "private" else draw(WORDS)
    thread = None if room is None else draw(st.none() | WORDS.filter(lambda t: t != room))
    names = [] if kind == "outside" else draw(st.lists(WORDS, unique=True, max_size=3))
    settings = [draw(st.dictionaries(WORDS, JSON, max_size=3)) for _ in names]
    history_wire, history = draw(_history())
    # Only a room of a Space that attaches the server may say every reader is staff, or list
    # every reader's email (sorted, each once).
    attached = kind == "space" and bool(names)
    internal = draw(st.booleans()) if attached else False
    readers = st.lists(EMAILS, min_size=1, max_size=3, unique=True).map(sorted)
    emails = draw(st.none() | readers) if attached else None
    wire = {
        "outcome": "placed",
        "kind": kind,
        "room": room,
        "thread": thread,
        "spaces": [{"name": n, "settings": s} for n, s in zip(names, settings, strict=True)],
        "history": history_wire,
        "all_readers_internal": internal,
        "reader_emails": emails,
    }
    spaces = tuple(Space(n, s) for n, s in zip(names, settings, strict=True))
    typed = None if emails is None else tuple(emails)
    return wire, Placed(kind, room, thread, spaces, history, internal, typed)


@st.composite
def _place(draw: st.DrawFn) -> Drawn:
    outcome = draw(st.sampled_from(["off", "unreadable", "unplaced", "placed"]))
    place: Place
    if outcome == "off":
        return {"outcome": "off"}, Off()
    if outcome == "unreadable":
        retryable = draw(st.booleans())
        return {"outcome": "unreadable", "retryable": retryable}, Unreadable(retryable)
    if outcome == "unplaced":
        evidence = draw(st.sampled_from(["established", "missing"]))
        place = Unplaced(evidence)
        return {"outcome": "unplaced", "evidence": evidence}, place
    return draw(_placed())


@st.composite
def _operation(draw: st.DrawFn) -> Drawn:
    if draw(st.booleans()):
        return {"kind": "read"}, Read()
    card, op = draw(WORDS), draw(DIGESTS)
    return {"kind": "card_write", "id": card, "op": op}, CardWrite(card, op)


@st.composite
def documents(draw: st.DrawFn, *, server: str = NAME, readable: bool = False) -> Drawn:
    """A valid version-2 document for `server` (with a readable place when `readable`): its wire
    JSON and the `Document` it means."""
    account = str(draw(st.uuids()))
    email = draw(st.none() | EMAILS)  # an email comes with its evidence, or neither does
    how = None if email is None else "imported"
    operation_wire, operation = draw(_operation())
    place_wire, place = draw(
        _place().filter(lambda p: not readable or not isinstance(p[1], Unreadable))
    )
    wire = {
        "v": 2,
        "server": server,
        "caller": {
            "kind": "live",
            "person": {"account": account, "email": email, "email_how": how},
        },
        "operation": operation_wire,
        "place": place_wire,
    }
    return wire, Document(server, LiveCaller(Person(account, email, how)), operation, place)


# ---- breaking a document by rule ------------------------------------------------------------
# Each change below is one the contract forbids, made to a valid document's wire JSON in place.
# Each returns the code the contract gives the result.


def _objects(value: Any, path: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    """The path of every object of the document's own shape: never inside a Space's settings,
    the one object whose keys are the server's."""
    found: list[tuple[Any, ...]] = []
    if isinstance(value, dict):
        found.append(path)
        for key, item in value.items():
            if key != "settings":
                found += _objects(item, (*path, key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found += _objects(item, (*path, index))
    return found


def _values(value: Any, path: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    """The path of every value of the document's own shape, a settings object itself included
    but nothing inside it."""
    found: list[tuple[Any, ...]] = [path] if path else []
    if isinstance(value, dict):
        for key, item in value.items():
            found += [(*path, key)] if key == "settings" else _values(item, (*path, key))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found += _values(item, (*path, index))
    return found


def _at(wire: Any, path: tuple[Any, ...]) -> Any:
    for part in path:
        wire = wire[part]
    return wire


def _code(path: tuple[Any, ...]) -> str:
    return "unknown_version" if path == ("v",) else "document_unreadable"


def remove_a_key(wire: dict[str, Any], data: st.DataObject) -> str:
    """Section 3: every key is required."""
    path = data.draw(st.sampled_from(_objects(wire)))
    target = _at(wire, path)
    key = data.draw(st.sampled_from(sorted(target)))
    del target[key]
    return _code((*path, key))


def add_a_key(wire: dict[str, Any], data: st.DataObject) -> str:
    """Section 3: no other key is read, at any level of the document's own shape."""
    target = _at(wire, data.draw(st.sampled_from(_objects(wire))))
    key = data.draw(st.text(max_size=8).filter(lambda key: key not in target))
    target[key] = data.draw(st.none() | st.integers() | st.text(max_size=4))
    return "document_unreadable"


OTHER_TYPES = [True, 7, 1.5, "x", [], {}, ["x"], {"x": 1}]
"""A value of each JSON type but null."""


def _json_type(value: Any) -> str:
    return "null" if value is None else type(value).__name__


def retype_a_value(wire: dict[str, Any], data: st.DataObject) -> str:
    """Section 3's types, never coerced: a value is replaced with one of another JSON type that
    its field can never hold. A string or null field never takes a list, an object, a number or a
    boolean, and a null `room` or `thread` never becomes a number. A nullable `email` or
    `reader_emails` list is replaced with a value that is no address and no list of addresses
    (`[]`, `["x"]`), refused wherever it stands. (Null is never drawn: a `thread`, an `email`
    or a `reader_emails` may be null.)"""
    path = data.draw(st.sampled_from(_values(wire)))
    *parents, last = path
    current = _at(wire, path)
    others = [
        other
        for other in OTHER_TYPES
        if _json_type(other) != _json_type(current)
        and not (current is None and isinstance(other, str))
    ]
    _at(wire, tuple(parents))[last] = data.draw(st.sampled_from(others))
    return _code(path)


BREAKS = (remove_a_key, add_a_key, retype_a_value)
"""Every way of breaking a document by rule."""
