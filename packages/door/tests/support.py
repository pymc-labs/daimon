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
CONTRACT = FOLDER / "CONTRACT.md"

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
    wire = {
        "outcome": "placed",
        "kind": kind,
        "room": room,
        "thread": thread,
        "spaces": [{"name": n, "settings": s} for n, s in zip(names, settings, strict=True)],
        "history": history_wire,
    }
    spaces = tuple(Space(n, s) for n, s in zip(names, settings, strict=True))
    return wire, Placed(kind, room, thread, spaces, history)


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
    operation_wire, operation = draw(_operation())
    place_wire, place = draw(
        _place().filter(lambda p: not readable or not isinstance(p[1], Unreadable))
    )
    wire = {
        "v": 2,
        "server": server,
        "caller": {"kind": "live", "person": {"account": account}},
        "operation": operation_wire,
        "place": place_wire,
    }
    return wire, Document(server, LiveCaller(Person(account)), operation, place)
