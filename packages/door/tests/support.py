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
    Space,
    UnattendedCaller,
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
GITHUB_IDS = st.integers(1, 2**63 - 1).map(str)
"""GitHub account numbers as the contract writes them: decimal, from 1, no leading zero."""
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
def _history(draw: st.DrawFn, *, chat: bool = True) -> Drawn:
    """A history; with no chat at all (no key, unlisted threads closed) unless `chat`."""
    if not chat:
        wire = {"rooms": [], "closed_threads": [], "open_threads": [], "unlisted_threads": "closed"}
        return wire, History()
    rooms = draw(st.lists(KEYS, unique=True, max_size=3))
    threads = draw(st.lists(KEYS, unique=True, max_size=4))
    split = draw(st.integers(0, len(threads)))
    closed, opened = threads[:split], threads[split:]
    unlisted = draw(st.sampled_from(["closed", "public_only"]))
    wire = {
        "rooms": rooms,
        "closed_threads": closed,
        "open_threads": opened,
        "unlisted_threads": unlisted,
    }
    return wire, History(tuple(rooms), tuple(closed), tuple(opened), unlisted)


@st.composite
def _spaces(draw: st.DrawFn) -> Drawn:
    """Spaces, each named once, with the asker's standing and a settings block."""
    names = draw(st.lists(WORDS, unique=True, max_size=3))
    standings = [draw(st.sampled_from(["member", "guest"])) for _ in names]
    settings = [draw(st.dictionaries(WORDS, JSON, max_size=3)) for _ in names]
    drawn = list(zip(names, standings, settings, strict=True))
    wire = [{"name": n, "standing": g, "settings": s} for n, g, s in drawn]
    return wire, tuple(Space(n, g, s) for n, g, s in drawn)


@st.composite
def _own(draw: st.DrawFn) -> Drawn:
    spaces_wire, spaces = draw(_spaces())
    history_wire, history = draw(_history())
    return {"spaces": spaces_wire, "history": history_wire}, Own(spaces, history)


@st.composite
def _placed(draw: st.DrawFn, kinds: tuple[str, ...], *, read: bool, live: bool) -> Drawn:
    """A placed place of one of `kinds`. A private read says its coverage, and carries chat
    only when that is `checked`; only a live person's read in a shared room may carry their
    own scope."""
    kind = draw(st.sampled_from(kinds))
    room = None if kind == "private" else draw(WORDS)
    thread = None if room is None else draw(st.none() | WORDS.filter(lambda t: t != room))
    spaces_wire, spaces = ([], ()) if kind == "outside" else draw(_spaces())
    coverage = None
    if read and kind == "private":
        coverage = draw(st.sampled_from(["checked", "unsupported", "unlinked", "stale"]))
    history_wire, history = draw(_history(chat=coverage in (None, "checked")))
    own_wire, own = (None, None)
    if live and read and kind != "private":
        own_wire, own = draw(st.just((None, None)) | _own())
    # Only a room of a Space that attaches the server may say every reader is staff, or list
    # every reader's email (sorted, each once).
    attached = kind == "space" and bool(spaces)
    internal = draw(st.booleans()) if attached else False
    readers = st.lists(EMAILS, min_size=1, max_size=3, unique=True).map(sorted)
    emails = draw(st.none() | readers) if attached else None
    revision = draw(st.integers(0, 2**70))
    wire = {
        "outcome": "placed",
        "kind": kind,
        "room": room,
        "thread": thread,
        "policy_rev": revision,
        "spaces": spaces_wire,
        "history": history_wire,
        "all_readers_internal": internal,
        "reader_emails": emails,
        "own": own_wire,
        "private_coverage": coverage,
    }
    typed = None if emails is None else tuple(emails)
    place = Placed(kind, room, thread, revision, spaces, history, internal, typed, own, coverage)
    return wire, place


@st.composite
def _place(
    draw: st.DrawFn, outcomes: tuple[str, ...], kinds: tuple[str, ...], *, read: bool, live: bool
) -> Drawn:
    outcome = draw(st.sampled_from(outcomes))
    if outcome == "off":
        return {"outcome": "off"}, Off()
    if outcome == "unreadable":
        retryable = draw(st.booleans())
        return {"outcome": "unreadable", "retryable": retryable}, Unreadable(retryable)
    if outcome == "unplaced":
        evidence = draw(st.sampled_from(["established", "missing"]))
        return {"outcome": "unplaced", "evidence": evidence}, Unplaced(evidence)
    return draw(_placed(kinds, read=read, live=live))


@st.composite
def _person(draw: st.DrawFn) -> Drawn:
    account = str(draw(st.uuids()))
    email = draw(st.none() | EMAILS)  # an email comes with its evidence, or neither does
    how = None if email is None else "imported"
    github = draw(st.none() | GITHUB_IDS)
    wire = {"account": account, "email": email, "email_how": how, "github_id": github}
    return wire, Person(account, email, how, github)


OPERATIONS = {
    # What the contract lets each caller be authorized for (section 3, "The caller").
    "live": ("read", "card_write", "operator", "rule", "admin", "file_grant"),
    "personal": ("read", "card_write", "file_grant"),
    "unattended": ("read", "owner_read", "routine"),
    "observer": ("read",),
    "agent": ("read",),
}
ENTRIES = {"unattended": ("routine", "turn", "run"), "observer": ("turn", "handle", "run")}
OUTCOMES = ("off", "unreadable", "unplaced", "placed")
KINDS = ("private", "space", "outside")


@st.composite
def _operation(draw: st.DrawFn, caller: str) -> Drawn:
    proof = draw(st.sampled_from(OPERATIONS[caller]))
    if proof == "read":
        return {"kind": "read"}, Read()
    if proof == "owner_read":
        return {"kind": "owner_read"}, OwnerRead()
    op = draw(DIGESTS)
    if proof == "card_write":
        card = draw(WORDS)
        return {"kind": "card_write", "id": card, "op": op}, CardWrite(card, op)
    if proof == "file_grant":
        grant, until = draw(WORDS), draw(st.integers(1, 2**53))
        file = draw(st.from_regex(r"\A[A-Za-z0-9_-]{1,128}\Z"))
        wire = {"kind": proof, "id": grant, "op": op, "file": file, "until": until}
        return wire, FileGrantWrite(grant, op, file, until)
    return {"kind": "gate_off", "by": proof, "op": op}, GateOff(proof, op)


@st.composite
def documents(draw: st.DrawFn, *, server: str = NAME, readable: bool = False) -> Drawn:
    """A valid version-2 document for `server` (with a readable place when `readable`): its wire
    JSON and the `Document` it means. Each caller is drawn with only the operations and places
    the contract lets it have, and names a person exactly where the contract says."""
    kind = draw(st.sampled_from(sorted(OPERATIONS)))
    operation_wire, operation = draw(_operation(kind))
    read = operation_wire["kind"] in ("read", "owner_read")
    outcomes, kinds = OUTCOMES, KINDS
    if kind == "agent":
        outcomes = ("off", "unreadable", "unplaced")
    elif kind == "personal":
        kinds = ("private",)
    elif not read and kind == "unattended":
        outcomes = ("placed",)
    if operation_wire["kind"] == "owner_read":
        outcomes, kinds = ("placed",), ("private",)
    if operation_wire["kind"] == "file_grant" or (kind == "personal" and not read):
        outcomes, kinds = ("placed",), ("private",)
    if readable:
        outcomes = tuple(outcome for outcome in outcomes if outcome != "unreadable")
    place_wire, place = draw(_place(outcomes, kinds, read=read, live=kind == "live"))
    private_read = read and place_wire.get("kind") == "private"
    caller_wire: dict[str, Any] = {"kind": kind}
    caller: Any = AgentCaller()
    if kind in ("live", "personal"):
        person_wire, person = draw(_person())
        caller_wire["person"] = person_wire
        caller = (LiveCaller if kind == "live" else PersonalCaller)(person)
    elif kind in ENTRIES:
        entries = ("turn", "run") if kind == "observer" and private_read else ENTRIES[kind]
        if operation_wire["kind"] == "owner_read":
            entries = ("routine",)
        entry = draw(st.sampled_from(entries))
        person_wire, person = draw(_person()) if private_read else (None, None)
        caller_wire |= {"entry": entry, "person": person_wire}
        caller = (UnattendedCaller if kind == "unattended" else ObserverCaller)(entry, person)
    wire = {
        "v": 2,
        "server": server,
        "caller": caller_wire,
        "operation": operation_wire,
        "place": place_wire,
    }
    return wire, Document(server, caller, operation, place)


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
    (`[]`, `["x"]`), refused wherever it stands; a null `person`, `own`, `github_id` or
    `private_coverage` likewise. (Null is never drawn: each of these may be null.)"""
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
