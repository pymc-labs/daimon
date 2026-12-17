"""The audience document, version 2 (CONTRACT section 3): who is calling, what operation Daimon
authorized, and where the answer will appear, as one strict wire model.

Daimon builds a `Document` and writes it once with `document_text`; a receiver reads that exact
string with `read_document`. Both sides use these types, so they cannot disagree on a field.
Every rule a document must keep, its types included, is checked when a record is made, whoever
makes it, by the same checks the reader uses: a record that breaks one raises `ValueError`, and
a record that is made is written and read back as itself. Reading is strict throughout: every
key is required and no other key is read, except inside a Space's `settings`, which is the one
opaque object.
"""

from __future__ import annotations

import bisect
import json
import re
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Final, Literal, cast, get_args

from daimon_door._email_table import RANGES
from daimon_door._json import JsonValue, json_value, strict_json
from daimon_door._refused import Refused

VERSION: Final = 2
"""The only document version this package reads and writes."""
WORKSPACE_SPACE: Final = "*"
"""Daimon's name for the workspace's own Space, which attaches no server: never a Space here."""

PlaceKind = Literal["private", "space", "outside"]
"""A placed answer's place: the person's own, a room in a Space, or a room outside every Space."""
Evidence = Literal["established", "missing"]
"""Why a call is unplaced: there is no destination, or the facts that would show it are missing
for now (trying later may place it)."""

_DIGEST: Final = re.compile(r"[A-Za-z0-9_-]{43}")
"""base64url without padding of a SHA-256: 43 characters."""
_EMAIL_RANGES: Final = tuple(
    (int(first, 16), int(last, 16)) for first, last in (word.split("-") for word in RANGES.split())
)
"""The code points an email address may hold, by Unicode 16.0.0 (`_email_table`)."""
_EMAIL_FIRSTS: Final = tuple(first for first, _ in _EMAIL_RANGES)
_EMAIL_HOW: Final[tuple[Literal["imported"]]] = ("imported",)
"""The one evidence that ties an email to an account: Daimon's identity import made the tie."""


# ---- the checks a record and the reader share -------------------------------------------------


def _choice[T: str](value: object, where: str, choices: tuple[T, ...]) -> T:
    for choice in choices:
        if isinstance(value, str) and value == choice:
            return choice
    raise ValueError(f"{where} must be one of {', '.join(choices)}")


def _text(value: object, where: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{where} must be a string")
    return value


def _identifier(value: object, where: str) -> str:
    text = _text(value, where)
    if not _is_identifier(text):
        raise ValueError(f"{where} must be one word of printable characters")
    return text


def _email(value: object, where: str) -> str:
    """An email address by section 3's fixed Unicode 16.0.0 rule, never repaired here: one `@`,
    1 to 64 code points before it and 1 to 255 after it, each code point in the table."""
    text = _text(value, where)
    local, at, domain = text.partition("@")
    if not (
        at
        and "@" not in domain
        and 0 < len(local) <= 64
        and 0 < len(domain) <= 255
        and all(map(_in_email_table, text))
    ):
        raise ValueError(f"{where} must be a lowercase email address by the contract's rule")
    return text


def _in_email_table(character: str) -> bool:
    """Whether `character` is a code point an email address may hold."""
    code_point = ord(character)
    at = bisect.bisect_right(_EMAIL_FIRSTS, code_point) - 1
    return at >= 0 and code_point <= _EMAIL_RANGES[at][1]


def _flag(value: object, where: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{where} must be true or false")
    return value


def _instance(value: object, kind: type | tuple[type, ...], where: str) -> None:
    if not isinstance(value, kind):
        raise ValueError(f"{where} is not of version 2's type for it")


def _is_identifier(value: str) -> bool:
    """One word of printable characters: not empty, no space, no control or hidden character."""
    return bool(value) and value.isprintable() and not any(c.isspace() for c in value)


def _is_history_key(value: str) -> bool:
    parts = value.split(":")
    return _is_identifier(value) and len(parts) == 3 and all(parts)


def _is_uuid(value: str) -> bool:
    try:
        return str(uuid.UUID(value)) == value
    except ValueError:
        return False


@dataclass(frozen=True, slots=True)
class Person:
    """A person Daimon verified: `account` is their account id, a canonical lowercase UUID, the
    one id a server keys their saved data, receipts and erasure by.

    `email` is their verified company address and `email_how` the evidence that ties it to this
    account: `imported` when Daimon's identity import made the tie, the only evidence on which a
    server may act as this person in another service. Both are null when Daimon has no such
    evidence; one is never set without the other."""

    account: str
    email: str | None = None
    email_how: Literal["imported"] | None = None

    def __post_init__(self) -> None:
        if not _is_uuid(_text(self.account, "caller.person.account")):
            raise ValueError("a person's account must be a canonical lowercase UUID")
        if (self.email is None) != (self.email_how is None):
            raise ValueError("a person's email and email_how are both given or both null")
        if self.email is not None:
            _email(self.email, "caller.person.email")
            _choice(self.email_how, "caller.person.email_how", _EMAIL_HOW)


@dataclass(frozen=True, slots=True)
class LiveCaller:
    """A person asking now, in a chat or the web app, whom Daimon verified. The only caller of
    version 2: other callers are not part of it yet."""

    person: Person

    def __post_init__(self) -> None:
        _instance(self.person, Person, "caller.person")


Caller = LiveCaller
"""Who is calling."""


@dataclass(frozen=True, slots=True)
class Read:
    """The call only reads. A receiver runs it on the call's own arguments, and only for a tool
    it registered as a read."""


@dataclass(frozen=True, slots=True)
class CardWrite:
    """The person approved exactly this write on a card. `id` names the approval; `op` is the
    digest of the server, the tool and the signed arguments string (CONTRACT section 5)."""

    id: str
    op: str

    def __post_init__(self) -> None:
        _identifier(self.id, "operation.id")
        if not _DIGEST.fullmatch(_text(self.op, "operation.op")):
            raise ValueError("a card write's op must be a base64url SHA-256 digest")


Operation = Read | CardWrite
"""What Daimon authorized this call to do."""


@dataclass(frozen=True, slots=True)
class Space:
    """A Space that attaches this server here, with its settings block for this server: an
    opaque JSON object, `{}` when the Space attaches the server with no settings. What its keys
    open is the server's own rule. It is kept as a plain JSON object of this one call (a copy
    of the one given); never change it."""

    name: str
    settings: Mapping[str, JsonValue] = field(default_factory=dict[str, JsonValue])

    def __post_init__(self) -> None:
        if _identifier(self.name, "a Space's name") == WORKSPACE_SPACE:
            raise ValueError(f"{self.name!r} is not a Space this server can be attached to")
        try:
            settings = json_value(self.settings)
        except ValueError:
            settings = None
        if not isinstance(settings, dict):
            raise ValueError("a Space's settings must be a JSON object of finite values")
        object.__setattr__(self, "settings", settings)


@dataclass(frozen=True, slots=True)
class History:
    """Whose chat may show here, as history keys (`<platform>:<workspace>:<id>`): whole
    `rooms`, threads Daimon shut (`closed_threads`), and every thread whose history may show
    (`open_threads`, complete). A thread in neither list stays closed, whatever the server's own
    copy of the chat says (CONTRACT section 3, "History")."""

    rooms: tuple[str, ...] = ()
    closed_threads: tuple[str, ...] = ()
    open_threads: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name, keys in (
            ("rooms", self.rooms),
            ("closed_threads", self.closed_threads),
            ("open_threads", self.open_threads),
        ):
            _instance(keys, tuple, f"history.{name}")
            texts = [_text(key, f"history.{name}") for key in cast("tuple[object, ...]", keys)]
            if not all(_is_history_key(key) for key in texts):
                raise ValueError(f"history {name} must be <platform>:<workspace>:<id> keys")
            if len(set(texts)) != len(texts):
                raise ValueError(f"history {name} names a key twice")
        if set(self.closed_threads) & set(self.open_threads):
            raise ValueError("a thread cannot be both closed and open")


@dataclass(frozen=True, slots=True)
class Off:
    """Spaces is not On here (Off or Report only): no Space, personal or history authority.
    The caller is named for attribution only."""


@dataclass(frozen=True, slots=True)
class Unreadable:
    """Daimon could not read its decision. A receiver refuses the call; `retryable` says
    whether trying again later can help."""

    retryable: bool

    def __post_init__(self) -> None:
        _flag(self.retryable, "place.retryable")


@dataclass(frozen=True, slots=True)
class Unplaced:
    """No destination Daimon can stand behind: nothing that depends on a place."""

    evidence: Evidence

    def __post_init__(self) -> None:
        _choice(self.evidence, "place.evidence", get_args(Evidence))


@dataclass(frozen=True, slots=True)
class Placed:
    """A known place, with exactly what it opens. `room` is the effective room (a thread's
    parent, or the room a call is held to) and `thread` the thread the answer is posted in;
    both are null in a person's own place. `spaces` are only the Spaces that attach this server,
    possibly none; a room outside every Space has none.

    `all_readers_internal` is true only in a room of a Space that attaches this server, when
    Daimon has fresh, complete evidence of a nonempty set of human readers and every one holds
    an organization-internal role; otherwise it is false.

    `reader_emails` is reserved: Daimon sends null, which grants nothing. A list would be the
    complete set of verified email addresses of everyone who can read the answer, sorted, each
    once, only in a room of a Space that attaches this server. It would grant no right to act as
    any of them, and say nothing about who is staff."""

    kind: PlaceKind
    room: str | None
    thread: str | None
    spaces: tuple[Space, ...] = ()
    history: History = History()
    all_readers_internal: bool = False
    reader_emails: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        _choice(self.kind, "place.kind", get_args(PlaceKind))
        for id_, where in ((self.room, "place.room"), (self.thread, "place.thread")):
            if id_ is not None:
                _identifier(id_, where)
        _instance(self.spaces, tuple, "place.spaces")
        for space in cast("tuple[object, ...]", self.spaces):
            _instance(space, Space, "a Space")
        _instance(self.history, History, "place.history")
        if self.kind == "private" and (self.room is not None or self.thread is not None):
            raise ValueError("a private place has no room and no thread")
        if self.kind != "private" and self.room is None:
            raise ValueError(f"a {self.kind} place needs its room")
        if self.thread is not None and self.thread == self.room:
            raise ValueError("a thread is not its own room")
        if self.kind == "outside" and self.spaces:
            raise ValueError("a room outside every Space has no Space")
        names = [space.name for space in self.spaces]
        if len(set(names)) != len(names):
            raise ValueError("a Space is named twice")
        attached = self.kind == "space" and bool(self.spaces)
        if _flag(self.all_readers_internal, "place.all_readers_internal") and not attached:
            raise ValueError("only a room of an attached Space can have every reader internal")
        if self.reader_emails is not None:
            _instance(self.reader_emails, tuple, "place.reader_emails")
            emails = [
                _email(email, "place.reader_emails")
                for email in cast("tuple[object, ...]", self.reader_emails)
            ]
            if not emails or emails != sorted(set(emails)):
                raise ValueError("reader_emails must be sorted, each address once, or null")
            if not attached:
                raise ValueError("only a room of an attached Space can list its readers' emails")


Place = Off | Unreadable | Unplaced | Placed
"""Daimon's decision about where the answer will appear."""


@dataclass(frozen=True, slots=True)
class Document:
    """One call's audience document: for the server registered as `server`, from `caller`,
    authorized for `operation`, answered in `place`."""

    server: str
    caller: Caller
    operation: Operation
    place: Place

    def __post_init__(self) -> None:
        _identifier(self.server, "server")
        _instance(self.caller, LiveCaller, "caller")
        _instance(self.operation, (Read, CardWrite), "operation")
        _instance(self.place, (Off, Unreadable, Unplaced, Placed), "place")


def document_text(document: Document) -> str:
    """The document's one exact string: keys sorted at every level, separators `,` and `:` with
    no spaces, UTF-8 characters as they are, no NaN or Infinity (CONTRACT section 3)."""
    return json.dumps(
        _wire(document), sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def read_document(text: str) -> Document:
    """The document `text`, read strictly, WITHOUT checking any signature: a call's document
    comes verified from `Door.call`. Raises `Refused`: `unknown_version` unless `v` is exactly
    the integer 2, else `document_unreadable` unless the text fits version 2 exactly."""
    try:
        parsed = strict_json(text)
    except ValueError as error:
        raise Refused("document_unreadable", f"the document is not strict JSON: {error}") from None
    if not isinstance(parsed, dict):
        raise Refused("document_unreadable", "the audience document is not an object")
    version = parsed.get("v")
    if type(version) is not int or version != VERSION:
        raise Refused("unknown_version")
    try:
        return _document(parsed)
    except ValueError as error:
        raise Refused("document_unreadable", str(error)) from None


# ---- reading --------------------------------------------------------------------------------


def _document(value: JsonValue) -> Document:
    fields = _exactly(value, "the document", "v", "server", "caller", "operation", "place")
    return Document(
        server=_text(fields["server"], "server"),
        caller=_caller(fields["caller"]),
        operation=_operation(fields["operation"]),
        place=_place(fields["place"]),
    )


def _caller(value: JsonValue) -> Caller:
    kind = _tag(value, "caller", "kind", ("live",))
    fields = _exactly(value, f"a {kind} caller", "kind", "person")
    person = _exactly(fields["person"], "caller.person", "account", "email", "email_how")
    how = person["email_how"]
    return LiveCaller(
        Person(
            _text(person["account"], "caller.person.account"),
            _optional_text(person["email"], "caller.person.email"),
            None if how is None else _choice(how, "caller.person.email_how", _EMAIL_HOW),
        )
    )


def _operation(value: JsonValue) -> Operation:
    kind = _tag(value, "operation", "kind", ("read", "card_write"))
    if kind == "read":
        _exactly(value, "a read", "kind")
        return Read()
    fields = _exactly(value, "a card write", "kind", "id", "op")
    return CardWrite(_text(fields["id"], "operation.id"), _text(fields["op"], "operation.op"))


def _place(value: JsonValue) -> Place:
    outcome = _tag(value, "place", "outcome", ("off", "unreadable", "unplaced", "placed"))
    match outcome:
        case "off":
            _exactly(value, "an off place", "outcome")
            return Off()
        case "unreadable":
            fields = _exactly(value, "an unreadable place", "outcome", "retryable")
            return Unreadable(_flag(fields["retryable"], "place.retryable"))
        case "unplaced":
            fields = _exactly(value, "an unplaced place", "outcome", "evidence")
            return Unplaced(_choice(fields["evidence"], "place.evidence", get_args(Evidence)))
        case _:
            fields = _exactly(
                value,
                "a placed place",
                "outcome",
                "kind",
                "room",
                "thread",
                "spaces",
                "history",
                "all_readers_internal",
                "reader_emails",
            )
            readers = fields["reader_emails"]
            return Placed(
                kind=_choice(fields["kind"], "place.kind", get_args(PlaceKind)),
                room=_optional_text(fields["room"], "place.room"),
                thread=_optional_text(fields["thread"], "place.thread"),
                spaces=tuple(_space(item) for item in _list(fields["spaces"], "place.spaces")),
                history=_history(fields["history"]),
                all_readers_internal=_flag(
                    fields["all_readers_internal"], "place.all_readers_internal"
                ),
                reader_emails=None if readers is None else _texts(readers, "place.reader_emails"),
            )


def _space(value: JsonValue) -> Space:
    fields = _exactly(value, "a Space", "name", "settings")
    settings = fields["settings"]
    if not isinstance(settings, dict):
        raise ValueError("a Space's settings must be a JSON object of finite values")
    return Space(_text(fields["name"], "a Space's name"), settings)


def _history(value: JsonValue) -> History:
    fields = _exactly(value, "place.history", "rooms", "closed_threads", "open_threads")
    return History(
        rooms=_texts(fields["rooms"], "history.rooms"),
        closed_threads=_texts(fields["closed_threads"], "history.closed_threads"),
        open_threads=_texts(fields["open_threads"], "history.open_threads"),
    )


def _exactly(value: JsonValue, where: str, *keys: str) -> dict[str, JsonValue]:
    """`value` as an object with exactly `keys`: none missing, none other."""
    if not isinstance(value, dict):
        raise ValueError(f"{where} must be an object")
    if value.keys() != set(keys):
        raise ValueError(f"{where} must have exactly: {', '.join(keys)}")
    return value


def _tag[T: str](value: JsonValue, where: str, key: str, tags: tuple[T, ...]) -> T:
    """The tag of a tagged object: which of `tags` its `key` names."""
    if not isinstance(value, dict):
        raise ValueError(f"{where} must be an object")
    return _choice(value.get(key), f"{where}.{key}", tags)


def _optional_text(value: JsonValue, where: str) -> str | None:
    return None if value is None else _text(value, where)


def _list(value: JsonValue, where: str) -> list[JsonValue]:
    if not isinstance(value, list):
        raise ValueError(f"{where} must be a list")
    return value


def _texts(value: JsonValue, where: str) -> tuple[str, ...]:
    return tuple(_text(item, where) for item in _list(value, where))


# ---- writing --------------------------------------------------------------------------------


def _wire(document: Document) -> dict[str, JsonValue]:
    """Every key written, a null or false one included: the reader supplies none."""
    person = document.caller.person
    return {
        "v": VERSION,
        "server": document.server,
        "caller": {
            "kind": "live",
            "person": {
                "account": person.account,
                "email": person.email,
                "email_how": person.email_how,
            },
        },
        "operation": _wire_operation(document.operation),
        "place": _wire_place(document.place),
    }


def _wire_operation(operation: Operation) -> dict[str, JsonValue]:
    match operation:
        case Read():
            return {"kind": "read"}
        case CardWrite(id=card, op=op):
            return {"kind": "card_write", "id": card, "op": op}


def _wire_place(place: Place) -> dict[str, JsonValue]:
    match place:
        case Off():
            return {"outcome": "off"}
        case Unreadable(retryable=retryable):
            return {"outcome": "unreadable", "retryable": retryable}
        case Unplaced(evidence=evidence):
            return {"outcome": "unplaced", "evidence": evidence}
        case Placed():
            history = place.history
            return {
                "outcome": "placed",
                "kind": place.kind,
                "room": place.room,
                "thread": place.thread,
                "spaces": [
                    {"name": space.name, "settings": dict(space.settings)} for space in place.spaces
                ],
                "history": {
                    "rooms": list(history.rooms),
                    "closed_threads": list(history.closed_threads),
                    "open_threads": list(history.open_threads),
                },
                "all_readers_internal": place.all_readers_internal,
                "reader_emails": None if place.reader_emails is None else list(place.reader_emails),
            }
