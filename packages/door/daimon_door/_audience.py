"""The audience document (CONTRACT section 3), read under strict types into a read-only result.

Version 1 only: a `v` that is not the integer 1 reads as the closed document. Under version 1 a
field this reader does not know is ignored, and a document that does not fit the version is
refused: a known field missing (every field the table of section 3 does not mark optional), or of
the wrong type, never coerced (`"1"` is not `1`, `true` is not `1`).
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Literal, cast, get_args

from daimon_door._refused import ProofKind, Refused

type JsonValue = None | bool | int | float | str | list[JsonValue] | dict[str, JsonValue]
"""A value as JSON gives it."""

Place = Literal["private", "space", "outside", "unknown"]
Entry = Literal["turn", "routine", "run", "handle", "unknown"]
Unlisted = Literal["open", "public_only"]
Standing = Literal["member", "guest"]
History = Literal["no_chat", "none"]
Elsewhere = Literal["discord_dm"]

_PLACES: Final[tuple[Place, ...]] = get_args(Place)
_ENTRIES: Final[tuple[Entry, ...]] = get_args(Entry)
_UNLISTED: Final[tuple[Unlisted, ...]] = get_args(Unlisted)
_STANDINGS: Final[tuple[Standing, ...]] = get_args(Standing)
_HISTORIES: Final[tuple[History, ...]] = get_args(History)
_ELSEWHERE: Final[tuple[Elsewhere, ...]] = get_args(Elsewhere)
_PROOF_KINDS: Final[tuple[ProofKind, ...]] = get_args(ProofKind)

REQUIRED: Final = (
    "v", "server", "place", "entry", "attended", "person", "spaces", "chat_rooms", "readers",
    "closed_threads", "open_threads", "room", "thread", "policy_rev", "facts_generation", "proof",
    "reason",
)  # fmt: skip
"""The fields every version 1 document carries (some may be null): all but `own` and `private`,
which the table of section 3 marks optional, and `unlisted_threads`, whose absence section 3
gives a meaning ("keeps the strict rule"): it reads as None, and when sent is one of its two
strings, never null."""
SPACE_REQUIRED: Final = ("name", "standing", "settings")
"""A Space is `{name, standing, settings}`; `settings` is null when it does not attach here."""
OWN_REQUIRED: Final = ("spaces", "chat_rooms", "closed_threads", "open_threads")
"""`own` carries the place-dependent fields of the top level, built the same way, so its
`unlisted_threads` may be absent too."""


@dataclass(frozen=True)
class Space:
    """One Space that may be used here. `standing` is `member` or `guest`. `settings` is that
    Space's block for this server; None means the Space does not attach this server, so it opens
    nothing here. What the keys of a block open is the server's own rule.

    Everything an `Audience` holds is frozen except the inside of `settings`: it is the plain JSON
    object of this one call's document, so a server can read it and store a copy as it is.
    Changing it changes only this call's view; never change it."""

    name: str
    standing: Standing
    settings: Mapping[str, JsonValue] | None


@dataclass(frozen=True)
class Person:
    """Who asked. `account` is the one id to key a person's saved data, receipts and erasure by.
    `email`, `email_how` and `github_id` are present only when the entry asks for those links;
    only `email_how == "imported"` makes the email proof of who the person is."""

    sub: str | None = None
    account: str | None = None
    email: str | None = None
    email_how: str | None = None
    github_id: str | None = None


@dataclass(frozen=True)
class Proof:
    """What approved a write: `card` (a person pressed Approve on this exact call), `gate_off`
    (nobody was asked; `by` says why) or `none`. `op` is the digest of the approved call."""

    kind: ProofKind = "none"
    id: str | None = None
    by: str | None = None
    op: str | None = None


@dataclass(frozen=True)
class Own:
    """What the same person could read in their own private place, when they ask where others
    read the answer. Only to tell them something of theirs was left out: it never widens what
    this place shows. `chat_rooms` is the plain list (the wire groups it by prefix)."""

    spaces: tuple[Space, ...] = ()
    chat_rooms: tuple[str, ...] = ()
    closed_threads: tuple[str, ...] = ()
    open_threads: tuple[str, ...] | None = None
    unlisted_threads: Unlisted | None = None


@dataclass(frozen=True)
class Private:
    """In a person's own place, what their private search could not include. Informs only."""

    history: History
    elsewhere: Elsewhere | None = None


@dataclass(frozen=True)
class Audience:
    """Who asked, where, and what may be read there: Daimon's decision for this one call.

    Read only this. Never widen it from the token's claims, the room, or a call back to Daimon.
    """

    entry: Entry
    attended: bool
    """A person is waiting for this answer now. It does not mean a card can be pressed."""
    place: Place = "unknown"
    server: str = ""
    person: Person = Person()
    spaces: tuple[Space, ...] = ()
    chat_rooms: tuple[str, ...] = ()
    readers: tuple[str, ...] = ()
    closed_threads: tuple[str, ...] = ()
    open_threads: tuple[str, ...] | None = None
    unlisted_threads: Unlisted | None = None
    """None when the document sends none, which keeps the strict rule (section 3, "Threads"): an
    allow-list shuts every thread it does not name. The same holds inside `own`."""
    room: str | None = None
    thread: str | None = None
    policy_rev: int | None = None
    facts_generation: int | None = None
    proof: Proof = Proof()
    reason: str = ""
    own: Own | None = None
    private: Private | None = None

    @classmethod
    def read(cls, document: object) -> Audience:
        """A parsed document as an `Audience`, under the same strict types as `Door.call`, but
        WITHOUT checking any signature: for a test's document, or a document a server makes for
        itself. A call's document comes verified from `Door.call`. Raises `Refused`
        (`document_unreadable`) when version 1 does not fit."""
        fields = _Fields(document, "the audience document")
        version = fields.get("v")
        if type(version) is not int or version != 1:
            return CLOSED
        fields.require(REQUIRED)
        return cls(
            entry=fields.choice("entry", _ENTRIES),
            attended=fields.flag("attended"),
            place=fields.choice("place", _PLACES),
            server=fields.text("server"),
            person=_person(fields.object("person")),
            spaces=_spaces(fields),
            chat_rooms=fields.texts("chat_rooms"),
            readers=fields.texts("readers"),
            closed_threads=fields.texts("closed_threads"),
            open_threads=fields.optional_texts("open_threads"),
            unlisted_threads=fields.choice_if_present("unlisted_threads", _UNLISTED),
            room=fields.optional_text("room"),
            thread=fields.optional_text("thread"),
            policy_rev=fields.optional_int("policy_rev"),
            facts_generation=fields.optional_int("facts_generation"),
            proof=_proof(fields.object("proof")),
            reason=fields.text("reason"),
            own=_own(fields.inner("own")),
            private=_private(fields.inner("private")),
        )

    @property
    def placed(self) -> bool:
        """The document names a place: section 3's closed call is `place: "unknown"`, and reads
        nothing that depends on a place. `entry` plays no part ("no proof depends on it")."""
        return self.place != "unknown"

    @property
    def open_spaces(self) -> tuple[Space, ...]:
        """The Spaces that attach this server here: none when the call is not placed, and never
        one whose `settings` is None."""
        if not self.placed:
            return ()
        return tuple(space for space in self.spaces if space.settings is not None)


CLOSED: Final = Audience(entry="unknown", attended=False)
"""The agent alone: no document, or a version this reader does not know."""


def json_value(value: object, where: str) -> JsonValue:
    """`value` as JSON, or `Refused` (`document_unreadable`) naming `where` when it is not, or is
    nested deeper than Python's recursion limit lets it be walked."""
    try:
        return _json_value(value, where)
    except RecursionError:
        raise _unreadable(f"{where} is nested too deep") from None


def _json_value(value: object, where: str) -> JsonValue:
    match value:
        case None | bool() | int() | float() | str():
            return value
        case list():
            items = cast("list[object]", value)
            return [_json_value(item, f"{where}[{at}]") for at, item in enumerate(items)]
        case dict():
            members = cast("dict[object, object]", value)
            if not all(isinstance(key, str) for key in members):
                raise _unreadable(f"{where} must have text keys")
            named = cast("dict[str, object]", members)
            return {key: _json_value(item, f"{where}.{key}") for key, item in named.items()}
        case _:
            raise _unreadable(f"{where} is not JSON")


def _unreadable(why: str) -> Refused:
    return Refused("document_unreadable", why)


class _Fields:
    """One JSON object of the document, read field by field under the contract's types."""

    def __init__(self, raw: object, where: str) -> None:
        if not isinstance(raw, Mapping):
            raise _unreadable(f"{where} must be an object")
        self._raw = cast("Mapping[str, object]", raw)
        self._where = where

    def path(self, key: str) -> str:
        """How a refusal names the field `key` of this object."""
        return f"{self._where}: {key}"

    def get(self, key: str) -> object:
        return self._raw.get(key)

    def require(self, keys: tuple[str, ...]) -> None:
        if missing := [key for key in keys if key not in self._raw]:
            raise _unreadable(f"{self._where} has no {', '.join(missing)}")

    def inner(self, key: str) -> _Fields | None:
        """The object under `key`; None when it is absent or null."""
        value = self._raw.get(key)
        return None if value is None else _Fields(value, self.path(key))

    def object(self, key: str) -> _Fields:
        """The object under `key`, which must be one."""
        return _Fields(self._raw.get(key), self.path(key))

    def text(self, key: str) -> str:
        value = self._raw.get(key)
        if not isinstance(value, str):
            raise _unreadable(f"{self.path(key)} must be a string")
        return value

    def optional_text(self, key: str) -> str | None:
        value = self._raw.get(key)
        if value is not None and not isinstance(value, str):
            raise _unreadable(f"{self.path(key)} must be a string or null")
        return value

    def flag(self, key: str) -> bool:
        value = self._raw.get(key)
        if not isinstance(value, bool):
            raise _unreadable(f"{self.path(key)} must be true or false")
        return value

    def optional_int(self, key: str) -> int | None:
        value = self._raw.get(key)
        if value is not None and type(value) is not int:
            raise _unreadable(f"{self.path(key)} must be an integer or null")
        return value

    def choice[T: str](self, key: str, kinds: tuple[T, ...]) -> T:
        value = self._raw.get(key)
        for kind in kinds:
            if isinstance(value, str) and value == kind:
                return kind
        raise _unreadable(f"{self.path(key)} must be one of {', '.join(kinds)}")

    def optional_choice[T: str](self, key: str, kinds: tuple[T, ...]) -> T | None:
        """One of `kinds`, or None for null (a field the table types "... or null")."""
        return None if self._raw.get(key) is None else self.choice(key, kinds)

    def choice_if_present[T: str](self, key: str, kinds: tuple[T, ...]) -> T | None:
        """One of `kinds`, or None when the field is absent: a field that may be left out but,
        when sent, is never null."""
        return self.choice(key, kinds) if key in self._raw else None

    def items(self, key: str) -> list[object]:
        value = self._raw.get(key)
        if not isinstance(value, list):
            raise _unreadable(f"{self.path(key)} must be a list")
        return cast("list[object]", value)

    def texts(self, key: str) -> tuple[str, ...]:
        values = self.items(key)
        if not all(isinstance(value, str) for value in values):
            raise _unreadable(f"{self.path(key)} must be a list of strings")
        return tuple(cast("list[str]", values))

    def optional_texts(self, key: str) -> tuple[str, ...] | None:
        return None if self._raw.get(key) is None else self.texts(key)

    def settings(self, key: str) -> Mapping[str, JsonValue] | None:
        value = self._raw.get(key)
        if value is None:
            return None
        settings = json_value(value, self.path(key))
        if not isinstance(settings, dict):
            raise _unreadable(f"{self.path(key)} must be an object or null")
        return settings

    def grouped_rooms(self, key: str) -> tuple[str, ...]:
        """`own.chat_rooms`: room ids grouped by their prefix, joined back into the plain list."""
        groups = self.object(key)
        rooms: list[str] = []
        for prefix in groups._raw:
            rooms += [prefix + room for room in groups.texts(prefix)]
        return tuple(rooms)


def _person(fields: _Fields) -> Person:
    return Person(
        sub=fields.optional_text("sub"),
        account=fields.optional_text("account"),
        email=fields.optional_text("email"),
        email_how=fields.optional_text("email_how"),
        github_id=fields.optional_text("github_id"),
    )


def _proof(fields: _Fields) -> Proof:
    fields.require(("kind",))
    return Proof(
        kind=fields.choice("kind", _PROOF_KINDS),
        id=fields.optional_text("id"),
        by=fields.optional_text("by"),
        op=fields.optional_text("op"),
    )


def _spaces(fields: _Fields) -> tuple[Space, ...]:
    spaces: list[Space] = []
    for at, item in enumerate(fields.items("spaces")):
        space = _Fields(item, f"{fields.path('spaces')}[{at}]")
        space.require(SPACE_REQUIRED)
        spaces.append(
            Space(
                name=space.text("name"),
                standing=space.choice("standing", _STANDINGS),
                settings=space.settings("settings"),
            )
        )
    return tuple(spaces)


def _own(fields: _Fields | None) -> Own | None:
    if fields is None:
        return None
    fields.require(OWN_REQUIRED)
    return Own(
        spaces=_spaces(fields),
        chat_rooms=fields.grouped_rooms("chat_rooms"),
        closed_threads=fields.texts("closed_threads"),
        open_threads=fields.optional_texts("open_threads"),
        unlisted_threads=fields.choice_if_present("unlisted_threads", _UNLISTED),
    )


def _private(fields: _Fields | None) -> Private | None:
    if fields is None:
        return None
    fields.require(("history", "elsewhere"))
    return Private(
        history=fields.choice("history", _HISTORIES),
        elsewhere=fields.optional_choice("elsewhere", _ELSEWHERE),
    )
