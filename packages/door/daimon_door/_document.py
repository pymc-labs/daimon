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

from daimon_door._json import JsonValue, json_value, strict_json
from daimon_door._refused import Refused
from daimon_door._unicode_table import EMAIL_RANGES, IDENTIFIER_RANGES

VERSION: Final = 2
"""The document version of every call that names no step."""
STEP_VERSION: Final = 3
"""Version 2 with one more field, `step`: a workflow's contained step, by name. Written only for
such a call, and sent only to a server that keeps tools for such steps."""
WORKSPACE_SPACE: Final = "*"
"""Daimon's name for the workspace's own Space, which attaches no server: never a Space here."""

PlaceKind = Literal["private", "space", "outside"]
"""A placed answer's place: the person's own, a room in a Space, or a room outside every Space."""
Evidence = Literal["established", "missing"]
"""Why a call is unplaced: there is no destination, or the facts that would show it are missing
for now (trying later may place it)."""
PrivateCoverage = Literal["checked", "unsupported", "unlinked", "stale"]
"""Whether the person's private chat history could be checked in a private read: `checked`, or
why not: the place they asked from has no chat history, their account has no chat link, or the
chat facts are unavailable now (CONTRACT section 3, "Private coverage")."""
Entry = Literal["turn", "handle", "routine", "run", "unknown"]
"""How a call came in: a person's or a timer's turn, a person's own client or a held credential,
a routine, a workflow run, or an origin Daimon cannot verify."""
_UnattendedEntry = Literal["routine", "turn", "run"]
_ObserverEntry = Literal["turn", "handle", "run"]
_By = Literal["operator", "rule", "admin", "routine"]
_Standing = Literal["member", "guest"]
_Unlisted = Literal["closed", "public_only"]

_DIGEST: Final = re.compile(r"[A-Za-z0-9_-]{43}")
"""base64url without padding of a SHA-256: 43 characters."""
_GITHUB_ID: Final = re.compile(r"[1-9][0-9]{0,18}")
"""A GitHub account number as ASCII decimal digits, with no sign or leading zero."""
_GITHUB_ID_MAX: Final = 9223372036854775807


def _ranges(words: str) -> tuple[tuple[int, int], ...]:
    return tuple(
        (int(first, 16), int(last, 16))
        for first, last in (word.split("-") for word in words.split())
    )


_EMAIL_RANGES: Final = _ranges(EMAIL_RANGES)
"""The code points an email address may hold, by Unicode 16.0.0."""
_EMAIL_FIRSTS: Final = tuple(first for first, _ in _EMAIL_RANGES)
_IDENTIFIER_RANGES: Final = _ranges(IDENTIFIER_RANGES)
_IDENTIFIER_FIRSTS: Final = tuple(first for first, _ in _IDENTIFIER_RANGES)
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
        raise ValueError(f"{where} must be a nonempty Unicode 16.0.0 identifier")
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
    return _in_table(character, _EMAIL_FIRSTS, _EMAIL_RANGES)


def _in_table(character: str, firsts: tuple[int, ...], ranges: tuple[tuple[int, int], ...]) -> bool:
    code_point = ord(character)
    at = bisect.bisect_right(firsts, code_point) - 1
    return at >= 0 and code_point <= ranges[at][1]


def _flag(value: object, where: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{where} must be true or false")
    return value


def _count(value: object, where: str) -> int:
    """A whole number from 0 up, never a boolean, a float or a numeric string."""
    if type(value) is not int or value < 0:
        raise ValueError(f"{where} must be a whole number from 0 up")
    str(value)  # reject integers Python cannot write as JSON under its configured digit limit
    return value


def _digest(value: object, where: str) -> str:
    if not _DIGEST.fullmatch(_text(value, where)):
        raise ValueError(f"{where} must be a base64url SHA-256 digest")
    return cast("str", value)


def _github_id(value: object, where: str) -> str:
    text = _text(value, where)
    if not (_GITHUB_ID.fullmatch(text) and int(text) <= _GITHUB_ID_MAX):
        raise ValueError(f"{where} must be a GitHub account number in decimal, from 1")
    return text


def _instance(value: object, kind: type | tuple[type, ...], where: str) -> None:
    if not isinstance(value, kind):
        raise ValueError(f"{where} is not of version 2's type for it")


def _is_identifier(value: str) -> bool:
    """Nonempty, with every code point outside Unicode 16.0.0 categories Z and C."""
    return bool(value) and all(
        _in_table(character, _IDENTIFIER_FIRSTS, _IDENTIFIER_RANGES) for character in value
    )


def _is_history_key(value: str) -> bool:
    parts = value.split(":")
    return len(parts) == 3 and all(_is_identifier(part) for part in parts)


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
    evidence; one is never set without the other.

    `github_id` is reserved: their GitHub account number, in decimal, for a server Daimon
    authorized to receive it. The field grants nothing by itself."""

    account: str
    email: str | None = field(default=None, repr=False)
    email_how: Literal["imported"] | None = None
    github_id: str | None = None

    def __post_init__(self) -> None:
        if not _is_uuid(_text(self.account, "caller.person.account")):
            raise ValueError("a person's account must be a canonical lowercase UUID")
        if (self.email is None) != (self.email_how is None):
            raise ValueError("a person's email and email_how are both given or both null")
        if self.email is not None:
            _email(self.email, "caller.person.email")
            _choice(self.email_how, "caller.person.email_how", _EMAIL_HOW)
        if self.github_id is not None:
            _github_id(self.github_id, "caller.person.github_id")


def _optional_person(value: object, where: str) -> None:
    if value is not None:
        _instance(value, Person, where)


@dataclass(frozen=True, slots=True)
class LiveCaller:
    """A person asking now, in a chat, a direct message or the web app, whom Daimon verified and
    who can answer a card. Their call came in on a turn, attended."""

    person: Person

    def __post_init__(self) -> None:
        _instance(self.person, Person, "caller.person")

    @property
    def entry(self) -> Entry:
        return "turn"

    @property
    def attended(self) -> bool:
        return True


@dataclass(frozen=True, slots=True)
class PersonalCaller:
    """A person's own client, signed in with their own key or sign-in. It can read, make an
    approved write (`CardWrite`), or edit a file the person allowed (`FileGrantWrite`). Writes
    require their own private place, which is also the only place where a read can be placed.
    A credential held to a room is an `ObserverCaller`."""

    person: Person

    def __post_init__(self) -> None:
        _instance(self.person, Person, "caller.person")

    @property
    def entry(self) -> Entry:
        return "handle"

    @property
    def attended(self) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class UnattendedCaller:
    """A run that may act with nobody there to answer a card: a `routine` (an acting watch
    starts one), a timer, scheduled wake or continuation (`turn`), or a workflow's action or
    agent step (`run`). It names a person only on a read in that person's own private place."""

    entry: Literal["routine", "turn", "run"]
    person: Person | None = None

    def __post_init__(self) -> None:
        _choice(self.entry, "caller.entry", get_args(_UnattendedEntry))
        _optional_person(self.person, "caller.person")

    @property
    def attended(self) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class ObserverCaller:
    """A caller that only reads: a reporting watch (`turn`), a credential held to a room
    (`handle`), or a workflow's poll or test (`run`). A held room credential names nobody;
    the other entries name a person only on a read in that person's own private place."""

    entry: Literal["turn", "handle", "run"]
    person: Person | None = None

    def __post_init__(self) -> None:
        _choice(self.entry, "caller.entry", get_args(_ObserverEntry))
        _optional_person(self.person, "caller.person")
        if self.entry == "handle" and self.person is not None:
            raise ValueError("a room-bound observer names no person")

    @property
    def attended(self) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class AgentCaller:
    """An origin Daimon cannot verify: no person, room, Space, history or write, and never
    private."""

    @property
    def entry(self) -> Entry:
        return "unknown"

    @property
    def attended(self) -> bool:
        return False


Caller = LiveCaller | PersonalCaller | UnattendedCaller | ObserverCaller | AgentCaller
"""Who is calling."""
_CALLERS: Final = (LiveCaller, PersonalCaller, UnattendedCaller, ObserverCaller, AgentCaller)


@dataclass(frozen=True, slots=True)
class Read:
    """The call only reads. A receiver runs it on the call's own arguments, and only for a tool
    it registered as a read."""


@dataclass(frozen=True, slots=True)
class OwnerRead:
    """A private routine reads as its owner; a receiver may widen only its own reads."""


@dataclass(frozen=True, slots=True)
class CardWrite:
    """The person approved exactly this write. From a live caller: on a card Daimon showed. From
    a person's own client: that client, signed in as the person, sent exactly this change.
    Daimon did not see a person approve it. `id` names the approval; `op` is the digest of the
    server, the tool and the signed arguments string (CONTRACT section 5)."""

    id: str
    op: str

    def __post_init__(self) -> None:
        _identifier(self.id, "operation.id")
        _digest(self.op, "operation.op")


@dataclass(frozen=True, slots=True)
class GateOff:
    """Daimon let exactly this write run without asking anyone, and `by` says why: the
    operator's bypass, a saved allow (`rule`), the administrators' approvals switch (`admin`),
    or a routine's automatic approval (`routine`). `op` binds it to the call as a card's does."""

    by: Literal["operator", "rule", "admin", "routine"]
    op: str

    def __post_init__(self) -> None:
        _choice(self.by, "operation.by", get_args(_By))
        _digest(self.op, "operation.op")


FILE_ID: Final = re.compile(r"\A[A-Za-z0-9_-]{1,128}\Z", re.ASCII)
"""One Google file id. Narrower than the general identifier rule: it goes into a request path."""


@dataclass(frozen=True, slots=True)
class FileGrantWrite:
    """The person let Daimon edit one file for a while. `id` names that permission, for logs;
    `op` is the digest of the server, the tool and the signed arguments string, as a card's is;
    `file` is the one file; `until` is when the permission ends, in whole Unix seconds. No person
    read these exact arguments."""

    id: str
    op: str
    file: str
    until: int

    def __post_init__(self) -> None:
        _identifier(self.id, "operation.id")
        _digest(self.op, "operation.op")
        if type(self.file) is not str or FILE_ID.fullmatch(self.file) is None:
            raise ValueError("operation.file must be one file id")
        if _count(self.until, "operation.until") == 0:
            raise ValueError("operation.until must be a positive whole number of seconds")


Operation = Read | OwnerRead | CardWrite | GateOff | FileGrantWrite
"""What Daimon authorized this call to do."""


@dataclass(frozen=True, slots=True)
class Space:
    """A Space that attaches this server here: the asker's `standing` in it (a `member`, or a
    `guest` of one of its rooms) and its settings block for this server, an opaque JSON object,
    `{}` when the Space attaches the server with no settings. What its keys open is the server's
    own rule. It is kept as a plain JSON object of this one call (a copy of the one given);
    never change it."""

    name: str
    standing: Literal["member", "guest"]
    settings: Mapping[str, JsonValue] = field(default_factory=dict[str, JsonValue], repr=False)

    def __post_init__(self) -> None:
        if _identifier(self.name, "a Space's name") == WORKSPACE_SPACE:
            raise ValueError(f"{self.name!r} is not a Space this server can be attached to")
        _choice(self.standing, "a Space's standing", get_args(_Standing))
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
    `rooms`, threads Daimon shut (`closed_threads`), and threads it opened (`open_threads`). A
    thread in neither list stays closed when `unlisted_threads` is `closed`; when it is
    `public_only`, it may show only if the server's own copy recorded it as a public thread
    whose parent is a listed room (CONTRACT section 3, "History")."""

    rooms: tuple[str, ...] = ()
    closed_threads: tuple[str, ...] = ()
    open_threads: tuple[str, ...] = ()
    unlisted_threads: Literal["closed", "public_only"] = "closed"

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
        _choice(self.unlisted_threads, "history.unlisted_threads", get_args(_Unlisted))


def _spaces(spaces: object, where: str) -> None:
    """A tuple of Spaces, each named once."""
    _instance(spaces, tuple, where)
    for space in cast("tuple[object, ...]", spaces):
        _instance(space, Space, "a Space")
    names = [space.name for space in cast("tuple[Space, ...]", spaces)]
    if len(set(names)) != len(names):
        raise ValueError("a Space is named twice")


@dataclass(frozen=True, slots=True)
class Own:
    """The asker's own private scope, beside a shared room's: the Spaces and history their
    direct message with Daimon would open, from the same decision. It is for comparison only:
    it opens nothing in the room's answer (CONTRACT section 3, "The comparison scope")."""

    spaces: tuple[Space, ...] = ()
    history: History = History()

    def __post_init__(self) -> None:
        _spaces(self.spaces, "place.own.spaces")
        _instance(self.history, History, "place.own.history")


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
    both are null in a person's own place, an answer only they can read. `policy_rev` is the
    revision of the Spaces policy Daimon decided by. `spaces` are only the Spaces that attach
    this server, possibly none; a room outside every Space has none.

    `all_readers_internal` is true only in a room of a Space that attaches this server, when
    Daimon has fresh, complete evidence of a nonempty set of human readers and every one holds
    an organization-internal role; otherwise it is false.

    `reader_emails` is reserved: Daimon sends null, which grants nothing. A list would be the
    complete set of verified email addresses of everyone who can read the answer, sorted, each
    once, only in a room of a Space that attaches this server. It would grant no right to act as
    any of them, and say nothing about who is staff.

    `own` is the asker's private scope for comparison, only on a person's read in a shared room
    (`space` or `outside`), else null. `private_coverage` says whether their private chat
    history could be checked, on every private read and nowhere else."""

    kind: PlaceKind
    room: str | None
    thread: str | None
    policy_rev: int
    spaces: tuple[Space, ...] = ()
    history: History = History()
    all_readers_internal: bool = False
    reader_emails: tuple[str, ...] | None = None
    own: Own | None = None
    private_coverage: PrivateCoverage | None = None

    def __post_init__(self) -> None:
        _choice(self.kind, "place.kind", get_args(PlaceKind))
        for id_, where in ((self.room, "place.room"), (self.thread, "place.thread")):
            if id_ is not None:
                _identifier(id_, where)
        _count(self.policy_rev, "place.policy_rev")
        _spaces(self.spaces, "place.spaces")
        _instance(self.history, History, "place.history")
        if self.kind == "private" and (self.room is not None or self.thread is not None):
            raise ValueError("a private place has no room and no thread")
        if self.kind != "private" and self.room is None:
            raise ValueError(f"a {self.kind} place needs its room")
        if self.thread is not None and self.thread == self.room:
            raise ValueError("a thread is not its own room")
        if self.kind == "outside" and self.spaces:
            raise ValueError("a room outside every Space has no Space")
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
        if self.own is not None:
            _instance(self.own, Own, "place.own")
            if self.kind == "private":
                raise ValueError("a private place is the person's own: it has no comparison")
        if self.private_coverage is not None:
            coverage = _choice(
                self.private_coverage, "place.private_coverage", get_args(PrivateCoverage)
            )
            if self.kind != "private":
                raise ValueError("only a private place says whether private history was checked")
            if coverage != "checked" and self.history != History():
                raise ValueError("private history that could not be checked opens no chat")


Place = Off | Unreadable | Unplaced | Placed
"""Daimon's decision about where the answer will appear."""


StepProfile = Literal["closed"]
"""What a contained step is: `closed` holds only its listed tools and keeps nothing."""
STEP_ITEM: Final = re.compile(r"\A[A-Za-z0-9_-]{1,128}\Z", re.ASCII)
"""The one id a contained step's item holds. A shape is not secrecy: issue references."""


@dataclass(frozen=True, slots=True)
class Step:
    """The contained workflow step that calls, as Daimon's rows have it. `step` is the id of this
    visit and item, never the node's name. `attempt` and `generation` say which try: of one
    `step`, a later try always has a higher `generation`. `item` is the one id the step is
    about: read by it, never by an argument."""

    workflow: str
    version: int
    run: str
    step: str
    attempt: str
    generation: int
    item: str
    profile: StepProfile

    def __post_init__(self) -> None:
        for name in ("workflow", "run", "step", "attempt"):
            _identifier(getattr(self, name), f"step.{name}")
        _count(self.version, "step.version")
        _count(self.generation, "step.generation")
        if type(self.item) is not str or STEP_ITEM.fullmatch(self.item) is None:
            raise ValueError("step.item must be one id")
        _choice(self.profile, "step.profile", get_args(StepProfile))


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
        _instance(self.caller, _CALLERS, "caller")
        _instance(
            self.operation, (Read, OwnerRead, CardWrite, GateOff, FileGrantWrite), "operation"
        )
        _instance(self.place, (Off, Unreadable, Unplaced, Placed), "place")
        _caller_fits(self.caller, self.operation, self.place)


@dataclass(frozen=True, slots=True)
class StepDocument(Document):
    """Version 3: the document of one call by a contained workflow step, which it names. Its own
    type, so that version 2 and everything that reads it stay as they are."""

    step: Step

    def __post_init__(self) -> None:
        Document.__post_init__(self)
        _instance(self.step, Step, "step")
        if self.caller != UnattendedCaller("run", None):
            raise ValueError("only a live workflow run names its step")


def _caller_fits(caller: Caller, operation: Operation, place: Place) -> None:
    """CONTRACT section 3's rules on who may be authorized for what, where."""
    placed = place if isinstance(place, Placed) else None
    reads = isinstance(operation, Read | OwnerRead)
    private = placed is not None and placed.kind == "private"
    private_read = reads and private
    if isinstance(operation, OwnerRead) and not (
        isinstance(caller, UnattendedCaller)
        and caller.entry == "routine"
        and caller.person is not None
        and private
    ):
        raise ValueError("only a routine with a person in their private place reads as owner")
    if isinstance(operation, FileGrantWrite) and not (
        private and isinstance(caller, LiveCaller | PersonalCaller)
    ):
        raise ValueError("only a person in their private place edits a file they allowed")
    match caller:
        case LiveCaller():
            if isinstance(operation, GateOff) and operation.by == "routine":
                raise ValueError("a person asking now is never approved as a routine")
        case PersonalCaller():
            if isinstance(operation, GateOff):
                raise ValueError("a person's own client never writes without an approval")
            if not reads and placed is None:
                raise ValueError("a person's own client writes only in their private place")
            if placed is not None and placed.kind != "private":
                raise ValueError("a person's own client is placed only in their private place")
        case UnattendedCaller() | ObserverCaller():
            if isinstance(caller, ObserverCaller) and not reads:
                raise ValueError("an observer only reads")
            if isinstance(operation, CardWrite):
                raise ValueError("only a person asking now can press a card")
            if isinstance(operation, GateOff) and (operation.by != "routine" or placed is None):
                raise ValueError("an unattended write is a routine's, in a place Daimon decided")
            if isinstance(caller, ObserverCaller) and caller.entry == "handle" and private_read:
                raise ValueError("a room-bound observer is never a private reader")
            if (caller.person is not None) != private_read:
                raise ValueError("a run names a person exactly on a read in their private place")
        case AgentCaller():
            if not reads or placed is not None:
                raise ValueError("an unverified agent only reads, with no place")
    if placed is None:
        return
    if placed.own is not None and not (isinstance(caller, LiveCaller) and reads):
        raise ValueError("only a person's read in a shared room carries their own scope")
    if (placed.private_coverage is None) == private_read:
        raise ValueError("every private read, and only a private read, says its coverage")


def document_text(document: Document) -> str:
    """The document's one exact string: keys sorted at every level, separators `,` and `:` with
    no spaces, UTF-8 characters as they are, no NaN or Infinity (CONTRACT section 3)."""
    return json.dumps(
        _wire(document), sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def read_document(text: str) -> Document:
    """The document `text`, read strictly, WITHOUT checking any signature: a call's document
    comes verified from `Door.call`. Raises `Refused`: `unknown_version` unless `v` is exactly
    the integer 2 or 3, else `document_unreadable` unless the text fits that version exactly."""
    try:
        parsed = strict_json(text)
    except ValueError as error:
        raise Refused("document_unreadable", f"the document is not strict JSON: {error}") from None
    if not isinstance(parsed, dict):
        raise Refused("document_unreadable", "the audience document is not an object")
    version = parsed.get("v")
    if type(version) is not int or version not in (VERSION, STEP_VERSION):
        raise Refused("unknown_version")
    try:
        return _document(parsed)
    except ValueError as error:
        raise Refused("document_unreadable", str(error)) from None


# ---- reading --------------------------------------------------------------------------------


def _document(value: JsonValue) -> Document:
    keys = ("v", "server", "caller", "operation", "place")
    named = isinstance(value, dict) and value.get("v") == STEP_VERSION
    fields = _exactly(value, "the document", *keys, *(("step",) if named else ()))
    server = _text(fields["server"], "server")
    caller, place = _caller(fields["caller"]), _place(fields["place"])
    operation = _operation(fields["operation"])
    if named:
        return StepDocument(server, caller, operation, place, read_step(fields["step"]))
    return Document(server, caller, operation, place)


def read_step(value: JsonValue) -> Step:
    """The `step` object of a version 3 document or of an outcome question, read strictly."""
    fields = _exactly(
        value, "a step", "workflow", "version", "run", "step", "attempt", "generation", "item",
        "profile",
    )  # fmt: skip
    return Step(
        workflow=_text(fields["workflow"], "step.workflow"),
        version=_count(fields["version"], "step.version"),
        run=_text(fields["run"], "step.run"),
        step=_text(fields["step"], "step.step"),
        attempt=_text(fields["attempt"], "step.attempt"),
        generation=_count(fields["generation"], "step.generation"),
        item=_text(fields["item"], "step.item"),
        profile=_choice(fields["profile"], "step.profile", get_args(StepProfile)),
    )


def step_wire(step: Step) -> dict[str, JsonValue]:
    """The step's one wire object."""
    return {
        "workflow": step.workflow, "version": step.version, "run": step.run, "step": step.step,
        "attempt": step.attempt, "generation": step.generation, "item": step.item,
        "profile": step.profile,
    }  # fmt: skip


def _caller(value: JsonValue) -> Caller:
    kinds = ("live", "personal", "unattended", "observer", "agent")
    kind = _tag(value, "caller", "kind", kinds)
    if kind == "agent":
        _exactly(value, "an agent caller", "kind")
        return AgentCaller()
    if kind in ("live", "personal"):
        person = _person(_exactly(value, f"a {kind} caller", "kind", "person")["person"])
        return LiveCaller(person) if kind == "live" else PersonalCaller(person)
    fields = _exactly(value, f"an {kind} caller", "kind", "entry", "person")
    found = fields["person"]
    person = None if found is None else _person(found)
    if kind == "unattended":
        return UnattendedCaller(
            _choice(fields["entry"], "caller.entry", get_args(_UnattendedEntry)), person
        )
    return ObserverCaller(
        _choice(fields["entry"], "caller.entry", get_args(_ObserverEntry)), person
    )


def _person(value: JsonValue) -> Person:
    fields = _exactly(value, "caller.person", "account", "email", "email_how", "github_id")
    how = fields["email_how"]
    return Person(
        _text(fields["account"], "caller.person.account"),
        _optional_text(fields["email"], "caller.person.email"),
        None if how is None else _choice(how, "caller.person.email_how", _EMAIL_HOW),
        _optional_text(fields["github_id"], "caller.person.github_id"),
    )


def _operation(value: JsonValue) -> Operation:
    kind = _tag(
        value, "operation", "kind", ("read", "owner_read", "card_write", "gate_off", "file_grant")
    )
    if kind in ("read", "owner_read"):
        _exactly(value, "a read", "kind")
        return Read() if kind == "read" else OwnerRead()
    if kind == "card_write":
        fields = _exactly(value, "a card write", "kind", "id", "op")
        return CardWrite(_text(fields["id"], "operation.id"), _text(fields["op"], "operation.op"))
    if kind == "file_grant":
        fields = _exactly(value, "a file permission", "kind", "id", "op", "file", "until")
        return FileGrantWrite(
            _text(fields["id"], "operation.id"),
            _text(fields["op"], "operation.op"),
            _text(fields["file"], "operation.file"),
            _count(fields["until"], "operation.until"),
        )
    fields = _exactly(value, "a write without a card", "kind", "by", "op")
    return GateOff(
        _choice(fields["by"], "operation.by", get_args(_By)), _text(fields["op"], "operation.op")
    )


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
                "policy_rev",
                "spaces",
                "history",
                "all_readers_internal",
                "reader_emails",
                "own",
                "private_coverage",
            )
            readers, own, coverage = (
                fields["reader_emails"],
                fields["own"],
                fields["private_coverage"],
            )
            return Placed(
                kind=_choice(fields["kind"], "place.kind", get_args(PlaceKind)),
                room=_optional_text(fields["room"], "place.room"),
                thread=_optional_text(fields["thread"], "place.thread"),
                policy_rev=_count(fields["policy_rev"], "place.policy_rev"),
                spaces=_spaces_of(fields["spaces"], "place.spaces"),
                history=_history(fields["history"], "place.history"),
                all_readers_internal=_flag(
                    fields["all_readers_internal"], "place.all_readers_internal"
                ),
                reader_emails=None if readers is None else _texts(readers, "place.reader_emails"),
                own=None if own is None else _own(own),
                private_coverage=None
                if coverage is None
                else _choice(coverage, "place.private_coverage", get_args(PrivateCoverage)),
            )


def _own(value: JsonValue) -> Own:
    fields = _exactly(value, "place.own", "spaces", "history")
    return Own(
        _spaces_of(fields["spaces"], "place.own.spaces"),
        _history(fields["history"], "place.own.history"),
    )


def _spaces_of(value: JsonValue, where: str) -> tuple[Space, ...]:
    return tuple(_space(item) for item in _list(value, where))


def _space(value: JsonValue) -> Space:
    fields = _exactly(value, "a Space", "name", "standing", "settings")
    settings = fields["settings"]
    if not isinstance(settings, dict):
        raise ValueError("a Space's settings must be a JSON object of finite values")
    return Space(
        _text(fields["name"], "a Space's name"),
        _choice(fields["standing"], "a Space's standing", get_args(_Standing)),
        settings,
    )


def _history(value: JsonValue, where: str) -> History:
    fields = _exactly(value, where, "rooms", "closed_threads", "open_threads", "unlisted_threads")
    return History(
        rooms=_texts(fields["rooms"], f"{where}.rooms"),
        closed_threads=_texts(fields["closed_threads"], f"{where}.closed_threads"),
        open_threads=_texts(fields["open_threads"], f"{where}.open_threads"),
        unlisted_threads=_choice(
            fields["unlisted_threads"], f"{where}.unlisted_threads", get_args(_Unlisted)
        ),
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
    wire: dict[str, JsonValue] = {
        "v": STEP_VERSION if isinstance(document, StepDocument) else VERSION,
        "server": document.server,
        "caller": _wire_caller(document.caller),
        "operation": _wire_operation(document.operation),
        "place": _wire_place(document.place),
    }
    if isinstance(document, StepDocument):
        wire["step"] = step_wire(document.step)
    return wire


def _wire_caller(caller: Caller) -> dict[str, JsonValue]:
    match caller:
        case LiveCaller(person=person):
            return {"kind": "live", "person": _wire_person(person)}
        case PersonalCaller(person=person):
            return {"kind": "personal", "person": _wire_person(person)}
        case UnattendedCaller(entry=entry, person=person):
            return {"kind": "unattended", "entry": entry, "person": _wire_person(person)}
        case ObserverCaller(entry=entry, person=person):
            return {"kind": "observer", "entry": entry, "person": _wire_person(person)}
        case AgentCaller():
            return {"kind": "agent"}


def _wire_person(person: Person | None) -> JsonValue:
    if person is None:
        return None
    return {
        "account": person.account,
        "email": person.email,
        "email_how": person.email_how,
        "github_id": person.github_id,
    }


def _wire_operation(operation: Operation) -> dict[str, JsonValue]:
    match operation:
        case Read():
            return {"kind": "read"}
        case OwnerRead():
            return {"kind": "owner_read"}
        case CardWrite(id=card, op=op):
            return {"kind": "card_write", "id": card, "op": op}
        case GateOff(by=by, op=op):
            return {"kind": "gate_off", "by": by, "op": op}
        case FileGrantWrite(id=grant, op=op, file=file, until=until):
            return {"kind": "file_grant", "id": grant, "op": op, "file": file, "until": until}


def _wire_place(place: Place) -> dict[str, JsonValue]:
    match place:
        case Off():
            return {"outcome": "off"}
        case Unreadable(retryable=retryable):
            return {"outcome": "unreadable", "retryable": retryable}
        case Unplaced(evidence=evidence):
            return {"outcome": "unplaced", "evidence": evidence}
        case Placed():
            own = place.own
            return {
                "outcome": "placed",
                "kind": place.kind,
                "room": place.room,
                "thread": place.thread,
                "policy_rev": place.policy_rev,
                "spaces": _wire_spaces(place.spaces),
                "history": _wire_history(place.history),
                "all_readers_internal": place.all_readers_internal,
                "reader_emails": None if place.reader_emails is None else list(place.reader_emails),
                "own": None
                if own is None
                else {"spaces": _wire_spaces(own.spaces), "history": _wire_history(own.history)},
                "private_coverage": place.private_coverage,
            }


def _wire_spaces(spaces: tuple[Space, ...]) -> list[JsonValue]:
    return [
        {"name": space.name, "standing": space.standing, "settings": dict(space.settings)}
        for space in spaces
    ]


def _wire_history(history: History) -> dict[str, JsonValue]:
    return {
        "rooms": list(history.rooms),
        "closed_threads": list(history.closed_threads),
        "open_threads": list(history.open_threads),
        "unlisted_threads": history.unlisted_threads,
    }
