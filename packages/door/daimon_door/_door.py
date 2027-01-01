"""The checks every server behind Daimon's door makes, the same for every server: the token
(CONTRACT section 2), the audience document and the call (sections 3 and 4), a write's approval
and the arguments it runs on (section 5), and the erasure request (section 8).

The common path is two calls: `Door.token` on every MCP request gives the verified `Identity`
for the request's method, and `Door.call` on every `tools/call` gives the verified `Call`: its
document and the arguments to run on. An erasure request is checked by `Door.erasure` alone."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import re
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, Protocol, cast

import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat, load_pem_public_key
from jwt.utils import base64url_decode

from daimon_door._document import (
    CardWrite,
    Document,
    FileGrantWrite,
    GateOff,
    OwnerRead,
    PersonalCaller,
    Read,
    Step,
    StepDocument,
    Unreadable,
    _identifier,  # pyright: ignore[reportPrivateUsage]  # shared validator
    read_document,
    read_step,
)
from daimon_door._json import JsonValue, json_value, strict_json
from daimon_door._refused import Refused

ToolKind = Literal["read", "write", "needs_a_person", "file_edit"]
"""A `file_edit` changes one file a person allowed for a while; `write` and `needs_a_person`
need an approval of the exact call."""


def is_write(kind: ToolKind | None) -> bool:
    """Whether this is a recognized kind that changes something."""
    return needs_exact_card(kind) or may_run_under_sitting(kind)


def needs_exact_card(kind: ToolKind | None) -> bool:
    """Whether a person approves each call of this kind, with its exact arguments."""
    return kind in ("write", "needs_a_person")


def may_run_under_sitting(kind: ToolKind | None) -> bool:
    """Whether one permission for one file covers several calls of this kind."""
    return kind == "file_edit"


def validate_tools(tools: tuple[tuple[str, ToolKind], ...]) -> Mapping[str, ToolKind]:
    """Check a receiver's declared tools and return a fresh immutable ordered mapping."""
    if type(tools) is not tuple:
        raise ValueError("tools takes a plain tuple of name and kind pairs")
    checked: dict[str, ToolKind] = {}
    for pair in tools:
        if type(pair) is not tuple or len(pair) != 2:
            raise ValueError("each tool takes a plain pair of name and kind")
        tool, kind = pair
        if type(tool) is not str or not tool:
            raise ValueError("each tool needs a nonempty plain string name")
        if any(ord(character) <= 0x1F or 0x7F <= ord(character) <= 0x9F for character in tool):
            raise ValueError("tool names cannot contain control characters")
        if type(kind) is not str or kind not in ("read", "write", "needs_a_person", "file_edit"):
            raise ValueError("each tool needs a valid plain string kind")
        if tool in checked:
            raise ValueError(f"duplicate tool: {tool}")
        checked[tool] = kind
    return MappingProxyType(checked)


MAX_GRANT_S: Final = 1800
"""The most seconds a file permission may still have when a call is checked."""
MAX_LIFETIME_S: Final = 120
"""The most seconds between `iat` and `exp` a token may span: what Daimon signs."""
LEEWAY_S: Final = 5
"""The seconds a token is still accepted after its `exp`, and before its `iat`."""
AUDIENCE_KEY: Final = "daimon/audience"
ARGUMENTS_KEY: Final = "daimon/arguments"
UNCONFIRMED: Final[Mapping[str, str]] = MappingProxyType({"daimon/outcome": "unconfirmed"})
"""`_meta` of an error result whose write may have gone through: Daimon then says "Couldn't
confirm" and never sends the same write again by itself."""

_HEADER: Final = frozenset({"alg", "typ", "kid"})
"""The fields of a token's header: `alg` is EdDSA and `typ` JWT."""
_COMMON_CLAIMS: Final = frozenset({"iss", "aud", "iat", "exp", "jti"})
"""The claims of every token, on either route."""
_MCP_CLAIMS: Final = _COMMON_CLAIMS | {"ws"}
"""The claims of every token on the MCP route; a `tools/call` token may also have `aud_sha`."""
_TOOL_CALL: Final = "tools/call"
_CREDENTIAL: Final = re.compile(
    r" *(?:bearer +)?([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+) *",
    re.ASCII | re.IGNORECASE,
)
"""A credential: one token, bare or after one `Bearer` (in any case) and ASCII spaces, with
ASCII spaces around it allowed. Its three parts are base64url without padding."""
_ERASURE_CLAIMS: Final = _COMMON_CLAIMS | {"purpose", "op", "body_sha"}
"""The claims of an erasure token. It names no workspace: the erasure request is bound to the
workspace with the change that makes Daimon send it."""
_QUESTION_CLAIMS: Final = _COMMON_CLAIMS | {"ws", "purpose", "body_sha"}
"""The claims of a token that asks how a step's attempt ended."""
STEP_OUTCOME: Final = "daimon/step"
"""In the `_meta` of an ending tool's result: `done` or `failed` once the server has recorded
that outcome for this attempt. Without it the step goes on."""
StepOutcome = Literal["done", "failed"]


class SpentIds(Protocol):
    """Where spent token ids are kept: in production, one table every server process shares.

    `Door` gives each id with `retain_until`, the first whole second (Unix time) at or after the
    last moment its token could still be accepted, the door's leeway included. Keep the id at
    least until then; after it the token is refused as expired anyway, so the row may go. `spend`
    is one atomic insert that says whether it inserted (a row back: the first use):

        INSERT INTO spent_token_ids (id, retain_until) VALUES (:id, :retain_until)
            ON CONFLICT (id) DO NOTHING RETURNING id

    Remove rows whose `retain_until` passed a margin ago (say a minute: the timer's clock may run
    ahead of the door's), in bounded batches on a timer of your own, never inside a request."""

    async def spend(self, token_id: str, retain_until: int) -> bool:
        """Record `token_id` until `retain_until`; True only the first time."""
        ...


class MemorySpentIds:
    """Spent token ids in this process's memory, for tests and demonstrations only. It forgets
    every id when the process stops (so a token could be used again after a restart) and reads
    its whole collection on every request. A real server uses one shared table (`SpentIds`)."""

    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._ids: dict[str, int] = {}
        self._clock = clock

    async def spend(self, token_id: str, retain_until: int) -> bool:
        now = self._clock()
        self._ids = {kept: until for kept, until in self._ids.items() if until >= now}
        if token_id in self._ids:
            return False
        self._ids[token_id] = retain_until
        return True


@dataclass(frozen=True)
class Identity:
    """The token of one request, as `Door.token` verified it, its one use spent. `token_id` is
    its `jti`, fresh for every request (a request id for your logs); `document_sha` is the hash
    of the audience document it signs, on a `tools/call` only. Who is calling, and where, comes
    from the call's document, never from here."""

    token_id: str
    issuer: str
    expires_at: int
    document_sha: str | None


@dataclass(frozen=True, slots=True)
class _Token:
    """A token's common claims, checked: its id, and the last second it is valid."""

    token_id: str
    expires_at: int


@dataclass(frozen=True, slots=True)
class _ErasureToken:
    """An erasure token, checked and spent: the operation and the body digest it signs."""

    op: str
    body_sha: str


@dataclass(frozen=True)
class Call:
    """One `tools/call`, as `Door.call` verified it: Daimon's `document` for it, and the
    `arguments` the tool runs on. For a read they are the call's own; for a write exactly the
    approved arguments, whatever the call's own `arguments` held: `signed_arguments` is the
    string the write's `op` signs, as received (None for a read)."""

    tool: str
    document: Document
    arguments: dict[str, JsonValue]
    signed_arguments: str | None = None


@dataclass(frozen=True)
class Erasure:
    """A checked erasure request (CONTRACT section 8). Find the person's rows by `account_id`,
    `chat_users` (each with `platform`, `user_id` and, when given, `workspace`) and `emails`. A
    retry of the same erase carries the same `request_id`: answer the first attempt's counts. A
    preview removes nothing and is never remembered."""

    op: Literal["preview", "erase"]
    request_id: str
    account_id: str | None
    chat_users: tuple[Mapping[str, str], ...]
    emails: tuple[str, ...]
    github_ids: tuple[str, ...]


def key_id(key: Ed25519PublicKey) -> str:
    """The `kid` Daimon names this key by: the first 16 characters of the base64url SHA-256 of
    the key's 32 raw bytes."""
    return _b64(hashlib.sha256(_raw(key)).digest())[:16]


def _raw(key: Ed25519PublicKey) -> bytes:
    return key.public_bytes(Encoding.Raw, PublicFormat.Raw)


type Effect = Literal["changed", "unchanged", "needs_input", "partial"]
EFFECT: Final = "daimon/effect"
"""Beside a write's answer: everything asked was done, nothing was, the tool needs another value
first, or a part was done."""


def write_result(
    text: str,
    *,
    outcome: Literal["done", "failed", "unconfirmed"] = "done",
    link: str | None = None,
    effect: Effect | None = None,
    step: StepOutcome | None = None,
) -> dict[str, JsonValue]:
    """A write's MCP tool result. Its text is a receipt only (ids, a status, the caller's own
    arguments), never data read from storage. `unconfirmed`: the write was sent and its outcome
    is not known. `link`: an address a done card may show as "Open it". `effect`: what the tool
    did, when it knows; without it Daimon says that it can't tell. `step`: how the contained step
    that called ended, when this write ended it."""
    result: dict[str, JsonValue] = {
        "content": [{"type": "text", "text": text}],
        "isError": outcome != "done",
    }
    if outcome == "unconfirmed":
        result["_meta"] = dict(UNCONFIRMED)
    elif outcome == "done" and link is not None:
        result["_meta"] = {"daimon/link": link}
    if step is not None and outcome == "done":
        # The step's own end, which the server recorded before it answers.
        result["_meta"] = {
            **cast("dict[str, JsonValue]", result.get("_meta", {})), STEP_OUTCOME: step
        }  # fmt: skip
    if effect is not None and outcome != "unconfirmed":
        # `UNCONFIRMED` already says that nobody knows.
        result["_meta"] = {**cast("dict[str, JsonValue]", result.get("_meta", {})), EFFECT: effect}
    return result


def request_method(body: bytes) -> tuple[str, bool]:
    """The JSON-RPC method of an MCP request's `body`, and whether its `params._meta` is
    explicitly null.

    The method is returned exactly as written, never trimmed: pass it to `Door.token`. It is
    `""` when the body names no method that can be read: the body is not strict UTF-8 JSON (the
    package's one JSON rule), is a batch or not an object, or its `method` is not a string. The
    second value is true only when `params` holds `_meta` and it is null, never when `_meta` is
    absent: a framework that reads both as none can then pass `"_meta": None` to `Door.call`,
    which refuses it (`bad_call`)."""
    try:
        message = strict_json(body.decode("utf-8"))
    except ValueError:  # not UTF-8, not strict JSON, or nested deeper than the reader goes
        return "", False
    if not isinstance(message, dict):
        return "", False
    method, params = message.get("method"), message.get("params")
    null_meta = isinstance(params, dict) and "_meta" in params and params["_meta"] is None
    return (method if isinstance(method, str) else ""), null_meta


class Door:
    """The receiving side of Daimon's door for one server.

    `name` is the server's one registered name (the token's audience and the document's
    `server`); `workspace` is the one chat workspace it serves (`<platform>:<id>`, the token's
    `ws`). `keys` are Daimon's public keys, as key objects or as text: whole keys one after
    another, each the output of `daimon mcp identity-public-key` or its PEM block alone, in any
    mix; or a JWK or a JSON list of JWKs alone. Hold two during a rotation. `spent` keeps each
    token id once (`SpentIds`). `tools` declares each tool once as a read, write, or write that
    needs a person asking in chat to approve it on a card, or edit of one allowed file. An
    undeclared tool is refused. `personal_writes` names the writes a person's own client may make:
    none unless the server says so. `step_tools` declares the reads and writes that only a
    contained workflow step may call, and it no other; none of them is in `tools`."""

    def __init__(
        self,
        name: str,
        keys: str | Iterable[Ed25519PublicKey],
        *,
        workspace: str,
        spent: SpentIds,
        tools: tuple[tuple[str, ToolKind], ...],
        issuer: str = "daimon",
        clock: Callable[[], float] = time.time,
        personal_writes: Iterable[str] = (),
        step_tools: tuple[tuple[str, Literal["read", "write"]], ...] = (),
    ) -> None:
        # Checked as given: a server may pass anything here, whatever its annotations say.
        for text, named in ((name, "name"), (workspace, "workspace"), (issuer, "issuer")):
            if not isinstance(cast("object", text), str):
                raise ValueError(f"a door's {named} is a string")
        checked = validate_tools(tools)
        try:
            loaded = _public_keys(keys) if isinstance(keys, str) else list[object](keys)
        except TypeError as error:
            raise ValueError("a door's keys must be iterable") from error
        held = [key for key in loaded if isinstance(key, Ed25519PublicKey)]
        if len(held) != len(loaded):
            raise ValueError("Daimon's public key is not an Ed25519 public key")
        if not name or not workspace or not held:
            raise ValueError(
                "a door needs the server's name, the workspace it serves and a key of Daimon's"
            )
        _identifier(name, "server")
        self.name = name
        self.workspace = workspace
        if isinstance(cast("object", personal_writes), (str, bytes)):
            raise ValueError("personal_writes must be an iterable of tool names")
        try:
            allowed = tuple(personal_writes)
        except TypeError as error:
            raise ValueError("personal_writes must be an iterable of tool names") from error
        if any(type(tool) is not str or not is_write(checked.get(tool)) for tool in allowed):
            raise ValueError("personal_writes names only declared writes")
        try:
            steps = validate_tools(step_tools)
        except ValueError as error:
            raise ValueError(f"step_tools: {error}") from None
        if checked.keys() & steps.keys() or not set(steps.values()) <= {"read", "write"}:
            raise ValueError("step_tools holds reads and writes that are not in tools")
        self._step_tools = steps
        self._tools = checked
        self._personal_writes = frozenset(allowed)
        self._keys: dict[str, Ed25519PublicKey] = {}
        for key in held:  # each key by the `kid` derived from it, whatever label it came with
            kid = key_id(key)
            if kid in self._keys and _raw(self._keys[kid]) != _raw(key):
                raise ValueError("two of Daimon's public keys have one key id")
            self._keys[kid] = key
        self._spent = spent
        self._issuer = issuer
        self._clock = clock

    async def token(self, credential: str, method: str) -> Identity:
        """The verified `Identity` of the token on this MCP request, its one use spent; `Refused`
        at stage `door` otherwise. Call it on EVERY MCP request, `initialize` and `tools/list`
        included. `credential` is the `Authorization` header or the bare token; `method` is the
        request's JSON-RPC method (`""` when the body names none). Only a `tools/call` token
        signs a document: on any other method a token with `aud_sha` is refused (`bad_token`)
        before its id is spent. A tool call's document is then checked by `Door.call`.

        `method` must be a plain `str`: anything else, `None` included, is refused (`bad_token`)
        before the token is read. No method value selects the erasure route."""
        if type(method) is not str:
            raise Refused("bad_token", "the request's method is not a string")
        return await self._mcp_token(credential, method)

    def call(self, identity: Identity, params: Mapping[str, object]) -> Call:
        """The verified `Call` of a `tools/call`, from its `params` (`name`, `arguments`,
        `_meta`). Call it on EVERY `tools/call`, before the tool reads anything. It checks the
        signed document, that Daimon decided where the answer goes, and that the operation Daimon
        authorized is the tool's registered kind; a write then runs on exactly the approved
        arguments. `Refused` at stage `document` or `approval` otherwise.

        `identity` is the one `Door.token` returned for this same request: the package cannot
        tell an identity made or kept elsewhere from it."""
        # Checked as received: a server may pass anything here, whatever its annotations say.
        if not isinstance(cast("object", identity), Identity) or not isinstance(
            cast("object", params), Mapping
        ):
            raise Refused("bad_call", "the call is not an identity and a params object")
        tool, meta = params.get("name"), params.get("_meta", {})
        if not isinstance(tool, str):
            raise Refused("bad_call", "the call names no tool")
        if not isinstance(meta, Mapping):  # absent is `{}`; null is not an object
            raise Refused("bad_call", "the call's _meta is not an object")
        meta = cast("Mapping[str, object]", meta)
        document = self._document(identity, meta)
        # A write never reads `params.arguments`: the signed string replaces it.
        approved = self._admitted(tool, document, lambda: meta.get(ARGUMENTS_KEY))
        if approved is None:
            return Call(tool, document, _own_arguments(params))
        text, arguments = approved
        return Call(tool, document, arguments, text)

    def recheck(self, call: Call, tool: str) -> Call:
        """The second check of a server that runs its tools apart from where it called
        `Door.call`: `Refused` unless `call`, the one `Door.call` returned for this request,
        authorizes running `tool` now. It is `Door.call`'s own check of the operation, made
        again on the call's document and signed arguments string, and `tool` must be the tool
        the call named (`different_call` otherwise). Make it right before the tool runs, before
        it takes a key or calls another service. Run the returned call: for a write its
        arguments are freshly parsed from the signed string."""
        if not isinstance(cast("object", call), Call) or call.tool != tool:
            raise Refused("different_call", "the call was verified for another tool")
        approved = self._admitted(tool, call.document, lambda: call.signed_arguments)
        if approved is None:
            return call
        text, arguments = approved
        return Call(tool, call.document, arguments, text)

    def _document(self, identity: Identity, meta: Mapping[str, object]) -> Document:
        """The document the call's token signed, read strictly."""
        if identity.document_sha is None:
            raise Refused("no_document")
        text = meta.get(AUDIENCE_KEY)
        if not isinstance(text, str):
            raise Refused("document_not_string")
        # The string as received is the one thing hashed: never parsed first, never serialised
        # again.
        if not _signs(identity.document_sha, text):
            raise Refused("document_not_signed")
        return read_document(text)

    def _admitted(
        self, tool: str, document: Document, signed_arguments: Callable[[], object]
    ) -> tuple[str, dict[str, JsonValue]] | None:
        """Whether `document` authorizes running `tool` on this server: for this server, in a
        place Daimon could read, the operation of the tool's registered kind, a write a person
        must approve approved on a card, and a write's signed arguments string the one its
        `op` signs (CONTRACT sections 4 and 5). A write gives that string and it parsed; a read
        gives None. The one check of the operation: `Door.call` and `Door.recheck` both make
        it."""
        if document.server != self.name:
            raise Refused("other_server")
        if isinstance(document.place, Unreadable):
            raise Refused("place_unreadable", retryable=document.place.retryable)
        kind, other = self._tools.get(tool), self._step_tools.get(tool)
        in_step = isinstance(document, StepDocument)
        if in_step:  # its tools record its outcome with their change; another's could land unseen
            kind, other = other, kind
        if kind is None:
            if other is None:
                raise Refused("unknown_tool")
            raise Refused("not_for_steps" if in_step else "needs_step")
        operation = document.operation
        match operation:
            case Read() | OwnerRead():
                if kind != "read":
                    raise Refused("needs_a_card")
                return None
            case CardWrite() | GateOff():
                if kind == "read":
                    raise Refused("wrong_operation")
                if may_run_under_sitting(kind):
                    raise Refused("needs_a_card")
                if isinstance(operation, GateOff) and kind == "needs_a_person":
                    raise Refused(
                        "needs_a_card", "this change needs a person to ask for it in chat"
                    )
            case FileGrantWrite():
                if not may_run_under_sitting(kind):
                    raise Refused("wrong_operation")

        if isinstance(document.caller, PersonalCaller) and tool not in self._personal_writes:
            raise Refused("needs_a_card", "a person's own client may not make this change here")
        text, arguments = self._approved(tool, operation.op, signed_arguments())
        if isinstance(operation, FileGrantWrite):
            file = arguments.get("file")
            if type(file) is not str or file != operation.file:
                raise Refused("other_file")
            now = self._clock()
            if not now - LEEWAY_S <= operation.until <= now + MAX_GRANT_S + LEEWAY_S:
                raise Refused("grant_ended")
        return text, arguments

    def _approved(self, tool: str, op: str, text: object) -> tuple[str, dict[str, JsonValue]]:
        """`text`, the `daimon/arguments` string a write's `op` signs for this server and tool,
        and it parsed as one strict JSON object (CONTRACT section 5)."""
        if not isinstance(text, str) or not _signs(op, f"{self.name}\n{tool}\n{text}"):
            raise Refused("different_call")
        try:
            arguments = strict_json(text)
        except ValueError:
            arguments = None
        if not isinstance(arguments, dict):
            raise Refused("different_call", "the approved arguments are not one JSON object")
        return text, arguments

    async def erasure(self, credential: str, body: bytes) -> Erasure:
        """The erasure request on `POST /daimon/v1/erasure`; `Refused` at stage `door` (answer
        401) unless its token is for erasure, signs exactly these body bytes and names the same
        operation, and the body is a version 1 request with a `request_id`. `body` is the exact
        request body as `bytes`; anything else is refused (`erasure_malformed`) before the
        token is read."""
        if type(body) is not bytes:
            raise Refused("erasure_malformed", "the erasure body is not bytes")
        token = await self._erasure_token(credential)
        return _checked_erasure(token, body)

    async def step_question(self, credential: str, body: bytes) -> Step:
        """The attempt that `POST /daimon/v1/step-outcome` asks about; `Refused` at stage `door`
        (answer 401) unless its token is for this route and workspace and signs exactly these
        bytes. In ONE transaction, answer what you recorded for its `step`, or close its
        `generation` and every lower one of that `step`, so a late call from them is refused. The
        result is the step's, not the attempt's. One whose `item` is not your row's is refused.
        Every path and replica under your name and issuer answers from the same rows."""
        if type(body) is not bytes:
            raise Refused("question_malformed", "the question is not bytes")
        claims = self._signed_claims(credential)
        if claims.get("purpose") != "step_outcome":
            raise Refused("other_route")
        if claims.keys() != _QUESTION_CLAIMS:
            raise Refused("bad_token", "the token's claims are not the ones of this route")
        workspace, body_sha = claims["ws"], claims["body_sha"]
        if not isinstance(workspace, str) or not isinstance(body_sha, str):
            raise Refused("bad_token", "the token's workspace and body digest are not strings")
        token = self._common(claims)
        if workspace != self.workspace:
            raise Refused("other_workspace")
        await self._spend(token)
        if not _same(body_sha, _b64(hashlib.sha256(body).digest())):
            raise Refused("question_malformed", "the question is not the one that was signed")
        try:
            asked = strict_json(body.decode("utf-8"))
            if (
                not isinstance(asked, dict)
                or asked.keys() != {"v", "step"}
                or type(asked["v"]) is not int
                or asked["v"] != 1
            ):
                raise ValueError
            return read_step(asked["step"])
        except ValueError:
            raise Refused("question_malformed") from None

    def _signed_claims(self, credential: str) -> dict[str, JsonValue]:
        """The claims of the token in `credential`: its header and signature checked and its
        claims read strictly, for neither route in particular."""
        found = _CREDENTIAL.fullmatch(credential) if type(credential) is str else None
        if found is None:
            raise Refused("bad_token", "the credential is not one bearer token")
        if not all(_canonical(part) for part in found.groups()):
            raise Refused("bad_token", "the token is not written in its one base64url form")
        raw = ".".join(found.groups())
        try:
            # The header is read with the door's own strict JSON reader before any signature is
            # checked: exactly `alg` EdDSA, `typ` JWT and `kid`.
            header = strict_json(base64url_decode(found[1]).decode("utf-8"))
            if not isinstance(header, dict) or not header.keys() <= _HEADER:
                raise Refused("bad_token", "the token's header is not EdDSA, JWT and a key id")
            if header.get("alg") != "EdDSA" or header.get("typ") != "JWT":
                raise Refused("bad_token", "the token's header is not EdDSA, JWT and a key id")
            kid = header.get("kid", "")
            if not isinstance(kid, str):
                raise Refused("bad_token", "the token's key id is not a string")
            key = self._keys.get(kid)
            if key is None:
                raise Refused("unknown_key")
            # The signature and the algorithm only (never the one the token names); the claims
            # are read below with the door's own strict JSON reader and checked on its clock.
            signed = jwt.PyJWS().decode(raw, key, algorithms=["EdDSA"])  # pyright: ignore[reportUnknownMemberType]  # PyJWS types its **kwargs as nothing
            claims = strict_json(cast("bytes", signed).decode("utf-8"))
        except (jwt.PyJWTError, binascii.Error, UnicodeDecodeError, ValueError):
            raise Refused("bad_token") from None
        if not isinstance(claims, dict):
            raise Refused("bad_token")
        return claims

    def _common(self, claims: dict[str, JsonValue]) -> _Token:
        """The claims every token has, checked: this issuer, this server as the audience, an
        id, and whole-second times that hold now and span at most `MAX_LIFETIME_S`. A time
        outside the window is `expired` whatever the lifetime. Spends nothing."""
        issued_at, expires_at, token_id = claims["iat"], claims["exp"], claims["jti"]
        if claims["iss"] != self._issuer or claims["aud"] != self.name:
            raise Refused("bad_token", "the token is from another issuer or for another server")
        if type(issued_at) is not int or type(expires_at) is not int:
            raise Refused("bad_token", "the token's times are not whole seconds")
        if not isinstance(token_id, str) or not token_id:
            raise Refused("bad_token", "the token has no id")
        now = self._clock()
        if expires_at + LEEWAY_S < now or issued_at - LEEWAY_S > now:
            raise Refused("expired")
        if expires_at <= issued_at:
            raise Refused("bad_token", "the token expires before it is issued")
        if expires_at - issued_at > MAX_LIFETIME_S:
            raise Refused("lives_too_long")
        return _Token(token_id, expires_at)

    async def _spend(self, token: _Token) -> None:
        """The token's one use. The checks before it accept the token until `exp` and the
        leeway: its id is kept that long. Called last, once every check passed."""
        if not await self._spent.spend(token.token_id, token.expires_at + LEEWAY_S):
            raise Refused("already_used")

    async def _mcp_token(self, credential: str, method: str) -> Identity:
        """A token on the MCP route for `method`: its claim set, `aud_sha` on the exact
        `tools/call` only, and the served workspace; its id spent last."""
        claims = self._signed_claims(credential)
        if claims.get("purpose") is not None:
            raise Refused("other_route")
        if not _MCP_CLAIMS <= claims.keys() <= _MCP_CLAIMS | {"aud_sha"}:
            raise Refused("bad_token", "the token's claims are not the ones of the MCP route")
        document_sha: str | None = None
        if "aud_sha" in claims:
            given_sha = claims["aud_sha"]
            if not isinstance(given_sha, str):
                raise Refused("bad_token", "the token's document hash is not a string")
            if method != _TOOL_CALL:
                raise Refused("bad_token", "only a tools/call token signs an audience document")
            document_sha = given_sha
        workspace = claims["ws"]
        if not isinstance(workspace, str):
            raise Refused("bad_token", "the token's workspace is not a string")
        token = self._common(claims)
        if workspace != self.workspace:
            raise Refused("other_workspace")
        await self._spend(token)
        return Identity(token.token_id, self._issuer, token.expires_at, document_sha)

    async def _erasure_token(self, credential: str) -> _ErasureToken:
        """A token on the erasure route: its claim set, with the operation and the body digest
        it signs; its id spent last. It names no workspace (CONTRACT section 8)."""
        claims = self._signed_claims(credential)
        if claims.get("purpose") != "erasure":
            raise Refused("other_route")
        if claims.keys() != _ERASURE_CLAIMS:
            raise Refused("bad_token", "the token's claims are not the ones of the erasure route")
        op, body_sha = claims["op"], claims["body_sha"]
        if not isinstance(op, str) or not isinstance(body_sha, str):
            raise Refused("bad_token", "the token's operation and body digest are not strings")
        await self._spend(self._common(claims))
        return _ErasureToken(op, body_sha)


def _checked_erasure(token: _ErasureToken, body: bytes) -> Erasure:
    """The erasure request `body`, which `token` signs, naming the token's operation."""
    if not _same(token.body_sha, _b64(hashlib.sha256(body).digest())):
        raise Refused("erasure_body_differs")
    request = _erasure_request(body)
    if token.op != request.op:
        raise Refused("erasure_malformed", "the token and the body name different operations")
    return request


def _own_arguments(params: Mapping[str, object]) -> dict[str, JsonValue]:
    """A read's own arguments: one JSON object, `{}` when there are none."""
    try:
        given = json_value(params.get("arguments"))
    except ValueError:
        raise Refused("bad_call") from None
    arguments = {} if given is None else given
    if not isinstance(arguments, dict):  # MCP's `arguments` is an object
        raise Refused("bad_call")
    return arguments


def _erasure_request(body: bytes) -> Erasure:
    """The erasure body (CONTRACT section 8), or `Refused` (`erasure_malformed`)."""
    try:
        request = strict_json(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise Refused("erasure_malformed", "the erasure request is not JSON") from None
    if not isinstance(request, dict) or not isinstance(person := request.get("person"), dict):
        raise Refused("erasure_malformed", "the erasure request names no person")
    version, op, request_id = request.get("v"), request.get("op"), request.get("request_id")
    if type(version) is not int or version != 1 or (op != "preview" and op != "erase"):
        raise Refused("erasure_malformed", "the erasure request is not one this server reads")
    if not isinstance(request_id, str) or not request_id.strip():
        raise Refused("erasure_malformed", "the erasure request has no request id")
    account_id = person.get("account_id")
    if not (account_id is None or isinstance(account_id, str)):
        raise Refused("erasure_malformed", "the erasure request's account_id is not a string")
    return Erasure(
        op="preview" if op == "preview" else "erase",
        request_id=request_id,
        account_id=account_id,
        chat_users=tuple(_chat_user(user) for user in _list(person, "chat_users")),
        emails=_texts(person, "emails"),
        github_ids=_texts(person, "github_ids"),
    )


def _list(person: dict[str, JsonValue], key: str) -> list[JsonValue]:
    value = person.get(key)
    if value is None:
        return []
    if not isinstance(value, list):
        raise Refused("erasure_malformed", f"the erasure request's {key} is not a list")
    return value


def _texts(person: dict[str, JsonValue], key: str) -> tuple[str, ...]:
    values = _list(person, key)
    if not all(isinstance(value, str) for value in values):
        raise Refused("erasure_malformed", f"the erasure request's {key} are not strings")
    return tuple(cast("list[str]", values))


def _chat_user(user: JsonValue) -> Mapping[str, str]:
    """A chat user: `platform`, `user_id` and, when given, `workspace`, each a string."""
    if not isinstance(user, dict):
        raise Refused("erasure_malformed", "a chat user of the erasure request is not an object")
    found = {key: user[key] for key in ("platform", "workspace", "user_id") if key in user}
    if "platform" not in found or "user_id" not in found:
        raise Refused("erasure_malformed", "a chat user needs a platform and a user_id")
    if not all(isinstance(value, str) for value in found.values()):
        raise Refused("erasure_malformed", "a chat user's ids must be strings")
    return MappingProxyType(cast("dict[str, str]", found))


def _signs(signed_digest: object, text: str) -> bool:
    """Whether `signed_digest` is the digest of `text`. A text with a lone surrogate has no UTF-8
    bytes, so nothing signed it."""
    try:
        expected = digest(text)
    except UnicodeEncodeError:
        return False
    return _same(signed_digest, expected)


def _same(digest: object, expected: str) -> bool:
    """`digest` is the string `expected`, compared in constant time (which takes ASCII only)."""
    return isinstance(digest, str) and digest.isascii() and hmac.compare_digest(digest, expected)


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _canonical(part: str) -> bool:
    """Whether `part` is the one unpadded base64url form of the bytes it decodes to: a last
    character whose unused bits are set decodes to the same bytes, and is refused."""
    try:
        return _b64(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4))) == part
    except binascii.Error:
        return False


def digest(text: str) -> str:
    """base64url, no padding, of the SHA-256 of `text`'s UTF-8 bytes: `aud_sha` and `op`."""
    return _b64(hashlib.sha256(text.encode("utf-8")).digest())


_KEY: Final = re.compile(
    r"\s*(?:Public key \(JWK\):(?P<jwk>[^\r\n]*)\s*)?"
    r"(?P<pem>-----BEGIN PUBLIC KEY-----.*?-----END PUBLIC KEY-----)\s*",
    re.S,
)
"""One whole public key in a text of several: a PEM block, or the key as `daimon mcp
identity-public-key` prints it, its JWK on a labelled line and then its PEM block, with or without
whitespace between them."""


KEY_TEXT_REFUSED: Final = (
    "Daimon's public key could not be read. Paste exactly what `daimon mcp identity-public-key` "
    "prints, or only its PEM block, or only its JWK, with nothing else around it; during a key "
    "rotation, paste both keys one after the other, each as printed or as its PEM block (two "
    "JWKs alone go in one JSON list)."
)
"""The one error for key text that is not Daimon's public keys. It never quotes the text, and
carries no error of the reader's, which could."""


def _public_keys(text: str) -> list[object]:
    """Daimon's public keys in text, at least one, each an Ed25519 public key: a JWK or a JSON
    list of JWKs, alone; or whole public keys one after another, whitespace aside, each a PEM
    block or a printed JWK line and PEM block of the same key, in any mix (an old key and a new
    one during a rotation). A text that starts as JSON is read as JSON alone, PEM text inside it
    included. `ValueError` with `KEY_TEXT_REFUSED` otherwise."""
    keys: list[object]
    try:
        keys = _json_keys(text) if text.lstrip().startswith(("{", "[")) else _whole_keys(text)
    except (ValueError, TypeError, KeyError, jwt.PyJWTError, UnsupportedAlgorithm):
        keys = []  # refused below, outside this handler, so no error holding the text is chained
    if not keys or not all(isinstance(key, Ed25519PublicKey) for key in keys):
        raise ValueError(KEY_TEXT_REFUSED)
    return keys


def _json_keys(text: str) -> list[object]:
    given = strict_json(text)
    return [_jwk_key(jwk) for jwk in (given if isinstance(given, list) else [given])]


def _whole_keys(text: str) -> list[object]:
    keys: list[object] = []
    at = 0
    while at < len(text) and not text[at:].isspace():
        found = _KEY.match(text, at)
        if found is None:
            raise ValueError("text that is not a whole public key")
        key, printed = load_pem_public_key(found["pem"].encode()), found["jwk"]
        if printed is not None and not _same_key(_jwk_key(strict_json(printed)), key):
            raise ValueError("the printed JWK and PEM block are not one Ed25519 key")
        keys.append(key)
        at = found.end()
    return keys


def _jwk_key(jwk: JsonValue) -> object:
    """The key of one JWK object, its `x` in the one unpadded base64url spelling."""
    x = jwk.get("x") if isinstance(jwk, dict) else None
    if not (isinstance(x, str) and x.isascii() and _canonical(x)):
        raise ValueError("a JWK is an object whose x is base64url")
    return jwt.PyJWK.from_dict(cast("dict[str, object]", jwk), algorithm="EdDSA").key


def _same_key(one: object, other: object) -> bool:
    return (
        isinstance(one, Ed25519PublicKey)
        and isinstance(other, Ed25519PublicKey)
        and _raw(one) == _raw(other)
    )
