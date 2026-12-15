"""The checks every server behind Daimon's door makes, the same for every server: the token
(CONTRACT section 2), the audience document (sections 3 and 4), the proof of a write (sections 5
and 10) and the erasure request (section 8).

The common path is two calls: `Door.token` on every request gives the verified `Identity`, and
`Door.call` on every `tools/call` gives the verified `Call` (its audience and the arguments to run
on). `Door.audience` and `Door.write` are the two halves of `call`, for a framework that needs
them apart."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import re
import time
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, NewType, NoReturn, Protocol, cast

import jwt
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat, load_pem_public_key

from daimon_door._audience import CLOSED, Audience, JsonValue, json_value
from daimon_door._refused import Refused

MAX_LIFETIME_S: Final = 300
"""The most seconds between `iat` and `exp` a token may span (Daimon signs 120)."""
LEEWAY_S: Final = 5
"""The seconds a token is still accepted after its `exp`, and before its `iat`."""
AUDIENCE_KEY: Final = "daimon/audience"
ARGUMENTS_KEY: Final = "daimon/arguments"
UNCONFIRMED: Final[Mapping[str, str]] = MappingProxyType({"daimon/outcome": "unconfirmed"})
"""`_meta` of an error result whose write may have gone through: Daimon then says "Couldn't
confirm" and never sends the same write again by itself."""

VerifiedAudience = NewType("VerifiedAudience", Audience)
"""An `Audience` read from the document the call's token signed (`Door.audience`). A document
read without its token (`Audience.read`) is a plain `Audience`, which `Door.write` does not take."""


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
    """The token of one request, as `Door.token` verified it, its one use spent. `sub` names the
    person (`<platform>:<user id>`), None for the agent alone; `token_id` is the token's `jti`,
    fresh for every request (a request id for your logs). `claims` holds every claim as signed,
    read only. Who asked and where comes from the call's audience, never from here."""

    token_id: str
    issuer: str
    sub: str | None
    expires_at: float
    claims: Mapping[str, JsonValue]


@dataclass(frozen=True)
class Call:
    """One `tools/call`, as `Door.call` verified it. `audience` is Daimon's decision for it.
    `arguments` are what the tool runs on: for a write, exactly the approved arguments (whatever
    the call's own `arguments` held); for a read, the call's own. `writes` says which it is."""

    tool: str
    audience: VerifiedAudience
    arguments: dict[str, JsonValue]
    writes: bool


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
    return _b64(hashlib.sha256(key.public_bytes(Encoding.Raw, PublicFormat.Raw)).digest())[:16]


def write_result(
    text: str,
    *,
    outcome: Literal["done", "failed", "unconfirmed"] = "done",
    link: str | None = None,
) -> dict[str, JsonValue]:
    """A write's MCP tool result. Its text is a receipt only (ids, a status, the caller's own
    arguments), never data read from storage: Daimon delivers a write's answer whatever moved.
    `unconfirmed`: the write was sent and its outcome is not known. `link`: an address Daimon
    shows as "Open it" on a done card."""
    result: dict[str, JsonValue] = {
        "content": [{"type": "text", "text": text}],
        "isError": outcome != "done",
    }
    if outcome == "unconfirmed":
        result["_meta"] = dict(UNCONFIRMED)
    elif outcome == "done" and link is not None:
        result["_meta"] = {"daimon/link": link}
    return result


class Door:
    """The receiving side of Daimon's door for one server.

    `name` is the server's one registered name (the token's audience and the document's
    `server`). `keys` are Daimon's public keys: PEM blocks or JWKs as text, or key objects; hold
    two during a rotation. `spent` keeps each token id once (`SpentIds`). `writes` names every
    tool of the server that changes something, and `needs_a_person` those of them that run only
    on a person's press of a card: the same lists the server gives Daimon."""

    def __init__(
        self,
        name: str,
        keys: str | Iterable[Ed25519PublicKey],
        *,
        spent: SpentIds,
        writes: Collection[str],
        needs_a_person: Collection[str] = (),
        issuer: str = "daimon",
        clock: Callable[[], float] = time.time,
    ) -> None:
        for given, named in ((writes, "writes"), (needs_a_person, "needs_a_person")):
            if isinstance(given, str | bytes):
                raise TypeError(f"{named} takes a collection of tool names, not one string")
        held = _public_keys(keys) if isinstance(keys, str) else list(keys)
        if not name or not held:
            raise ValueError("a door needs the server's name and at least one of Daimon's keys")
        if stray := sorted(set(needs_a_person) - set(writes)):
            raise ValueError(f"needs_a_person must name writes: {', '.join(stray)}")
        self.name = name
        self.writes = frozenset(writes)
        self.needs_a_person = frozenset(needs_a_person)
        self._keys = {key_id(key): key for key in held}
        self._spent = spent
        self._issuer = issuer
        self._clock = clock

    async def token(self, credential: str) -> Identity:
        """The verified `Identity` of the token on this request, its one use spent; `Refused` at
        stage `door` otherwise. Call it on EVERY request, `initialize` and `tools/list` included.
        `credential` is the `Authorization` header or the bare token."""
        return await self._verified(credential, purpose=None)

    def call(self, identity: Identity, params: Mapping[str, object]) -> Call:
        """The verified `Call` of a `tools/call`, from its `params` (`name`, `arguments`,
        `_meta`). Call it on EVERY `tools/call`, before the tool reads anything. It checks the
        signed document and, for a tool in `writes`, the approval; a write then runs on exactly
        the approved arguments. `Refused` at stage `document` or `approval` otherwise."""
        tool, meta = params.get("name"), params.get("_meta")
        if not isinstance(tool, str):
            raise Refused("bad_call", "the call names no tool")
        if not (meta is None or isinstance(meta, Mapping)):
            raise Refused("bad_call", "the call's _meta is not an object")
        meta = cast("Mapping[str, object] | None", meta)
        audience = self.audience(identity, meta)
        if tool in self.writes:
            # A write never reads `params.arguments`: the signed string replaces it (section 5).
            return Call(tool, audience, self.write(tool, audience, meta), writes=True)
        try:
            given = json_value(params.get("arguments"), "the call's arguments")
        except Refused:
            raise Refused("bad_call") from None
        arguments = {} if given is None else given
        if not isinstance(arguments, dict):  # MCP's `arguments` is an object
            raise Refused("bad_call")
        return Call(tool, audience, arguments, writes=False)

    def audience(self, identity: Identity, meta: Mapping[str, object] | None) -> VerifiedAudience:
        """The `Audience` of a `tools/call`, from its `params._meta` (the first half of `call`):
        `Refused` at stage `document` unless the document is exactly the string the token signed,
        for this server, naming the token's person, Spaces and policy revision. A token without
        `aud_sha` is the agent alone, the closed audience, whatever the call sends; so is a
        version this server does not know."""
        claims = identity.claims
        text = (meta or {}).get(AUDIENCE_KEY)
        signed = claims.get("aud_sha")
        if signed is None:
            return VerifiedAudience(CLOSED)
        if not isinstance(text, str):
            raise Refused("document_not_string")
        # The string as received is the one thing hashed: it is never parsed first, and never
        # serialised again.
        if not _signs(signed, text):
            raise Refused("document_not_signed")
        try:
            document = _strict_json(text)
        except ValueError:
            raise Refused("document_unreadable", "the audience document is not JSON") from None
        if not isinstance(document, dict):
            raise Refused("document_unreadable", "the audience document is not an object")
        version = document.get("v")
        if type(version) is not int or version != 1:
            # Section 3: a version this reader does not know is closed; it does not guess where
            # that version keeps the fields the checks below compare.
            return VerifiedAudience(CLOSED)
        signed_for = _SignedFor.of(document)
        if signed_for.server != self.name:
            raise Refused("other_server")
        if identity.sub is not None and identity.sub != signed_for.sub:
            raise Refused("other_person")
        if claims.get("spaces") != signed_for.space_names:
            raise Refused("other_spaces")
        if claims.get("policy_rev") != signed_for.policy_rev:
            raise Refused("other_policy_rev")
        return VerifiedAudience(Audience.read(document))

    def write(
        self, tool: str, audience: VerifiedAudience, meta: Mapping[str, object] | None
    ) -> dict[str, JsonValue]:
        """The arguments a write runs on (the second half of `call`); `Refused` at stage
        `approval` when it must not run.

        The proof must be one section 10 accepts (for a tool in `needs_a_person`, only a person's
        press of a card). Its `op` must be the digest of this server, this tool and the
        `daimon/arguments` string, which is then parsed (one JSON object, no repeated key, no NaN)
        and REPLACES whatever `params.arguments` held: the tool runs on exactly what was
        approved."""
        proof = audience.proof
        refused = Refused.of_proof(
            proof.kind,
            proof.by,
            attended=audience.attended,
            placed=audience.placed,
            needs_a_person=tool in self.needs_a_person,
        )
        if refused is not None:
            raise refused
        text = (meta or {}).get(ARGUMENTS_KEY)
        if not isinstance(text, str) or not _signs(proof.op, f"{self.name}\n{tool}\n{text}"):
            raise Refused("different_call")
        try:
            arguments = _strict_json(text)
        except ValueError:
            arguments = None
        if not isinstance(arguments, dict):
            raise Refused("different_call", "the approved arguments are not one JSON object")
        return arguments

    async def erasure(self, credential: str, body: bytes) -> Erasure:
        """The erasure request on `POST /daimon/v1/erasure`; `Refused` at stage `door` (answer
        401) unless its token is for erasure, signs exactly these body bytes and names the same
        operation, and the body is a version 1 request with a `request_id`."""
        claims = (await self._verified(credential, purpose="erasure")).claims
        if not _same(claims.get("body_sha"), _b64(hashlib.sha256(body).digest())):
            raise Refused("erasure_body_differs")
        request = _erasure_request(body)
        if claims.get("op") != request.op:
            raise Refused("erasure_malformed", "the token and the body name different operations")
        return request

    async def _verified(self, credential: str, *, purpose: Literal["erasure"] | None) -> Identity:
        scheme, _, rest = credential.strip().partition(" ")
        raw = rest.strip() if scheme.lower() == "bearer" else credential.strip()
        if not raw.isascii():  # a JWT is base64url and dots; PyJWT cannot encode a lone surrogate
            raise Refused("bad_token")
        try:
            kid = jwt.get_unverified_header(raw).get("kid")
            key = self._keys.get(kid) if isinstance(kid, str) else None
            if key is None:
                raise Refused("unknown_key")
            # PyJWT checks the signature, the algorithm, the issuer (equal, never a substring:
            # 2.10.1 and later), the audience (`strict_aud`: one string, equal) and that the
            # claims are present. Its time checks are switched off (`verify_exp`, `verify_iat`
            # and `verify_nbf` False) because it reads only this machine's clock: `exp`, `iat`
            # and `nbf` are checked below on the door's clock, the one that also decides how long
            # the token's id is kept. Daimon signs no `nbf`; one that a token carries is honoured
            # (RFC 7519, which the contract's "Standard" claims follow), with `iat`'s leeway.
            claims = jwt.decode(
                raw,
                key,
                algorithms=["EdDSA"],  # never the algorithm the token names
                audience=self.name,
                issuer=self._issuer,
                options={
                    "require": ["exp", "iat", "iss", "aud", "jti"],
                    "strict_aud": True,
                    "verify_exp": False,
                    "verify_iat": False,
                    "verify_nbf": False,
                },
            )
        except jwt.PyJWTError:
            raise Refused("bad_token") from None
        expires_at, issued_at, token_id = claims["exp"], claims["iat"], claims["jti"]
        not_before, sub = claims.get("nbf", issued_at), claims.get("sub")
        if not (_seconds(expires_at) and _seconds(issued_at) and _seconds(not_before)):
            raise Refused("bad_token", "the token's times are not numbers")
        if not isinstance(token_id, str) or not token_id:
            raise Refused("bad_token", "the token has no id")
        if not (sub is None or isinstance(sub, str)):
            raise Refused("bad_token")
        now = self._clock()
        if expires_at + LEEWAY_S < now or max(issued_at, not_before) - LEEWAY_S > now:
            raise Refused("expired")
        if expires_at - issued_at > MAX_LIFETIME_S:
            raise Refused("lives_too_long")
        if claims.get("purpose") != purpose:
            raise Refused("other_route")
        # The check above accepts this token until `exp` and the leeway: its id is kept until the
        # first whole second at or after that.
        if not await self._spent.spend(token_id, math.ceil(expires_at + LEEWAY_S)):
            raise Refused("already_used")
        # PyJWT parsed the claims from JSON, so every value is a JSON value.
        signed = cast("dict[str, JsonValue]", claims)
        return Identity(token_id, self._issuer, sub, expires_at, MappingProxyType(signed))


@dataclass(frozen=True)
class _SignedFor:
    """What a version 1 document says it was made for, read before its fields' types are checked:
    the token must name the same. A field of the wrong shape reads as nothing, so the comparison
    refuses it."""

    server: object
    sub: object
    space_names: list[object]
    policy_rev: object

    @classmethod
    def of(cls, document: dict[str, JsonValue]) -> _SignedFor:
        person = document.get("person")
        spaces = document.get("spaces")
        return cls(
            server=document.get("server"),
            sub=person.get("sub") if isinstance(person, dict) else None,
            space_names=[
                space.get("name") if isinstance(space, dict) else None
                for space in (spaces if isinstance(spaces, list) else [])
            ],
            policy_rev=document.get("policy_rev"),
        )


def _erasure_request(body: bytes) -> Erasure:
    """The erasure body (CONTRACT section 8), or `Refused` (`erasure_malformed`)."""
    try:
        request = _strict_json(body.decode("utf-8"))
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


def _seconds(value: object) -> bool:
    """A JWT time: a finite number of seconds (RFC 7519's NumericDate), never a boolean. An
    integer of any size is finite (and compares exactly); a float may be NaN or infinite, which
    Python's JSON reads from `NaN`, `Infinity` or `1e400`."""
    if isinstance(value, bool):
        return False
    return isinstance(value, int) or (isinstance(value, float) and math.isfinite(value))


def _signs(digest: object, text: str) -> bool:
    """Whether `digest` is the `_digest` of `text`. A text with a lone surrogate has no UTF-8
    bytes, so nothing signed it."""
    try:
        expected = _digest(text)
    except UnicodeEncodeError:
        return False
    return _same(digest, expected)


def _same(digest: object, expected: str) -> bool:
    """`digest` is the string `expected`, compared in constant time (which takes ASCII only)."""
    return isinstance(digest, str) and digest.isascii() and hmac.compare_digest(digest, expected)


def _strict_json(text: str) -> JsonValue:
    """`text` as JSON with one meaning in every language: no repeated key, no NaN or Infinity.
    Raises `ValueError` otherwise (a nesting too deep to read included)."""
    try:
        return json.loads(text, object_pairs_hook=_no_repeats, parse_constant=_no_constant)
    except RecursionError:
        raise ValueError("nested too deep") from None


def _no_repeats(pairs: list[tuple[str, JsonValue]]) -> dict[str, JsonValue]:
    found = dict(pairs)
    if len(found) != len(pairs):
        raise ValueError("a repeated key")
    return found


def _no_constant(name: str) -> NoReturn:
    raise ValueError(f"{name} has no single meaning")


def _b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _digest(text: str) -> str:
    """base64url, no padding, of the SHA-256 of `text`'s UTF-8 bytes: `aud_sha` and `op`."""
    return _b64(hashlib.sha256(text.encode("utf-8")).digest())


_PEM: Final = re.compile(r"-----BEGIN PUBLIC KEY-----.*?-----END PUBLIC KEY-----", re.S)


def _public_keys(text: str) -> list[Ed25519PublicKey]:
    """Daimon's public keys as `daimon mcp identity-public-key` prints them: PEM blocks one after
    another, or one JWK, or a JSON list of JWKs."""
    loaded: list[object]
    try:
        if "-----BEGIN" in text:
            loaded = [load_pem_public_key(block.encode()) for block in _PEM.findall(text)]
        else:
            given = json.loads(text)
            jwks = cast("list[dict[str, object]]", given if isinstance(given, list) else [given])
            loaded = [jwt.PyJWK.from_dict(dict(jwk), algorithm="EdDSA").key for jwk in jwks]
    except (ValueError, TypeError, KeyError, jwt.PyJWTError):
        raise ValueError("Daimon's public key is not a PEM public key or a JWK") from None
    keys = [key for key in loaded if isinstance(key, Ed25519PublicKey)]
    if len(keys) != len(loaded):
        raise ValueError("Daimon's public key is not an Ed25519 key")
    return keys
