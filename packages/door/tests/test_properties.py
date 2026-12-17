"""The rules a receiver must never get wrong, each against an expected result worked out from the
contract's words, never from the package: a token or a document changed in any way never
verifies; a token is for one route, one server and one workspace, and its id is accepted once
and kept exactly as long as its token could be accepted; a tool call carries a signed version-2
document, and a document that breaks the contract never reaches a tool; an operation runs only
on a tool registered for it; a card write runs only for exactly this call and only on the signed
arguments; and anything received either reads or is refused with a code, never another error."""

from __future__ import annotations

import asyncio
import base64
import dataclasses
import hashlib
import inspect
import itertools
import json
import sys
import traceback
import uuid
from collections import deque
from collections.abc import Callable
from types import MappingProxyType, SimpleNamespace
from typing import Any, NamedTuple, NoReturn, get_args

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.asymmetric.types import PrivateKeyTypes
from cryptography.hazmat.primitives.asymmetric.x25519 import X25519PrivateKey
from cryptography.hazmat.primitives.serialization import (
    Encoding,
    NoEncryption,
    PrivateFormat,
    PublicFormat,
)
from daimon_door import (
    Call,
    Code,
    Door,
    Erasure,
    Identity,
    MemorySpentIds,
    Person,
    Refused,
    SpentIds,
    Stage,
    _door,
    _json,
    key_id,
    request_method,
    write_result,
)
from hypothesis import assume, example, given
from hypothesis import strategies as st

from .support import BREAKS, JSON, NAME, Drawn, documents, text_of

WORKSPACE = "chat:workspace-1"
KEY = Ed25519PrivateKey.generate()
OTHER = Ed25519PrivateKey.generate()
KID = key_id(KEY.public_key())
NOW = 1_800_000_000
LEEWAY = 5
"""The seconds of leeway the contract states (section 2)."""
READS = {"records_search"}
WRITES = {"records_add", "records_share"}
NEEDS_A_PERSON = {"records_share"}
"""A write only a person asking in chat may approve: a card, never a write without one."""
ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
NO_EMAIL = {"account": ACCOUNT, "email": None, "email_how": None, "github_id": None}
TOOL_CALL = "tools/call"
ABSENT = object()
"""A member left out."""
LIMIT = sys.get_int_max_str_digits()
"""The most digits this interpreter reads an integer with; 0 when the limit is off."""


STAGES: dict[Code, Stage] = {
    # Section 4, the token, and section 8, the erasure request: HTTP 401.
    "unknown_key": "door",
    "bad_token": "door",
    "expired": "door",
    "lives_too_long": "door",
    "other_route": "door",
    "other_workspace": "door",
    "already_used": "door",
    "erasure_body_differs": "door",
    "erasure_malformed": "door",
    # Section 4, the call and its document: an error result.
    "bad_call": "document",
    "no_document": "document",
    "document_not_string": "document",
    "document_not_signed": "document",
    "unknown_version": "document",
    "document_unreadable": "document",
    "other_server": "document",
    "place_unreadable": "document",
    "unknown_tool": "document",
    "wrong_operation": "document",
    # Section 5, a write without its approval: an error result that says nothing changed.
    "needs_a_card": "approval",
    "different_call": "approval",
}
"""Where each refusal happens, and so how a server answers it, from the steps of section 4."""


def b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def digest(text: str) -> str:
    return b64(hashlib.sha256(text.encode()).digest())


def door(
    spent: SpentIds | None = None, keys: str | list[Any] | None = None, *, now: float = NOW
) -> Door:
    return Door(
        NAME,
        keys or [KEY.public_key()],
        workspace=WORKSPACE,
        spent=spent or MemorySpentIds(lambda: now),
        reads=READS,
        writes=WRITES,
        needs_a_person=NEEDS_A_PERSON,
        clock=lambda: now,
    )


def claims(**change: Any) -> dict[str, Any]:
    """The claims of a valid MCP-route token without a document; `change` replaces."""
    return {
        "iss": "daimon",
        "aud": NAME,
        "iat": NOW,
        "exp": NOW + 120,
        "jti": uuid.uuid4().hex,
        "ws": WORKSPACE,
        **change,
    }


def sign(
    text: str | None = None,
    *,
    key: Ed25519PrivateKey = KEY,
    drop: tuple[str, ...] = (),
    headers: dict[str, Any] | None = None,
    **change: Any,
) -> str:
    """A token as section 2 says Daimon signs one, for the document `text` when given; `change`
    replaces claims, `drop` removes them."""
    signs = {} if text is None else {"aud_sha": digest(text)}
    payload = {k: v for k, v in claims(**(signs | change)).items() if k not in drop}
    # PyJWT writes `alg` and `typ`; a header given as None is left out.
    header = {"kid": key_id(key.public_key())} | (headers or {})
    # Signed over the claims' JSON as given, so a claim PyJWT would not make can be signed too.
    return jwt.PyJWS().encode(json.dumps(payload).encode(), key, algorithm="EdDSA", headers=header)


def sign_raw(header: str | bytes, payload: dict[str, Any] | str | bytes) -> str:
    """A token over exactly the header `header` and the claims `payload` (text or bytes as given,
    a dict as its JSON), signed with `KEY`."""
    parts = [json.dumps(part) if isinstance(part, dict) else part for part in (header, payload)]
    raw = [part.encode() if isinstance(part, str) else part for part in parts]
    signing_input = f"{b64(raw[0])}.{b64(raw[1])}"
    return f"{signing_input}.{b64(KEY.sign(signing_input.encode()))}"


HEADER = f'{{"alg":"EdDSA","typ":"JWT","kid":"{KID}"}}'
"""A valid header's text, for `KEY`."""


def sign_erasure(body: bytes, drop: tuple[str, ...] = (), **change: Any) -> str:
    """A token for the erasure route signing `body`; `change` replaces claims, `drop` removes."""
    erasure = {"purpose": "erasure", "op": "erase", "body_sha": b64(hashlib.sha256(body).digest())}
    return sign(drop=(*drop, *(() if "ws" in change else ("ws",))), **{**erasure, **change})


def erase_body(**change: Any) -> bytes:
    """A version-1 erase request with `change` (`ABSENT` leaves a member out)."""
    request = {"v": 1, "op": "erase", "request_id": "r-1", "person": {}, **change}
    return json.dumps({k: v for k, v in request.items() if v is not ABSENT}).encode()


ERASE_BODY = erase_body()
ERASE_TOKEN = sign_erasure(ERASE_BODY)
"""A valid erasure token for `ERASE_BODY`."""


def other_spelling(token: str) -> str:
    """`token` with its signature's last character replaced by the one character that decodes to
    the same bytes: 64 bytes are 86 base64url characters, the last carrying two unused bits."""
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    return token[:-1] + alphabet[alphabet.index(token[-1]) ^ 1]


def identity_of(token: str, *, now: float = NOW, method: str = TOOL_CALL) -> Identity:
    return asyncio.run(door(now=now).token(token, method))


class Recorded:
    """A spent-id store that records each id `Door` keeps, and refuses one it already kept."""

    def __init__(self) -> None:
        self.kept: list[tuple[str, int]] = []

    async def spend(self, token_id: str, retain_until: int) -> bool:
        if any(token_id == kept for kept, _ in self.kept):
            return False
        self.kept.append((token_id, retain_until))
        return True


class Refusal(NamedTuple):
    """What a refused request ends in: section 4's stage and code, whether trying again may help,
    and how many token ids the door kept while refusing it."""

    stage: Stage
    code: Code
    retryable: bool
    spent: int


def refused(code: Code, *, spent: int = 0, retryable: bool = False) -> Refusal:
    """The refusal section 4 gives `code`, with `spent` ids kept: 0 for a refused token, 1 when
    the token passed and a later step refused the request."""
    return Refusal(STAGES[code], code, retryable, spent)


Send = Callable[[Door], object]
"""A request sent through a door: `Door.call`'s result, or a request to await."""


def sent(
    send: Send,
    *,
    store: Recorded | None = None,
    keys: str | list[Any] | None = None,
    now: float = NOW,
) -> Refusal:
    """`send` through a door on `store` (a fresh one when None) at `now`: its refusal, and the
    ids the store kept for it. A request that is not refused fails here."""
    store = store or Recorded()
    before = len(store.kept)
    through = door(store, keys, now=now)
    with pytest.raises(Refused) as caught:
        result = send(through)
        if inspect.iscoroutine(result):
            asyncio.run(result)
    refusal = caught.value
    return Refusal(refusal.stage, refusal.code, refusal.retryable, len(store.kept) - before)


def on_mcp(token: object, method: object = TOOL_CALL) -> Send:
    """`token` on an MCP request for `method`."""
    return lambda d: d.token(token, method)


def on_erasure(token: object, body: object = ERASE_BODY) -> Send:
    """`token` on an erasure request with `body`."""
    return lambda d: d.erasure(token, body)


def on_call(token: str, params: dict[str, Any]) -> Send:
    """A `tools/call` as a server handles it: `token` checked, then `params` with the identity
    the door returned for this request."""

    async def send(d: Door) -> Call:
        return d.call(await d.token(token, TOOL_CALL), params)

    return send


def calling(text: str, tool: str = "records_search", **params: Any) -> Send:
    """A call of `tool` whose token signs the document `text`, sent with it as Daimon sends it;
    `meta` adds to its `_meta`, other `params` are the call's own."""
    meta = {"daimon/audience": text, **params.pop("meta", {})}
    return on_call(sign(text), {"name": tool, "_meta": meta, **params})


def wire(**change: Any) -> dict[str, Any]:
    """A valid document: a read in a room of the Space `alpha`."""
    return {
        "v": 2,
        "server": NAME,
        "caller": {
            "kind": "live",
            "person": dict(NO_EMAIL),
        },
        "operation": {"kind": "read"},
        "place": {
            "outcome": "placed",
            "kind": "space",
            "room": "room-1",
            "thread": None,
            "policy_rev": 3,
            "spaces": [{"name": "alpha", "standing": "member", "settings": {"folders": ["a"]}}],
            "history": {
                "rooms": ["chat:w:room-1"],
                "closed_threads": [],
                "open_threads": [],
                "unlisted_threads": "closed",
            },
            "all_readers_internal": False,
            "reader_emails": None,
            "own": None,
            "private_coverage": None,
        },
        **change,
    }


TEXT = text_of(wire())
VERSION_1 = text_of(wire(v=1))


UNATTENDED = {"kind": "unattended", "entry": "routine", "person": None}
"""A routine that names nobody, as every routine in a room does."""
PROOFS: dict[str, tuple[dict[str, Any], dict[str, Any]]] = {
    # How a write was approved: the caller, and the operation without its `op`.
    "card": (wire()["caller"], {"kind": "card_write", "id": "p-1"}),
    "operator": (wire()["caller"], {"kind": "gate_off", "by": "operator"}),
    "rule": (wire()["caller"], {"kind": "gate_off", "by": "rule"}),
    "admin": (wire()["caller"], {"kind": "gate_off", "by": "admin"}),
    "routine": (UNATTENDED, {"kind": "gate_off", "by": "routine"}),
}
"""Each way a write is approved: a person's card, or Daimon's approval without one, for a live
person by the operator's bypass, a saved allow or the approvals switch, or for a routine."""


def card(
    arguments: str = "{}",
    *,
    tool: str = "records_add",
    server: str = NAME,
    proof: str = "card",
    place: dict[str, Any] | None = None,
) -> str:
    """A document whose write, approved by `proof`, is for `arguments` on `tool` on `server`:
    its `op` is section 5's digest of the three."""
    caller, operation = PROOFS[proof]
    op = digest(f"{server}\n{tool}\n{arguments}")
    changed = {"place": place} if place else {}
    return text_of(wire(caller=caller, operation={**operation, "op": op}, **changed))


def dispatching(send: Send, ran: list[str]) -> Send:
    """`send` to a server that runs the tool a call names only once `Door.call` verified it,
    recording each tool it runs in `ran`."""

    async def server(d: Door) -> Call:
        result = send(d)
        call = await result if inspect.iscoroutine(result) else result
        assert isinstance(call, Call)
        ran.append(call.tool)
        return call

    return server


def run_tool(text: str, tool: str = "records_search", **params: Any) -> tuple[Call, list[str]]:
    """The call sent as Daimon sends it (`calling`) to that server: the verified call and the
    tools that ran."""
    ran: list[str] = []
    call = run(dispatching(calling(text, tool, **params), ran))
    assert isinstance(call, Call)
    return call, ran


# --- the token -------------------------------------------------------------------------------


@given(st.data())
def test_a_token_changed_in_any_byte_is_never_accepted(data: st.DataObject) -> None:
    """Oracle: only the token Daimon signed verifies. Any byte of its header, claims or
    signature changed is refused at the door."""
    parts = sign(TEXT).split(".")
    which = data.draw(st.integers(0, 2))
    raw = bytearray(base64.urlsafe_b64decode(parts[which] + "=" * (-len(parts[which]) % 4)))
    raw[data.draw(st.integers(0, len(raw) - 1))] ^= data.draw(st.integers(1, 255))
    parts[which] = b64(bytes(raw))
    refusal = sent(on_mcp(".".join(parts)))
    assert (refusal.stage, refusal.retryable, refusal.spent) == ("door", False, 0)


ANY_CHARACTER = st.characters(exclude_categories=()) | st.characters(categories=["Cs"])
"""Every code point, lone surrogates included and drawn often: Hypothesis's default text has
none, and a lone surrogate is a string Python cannot encode as UTF-8."""
DEEP = 100_000
NESTED = [("[" * DEEP + "]" * DEEP).encode(), ('{"a":' * DEEP + "1" + "}" * DEEP).encode()]
"""JSON nested 100,000 deep, an array and an object. Whether Python's reader reads it depends on
the machine's stack; read or not, it must be refused."""
NESTED_TOKENS = [
    *(f"{b64(nested)}.e30.AA" for nested in NESTED),
    *(
        jwt.PyJWS().encode(nested, KEY, algorithm="EdDSA", headers={"kid": KID})
        for nested in NESTED
    ),
]
"""A deeply nested header, which is read before any signature is checked, and a deeply nested
signed payload, which is read after."""


@example(NESTED_TOKENS[0])
@example(NESTED_TOKENS[1])
@example(NESTED_TOKENS[2])
@example(NESTED_TOKENS[3])
@given(
    st.text(ANY_CHARACTER, max_size=300)
    | st.builds(
        lambda head, tail: head + tail,
        st.sampled_from(["Bearer ", "bearer "]),
        st.text(ANY_CHARACTER),
    )
)
def test_any_credential_is_verified_or_refused_at_the_door_never_another_error(text: str) -> None:
    """Oracle: section 4 answers a bad token with a refusal at the door. The text is any string,
    or a bearer header with any string. Always tried too: `NESTED_TOKENS`."""
    try:
        identity_of(text)
    except Refused as caught:
        assert caught.stage == "door", caught.code


@given(at=st.integers(0), character=ANY_CHARACTER)
def test_a_token_with_one_character_replaced_is_refused_at_the_door(
    at: int, character: str
) -> None:
    """Oracle: section 2, each part in its one canonical encoding. Any character of the token
    Daimon signed replaced by another, a dot or a last character included, is refused."""
    token = sign()
    at %= len(token)
    assume(character != token[at])
    changed = token[:at] + character + token[at + 1 :]
    refusal = sent(on_mcp(changed))
    assert (refusal.stage, refusal.retryable, refusal.spent) == ("door", False, 0)


TOKEN_RULES: dict[str, tuple[Callable[[], str], Code]] = {
    # The credential: one token, bare or after one `Bearer` and ASCII spaces, nothing else.
    "empty": (lambda: "", "bad_token"),
    "blank": (lambda: "   ", "bad_token"),
    "bearer-alone": (lambda: "Bearer", "bad_token"),
    "bearer-and-a-space": (lambda: "Bearer ", "bad_token"),
    "basic-scheme": (lambda: f"Basic {sign()}", "bad_token"),
    "bearer-twice": (lambda: f"Bearer Bearer {sign()}", "bad_token"),
    "tab-after-bearer": (lambda: f"Bearer\t{sign()}", "bad_token"),
    "newline-after": (lambda: f"{sign()}\n", "bad_token"),
    "no-break-space-before": (lambda: f"\u00a0{sign()}", "bad_token"),
    "nul-after": (lambda: f"{sign()}\x00", "bad_token"),
    "a-second-word": (lambda: f"{sign()} more", "bad_token"),
    "a-fourth-part": (lambda: f"{sign()}.more", "bad_token"),
    "space-inside": (lambda: sign().replace(".", ". ", 1), "bad_token"),
    "non-ascii-inside": (lambda: sign().replace(".", "\u00e9.", 1), "bad_token"),
    "two-parts": (lambda: sign().rsplit(".", 1)[0], "bad_token"),
    "empty-header-part": (lambda: "." + sign().split(".", 1)[1], "bad_token"),
    "padding": (lambda: sign().replace(".", "=.", 1), "bad_token"),
    "other-spelling": (lambda: other_spelling(sign()), "bad_token"),
    # The header: read before any signature is checked.
    "header-not-utf-8": (lambda: sign_raw(b"\xff", claims()), "bad_token"),
    "header-not-json": (lambda: sign_raw("not json", claims()), "bad_token"),
    "unknown-key": (lambda: sign(key=OTHER), "unknown_key"),
    "no-key-id": (lambda: sign_raw('{"alg":"EdDSA","typ":"JWT"}', claims()), "unknown_key"),
    "empty-key-id": (
        lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":""}', claims()),
        "unknown_key",
    ),
    "null-key-id": (
        lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":null}', claims()),
        "bad_token",
    ),
    "no-alg": (lambda: sign_raw(HEADER.replace('"alg":"EdDSA",', ""), claims()), "bad_token"),
    # A key the server holds, and a signature that is not its own.
    "another-signature": (lambda: sign().rsplit(".", 1)[0] + "." + b64(bytes(64)), "bad_token"),
    # The signed claims: UTF-8 JSON, one object, each key once.
    "claims-not-utf-8": (lambda: sign_raw(HEADER, b"\xff"), "bad_token"),
    "claims-not-json": (lambda: sign_raw(HEADER, "not json"), "bad_token"),
    "claims-a-list": (lambda: sign_raw(HEADER, "[]"), "bad_token"),
    "claims-repeated-key": (
        lambda: sign_raw(HEADER, json.dumps(claims())[:-1] + ',"jti":"again"}'),
        "bad_token",
    ),
    # The header is exactly `alg` (EdDSA), `typ` (JWT) and `kid`, read as strict JSON.
    "no-typ": (lambda: sign(headers={"typ": None}), "bad_token"),
    "other-typ": (lambda: sign(headers={"typ": "at+jwt"}), "bad_token"),
    "other-alg": (lambda: sign_raw(HEADER.replace("EdDSA", "HS256"), claims()), "bad_token"),
    "extra-header-field": (lambda: sign(headers={"cty": "JWT"}), "bad_token"),
    "key-id-number": (
        lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":7}', claims()),
        "bad_token",
    ),
    "header-repeated-key": (
        lambda: sign_raw(HEADER.replace('"typ":"JWT"', '"typ":"JWT","typ":"JWT"'), claims()),
        "bad_token",
    ),
    "header-a-list": (lambda: sign_raw("[]", claims()), "bad_token"),
    # The issuer and the audience are compared whole, never as a substring or a list.
    "other-issuer": (lambda: sign(iss="someone"), "bad_token"),
    "issuer-substring": (lambda: sign(iss="dai"), "bad_token"),
    "empty-issuer": (lambda: sign(iss=""), "bad_token"),
    "issuer-list": (lambda: sign(iss=["daimon"]), "bad_token"),
    "other-audience": (lambda: sign(aud="another-server"), "bad_token"),
    "audience-list": (lambda: sign(aud=[NAME]), "bad_token"),
    "empty-id": (lambda: sign(jti=""), "bad_token"),
    "id-number": (lambda: sign(jti=7), "bad_token"),
    "workspace-number": (lambda: sign(ws=7), "bad_token"),
    "document-hash-number": (lambda: sign(aud_sha=7), "bad_token"),
    # A token signs a document's hash or has no such claim: never a null one.
    "null-document-hash": (lambda: sign(aud_sha=None), "bad_token"),
    "exp-text": (lambda: sign(exp="soon"), "bad_token"),
    "iat-boolean": (lambda: sign(iat=True), "bad_token"),
    "exp-float": (lambda: sign(exp=NOW + 120.0), "bad_token"),
    "exp-infinity": (lambda: sign(exp=float("inf")), "bad_token"),
    "exp-nan": (lambda: sign(exp=float("nan")), "bad_token"),
    "alg-none": (
        lambda: jwt.encode(
            {"iss": "daimon", "aud": NAME}, None, algorithm="none", headers={"kid": KID}
        ),
        "bad_token",
    ),
    "expired": (lambda: sign(exp=NOW - 10, iat=NOW - 130), "expired"),
    "not-yet-issued": (lambda: sign(iat=NOW + 60, exp=NOW + 180), "expired"),
    "issued-past-the-leeway": (lambda: sign(iat=NOW + LEEWAY + 1, exp=NOW + 126), "expired"),
    "huge-times": (lambda: sign(iat=10**400, exp=10**400), "expired"),
    "lives-121-seconds": (lambda: sign(exp=NOW + 121), "lives_too_long"),
    # A token expires after it is issued: `0 < exp - iat`.
    "expires-when-issued": (lambda: sign(exp=NOW), "bad_token"),
    "expires-before-issued": (lambda: sign(iat=NOW + 1, exp=NOW), "bad_token"),
    "huge-lifetime": (lambda: sign(exp=10**400), "lives_too_long"),
    "other-workspace": (lambda: sign(ws="chat:workspace-2"), "other_workspace"),
    "empty-workspace": (lambda: sign(ws=""), "other_workspace"),
}
"""Tokens on the MCP route that break one rule of section 2, and the code each is refused with."""


@pytest.mark.parametrize(("token", "code"), TOKEN_RULES.values(), ids=TOKEN_RULES.keys())
def test_a_token_that_breaks_one_rule_is_refused_at_the_door_with_its_code(
    token: Callable[[], str], code: Code
) -> None:
    assert sent(on_mcp(token())) == refused(code), "refused at the door, nothing spent"


ROUTE_CLAIMS = ("iss", "aud", "iat", "exp", "jti", "ws")
OTHER_CLAIMS = {
    "sub": "chat:1",
    "spaces": ["alpha"],
    "policy_rev": 7,
    "agent": "a",
    "room": "team",
    "nbf": NOW,
    "op": "erase",
    "body_sha": "x",
}
"""Claims of other tokens, or of version 1: none is part of a door token on the MCP route."""
ERASURE_CLAIMS = ("iss", "aud", "iat", "exp", "jti", "op", "body_sha")
"""The erasure route's claims besides `purpose`."""
CLAIM_SETS: dict[str, tuple[str, dict[str, Any], Code]] = {
    **{f"mcp-without-{claim}": ("mcp", {"drop": (claim,)}, "bad_token") for claim in ROUTE_CLAIMS},
    **{
        f"mcp-with-{claim}": ("mcp", {claim: value}, "bad_token")
        for claim, value in OTHER_CLAIMS.items()
    },
    "mcp-purpose-erasure": ("mcp", {"purpose": "erasure"}, "other_route"),
    "mcp-purpose-mcp": ("mcp", {"purpose": "mcp"}, "other_route"),
    "mcp-purpose-null": ("mcp", {"purpose": None}, "bad_token"),
    **{
        f"erasure-without-{claim}": ("erasure", {"drop": (claim,)}, "bad_token")
        for claim in ERASURE_CLAIMS
    },
    "erasure-without-purpose": ("erasure", {"drop": ("purpose",)}, "other_route"),
    "erasure-purpose-null": ("erasure", {"purpose": None}, "other_route"),
    "erasure-purpose-mcp": ("erasure", {"purpose": "mcp"}, "other_route"),
    "erasure-with-ws": ("erasure", {"ws": WORKSPACE}, "bad_token"),
    "erasure-with-aud_sha": ("erasure", {"aud_sha": "x"}, "bad_token"),
    "erasure-with-nbf": ("erasure", {"nbf": NOW}, "bad_token"),
    "erasure-with-sub": ("erasure", {"sub": "chat:1"}, "bad_token"),
    "erasure-op-number": ("erasure", {"op": 7}, "bad_token"),
    "erasure-body_sha-null": ("erasure", {"body_sha": None}, "bad_token"),
}


@pytest.mark.parametrize(("route", "change", "code"), CLAIM_SETS.values(), ids=CLAIM_SETS.keys())
def test_the_two_routes_accept_only_their_own_claim_sets(
    route: str, change: dict[str, Any], code: Code
) -> None:
    """Section 2's table: the MCP route takes exactly its six claims (and `aud_sha`), the
    erasure route exactly its five common claims, `purpose`, `op` and `body_sha`. A `purpose`
    that is not null is the other route's; on the erasure route only `"erasure"` is its own."""
    send = (
        on_mcp(sign(**change)) if route == "mcp" else on_erasure(sign_erasure(ERASE_BODY, **change))
    )
    assert sent(send) == refused(code)


def test_a_token_lives_at_most_the_120_seconds_daimon_signs() -> None:
    assert identity_of(sign(exp=NOW + 120)).expires_at == NOW + 120, "120 seconds is accepted"


def test_a_verified_token_is_a_typed_identity_that_names_nobody() -> None:
    """Who is calling comes from the document (section 3): the identity carries none of it."""
    identity = identity_of(f"bearer {sign(TEXT, jti='call-1')}")
    assert identity == Identity("call-1", "daimon", NOW + 120, digest(TEXT)), "the token's own"
    assert identity_of(sign()).document_sha is None, "a handshake signs no document"
    for spelled in ("{}", "Bearer {}", "BEARER   {}", "  bEaReR {}  ", " {} "):
        assert identity_of(spelled.format(sign(jti="t"))).token_id == "t", spelled


@pytest.mark.parametrize(
    "method",
    [
        "initialize",
        "notifications/initialized",
        "tools/list",
        "",
        "ping",
        "Tools/call",
        "TOOLS/CALL",
        "tools/call ",
        " tools/call",
        "tools/call\n",
        "tools/calls",
    ],
)
def test_only_a_tool_call_token_signs_a_document(method: str) -> None:
    """Section 2: `aud_sha` is a claim of the exact `tools/call` only, compared as received.
    `Door.token` refuses any other method whose token signs a document, even a null one, before
    its id is spent: the same token is then accepted on its own `tools/call`."""
    assert identity_of(sign(), method=method).document_sha is None, "a handshake signs nothing"
    assert sent(on_mcp(sign(aud_sha=None), method)) == refused("bad_token"), "null"
    store, signed = Recorded(), sign(TEXT)
    assert sent(on_mcp(signed, method), store=store) == refused("bad_token")
    assert asyncio.run(door(store).token(signed, TOOL_CALL)).document_sha == digest(TEXT), (
        "its id was not spent: its own tools/call is accepted"
    )


def test_a_rotation_holds_both_keys_and_dropping_the_old_one_refuses_its_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Section 2: each key is named by the `kid` derived from its raw bytes. During a rotation
    both are held and a token is checked with the key its `kid` names, never another held key;
    the dropped key's tokens are refused. Two distinct keys with one derived `kid` are refused
    when the door is built; the same key given twice is one key."""
    both = [KEY.public_key(), OTHER.public_key()]
    for key in (KEY, OTHER):
        assert asyncio.run(door(keys=both).token(sign(key=key), TOOL_CALL)).issuer == "daimon"
    crossed = sign(key=OTHER, headers={"kid": KID})
    assert sent(on_mcp(crossed), keys=both) == refused("bad_token"), "the other held key's"
    dropped = sent(on_mcp(sign(key=OTHER)), keys=[KEY.public_key()])
    assert dropped == refused("unknown_key"), "the dropped key's tokens are refused"
    assert asyncio.run(door(keys=[KEY.public_key()] * 2).token(sign(), TOOL_CALL)).token_id
    monkeypatch.setattr(_door, "key_id", lambda key: "one-kid")
    with pytest.raises(ValueError, match="one key id"):
        door(keys=both)


def _pem(key: PrivateKeyTypes) -> str:
    return key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()


def _jwk(key: Ed25519PrivateKey) -> dict[str, str]:
    raw = key.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    return {"kty": "OKP", "crv": "Ed25519", "x": b64(raw)}


def _printed(jwk: dict[str, str], pem: str) -> str:
    """What `daimon mcp identity-public-key` prints: its JWK on a labelled line, then its PEM
    block. (Its own output is fed to the examples in the MCP adapter's test of them.)"""
    return f"Public key (JWK): {json.dumps(jwk)}\n{pem}"


PEM, JWK, OTHER_PEM = _pem(KEY), _jwk(KEY), _pem(OTHER)
PRINTED, OTHER_PRINTED = _printed(JWK, PEM), _printed(_jwk(OTHER), OTHER_PEM)
PRIVATE_PEM = KEY.private_bytes(Encoding.PEM, PrivateFormat.PKCS8, NoEncryption()).decode()
UNSUPPORTED_CURVE_PEM = """-----BEGIN PUBLIC KEY-----
MDIwEAYHKoZIzj0CAQYFK4EEAAYDHgAEuynhaTHPXssJKVEMvpastD92XJ/+IELD
jsW1kw==
-----END PUBLIC KEY-----
"""
"""A public key on secp112r1, made with OpenSSL: a curve the cryptography library refuses to load
with its own `UnsupportedAlgorithm`, not a `ValueError`."""
HELD = {"a": KEY, "b": OTHER}
"""The keys a key text may hold, by the names `KeyText` gives them."""


class KeyText(NamedTuple):
    """A text a server may give as Daimon's public keys. `main` holds the keys version 0.4.0 held
    when built from it, `head` those this version must hold: "a" is `KEY`, "b" `OTHER`, None a
    refusal (a `ValueError`, except in 0.4.0 where a row says otherwise). `changed` names the class of a text this version reads otherwise than 0.4.0."""

    text: str
    main: str | None
    head: str | None
    changed: str = ""


AROUND = "text around or between whole keys, which main skipped"
PAIR = "a printed JWK of another key than its PEM block, which main skipped"
SPELLING = "a JWK whose x is not in its one unpadded base64url spelling"
STRICT = "a JWK that is not strict JSON"
AS_PAIRS = "a JWK written as a list of name and value pairs, which main made an object"
PEM_IN_JWK = "a JWK with a member holding PEM text, which main read as PEM text instead"
X = str(JWK["x"])
# `main` was found by building public main's `Door` (commit 0f97058814) from each text, once:
# what it held, or its `ValueError`. It is not read from this package.
KEY_TEXTS: dict[str, KeyText] = {
    "pem": KeyText(PEM, "a", "a"),
    "pem-in-whitespace": KeyText(f"\n  {PEM}\n\n", "a", "a"),
    "pem-crlf": KeyText(PEM.replace("\n", "\r\n"), "a", "a"),
    "pem-on-one-line": KeyText(PEM.replace("\n", ""), "a", "a"),
    "pem-indented": KeyText("".join(f"    {line}\n" for line in PEM.splitlines()), "a", "a"),
    "pem-blocks-for-a-rotation": KeyText(OTHER_PEM + PEM, "ab", "ab"),
    "pem-twice": KeyText(PEM + PEM, "a", "a"),
    "printed": KeyText(PRINTED, "a", "a"),
    "printed-in-whitespace": KeyText(f"\n  {PRINTED}\n\n", "a", "a"),
    "printed-crlf": KeyText(PRINTED.replace("\n", "\r\n"), "a", "a"),
    "printed-on-one-line": KeyText(PRINTED.replace("\n-----BEGIN", "-----BEGIN"), "a", "a"),
    "printed-twice-for-a-rotation": KeyText(OTHER_PRINTED + PRINTED, "ab", "ab"),
    "printed-then-another-pem": KeyText(PRINTED + OTHER_PEM, "ab", "ab"),
    "pem-then-another-printed": KeyText(OTHER_PEM + PRINTED, "ab", "ab"),
    "printed-between-pems": KeyText(OTHER_PEM + PRINTED + OTHER_PEM, "ab", "ab"),
    "jwk": KeyText(json.dumps(JWK), "a", "a"),
    "jwk-in-whitespace": KeyText(f"\n {json.dumps(JWK)}\n", "a", "a"),
    "jwk-with-more-members": KeyText(
        json.dumps({**JWK, "kid": "admin-label", "alg": "EdDSA", "use": "sig"}), "a", "a"
    ),
    "jwk-list": KeyText(json.dumps([_jwk(OTHER), JWK]), "ab", "ab"),
    "jwk-list-twice": KeyText(json.dumps([JWK, JWK]), "a", "a"),
    "not-a-key": KeyText("not a key", None, None),
    "empty": KeyText("", None, None),
    "whitespace": KeyText(" \n", None, None),
    "no-jwk": KeyText("[]", None, None),
    "jwk-set": KeyText(json.dumps({"keys": [JWK]}), None, None),
    "jwk-and-text": KeyText(json.dumps([JWK, "x"]), None, None),
    "x25519-jwk": KeyText(json.dumps({**JWK, "crv": "X25519"}), None, None),
    "private-jwk": KeyText(json.dumps({**JWK, "d": b64(KEY.private_bytes_raw())}), None, None),
    "private-pem": KeyText(PRIVATE_PEM, None, None),
    "rsa-pem": KeyText(_pem(rsa.generate_private_key(65537, 1024)), None, None),
    "x25519-pem": KeyText(_pem(X25519PrivateKey.generate()), None, None),
    # 0.4.0 refused this one with the cryptography library's `UnsupportedAlgorithm`.
    "pem-on-an-unsupported-curve": KeyText(UNSUPPORTED_CURVE_PEM, None, None),
    "pem-with-escaped-newlines": KeyText(PEM.replace("\n", "\\n"), None, None),
    "printed-without-its-pem": KeyText(PRINTED.split("\n", 1)[0], None, None),
    "text-before-pem": KeyText("Daimon's key:\n" + PEM, "a", None, AROUND),
    "comments-between-pems": KeyText(f"# old\n{OTHER_PEM}# new\n{PEM}", "ab", None, AROUND),
    "quoted-pem": KeyText(f'"{PEM}"', "a", None, AROUND),
    "byte-order-mark": KeyText("\ufeff" + PEM, "a", None, AROUND),
    "pem-and-more": KeyText(PEM + "trailing", "a", None, AROUND),
    "pem-then-an-incomplete-pem": KeyText(
        PEM + "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEA", "a", None, AROUND
    ),
    "jwk-then-pem": KeyText(f"{json.dumps(JWK)}\n{PEM}", "a", None, AROUND),
    "pem-then-jwk": KeyText(PEM + json.dumps(JWK), "a", None, AROUND),
    "text-before-printed": KeyText("Public key for the server:\n" + PRINTED, "a", None, AROUND),
    "text-between-printed": KeyText(
        PRINTED.replace("\n-----BEGIN", "\nand its PEM:\n-----BEGIN"), "a", None, AROUND
    ),
    "text-after-printed": KeyText(PRINTED + "done", "a", None, AROUND),
    "printed-with-a-jwk-list": KeyText(_printed([JWK], PEM), "a", None, AROUND),  # type: ignore[arg-type]
    "printed-with-a-multiline-jwk": KeyText(
        f"Public key (JWK): {json.dumps(JWK, indent=1)}\n{PEM}", "a", None, AROUND
    ),
    "printed-with-two-keys": KeyText(_printed(_jwk(OTHER), PEM), "a", None, PAIR),
    "jwk-x-after-!!!!": KeyText(json.dumps({**JWK, "x": "!!!!" + X}), "a", None, SPELLING),
    "jwk-x-padded": KeyText(json.dumps({**JWK, "x": X + "="}), "a", None, SPELLING),
    "printed-x-after-!!!!": KeyText(_printed({**JWK, "x": "!!!!" + X}, PEM), "a", None, SPELLING),
    "jwk-repeated-member": KeyText(
        json.dumps(JWK).replace('"kty"', '"kty": "OKP", "kty"', 1), "a", None, STRICT
    ),
    "jwk-nan-member": KeyText(json.dumps({**JWK, "n": float("nan")}), "a", None, STRICT),
    "jwk-as-pairs": KeyText(json.dumps([list(JWK.items())]), "a", None, AS_PAIRS),
    "jwk-with-a-kid-like-pem": KeyText(
        json.dumps({**JWK, "kid": "-----BEGIN"}), None, "a", PEM_IN_JWK
    ),
    "jwk-with-another-keys-pem": KeyText(
        json.dumps({**JWK, "previous_pem": OTHER_PEM.replace("\n", "")}), "b", "a", PEM_IN_JWK
    ),
}
"""Key texts against what version 0.4.0 did with them. Whitespace aside, this version reads a
JWK or a JSON list of JWKs alone, or whole keys one after another in any mix, each a PEM block or
a key as `daimon mcp identity-public-key` prints it (a labelled JWK line, then the PEM block of
the same key, with or without whitespace between them)."""


def test_each_key_text_holds_the_keys_0_4_0_held_unless_its_change_is_named() -> None:
    """A text holds the keys version 0.4.0 held from it, and a text 0.4.0 refused is refused,
    except the named classes. Texts 0.4.0 read and this version refuses are each listed with
    what 0.4.0 held. One class is read differently: a JWK with a member holding PEM text, which
    0.4.0 read as PEM text, refusing it or holding the key in that text, is read here as the
    JWK it is."""
    for name, row in KEY_TEXTS.items():
        if row.changed == PEM_IN_JWK:
            assert row.head and row.head != row.main, name
        elif row.changed:
            assert row.main and row.head is None, name
        else:
            assert row.head == row.main, name


KEY_FORMS: dict[str, tuple[Any, str]] = {
    **{name: (row.text, row.head) for name, row in KEY_TEXTS.items() if row.head},
    "key-objects": ([KEY.public_key(), OTHER.public_key()], "ab"),
}
NOT_KEYS: dict[str, Any] = {
    **{name: row.text for name, row in KEY_TEXTS.items() if row.head is None},
    "no-key-object": [],
    "pem-as-object": [PEM],
    "pem-bytes": PEM.encode(),
    "private-key-object": [KEY.public_key(), KEY],
}


@pytest.mark.parametrize(("keys", "held"), KEY_FORMS.values(), ids=KEY_FORMS.keys())
def test_the_keys_are_read_in_each_form_daimon_prints_them(keys: Any, held: str) -> None:
    """A door holds exactly the keys its text gives, both of a rotation in any mix of forms: a
    token signed by each verifies, and one signed by a key it does not give is refused."""
    for name, key in HELD.items():
        if name in held:
            assert asyncio.run(door(keys=keys).token(sign(key=key), TOOL_CALL)).token_id, name
        else:
            assert sent(on_mcp(sign(key=key)), keys=keys) == refused("unknown_key"), name


def test_a_jwk_kid_names_no_key() -> None:
    """Each key is held by the `kid` derived from its raw bytes, whatever `kid` its JWK carries:
    a token naming the derived id verifies, one naming the JWK's label is refused."""
    labelled = json.dumps([{**JWK, "kid": "admin-label"}])
    assert asyncio.run(door(keys=labelled).token(sign(), TOOL_CALL)).token_id, "the derived id"
    by_label = sign(headers={"kid": "admin-label"})
    assert sent(on_mcp(by_label), keys=labelled) == refused("unknown_key"), "a label is no key"


@pytest.mark.parametrize("keys", NOT_KEYS.values(), ids=NOT_KEYS.keys())
def test_any_other_key_text_keeps_the_door_from_being_built(keys: Any) -> None:
    """Anything else keeps the door from being built: text that is not a whole key, an incomplete
    key, a printed JWK and PEM block of two different keys, a JWK that is not strict JSON or whose
    `x` is spelled another way, a key of another algorithm, or no key at all. Key text is refused
    with one message that says what to paste, quotes none of the text and chains no other error."""
    with pytest.raises(ValueError) as caught:
        Door(NAME, keys, workspace=WORKSPACE, spent=MemorySpentIds(), reads=(), writes=())
    if isinstance(keys, str):
        assert (str(caught.value), caught.value.__context__) == (KEY_TEXT_REFUSED, None)


KEY_TEXT_REFUSED = (
    "Daimon's public key could not be read. Paste exactly what `daimon mcp identity-public-key` "
    "prints, or only its PEM block, or only its JWK, with nothing else around it; during a key "
    "rotation, paste both keys one after the other, each as printed or as its PEM block (two "
    "JWKs alone go in one JSON list)."
)
"""What an operator reads when the key text is not Daimon's public keys."""

PRIVATE_KEY_TEXTS: dict[str, tuple[str, str]] = {
    "private-jwk-cut-short": ('{"kty": "OKP", "d": "private-d-7f3a9c", "x": ', "private-d-7f3a9c"),
    "private-jwk-number-too-large": ('{"kty": "OKP", "d": 1e999731}', "999731"),
    "private-pem": (PRIVATE_PEM, PRIVATE_PEM.splitlines()[1]),
}
"""Private keys pasted by mistake, each with the part of it no error may hold."""


@pytest.mark.parametrize(("text", "secret"), PRIVATE_KEY_TEXTS.values(), ids=PRIVATE_KEY_TEXTS)
def test_a_refused_key_text_survives_nowhere_in_the_error(text: str, secret: str) -> None:
    """A private key pasted by mistake is not kept by the refusal: the error has no cause and no
    context (a JSON error holds the whole text it read), and nothing in its formatted traceback,
    chained errors included, holds the key."""
    with pytest.raises(ValueError) as caught:
        Door(NAME, text, workspace=WORKSPACE, spent=MemorySpentIds(), reads=(), writes=())
    error = caught.value
    assert (error.args, error.__cause__, error.__context__) == ((KEY_TEXT_REFUSED,), None, None)
    assert secret not in "".join(traceback.format_exception(error))


NOT_A_DOOR: dict[str, tuple[dict[str, Any], type[Exception]]] = {
    "read-and-write": ({"reads": {"records_add"}, "writes": {"records_add"}}, ValueError),
    "empty-tool-name": ({"writes": [""]}, ValueError),
    "name-number": ({"name": 7}, ValueError),
    "empty-name": ({"name": ""}, ValueError),
    "workspace-null": ({"workspace": None}, ValueError),
    "empty-workspace": ({"workspace": ""}, ValueError),
    "issuer-number": ({"issuer": 7}, ValueError),
    "no-keys": ({"keys": []}, ValueError),
    "null-keys": ({"keys": None}, ValueError),
    "noniterable-keys": ({"keys": 7}, ValueError),
    "needs-a-person-a-read": ({"needs_a_person": {"records_search"}}, ValueError),
    "needs-a-person-unregistered": ({"needs_a_person": {"records_drop"}}, ValueError),
    "needs-a-person-empty-name": ({"needs_a_person": [""]}, ValueError),
}


@pytest.mark.parametrize(("given", "error"), NOT_A_DOOR.values(), ids=NOT_A_DOOR.keys())
def test_a_door_is_built_only_with_its_workspace_and_two_lists_of_tool_names(
    given: dict[str, Any], error: type[Exception]
) -> None:
    """A string is a collection of its letters: taken as a list, every real tool would be
    unknown. A tool is a read or a write, never both, and has a name; only a registered write
    can need a person. The server's name, its workspace and the issuer are strings, and a door
    holds at least one key."""
    built: dict[str, Any] = {
        "name": NAME,
        "keys": [KEY.public_key()],
        "workspace": WORKSPACE,
        "reads": READS,
        "writes": WRITES,
        **given,
    }
    with pytest.raises(error):
        Door(built.pop("name"), built.pop("keys"), spent=MemorySpentIds(), **built)


class SinglePassCollection(list[str]):
    """A collection whose iterator is itself, so its contents can be consumed only once."""

    def __init__(self, names: list[str]) -> None:
        super().__init__(names)
        self._position = 0

    def __iter__(self) -> SinglePassCollection:
        return self

    def __next__(self) -> str:
        if self._position == len(self):
            raise StopIteration
        name = self[self._position]
        self._position += 1
        return name


class StoredIteratorList(list[str]):
    def __init__(self, names: list[str]) -> None:
        super().__init__(names)
        self._names = iter(names)

    def __iter__(self):  # type: ignore[override]
        return self._names


class DelegatingIteratorList(StoredIteratorList):
    def __iter__(self):  # type: ignore[override]
        yield from self._names


class StringSubclass(str):
    pass


class UnhashableStringSubclass(str):
    __hash__ = None  # type: ignore[assignment]


@pytest.mark.parametrize("registry", ["reads", "writes", "needs_a_person"])
@pytest.mark.parametrize(
    "invalid",
    [
        "string",
        "bytes",
        "none",
        "number",
        "member",
        "unhashable",
        "iterator",
        "generator",
        "single-pass-collection",
        "stored-iterator-list",
        "delegating-iterator-list",
        "list-subclass",
        "tuple-subclass",
        "set-subclass",
        "frozenset-subclass",
        "dict",
        "dict-keys",
        "deque",
        "range",
        "string-subclass-member",
        "unhashable-string-subclass-member",
        "empty-name",
    ],
)
def test_each_registry_refuses_unusable_registration(registry: str, invalid: str) -> None:
    names = {"reads": "records_search", "writes": "records_add", "needs_a_person": "records_share"}
    name = names[registry]
    values: dict[str, object] = {
        "string": name,
        "bytes": name.encode(),
        "none": None,
        "number": 7,
        "member": [name, 7],
        "unhashable": [name, []],
        "iterator": iter([name]),
        "generator": (item for item in [name]),
        "single-pass-collection": SinglePassCollection([name]),
        "stored-iterator-list": StoredIteratorList([name]),
        "delegating-iterator-list": DelegatingIteratorList([name]),
        "list-subclass": type("ListSubclass", (list,), {})([name]),
        "tuple-subclass": type("TupleSubclass", (tuple,), {})((name,)),
        "set-subclass": type("SetSubclass", (set,), {})({name}),
        "frozenset-subclass": type("FrozenSetSubclass", (frozenset,), {})({name}),
        "dict": {name: None},
        "dict-keys": {name: None}.keys(),
        "deque": deque([name]),
        "range": range(1),
        "string-subclass-member": [StringSubclass(name)],
        "unhashable-string-subclass-member": [UnhashableStringSubclass(name)],
        "empty-name": [""],
    }
    declarations: dict[str, object] = {
        "reads": READS,
        "writes": WRITES,
        "needs_a_person": NEEDS_A_PERSON,
        registry: values[invalid],
    }
    with pytest.raises(ValueError):
        Door(NAME, [KEY.public_key()], workspace=WORKSPACE, spent=MemorySpentIds(), **declarations)


@pytest.mark.parametrize("registry", ["reads", "writes", "needs_a_person"])
def test_two_views_over_one_iterator_are_refused_before_iteration(registry: str) -> None:
    shared = iter(["records_share"])
    first = StoredIteratorList([])
    second = StoredIteratorList([])
    first._names = second._names = shared
    declarations: dict[str, object] = {
        "reads": ["records_search"],
        "writes": ["records_add", "records_share"],
        "needs_a_person": ["records_share"],
        registry: first,
    }
    with pytest.raises(ValueError):
        Door(NAME, [KEY.public_key()], workspace=WORKSPACE, spent=MemorySpentIds(), **declarations)
    assert next(iter(second)) == "records_share"


def test_a_door_keeps_immutable_copies_of_each_registration() -> None:
    """Changing the registered collections after construction does not change the door."""
    reads = ["records_search"]
    writes = ["records_add", "records_share"]
    given = ["records_share"]
    built = Door(
        NAME, [KEY.public_key()], workspace=WORKSPACE, spent=MemorySpentIds(),
        reads=reads, writes=writes, needs_a_person=given,
    )  # fmt: skip
    reads.clear()
    writes.clear()
    given.clear()
    assert built.reads == READS
    assert built.writes == WRITES
    assert built.needs_a_person == frozenset({"records_share"})


@pytest.mark.parametrize("form", ["list", "tuple", "set", "frozenset"])
def test_two_doors_keep_a_shared_restriction(form: str) -> None:
    shared = _collection(["records_share"], form)
    for _ in range(2):
        built = Door(
            NAME,
            [KEY.public_key()],
            workspace=WORKSPACE,
            spent=MemorySpentIds(),
            reads=["records_search"],
            writes=shared,
            needs_a_person=shared,
        )
        assert built.writes == built.needs_a_person == frozenset({"records_share"})


def _collection(names: list[str], form: str) -> object:
    if form == "list":
        return names
    if form == "set":
        return set(names)
    if form == "frozenset":
        return frozenset(names)
    if form == "tuple":
        return tuple(names)
    raise AssertionError(form)


@pytest.mark.parametrize("form", ["list", "set", "frozenset", "tuple"])
@pytest.mark.parametrize(
    "registries",
    [
        (),
        ("reads",),
        ("writes",),
        ("needs_a_person",),
        ("reads", "writes"),
        ("reads", "needs_a_person"),
        ("writes", "needs_a_person"),
    ],
)
def test_reusable_registration_collections_keep_their_restrictions(
    form: str, registries: tuple[str, ...]
) -> None:
    declarations = {
        "reads": ["records_search"],
        "writes": ["records_add", "records_share"],
        "needs_a_person": ["records_share"],
    }
    if len(registries) == 2:
        # A nonempty read cannot also be a write or a write requiring a person.
        names = ["records_share"] if registries == ("writes", "needs_a_person") else []
        shared = _collection(names, form)
        for registry in registries:
            declarations[registry] = shared
        if registries == ("reads", "writes"):
            declarations["needs_a_person"] = []
    elif registries:
        registry = registries[0]
        declarations[registry] = _collection(declarations[registry], form)
    built = Door(
        NAME,
        [KEY.public_key()],
        workspace=WORKSPACE,
        spent=MemorySpentIds(),
        **declarations,
    )
    expected_reads = set(declarations["reads"])
    expected_writes = set(declarations["writes"])
    expected_person = set(declarations["needs_a_person"])
    assert built.reads == expected_reads
    assert built.writes == expected_writes
    assert built.needs_a_person == expected_person
    assert all(
        isinstance(value, frozenset) for value in (built.reads, built.writes, built.needs_a_person)
    )


@pytest.mark.parametrize(
    "registries",
    [
        ("reads", "writes"),
        ("reads", "needs_a_person"),
        ("writes", "needs_a_person"),
    ],
)
@pytest.mark.parametrize("form", ["iterator", "generator"])
def test_shared_single_pass_registration_is_refused(registries: tuple[str, str], form: str) -> None:
    names = ["records_share"] if registries == ("writes", "needs_a_person") else []
    shared = iter(names) if form == "iterator" else (name for name in names)
    declarations: dict[str, object] = {
        "reads": ["records_search"],
        "writes": ["records_add", "records_share"],
        "needs_a_person": ["records_share"],
    }
    for registry in registries:
        declarations[registry] = shared
    with pytest.raises(ValueError):
        Door(NAME, [KEY.public_key()], workspace=WORKSPACE, spent=MemorySpentIds(), **declarations)


def test_every_write_can_require_a_person() -> None:
    names = ["records_add", "records_share"]
    built = Door(
        NAME,
        [KEY.public_key()],
        workspace=WORKSPACE,
        spent=MemorySpentIds(),
        reads=READS,
        writes=names,
        needs_a_person=names,
    )
    assert built.writes == built.needs_a_person == WRITES


# --- a token id is spent once, and kept as long as its token could be accepted -----------------


@given(st.lists(st.tuples(st.integers(0, 3), st.integers(0, 1)), min_size=1, max_size=12))
def test_a_token_id_is_accepted_once_across_two_doors_on_one_store(
    sends: list[tuple[int, int]],
) -> None:
    """Oracle: each distinct token is accepted exactly once, whichever of two doors sharing one
    store sees it first, in any order. A race of real overlapping transactions belongs to the
    test of the server that owns the shared table."""
    shared = MemorySpentIds(lambda: NOW)
    doors = [door(shared), door(shared)]
    tokens = [sign() for _ in range(4)]

    async def send(token: int, via: int) -> int | None:
        try:
            await doors[via].token(tokens[token], TOOL_CALL)
        except Refused:
            return None
        return token

    async def every_send() -> list[int | None]:
        return list(await asyncio.gather(*(send(token, via) for token, via in sends)))

    accepted = [token for token in asyncio.run(every_send()) if token is not None]
    assert sorted(accepted) == sorted({token for token, _ in sends}), "each token once"


@given(lifetime=st.integers(1, 120), at=st.integers(-2 * LEEWAY, 140))
def test_a_spent_id_is_kept_until_the_last_second_its_token_is_accepted_and_no_longer(
    lifetime: int, at: int
) -> None:
    """Oracle: section 2, with its leeway. A token is accepted from `LEEWAY` seconds before
    its `iat` to `LEEWAY` seconds after its `exp`, and refused as expired outside. Its id is kept
    until exactly the last second it is accepted: accepted then, refused one second later."""
    token = sign(iat=NOW, exp=NOW + lifetime, jti="t")
    store = Recorded()
    try:
        asyncio.run(door(store, now=NOW + at).token(token, TOOL_CALL))
    except Refused as caught:
        assert caught.code == "expired", caught.code
        assert not -LEEWAY <= at <= lifetime + LEEWAY, "refused only outside its time"
        return
    assert -LEEWAY <= at <= lifetime + LEEWAY, "accepted only inside its time"
    ((_, retain_until),) = store.kept
    assert retain_until == NOW + lifetime + LEEWAY, "kept until the last second it is accepted"
    for now in (retain_until, NOW - LEEWAY):
        assert asyncio.run(door(Recorded(), now=now).token(token, TOOL_CALL)).token_id == "t", now
    # One second later it is expired, so the id may go; so is a fraction of a second outside.
    for now in (retain_until + 1, retain_until + 0.001, NOW - LEEWAY - 0.001):
        assert sent(on_mcp(token), now=now) == refused("expired"), now


def test_the_memory_store_forgets_an_id_only_after_its_retain_until() -> None:
    clock = [float(NOW)]
    spent = MemorySpentIds(lambda: clock[0])
    assert asyncio.run(spent.spend("a", NOW + 125)), "the first use"
    assert not asyncio.run(spent.spend("a", NOW + 125)), "the second is refused"
    clock[0] = NOW + 125
    assert not asyncio.run(spent.spend("a", NOW + 125)), "held through its last second"
    clock[0] = NOW + 126
    assert asyncio.run(spent.spend("a", NOW + 125)), "expired ids do not pile up"


UNSPENT: dict[str, tuple[Send, Code]] = {
    "document-on-a-listing": (on_mcp(sign(TEXT), "tools/list"), "bad_token"),
    "null-document-on-initialize": (on_mcp(sign(aud_sha=None), "initialize"), "bad_token"),
    "method-none": (on_mcp(sign(), None), "bad_token"),
    "method-bytes": (on_mcp(sign(), b"tools/call"), "bad_token"),
    "erasure-unknown-key": (on_erasure(sign_erasure(ERASE_BODY, key=OTHER)), "unknown_key"),
    "call-token-on-erasure": (on_erasure(sign()), "other_route"),
    "erasure-expired": (on_erasure(sign_erasure(ERASE_BODY, exp=NOW - 10)), "expired"),
    "erasure-lives-too-long": (
        on_erasure(sign_erasure(ERASE_BODY, exp=NOW + 121)),
        "lives_too_long",
    ),
}
"""The token refusals the tables above do not hold: the request's method, a call's token on
the erasure route, and the erasure route's key and clock."""


@pytest.mark.parametrize(("send", "code"), UNSPENT.values(), ids=UNSPENT.keys())
def test_a_refused_token_spends_no_id(send: Send, code: Code) -> None:
    """Section 2: every token check of either route runs before the id is spent, the request's
    method included, and a method that is not a plain string is refused before anything. Each
    refusal of `TOKEN_RULES`, `CLAIM_SETS` and `ENTRY` is checked to spend nothing as well."""
    assert sent(send) == refused(code)


def test_a_store_or_clock_that_fails_is_the_servers_error_never_a_refusal() -> None:
    """Section 2's checks refuse requests; they never stand in for a server fault. A store that
    cannot record an id, or a clock that cannot tell the time, raises its own error from either
    route, never `already_used` or `bad_token`."""

    class Down:
        async def spend(self, token_id: str, retain_until: int) -> bool:
            raise ConnectionError("the store is down")

    def stopped() -> float:
        raise OSError("no time")

    stuck = Door(
        NAME,
        [KEY.public_key()],
        workspace=WORKSPACE,
        spent=Recorded(),
        reads=READS,
        writes=WRITES,
        clock=stopped,
    )
    for broken, error in ((door(Down()), ConnectionError), (stuck, OSError)):
        with pytest.raises(error):
            asyncio.run(broken.token(sign(), TOOL_CALL))
        with pytest.raises(error):
            asyncio.run(broken.erasure(ERASE_TOKEN, ERASE_BODY))


@pytest.mark.parametrize("erasure_first", [True, False])
def test_a_spent_id_is_shared_by_the_mcp_and_erasure_routes(erasure_first: bool) -> None:
    """Section 2: both routes accept each token id once, from one store, whichever route and
    whichever door on that store spends it first."""
    shared = Recorded()
    erase, call = on_erasure(sign_erasure(ERASE_BODY, jti="one")), on_mcp(sign(jti="one"))
    first, second = (erase, call) if erasure_first else (call, erase)
    asyncio.run(first(door(shared)))  # type: ignore[arg-type]
    assert sent(second, store=shared) == refused("already_used"), "another door, the same store"


def _tampered(token: str) -> Send:
    """`token`'s call with its document changed by a space after it was signed."""
    return on_call(token, {"name": "records_search", "_meta": {"daimon/audience": TEXT + " "}})


def _signed_read(token: str) -> Send:
    """`token`'s call as it was signed: the read of `TEXT`."""
    return on_call(token, {"name": "records_search", "_meta": {"daimon/audience": TEXT}})


def _card_write(arguments: str) -> Callable[[str], Send]:
    """A call of the write `CARD` approves, sent with `arguments` as its approved string."""
    meta = {"daimon/audience": CARD, "daimon/arguments": arguments}
    return lambda token: on_call(token, {"name": "records_add", "_meta": meta})


NO_ID = erase_body(request_id=ABSENT)
CARD = card()
SPENT_THEN_REFUSED: dict[
    str, tuple[Callable[[], str], Callable[[str], Send], Callable[[str], Send], Code]
] = {
    "document": (lambda: sign(TEXT), _tampered, _signed_read, "document_not_signed"),
    "unapproved-write": (
        lambda: sign(TEXT),
        lambda token: on_call(token, {"name": "records_add", "_meta": {"daimon/audience": TEXT}}),
        _signed_read,
        "needs_a_card",
    ),
    "different-arguments": (
        lambda: sign(CARD),
        _card_write("{ }"),
        _card_write("{}"),
        "different_call",
    ),
    "erasure-body": (
        lambda: sign_erasure(ERASE_BODY),
        lambda token: on_erasure(token, ERASE_BODY + b" "),
        lambda token: on_erasure(token, ERASE_BODY),
        "erasure_body_differs",
    ),
    "erasure-request": (
        lambda: sign_erasure(NO_ID),
        lambda token: on_erasure(token, NO_ID),
        lambda token: on_erasure(token, NO_ID),
        "erasure_malformed",
    ),
}
"""A token; a request with it that passes the token checks and is then refused at its call,
approval or erasure body; the request exactly as the token signed it; the refusal."""


@pytest.mark.parametrize(
    ("token", "as_sent", "as_signed", "code"),
    SPENT_THEN_REFUSED.values(),
    ids=SPENT_THEN_REFUSED.keys(),
)
def test_a_refused_call_or_erasure_body_leaves_its_token_spent(
    token: Callable[[], str],
    as_sent: Callable[[str], Send],
    as_signed: Callable[[str], Send],
    code: Code,
) -> None:
    """Section 2: the id is spent once every token check passed. A call, document, approval or
    erasure body refused after that leaves it spent: the request sent again exactly as signed is
    refused as already used, and keeps nothing more."""
    store, signed = Recorded(), token()
    assert sent(as_sent(signed), store=store) == refused(code, spent=1)
    assert sent(as_signed(signed), store=store) == refused("already_used"), "sent as signed"


async def _spent_then(d: Door, token: str) -> object:
    """`token` after another token with the same id was accepted."""
    await d.token(sign(jti="t"), TOOL_CALL)
    return await d.token(token, TOOL_CALL)


def _call(text: str | None, params: dict[str, Any]) -> Send:
    """A call whose token signs `text` (none when None), sent with `params`."""
    return on_call(sign(text) if text else sign(), params)


def _params(tool: str, document: str) -> dict[str, Any]:
    """A call's params: `tool`, with `document` as its audience document."""
    return {"name": tool, "_meta": {"daimon/audience": document}}


UNREADABLE_OTHER = text_of(wire(server="x", place={"outcome": "unreadable", "retryable": True}))
CARD_ON_A_READ = text_of(wire(operation={"kind": "card_write", "id": "p", "op": "A" * 43}))
LIVE_BY_ROUTINE = text_of(wire(operation={"kind": "gate_off", "by": "routine", "op": "A" * 43}))
ROUTINE_SHARE = card("{}", tool="records_share", proof="routine")
FIRST_FAILED: dict[str, tuple[Send, Code, int]] = {
    # The token: its key, then its route, then its claims, its time, its lifetime, its
    # workspace and its one use, in that order.
    "key-before-issuer": (on_mcp(sign(key=OTHER, iss="x")), "unknown_key", 0),
    "route-before-time": (on_mcp(sign(purpose="erasure", iat=NOW - 300)), "other_route", 0),
    "method-before-time": (
        on_mcp(sign(TEXT, iat=NOW - 200, exp=NOW - 100), "tools/list"),
        "bad_token",
        0,
    ),
    "time-before-lifetime": (on_mcp(sign(iat=NOW - 1000, exp=NOW - 500)), "expired", 0),
    "lifetime-before-workspace": (on_mcp(sign(exp=NOW + 121, ws="other")), "lives_too_long", 0),
    "workspace-before-use": (
        lambda d: _spent_then(d, sign(jti="t", ws="other")),
        "other_workspace",
        1,
    ),
    # The erasure request: its token before its body, its digest before its reading.
    "erasure-token-before-body": (
        on_erasure(sign_erasure(ERASE_BODY, exp=NOW + 121), ERASE_BODY + b" "),
        "lives_too_long",
        0,
    ),
    "erasure-digest-before-reading": (
        on_erasure(sign_erasure(ERASE_BODY), b"not json"),
        "erasure_body_differs",
        1,
    ),
    # The call: its shape, then its document, its server, its place, its tool, its operation
    # and its approval.
    "shape-before-document": (_call(None, {"_meta": None}), "bad_call", 1),
    "hash-before-document": (_call(None, {"name": "records_search"}), "no_document", 1),
    "signature-before-version": (_call(TEXT, _params("x", VERSION_1)), "document_not_signed", 1),
    "server-before-place": (
        _call(UNREADABLE_OTHER, _params("x", UNREADABLE_OTHER)),
        "other_server",
        1,
    ),
    "operation-before-approval": (
        _call(CARD_ON_A_READ, _params("records_search", CARD_ON_A_READ)),
        "wrong_operation",
        1,
    ),
    # A write needing a person: the document before the registry, the registry before the
    # arguments string.
    "document-before-person": (
        _call(LIVE_BY_ROUTINE, _params("records_share", LIVE_BY_ROUTINE)),
        "document_unreadable",
        1,
    ),
    "person-before-arguments": (
        _call(ROUTINE_SHARE, _params("records_share", ROUTINE_SHARE)),
        "needs_a_card",
        1,
    ),
}


@pytest.mark.parametrize(("send", "code", "spent"), FIRST_FAILED.values(), ids=FIRST_FAILED.keys())
def test_the_first_failed_check_decides_the_refusal(send: Send, code: Code, spent: int) -> None:
    """Sections 2, 4 and 8: each request breaks two checks of successive steps, and the
    refusal is the first step's. (The place, tool and operation steps are crossed in full by
    `test_an_operation_runs_only_on_its_registered_kind_of_tool_and_never_unreadable`.)"""
    assert sent(send) == refused(code, spent=spent)


class _Text(str):
    """A subclass of `str`: not a plain string."""


IDENTITY = Identity("t", "daimon", NOW + 120, digest(TEXT))
SEARCH = {"name": "records_search"}
ENTRY: dict[str, tuple[Send, Code]] = {
    "credential-none": (on_mcp(None), "bad_token"),
    "credential-bytes": (on_mcp(b"x"), "bad_token"),
    "credential-number": (on_mcp(7), "bad_token"),
    "credential-list": (on_mcp(["x"]), "bad_token"),
    "credential-str-subclass": (on_mcp(_Text(sign())), "bad_token"),
    "method-number": (on_mcp(sign(), 7), "bad_token"),
    "method-list": (on_mcp(sign(), [TOOL_CALL]), "bad_token"),
    "method-object": (on_mcp(sign(), {"method": TOOL_CALL}), "bad_token"),
    "method-str-subclass": (on_mcp(sign(), _Text(TOOL_CALL)), "bad_token"),
    "erasure-credential-none": (on_erasure(None), "bad_token"),
    "erasure-credential-bytes": (on_erasure(b"x"), "bad_token"),
    "erasure-body-none": (on_erasure(ERASE_TOKEN, None), "erasure_malformed"),
    "erasure-body-text": (on_erasure(ERASE_TOKEN, ERASE_BODY.decode()), "erasure_malformed"),
    "erasure-body-bytearray": (on_erasure(ERASE_TOKEN, bytearray(ERASE_BODY)), "erasure_malformed"),
    "erasure-body-memoryview": (
        on_erasure(ERASE_TOKEN, memoryview(ERASE_BODY)),
        "erasure_malformed",
    ),
    "call-no-identity": (lambda d: d.call(None, SEARCH), "bad_call"),
    "call-identity-as-mapping": (
        lambda d: d.call({"document_sha": digest(TEXT)}, SEARCH),
        "bad_call",
    ),
    "call-no-params": (lambda d: d.call(IDENTITY, None), "bad_call"),
    "call-params-as-pairs": (lambda d: d.call(IDENTITY, [("name", "records_search")]), "bad_call"),
    "call-params-as-text": (lambda d: d.call(IDENTITY, "records_search"), "bad_call"),
}


@pytest.mark.parametrize(("send", "code"), ENTRY.values(), ids=ENTRY.keys())
def test_invalid_entry_values_are_refused_without_another_exception(send: Send, code: Code) -> None:
    """The input shapes a server can get wrong, each refused with its step's code before
    anything is verified or spent: a credential or method that is not a plain string, an
    erasure body that is not bytes, and a call without an identity and a params mapping."""
    assert sent(send) == refused(code)


# --- the request's method ---------------------------------------------------------------------

CALL = b'{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"x"'
BODIES: dict[str, tuple[bytes, tuple[str, bool]]] = {
    # A request body, and its method and whether its `_meta` is an explicit null.
    "a-tool-call": (CALL + b"}}", ("tools/call", False)),
    "initialize": (b'{"jsonrpc":"2.0","id":1,"method":"initialize"}', ("initialize", False)),
    "spaces-kept": (b'{"method":" tools/call "}', (" tools/call ", False)),
    "case-kept": (b'{"method":"Tools/Call"}', ("Tools/Call", False)),
    "non-ascii-kept": ('{"method":"tools/c\u00e4ll"}'.encode(), ("tools/c\u00e4ll", False)),
    "an-empty-method": (b'{"method":""}', ("", False)),
    "no-method": (b'{"params":{}}', ("", False)),
    "a-null-method": (b'{"method":null}', ("", False)),
    "a-number-method": (b'{"method":7}', ("", False)),
    "a-batch": (b"[" + CALL + b"}}]", ("", False)),
    "not-an-object": (b'"tools/call"', ("", False)),
    "not-json": (b"{", ("", False)),
    "empty": (b"", ("", False)),
    "not-utf-8": (b'{"method":"tools/call\xff"}', ("", False)),
    "utf-16": ('{"method":"tools/call"}'.encode("utf-16"), ("", False)),
    "a-repeated-key": (b'{"method":"tools/list","method":"tools/call"}', ("", False)),
    "nan": (CALL + b',"arguments":{"n":NaN}}}', ("", False)),
    "too-deep": (CALL + b',"arguments":' + b"[" * DEEP + b"]" * DEEP + b"}}", ("", False)),
    "null-meta": (CALL + b',"_meta":null}}', ("tools/call", True)),
    "an-empty-meta": (CALL + b',"_meta":{}}}', ("tools/call", False)),
    "null-params": (b'{"method":"tools/call","params":null}', ("tools/call", False)),
    "null-meta-without-a-method": (b'{"params":{"_meta":null}}', ("", True)),
}
"""What a request body names, read by the package's one JSON rule: the method exactly as
written or `""`, and an explicit null `_meta` kept apart from an absent one."""


@pytest.mark.parametrize(("body", "expected"), BODIES.values(), ids=BODIES.keys())
def test_request_method_preserves_the_method_and_explicit_null_meta(
    body: bytes, expected: tuple[str, bool]
) -> None:
    """Section 2: the method `Door.token` checks is the one the body names, never trimmed or
    changed; a body that names none readably gives `""`, so a tool call's token is refused on
    it. Section 4: an explicit null `_meta` is told apart from an absent one."""
    method, null_meta = request_method(body)
    assert (method, null_meta) == expected, "the method as written, and null kept apart"
    assert type(method) is str, "a plain string, as Door.token takes"


# --- the document at the call ------------------------------------------------------------------


@given(documents(readable=True))
def test_a_signed_document_reaches_the_tool_as_the_value_it_means(drawn: Drawn) -> None:
    """Oracle: section 3's meaning, built beside the draw. A read runs a read tool on its own
    arguments; a card write, its `op` made for this call (section 5), runs a write tool on the
    signed arguments."""
    document_wire, meant = drawn
    signed_arguments = '{"n":1}'
    reads = document_wire["operation"]["kind"] == "read"
    tool = "records_search" if reads else "records_add"
    if not reads:
        op = digest(f"{NAME}\n{tool}\n{signed_arguments}")
        document_wire["operation"]["op"] = op
        meant = dataclasses.replace(meant, operation=dataclasses.replace(meant.operation, op=op))
    call, ran = run_tool(
        text_of(document_wire),
        tool,
        arguments={"q": "x"},
        meta={"daimon/arguments": signed_arguments},
    )
    assert call.document == meant, "the document the tool is given is the one that was signed"
    assert call.arguments == ({"q": "x"} if reads else {"n": 1}), "on the right arguments"
    assert ran == [tool], "the tool ran"


@given(documents(readable=True), st.data())
def test_a_signed_document_that_breaks_the_contract_never_reaches_a_tool(
    drawn: Drawn, data: st.DataObject
) -> None:
    """Oracle: section 3 by rule (`support.BREAKS`): a key removed or added, a value of another
    JSON type. Even signed, such a document is refused at the document stage and runs nothing."""
    document_wire, _ = drawn
    code = data.draw(st.sampled_from(BREAKS))(document_wire, data)
    ran: list[str] = []
    send = dispatching(calling(text_of(document_wire), arguments={}), ran)
    assert sent(send) == refused(code, spent=1)
    assert ran == [], "no tool ran"


@given(st.data())
def test_a_document_changed_in_any_character_is_never_read(data: st.DataObject) -> None:
    """Oracle: only the exact string whose hash the token signed is read (section 4)."""
    at = data.draw(st.integers(0, len(TEXT) - 1))
    other = data.draw(ANY_CHARACTER.filter(lambda c: c != TEXT[at]))
    changed = {"daimon/audience": TEXT[:at] + other + TEXT[at + 1 :]}
    send = on_call(sign(TEXT), {"name": "records_search", "_meta": changed})
    assert sent(send) == refused("document_not_signed", spent=1), repr(other)


def test_the_document_is_hashed_exactly_as_sent_never_as_parsed() -> None:
    """Section 4: the same JSON with spaces is another string, so it was not signed."""
    spaced = {"daimon/audience": json.dumps(wire(), sort_keys=True)}
    send = on_call(sign(TEXT), {"name": "records_search", "_meta": spaced})
    assert sent(send) == refused("document_not_signed", spent=1)


def _deep(depth: int) -> str:
    """A document whose first Space's settings are nested `depth` lists deep."""
    return TEXT.replace('"folders":["a"]', '"k":' + "[" * depth + "]" * depth)


@given(
    st.text(ANY_CHARACTER, max_size=40)
    | JSON.map(lambda v: json.dumps(v))
    | st.sampled_from(["[" * 1500 + "]" * 1500, _deep(1500), _deep(50)])
)
def test_any_signed_text_as_the_document_reads_or_is_refused_never_another_error(text: str) -> None:
    """Oracle: section 4 refuses a document that does not fit at the document stage, deeply
    nested ones included."""
    try:
        signed = digest(text)
    except UnicodeEncodeError:  # a lone surrogate: no UTF-8 bytes, so nothing signed it
        signed = digest("")
    identity = identity_of(sign(aud_sha=signed))
    try:
        door().call(identity, {"name": "records_search", "_meta": {"daimon/audience": text}})
    except Refused as caught:
        assert caught.stage == "document", caught.code


OFF = {"outcome": "off"}
OTHER_SERVER = text_of(wire(server="another-server"))


@pytest.mark.parametrize(
    ("token", "meta", "code"),
    [
        (lambda: sign(), {"daimon/audience": TEXT}, "no_document"),
        (lambda: sign(TEXT), {}, "document_not_string"),
        (lambda: sign(TEXT), ABSENT, "document_not_string"),
        (lambda: sign(TEXT), {"daimon/audience": wire()}, "document_not_string"),
        (lambda: sign(VERSION_1), {"daimon/audience": VERSION_1}, "unknown_version"),
        (lambda: sign(OTHER_SERVER), {"daimon/audience": OTHER_SERVER}, "other_server"),
        (lambda: sign(aud_sha=""), {"daimon/audience": TEXT}, "document_not_signed"),
        (lambda: sign(aud_sha="not a digest"), {"daimon/audience": TEXT}, "document_not_signed"),
        (lambda: sign(aud_sha="\u00e9" * 43), {"daimon/audience": TEXT}, "document_not_signed"),
    ],
    ids=[
        "no-hash",
        "no-document",
        "no-meta",
        "document-as-object",
        "version-1",
        "another-server",
        "empty-hash",
        "malformed-hash",
        "non-ascii-hash",
    ],
)
def test_a_tool_call_needs_the_signed_version_2_document_for_this_server(
    token: Callable[[], str], meta: object, code: Code
) -> None:
    """Section 4: a tool call without a signed document is refused, never read as anything;
    `ABSENT` leaves `_meta` out."""
    given = {"name": "records_search", "arguments": {}, "_meta": meta}
    params = {key: value for key, value in given.items() if value is not ABSENT}
    assert sent(on_call(token(), params)) == refused(code, spent=1)


# --- the caller's email and the place's readers at the call -----------------------------------

ANA = "ana@example.test"
NOT_AN_EMAIL_PAIR: dict[str, tuple[object, object]] = {
    # The person's (`email`, `email_how`); `ABSENT` leaves the key out.
    "email-without-its-evidence": (ANA, None),
    "evidence-without-an-email": (None, "imported"),
    "no-email-key": (ABSENT, None),
    "no-email-how-key": (None, ABSENT),
    "no-email-how-key-with-an-email": (ANA, ABSENT),
    "signed-in-with-google": (ANA, "google_sign_in"),
    "made-by-an-admin": (ANA, "admin"),
    "imported-in-capitals": (ANA, "Imported"),
    "imported-with-a-space": (ANA, "imported "),
    "evidence-empty": (ANA, ""),
    "evidence-a-number": (ANA, 7),
    "evidence-true": (ANA, True),
    "upper-case": ("Ana@example.test", "imported"),
    "untrimmed": (" ana@example.test", "imported"),
    "trailing-newline": ("ana@example.test\n", "imported"),
    "no-at": ("ana", "imported"),
    "no-local-part": ("@example.test", "imported"),
    "no-domain": ("ana@", "imported"),
    "two-ats": ("ana@@example.test", "imported"),
    "a-space-inside": ("an a@example.test", "imported"),
    "a-hidden-character": ("ana\u200b@example.test", "imported"),
    "a-control-character": ("ana\x00@example.test", "imported"),
    "local-part-too-long": ("a" * 65 + "@example.test", "imported"),
    "domain-too-long": ("ana@" + "e" * 256, "imported"),
    "empty": ("", "imported"),
    "a-number": (7, "imported"),
    "a-list": ([ANA], "imported"),
}
"""Partial, mistyped, malformed and untrusted email pairs: section 3 reads only an `imported`
address in the contract's spelling, or two nulls."""


@pytest.mark.parametrize(("email", "how"), NOT_AN_EMAIL_PAIR.values(), ids=NOT_AN_EMAIL_PAIR.keys())
def test_an_invalid_email_pair_is_refused_before_dispatch(email: object, how: object) -> None:
    """Section 3 and 4: a signed document whose caller's email pair breaks the rules is refused
    at the document stage, its token spent, and no tool runs; a `Person` with the same pair
    cannot be built, so Daimon can never write one."""
    given = {"account": ACCOUNT, "email": email, "email_how": how, "github_id": None}
    person = {key: value for key, value in given.items() if value is not ABSENT}
    ran: list[str] = []
    send = dispatching(calling(text_of(wire(caller={"kind": "live", "person": person}))), ran)
    assert sent(send) == refused("document_unreadable", spent=1), "refused, its token spent"
    assert ran == [], "no tool ran"
    if ABSENT not in (email, how):
        with pytest.raises(ValueError):
            Person(ACCOUNT, email, how)  # pyright: ignore[reportArgumentType]


FACTS = wire(
    caller={"kind": "live", "person": {**NO_EMAIL, "email": ANA, "email_how": "imported"}},
    place={**wire()["place"], "all_readers_internal": True, "reader_emails": [ANA]},
)
"""A document with every identity and reader fact set: an imported email, every reader staff,
and a reserved reader list."""
CHANGED_FACTS: dict[str, tuple[tuple[str, ...], object]] = {
    # A path in the document, and the value that replaces the signed one: still version 2.
    "another-email": (("caller", "person", "email"), "ben@example.test"),
    "no-email": (("caller", "person"), dict(NO_EMAIL)),
    "another-account": (("caller", "person", "account"), "00000000-0000-4000-8000-0000000000b3"),
    "not-every-reader-staff": (("place", "all_readers_internal"), False),
    "another-reader": (("place", "reader_emails"), ["ben@example.test"]),
    "a-reader-added": (("place", "reader_emails"), [ANA, "ben@example.test"]),
    "no-reader-list": (("place", "reader_emails"), None),
}


@pytest.mark.parametrize(("path", "value"), CHANGED_FACTS.values(), ids=CHANGED_FACTS.keys())
def test_changed_identity_or_reader_facts_break_the_signature(
    path: tuple[str, ...], value: object
) -> None:
    """Section 4: the token signs the exact document. Another valid document, with one identity
    or reader fact changed, sent with the original document's token is `document_not_signed`,
    and nothing runs."""
    changed = json.loads(json.dumps(FACTS))
    *parents, last = path
    target = changed
    for part in parents:
        target = target[part]
    target[last] = value
    params = {"name": "records_search", "_meta": {"daimon/audience": text_of(changed)}}
    ran: list[str] = []
    assert sent(dispatching(on_call(sign(text_of(FACTS)), params), ran)) == refused(
        "document_not_signed", spent=1
    ), "refused, its token spent"
    assert ran == [], "no tool ran"
    assert run_tool(text_of(changed))[1] == ["records_search"], "signed as sent, it runs"


# --- the operation and the place at the call ---------------------------------------------------

PLACES: dict[str, dict[str, Any]] = {
    "off": OFF,
    "unplaced, no place": {"outcome": "unplaced", "evidence": "established"},
    "unplaced, facts missing": {"outcome": "unplaced", "evidence": "missing"},
    "unreadable, retryable": {"outcome": "unreadable", "retryable": True},
    "unreadable, final": {"outcome": "unreadable", "retryable": False},
    "placed": wire()["place"],
}
TOOLS = {
    "read": "records_search",
    "write": "records_add",
    "write-needing-a-person": "records_share",
    "unknown": "records_drop",
    "unnamed": "",
}


def contract_says(proof: str, tool: str, place: str) -> Code | None:
    """Sections 3, 4 and 5, in their words and order: a routine's write in no decided place is
    no document; an unreadable place refuses the call; a tool the server did not register is
    refused; a read runs only a registered read and a write only a registered write; a write
    needing a person runs only on a card. None: the tool runs."""
    if proof == "routine" and not place.startswith("placed"):
        return "document_unreadable"
    if place.startswith("unreadable"):
        return "place_unreadable"
    if tool in ("unknown", "unnamed"):
        return "unknown_tool"
    if proof == "read" and tool != "read":
        return "needs_a_card"
    if proof != "read" and tool == "read":
        return "wrong_operation"
    if proof not in ("read", "card") and tool == "write-needing-a-person":
        return "needs_a_card"
    return None


def test_an_operation_runs_only_on_its_registered_kind_of_tool_and_never_unreadable() -> None:
    """Exhaustive: a read and each way a write is approved, each kind of tool, each place."""
    arguments = "{}"
    for proof, tool, place in itertools.product(("read", *PROOFS), TOOLS, PLACES):
        name = TOOLS[tool]
        text = text_of(wire(place=PLACES[place]))
        if proof != "read":
            text = card(arguments, tool=name, proof=proof, place=PLACES[place])
        case = (proof, tool, place)
        expected = contract_says(proof, tool, place)
        if expected is None:
            call, ran = run_tool(text, name, meta={"daimon/arguments": arguments})
            assert ran == [name] and call.tool == name, case
            continue
        retryable = place == "unreadable, retryable" and expected == "place_unreadable"
        send = calling(text, name, meta={"daimon/arguments": arguments})
        assert sent(send) == refused(expected, spent=1, retryable=retryable), case


NOT_FOR_A_PERSON = {
    "missing": ABSENT,
    "not-a-string": {},
    "another-call": '{"x":1}',
    "not-json": "{",
}
"""What a write without a card on a write needing a person carries as its arguments string."""


@pytest.mark.parametrize("proof", ["operator", "rule", "admin", "routine"])
@pytest.mark.parametrize("given", NOT_FOR_A_PERSON.values(), ids=NOT_FOR_A_PERSON.keys())
def test_a_write_needing_a_person_refuses_any_other_approval_before_its_arguments(
    proof: str, given: object
) -> None:
    """Section 4: a write without a card on a tool that needs a person is `needs_a_card`, the
    registry checked before the arguments string is read or compared: missing, malformed or
    signed for another call, it is the same refusal. A card on that tool with the same string
    is `different_call`, and with its own string it runs."""
    meta = {} if given is ABSENT else {"daimon/arguments": given}
    text = card("{}", tool="records_share", proof=proof)
    assert sent(calling(text, "records_share", meta=meta)) == refused("needs_a_card", spent=1)
    pressed = card("{}", tool="records_share")
    assert sent(calling(pressed, "records_share", meta=meta)) == refused("different_call", spent=1)
    call, ran = run_tool(pressed, "records_share", meta={"daimon/arguments": "{}"})
    assert (call.arguments, call.signed_arguments, ran) == ({}, "{}", ["records_share"])


@pytest.mark.parametrize(
    ("document", "tool", "expected"),
    [
        (TEXT, "records_search", None),
        (card("{}", tool="records_share", proof="routine"), "records_share", "needs_a_card"),
        (card("{}"), "records_add", None),
    ],
    ids=["read", "restricted-write", "ordinary-write"],
)
def test_arguments_field_is_accessed_only_for_an_admitted_write(
    document: str, tool: str, expected: str | None
) -> None:
    class ObservedMeta(dict[str, object]):
        def __init__(self) -> None:
            super().__init__({"daimon/audience": document, "daimon/arguments": "{}"})
            self.looked_up: list[str] = []

        def get(self, key: str, default: object = None) -> object:
            self.looked_up.append(key)
            return super().get(key, default)

    meta = ObservedMeta()
    identity = Identity("t", "daimon", NOW + 120, digest(document))
    if expected is None:
        checked = door().call(identity, {"name": tool, "_meta": meta})
        assert checked.tool == tool
    else:
        with pytest.raises(Refused) as caught:
            door().call(identity, {"name": tool, "_meta": meta})
        assert caught.value.code == expected
    assert ("daimon/arguments" in meta.looked_up) == (tool == "records_add")


# --- a card write, at the call -----------------------------------------------------------------


@given(
    approved=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
    given_arguments=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
    own_call=st.booleans(),
    server=st.sampled_from([NAME, "another-server"]),
    signed_tool=st.sampled_from(["records_add", "records_publish"]),
    proof=st.sampled_from(sorted(PROOFS)),
)
def test_a_write_runs_only_for_exactly_this_call_and_only_on_the_signed_arguments(
    approved: dict[str, Any],
    given_arguments: dict[str, Any],
    own_call: bool,
    server: str,
    signed_tool: str,
    proof: str,
) -> None:
    """Oracle: section 5's digest, `op = SHA-256("<server>\\n<tool>\\n<arguments string>")`,
    the same for a card and for a write without one. Whatever the call's own `arguments` hold,
    the write runs exactly when `op` is for this server, this tool and this arguments string,
    and it runs on that string."""
    text = json.dumps(approved, separators=(",", ":"), ensure_ascii=False)
    document = card(text if own_call else text + " ", tool=signed_tool, server=server, proof=proof)
    runs = own_call and server == NAME and signed_tool == "records_add"
    meta = {"daimon/arguments": text}
    if not runs:
        send = calling(document, "records_add", arguments=given_arguments, meta=meta)
        assert sent(send) == refused("different_call", spent=1)
        return
    call, _ = run_tool(document, "records_add", arguments=given_arguments, meta=meta)
    assert call.arguments == approved, "it runs on the signed string, always"
    assert call.signed_arguments == text, "and keeps that string as received"


NOT_ONE_OBJECT: dict[str, tuple[object, str]] = {
    "none": (ABSENT, "{}"),
    "null": (None, "{}"),
    "object": ({}, "{}"),
    "list": ("[1]", "[1]"),
    "number": ("1", "1"),
    "surrogate": ("\ud800", ""),
}
"""What a call carries as `daimon/arguments`, and the string its card approved: a lone
surrogate has no UTF-8 bytes, so nothing signed it."""


@pytest.mark.parametrize("proof", ["card", "routine"])
@pytest.mark.parametrize(("given", "approved"), NOT_ONE_OBJECT.values(), ids=NOT_ONE_OBJECT.keys())
def test_a_write_without_one_approved_json_object_never_runs(
    given: object, approved: str, proof: str
) -> None:
    """Section 5: a card write runs on `_meta["daimon/arguments"]`, one string of one JSON
    object with UTF-8 bytes to sign. Absent, null, an object instead of a string, or a string of
    another JSON value, the write does not run, and the call's own arguments never stand in.
    (Strict JSON inside it: `test_each_signed_json_value_has_one_meaning`.)"""
    meta = {} if given is ABSENT else {"daimon/arguments": given}
    document = card(approved, proof=proof)
    send = calling(document, "records_add", arguments={}, meta=meta)
    assert sent(send) == refused("different_call", spent=1)


# --- the host's second check -----------------------------------------------------------------


def _verified(text: str, tool: str, **meta: Any) -> Call:
    return run_tool(text, tool, arguments={"q": 1}, meta=meta)[0]


WRITE = card('{"n":1}')
RECHECK: dict[str, tuple[Callable[[], tuple[Door, object, object]], Code | None]] = {
    # A door, the call it is given, the tool about to run; the refusal, or None: it may run.
    "the-read-it-verified": (
        lambda: (door(), _verified(TEXT, "records_search"), "records_search"),
        None,
    ),
    "the-write-it-verified": (
        lambda: (
            door(),
            _verified(WRITE, "records_add", **{"daimon/arguments": '{"n":1}'}),
            "records_add",
        ),
        None,
    ),
    "another-tool": (
        lambda: (
            door(),
            _verified(WRITE, "records_add", **{"daimon/arguments": '{"n":1}'}),
            "records_share",
        ),
        "different_call",
    ),
    "another-read": (
        lambda: (door(), _verified(TEXT, "records_search"), "records_list"),
        "different_call",
    ),
    "a-tool-that-is-no-name": (
        lambda: (door(), _verified(TEXT, "records_search"), None),
        "different_call",
    ),
    "not-a-call": (
        lambda: (door(), {"tool": "records_search"}, "records_search"),
        "different_call",
    ),
    "arguments-changed-after": (
        lambda: (
            door(),
            dataclasses.replace(
                _verified(WRITE, "records_add", **{"daimon/arguments": '{"n":1}'}),
                signed_arguments='{"n":2}',
            ),
            "records_add",
        ),
        "different_call",
    ),
    "signed-arguments-not-a-string": (
        lambda: (
            door(),
            dataclasses.replace(
                _verified(WRITE, "records_add", **{"daimon/arguments": '{"n":1}'}),
                signed_arguments={"daimon/arguments": '{"n":1}'},
            ),
            "records_add",
        ),
        "different_call",
    ),
    "another-servers-door": (
        lambda: (
            Door(
                "other",
                [KEY.public_key()],
                workspace=WORKSPACE,
                spent=MemorySpentIds(),
                reads=READS,
                writes=WRITES,
            ),
            _verified(TEXT, "records_search"),
            "records_search",
        ),
        "other_server",
    ),
    "a-door-that-needs-a-person": (
        lambda: (
            Door(
                NAME,
                [KEY.public_key()],
                workspace=WORKSPACE,
                spent=MemorySpentIds(),
                reads=READS,
                writes=WRITES,
                needs_a_person=WRITES,
            ),
            _verified(card("{}", proof="routine"), "records_add", **{"daimon/arguments": "{}"}),
            "records_add",
        ),
        "needs_a_card",
    ),
}


@pytest.mark.parametrize(("given", "code"), RECHECK.values(), ids=RECHECK.keys())
def test_a_hosts_second_check_is_the_door_s_own_check_of_the_operation(
    given: Callable[[], tuple[Door, object, object]], code: Code | None
) -> None:
    """Section 4: a server that runs a tool apart from where it called `Door.call` checks again,
    right before the tool runs, with `Door.recheck`: the verified call, for exactly that tool,
    by the same check of the operation, its signed arguments string included."""
    checking, call, tool = given()
    if code is None:
        checked = checking.recheck(call, tool)  # pyright: ignore[reportArgumentType]
        assert (checked.tool, checked.document, checked.arguments) == (
            call.tool,
            call.document,
            call.arguments,
        )
        return
    with pytest.raises(Refused) as caught:
        checking.recheck(call, tool)  # pyright: ignore[reportArgumentType]
    assert (caught.value.stage, caught.value.code) == (STAGES[code], code)


@pytest.mark.parametrize("proof", ["card", "routine"])
def test_second_check_returns_fresh_signed_write_arguments(proof: str) -> None:
    call = _verified(
        card('{"nested":{"n":1}}', proof=proof),
        "records_add",
        **{
            "daimon/arguments": '{"nested":{"n":1}}',
        },
    )
    nested = call.arguments["nested"]
    assert isinstance(nested, dict)
    nested["n"] = 2
    checked = door().recheck(call, "records_add")
    assert checked.arguments == {"nested": {"n": 1}}
    assert call.arguments == {"nested": {"n": 2}}


# --- the call itself -----------------------------------------------------------------------------


def _nested(depth: int) -> object:
    value: object = None
    for _ in range(depth):
        value = [value]
    return value


@given(
    st.dictionaries(
        st.sampled_from(["name", "arguments", "_meta", "other"]),
        JSON | st.just({"deep": _nested(1500)}),
    )
)
def test_any_call_params_are_checked_or_refused_never_another_error(params: dict[str, Any]) -> None:
    """Oracle: section 4 answers a call that does not fit with a refusal of the call, deeply
    nested arguments included."""
    identity = identity_of(sign(TEXT))
    try:
        door().call(identity, params)
    except Refused as caught:
        assert caught.stage in ("document", "approval"), caught.code


CYCLE: dict[str, object] = {}
CYCLE["self"] = CYCLE
NO_CALL: dict[str, dict[str, Any]] = {
    "no-name": {"arguments": {}},
    "name-number": {"name": 7, "arguments": {}},
    "arguments-list": {"name": "records_search", "arguments": [1]},
    "arguments-nan": {"name": "records_search", "arguments": {"n": float("nan")}},
    "arguments-number-key": {"name": "records_search", "arguments": {1: "x"}},
    "arguments-not-json": {"name": "records_search", "arguments": {"n": object()}},
    "arguments-cycle": {"name": "records_search", "arguments": CYCLE},
    "arguments-surrogate": {"name": "records_search", "arguments": {"k": "\ud800"}},
    "arguments-surrogate-key": {"name": "records_search", "arguments": {"\udc00": 1}},
    **(
        {"arguments-long-integer": {"name": "records_search", "arguments": {"n": 10**LIMIT}}}
        if LIMIT
        else {}
    ),
    "meta-text": {"name": "records_search", "_meta": "x"},
    "meta-null": {"name": "records_search", "_meta": None},
}


@pytest.mark.parametrize("params", NO_CALL.values(), ids=NO_CALL.keys())
def test_a_call_that_is_no_call_is_refused(params: dict[str, Any]) -> None:
    call = {"_meta": {"daimon/audience": TEXT}, **params}
    assert sent(on_call(sign(TEXT), call)) == refused("bad_call", spent=1), (
        "MCP's tools/call is a tool name and an arguments object of JSON"
    )


def test_a_read_runs_on_its_own_arguments_or_none() -> None:
    """Section 4, step 8: a read runs on its own arguments, `{}` when they are omitted or null.
    A mapping is copied to plain JSON values, apart from the caller's objects."""
    assert run_tool(TEXT, arguments={"q": "x"})[0].arguments == {"q": "x"}
    assert run_tool(TEXT)[0].arguments == {}, "no arguments are {}"
    assert run_tool(TEXT, arguments=None)[0].arguments == {}, "null arguments are {}"
    given: dict[str, Any] = {"q": ["x"], "inner": MappingProxyType({"k": [1]})}
    arguments = run_tool(TEXT, arguments=MappingProxyType(given))[0].arguments
    assert type(arguments) is dict and type(arguments["inner"]) is dict, "plain JSON"
    given["q"].append("y")
    given["added"] = True
    assert arguments == {"q": ["x"], "inner": {"k": [1]}}, "a copy of its own"


@pytest.mark.parametrize(
    "arguments",
    [ABSENT, None, [1], "x", {"n": float("nan")}, {1: "x"}, {"n": 2}, {"deep": _nested(1500)}],
    ids=["absent", "null", "list", "text", "nan", "number-key", "another", "deep"],
)
def test_a_card_write_ignores_the_callers_arguments(arguments: object) -> None:
    """Section 5: a card write runs on the approved string alone. The caller's own `arguments`,
    absent, null, not an object, not JSON or another object, neither stand in for it nor
    change it."""
    approved = '{"n":1}'
    params = {} if arguments is ABSENT else {"arguments": arguments}
    call, ran = run_tool(
        card(approved), "records_add", meta={"daimon/arguments": approved}, **params
    )
    assert (call.arguments, ran) == ({"n": 1}, ["records_add"])


MALFORMED = {
    "repeated-key": '"k":1,"k":2',
    "not-json": '"k":',
    "nan": '"k":NaN',
    "infinity": '"k":Infinity',
    "negative-infinity": '"k":-Infinity',
    "overflow": '"k":1e400',
    "negative-overflow": '"k":-1e400',
    "nested": '"k":' + "[" * DEEP + "]" * DEEP,
    "surrogate": '"k":"\\ud800"',
    "surrogate-key": '"\\udc00":1',
    **({"long-integer": '"k":1' + "0" * LIMIT} if LIMIT else {}),
}
"""Members of a JSON object with no one meaning, as JSON text."""
SIGNED_AT: dict[str, Refusal] = {
    "header": refused("bad_token"),
    "claims": refused("bad_token"),
    "document": refused("document_unreadable", spent=1),
    "arguments": refused("different_call", spent=1),
    "erasure": refused("erasure_malformed", spent=1),
}
"""Each signed JSON location, and the refusal of a value read there: in the token, before its
id is spent; after it, everywhere else."""
NO_JTI = json.dumps({k: v for k, v in claims().items() if k != "jti"})


def _in_place_of(member: str, members: str) -> str:
    """`members` as the value of `member`, an allowed one, when they are one `"k"` member."""
    return members.replace('"k":', f'"{member}":') if members.startswith('"k":') else members


def _send_with(location: str, members: str) -> Send:
    """A request whose JSON object at `location` holds `members`, signed as Daimon signs it:
    the token's header (as its `kid`) or claims (as its `jti`), so that no extra member is what
    refuses them, a Space's settings in the document, the approved arguments, or the erasure body
    (whose other members are ignored)."""
    match location:
        case "header":
            if members.startswith('"k":'):
                header = HEADER.replace(f'"kid":"{KID}"', _in_place_of("kid", members))
            else:
                header = HEADER[:-1] + "," + members + "}"
            return on_mcp(sign_raw(header, claims()))
        case "claims":
            payload = NO_JTI[:-1] + "," + _in_place_of("jti", members) + "}"
            if not members.startswith('"k":'):
                payload = json.dumps(claims())[:-1] + "," + members + "}"
            return on_mcp(sign_raw(HEADER, payload))
        case "document":
            return calling(TEXT.replace('"folders":["a"]', members), arguments={})
        case "arguments":
            text = "{" + members + "}"
            return calling(card(text), "records_add", meta={"daimon/arguments": text})
        case _:
            body = ERASE_BODY[:-1] + b"," + members.encode() + b"}"
            return on_erasure(sign_erasure(body), body)


def run(send: Send) -> object:
    """`send` through a fresh door, its answer awaited."""
    result = send(door())
    return asyncio.run(result) if inspect.iscoroutine(result) else result


@pytest.mark.parametrize(
    ("location", "members"),
    [
        pytest.param(location, members, id=f"{name}-{location}")
        for name, members in MALFORMED.items()
        for location in SIGNED_AT
        if not members.startswith('"\\') or location not in ("header", "claims")
    ],
)
def test_each_signed_json_value_has_one_meaning(location: str, members: str) -> None:
    """Section 3's strict JSON, one rule at every signed location: a repeated key, invalid
    syntax, NaN, either infinity, either overflow, an integer longer than the interpreter reads,
    nesting deeper than the reader goes, and an unpaired surrogate in a string or a key are each
    refused with the code of the field being read. The same member written validly is read
    (in the token, as a key id or token id). In the token each malformed value stands in an
    allowed member's place, so no extra member is what refuses it; a key with an unpaired
    surrogate can only be an extra member there, so it is sent only where an object's members
    are free: a Space's settings, the approved arguments and the erasure body."""
    valid = {"header": f'"k":"{KID}"', "claims": '"k":"t"'}.get(location, '"k":1')
    run(_send_with(location, valid))
    assert sent(_send_with(location, members)) == SIGNED_AT[location]


def _gives_up(*_: object, **__: object) -> NoReturn:
    raise RecursionError("forced")


CLAIMS_TEXT = json.dumps(claims())
GIVES_UP: dict[str, tuple[str, Send]] = {
    "header": (HEADER, on_mcp(sign_raw(HEADER, CLAIMS_TEXT))),
    "claims": (CLAIMS_TEXT, on_mcp(sign_raw(HEADER, CLAIMS_TEXT))),
    "document": (CARD, calling(CARD, "records_add")),
    "arguments": ("{}", calling(CARD, "records_add", meta={"daimon/arguments": "{}"})),
    "erasure": (ERASE_BODY.decode(), on_erasure(ERASE_TOKEN)),
}
"""At each signed location, the valid text read there, and a request that reads it."""


@pytest.mark.parametrize("location", SIGNED_AT)
def test_a_signed_string_the_reader_gives_up_on_is_refused_at_its_step(
    location: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Python's reader gives up on deep nesting (`RecursionError`) at a depth that depends on
    the machine's stack, so this forces it on the text read at each signed location: the
    token's header, read before any signature is checked, then its claims, the document, a
    write's arguments string and the erasure body, each after its signature or digest."""
    text, send = GIVES_UP[location]
    loads = json.loads

    def read(given: str, **options: Any) -> object:
        return _gives_up() if given == text else loads(given, **options)

    monkeypatch.setattr(_json, "json", SimpleNamespace(loads=read))
    assert sent(send) == SIGNED_AT[location]


def test_read_arguments_too_deep_to_walk_are_refused_at_the_document_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read's arguments are walked as JSON after the framework parsed them; Python's walk
    gives up on deep nesting at a depth that depends on the machine's stack, so this forces it.
    (Spaces off: a Space's settings are walked too, when its document is read.)"""
    arguments = {"q": "x"}
    walk = _json._walk

    def walk_or_give_up(value: object) -> object:
        return _gives_up() if value is arguments else walk(value)

    monkeypatch.setattr(_json, "_walk", walk_or_give_up)
    send = calling(text_of(wire(place=OFF)), arguments=arguments)
    assert sent(send) == refused("bad_call", spent=1)


# --- the erasure request -----------------------------------------------------------------------


def test_an_erasure_is_read_only_when_its_token_signs_this_body_and_operation() -> None:
    person = {
        "account_id": "acc",
        "chat_users": [{"platform": "chat", "user_id": "u"}],
        "emails": ["a@b.c"],
        "github_ids": ["9"],
    }
    body = erase_body(person=person)
    erasure = asyncio.run(door().erasure(sign_erasure(body), body))
    assert (erasure.op, erasure.request_id, erasure.account_id) == ("erase", "r-1", "acc"), "read"
    assert erasure.chat_users == ({"platform": "chat", "user_id": "u"},), "its chat users"
    assert (erasure.emails, erasure.github_ids) == (("a@b.c",), ("9",)), "its other ids"
    # Version 1 as it is: null or absent collections are empty, the account id is optional,
    # other members are ignored, and a request id need not be a UUID.
    lenient = erase_body(
        person={"account_id": None, "chat_users": None, "emails": None, "note": "x"}, extra=1
    )
    read = asyncio.run(door().erasure(sign_erasure(lenient), lenient))
    assert (read.account_id, read.chat_users, read.emails, read.github_ids) == (None, (), (), ())
    preview = erase_body(op="preview")
    assert asyncio.run(door().erasure(sign_erasure(preview, op="preview"), preview)).op == "preview"
    for token, received, code in [
        (sign_erasure(body), body + b" ", "erasure_body_differs"),
        (sign_erasure(body, body_sha="not a digest"), body, "erasure_body_differs"),
        (sign_erasure(body, op="preview"), body, "erasure_malformed"),
    ]:
        assert sent(on_erasure(token, received)) == refused(code, spent=1), code


def _chat_users(*users: object) -> bytes:
    return erase_body(person={"chat_users": list(users)})


NOT_SECTION_8 = {
    "not-utf-8": b"\xff",
    "not-json": b"{",
    "a-list": b"[]",
    "a-string": b'"erase"',
    "no-version": erase_body(v=ABSENT),
    "version-as-text": erase_body(v="1"),
    "version-as-float": erase_body(v=1.0),
    "version-true": erase_body(v=True),
    "version-2": erase_body(v=2),
    "no-operation": erase_body(op=ABSENT),
    "unknown-operation": erase_body(op="delete"),
    "operation-case": erase_body(op="Erase"),
    "no-request-id": erase_body(request_id=ABSENT),
    "request-id-number": erase_body(request_id=7),
    "request-id-empty": erase_body(request_id=""),
    "request-id-blank": erase_body(request_id=" \t"),
    "no-person": erase_body(person=ABSENT),
    "null-person": erase_body(person=None),
    "person-list": erase_body(person=[]),
    "chat-users-text": erase_body(person={"chat_users": "u"}),
    "chat-users-object": erase_body(person={"chat_users": {}}),
    "emails-text": erase_body(person={"emails": "a@b.c"}),
    "github-ids-number": erase_body(person={"github_ids": 9}),
    "chat-user-text": _chat_users("u"),
    "chat-user-list": _chat_users([]),
    "chat-user-no-platform": _chat_users({"user_id": "u"}),
    "chat-user-no-user-id": _chat_users({"platform": "chat"}),
    "chat-user-platform-number": _chat_users({"platform": 7, "user_id": "u"}),
    "chat-user-id-number": _chat_users({"platform": "chat", "user_id": 7}),
    "chat-user-workspace-number": _chat_users({"platform": "chat", "user_id": "u", "workspace": 7}),
    "email-number": erase_body(person={"emails": [7]}),
    "github-id-null": erase_body(person={"github_ids": [None]}),
    "account-id-number": erase_body(person={"account_id": 7}),
}
"""Erasure bodies that do not fit section 8, each signed by its own token."""


@pytest.mark.parametrize("body", NOT_SECTION_8.values(), ids=NOT_SECTION_8.keys())
def test_an_erasure_request_that_does_not_fit_section_8_is_refused(body: bytes) -> None:
    """Section 8: strict UTF-8 JSON, one object, `v` the integer 1, `op` `preview` or `erase`,
    a request id that is not blank, a `person` object, its collections lists, each chat user an
    object with a `platform` and a `user_id`, and every id a string."""
    assert sent(on_erasure(sign_erasure(body), body)) == refused("erasure_malformed", spent=1)


@given(st.one_of(st.binary(max_size=60), JSON.map(lambda v: json.dumps(v).encode())))
def test_any_signed_erasure_body_reads_or_is_refused_never_another_error(body: bytes) -> None:
    """Oracle: section 8 answers a request that does not fit with a 401 (stage `door`)."""
    try:
        erasure = asyncio.run(door().erasure(sign_erasure(body), body))
    except Refused as caught:
        assert caught.code == "erasure_malformed", caught.code
        return
    assert isinstance(erasure, Erasure) and erasure.op == "erase", "an erase, as signed"
    assert erasure.request_id.strip(), "with its request id"


# --- what a server answers ---------------------------------------------------------------------


def test_every_refusal_is_answered_at_its_step_of_section_4() -> None:
    assert set(STAGES) == set(get_args(Code)), "every code is placed in the table, and no other"
    for code, stage in STAGES.items():
        refused = Refused(code)
        assert (refused.stage, bool(refused.reason), refused.retryable) == (stage, True, False), (
            code
        )
    assert Refused("document_unreadable", "room must be a string").reason == "room must be a string"


def test_a_write_result_carries_only_what_its_outcome_allows() -> None:
    assert write_result("Added 7.") == {
        "content": [{"type": "text", "text": "Added 7."}],
        "isError": False,
    }, "a done write"
    unconfirmed = write_result("Sent.", outcome="unconfirmed")
    assert unconfirmed["isError"] is True, "an unconfirmed write is an error result"
    assert unconfirmed["_meta"] == {"daimon/outcome": "unconfirmed"}, "that says so"
    linked = write_result("Added.", link="https://x.example/7")
    assert linked["_meta"] == {"daimon/link": "https://x.example/7"}, "a done write's link"
    failed = write_result("No.", outcome="failed", link="https://x.example/7")
    assert "_meta" not in failed, "a failed write shows no link"
