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
import uuid
from collections.abc import Awaitable, Callable
from types import MappingProxyType, SimpleNamespace
from typing import Any, NoReturn, get_args

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from daimon_door import (
    Call,
    CardWrite,
    Code,
    Door,
    Erasure,
    Identity,
    MemorySpentIds,
    Refused,
    SpentIds,
    Stage,
    _door,
    _json,
    key_id,
    write_result,
)
from hypothesis import assume, example, given
from hypothesis import strategies as st

from .support import BREAKS, JSON, NAME, Drawn, documents, text_of

WORKSPACE = "chat:workspace-1"
KEY = Ed25519PrivateKey.generate()
OTHER = Ed25519PrivateKey.generate()
NOW = 1_800_000_000
LEEWAY = 5
"""The seconds of leeway the contract states (section 2)."""
READS = {"records_search"}
WRITES = {"records_add"}
ACCOUNT = "00000000-0000-4000-8000-0000000000a2"
TOOL_CALL = "tools/call"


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
        clock=lambda: now,
    )


def sign(
    text: str | None = None,
    *,
    key: Ed25519PrivateKey = KEY,
    drop: tuple[str, ...] = (),
    headers: dict[str, Any] | None = None,
    **claims: Any,
) -> str:
    """A token as section 2 says Daimon signs one, for the document `text` when given; `claims`
    replace, `drop` removes."""
    payload: dict[str, Any] = {
        "iss": "daimon",
        "aud": NAME,
        "iat": NOW,
        "exp": NOW + 120,
        "jti": uuid.uuid4().hex,
        "ws": WORKSPACE,
    }
    if text is not None:
        payload["aud_sha"] = digest(text)
    payload = {k: v for k, v in (payload | claims).items() if k not in drop}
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


HEADER = f'{{"alg":"EdDSA","typ":"JWT","kid":"{key_id(KEY.public_key())}"}}'
"""A valid header's text, for `KEY`."""


def other_spelling(token: str) -> str:
    """`token` with its signature's last character replaced by the one character that decodes to
    the same bytes: 64 bytes are 86 base64url characters, the last carrying two unused bits."""
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    return token[:-1] + alphabet[alphabet.index(token[-1]) ^ 1]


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


def identity_of(token: str, *, now: float = NOW, method: str = "tools/call") -> Identity:
    return asyncio.run(door(now=now).token(token, method))


def refusal(run: Callable[[], object]) -> tuple[str, Code]:
    with pytest.raises(Refused) as refused:
        run()
    return refused.value.stage, refused.value.code


def wire(**change: Any) -> dict[str, Any]:
    """A valid document: a read in a room of the Space `alpha`."""
    return {
        "v": 2,
        "server": NAME,
        "caller": {"kind": "live", "person": {"account": ACCOUNT}},
        "operation": {"kind": "read"},
        "place": {
            "outcome": "placed",
            "kind": "space",
            "room": "room-1",
            "thread": None,
            "spaces": [{"name": "alpha", "settings": {"folders": ["a"]}}],
            "history": {"rooms": ["chat:w:room-1"], "closed_threads": [], "open_threads": []},
        },
        **change,
    }


def run_tool(
    text: str, tool: str = "records_search", ran: list[str] | None = None, **params: Any
) -> tuple[Call, list[str]]:
    """The call sent as Daimon sends it, with `text` as its signed document, through `Door.call`
    to a server that runs the tool it names only when the call is verified: the verified call
    and the tools that ran, recorded in `ran` when given, so a refusal leaves its record."""
    ran = [] if ran is None else ran
    meta = {"daimon/audience": text, **params.pop("meta", {})}
    call = door().call(identity_of(sign(text)), {"name": tool, "_meta": meta, **params})
    ran.append(call.tool)
    return call, ran


# --- the token -------------------------------------------------------------------------------


@given(st.data())
def test_a_token_changed_in_any_byte_is_never_accepted(data: st.DataObject) -> None:
    """Oracle: only the token Daimon signed verifies. Any byte of its header, claims or
    signature changed is refused at the door."""
    parts = sign(text_of(wire())).split(".")
    which = data.draw(st.integers(0, 2))
    raw = bytearray(base64.urlsafe_b64decode(parts[which] + "=" * (-len(parts[which]) % 4)))
    raw[data.draw(st.integers(0, len(raw) - 1))] ^= data.draw(st.integers(1, 255))
    parts[which] = b64(bytes(raw))
    assert refusal(lambda: identity_of(".".join(parts)))[0] == "door"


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
        jwt.PyJWS().encode(
            nested, KEY, algorithm="EdDSA", headers={"kid": key_id(KEY.public_key())}
        )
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
    except Refused as refused:
        assert refused.stage == "door", refused.code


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
    assert refusal(lambda: identity_of(changed))[0] == "door"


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


@pytest.mark.parametrize(
    ("token", "code"),
    [
        # The credential: one token, bare or after one `Bearer` and ASCII spaces, nothing else.
        (lambda: "", "bad_token"),
        (lambda: "   ", "bad_token"),
        (lambda: "Bearer", "bad_token"),
        (lambda: "Bearer ", "bad_token"),
        (lambda: f"Basic {sign()}", "bad_token"),
        (lambda: f"Bearer Bearer {sign()}", "bad_token"),
        (lambda: f"Bearer\t{sign()}", "bad_token"),
        (lambda: f"{sign()}\n", "bad_token"),
        (lambda: f"\u00a0{sign()}", "bad_token"),
        (lambda: f"{sign()}\x00", "bad_token"),
        (lambda: f"{sign()} more", "bad_token"),
        (lambda: f"{sign()}.more", "bad_token"),
        (lambda: sign().replace(".", ". ", 1), "bad_token"),
        (lambda: sign().replace(".", "\u00e9.", 1), "bad_token"),
        (lambda: sign().rsplit(".", 1)[0], "bad_token"),
        (lambda: "." + sign().split(".", 1)[1], "bad_token"),
        (lambda: sign().replace(".", "=.", 1), "bad_token"),
        (lambda: other_spelling(sign()), "bad_token"),
        # The header: read before any signature is checked.
        (lambda: sign_raw(b"\xff", claims()), "bad_token"),
        (lambda: sign_raw("not json", claims()), "bad_token"),
        (lambda: sign(key=OTHER), "unknown_key"),
        (lambda: sign_raw('{"alg":"EdDSA","typ":"JWT"}', claims()), "unknown_key"),
        (lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":""}', claims()), "unknown_key"),
        (lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":null}', claims()), "bad_token"),
        (lambda: sign_raw(HEADER.replace('"alg":"EdDSA",', ""), claims()), "bad_token"),
        # A key the server holds, and a signature that is not its own.
        (lambda: sign().rsplit(".", 1)[0] + "." + b64(bytes(64)), "bad_token"),
        # The signed claims: UTF-8 JSON, one object, each key once.
        (lambda: sign_raw(HEADER, b"\xff"), "bad_token"),
        (lambda: sign_raw(HEADER, "not json"), "bad_token"),
        (lambda: sign_raw(HEADER, "[]"), "bad_token"),
        (lambda: sign_raw(HEADER, json.dumps(claims())[:-1] + ',"jti":"again"}'), "bad_token"),
        # The header is exactly `alg` (EdDSA), `typ` (JWT) and `kid`, read as strict JSON.
        (lambda: sign(headers={"typ": None}), "bad_token"),
        (lambda: sign(headers={"typ": "at+jwt"}), "bad_token"),
        (
            lambda: sign_raw(
                f'{{"alg":"HS256","typ":"JWT","kid":"{key_id(KEY.public_key())}"}}', claims()
            ),
            "bad_token",
        ),
        (lambda: sign(headers={"cty": "JWT"}), "bad_token"),
        (lambda: sign_raw('{"alg":"EdDSA","typ":"JWT","kid":7}', claims()), "bad_token"),
        (
            lambda: sign_raw(
                f'{{"alg":"EdDSA","typ":"JWT","typ":"JWT","kid":"{key_id(KEY.public_key())}"}}',
                claims(),
            ),
            "bad_token",
        ),
        (lambda: sign_raw("[]", claims()), "bad_token"),
        (lambda: sign(iss="someone"), "bad_token"),
        # The issuer and the audience are compared whole, never as a substring or a list.
        (lambda: sign(iss="dai"), "bad_token"),
        (lambda: sign(iss=""), "bad_token"),
        (lambda: sign(iss=["daimon"]), "bad_token"),
        (lambda: sign(aud="another-server"), "bad_token"),
        (lambda: sign(aud=[NAME]), "bad_token"),
        (lambda: sign(jti=""), "bad_token"),
        (lambda: sign(jti=7), "bad_token"),
        (lambda: sign(ws=7), "bad_token"),
        (lambda: sign(aud_sha=7), "bad_token"),
        # A token signs a document's hash or has no such claim: never a null one.
        (lambda: sign(aud_sha=None), "bad_token"),
        (lambda: sign(exp="soon"), "bad_token"),
        (lambda: sign(iat=True), "bad_token"),
        (lambda: sign(exp=NOW + 120.0), "bad_token"),
        (lambda: sign(exp=float("inf")), "bad_token"),
        (lambda: sign(exp=float("nan")), "bad_token"),
        (
            lambda: jwt.encode(
                {"iss": "daimon", "aud": NAME},
                None,
                algorithm="none",
                headers={"kid": key_id(KEY.public_key())},
            ),
            "bad_token",
        ),
        (lambda: sign(exp=NOW - 10, iat=NOW - 130), "expired"),
        (lambda: sign(iat=NOW + 60, exp=NOW + 180), "expired"),
        (lambda: sign(iat=NOW + LEEWAY + 1, exp=NOW + 126), "expired"),
        (lambda: sign(iat=10**400, exp=10**400), "expired"),
        (lambda: sign(exp=NOW + 121), "lives_too_long"),
        # A token expires after it is issued: `0 < exp - iat`.
        (lambda: sign(exp=NOW), "bad_token"),
        (lambda: sign(iat=NOW + 1, exp=NOW), "bad_token"),
        (lambda: sign(exp=10**400), "lives_too_long"),
        (lambda: sign(ws="chat:workspace-2"), "other_workspace"),
        (lambda: sign(ws=""), "other_workspace"),
    ],
)
def test_a_token_that_breaks_one_rule_is_refused_at_the_door_with_its_code(
    token: Callable[[], str], code: Code
) -> None:
    assert refusal(lambda: identity_of(token())) == ("door", code), "refused at the door"


ERASURE_CLAIMS = ("iss", "aud", "iat", "exp", "jti", "op", "body_sha")
"""The erasure route's claims besides `purpose`."""


@pytest.mark.parametrize(
    ("route", "change", "code"),
    [
        *(("mcp", {"drop": (claim,)}, "bad_token") for claim in ROUTE_CLAIMS),
        *(("mcp", {claim: value}, "bad_token") for claim, value in OTHER_CLAIMS.items()),
        ("mcp", {"purpose": "erasure"}, "other_route"),
        ("mcp", {"purpose": "mcp"}, "other_route"),
        ("mcp", {"purpose": None}, "bad_token"),
        *(("erasure", {"drop": (claim,)}, "bad_token") for claim in ERASURE_CLAIMS),
        ("erasure", {"drop": ("purpose",)}, "other_route"),
        ("erasure", {"purpose": None}, "other_route"),
        ("erasure", {"purpose": "mcp"}, "other_route"),
        ("erasure", {"ws": WORKSPACE}, "bad_token"),
        ("erasure", {"aud_sha": "x"}, "bad_token"),
        ("erasure", {"nbf": NOW}, "bad_token"),
        ("erasure", {"sub": "chat:1"}, "bad_token"),
        ("erasure", {"op": 7}, "bad_token"),
        ("erasure", {"body_sha": None}, "bad_token"),
    ],
)
def test_the_two_routes_accept_only_their_own_claim_sets(
    route: str, change: dict[str, Any], code: Code
) -> None:
    """Section 2's table: the MCP route takes exactly its six claims (and `aud_sha`), the
    erasure route exactly its five common claims, `purpose`, `op` and `body_sha`. A `purpose`
    that is not null is the other route's; on the erasure route only `"erasure"` is its own."""
    if route == "mcp":
        token = sign(**change)
        assert refusal(lambda: asyncio.run(door().token(token, TOOL_CALL))) == ("door", code)
        return
    erasure = _erasure_token(ERASE_BODY, **change)
    assert refusal(lambda: asyncio.run(door().erasure(erasure, ERASE_BODY))) == ("door", code)


def test_a_token_lives_at_most_the_120_seconds_daimon_signs() -> None:
    assert identity_of(sign(exp=NOW + 120)).expires_at == NOW + 120, "120 seconds is accepted"


def test_a_verified_token_is_a_typed_identity_that_names_nobody() -> None:
    """Who is calling comes from the document (section 3): the identity carries none of it."""
    text = text_of(wire())
    identity = identity_of(f"bearer {sign(text, jti='call-1')}")
    assert identity == Identity("call-1", "daimon", NOW + 120, digest(text)), "the token's own"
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
    null = sign(aud_sha=None)
    assert refusal(lambda: identity_of(null, method=method)) == ("door", "bad_token"), "null"
    text, spent = text_of(wire()), MemorySpentIds(lambda: NOW)
    signed = sign(text)
    assert refusal(lambda: asyncio.run(door(spent).token(signed, method))) == ("door", "bad_token")
    assert asyncio.run(door(spent).token(signed, TOOL_CALL)).document_sha == digest(text), (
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
    crossed = sign(key=OTHER, headers={"kid": key_id(KEY.public_key())})
    assert refusal(lambda: asyncio.run(door(keys=both).token(crossed, TOOL_CALL))) == (
        "door",
        "bad_token",
    ), "signed by the other held key"
    token = sign(key=OTHER)
    assert refusal(lambda: asyncio.run(door(keys=[KEY.public_key()]).token(token, TOOL_CALL))) == (
        "door",
        "unknown_key",
    ), "the dropped key's tokens are refused"
    assert asyncio.run(door(keys=[KEY.public_key()] * 2).token(sign(), TOOL_CALL)).token_id
    monkeypatch.setattr(_door, "key_id", lambda key: "one-kid")
    with pytest.raises(ValueError, match="one key id"):
        door(keys=both)


PEM = KEY.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
JWK = {
    "kty": "OKP",
    "crv": "Ed25519",
    "x": b64(KEY.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)),
}


@pytest.mark.parametrize(
    "keys",
    [
        "not a key",
        "",
        "[]",
        PEM + "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEA",
        PEM + "trailing",
        PEM.replace("PUBLIC KEY", "PRIVATE KEY"),
        json.dumps([JWK, "x"]),
        json.dumps([list(JWK.items())]),
        json.dumps({"keys": [JWK]}),
        json.dumps({**JWK, "crv": "X25519"}),
        [],
        [PEM],
        PEM.encode(),
        [KEY.public_key(), KEY],
    ],
    ids=[
        "not-a-key",
        "empty",
        "no-jwk",
        "incomplete-pem",
        "pem-and-more",
        "private-pem",
        "jwk-and-text",
        "jwk-as-pairs",
        "jwk-set",
        "x25519-jwk",
        "no-key-object",
        "pem-as-object",
        "pem-bytes",
        "private-key-object",
    ],
)
def test_the_keys_are_read_as_daimon_prints_them_pem_or_jwk(keys: Any) -> None:
    """PEM blocks one after another, one JWK or a list of JWKs, or Ed25519 public key objects:
    each held key derived by its raw bytes, whatever label a JWK carries. Anything else, an
    incomplete or extra part included, keeps the door from being built."""
    pem = (
        PEM
        + OTHER.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
    )
    labelled = {**JWK, "kid": "admin-label"}
    for good in (pem, json.dumps(JWK), json.dumps([labelled])):
        assert asyncio.run(door(keys=good).token(sign(), TOOL_CALL)).token_id, good
    by_label = sign(headers={"kid": "admin-label"})
    assert refusal(
        lambda: asyncio.run(door(keys=json.dumps([labelled])).token(by_label, TOOL_CALL))
    ) == ("door", "unknown_key"), "a JWK's own label names no key"
    with pytest.raises(ValueError):
        Door(NAME, keys, workspace=WORKSPACE, spent=MemorySpentIds(), reads=(), writes=())


@pytest.mark.parametrize(
    ("given", "error"),
    [
        ({"writes": "records_add"}, TypeError),
        ({"reads": b"records_search"}, TypeError),
        ({"reads": {"records_add"}, "writes": {"records_add"}}, ValueError),
        ({"reads": {7}}, TypeError),
        ({"writes": [""]}, ValueError),
        ({"name": 7}, TypeError),
        ({"name": ""}, ValueError),
        ({"workspace": None}, TypeError),
        ({"workspace": ""}, ValueError),
        ({"issuer": 7}, TypeError),
        ({"keys": []}, ValueError),
    ],
)
def test_a_door_is_built_only_with_its_workspace_and_two_lists_of_tool_names(
    given: dict[str, Any], error: type[Exception]
) -> None:
    """A string is a collection of its letters: taken as a list, every real tool would be
    unknown. A tool is a read or a write, never both, and has a name. The server's name, its
    workspace and the issuer are strings, and a door holds at least one key."""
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


class Kept:
    """A store that records what `Door` asks it to keep."""

    def __init__(self) -> None:
        self.asked: list[tuple[str, int]] = []

    async def spend(self, token_id: str, retain_until: int) -> bool:
        self.asked.append((token_id, retain_until))
        return True


@given(lifetime=st.integers(1, 120), at=st.integers(-2 * LEEWAY, 140))
def test_a_spent_id_is_kept_until_the_last_second_its_token_is_accepted_and_no_longer(
    lifetime: int, at: int
) -> None:
    """Oracle: section 2, with its leeway. A token is accepted from `LEEWAY` seconds before
    its `iat` to `LEEWAY` seconds after its `exp`, and refused as expired outside. Its id is kept
    until exactly the last second it is accepted: accepted then, refused one second later."""
    token = sign(iat=NOW, exp=NOW + lifetime, jti="t")
    kept = Kept()
    try:
        asyncio.run(door(kept, now=NOW + at).token(token, TOOL_CALL))
    except Refused as refused:
        assert refused.code == "expired", refused.code
        assert not -LEEWAY <= at <= lifetime + LEEWAY, "refused only outside its time"
        return
    assert -LEEWAY <= at <= lifetime + LEEWAY, "accepted only inside its time"
    ((_, retain_until),) = kept.asked
    assert retain_until == NOW + lifetime + LEEWAY, "kept until the last second it is accepted"
    assert asyncio.run(door(Kept(), now=retain_until).token(token, TOOL_CALL)).token_id == "t"
    assert refusal(
        lambda: asyncio.run(door(Kept(), now=retain_until + 1).token(token, TOOL_CALL))
    ) == (
        "door",
        "expired",
    ), "one second later it is expired, so the id may go"
    for outside in (retain_until + 0.001, NOW - LEEWAY - 0.001):
        assert refusal(
            lambda now=outside: asyncio.run(door(Kept(), now=now).token(token, TOOL_CALL))
        ) == ("door", "expired"), f"a fraction of a second outside, at {outside}"
    assert asyncio.run(door(Kept(), now=NOW - LEEWAY).token(token, TOOL_CALL)).token_id == "t"


Send = Callable[[Door], Awaitable[object]]
"""A request sent through a door."""
ERASE_BODY = json.dumps({"v": 1, "op": "erase", "request_id": "r-1", "person": {}}).encode()


@pytest.mark.parametrize(
    ("send", "code"),
    [
        (lambda d: d.token(sign(key=OTHER), TOOL_CALL), "unknown_key"),
        (lambda d: d.token(other_spelling(sign()), TOOL_CALL), "bad_token"),
        (lambda d: d.token(sign(iss="someone"), TOOL_CALL), "bad_token"),
        (lambda d: d.token(sign(purpose="erasure"), TOOL_CALL), "other_route"),
        (lambda d: d.token(sign(iat=NOW - 200, exp=NOW - 100), TOOL_CALL), "expired"),
        (lambda d: d.token(sign(exp=NOW + 121), TOOL_CALL), "lives_too_long"),
        (lambda d: d.token(sign(ws="chat:workspace-2"), TOOL_CALL), "other_workspace"),
        (lambda d: d.token(sign(text_of(wire())), "tools/list"), "bad_token"),
        (lambda d: d.token(sign(aud_sha=None), "initialize"), "bad_token"),
        (lambda d: d.token(sign(), None), "bad_token"),
        (lambda d: d.token(sign(), b"tools/call"), "bad_token"),
        (lambda d: d.erasure(_erasure_token(ERASE_BODY, key=OTHER), ERASE_BODY), "unknown_key"),
        (lambda d: d.erasure(_erasure_token(ERASE_BODY, ws=WORKSPACE), ERASE_BODY), "bad_token"),
        (lambda d: d.erasure(sign(), ERASE_BODY), "other_route"),
        (lambda d: d.erasure(_erasure_token(ERASE_BODY, exp=NOW - 10), ERASE_BODY), "expired"),
        (
            lambda d: d.erasure(_erasure_token(ERASE_BODY, exp=NOW + 121), ERASE_BODY),
            "lives_too_long",
        ),
    ],
)
def test_a_refused_token_spends_no_id(send: Send, code: Code) -> None:
    """Section 2: every token check of either route runs before the id is spent, the request's
    method included, and a method that is not a plain string is refused before anything."""
    kept = Kept()
    assert refusal(lambda: asyncio.run(send(door(kept)))) == ("door", code)
    assert kept.asked == [], "nothing spent"


@pytest.mark.parametrize("erasure_first", [True, False])
def test_a_spent_id_is_shared_by_the_mcp_and_erasure_routes(erasure_first: bool) -> None:
    """Section 2: both routes accept each token id once, from one store, whichever route and
    whichever door on that store spends it first."""
    shared = MemorySpentIds(lambda: NOW)
    erasures, calls = door(shared), door(shared)

    def erase() -> Awaitable[object]:
        return erasures.erasure(_erasure_token(ERASE_BODY, jti="one"), ERASE_BODY)

    def call() -> Awaitable[object]:
        return calls.token(sign(jti="one"), TOOL_CALL)

    first, second = (erase, call) if erasure_first else (call, erase)
    asyncio.run(first())
    assert refusal(lambda: asyncio.run(second())) == ("door", "already_used")


def test_a_refused_call_or_erasure_body_leaves_its_token_spent() -> None:
    """Section 2: the id is spent once every token check passed. A call, document, approval or
    erasure body refused after that leaves it spent: the same token sent again is refused."""
    one = door()
    text = text_of(wire())
    token = sign(text)
    identity = asyncio.run(one.token(token, TOOL_CALL))
    tampered = {"name": "records_search", "_meta": {"daimon/audience": text + " "}}
    assert refusal(lambda: one.call(identity, tampered)) == ("document", "document_not_signed")
    assert refusal(lambda: asyncio.run(one.token(token, TOOL_CALL))) == ("door", "already_used")
    no_id = json.dumps({"v": 1, "op": "erase", "person": {}}).encode()
    for signed, sent, code in (
        (ERASE_BODY, ERASE_BODY + b" ", "erasure_body_differs"),
        (no_id, no_id, "erasure_malformed"),
    ):
        erasure = _erasure_token(signed)
        assert refusal(lambda e=erasure, b=sent: asyncio.run(one.erasure(e, b))) == ("door", code)
        again = refusal(lambda e=erasure, b=signed: asyncio.run(one.erasure(e, b)))
        assert again == ("door", "already_used"), code


async def _spent_then(d: Door, token: str) -> object:
    """`token` after another token with the same id was accepted."""
    await d.token(sign(jti="t"), TOOL_CALL)
    return await d.token(token, TOOL_CALL)


def _call(text: str | None, params: dict[str, Any]) -> Callable[[Door], object]:
    """A call whose token signs `text`, sent with `params`."""
    return lambda d: d.call(identity_of(sign(text) if text else sign()), params)


TEXT = text_of(wire())
UNREADABLE_OTHER = text_of(wire(server="x", place={"outcome": "unreadable", "retryable": True}))
CARD_ON_A_READ = text_of(wire(operation={"kind": "card_write", "id": "p", "op": "A" * 43}))


@pytest.mark.parametrize(
    ("send", "refused"),
    [
        # The token: its key, then its route, then its claims, its time, its lifetime, its
        # workspace and its one use, in that order.
        (
            lambda d: asyncio.run(d.token(sign(key=OTHER, iss="x"), TOOL_CALL)),
            ("door", "unknown_key"),
        ),
        (
            lambda d: asyncio.run(d.token(sign(purpose="erasure", iat=NOW - 300), TOOL_CALL)),
            ("door", "other_route"),
        ),
        (
            lambda d: asyncio.run(d.token(sign(TEXT, iat=NOW - 200, exp=NOW - 100), "tools/list")),
            ("door", "bad_token"),
        ),
        (
            lambda d: asyncio.run(d.token(sign(iat=NOW - 1000, exp=NOW - 500), TOOL_CALL)),
            ("door", "expired"),
        ),
        (
            lambda d: asyncio.run(d.token(sign(exp=NOW + 121, ws="other"), TOOL_CALL)),
            ("door", "lives_too_long"),
        ),
        (
            lambda d: asyncio.run(_spent_then(d, sign(jti="t", ws="other"))),
            ("door", "other_workspace"),
        ),
        # The erasure request: its token before its body, its digest before its reading.
        (
            lambda d: asyncio.run(
                d.erasure(_erasure_token(ERASE_BODY, exp=NOW + 121), ERASE_BODY + b" ")
            ),
            ("door", "lives_too_long"),
        ),
        (
            lambda d: asyncio.run(d.erasure(_erasure_token(ERASE_BODY), b"not json")),
            ("door", "erasure_body_differs"),
        ),
        # The call: its shape, then its document, its server, its place, its tool, its
        # operation and its approval.
        (_call(None, {"_meta": None}), ("document", "bad_call")),
        (_call(None, {"name": "records_search"}), ("document", "no_document")),
        (
            _call(TEXT, {"name": "x", "_meta": {"daimon/audience": text_of(wire(v=1))}}),
            ("document", "document_not_signed"),
        ),
        (
            _call(UNREADABLE_OTHER, {"name": "x", "_meta": {"daimon/audience": UNREADABLE_OTHER}}),
            ("document", "other_server"),
        ),
        (
            _call(
                CARD_ON_A_READ,
                {"name": "records_search", "_meta": {"daimon/audience": CARD_ON_A_READ}},
            ),
            ("document", "wrong_operation"),
        ),
    ],
)
def test_the_first_failed_check_decides_the_refusal(
    send: Callable[[Door], object], refused: tuple[Stage, Code]
) -> None:
    """Sections 2, 4 and 8: each request breaks two checks of successive steps, and the
    refusal is the first step's. (The place, tool and operation steps are crossed in full by
    `test_an_operation_runs_only_on_its_registered_kind_of_tool_and_never_unreadable`.)"""
    assert refusal(lambda: send(door())) == refused


class _Text(str):
    """A subclass of `str`: not a plain string."""


IDENTITY = Identity("t", "daimon", NOW + 120, digest(TEXT))


@pytest.mark.parametrize(
    ("send", "refused"),
    [
        *(
            (lambda d, c=c: d.token(c, TOOL_CALL), ("door", "bad_token"))
            for c in (None, b"x", 7, ["x"], _Text("x"))
        ),
        *(
            (lambda d, m=m: d.token(sign(), m), ("door", "bad_token"))
            for m in (7, [TOOL_CALL], {"method": TOOL_CALL}, _Text(TOOL_CALL))
        ),
        *((lambda d, c=c: d.erasure(c, ERASE_BODY), ("door", "bad_token")) for c in (None, b"x")),
        *(
            (lambda d, b=b: d.erasure(_erasure_token(ERASE_BODY), b), ("door", "erasure_malformed"))
            for b in (None, ERASE_BODY.decode(), bytearray(ERASE_BODY), memoryview(ERASE_BODY))
        ),
        *(
            (lambda d, i=i, p=p: d.call(i, p), ("document", "bad_call"))
            for i, p in (
                (None, {"name": "records_search"}),
                ({"document_sha": digest(TEXT)}, {"name": "records_search"}),
                (IDENTITY, None),
                (IDENTITY, [("name", "records_search")]),
                (IDENTITY, "records_search"),
            )
        ),
    ],
)
def test_invalid_entry_values_are_refused_without_another_exception(
    send: Callable[[Door], object], refused: tuple[Stage, Code]
) -> None:
    """The input shapes a server can get wrong, each refused with its step's code before
    anything is verified or spent: a credential or method that is not a plain string, an
    erasure body that is not bytes, and a call without an identity and a params mapping."""
    kept = Kept()

    def sent() -> object:
        result = send(door(kept))
        return asyncio.run(result) if inspect.isawaitable(result) else result

    assert refusal(sent) == refused
    assert kept.asked == [], "nothing spent"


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
        meant = dataclasses.replace(meant, operation=CardWrite(meant.operation.id, op))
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
    with pytest.raises(Refused) as refused:
        run_tool(text_of(document_wire), ran=ran, arguments={})
    assert (refused.value.stage, refused.value.code) == ("document", code), "refused"
    assert ran == [], "no tool ran"


@given(st.data())
def test_a_document_changed_in_any_character_is_never_read(data: st.DataObject) -> None:
    """Oracle: only the exact string whose hash the token signed is read (section 4)."""
    text = text_of(wire())
    identity = identity_of(sign(text))
    at = data.draw(st.integers(0, len(text) - 1))
    other = data.draw(ANY_CHARACTER.filter(lambda c: c != text[at]))
    changed = {"daimon/audience": text[:at] + other + text[at + 1 :]}
    params = {"name": "records_search", "_meta": changed}
    assert refusal(lambda: door().call(identity, params)) == (
        "document",
        "document_not_signed",
    ), repr(other)


def test_the_document_is_hashed_exactly_as_sent_never_as_parsed() -> None:
    """Section 4: the same JSON with spaces is another string, so it was not signed."""
    identity = identity_of(sign(text_of(wire())))
    spaced = {"daimon/audience": json.dumps(wire(), sort_keys=True)}
    params = {"name": "records_search", "_meta": spaced}
    assert refusal(lambda: door().call(identity, params)) == ("document", "document_not_signed")


def _deep(depth: int) -> str:
    """A document whose first Space's settings are nested `depth` lists deep."""
    return text_of(wire()).replace('"folders":["a"]', '"k":' + "[" * depth + "]" * depth)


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
    except Refused as refused:
        assert refused.stage == "document", refused.code


OFF = {"outcome": "off"}
OTHER_SERVER = text_of(wire(server="another-server"))
VERSION_1 = text_of(wire(v=1))


@pytest.mark.parametrize(
    ("token", "meta", "code"),
    [
        (lambda: sign(), {"daimon/audience": text_of(wire())}, "no_document"),
        (lambda: sign(text_of(wire())), {}, "document_not_string"),
        (lambda: sign(text_of(wire())), {"daimon/audience": wire()}, "document_not_string"),
        (lambda: sign(VERSION_1), {"daimon/audience": VERSION_1}, "unknown_version"),
        (lambda: sign(OTHER_SERVER), {"daimon/audience": OTHER_SERVER}, "other_server"),
    ],
    ids=["no-hash", "no-document", "document-as-object", "version-1", "another-server"],
)
def test_a_tool_call_needs_the_signed_version_2_document_for_this_server(
    token: Callable[[], str], meta: dict[str, Any], code: Code
) -> None:
    """Section 4: a tool call without a signed document is refused, never read as anything."""
    identity = identity_of(token())
    params = {"name": "records_search", "arguments": {}, "_meta": meta}
    assert refusal(lambda: door().call(identity, params)) == ("document", code)


# --- the operation and the place at the call ---------------------------------------------------

PLACES: dict[str, dict[str, Any]] = {
    "off": {"outcome": "off"},
    "unplaced, no place": {"outcome": "unplaced", "evidence": "established"},
    "unplaced, facts missing": {"outcome": "unplaced", "evidence": "missing"},
    "unreadable, retryable": {"outcome": "unreadable", "retryable": True},
    "unreadable, final": {"outcome": "unreadable", "retryable": False},
    "placed": wire()["place"],
}
TOOLS = {"read": "records_search", "write": "records_add", "unknown": "records_drop"}


def contract_says(operation: str, tool: str, place: str) -> tuple[Stage, Code] | None:
    """Sections 3 and 4, in their words and order: an unreadable place refuses the call; a tool
    the server did not register is refused; a read runs only a registered read and a card write
    only a registered write. None: the tool runs."""
    if place.startswith("unreadable"):
        return "document", "place_unreadable"
    if tool == "unknown":
        return "document", "unknown_tool"
    if operation == "read" and tool == "write":
        return "approval", "needs_a_card"
    if operation == "card_write" and tool == "read":
        return "document", "wrong_operation"
    return None


def test_an_operation_runs_only_on_its_registered_kind_of_tool_and_never_unreadable() -> None:
    """Exhaustive: each operation, each kind of tool, each place."""
    arguments = "{}"
    for operation, tool, place in itertools.product(("read", "card_write"), TOOLS, PLACES):
        name = TOOLS[tool]
        op = {"kind": "read"}
        if operation == "card_write":
            op = {"kind": "card_write", "id": "p-1", "op": digest(f"{NAME}\n{name}\n{arguments}")}
        text = text_of(wire(operation=op, place=PLACES[place]))
        case = (operation, tool, place)
        expected = contract_says(operation, tool, place)
        if expected is None:
            call, ran = run_tool(text, name, meta={"daimon/arguments": arguments})
            assert ran == [name] and call.tool == name, case
            continue
        with pytest.raises(Refused) as refused:
            run_tool(text, name, meta={"daimon/arguments": arguments})
        assert (refused.value.stage, refused.value.code) == expected, case
        assert refused.value.retryable == (place == "unreadable, retryable"), case


# --- a card write, at the call -----------------------------------------------------------------


@given(
    approved=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
    given_arguments=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
    own_call=st.booleans(),
    server=st.sampled_from([NAME, "another-server"]),
    signed_tool=st.sampled_from(["records_add", "records_publish"]),
)
def test_a_card_write_runs_only_for_exactly_this_call_and_only_on_the_signed_arguments(
    approved: dict[str, Any],
    given_arguments: dict[str, Any],
    own_call: bool,
    server: str,
    signed_tool: str,
) -> None:
    """Oracle: section 5's digest, `op = SHA-256("<server>\\n<tool>\\n<arguments string>")`.
    Whatever the call's own `arguments` hold, the write runs exactly when `op` is for this
    server, this tool and this arguments string, and it runs on that string."""
    text = json.dumps(approved, separators=(",", ":"), ensure_ascii=False)
    op = digest(f"{server}\n{signed_tool}\n{text if own_call else text + ' '}")
    document = text_of(wire(operation={"kind": "card_write", "id": "p-1", "op": op}))
    runs = own_call and server == NAME and signed_tool == "records_add"
    meta = {"daimon/arguments": text}
    if not runs:
        assert refusal(
            lambda: run_tool(document, "records_add", arguments=given_arguments, meta=meta)
        ) == ("approval", "different_call")
        return
    call, _ = run_tool(document, "records_add", arguments=given_arguments, meta=meta)
    assert call.arguments == approved, "it runs on the signed string, always"


@pytest.mark.parametrize("text", ["[1]", "1", "\ud800"], ids=["list", "number", "surrogate"])
def test_a_signed_arguments_string_that_is_not_one_plain_object_never_runs(text: str) -> None:
    """Section 5: the approved string is one JSON object, with UTF-8 bytes to sign. (Strict
    JSON inside it: `test_each_signed_json_value_has_one_meaning`.)"""
    try:
        op = digest(f"{NAME}\nrecords_add\n{text}")
    except UnicodeEncodeError:  # a lone surrogate: no UTF-8 bytes, so nothing signed it
        op = digest(f"{NAME}\nrecords_add\n")
    document = text_of(wire(operation={"kind": "card_write", "id": "p", "op": op}))
    assert refusal(lambda: run_tool(document, "records_add", meta={"daimon/arguments": text})) == (
        "approval",
        "different_call",
    ), "section 5: the string is one JSON object, or the write does not run"


@pytest.mark.parametrize(
    "meta",
    [{}, {"daimon/arguments": None}, {"daimon/arguments": {}}],
    ids=["none", "null", "object"],
)
def test_a_card_write_without_its_arguments_string_never_runs(meta: dict[str, Any]) -> None:
    op = digest(f"{NAME}\nrecords_add\n{{}}")
    document = text_of(wire(operation={"kind": "card_write", "id": "p", "op": op}))
    assert refusal(lambda: run_tool(document, "records_add", arguments={}, meta=meta)) == (
        "approval",
        "different_call",
    ), "the call's own arguments never stand in for the signed string"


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
    identity = identity_of(sign(text_of(wire())))
    try:
        door().call(identity, params)
    except Refused as refused:
        assert refused.stage in ("document", "approval"), refused.code


@pytest.mark.parametrize(
    "params",
    [
        {"arguments": {}},
        {"name": "records_search", "arguments": [1]},
        {"name": "records_search", "arguments": {"n": float("nan")}},
        {"name": "records_search", "arguments": {1: "x"}},
        {"name": "records_search", "_meta": "x"},
        {"name": "records_search", "_meta": None},
    ],
)
def test_a_call_that_is_no_call_is_refused(params: dict[str, Any]) -> None:
    text = text_of(wire())
    identity = identity_of(sign(text))
    call = {"_meta": {"daimon/audience": text}, **params}
    assert refusal(lambda: door().call(identity, call)) == ("document", "bad_call"), (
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


ABSENT = object()
"""A member left out."""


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
    op = digest(f"{NAME}\nrecords_add\n{approved}")
    document = text_of(wire(operation={"kind": "card_write", "id": "p", "op": op}))
    params = {} if arguments is ABSENT else {"arguments": arguments}
    call, ran = run_tool(document, "records_add", meta={"daimon/arguments": approved}, **params)
    assert (call.arguments, ran) == ({"n": 1}, ["records_add"])


LIMIT = sys.get_int_max_str_digits()
"""The most digits this interpreter reads an integer with; 0 when the limit is off."""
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
SIGNED_AT: dict[str, tuple[Stage, Code]] = {
    "header": ("door", "bad_token"),
    "claims": ("door", "bad_token"),
    "document": ("document", "document_unreadable"),
    "arguments": ("approval", "different_call"),
    "erasure": ("door", "erasure_malformed"),
}
"""Each signed JSON location, and the refusal of a value read there."""


def _send_with(location: str, members: str) -> object:
    """A request whose JSON object at `location` holds `members`, signed as Daimon signs it:
    the token's header or claims, a Space's settings in the document, the approved arguments,
    or the erasure body (whose other members are ignored)."""
    match location:
        case "header":
            return identity_of(sign_raw(HEADER[:-1] + "," + members + "}", claims()))
        case "claims":
            return identity_of(sign_raw(HEADER, json.dumps(claims())[:-1] + "," + members + "}"))
        case "document":
            return run_tool(TEXT.replace('"folders":["a"]', members), arguments={})
        case "arguments":
            text = "{" + members + "}"
            op = digest(f"{NAME}\nrecords_add\n{text}")
            document = text_of(wire(operation={"kind": "card_write", "id": "p", "op": op}))
            return run_tool(document, "records_add", meta={"daimon/arguments": text})
        case _:
            body = ERASE_BODY[:-1] + b"," + members.encode() + b"}"
            return asyncio.run(door().erasure(_erasure_token(body), body))


@pytest.mark.parametrize("location", SIGNED_AT)
@pytest.mark.parametrize("members", MALFORMED.values(), ids=MALFORMED.keys())
def test_each_signed_json_value_has_one_meaning(location: str, members: str) -> None:
    """Section 3's strict JSON, one rule at every signed location: a repeated key, invalid
    syntax, NaN, either infinity, either overflow, an integer longer than the interpreter reads,
    nesting deeper than the reader goes, and an unpaired surrogate in a string or a key are each
    refused with the code of the field being read. Where the location takes another member,
    the same member written validly is read."""
    if location in ("document", "arguments", "erasure"):
        _send_with(location, '"k":1')
    assert refusal(lambda: _send_with(location, members)) == SIGNED_AT[location]


# --- the erasure request -----------------------------------------------------------------------


def _erasure_token(body: bytes, drop: tuple[str, ...] = (), **claims: Any) -> str:
    """A token for the erasure route signing `body`; `claims` replace, `drop` removes."""
    sha = b64(hashlib.sha256(body).digest())
    erasure = {"purpose": "erasure", "op": "erase", "body_sha": sha}
    return sign(drop=(*drop, *(() if "ws" in claims else ("ws",))), **{**erasure, **claims})


def _erase_body(**change: Any) -> bytes:
    """A version-1 erase request with `change` (`ABSENT` leaves a member out)."""
    request = {"v": 1, "op": "erase", "request_id": "r-1", "person": {}, **change}
    return json.dumps(
        {key: value for key, value in request.items() if value is not ABSENT}
    ).encode()


def test_an_erasure_is_read_only_when_its_token_signs_this_body_and_operation() -> None:
    body = _erase_body(
        person={
            "account_id": "acc",
            "chat_users": [{"platform": "chat", "user_id": "u"}],
            "emails": ["a@b.c"],
            "github_ids": ["9"],
        }
    )
    erasure = asyncio.run(door().erasure(_erasure_token(body), body))
    assert (erasure.op, erasure.request_id, erasure.account_id) == ("erase", "r-1", "acc"), "read"
    assert erasure.chat_users == ({"platform": "chat", "user_id": "u"},), "its chat users"
    assert (erasure.emails, erasure.github_ids) == (("a@b.c",), ("9",)), "its other ids"
    # Version 1 as it is: null or absent collections are empty, the account id is optional,
    # other members are ignored, and a request id need not be a UUID.
    lenient = _erase_body(
        person={"account_id": None, "chat_users": None, "emails": None, "note": "x"}, extra=1
    )
    read = asyncio.run(door().erasure(_erasure_token(lenient), lenient))
    assert (read.account_id, read.chat_users, read.emails, read.github_ids) == (None, (), (), ())
    preview = _erase_body(op="preview")
    assert (
        asyncio.run(door().erasure(_erasure_token(preview, op="preview"), preview)).op == "preview"
    )
    for token, sent, code in [
        (_erasure_token(body), body + b" ", "erasure_body_differs"),
        (_erasure_token(body, body_sha="not a digest"), body, "erasure_body_differs"),
        (_erasure_token(body, op="preview"), body, "erasure_malformed"),
    ]:
        assert refusal(lambda t=token, s=sent: asyncio.run(door().erasure(t, s))) == (
            "door",
            code,
        ), code


def _chat_users(*users: object) -> bytes:
    return _erase_body(person={"chat_users": list(users)})


NOT_SECTION_8 = {
    "not-utf-8": b"\xff",
    "not-json": b"{",
    "a-list": b"[]",
    "a-string": b'"erase"',
    "no-version": _erase_body(v=ABSENT),
    "version-as-text": _erase_body(v="1"),
    "version-as-float": _erase_body(v=1.0),
    "version-true": _erase_body(v=True),
    "version-2": _erase_body(v=2),
    "no-operation": _erase_body(op=ABSENT),
    "unknown-operation": _erase_body(op="delete"),
    "operation-case": _erase_body(op="Erase"),
    "no-request-id": _erase_body(request_id=ABSENT),
    "request-id-number": _erase_body(request_id=7),
    "request-id-empty": _erase_body(request_id=""),
    "request-id-blank": _erase_body(request_id=" \t"),
    "no-person": _erase_body(person=ABSENT),
    "null-person": _erase_body(person=None),
    "person-list": _erase_body(person=[]),
    "chat-users-text": _erase_body(person={"chat_users": "u"}),
    "chat-users-object": _erase_body(person={"chat_users": {}}),
    "emails-text": _erase_body(person={"emails": "a@b.c"}),
    "github-ids-number": _erase_body(person={"github_ids": 9}),
    "chat-user-text": _chat_users("u"),
    "chat-user-list": _chat_users([]),
    "chat-user-no-platform": _chat_users({"user_id": "u"}),
    "chat-user-no-user-id": _chat_users({"platform": "chat"}),
    "chat-user-platform-number": _chat_users({"platform": 7, "user_id": "u"}),
    "chat-user-id-number": _chat_users({"platform": "chat", "user_id": 7}),
    "chat-user-workspace-number": _chat_users({"platform": "chat", "user_id": "u", "workspace": 7}),
    "email-number": _erase_body(person={"emails": [7]}),
    "github-id-null": _erase_body(person={"github_ids": [None]}),
    "account-id-number": _erase_body(person={"account_id": 7}),
}
"""Erasure bodies that do not fit section 8, each signed by its own token."""


@pytest.mark.parametrize("body", NOT_SECTION_8.values(), ids=NOT_SECTION_8.keys())
def test_an_erasure_request_that_does_not_fit_section_8_is_refused(body: bytes) -> None:
    """Section 8: strict UTF-8 JSON, one object, `v` the integer 1, `op` `preview` or `erase`,
    a request id that is not blank, a `person` object, its collections lists, each chat user an
    object with a `platform` and a `user_id`, and every id a string."""
    assert refusal(lambda: asyncio.run(door().erasure(_erasure_token(body), body))) == (
        "door",
        "erasure_malformed",
    )


@given(st.one_of(st.binary(max_size=60), JSON.map(lambda v: json.dumps(v).encode())))
def test_any_signed_erasure_body_reads_or_is_refused_never_another_error(body: bytes) -> None:
    """Oracle: section 8 answers a request that does not fit with a 401 (stage `door`)."""
    try:
        erasure = asyncio.run(door().erasure(_erasure_token(body), body))
    except Refused as refused:
        assert refused.code == "erasure_malformed", refused.code
        return
    assert isinstance(erasure, Erasure) and erasure.op == "erase", "an erase, as signed"
    assert erasure.request_id.strip(), "with its request id"


# --- a JSON reader that gives up ----------------------------------------------------------------
# Python's reader gives up on deep nesting (`RecursionError`) at a depth that depends on the
# machine's stack, so these tests force it.


def _gives_up(*_: object, **__: object) -> NoReturn:
    raise RecursionError("forced")


def _reader_gives_up_on(text: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The package's strict JSON reader gives up on `text` only."""
    loads = json.loads

    def read(given: str, **options: Any) -> object:
        return _gives_up() if given == text else loads(given, **options)

    monkeypatch.setattr(_json, "json", SimpleNamespace(loads=read))


def test_a_token_header_the_reader_gives_up_on_is_refused_at_the_door(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The header is read before any signature is checked."""
    token = sign()
    _reader_gives_up_on(base64.urlsafe_b64decode(token.split(".")[0] + "==").decode(), monkeypatch)
    assert refusal(lambda: identity_of(token)) == ("door", "bad_token")


def test_a_signed_string_the_reader_gives_up_on_is_refused_at_its_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The token's claims, the document, a write's arguments string and the erasure body: each
    signed, each read after its signature or digest is checked."""
    token = sign()
    claims = base64.urlsafe_b64decode(token.split(".")[1] + "==").decode()
    _reader_gives_up_on(claims, monkeypatch)
    assert refusal(lambda: identity_of(token)) == ("door", "bad_token")
    op = digest(f"{NAME}\nrecords_add\n{{}}")
    document = text_of(wire(operation={"kind": "card_write", "id": "p", "op": op}))
    _reader_gives_up_on(document, monkeypatch)
    assert refusal(lambda: run_tool(document, "records_add")) == ("document", "document_unreadable")
    _reader_gives_up_on("{}", monkeypatch)
    meta = {"daimon/arguments": "{}"}
    assert refusal(lambda: run_tool(document, "records_add", meta=meta)) == (
        "approval",
        "different_call",
    )
    body = json.dumps({"v": 1, "op": "erase", "request_id": "r-1", "person": {}})
    _reader_gives_up_on(body, monkeypatch)
    erasure = _erasure_token(body.encode())
    assert refusal(lambda: asyncio.run(door().erasure(erasure, body.encode()))) == (
        "door",
        "erasure_malformed",
    )


def test_read_arguments_too_deep_to_walk_are_refused_at_the_document_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read's arguments are walked as JSON after the framework parsed them. (Spaces off: a
    Space's settings are walked too, when its document is read.)"""
    arguments = {"q": "x"}
    walk = _json._walk

    def walk_or_give_up(value: object) -> object:
        return _gives_up() if value is arguments else walk(value)

    monkeypatch.setattr(_json, "_walk", walk_or_give_up)
    assert refusal(lambda: run_tool(text_of(wire(place=OFF)), arguments=arguments)) == (
        "document",
        "bad_call",
    )


# --- what a server answers ---------------------------------------------------------------------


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
