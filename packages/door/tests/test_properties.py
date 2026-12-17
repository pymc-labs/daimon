"""The rules a receiver must never get wrong, each against an expected result worked out from the
contract's words, never from the package: a token or a document changed in any way never
verifies; a token id is accepted once and kept exactly as long as its token could be accepted;
a document is read only when every field fits version 1, and a closed document or a Space whose
settings are null opens nothing; a write runs only on a proof the table of section 10 accepts,
for exactly this call, and only on the signed arguments; and anything received either reads or
is refused with a code, never another error."""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import itertools
import json
import re
import uuid
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, NoReturn, get_args

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from daimon_door import (
    Audience,
    Code,
    Door,
    Erasure,
    Identity,
    MemorySpentIds,
    ProofKind,
    Refused,
    SpentIds,
    Stage,
    VerifiedAudience,
    _audience,
    _door,
    accepts,
    key_id,
    write_result,
)
from hypothesis import example, given
from hypothesis import strategies as st

from .support import CONTRACT

NAME = "acme-records"
KEY = Ed25519PrivateKey.generate()
OTHER = Ed25519PrivateKey.generate()
NOW = 1_800_000_000
LEEWAY = 5
"""The seconds of leeway the door documents (section 4 step 1: "a few seconds")."""
WRITES = {"records_add", "records_publish"}
HELD = "records_publish"
"""The write this server keeps for a person (`needs_a_person`)."""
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


def b64(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def digest(text: str) -> str:
    return b64(hashlib.sha256(text.encode()).digest())


def door(spent: SpentIds | None = None, keys: list[Any] | None = None, *, now: int = NOW) -> Door:
    return Door(
        NAME,
        keys or [KEY.public_key()],
        spent=spent or MemorySpentIds(lambda: now),
        writes=WRITES,
        needs_a_person={HELD},
        clock=lambda: now,
    )


def document(**change: Any) -> dict[str, Any]:
    return {
        "v": 1,
        "server": NAME,
        "place": "space",
        "entry": "turn",
        "attended": True,
        "person": {"sub": "chat:1", "account": "00000000-0000-4000-8000-0000000000a2"},
        "spaces": [
            {"name": "alpha", "standing": "member", "settings": {"folders": ["a"]}},
            {"name": "beta", "standing": "guest", "settings": None},
        ],
        "chat_rooms": ["chat:w:room-1"],
        "readers": ["1"],
        "closed_threads": [],
        "open_threads": None,
        "unlisted_threads": "open",
        "room": "room-1",
        "thread": None,
        "policy_rev": 7,
        "facts_generation": 3,
        "proof": {"kind": "none"},
        "reason": "room",
        **change,
    }


def text_of(doc: dict[str, Any]) -> str:
    """The document as Daimon serialises it once (CONTRACT section 3, "The exact string")."""
    return json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def sign(
    doc: dict[str, Any] | None = None,
    *,
    key: Ed25519PrivateKey = KEY,
    drop: tuple[str, ...] = (),
    headers: dict[str, Any] | None = None,
    **claims: Any,
) -> str:
    """A token as Daimon signs one, for `doc` when given; `claims` replace, `drop` removes."""
    payload: dict[str, Any] = {
        "iss": "daimon",
        "aud": NAME,
        "iat": NOW,
        "exp": NOW + 120,
        "jti": uuid.uuid4().hex,
    }
    if doc is not None:
        payload |= {"aud_sha": digest(text_of(doc)), "spaces": [s["name"] for s in doc["spaces"]]}
        payload |= {"sub": doc["person"].get("sub"), "policy_rev": doc["policy_rev"]}
    payload = {k: v for k, v in (payload | claims).items() if v is not None and k not in drop}
    header = {k: v for k, v in ({"kid": key_id(key.public_key())} | (headers or {})).items() if v}
    # Signed over the claims' JSON as given, so a claim PyJWT would not make can be signed too.
    return jwt.PyJWS().encode(json.dumps(payload).encode(), key, algorithm="EdDSA", headers=header)


def identity_of(token: str, *, now: int = NOW) -> Identity:
    return asyncio.run(door(now=now).token(token))


def audience_of(doc: dict[str, Any]) -> VerifiedAudience:
    return door().audience(identity_of(sign(doc)), {"daimon/audience": text_of(doc)})


def refusal(run: Callable[[], object]) -> tuple[str, Code]:
    with pytest.raises(Refused) as refused:
        run()
    return refused.value.stage, refused.value.code


# --- the token -------------------------------------------------------------------------------


@given(st.data())
def test_a_token_changed_in_any_byte_is_never_accepted(data: st.DataObject) -> None:
    """Oracle: only the token Daimon signed verifies. Any byte of its header, claims or
    signature changed is refused at the door."""
    parts = sign(document()).split(".")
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
    | st.builds(
        lambda at, c: (lambda t: t[: at % len(t)] + c + t[at % len(t) + 1 :])(sign()),
        st.integers(0),
        ANY_CHARACTER,
    )
)
def test_any_credential_is_verified_or_refused_at_the_door_never_another_error(text: str) -> None:
    """Oracle: CONTRACT section 4 step 1 answers a bad token with a refusal at the door. The text
    is any string, a bearer header with any string, or a real token with one character replaced.
    A replaced last character of a base64url part can decode to the same bytes, so that token is
    still the one Daimon signed: it may verify, and its id is then spent as any other. Always
    tried too: `NESTED_TOKENS`."""
    try:
        identity_of(text)
    except Refused as refused:
        assert refused.stage == "door", refused.code


@pytest.mark.parametrize(
    ("token", "code"),
    [
        (lambda: sign(key=OTHER), "unknown_key"),
        (lambda: sign(headers={"kid": None}), "unknown_key"),
        (lambda: sign(iss="someone"), "bad_token"),
        # The issuer is compared whole (PyJWT 2.10.0 matched a substring, CVE-2024-53861).
        (lambda: sign(iss="dai"), "bad_token"),
        (lambda: sign(iss="mon"), "bad_token"),
        (lambda: sign(iss=""), "bad_token"),
        (lambda: sign(iss=["daimon"]), "bad_token"),
        (lambda: sign(aud="another-server"), "bad_token"),
        (lambda: sign(aud=[NAME]), "bad_token"),
        (lambda: sign(drop=("jti",)), "bad_token"),
        (lambda: sign(drop=("exp",)), "bad_token"),
        (lambda: sign(drop=("iat",)), "bad_token"),
        (lambda: sign(drop=("iss",)), "bad_token"),
        (lambda: sign(drop=("aud",)), "bad_token"),
        (lambda: sign(jti=""), "bad_token"),
        (lambda: sign(sub=7), "bad_token"),
        (lambda: sign(exp="soon"), "bad_token"),
        (lambda: sign(iat=True), "bad_token"),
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
        (lambda: sign(nbf=NOW + 60), "expired"),
        (lambda: sign(nbf=NOW + LEEWAY + 1), "expired"),
        # Times a JSON number can carry: any size of integer, and through Python's JSON reader
        # `NaN` and `Infinity` (which `1e400` also reads as).
        (lambda: sign(exp=10**400), "lives_too_long"),
        (lambda: sign(iat=10**400), "expired"),
        (lambda: sign(nbf=10**400), "expired"),
        (lambda: sign(exp=float("inf")), "bad_token"),
        (lambda: sign(exp=float("nan")), "bad_token"),
        (lambda: sign(iat=float("-inf")), "bad_token"),
        (lambda: sign(nbf=float("nan")), "bad_token"),
        (lambda: sign(exp=NOW + 400), "lives_too_long"),
        (lambda: sign(purpose="erasure"), "other_route"),
    ],
)
def test_a_token_that_breaks_one_rule_is_refused_at_the_door_with_its_code(
    token: Callable[[], str], code: Code
) -> None:
    assert refusal(lambda: identity_of(token())) == ("door", code), "refused at the door"


def test_a_verified_token_is_a_typed_identity_with_every_claim_read_only() -> None:
    identity = identity_of(f"bearer {sign(document(), jti='call-1')}")
    assert (identity.token_id, identity.issuer, identity.sub) == ("call-1", "daimon", "chat:1"), (
        "the identity carries the token's id, issuer and person"
    )
    assert identity.expires_at == NOW + 120 and identity.claims["aud"] == NAME, "and its claims"
    with pytest.raises(TypeError):
        identity.claims["sub"] = "chat:2"  # type: ignore[index]


def test_a_rotation_holds_both_keys_and_dropping_the_old_one_refuses_its_tokens() -> None:
    both = [KEY.public_key(), OTHER.public_key()]
    assert asyncio.run(door(keys=both).token(sign(key=OTHER))).issuer == "daimon", "both held"
    token = sign(key=OTHER)
    assert refusal(lambda: asyncio.run(door(keys=[KEY.public_key()]).token(token))) == (
        "door",
        "unknown_key",
    ), "the dropped key's tokens are refused"


def test_the_keys_are_read_as_daimon_prints_them_pem_or_jwk() -> None:
    pem = "".join(
        key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
        for key in (KEY, OTHER)
    )
    raw = KEY.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    jwk = {"kty": "OKP", "crv": "Ed25519", "x": b64(raw), "kid": key_id(KEY.public_key())}
    for keys in (pem, json.dumps(jwk), json.dumps([jwk])):
        held = Door(NAME, keys, spent=MemorySpentIds(lambda: NOW), writes=(), clock=lambda: NOW)
        assert asyncio.run(held.token(sign())).claims["aud"] == NAME, keys
    with pytest.raises(ValueError, match="not a PEM public key or a JWK"):
        Door(NAME, "not a key", spent=MemorySpentIds(), writes=())
    with pytest.raises(ValueError, match="needs_a_person must name writes"):
        Door(NAME, pem, spent=MemorySpentIds(), writes=("a",), needs_a_person=("b",))


@pytest.mark.parametrize(
    "lists",
    [
        {"writes": "records_add"},
        {"writes": b"records_add"},
        {"writes": ("records_add",), "needs_a_person": "records_add"},
    ],
)
def test_one_string_for_the_tools_is_a_type_error_never_a_set_of_letters(
    lists: dict[str, Any],
) -> None:
    """A string is a collection of its letters: taken as the writes, every real write would run
    as a read, with no approval checked."""
    with pytest.raises(TypeError, match="collection of tool names"):
        Door(NAME, [KEY.public_key()], spent=MemorySpentIds(), **lists)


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
            await doors[via].token(tokens[token])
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


@given(lifetime=st.integers(1, 300), at=st.integers(-2 * LEEWAY, 400))
def test_a_spent_id_is_kept_until_the_last_second_its_token_is_accepted_and_no_longer(
    lifetime: int, at: int
) -> None:
    """Oracle: section 4 step 1 with the door's leeway. A token is accepted from `LEEWAY` seconds
    before its `iat` to `LEEWAY` seconds after its `exp`, and refused as expired outside. Its id is
    kept until exactly the last second it is accepted: accepted then, refused one second later."""
    token = sign(iat=NOW, exp=NOW + lifetime, jti="t")
    kept = Kept()
    try:
        asyncio.run(door(kept, now=NOW + at).token(token))
    except Refused as refused:
        assert refused.code == "expired", refused.code
        assert not -LEEWAY <= at <= lifetime + LEEWAY, "refused only outside its time"
        return
    assert -LEEWAY <= at <= lifetime + LEEWAY, "accepted only inside its time"
    ((_, retain_until),) = kept.asked
    assert retain_until == NOW + lifetime + LEEWAY, "kept until the last second it is accepted"
    assert asyncio.run(door(Kept(), now=retain_until).token(token)).token_id == "t"
    assert refusal(lambda: asyncio.run(door(Kept(), now=retain_until + 1).token(token))) == (
        "door",
        "expired",
    ), "one second later it is expired, so the id may go"


def test_a_time_in_fractions_of_a_second_is_kept_to_the_next_whole_second() -> None:
    """RFC 7519's times may have fractions (the contract calls `exp` and `iat` standard)."""
    kept = Kept()
    asyncio.run(door(kept, now=NOW + 125).token(sign(exp=NOW + 120.5, jti="t")))
    assert kept.asked == [("t", NOW + 126)], "kept past the last accepted moment, 125.5"
    token = sign(exp=NOW + 120.5)
    assert refusal(lambda: asyncio.run(door(Kept(), now=NOW + 126).token(token))) == (
        "door",
        "expired",
    ), "and refused by then"


def test_the_memory_store_forgets_an_id_only_after_its_retain_until() -> None:
    clock = [float(NOW)]
    spent = MemorySpentIds(lambda: clock[0])
    assert asyncio.run(spent.spend("a", NOW + 125)), "the first use"
    assert not asyncio.run(spent.spend("a", NOW + 125)), "the second is refused"
    clock[0] = NOW + 125
    assert not asyncio.run(spent.spend("a", NOW + 125)), "held through its last second"
    clock[0] = NOW + 126
    assert asyncio.run(spent.spend("a", NOW + 125)), "expired ids do not pile up"


# --- the document ----------------------------------------------------------------------------


def _section(number: int) -> str:
    return CONTRACT.read_text(encoding="utf-8").split(f"\n## {number}.")[1].split("\n## ")[0]


SECTION_3_TABLE = {
    name: kind
    for names, kind in re.findall(
        r"^\| ([^|]+) \| ([^|]+) \|", _section(3).split("### Versions")[0], re.M
    )
    for name in re.findall(r"`(\w+)`", names)
}
"""Each field of the document, with its type as the frozen contract's table in section 3 says."""
SECTION_3_FIELDS = set(SECTION_3_TABLE)
OPTIONAL = {name for name, kind in SECTION_3_TABLE.items() if "(optional)" in kind}
"""The fields the table marks optional (`own`, `private`). Every other field is in every
document: section 3 reads with a strict model, and "a document that does not fit its own version
is refused as malformed"."""


def _texts(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _whole(value: object) -> bool:
    return type(value) is int


FITS: dict[str, Callable[[object], bool]] = {
    "place": lambda v: v in ("private", "space", "outside", "unknown"),
    "entry": lambda v: v in ("turn", "routine", "run", "handle", "unknown"),
    "attended": lambda v: isinstance(v, bool),
    "chat_rooms": _texts,
    "readers": _texts,
    "closed_threads": _texts,
    "open_threads": lambda v: v is None or _texts(v),
    "unlisted_threads": lambda v: v in ("open", "public_only"),
    "room": lambda v: v is None or isinstance(v, str),
    "thread": lambda v: v is None or isinstance(v, str),
    "policy_rev": lambda v: v is None or _whole(v),
    "facts_generation": lambda v: v is None or _whole(v),
    "reason": lambda v: isinstance(v, str),
    "person.sub": lambda v: v is None or isinstance(v, str),
    "person.account": lambda v: v is None or isinstance(v, str),
    "proof.kind": lambda v: v in ("card", "gate_off", "none"),
    "proof.by": lambda v: v is None or isinstance(v, str),
    "spaces.0.name": lambda v: isinstance(v, str),
    "spaces.0.standing": lambda v: v in ("member", "guest"),
    "spaces.0.settings": lambda v: v is None or isinstance(v, dict),
}
"""What each field may hold under version 1, from the table of section 3: strict JSON types,
no coercion (`"1"` is not `1`, `true` is not `1`). `unlisted_threads` is typed `string`: only its
absence has a meaning, so null does not fit."""
READ_BACK: dict[str, Callable[[Audience], object]] = {
    "person.sub": lambda a: a.person.sub,
    "person.account": lambda a: a.person.account,
    "proof.kind": lambda a: a.proof.kind,
    "proof.by": lambda a: a.proof.by,
    "spaces.0.name": lambda a: a.spaces[0].name,
    "spaces.0.standing": lambda a: a.spaces[0].standing,
    "spaces.0.settings": lambda a: a.spaces[0].settings,
}
"""Where a nested field is read back; a top-level field is the attribute of its name."""
ABSENT_NESTED = {
    "person.sub": None,
    "person.account": None,
    "proof.by": None,
    "unlisted_threads": None,
}
"""A nested field that may be left out, and what it reads as: `person` is "empty when nobody
asked", and "a missing `by` is read as `none`". A Space is `{name, standing, settings}`, and only
`kind` says what a proof is: each of those is required."""

NAMES = st.text(st.characters(categories=("L", "N")), min_size=1, max_size=6)
IDS = st.lists(NAMES, max_size=3)
VALID: st.SearchStrategy[dict[str, Any]] = st.fixed_dictionaries(
    {
        "v": st.just(1),
        "server": st.just(NAME),
        "place": st.sampled_from(["private", "space", "outside", "unknown"]),
        "entry": st.sampled_from(["turn", "routine", "run", "handle", "unknown"]),
        "attended": st.booleans(),
        "person": st.fixed_dictionaries({}, optional={"sub": NAMES, "account": NAMES}),
        "spaces": st.lists(
            st.fixed_dictionaries(
                {
                    "name": NAMES,
                    "standing": st.sampled_from(["member", "guest"]),
                    "settings": st.none() | st.dictionaries(NAMES, JSON, max_size=3),
                }
            ),
            min_size=1,
            max_size=3,
        ),
        "chat_rooms": IDS,
        "readers": IDS,
        "closed_threads": IDS,
        "open_threads": st.none() | IDS,
        "unlisted_threads": st.sampled_from(["open", "public_only"]),
        "room": st.none() | NAMES,
        "thread": st.none() | NAMES,
        "policy_rev": st.none() | st.integers(0, 99),
        "facts_generation": st.none() | st.integers(0, 99),
        "proof": st.fixed_dictionaries(
            {"kind": st.sampled_from(["card", "gate_off", "none"])}, optional={"by": NAMES}
        ),
        "reason": NAMES,
    }
)
"""Valid version 1 documents, each with at least one Space."""
SAMPLES = st.sampled_from(
    [None, True, False, 0, 1, 7, "1", "true", "space", "member", "card", "open", [], ["a"], {}]
)
"""Values that fit some field and not others."""


def _read_back(audience: Audience, path: str) -> object:
    value = READ_BACK[path](audience) if path in READ_BACK else getattr(audience, path)
    return list(value) if isinstance(value, tuple) else value


NAMES_A_PLACE = (
    'Closed means `place: "unknown"`',
    "no proof depends on it",
    "(any `entry`), in a place the document names",
)
"""What the contract says decides whether a document names a place: `place` alone."""


def names_a_place(place: str) -> bool:
    """Section 3's closed document is `place: "unknown"`; `entry` takes no part (its row: "no
    proof depends on it"; section 10's routine row: "any `entry`")."""
    return place != "unknown"


def test_a_place_is_named_by_place_alone_as_the_contract_says() -> None:
    contract = " ".join(CONTRACT.read_text().split())
    for words in NAMES_A_PLACE:
        assert words in contract, f"the contract changed: {words!r}"


@given(VALID, st.sampled_from(sorted(FITS)), st.one_of(JSON, SAMPLES), st.booleans())
def test_a_valid_document_reads_whole_and_one_field_changed_reads_only_if_it_still_fits(
    doc: dict[str, Any], path: str, value: object, remove: bool
) -> None:
    """Oracle: the table of section 3. A generated valid document reads as it says, and opens
    only its Spaces with settings, and only when it names a place. Then one field is given another
    value or removed: a value the field's type admits reads back exactly, never coerced, and any
    other is refused; a field removed is refused unless it may be left out."""
    read = Audience.read(doc)
    assert (read.place, read.entry, read.attended) == (doc["place"], doc["entry"], doc["attended"])
    assert [(s.name, s.standing, s.settings) for s in read.spaces] == [
        (s["name"], s["standing"], s["settings"]) for s in doc["spaces"]
    ], "the Spaces read as sent"
    placed = names_a_place(doc["place"])
    opened = [s["name"] for s in doc["spaces"] if s["settings"] is not None] if placed else []
    assert [space.name for space in read.open_spaces] == opened, "only a placed call opens Spaces"

    changed = json.loads(json.dumps(doc))
    *parents, field = path.split(".")
    where: Any = changed
    for part in parents:
        where = where[int(part)] if part.isdigit() else where[part]
    if remove:
        where.pop(field, None)
        if path in ABSENT_NESTED:
            assert _read_back(Audience.read(changed), path) == ABSENT_NESTED[path], path
        else:
            assert refusal(lambda: Audience.read(changed)) == ("document", "document_unreadable")
        return
    where[field] = value
    if FITS[path](value):
        assert _read_back(Audience.read(changed), path) == value, (path, value)
    else:
        assert refusal(lambda: Audience.read(changed)) == ("document", "document_unreadable")


@given(st.data())
def test_a_document_changed_in_any_character_is_never_read(data: st.DataObject) -> None:
    """Oracle: only the exact string whose hash the token signed is read (section 4, step 2)."""
    doc = document()
    identity = identity_of(sign(doc))
    text = text_of(doc)
    at = data.draw(st.integers(0, len(text) - 1))
    other = data.draw(ANY_CHARACTER.filter(lambda c: c != text[at]))
    changed = {"daimon/audience": text[:at] + other + text[at + 1 :]}
    assert refusal(lambda: door().audience(identity, changed)) == (
        "document",
        "document_not_signed",
    ), repr(other)


def test_the_document_is_hashed_exactly_as_sent_never_as_parsed() -> None:
    """Section 4 step 2: the same JSON with spaces is another string, so it was not signed."""
    doc = document()
    identity = identity_of(sign(doc))
    spaced = {"daimon/audience": json.dumps(doc, sort_keys=True)}
    assert refusal(lambda: door().audience(identity, spaced)) == ("document", "document_not_signed")


def _deep(depth: int) -> str:
    """A version 1 document whose first Space's settings are nested `depth` lists deep."""
    return text_of(document()).replace('"folders":["a"]', '"k":' + "[" * depth + "]" * depth)


@given(
    st.text(ANY_CHARACTER, max_size=40)
    | JSON.map(lambda v: json.dumps(v))
    | st.sampled_from(["[" * 1500 + "]" * 1500, _deep(1500), _deep(50)])
)
def test_any_signed_text_as_the_document_reads_or_is_refused_never_another_error(text: str) -> None:
    """Oracle: CONTRACT section 4 refuses a document that does not fit at the document stage,
    deeply nested ones included."""
    try:
        signed = digest(text)
    except UnicodeEncodeError:  # a lone surrogate: no UTF-8 bytes, so nothing signed it
        signed = digest("")
    identity = identity_of(sign(aud_sha=signed))
    try:
        door().audience(identity, {"daimon/audience": text})
    except Refused as refused:
        assert refused.stage == "document", refused.code


@pytest.mark.parametrize(
    "text",
    [
        text_of(document()).replace('"v":1', '"v":1,"v":1'),
        text_of(document()).replace('"policy_rev":7', '"policy_rev":NaN'),
        text_of(document()).replace('"policy_rev":7', '"policy_rev":Infinity'),
    ],
    ids=["repeated-key", "nan", "infinity"],
)
def test_a_signed_document_with_a_repeated_key_or_no_single_number_is_never_read(
    text: str,
) -> None:
    """Section 3: Daimon serialises with no repeated key and `allow_nan=false`, so such a text has
    two meanings and is refused even though its hash is signed."""
    identity = identity_of(sign(aud_sha=digest(text), spaces=["alpha", "beta"], policy_rev=7))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text})) == (
        "document",
        "document_unreadable",
    )


@given(
    st.one_of(
        st.integers().filter(lambda n: n != 1),
        st.text(max_size=3),
        st.none(),
        st.just(True),
        st.just(1.0),
    )
)
def test_a_version_this_server_does_not_know_reads_as_closed(version: object) -> None:
    """Section 3: an unknown `v` is closed, and the receiver does not guess where that version
    keeps its fields: one that names the server some other way is still read as closed."""
    for doc in (document(v=version), document(v=version, server={"named": NAME})):
        audience = audience_of(doc)
        assert audience == Audience(entry="unknown", attended=False), doc["server"]


@given(
    st.dictionaries(
        st.text(max_size=8).filter(lambda k: k not in SECTION_3_FIELDS), JSON, max_size=4
    )
)
def test_under_version_1_a_field_it_does_not_know_is_ignored(extra: dict[str, Any]) -> None:
    assert audience_of(document(**extra)) == audience_of(document()), "read as without it"


@pytest.mark.parametrize(
    "bad",
    [
        {"policy_rev": "7"},
        {"attended": "true"},
        {"readers": "all"},
        {"room": 5},
        {"spaces": [{"name": 7, "standing": "member"}]},
        {"person": {"sub": "chat:1", "account": 1}},
        {"proof": {"kind": "gold"}},
        {"policy_rev": True},
        {"place": None},
        {"own": {"chat_rooms": ["chat:w:room-1"]}},
        {"own": {"chat_rooms": {"chat:w:": [1]}}},
        {"private": {"elsewhere": None}},
        {"private": {"history": "all"}},
        {"unlisted_threads": None},
        {
            "own": {
                "spaces": [],
                "chat_rooms": {},
                "closed_threads": [],
                "open_threads": None,
                "unlisted_threads": None,
            }
        },
        {"spaces": [{"name": "alpha", "standing": "owner", "settings": None}]},
        {"spaces": [{"name": "alpha", "settings": None}]},
        {"spaces": [{"name": "a", "standing": "member", "settings": ["folder"]}]},
    ],
)
def test_every_field_of_version_1_is_typed_strictly(bad: dict[str, Any]) -> None:
    assert refusal(lambda: audience_of(document(**bad))) == ("document", "document_unreadable"), (
        "a field of the wrong type is refused, never coerced"
    )


ABSENCE_MEANS = {"v", "unlisted_threads"}
"""Fields the table types as present but whose absence section 3's prose gives a meaning: no `v`
is "anything but the integer 1" (closed), and "a document with no `unlisted_threads` keeps the
strict rule"."""


def test_a_document_without_a_field_section_3_does_not_mark_optional_is_refused() -> None:
    assert {"own", "private"} == OPTIONAL, "section 3 marks these two optional"
    assert set(document()) == SECTION_3_FIELDS - OPTIONAL, "this test's document has the rest"
    no_version = document()
    del no_version["v"]
    assert not Audience.read(no_version).placed, "no `v` is not the integer 1: closed"
    for field in SECTION_3_FIELDS - OPTIONAL - ABSENCE_MEANS:
        doc = document()
        del doc[field]
        assert refusal(lambda doc=doc: Audience.read(doc)) == ("document", "document_unreadable"), (
            field
        )
    for field in OPTIONAL:
        assert getattr(Audience.read(document()), field) is None, f"no {field}: none read"


OWN = {
    "spaces": [{"name": "gamma", "standing": "member", "settings": {"k": 1}}],
    "chat_rooms": {"chat:w:": ["r1"]},
    "closed_threads": [],
    "open_threads": None,
    "unlisted_threads": "open",
}


def test_a_document_without_unlisted_threads_reads_as_none_at_the_top_and_in_own() -> None:
    doc = document(own={key: value for key, value in OWN.items() if key != "unlisted_threads"})
    del doc["unlisted_threads"]
    audience = audience_of(doc)
    assert audience.unlisted_threads is None and audience.own is not None, "read, not refused"
    assert audience.own.unlisted_threads is None, (
        "None, which keeps the strict rule: an allow-list shuts every thread it does not name"
    )


OWN_CARRIES = sorted(OWN.keys() - {"unlisted_threads"})


@pytest.mark.parametrize(
    "part",
    [
        *({"own": {k: v for k, v in OWN.items() if k != gone}} for gone in OWN_CARRIES),
        {"private": {"history": "no_chat"}},
        {"private": {"elsewhere": None}},
    ],
    ids=[
        *(f"own without {gone}" for gone in OWN_CARRIES),
        "private without elsewhere",
        "private without history",
    ],
)
def test_own_and_private_without_a_field_they_carry_are_refused(part: dict[str, Any]) -> None:
    """`own` is built like the top-level fields, and `private` is `{"history": ...,
    "elsewhere": ...}`: a part without one of its fields does not fit version 1."""
    assert refusal(lambda: audience_of(document(**part))) == ("document", "document_unreadable"), (
        "refused as malformed"
    )


@pytest.mark.parametrize(
    ("claim", "code"),
    [
        ({"sub": "chat:2"}, "other_person"),
        ({"spaces": ["alpha"]}, "other_spaces"),
        ({"spaces": ["beta", "alpha"]}, "other_spaces"),
        ({"policy_rev": 8}, "other_policy_rev"),
        ({"drop": ("policy_rev",)}, "other_policy_rev"),
        ({"aud_sha": digest("{}")}, "document_not_signed"),
    ],
)
def test_the_token_and_the_document_must_agree(claim: dict[str, Any], code: Code) -> None:
    """Section 4 steps 2 and 4; a claim that is absent reads as null."""
    doc = document()
    identity = identity_of(sign(doc, **claim))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(doc)})) == (
        "document",
        code,
    ), claim


def test_a_token_that_names_a_person_needs_a_document_that_names_them() -> None:
    """Section 4 step 4: the token's `sub`, when it has one, is `document.person.sub`."""
    doc = document(person={})
    identity = identity_of(sign(doc, sub="chat:1"))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(doc)})) == (
        "document",
        "other_person",
    ), "a person named in the token, nobody in the document"


@pytest.mark.parametrize(
    ("change", "claims"),
    [
        ({"server": 7}, {}),
        ({"person": {"sub": 7}}, {"sub": "chat:1"}),
        ({"spaces": [{"name": 7, "standing": "member", "settings": None}]}, {"spaces": ["alpha"]}),
        ({"policy_rev": "7"}, {"policy_rev": 7}),
    ],
)
def test_a_version_1_document_is_read_whole_before_it_is_compared_with_the_token(
    change: dict[str, Any], claims: dict[str, Any]
) -> None:
    """Section 3: a document that does not fit its own version is refused as malformed, even
    where a field of the wrong type also differs from what the token names."""
    doc = document(**change)
    identity = identity_of(sign(doc, **claims))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(doc)})) == (
        "document",
        "document_unreadable",
    ), change


def test_a_document_for_another_server_or_not_one_string_is_refused() -> None:
    other = document(server="another-server")
    identity = identity_of(sign(other))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(other)})) == (
        "document",
        "other_server",
    ), "section 4 step 3"
    doc = document()
    identity = identity_of(sign(doc))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": doc})) == (
        "document",
        "document_not_string",
    ), "the document travels as one string"


def test_the_audience_reads_every_field_and_rebuilds_own_rooms() -> None:
    doc = document(
        person={
            "sub": "chat:1",
            "account": "acc",
            "email": "a@b.c",
            "email_how": "imported",
            "github_id": "9",
        },
        own={
            "spaces": [{"name": "gamma", "standing": "member", "settings": {"k": 1}}],
            "chat_rooms": {"chat:w:": ["r1", "r2"], "": ["solo"]},
            "unlisted_threads": "open",
            "closed_threads": [],
            "open_threads": None,
        },
        private={"history": "no_chat", "elsewhere": "discord_dm"},
        unlisted_threads="public_only",
        open_threads=["t1"],
    )
    audience = audience_of(doc)
    assert audience.person.email_how == "imported" and audience.person.github_id == "9", "person"
    assert [s.name for s in audience.open_spaces] == ["alpha"], (
        "a Space with null settings opens nothing"
    )
    assert audience.own is not None, "own read"
    assert sorted(audience.own.chat_rooms) == ["chat:w:r1", "chat:w:r2", "solo"], "rooms rebuilt"
    assert [s.name for s in audience.own.spaces] == ["gamma"], "own Spaces"
    assert audience.private is not None and audience.private.elsewhere == "discord_dm", "private"
    assert (audience.unlisted_threads, audience.open_threads) == ("public_only", ("t1",)), (
        "the thread lists"
    )


def test_a_token_without_a_hash_is_the_agent_alone_whatever_the_call_sends() -> None:
    """Section 4: a call with no `aud_sha` gets nothing that depends on a place."""
    closed = Audience(entry="unknown", attended=False)
    identity = identity_of(sign())
    assert door().audience(identity, {}) == closed, "no document"
    assert door().audience(identity, {"daimon/audience": text_of(document())}) == closed, (
        "a document no token signed is not read"
    )


def test_a_hash_without_its_document_is_refused_never_read_as_closed() -> None:
    """Section 4 step 2: with `aud_sha` in the token, the call must carry the string it signed."""
    identity = identity_of(sign(document()))
    assert refusal(lambda: door().audience(identity, {})) == ("document", "document_not_string")


def test_a_document_read_without_its_token_follows_the_same_types() -> None:
    assert Audience.read(document()) == audience_of(document()), "the same reading"
    assert not Audience.read({"v": 2, "place": "space"}).placed, "an unknown version is closed"
    assert refusal(lambda: Audience.read({"v": 1, "place": "space"}))[1] == "document_unreadable", (
        "version 1 must fit"
    )


# --- the proof table is the contract's -------------------------------------------------------

SECTION_10 = [
    ("card", "", "run, on a tool of any kind"),
    (
        "gate_off",
        "`operator`, `rule`, `admin`, `admin:<id>`",
        "run only for a tool the server does not mark as needing a person",
    ),
    (
        "gate_off",
        "`routine`",
        "run only when `attended` is false (any `entry`), in a place the "
        "document names, and a tool the server does not mark as needing a person",
    ),
    ("gate_off", "missing or any other", "refused (read as `none`)"),
    ("none", "", "refused"),
]
"""The rows of the frozen contract's section 10, which `section_10` below says in code."""
APPROVERS = ("operator", "rule", "admin", "admin:u-7")
"""Row 2's `by` values; `admin:<id>` is any non-empty id."""
OTHER_BY = (None, "", "someone", "admin:", "adminx", "ROUTINE", "Operator", "routine ", " rule")
"""Row 4's: a missing `by`, and any other value."""
BYS = (*APPROVERS, "routine", *OTHER_BY)
KINDS: tuple[ProofKind, ...] = get_args(ProofKind)


def section_10(kind: str, by: str | None, *, attended: bool, placed: bool, needs: bool) -> bool:
    """Whether a write runs, row by row as section 10 words it. `placed`: the document names a
    place (`names_a_place`); `needs`: the server marks the tool as needing a person."""
    if kind == "card":
        return True
    if kind == "gate_off" and by in APPROVERS:
        return not needs
    if kind == "gate_off" and by == "routine":
        return not attended and placed and not needs
    return False


def test_this_reading_is_of_the_frozen_contracts_section_10() -> None:
    rows = re.findall(
        r"^\| `(card|gate_off|none)` \|\s*(.*?)\s*\|\s*(.*?)\s*\|$", _section(10), re.M
    )
    assert rows == SECTION_10, "section 10 changed: change `section_10` with it"


def test_the_proof_table_is_the_contracts_section_10_for_every_combination() -> None:
    """Exhaustive: every kind, every kind of `by`, attended or not, placed or not, a tool that
    needs a person or not."""
    for kind, by, attended, placed, needs in itertools.product(
        KINDS, BYS, (True, False), (True, False), (True, False)
    ):
        want = section_10(kind, by, attended=attended, placed=placed, needs=needs)
        case = (kind, by, attended, placed, needs)
        assert accepts(kind, by, attended=attended, placed=placed, needs_a_person=needs) == want, (
            case
        )
        refused = Refused.of_proof(kind, by, attended=attended, placed=placed, needs_a_person=needs)
        assert (refused is None) == want, case
        assert refused is None or refused.stage == "approval", case
    assert not accepts("gold", "operator", attended=False, placed=True, needs_a_person=False), (  # type: ignore[arg-type]
        "a kind the table does not name is refused, by its last row"
    )


def test_the_write_decision_at_the_call_is_the_contracts_section_10_for_every_combination() -> None:
    """The same table, exhaustively, through `Door.call` on a signed document: every kind, every
    kind of `by`, attended or not, placed or not, a known `entry` or `unknown`, a tool that needs
    a person or not."""
    text = '{"n":1}'
    for kind, by, attended, place, entry, tool in itertools.product(
        KINDS, BYS, (True, False), ("space", "unknown"), ("routine", "unknown"), sorted(WRITES)
    ):
        needs, placed = tool == HELD, names_a_place(place)
        op = digest(f"{NAME}\n{tool}\n{text}")
        proof = {"kind": kind, "id": "p-1", "op": op, **({} if by is None else {"by": by})}
        doc = document(proof=proof, attended=attended, place=place, entry=entry)
        params = {
            "name": tool,
            "_meta": {"daimon/audience": text_of(doc), "daimon/arguments": text},
        }
        case = (kind, by, attended, place, entry, needs)
        if section_10(kind, by, attended=attended, placed=placed, needs=needs):
            assert door().call(identity_of(sign(doc)), params).arguments == {"n": 1}, case
        else:
            identity = identity_of(sign(doc))
            call = functools.partial(door().call, identity, params)
            assert refusal(call)[0] == "approval", case


# --- a write, at the call ----------------------------------------------------------------------


@given(
    kind=st.sampled_from(KINDS),
    by=st.sampled_from(BYS),
    attended=st.booleans(),
    place=st.sampled_from(["private", "space", "outside", "unknown"]),
    entry=st.sampled_from(["turn", "routine", "run", "handle", "unknown"]),
    tool=st.sampled_from(sorted(WRITES)),
    own_call=st.booleans(),
    approved=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
    given_arguments=st.dictionaries(st.text(max_size=6), JSON, max_size=4),
)
def test_a_write_runs_only_on_a_proof_section_10_accepts_and_only_on_the_signed_arguments(
    kind: ProofKind,
    by: str | None,
    attended: bool,
    place: str,
    entry: str,
    tool: str,
    own_call: bool,
    approved: dict[str, Any],
    given_arguments: dict[str, Any],
) -> None:
    """Oracle: `section_10` above, and the digest of section 5. Through `Door.call`, whatever the
    call's own `arguments` hold, a write runs exactly when the table accepts its proof and the
    proof's `op` is for this server, this tool and this arguments string, and it runs on that
    string; otherwise it is refused at the approval stage."""
    text = json.dumps(approved, separators=(",", ":"), ensure_ascii=False)
    op = digest(f"{NAME}\n{tool}\n{text if own_call else text + ' '}")
    proof = {"kind": kind, "id": "p-1", "op": op, **({} if by is None else {"by": by})}
    doc = document(proof=proof, attended=attended, place=place, entry=entry)
    meta = {"daimon/audience": text_of(doc), "daimon/arguments": text}
    params = {"name": tool, "arguments": given_arguments, "_meta": meta}
    placed = names_a_place(place)
    runs = own_call and section_10(kind, by, attended=attended, placed=placed, needs=tool == HELD)
    identity = identity_of(sign(doc))
    if not runs:
        assert refusal(lambda: door().call(identity, params))[0] == "approval", "refused"
        return
    call = door().call(identity, params)
    assert call.writes and call.arguments == approved, "it runs on the signed string, always"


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
    """Oracle: CONTRACT section 4 answers a call that does not fit with a refusal of the call,
    deeply nested arguments included."""
    identity = identity_of(sign())
    try:
        call = door().call(identity, params)
    except Refused as refused:
        assert refused.stage in ("document", "approval"), refused.code
        return
    assert call.tool == params["name"] and not call.audience.placed, "a closed call"


def test_a_read_runs_on_its_own_arguments() -> None:
    doc = document()
    meta = {"daimon/audience": text_of(doc)}
    params = {"name": "records_search", "arguments": {"q": "x"}, "_meta": meta}
    read = door().call(identity_of(sign(doc)), params)
    assert (read.tool, read.writes, read.arguments) == ("records_search", False, {"q": "x"}), (
        "section 5: a read runs on params.arguments"
    )
    assert read.audience == audience_of(doc), "with the signed audience"


@pytest.mark.parametrize(
    "params",
    [
        {"arguments": {}},
        {"name": "records_search", "arguments": [1]},
        {"name": "records_search", "_meta": "x"},
    ],
)
def test_a_call_that_is_no_call_is_refused(params: dict[str, Any]) -> None:
    doc = document()
    identity = identity_of(sign(doc))
    call = {"_meta": {"daimon/audience": text_of(doc)}, **params}
    assert refusal(lambda: door().call(identity, call)) == ("document", "bad_call"), (
        "MCP's tools/call is a tool name and an arguments object"
    )


@pytest.mark.parametrize(
    "text",
    ['{"a":1,"a":2}', '{"n":NaN}', '{"n":Infinity}', "[1]", "1", "not json", "[" * 5000, "\ud800"],
    ids=["repeated-key", "nan", "infinity", "list", "number", "not-json", "unclosed", "surrogate"],
)
def test_a_signed_arguments_string_that_is_not_one_plain_object_never_runs(text: str) -> None:
    try:
        op = digest(f"{NAME}\nrecords_add\n{text}")
    except UnicodeEncodeError:  # a lone surrogate: no UTF-8 bytes, so nothing signed it
        op = digest(f"{NAME}\nrecords_add\n")
    proof = {"kind": "card", "id": "p", "op": op}
    doc = document(proof=proof)
    meta = {"daimon/audience": text_of(doc), "daimon/arguments": text}
    identity = identity_of(sign(doc))
    assert refusal(lambda: door().call(identity, {"name": "records_add", "_meta": meta})) == (
        "approval",
        "different_call",
    ), "section 5: the string is one JSON object, or the write does not run"


@pytest.mark.parametrize(
    ("proof", "attended", "tool", "code"),
    [
        ({"kind": "none"}, False, HELD, "needs_a_card"),
        ({"kind": "gate_off", "by": "operator"}, False, HELD, "needs_a_person"),
        ({"kind": "gate_off", "by": "routine"}, True, HELD, "needs_a_person"),
        ({"kind": "gate_off", "by": "rule"}, True, HELD, "needs_a_card"),
        ({"kind": "gate_off", "by": "someone"}, False, "records_add", "needs_a_card"),
    ],
)
def test_the_refusal_says_a_person_is_needed_only_to_a_run_that_tried_to_write_alone(
    proof: dict[str, Any], attended: bool, tool: str, code: Code
) -> None:
    doc = document(proof={"id": "p", "op": "x", **proof}, attended=attended)
    meta = {"daimon/audience": text_of(doc), "daimon/arguments": "{}"}
    identity = identity_of(sign(doc))
    assert refusal(lambda: door().call(identity, {"name": tool, "_meta": meta})) == (
        "approval",
        code,
    ), proof


# --- the erasure request -----------------------------------------------------------------------


def _erasure_token(body: bytes, **claims: Any) -> str:
    sha = b64(hashlib.sha256(body).digest())
    return sign(**{"purpose": "erasure", "op": "erase", "body_sha": sha, **claims})


def test_an_erasure_is_read_only_when_its_token_signs_this_body_and_operation() -> None:
    body = json.dumps(
        {
            "v": 1,
            "op": "erase",
            "request_id": "r-1",
            "person": {
                "account_id": "acc",
                "chat_users": [{"platform": "chat", "user_id": "u"}],
                "emails": ["a@b.c"],
                "github_ids": ["9"],
            },
        }
    ).encode()
    erasure = asyncio.run(door().erasure(_erasure_token(body), body))
    assert (erasure.op, erasure.request_id, erasure.account_id) == ("erase", "r-1", "acc"), "read"
    assert erasure.chat_users == ({"platform": "chat", "user_id": "u"},), "its chat users"
    assert (erasure.emails, erasure.github_ids) == (("a@b.c",), ("9",)), "its other ids"
    for token, sent, code in [
        (_erasure_token(body), body + b" ", "erasure_body_differs"),
        (_erasure_token(body, op="preview"), body, "erasure_malformed"),
        (sign(), body, "other_route"),
    ]:
        assert refusal(lambda t=token, s=sent: asyncio.run(door().erasure(t, s))) == (
            "door",
            code,
        ), code


@pytest.mark.parametrize(
    "person",
    [
        {"chat_users": [{"user_id": "u"}]},
        {"chat_users": [{"platform": "chat"}]},
        {"chat_users": [{"platform": "chat", "user_id": 7}]},
        {"emails": [7]},
        {"emails": "a@b.c"},
        {"github_ids": [None]},
        {"account_id": 7},
    ],
)
def test_an_erasure_request_that_does_not_fit_section_8_is_refused(person: dict[str, Any]) -> None:
    """Section 8: each chat user is a `platform` and a `user_id`, and every id is a string."""
    body = json.dumps({"v": 1, "op": "erase", "request_id": "r-1", "person": person}).encode()
    assert refusal(lambda: asyncio.run(door().erasure(_erasure_token(body), body))) == (
        "door",
        "erasure_malformed",
    ), person


def test_an_erasure_request_without_its_id_is_refused() -> None:
    no_id = json.dumps({"v": 1, "op": "erase", "request_id": " ", "person": {}}).encode()
    assert refusal(lambda: asyncio.run(door().erasure(_erasure_token(no_id), no_id))) == (
        "door",
        "erasure_malformed",
    ), "a retry is answered by its request id, so there must be one"


@given(st.one_of(st.binary(max_size=60), JSON.map(lambda v: json.dumps(v).encode())))
def test_any_signed_erasure_body_reads_or_is_refused_never_another_error(body: bytes) -> None:
    """Oracle: CONTRACT section 8 answers a request that does not fit with a 401 (stage `door`)."""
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


@pytest.mark.parametrize("read", ["get_unverified_header", "decode"], ids=["header", "payload"])
def test_a_token_the_reader_gives_up_on_is_refused_at_the_door(
    read: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The header is read before any signature is checked, the payload after."""
    monkeypatch.setattr(jwt, read, _gives_up)
    assert refusal(lambda: identity_of(sign())) == ("door", "bad_token")


def _reader_gives_up_on(text: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """The package's strict JSON reader gives up on `text` only."""
    loads = json.loads

    def read(given: str, **options: Any) -> object:
        return _gives_up() if given == text else loads(given, **options)

    monkeypatch.setattr(_door, "json", SimpleNamespace(loads=read))


def test_a_signed_string_the_reader_gives_up_on_is_refused_at_its_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The document, a write's arguments string and the erasure body: each signed, each read
    after its digest is checked."""
    doc = document(proof={"kind": "card", "id": "p", "op": digest(f"{NAME}\nrecords_add\n{{}}")})
    meta = {"daimon/audience": text_of(doc), "daimon/arguments": "{}"}
    _reader_gives_up_on(text_of(doc), monkeypatch)
    assert refusal(lambda: door().audience(identity_of(sign(doc)), meta)) == (
        "document",
        "document_unreadable",
    )
    _reader_gives_up_on("{}", monkeypatch)
    write = {"name": "records_add", "_meta": meta}
    assert refusal(lambda: door().call(identity_of(sign(doc)), write)) == (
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


def test_a_value_too_deep_to_walk_is_refused_at_the_document_step(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A read's arguments and a Space's settings are walked as JSON after they are read."""
    monkeypatch.setattr(_audience, "_json_value", _gives_up)
    read = {"name": "records_search", "arguments": {"q": "x"}}
    assert refusal(lambda: door().call(identity_of(sign()), read)) == ("document", "bad_call")
    assert refusal(lambda: audience_of(document())) == ("document", "document_unreadable")


# --- what a server answers ---------------------------------------------------------------------


STAGES: dict[Code, Stage] = {
    # Section 4 step 1 (the token) and section 8 (the erasure request): HTTP 401.
    "unknown_key": "door",
    "bad_token": "door",
    "expired": "door",
    "lives_too_long": "door",
    "other_route": "door",
    "already_used": "door",
    "erasure_body_differs": "door",
    "erasure_malformed": "door",
    # Section 4 steps 2 to 4 (the call and its document): an error result.
    "bad_call": "document",
    "document_not_string": "document",
    "document_not_signed": "document",
    "document_unreadable": "document",
    "unknown_version": "document",
    "other_server": "document",
    "other_person": "document",
    "other_spaces": "document",
    "other_policy_rev": "document",
    # Section 4 step 5 and section 10 (a write's proof): an error result that says nothing changed.
    "needs_a_card": "approval",
    "needs_a_person": "approval",
    "different_call": "approval",
}
"""Where each refusal happens, and so how a server answers it, from the steps of section 4."""


def test_every_refusal_is_answered_at_its_step_of_section_4() -> None:
    assert set(STAGES) == set(get_args(Code)), "every code is placed in the table, and no other"
    for code, stage in STAGES.items():
        refused = Refused(code)
        assert (refused.stage, bool(refused.reason)) == (stage, True), code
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
