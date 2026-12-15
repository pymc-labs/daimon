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
import hashlib
import itertools
import json
import re
import sqlite3
import uuid
from collections.abc import Callable
from typing import Any, get_args, get_type_hints

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
from daimon_door import (
    Audience,
    Call,
    Code,
    Door,
    Erasure,
    Identity,
    MemorySpentIds,
    ProofKind,
    Refused,
    SpentIds,
    VerifiedAudience,
    accepts,
    key_id,
    write_result,
)
from hypothesis import given
from hypothesis import strategies as st

from .support import CONTRACT

NAME = "acme-records"
KEY = Ed25519PrivateKey.generate()
OTHER = Ed25519PrivateKey.generate()
NOW = 1_800_000_000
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
    return jwt.encode(payload, key, algorithm="EdDSA", headers=header)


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


@given(st.text(max_size=300))
def test_any_credential_is_verified_or_refused_at_the_door_never_another_error(text: str) -> None:
    """Oracle: CONTRACT section 4 step 1 answers a bad token with a refusal at the door."""
    assert refusal(lambda: identity_of(text))[0] == "door"


@pytest.mark.parametrize(
    ("token", "code"),
    [
        (lambda: sign(key=OTHER), "unknown_key"),
        (lambda: sign(headers={"kid": None}), "unknown_key"),
        (lambda: sign(iss="someone"), "bad_token"),
        (lambda: sign(aud="another-server"), "bad_token"),
        (lambda: sign(aud=[NAME]), "bad_token"),
        (lambda: sign(drop=("jti",)), "bad_token"),
        (lambda: sign(drop=("exp",)), "bad_token"),
        (lambda: sign(jti=""), "bad_token"),
        (lambda: sign(sub=7), "bad_token"),
        (lambda: sign(exp=NOW + 120.5), "bad_token"),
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
        (lambda: sign(nbf=NOW + 60), "expired"),
        (lambda: sign(exp=NOW + 400), "lives_too_long"),
        (lambda: sign(purpose="erasure"), "other_route"),
    ],
)
def test_a_token_that_breaks_one_rule_is_refused_at_the_door_with_its_code(
    token: Callable[[], str], code: Code
) -> None:
    assert refusal(lambda: identity_of(token())) == ("door", code)


def test_a_verified_token_is_a_typed_identity_with_every_claim_read_only() -> None:
    identity = identity_of(f"bearer {sign(document(), jti='call-1')}")
    assert (identity.token_id, identity.issuer, identity.sub) == ("call-1", "daimon", "chat:1")
    assert identity.expires_at == NOW + 120 and identity.claims["aud"] == NAME
    with pytest.raises(TypeError):
        identity.claims["sub"] = "chat:2"  # type: ignore[index]


def test_a_rotation_holds_both_keys_and_dropping_the_old_one_refuses_its_tokens() -> None:
    both = [KEY.public_key(), OTHER.public_key()]
    assert asyncio.run(door(keys=both).token(sign(key=OTHER))).issuer == "daimon"
    token = sign(key=OTHER)
    assert refusal(lambda: asyncio.run(door(keys=[KEY.public_key()]).token(token))) == (
        "door",
        "unknown_key",
    )


def test_the_keys_are_read_as_daimon_prints_them_pem_or_jwk() -> None:
    pem = "".join(
        key.public_key().public_bytes(Encoding.PEM, PublicFormat.SubjectPublicKeyInfo).decode()
        for key in (KEY, OTHER)
    )
    raw = KEY.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw)
    jwk = {"kty": "OKP", "crv": "Ed25519", "x": b64(raw), "kid": key_id(KEY.public_key())}
    for keys in (pem, json.dumps(jwk), json.dumps([jwk])):
        held = Door(NAME, keys, spent=MemorySpentIds(lambda: NOW), writes=(), clock=lambda: NOW)
        assert asyncio.run(held.token(sign())).claims["aud"] == NAME
    with pytest.raises(ValueError, match="not a PEM public key or a JWK"):
        Door(NAME, "not a key", spent=MemorySpentIds(), writes=())
    with pytest.raises(ValueError, match="needs_a_person must name writes"):
        Door(NAME, pem, spent=MemorySpentIds(), writes=("a",), needs_a_person=("b",))


# --- a token id is spent once, and kept as long as its token could be accepted -----------------


class SqliteSpentIds:
    """The documented production shape (`SpentIds`): one atomic insert in a shared database, on a
    connection of its own (another process would hold another). `name` is a database in memory
    that every connection opened with that name shares."""

    def __init__(self, name: str) -> None:
        uri = f"file:{name}?mode=memory&cache=shared"
        self._db = sqlite3.connect(uri, uri=True, isolation_level=None, timeout=5)
        self._db.execute(
            "CREATE TABLE IF NOT EXISTS spent_token_ids (id TEXT PRIMARY KEY, retain_until INTEGER)"
        )

    async def spend(self, token_id: str, retain_until: int) -> bool:
        row = self._db.execute(
            "INSERT INTO spent_token_ids (id, retain_until) VALUES (?, ?)"
            " ON CONFLICT (id) DO NOTHING RETURNING id",
            (token_id, retain_until),
        ).fetchone()
        return row is not None


@given(
    st.lists(st.tuples(st.integers(0, 3), st.integers(0, 1)), min_size=1, max_size=12),
    st.booleans(),
)
def test_a_token_id_is_accepted_once_across_two_doors_on_one_store(
    sends: list[tuple[int, int]], database: bool
) -> None:
    """Oracle: each distinct token is accepted exactly once, whichever of two doors (two server
    processes) sharing one store sees it first, in any order. The cheap ordering check; a race of
    real overlapping transactions belongs to a server's own database test."""
    if database:
        name = uuid.uuid4().hex
        doors = [door(SqliteSpentIds(name)), door(SqliteSpentIds(name))]
    else:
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
    assert sorted(accepted) == sorted({token for token, _ in sends})


class Kept:
    """A store that records what `Door` asks it to keep."""

    def __init__(self) -> None:
        self.asked: list[tuple[str, int]] = []

    async def spend(self, token_id: str, retain_until: int) -> bool:
        self.asked.append((token_id, retain_until))
        return True


@given(lifetime=st.integers(1, 300), at=st.integers(-5, 400))
def test_a_spent_id_is_kept_until_the_last_second_its_token_is_accepted_and_no_longer(
    lifetime: int, at: int
) -> None:
    """Oracle: `retain_until` is the last second the door accepts the token. The token is accepted
    at that second (so its id must still be held) and refused as expired one second later (so the
    row may go); a token refused as expired was presented after its `exp`."""
    token = sign(iat=NOW, exp=NOW + lifetime, jti="t")
    kept = Kept()
    try:
        asyncio.run(door(kept, now=NOW + at).token(token))
    except Refused as refused:
        assert refused.code == "expired" and at > lifetime
        return
    ((_, retain_until),) = kept.asked
    assert NOW + max(at, lifetime) <= retain_until
    assert asyncio.run(door(Kept(), now=retain_until).token(token)).token_id == "t"
    assert refusal(lambda: asyncio.run(door(Kept(), now=retain_until + 1).token(token))) == (
        "door",
        "expired",
    )


def test_the_memory_store_forgets_an_id_only_after_its_retain_until() -> None:
    clock = [float(NOW)]
    spent = MemorySpentIds(lambda: clock[0])
    assert asyncio.run(spent.spend("a", NOW + 125)) and not asyncio.run(spent.spend("a", NOW + 125))
    clock[0] = NOW + 125
    assert not asyncio.run(spent.spend("a", NOW + 125)), "held through its last second"
    clock[0] = NOW + 126
    assert asyncio.run(spent.spend("a", NOW + 125)), "expired ids do not pile up"


# --- the document ----------------------------------------------------------------------------


def _section(number: int) -> str:
    return CONTRACT.read_text(encoding="utf-8").split(f"\n## {number}.")[1].split("\n## ")[0]


SECTION_3_FIELDS = {
    name
    for cell in re.findall(r"^\| ([^|]+) \|", _section(3).split("### Versions")[0], re.M)
    for name in re.findall(r"`(\w+)`", cell)
}
"""The fields of the document, as the frozen contract's table in section 3 names them."""
REQUIRED = {"entry", "attended", "closed_threads", "open_threads"}
"""Fields a document must carry: `entry` and `attended` (section 3, "ALWAYS present"), and the
two thread lists, whose absence would read threads the document leaves out."""
ABSENT_READS_AS: dict[str, Callable[[Audience], bool]] = {
    "place": lambda a: a.place == "unknown" and not a.placed,
    "server": lambda a: a.server == "",
    "person": lambda a: a.person.sub is None and a.person.account is None,
    "spaces": lambda a: a.spaces == (),
    "chat_rooms": lambda a: a.chat_rooms == (),
    "readers": lambda a: a.readers == (),
    "unlisted_threads": lambda a: a.unlisted_threads is None,
    "room": lambda a: a.room is None,
    "thread": lambda a: a.thread is None,
    "policy_rev": lambda a: a.policy_rev is None,
    "facts_generation": lambda a: a.facts_generation is None,
    "proof": lambda a: a.proof.kind == "none",
    "reason": lambda a: a.reason == "",
    "own": lambda a: a.own is None,
    "private": lambda a: a.private is None,
}
"""Every other field, and what its absence reads as: always the reading that opens less."""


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
    "unlisted_threads": lambda v: v is None or v in ("open", "public_only"),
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
no coercion (`"1"` is not `1`, `true` is not `1`)."""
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
    "proof.kind": "none",
    "proof.by": None,
    "spaces.0.settings": None,
}
"""A nested field left out, and what it reads as; `name` and `standing` of a Space are required."""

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


@given(VALID, st.sampled_from(sorted(FITS)), st.one_of(JSON, SAMPLES), st.booleans())
def test_a_valid_document_reads_whole_and_one_field_changed_reads_only_if_it_still_fits(
    doc: dict[str, Any], path: str, value: object, remove: bool
) -> None:
    """Oracle: the table of section 3. A generated valid document reads as it says, and opens
    only its Spaces with settings, and only when it names a place. Then one field is given another
    value or removed: a value the field's type admits reads back exactly, never coerced, and any
    other is refused; a required field removed is refused, and any other reads as less."""
    read = Audience.read(doc)
    assert (read.place, read.entry, read.attended) == (doc["place"], doc["entry"], doc["attended"])
    assert [(s.name, s.standing, s.settings) for s in read.spaces] == [
        (s["name"], s["standing"], s["settings"]) for s in doc["spaces"]
    ]
    placed = doc["place"] != "unknown" and doc["entry"] != "unknown"
    opened = [s["name"] for s in doc["spaces"] if s["settings"] is not None] if placed else []
    assert [space.name for space in read.open_spaces] == opened

    changed = json.loads(json.dumps(doc))
    *parents, field = path.split(".")
    where: Any = changed
    for part in parents:
        where = where[int(part)] if part.isdigit() else where[part]
    if remove:
        where.pop(field, None)
        if field in REQUIRED or path in ("spaces.0.name", "spaces.0.standing"):
            assert refusal(lambda: Audience.read(changed)) == ("document", "document_unreadable")
        elif path in ABSENT_NESTED:
            assert _read_back(Audience.read(changed), path) == ABSENT_NESTED[path]
        else:
            assert ABSENT_READS_AS[path](Audience.read(changed)), path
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
    other = data.draw(st.characters(codec="utf-8").filter(lambda c: c != text[at]))
    changed = {"daimon/audience": text[:at] + other + text[at + 1 :]}
    assert refusal(lambda: door().audience(identity, changed)) == (
        "document",
        "document_not_signed",
    )


@given(st.one_of(st.text(max_size=40), JSON.map(lambda v: json.dumps(v))))
def test_any_signed_text_as_the_document_reads_or_is_refused_never_another_error(text: str) -> None:
    """Oracle: CONTRACT section 4 refuses a document that does not fit at the document stage."""
    identity = identity_of(sign(aud_sha=digest(text)))
    try:
        door().audience(identity, {"daimon/audience": text})
    except Refused as refused:
        assert refused.stage == "document"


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
    audience = audience_of(document(v=version))
    assert not audience.placed and audience.open_spaces == () and audience.person.sub is None


@given(
    st.dictionaries(
        st.text(max_size=8).filter(lambda k: k not in SECTION_3_FIELDS), JSON, max_size=4
    )
)
def test_under_version_1_a_field_it_does_not_know_is_ignored(extra: dict[str, Any]) -> None:
    assert audience_of(document(**extra)) == audience_of(document())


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
        {"spaces": [{"name": "alpha", "standing": "owner", "settings": None}]},
        {"spaces": [{"name": "alpha", "settings": None}]},
        {"spaces": [{"name": "a", "standing": "member", "settings": ["folder"]}]},
    ],
)
def test_every_field_of_version_1_is_typed_strictly(bad: dict[str, Any]) -> None:
    assert refusal(lambda: audience_of(document(**bad))) == ("document", "document_unreadable")


def test_every_field_of_section_3_is_required_or_reads_as_less_when_absent() -> None:
    """The contract's field list and this test's two tables cover each other exactly, and each
    field behaves as its table says."""
    assert {"v", *REQUIRED, *ABSENT_READS_AS} == SECTION_3_FIELDS
    for field in REQUIRED:
        doc = document()
        del doc[field]
        assert refusal(lambda doc=doc: Audience.read(doc)) == ("document", "document_unreadable")
    for field, reads_less in ABSENT_READS_AS.items():
        doc = document()
        doc.pop(field, None)
        assert reads_less(Audience.read(doc)), field


@pytest.mark.parametrize(
    ("claim", "code"),
    [
        ({"sub": "chat:2"}, "other_person"),
        ({"spaces": ["alpha"]}, "other_spaces"),
        ({"spaces": ["beta", "alpha"]}, "other_spaces"),
        ({"policy_rev": 8}, "other_policy_rev"),
        ({"aud_sha": digest("{}")}, "document_not_signed"),
    ],
)
def test_the_token_and_the_document_must_agree(claim: dict[str, Any], code: Code) -> None:
    doc = document()
    identity = identity_of(sign(doc, **claim))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(doc)})) == (
        "document",
        code,
    )


def test_a_document_for_another_server_or_not_one_string_is_refused() -> None:
    other = document(server="another-server")
    identity = identity_of(sign(other))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": text_of(other)})) == (
        "document",
        "other_server",
    )
    doc = document()
    identity = identity_of(sign(doc))
    assert refusal(lambda: door().audience(identity, {"daimon/audience": doc})) == (
        "document",
        "document_not_string",
    )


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
    assert audience.person.email_how == "imported" and audience.person.github_id == "9"
    assert [s.name for s in audience.open_spaces] == ["alpha"], (
        "a Space with null settings opens nothing"
    )
    assert audience.own is not None
    assert sorted(audience.own.chat_rooms) == ["chat:w:r1", "chat:w:r2", "solo"]
    assert [s.name for s in audience.own.spaces] == ["gamma"]
    assert audience.private is not None and audience.private.elsewhere == "discord_dm"
    assert (audience.unlisted_threads, audience.open_threads) == ("public_only", ("t1",))


def test_no_document_and_no_hash_is_the_agent_alone() -> None:
    audience = door().audience(identity_of(sign()), {})
    assert audience == Audience(entry="unknown", attended=False) and not audience.placed


def test_a_document_read_without_its_token_follows_the_same_types() -> None:
    assert Audience.read(document()) == audience_of(document())
    assert not Audience.read({"v": 2, "place": "space"}).placed, "an unknown version is closed"
    assert refusal(lambda: Audience.read({"v": 1, "place": "space"}))[1] == "document_unreadable"


def test_only_an_audience_read_from_its_signed_document_reaches_a_write() -> None:
    """The typed interface: a document read without its token is a plain `Audience`, and the
    write check, like the verified call, takes only the `VerifiedAudience` `Door.audience` gives."""
    assert get_type_hints(Audience.read)["return"] is Audience
    assert get_type_hints(Door.audience)["return"] is VerifiedAudience
    assert get_type_hints(Door.write)["audience"] is VerifiedAudience
    assert get_type_hints(Call)["audience"] is VerifiedAudience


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
OTHER_BY = (None, "", "someone", "admin:", "adminx", "ROUTINE", "Operator", "routine ")
"""Row 4's: a missing `by`, and any other value."""
BYS = (*APPROVERS, "routine", *OTHER_BY)
KINDS: tuple[ProofKind, ...] = get_args(ProofKind)


def section_10(kind: str, by: str | None, *, attended: bool, placed: bool, needs: bool) -> bool:
    """Whether a write runs, row by row as section 10 words it. `placed`: the document names a
    place (not `unknown`) for a known entry; `needs`: the server marks the tool as needing a
    person."""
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
    placed = place != "unknown" and entry != "unknown"
    runs = own_call and section_10(kind, by, attended=attended, placed=placed, needs=tool == HELD)
    identity = identity_of(sign(doc))
    if not runs:
        assert refusal(lambda: door().call(identity, params))[0] == "approval"
        return
    call = door().call(identity, params)
    assert call.writes and call.arguments == approved, "it runs on the signed string, always"


@given(st.dictionaries(st.sampled_from(["name", "arguments", "_meta", "other"]), JSON))
def test_any_call_params_are_checked_or_refused_never_another_error(params: dict[str, Any]) -> None:
    """Oracle: CONTRACT section 4 answers a call that does not fit with a refusal of the call."""
    identity = identity_of(sign())
    try:
        call = door().call(identity, params)
    except Refused as refused:
        assert refused.stage in ("document", "approval")
        return
    assert call.tool == params["name"] and not call.audience.placed


def test_a_read_runs_on_its_own_arguments() -> None:
    doc = document()
    meta = {"daimon/audience": text_of(doc)}
    params = {"name": "records_search", "arguments": {"q": "x"}, "_meta": meta}
    read = door().call(identity_of(sign(doc)), params)
    assert (read.tool, read.writes, read.arguments) == ("records_search", False, {"q": "x"})
    assert read.audience == audience_of(doc)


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
    assert refusal(lambda: door().call(identity, call)) == ("document", "bad_call")


@pytest.mark.parametrize(
    "text", ['{"a":1,"a":2}', '{"n":NaN}', '{"n":Infinity}', "[1]", "1", "not json", "[" * 5000]
)
def test_a_signed_arguments_string_that_is_not_one_plain_object_never_runs(text: str) -> None:
    proof = {"kind": "card", "id": "p", "op": digest(f"{NAME}\nrecords_add\n{text}")}
    doc = document(proof=proof)
    meta = {"daimon/audience": text_of(doc), "daimon/arguments": text}
    identity = identity_of(sign(doc))
    assert refusal(lambda: door().call(identity, {"name": "records_add", "_meta": meta})) == (
        "approval",
        "different_call",
    )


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
    )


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
    assert (erasure.op, erasure.request_id, erasure.account_id) == ("erase", "r-1", "acc")
    assert erasure.chat_users == ({"platform": "chat", "user_id": "u"},)
    assert (erasure.emails, erasure.github_ids) == (("a@b.c",), ("9",))
    for token, sent, code in [
        (_erasure_token(body), body + b" ", "erasure_body_differs"),
        (_erasure_token(body, op="preview"), body, "erasure_malformed"),
        (sign(), body, "other_route"),
    ]:
        assert refusal(lambda t=token, s=sent: asyncio.run(door().erasure(t, s))) == ("door", code)
    no_id = json.dumps({"v": 1, "op": "erase", "request_id": " ", "person": {}}).encode()
    assert refusal(lambda: asyncio.run(door().erasure(_erasure_token(no_id), no_id))) == (
        "door",
        "erasure_malformed",
    )


@given(st.one_of(st.binary(max_size=60), JSON.map(lambda v: json.dumps(v).encode())))
def test_any_signed_erasure_body_reads_or_is_refused_never_another_error(body: bytes) -> None:
    """Oracle: CONTRACT section 8 answers a request that does not fit with a 401 (stage `door`)."""
    try:
        erasure = asyncio.run(door().erasure(_erasure_token(body), body))
    except Refused as refused:
        assert refused.code == "erasure_malformed"
        return
    assert isinstance(erasure, Erasure) and erasure.op == "erase" and erasure.request_id.strip()


# --- what a server answers ---------------------------------------------------------------------


def test_every_refusal_has_one_stage_and_a_sentence() -> None:
    for code in get_args(Code):
        refused = Refused(code)
        assert refused.stage in ("door", "document", "approval") and refused.reason, code
    assert Refused("document_unreadable", "room must be a string").reason == "room must be a string"


def test_a_write_result_carries_only_what_its_outcome_allows() -> None:
    assert write_result("Added 7.") == {
        "content": [{"type": "text", "text": "Added 7."}],
        "isError": False,
    }
    unconfirmed = write_result("Sent.", outcome="unconfirmed")
    assert unconfirmed["isError"] is True and unconfirmed["_meta"] == {
        "daimon/outcome": "unconfirmed"
    }
    assert write_result("Added.", link="https://x.example/7")["_meta"] == {
        "daimon/link": "https://x.example/7"
    }
    assert "_meta" not in write_result("No.", outcome="failed", link="https://x.example/7")
