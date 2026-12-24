from __future__ import annotations

import json
from uuid import UUID, uuid4

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon.core.erasure_wire import Op, check_erasure_answer, erasure_body, erasure_request_id
from daimon_door import Door, MemorySpentIds, digest, key_id

_ACCOUNT_ID = UUID(int=1)
_SERVER = "records"
_ISSUER = "example-issuer"
_WORKSPACE = "chat:workspace-1"
_ORIGIN = "https://records.example:443"
_IDENTITY = {
    "account_id": _ACCOUNT_ID,
    "workspace": _WORKSPACE,
    "server": _SERVER,
    "issuer": _ISSUER,
    "origin": _ORIGIN,
}
_PREVIEW_ANSWER = b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}'


@pytest.mark.parametrize("op", ["preview", "erase"])
def test_request_id_matches_the_fixed_identity_vector(op: Op) -> None:
    identity = {**_IDENTITY, "workspace": "discord:1", "issuer": "daimon"}
    parsed = json.loads(erasure_body(op, **identity))

    assert parsed["request_id"] == "3732b570-4f02-562a-86b0-cf1b31cef65b", (
        "the fixed identity keeps its wire ID in either operation"
    )


def test_rebuilding_a_lost_erase_reuses_the_request_id_and_bytes() -> None:
    first = erasure_body("erase", **_IDENTITY)
    rebuilt = erasure_body(
        "erase",
        account_id=UUID("00000000-0000-0000-0000-000000000001"),
        workspace="chat:workspace-1",
        server="records",
        issuer="example-issuer",
        origin="https://records.example:443",
    )

    assert first == rebuilt, "a retry sends identical bytes, including the request ID"


@pytest.mark.parametrize(
    ("component", "replacement"),
    [
        ("account_id", UUID(int=2)),
        ("workspace", "chat:workspace-2"),
        ("server", "other-records"),
        ("issuer", "other-issuer"),
        ("origin", "https://other.example:443"),
    ],
)
def test_each_receiver_identity_component_changes_the_request_id(
    component: str, replacement: str | UUID
) -> None:
    changed = {**_IDENTITY, component: replacement}

    assert erasure_request_id(**_IDENTITY) != erasure_request_id(**changed), (
        f"changing {component} gives the request a different ID"
    )


def test_preview_and_erase_share_the_request_id() -> None:
    preview = json.loads(erasure_body("preview", **_IDENTITY))
    erase = json.loads(erasure_body("erase", **_IDENTITY))

    assert preview["request_id"] == erase["request_id"], "the operation is not part of the ID"


@pytest.mark.parametrize("op", ["preview", "erase"])
def test_erasure_body_is_account_only(op: Op) -> None:
    body = json.loads(erasure_body(op, **_IDENTITY))

    assert set(body) == {"v", "op", "request_id", "person"}, "no extra request fields are sent"
    assert body["person"] == {
        "account_id": "00000000-0000-0000-0000-000000000001",
        "chat_users": [],
        "emails": [],
        "github_ids": [],
    }, "the account ID is the only personal identifier"


@pytest.mark.parametrize(
    ("component", "invalid"),
    [
        pytest.param("account_id", "not-a-uuid", id="account-is-not-a-uuid"),
        pytest.param("workspace", 1, id="routing-is-not-text"),
        pytest.param("server", "", id="empty-routing"),
        pytest.param("issuer", " \t", id="blank-routing"),
        pytest.param("origin", f" {_ORIGIN} ", id="untrimmed-routing"),
    ],
)
def test_invalid_erasure_identity_is_refused(component: str, invalid: str | int) -> None:
    with pytest.raises(ValueError, match=r"^Invalid erasure identity\.$"):
        erasure_request_id(**{**_IDENTITY, component: invalid})


@pytest.mark.parametrize("op", ["preview", "erase"])
async def test_account_only_request_is_accepted_by_the_real_door(op: Op) -> None:
    key = Ed25519PrivateKey.generate()
    now = 1_800_000_000

    def clock() -> float:
        return float(now)

    door = Door(
        _SERVER,
        [key.public_key()],
        workspace=_WORKSPACE,
        issuer=_ISSUER,
        spent=MemorySpentIds(clock),
        tools=(("search", "read"),),
        clock=clock,
    )
    body = erasure_body(op, **_IDENTITY)
    token = jwt.encode(
        {
            "iss": _ISSUER,
            "aud": _SERVER,
            "iat": now,
            "exp": now + 120,
            "jti": uuid4().hex,
            "purpose": "erasure",
            "op": op,
            "body_sha": digest(body.decode("utf-8")),
        },
        key,
        algorithm="EdDSA",
        headers={"kid": key_id(key.public_key()), "typ": "JWT"},
    )

    erasure = await door.erasure(f"Bearer {token}", body)

    assert erasure.op == op, "the receiver reads the one signed operation"
    assert erasure.request_id == json.loads(body)["request_id"], "the receiver keeps the wire ID"
    assert erasure.account_id == str(_ACCOUNT_ID), "the receiver reads the account ID as text"
    assert erasure.chat_users == (), "the receiver sees no chat users"
    assert erasure.emails == (), "the receiver sees no email addresses"
    assert erasure.github_ids == (), "the receiver sees no linked code-hosting IDs"


@pytest.mark.parametrize(
    "body",
    [
        pytest.param(b"\xff", id="malformed-utf8"),
        pytest.param(b'{"v":1,"v":1,"op":"erase","erased":true,"counts":{}}', id="repeated-key"),
        pytest.param(b'{"v":true,"op":"erase","erased":true,"counts":{}}', id="boolean-version"),
        pytest.param(b'{"v":2,"op":"erase","erased":true,"counts":{}}', id="unsupported-version"),
        pytest.param(b'{"v":1,"op":"remove","erased":true,"counts":{}}', id="wrong-operation"),
        pytest.param(b'{"v":1,"op":"erase","erased":true}', id="missing-field"),
        pytest.param(b'{"v":1,"op":"erase","erased":true,"counts":{},"extra":0}', id="extra-field"),
        pytest.param(b'{"v":1,"op":"erase","erased":true,"counts":{}} {}', id="trailing-content"),
        pytest.param(b"[]", id="answer-is-not-an-object"),
        pytest.param(b'{"v":1,"op":"erase","erased":1,"counts":{}}', id="integer-erased"),
        pytest.param(b'{"v":1,"op":"erase","erased":false,"counts":{}}', id="false-erased"),
        pytest.param(
            b'{"v":1,"op":"erase","erased":true,"counts":[]}', id="counts-is-not-an-object"
        ),
        pytest.param(
            b'{"v":1,"op":"erase","erased":true,"counts":{"records":-1}}', id="negative-count"
        ),
        pytest.param(
            b'{"v":1,"op":"erase","erased":true,"counts":{"records":0.5}}', id="fractional-count"
        ),
        pytest.param(
            b'{"v":1,"op":"erase","erased":true,"counts":{"records":true}}', id="boolean-count"
        ),
        pytest.param(
            json.dumps(
                {
                    "v": 1,
                    "op": "erase",
                    "erased": True,
                    "counts": {f"kind-{i}": 0 for i in range(65)},
                }
            ).encode("utf-8"),
            id="65-count-kinds",
        ),
    ],
)
def test_invalid_erasure_answers_are_refused(body: bytes) -> None:
    with pytest.raises(ValueError):
        check_erasure_answer(body, op="erase")


def test_preview_cannot_confirm_an_erase() -> None:
    with pytest.raises(ValueError):
        check_erasure_answer(_PREVIEW_ANSWER, op="erase")


@pytest.mark.parametrize(
    "counts",
    [
        pytest.param({}, id="empty-counts"),
        pytest.param({"records": 0}, id="zero-count"),
        pytest.param({f"kind-{i}": 0 for i in range(64)}, id="64-count-kinds"),
    ],
)
def test_zero_counts_confirm_an_erase(counts: dict[str, int]) -> None:
    body = json.dumps({"v": 1, "op": "erase", "erased": True, "counts": counts}).encode("utf-8")

    assert check_erasure_answer(body, op="erase") is None, "a valid erase may remove zero records"


def test_different_preview_and_final_counts_are_allowed() -> None:
    final_answer = b'{"v":1,"op":"erase","erased":true,"counts":{"records":2}}'

    assert check_erasure_answer(_PREVIEW_ANSWER, op="preview") is None, "the preview is valid"
    assert check_erasure_answer(final_answer, op="erase") is None, "the later erase is valid"
