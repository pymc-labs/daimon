"""The receiver's replay of the contract's recorded examples (CONTRACT section 11).

Every request a receiver can be sent is replayed through `Door` with the key, issuer, server name
and clock the file gives: the good ones are accepted and read as the example says, the bad ones
are refused at the example's stage with the code this table gives. The examples are for a made-up
server `acme-records`, whose writes are `records_add` and `records_publish` (the one it keeps for
a person)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from daimon_door import Call, Code, Door, Erasure, MemorySpentIds, Refused

from .support import FOLDER

REQUESTS = sorted(FOLDER.glob("*.json"))
WRITES = {"records_add", "records_publish"}
NEEDS_A_PERSON = {"records_publish"}
REFUSED: dict[str, Code] = {
    "replayed-token-id": "already_used",
    "wrong-key-id": "unknown_key",
    "another-server-name": "other_server",
    "document-as-object": "document_not_string",
    "tampered-document": "document_not_signed",
    "write-none": "needs_a_card",
    "gate-off-without-by": "needs_a_card",
    "write-card-other-arguments": "different_call",
    "routine-held-for-a-person": "needs_a_person",
    "operator-held-for-a-person": "needs_a_person",
}
"""Each example a receiver refuses, and the code it is refused with."""


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _door(example: dict[str, Any]) -> Door:
    def clock() -> float:
        return float(example["verify_at"])

    return Door(
        example["server_name"],
        example["public_key_pem"],
        issuer=example["issuer"],
        spent=MemorySpentIds(clock),
        writes=WRITES,
        needs_a_person=NEEDS_A_PERSON,
        clock=clock,
    )


async def _replay(example: dict[str, Any], door: Door, *, times: int) -> Call | Erasure:
    """The request sent `times` times through one door: what the server reads the last time."""
    for _ in range(times - 1):
        await _send(example, door)
    return await _send(example, door)


async def _send(example: dict[str, Any], door: Door) -> Call | Erasure:
    if example["path"] != "/mcp":
        return await door.erasure(example["token"], example["request_body"].encode())
    identity = await door.token(f"Bearer {example['token']}")
    return door.call(identity, json.loads(example["request_body"])["params"])


def test_the_folder_holds_the_23_requests_and_every_refusal_has_a_code() -> None:
    assert len(REQUESTS) == 23, "the 23 requests of CONTRACT section 11"
    refused = {
        path.stem
        for path in REQUESTS
        if (expected := _load(path)["expected"])["outcome"] != "accepted"
        or expected.get("write_refused")
    }
    assert refused == set(REFUSED), "every refused example, and only those, has a code here"


@pytest.mark.parametrize("path", REQUESTS, ids=lambda path: path.stem)
def test_every_recorded_request_ends_where_the_example_says(path: Path) -> None:
    example = _load(path)
    expected = example["expected"]
    times = 2 if expected.get("sent_twice") else 1
    if path.stem in REFUSED:
        with pytest.raises(Refused) as refused:
            asyncio.run(_replay(example, _door(example), times=times))
        assert (refused.value.stage, refused.value.code) == (
            expected["stage"],
            REFUSED[path.stem],
        ), "refused at the example's stage, with its code"
        return
    got = asyncio.run(_replay(example, _door(example), times=times))
    if isinstance(got, Erasure):
        body = json.loads(example["request_body"])
        assert (got.op, got.request_id) == (expected["op"], body["request_id"]), "the operation"
        assert got.account_id == body["person"]["account_id"], "the one id to find the person by"
        assert got.emails == tuple(body["person"]["emails"]), "and the emails"
        return
    audience = got.audience
    assert audience.place == expected["place"], "the place the example reads"
    assert [space.name for space in audience.spaces] == expected["spaces"], "its Spaces"
    assert audience.proof.kind == expected["proof"], "its proof"
    if "private" in expected:
        assert audience.private is not None, "a private search that left something out says so"
        assert {"history": audience.private.history, "elsewhere": audience.private.elsewhere} == (
            expected["private"]
        )
    params = json.loads(example["request_body"])["params"]
    if not got.writes:
        assert got.arguments == params["arguments"], "a read runs on the call's own arguments"
        return
    signed = json.loads(params["_meta"]["daimon/arguments"])
    assert got.arguments == signed, "a write runs on the signed arguments string"
    if expected.get("runs_on_string"):
        assert got.arguments != params["arguments"], "whatever params.arguments held is replaced"


@pytest.mark.parametrize(
    "path",
    [path for path in REQUESTS if path.stem not in REFUSED],
    ids=lambda path: path.stem,
)
def test_any_accepted_token_sent_a_second_time_is_refused(path: Path) -> None:
    """CONTRACT section 11: a replayed token id is any example's token, sent twice."""
    example = _load(path)
    door = _door(example)
    asyncio.run(_replay(example, door, times=1))
    with pytest.raises(Refused) as refused:
        asyncio.run(_replay(example, door, times=1))
    assert (refused.value.stage, refused.value.code) == ("door", "already_used"), "used once"


@pytest.mark.parametrize("name", ["closed-switch-off", "agent-chat", "unknown-version"])
def test_a_closed_call_opens_no_space_whatever_the_document_lists(name: str) -> None:
    example = _load(FOLDER / f"{name}.json")
    call = asyncio.run(_replay(example, _door(example), times=1))
    assert isinstance(call, Call), "a tool call"
    assert not call.audience.placed and call.audience.open_spaces == (), "that opens nothing"
