"""Document version 3 and the route that asks how a contained step's attempt ended."""

from __future__ import annotations

import asyncio
import base64
import functools
import hashlib
import json
import time
from collections.abc import Callable, Coroutine
from dataclasses import fields
from typing import Any

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from daimon_door import (
    Call,
    Document,
    Door,
    GateOff,
    LiveCaller,
    MemorySpentIds,
    Off,
    Person,
    Placed,
    Read,
    Refused,
    Step,
    StepDocument,
    UnattendedCaller,
    document_text,
    key_id,
    read_document,
    step_wire,
    write_result,
)

KEY = Ed25519PrivateKey.generate()
STEP = Step("w", 2, "r", "s", "a", 3, "item_1", "closed")
RUN = UnattendedCaller("run", None)
DOCUMENT = StepDocument("tools", RUN, Read(), Off(), STEP)
PLAIN = Document("tools", RUN, Read(), Off())
ASKED = json.dumps({"v": 1, "step": step_wire(STEP)}).encode()
TWICE = ASKED.replace(b'"v": 1', b'"v": 1, "v": 1')
TRUE = ASKED.replace(b'"v": 1', b'"v": true')


def _run[**P](test: Callable[P, Coroutine[Any, Any, None]]) -> Callable[P, None]:
    """These tests also run with the door package alone, where pytest runs no coroutine."""

    @functools.wraps(test)
    def call(*args: P.args, **kwargs: P.kwargs) -> None:
        asyncio.run(test(*args, **kwargs))

    return call


def _sha(value: bytes) -> str:
    return base64.urlsafe_b64encode(hashlib.sha256(value).digest()).rstrip(b"=").decode()


def _token(**claims: Any) -> str:
    now = int(time.time())
    said = {"iss": "daimon", "aud": "tools", "ws": "discord:1", "iat": now, "exp": now + 60}
    said |= {"jti": hashlib.sha256(str((claims, time.time_ns())).encode()).hexdigest()} | claims
    headers = {"typ": "JWT", "kid": key_id(KEY.public_key())}
    return "Bearer " + jwt.encode(said, KEY, algorithm="EdDSA", headers=headers)


def _door() -> Door:
    return Door(
        "tools", [KEY.public_key()], workspace="discord:1", spent=MemorySpentIds(),
        tools=(("read", "read"),), step_tools=(("mail", "read"), ("finish", "write")),
    )  # fmt: skip


def test_a_step_is_written_as_version_3_and_nothing_else_changes() -> None:
    wire = json.loads(document_text(DOCUMENT))
    assert wire.pop("step") == step_wire(STEP) and wire.pop("v") == 3
    plain = json.loads(document_text(PLAIN))
    assert plain.pop("v") == 2 and plain == wire
    for document in (DOCUMENT, PLAIN):
        found = read_document(document_text(document))
        assert found == document and type(found) is type(document)
    assert {f.name for f in fields(Document)} == {"server", "caller", "operation", "place"}


@pytest.mark.parametrize("caller", [LiveCaller(Person("5f0c1a52-6c1e-4d0c-9a3e-0f9d4b1f2a10")),
                                    UnattendedCaller("routine", None)])  # fmt: skip
def test_nobody_but_a_live_run_names_a_step(caller: Any) -> None:
    with pytest.raises(ValueError, match="only a live workflow run"):
        StepDocument("tools", caller, Read(), Off(), STEP)


@pytest.mark.parametrize(
    "change",
    [
        {"v": 2},
        {"v": 4},
        {"v": 3.0},
        {"step": None},
        {"step": step_wire(STEP) | {"note": "x"}},
        {"step": step_wire(STEP) | {"generation": True}},
        {"step": step_wire(STEP) | {"version": -1}},
        {"step": step_wire(STEP) | {"item": "a b"}},
        {"step": step_wire(STEP) | {"item": "item_1\n"}},
        {"step": step_wire(STEP) | {"profile": "lookup"}},
        {"caller": {"kind": "unattended", "entry": "routine", "person": None}},
    ],
    ids=str,
)
def test_any_other_step_is_refused(change: dict[str, Any]) -> None:
    text = json.dumps(json.loads(document_text(DOCUMENT)) | change)
    with pytest.raises(Refused):
        read_document(text)


@pytest.mark.parametrize("key", sorted(step_wire(STEP)))
def test_each_field_of_a_step_is_required(key: str) -> None:
    wire = json.loads(document_text(DOCUMENT))
    del wire["step"][key]
    with pytest.raises(Refused):
        read_document(json.dumps(wire))


SIGNED = '{"result":"kept"}'
ROOM = Placed("outside", "room-1", None, 1)


def _writes(tool: str) -> GateOff:
    return GateOff("routine", _sha(f"tools\n{tool}\n{SIGNED}".encode()))


async def _call(document: Document, tool: str) -> Call:
    door, text = _door(), document_text(document)
    identity = await door.token(_token(aud_sha=_sha(text.encode())), "tools/call")
    meta = {"daimon/audience": text, "daimon/arguments": SIGNED}
    params: Any = {"name": tool, "arguments": {}, "_meta": meta}
    return door.recheck(door.call(identity, params), tool)


async def _served(document: Document, tool: str) -> str:
    try:
        return (await _call(document, tool)).tool
    except Refused as refused:
        return refused.code


@pytest.mark.parametrize(
    ("document", "tool", "said"),
    [
        (DOCUMENT, "mail", "mail"),
        (DOCUMENT, "read", "not_for_steps"),
        (PLAIN, "mail", "needs_step"),
        (PLAIN, "read", "read"),
        (DOCUMENT, "other", "unknown_tool"),
        (PLAIN, "other", "unknown_tool"),
        (DOCUMENT, "finish", "needs_a_card"),
        (StepDocument("tools", RUN, _writes("mail"), ROOM, STEP), "mail", "wrong_operation"),
        (Document("tools", RUN, _writes("finish"), ROOM), "finish", "needs_step"),
    ],
)
@_run
async def test_a_steps_tool_and_a_step_need_each_other(
    document: Document, tool: str, said: str
) -> None:
    assert await _served(document, tool) == said


@_run
async def test_a_steps_write_runs_on_the_arguments_that_were_signed() -> None:
    call = await _call(StepDocument("tools", RUN, _writes("finish"), ROOM, STEP), "finish")
    assert (call.tool, call.arguments, call.signed_arguments) == (
        "finish", {"result": "kept"}, SIGNED,
    )  # fmt: skip


@_run
async def test_a_person_never_reaches_a_steps_tool() -> None:
    person = LiveCaller(Person("5f0c1a52-6c1e-4d0c-9a3e-0f9d4b1f2a10"))
    assert await _served(Document("tools", person, Read(), Off()), "mail") == "needs_step"


@_run
async def test_the_question_is_read_once_and_whole() -> None:
    door, token = _door(), _token(purpose="step_outcome", body_sha=_sha(ASKED))
    assert await door.step_question(token, ASKED) == STEP
    with pytest.raises(Refused) as again:
        await door.step_question(token, ASKED)
    assert again.value.code == "already_used"


@pytest.mark.parametrize(
    ("claims", "body", "code"),
    [
        ({"body_sha": _sha(ASKED)}, ASKED, "other_route"),
        ({"purpose": "erasure", "body_sha": _sha(ASKED)}, ASKED, "other_route"),
        ({"purpose": "step_outcome"}, ASKED, "bad_token"),
        ({"purpose": "step_outcome", "body_sha": _sha(ASKED), "x": 1}, ASKED, "bad_token"),
        ({"purpose": "step_outcome", "body_sha": _sha(b"{}")}, ASKED, "question_malformed"),
        ({"purpose": "step_outcome", "body_sha": _sha(b"{}")}, b"{}", "question_malformed"),
        ({"purpose": "step_outcome", "body_sha": _sha(TWICE)}, TWICE, "question_malformed"),
        ({"purpose": "step_outcome", "body_sha": _sha(TRUE)}, TRUE, "question_malformed"),
        (
            {"purpose": "step_outcome", "body_sha": _sha(ASKED), "ws": "discord:2"},
            ASKED,
            "other_workspace",
        ),
    ],
)
@_run
async def test_any_other_question_is_refused(claims: Any, body: bytes, code: str) -> None:
    with pytest.raises(Refused) as refused:
        await _door().step_question(_token(**claims), body)
    assert refused.value.code == code


class _Count(MemorySpentIds):
    spends = 0

    async def spend(self, token_id: str, retain_until: int) -> bool:
        self.spends += 1
        return await super().spend(token_id, retain_until)


@pytest.mark.parametrize(
    ("claims", "code"),
    [
        ({"body_sha": None}, "bad_token"),
        ({"body_sha": 7}, "bad_token"),
        ({"ws": 7}, "bad_token"),
        ({"ws": "discord:2"}, "other_workspace"),
        ({"ws": "discord:2", "aud": "other"}, "bad_token"),
        ({"ws": "discord:2", "iat": 1_000, "exp": 1_060}, "expired"),
        ({"ws": "discord:2", "exp": 99_999_999_999}, "lives_too_long"),
    ],
    ids=str,
)
@_run
async def test_a_malformed_questions_token_spends_nothing(claims: Any, code: str) -> None:
    spent = _Count()
    door = Door("tools", [KEY.public_key()], workspace="discord:1", spent=spent, tools=())
    token = _token(**{"purpose": "step_outcome", "body_sha": _sha(ASKED)} | claims)
    with pytest.raises(Refused) as refused:
        await door.step_question(token, ASKED)
    assert (refused.value.code, spent.spends) == (code, 0)


@_run
async def test_a_questions_token_opens_no_tool() -> None:
    token = _token(purpose="step_outcome", body_sha=_sha(ASKED))
    with pytest.raises(Refused) as refused:
        await _door().token(token, "tools/list")
    assert refused.value.code == "other_route"


def test_only_a_done_result_says_a_step_ended() -> None:
    assert write_result("x", step="failed")["_meta"] == {"daimon/step": "failed"}
    assert "_meta" not in write_result("x", outcome="failed", step="done")
    assert write_result("x", outcome="unconfirmed", step="done")["_meta"] == {
        "daimon/outcome": "unconfirmed"
    }


@pytest.mark.parametrize(
    "declared",
    [
        {"step_tools": {"r": ["closed"]}},
        {"step_tools": [("r", "read")]},
        {"step_tools": None},
        {"step_tools": (("r", 7),)},
        {"step_tools": (("r", ["closed"]),)},
        {"step_tools": (("r", "closed"),)},
        {"step_tools": (("r", "read"), ("r", "write"))},
        {"step_tools": (("send", "needs_a_person"),)},
        {"step_tools": (("edit", "file_edit"),)},
        {"step_tools": (("read", "read"),)},
        {"step_tools": (("finish", "write"),), "personal_writes": ["finish"]},
    ],
    ids=str,
)
def test_a_step_tool_is_a_read_or_a_write_of_its_own(declared: Any) -> None:
    with pytest.raises(ValueError, match="step_tools|personal_writes"):
        Door(
            "tools", [KEY.public_key()], workspace="discord:1", spent=MemorySpentIds(),
            tools=(("read", "read"),), **declared,
        )  # fmt: skip
