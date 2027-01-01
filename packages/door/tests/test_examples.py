"""The receiver's replay of the contract's examples (CONTRACT section 9).

Every request in the examples folder is sent through `Door` with the key, issuer, server name,
workspace, tools and clock its file gives, to a server that runs a tool only on a verified call.
Each ends exactly as its hand-written `expected` says: a call that runs runs once, on the
`arguments` given, and the whole verified document, every field of every record, is the
`reading` given; a refused one is refused at its stage with its code, and runs nothing. The
erasure examples are replayed through `Door.erasure`."""

from __future__ import annotations

import asyncio
import dataclasses
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any, cast, get_args

import pytest
from daimon_door import (
    AgentCaller,
    Call,
    CardWrite,
    Code,
    Door,
    Erasure,
    FileGrantWrite,
    GateOff,
    LiveCaller,
    MemorySpentIds,
    ObserverCaller,
    Off,
    OwnerRead,
    PersonalCaller,
    Placed,
    Read,
    Refused,
    Step,
    ToolKind,
    UnattendedCaller,
    Unplaced,
    Unreadable,
    document_text,
    step_wire,
)

from . import write_examples
from .support import FOLDER

EXAMPLES = sorted(FOLDER.glob("*.json"))
KEPT = {"erasure-preview.json", "erasure-erase.json"}
"""The two accepted erasure requests, kept from the earlier examples and frozen by checksum."""
WRITTEN = [path for path in EXAMPLES if path.name not in KEPT]


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _door(example: dict[str, Any]) -> Door:
    def clock() -> float:
        return float(example["verify_at"])

    reads = set(example.get("reads", ()))
    writes = set(example.get("writes", ()))
    restricted = set(example.get("needs_a_person", ()))
    assert reads.isdisjoint(writes), "recorded read and write names are disjoint"
    assert restricted <= writes, "recorded restricted names are writes"
    tools: tuple[tuple[str, ToolKind], ...] = (
        tuple((name, "read") for name in example.get("reads", ()))
        + tuple(
            (name, "needs_a_person" if name in restricted else "write")
            for name in example.get("writes", ())
        )
        + tuple((name, "file_edit") for name in example.get("file_edits", ()))
    )
    return Door(
        example["server_name"],
        example["public_key_pem"],
        # The erasure route names no workspace (CONTRACT section 8): any one serves.
        workspace=example.get("workspace", "chat:workspace-1"),
        issuer=example["issuer"],
        spent=MemorySpentIds(clock),
        tools=tools,
        clock=clock,
        personal_writes=frozenset(example.get("personal_writes", ())),
        step_tools=tuple(example.get("step_tools", {}).items()),
    )


async def _send(example: dict[str, Any], door: Door, ran: list[Call]) -> Call | Erasure | Step:
    """The request as Daimon sends it, to a server that runs the tool only on a verified call."""
    if example["path"] == "/daimon/v1/step-outcome":
        return await door.step_question(example["token"], example["request_body"].encode())
    if example["path"] != "/mcp":
        return await door.erasure(example["token"], example["request_body"].encode())
    message = json.loads(example["request_body"])
    identity = await door.token(f"Bearer {example['token']}", message["method"])
    call = door.call(identity, message["params"])
    ran.append(call)
    return call


def _replay(example: dict[str, Any], ran: list[Call], times: int = 1) -> Call | Erasure | Step:
    """The request sent `times` times through one door: what the server reads the last time.
    Each verified call's tool runs, recorded in `ran`."""
    door = _door(example)
    for _ in range(times - 1):
        asyncio.run(_send(example, door, ran))
    return asyncio.run(_send(example, door, ran))


TAGS: dict[type, tuple[str, str]] = {
    LiveCaller: ("kind", "live"),
    PersonalCaller: ("kind", "personal"),
    UnattendedCaller: ("kind", "unattended"),
    ObserverCaller: ("kind", "observer"),
    AgentCaller: ("kind", "agent"),
    Read: ("kind", "read"),
    OwnerRead: ("kind", "owner_read"),
    CardWrite: ("kind", "card_write"),
    GateOff: ("kind", "gate_off"),
    FileGrantWrite: ("kind", "file_grant"),
    Off: ("outcome", "off"),
    Unreadable: ("outcome", "unreadable"),
    Unplaced: ("outcome", "unplaced"),
    Placed: ("outcome", "placed"),
}
"""The wire's tag for each record of a union (CONTRACT section 3)."""
CALLERS = (LiveCaller, PersonalCaller, UnattendedCaller, ObserverCaller, AgentCaller)


def reading(value: object) -> Any:
    """A verified value in the examples' words: every field of every record, by its name, with
    its union's tag, and each caller's derived `entry` and `attended`; tuples as lists. Nothing
    is picked by hand, so a field the example does not give fails the comparison."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        read = {f.name: reading(getattr(value, f.name)) for f in dataclasses.fields(value)}
        if type(value) in TAGS:
            key, tag = TAGS[type(value)]
            read[key] = tag
        if isinstance(value, CALLERS):
            read |= {"entry": value.entry, "attended": value.attended}
        return read
    if isinstance(value, tuple | list):
        return [reading(item) for item in cast("tuple[object, ...]", value)]
    if isinstance(value, Mapping):
        return {key: reading(item) for key, item in cast("Mapping[str, object]", value).items()}
    return value


def _same(got: object, expected: object) -> bool:
    """Equal, and equal as JSON text with keys sorted: so `1`, `1.0` and `true` differ."""
    return got == expected and json.dumps(got, sort_keys=True) == json.dumps(
        expected, sort_keys=True
    )


def test_the_examples_are_exactly_what_their_writer_writes() -> None:
    """The files are `write_examples.py`'s output: an example changes only there."""
    files = {path.name: path.read_text(encoding="utf-8") for path in WRITTEN}
    assert files == write_examples.written(), "run packages/door/tests/write_examples.py"


@pytest.mark.parametrize("name", ["room-with-own", "outside-with-own"])
def test_populated_private_comparison_examples_use_member_standing(name: str) -> None:
    example = _load(FOLDER / f"{name}.json")
    request = json.loads(example["request_body"])
    signed = json.loads(request["params"]["_meta"]["daimon/audience"])
    assert [space["standing"] for space in signed["place"]["own"]["spaces"]] == ["member", "member"]


def test_personal_write_example_is_refused_for_its_caller_alone() -> None:
    example = _load(FOLDER / "personal-write.json")
    request = json.loads(example["request_body"])
    signed = json.loads(request["params"]["_meta"]["daimon/audience"])
    assert signed["place"]["private_coverage"] is None
    assert (signed["caller"]["kind"], signed["operation"]["kind"]) == ("personal", "card_write")


def test_every_refusal_code_has_an_example() -> None:
    """CONTRACT section 4's codes, each shown by at least one example."""
    shown = {_load(path)["expected"].get("code") for path in EXAMPLES}
    assert sorted(set(get_args(Code)) - shown) == [], "a code no example shows"


@pytest.mark.parametrize("path", WRITTEN, ids=lambda path: path.stem)
def test_every_example_call_ends_where_the_example_says(path: Path) -> None:
    example = _load(path)
    expected = example["expected"]
    ran: list[Call] = []
    if expected["outcome"] == "refused":
        times = 2 if expected.get("sent_twice") else 1
        with pytest.raises(Refused) as refused:
            _replay(example, ran, times)
        got = (refused.value.stage, refused.value.code, refused.value.retryable)
        assert got == (expected["stage"], expected["code"], expected["retryable"]), "its refusal"
        # A request sent twice ran its tool the first time; the refused one ran nothing.
        assert len(ran) == times - 1 + expected["tools_run"], "the refused call ran no tool"
        return
    call = _replay(example, ran)
    if expected["outcome"] == "asked":
        assert isinstance(call, Step) and step_wire(call) == expected["step"], "the whole question"
        return
    assert isinstance(call, Call) and len(ran) == expected["tools_run"] == 1, "it ran once"
    assert call.tool == expected["tool"], "the tool it named"
    assert _same(call.arguments, expected["arguments"]), "on exactly these arguments"
    assert call.signed_arguments == expected["signed_arguments"], "a write's signed string"
    assert reading(call.document) == expected["reading"], "the whole document, as the example"
    assert _same(reading(call.document), expected["reading"]), "and as JSON"
    assert document_text(call.document) == example["document"], "the operation round-trips"


@pytest.mark.parametrize(
    "path",
    [path for path in EXAMPLES if _load(path)["expected"]["outcome"] != "refused"],
    ids=lambda path: path.stem,
)
def test_any_example_that_runs_is_refused_when_its_token_is_sent_again(path: Path) -> None:
    """CONTRACT section 2: a token's id is used once, on either route."""
    example = _load(path)
    door, ran = _door(example), []
    asyncio.run(_send(example, door, ran))
    with pytest.raises(Refused) as refused:
        asyncio.run(_send(example, door, ran))
    assert (refused.value.stage, refused.value.code) == ("door", "already_used"), "used once"


@pytest.mark.parametrize("name", ["erasure-preview", "erasure-erase"])
def test_each_erasure_example_reads_as_its_body_says(name: str) -> None:
    example = _load(FOLDER / f"{name}.json")
    erasure = _replay(example, [])
    assert isinstance(erasure, Erasure), "an erasure request"
    body, expected = json.loads(example["request_body"]), example["expected"]
    assert expected["outcome"] == "accepted", "both erasure examples are accepted"
    assert (erasure.op, erasure.request_id) == (expected["op"], body["request_id"]), "its op"
    person = body["person"]
    assert erasure.account_id == person["account_id"], "the one id to find the person by"
    assert [dict(user) for user in erasure.chat_users] == person["chat_users"], "its chat users"
    assert erasure.emails == tuple(person["emails"]), "its emails"
    assert erasure.github_ids == tuple(person["github_ids"]), "its GitHub ids"


def test_an_erasure_token_on_the_call_route_and_a_call_token_on_erasure_are_refused() -> None:
    """A token is for one route only, and the route is the method called, never a value passed
    to it: the real erasure token is refused on the MCP route with any method, a missing one
    included, and its one use is left for its own erasure through the same door. The same holds
    the other way round for a tool call's token."""
    erasure, call = _load(FOLDER / "erasure-erase.json"), _load(FOLDER / "room-search.json")
    door = _door(erasure)
    methods: list[object] = [None, 7, b"tools/call", "", "initialize"]
    methods += ["notifications/initialized", "tools/list", "tools/call"]
    for method in methods:
        with pytest.raises(Refused) as refused:
            asyncio.run(door.token(erasure["token"], method))
        code = "other_route" if isinstance(method, str) else "bad_token"
        assert (refused.value.stage, refused.value.code) == ("door", code), method
    assert isinstance(asyncio.run(_send(erasure, door, [])), Erasure), "its own erasure runs"
    door, ran = _door(call), []
    with pytest.raises(Refused) as refused:
        asyncio.run(door.erasure(call["token"], erasure["request_body"].encode()))
    assert refused.value.code == "other_route", "a call token erases nothing"
    assert isinstance(asyncio.run(_send(call, door, ran)), Call) and len(ran) == 1, "its own call"
