"""Every provider reply that names a run or an environment, and what one that isn't ours does.

`CALLS` and `RAW_READS` are the literal lists: a new provider call, or a new read of a reply's
identity outside the reader, fails here until it is listed with the reason it is safe.
"""

import ast
from collections import Counter
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path

import mux.drivers.gemini
import pytest
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.gemini import GeminiManagedAgents
from mux.drivers.gemini.flash import FlashTransport
from mux.drivers.gemini.transport import Object
from mux.errors import ProviderError
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.accounting import Accounting
from mux.testing.drivers.gemini.edge import Edge, run_reply, stream_events
from mux.testing.drivers.gemini.fake import MemoryStorage
from pydantic import JsonValue

from .test_core import MESSAGE, SCOPE, native
from .test_dispatch import Check, agent_for, protected, session_spec

SOURCE = Path(mux.drivers.gemini.__file__).parent

#: Provider call -> how many, and what its reply goes through.
CALLS = {
    "catalog_transport.py SDKAgentCatalogTransport.create_agent self._agents.create": (1, "agent"),
    "catalog_transport.py SDKAgentCatalogTransport.get_agent self._agents.get": (1, "agent"),
    "completions.py GeminiCompletions.complete self._models.generate_content": (1, "names no run"),
    "transport.py SDKTransport._create_environment self._raw.post": (1, "reader"),
    "transport.py SDKTransport._environment_get self._raw.get": (1, "files, name no run"),
    "transport.py SDKTransport.cancel self._interactions.with_raw_response.cancel": (1, "reader"),
    "transport.py SDKTransport.create self._interactions.with_raw_response.create": (2, "reader"),
    "transport.py SDKTransport.delete_environment self._raw.delete": (1, "reply not read"),
    "transport.py SDKTransport.delete_interaction self._raw.delete": (1, "reply not read"),
    "transport.py SDKTransport.get self._interactions.with_raw_response.get": (1, "reader"),
    "transport.py SDKTransport.open_stream self._interactions.get": (1, "events: only a wake-up"),
    "transport.py SDKTransport.see_environment self._raw.get": (1, "status only, body not read"),
    "transport.py SDKTransport.upload_archive self._raw.put": (1, "reply not read"),
}

READ = {
    "id",
    "status",
    "environment_id",
    "interaction",
    "interaction_id",
    "agent_config",
    "model",
}
LATER = "a reply the reader has passed"
#: Function -> how often it reads one of those keys of any mapping, and what it reads there.
RAW_READS = {
    "catalog.py GeminiCatalogAdapter._owned": (1, "a named agent"),
    "catalog.py GeminiCatalogAdapter.create": (1, "a named agent"),
    "catalog.py GeminiCatalogAdapter.restore": (1, "a named agent"),
    "catalog_transport.py SDKAgentCatalogTransport.create_agent": (1, "our own definition"),
    "catalog.py native_definition": (1, "our own definition"),
    "core.py Base._get": (1, LATER),
    "core.py Base._observe": (3, LATER),
    "core.py Base._regresses": (2, LATER),
    "core.py Base._same_workspace": (1, LATER),
    "core.py GeminiEvents._observe_stop": (1, LATER),
    "core.py GeminiEvents._send": (4, LATER),
    # What a stream event may be read for: tests/test_gemini_stream_consumers.py.
    "core.py GeminiEvents.open_stream": (1, "a wake-up to read the run"),
    "core.py stated_model": (2, LATER),
    "core.py self_hosted_id": (1, "our own record"),
    "flash.py FlashTransport._create": (3, "our own request"),
    "flash.py FlashTransport._dispatch": (2, LATER),
    "flash.py FlashTransport._release_unbilled": (1, LATER),
    "mcp_auth.py model_request": (2, "our own request"),
    "mcp_auth.py stable_request": (1, "our own request"),
    "normalize.py actions": (3, LATER),
    "normalize.py saved_events": (5, LATER),
    "resources.py GeminiArtifacts.download": (1, "our own record"),
    "transport.py SDKTransport._identities": (5, "the reader, and our own request"),
    "transport.py SDKTransport.create": (2, LATER),
    "transport.py SDKTransport.create_environment": (1, LATER),
    "transport.py SDKTransport.create_self_hosted_environment": (1, LATER),
    "transport.py quota_failure": (2, "an HTTP error body"),
    "transport.py refusal_reason": (1, "an HTTP error body"),
    "transport.py scrub_mcp_echo": (2, LATER),
    "transport.py scrub_mount_echo": (2, LATER),
    "usage.py observation_from_interaction": (2, LATER),
}


def scopes(tree: ast.Module) -> list[tuple[str, ast.AST]]:
    """Each module-level function and each method, with everything nested inside it."""
    found: list[tuple[str, ast.AST]] = []
    for node in tree.body:
        if isinstance(node, ast.ClassDef):
            found += [
                (f"{node.name}.{item.name}", item)
                for item in node.body
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef)
            ]
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            found.append((node.name, node))
    return found


def key_read(node: ast.AST) -> object:
    """The constant key a node reads from a mapping: `x["id"]`, `x.get("id")`, `x.pop("id")`."""
    if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
        return node.slice.value if isinstance(node.slice, ast.Constant) else None
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr in ("get", "pop")
        and node.args
        and isinstance(node.args[0], ast.Constant)
    ):
        return node.args[0].value
    return None


def test_every_provider_call_and_every_read_of_an_identity_is_listed() -> None:
    sdk = ("self._interactions.", "self._raw.", "self._agents.", "self._models.generate")
    calls, reads = Counter[str](), Counter[str]()
    for path in sorted(SOURCE.glob("*.py")):
        for name, scope in scopes(ast.parse(path.read_text())):
            for node in ast.walk(scope):
                if isinstance(node, ast.Call) and ast.unparse(node.func).startswith(sdk):
                    calls[f"{path.name} {name} {ast.unparse(node.func)}"] += 1
                if key_read(node) in READ:
                    reads[f"{path.name} {name}"] += 1
    assert calls == {call: count for call, (count, _) in CALLS.items()}
    assert reads == {place: count for place, (count, _) in RAW_READS.items()}


#: One path from an acceptance to its record. Function -> how often it makes each call.
ACCEPTANCE = {
    # The two builders: from a create's reply, and from a saved receipt and its read.
    "Acceptance": {"GeminiEvents._created": 1, "GeminiEvents._recovered": 2},
    "self._accepting_model": {"GeminiEvents._created": 1, "GeminiEvents._recovered": 1},
    "self._keep": {"GeminiEvents._send": 2},
    "self._accept": {"GeminiEvents._keep": 1},
    # Of a new acceptance only in `_keep`: once unchecked, once on a checked one's copy. The
    # others observe a later read of a run the record already holds.
    "self._observe": {
        "Base._apply_fetched": 1,
        "GeminiEvents._keep": 2,
        "GeminiEvents._observe_stop": 1,
        "GeminiSessions._retrieve": 1,
    },
}


def test_an_acceptance_reaches_the_record_by_one_path() -> None:
    found = {call: Counter[str]() for call in ACCEPTANCE}
    for path in sorted(SOURCE.glob("*.py")):
        for name, scope in scopes(ast.parse(path.read_text())):
            for node in ast.walk(scope):
                if isinstance(node, ast.Call) and (call := ast.unparse(node.func)) in found:
                    found[call][name] += 1
    assert found == ACCEPTANCE


class Holds(Accounting):
    """Also takes the release of a cancelled run that never ran."""

    def __init__(self) -> None:
        super().__init__()
        self.released: list[str] = []

    async def release_unbilled(self, *, interaction_id: str) -> bool:
        self.released.append(interaction_id)
        return True


@dataclass(frozen=True)
class Result:
    """What the caller got, the hold released, each attempt's outcome, and the saved record's
    (current, environment, state, unknown delivery)."""

    answer: str
    released: list[str]
    attempts: list[str]
    record: tuple[str | None, str | None, str, bool]


UNREADABLE = b"[" * 200_000
REPLIES: dict[str, str | int | None | bytes] = {
    "equal": "i1",
    "other": "i2",
    "missing": None,
    "empty": "",
    "unsafe": "id-dispatch-fixture-key",
    "too-deep": UNREADABLE,
    "unrenderable": "i1",
}
MALFORMED = "provider error: upstream (malformed_interaction)"
MISMATCH = "provider error: upstream (interaction_identity_mismatch)"
UNSAFE = "provider error: upstream (unsafe_identity)"
MALFORMED_ENVIRONMENT = "provider error: upstream (malformed_environment)"

RUNNING = ("i1", "e1", "running", False)
UNNAMED = ("missing", "empty", "too-deep")
#: entrances, reply ids -> the literal result
TABLE: list[tuple[tuple[str, ...], tuple[str, ...], Result]] = [
    (("create",), ("equal",), Result("queued", [], ["accepted"], RUNNING)),
    (
        ("create",),
        (*UNNAMED, "unsafe"),
        Result("outcome_unknown", [], ["unknown"], (None, None, "idle", True)),
    ),
    # Readable JSON that the SDK can't render: the run is known, so it is saved by its id.
    (
        ("create",),
        ("unrenderable",),
        Result(MALFORMED, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (("get",), ("equal",), Result("idle", ["i1"], ["accepted"], ("i1", "e1", "idle", False))),
    (("cancel",), ("equal",), Result("requested", ["i1"], ["accepted"], RUNNING)),
    (("get", "cancel"), ("other",), Result(MISMATCH, [], ["accepted"], RUNNING)),
    (
        ("get", "cancel"),
        (*UNNAMED, "unrenderable"),
        Result(MALFORMED, [], ["accepted"], RUNNING),
    ),
    (("get", "cancel"), ("unsafe",), Result(UNSAFE, [], ["accepted"], RUNNING)),
    (
        ("environment",),
        ("equal", "unrenderable"),
        Result("made", [], [], (None, "i1", "idle", False)),
    ),
    (("environment",), UNNAMED, Result(MALFORMED_ENVIRONMENT, [], [], (None, None, "idle", False))),
    (("environment",), ("unsafe",), Result(UNSAFE, [], [], (None, None, "idle", False))),
    (
        ("self-hosted",),
        ("equal", "unrenderable"),
        Result("made", [], [], (None, None, "none", False)),
    ),
    (("self-hosted",), UNNAMED, Result(MALFORMED_ENVIRONMENT, [], [], (None, None, "none", False))),
    (("self-hosted",), ("unsafe",), Result(UNSAFE, [], [], (None, None, "none", False))),
]
CELLS = [
    pytest.param(entrance, reply, result, id=f"{entrance}-{reply}")
    for entrances, replies, result in TABLE
    for entrance, reply in product(entrances, replies)
]


def test_the_table_covers_every_entrance() -> None:
    # 5 entrances x 7 replies; the 3 creates ask for no run or environment that could differ.
    assert len({cell.id for cell in CELLS}) == len(CELLS) == 32


def nested() -> JsonValue:
    """Readable JSON, too deep for the SDK's models to render."""
    value: JsonValue = []
    for _ in range(500):
        value = [value]
    return value


def scripted(entrance: str, reply: str) -> Object | bytes:
    """The entrance's reply: a cancelled run with no usage, the kind that frees a hold."""
    named = REPLIES[reply]
    if isinstance(named, bytes):
        return named
    # An absent id is left out, as an SDK model leaves out what a reply did not give.
    ids: Object = {} if named is None else {"id": named}
    if reply == "unrenderable":
        ids["extra"] = nested()
    if entrance in ("environment", "self-hosted"):
        return {**ids, "environment_key": "worker-fixture-key"}
    run = native(status="in_progress", steps=[]) if entrance == "create" else run_reply()
    # A read has no time: this one is written before the create reply it must follow.
    dropped = {"id", "created", "updated"} if entrance == "get" else {"id"}
    return {**{k: v for k, v in run.items() if k not in dropped}, **ids}


@pytest.mark.parametrize(("entrance", "reply", "expected"), CELLS)
async def test_a_reply_that_is_not_this_runs_stops_at_the_reader(
    entrance: str, reply: str, expected: Result
) -> None:
    edge, holds = Edge(), Holds()
    storage, state = MemoryStorage(), MemoryStateStore()
    script = scripted(entrance, reply)
    async with protected(edge, Check(edge)) as sdk:
        ma = GeminiManagedAgents(
            # Only the plain transport makes self-hosted environments.
            sdk if entrance == "self-hosted" else FlashTransport(sdk, holds),
            storage=storage,
            state_store=state,
            account_scope_id="project",
        )

        async def run() -> str:
            if entrance == "self-hosted":
                edge.environment = script
                await ma.environments.create(
                    SCOPE,
                    EnvironmentSpec(name="sandbox", execution="self_hosted", purpose="eval"),
                    key="environment",
                )
                return "made"
            agent = await agent_for(ma)
            if entrance == "environment":
                edge.environment = script
                await ma.sessions.create(SCOPE, session_spec(agent, allowed={}), key="session")
                return "made"
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            accepted = native(status="in_progress", steps=[], usage=None)
            first = script if entrance == "create" else accepted
            edge.responses.append(first)
            sent = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
            if entrance == "create":
                return sent.status
            if entrance == "get":
                edge.reads["i1"] = script
                return (await ma.events.reconcile(SCOPE, session.ref)).state
            edge.cancel_replies["i1"] = script
            receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
            return receipt.status

        try:
            answer = await run()
        except ProviderError as error:
            answer = str(error)
    async with storage.read() as records:
        saved = next(iter(records.sessions.values()), None)
    assert (
        Result(
            answer,
            holds.released,
            [attempt.outcome for attempt in holds.receipts],
            (None, None, "none", False)
            if saved is None
            else (saved.current, saved.environment_id, saved.session.state, saved.unknown_delivery),
        )
        == expected
    )
    assert edge.cancels == (["i1"] if entrance == "cancel" else [])
    assert "dispatch-fixture-key" not in answer


async def test_a_cancel_answered_for_another_run_is_not_sent_twice() -> None:
    edge, holds = Edge(), Holds()
    storage, state = MemoryStorage(), MemoryStateStore()
    async with protected(edge, Check(edge)) as sdk:
        ma = GeminiManagedAgents(
            FlashTransport(sdk, holds),
            storage=storage,
            state_store=state,
            account_scope_id="project",
        )
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native(status="in_progress", steps=[], usage=None))
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")

        async def cancel(key: str) -> str:
            receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key=key)
            return receipt.status

        edge.cancel_replies["i1"] = run_reply("i2")
        with pytest.raises(ProviderError) as raised:
            await cancel("cancel")
        assert str(raised.value) == MISMATCH
        assert (await cancel("cancel"), edge.cancels, holds.released) == (
            "outcome_unknown",
            ["i1"],
            [],
        )
        assert (await ma.sessions.retrieve(SCOPE, session.ref)).state == "running"
        edge.reads["i1"] = scripted("get", "equal")
        assert (await ma.events.reconcile(SCOPE, session.ref)).state == "idle"
        assert holds.released == ["i1"]
        # The first key keeps its answer; a new one finds the turn stopped.
        assert (await cancel("cancel"), await cancel("again")) == (
            "outcome_unknown",
            "already_stopped",
        )
        assert edge.cancels == ["i1"]


@pytest.mark.parametrize("checked", [True, False])
async def test_a_waiting_runs_cancel_reply_does_not_say_cancelled(checked: bool) -> None:
    edge, holds = Edge(), Holds()
    async with protected(edge, Check(edge) if checked else None) as sdk:
        ma = GeminiManagedAgents(
            FlashTransport(sdk, holds),
            storage=MemoryStorage(),
            state_store=MemoryStateStore(),
            account_scope_id="project",
        )
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        call: Object = {"type": "function_call", "name": "echo", "id": "call", "arguments": {}}
        edge.responses.append(native(status="requires_action", steps=[call]))
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        reply = await sdk.cancel("i1")
        assert (reply["id"], reply["status"]) == ("i1", "requires_action")
        receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
        # The request was taken. Only a read says whether the run stopped.
        assert (receipt.status, holds.released) == ("requested", [])
        deadline = datetime.now(UTC) + timedelta(seconds=30)
        waiting = await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)
        assert (waiting.stopped, waiting.outcome) == (False, None)
        assert (await ma.sessions.retrieve(SCOPE, session.ref)).state == "requires_action"
        edge.reads["i1"] = native(status="cancelled", steps=[call])
        stopped = await ma.events.wait_stopped(SCOPE, receipt, deadline=deadline)
        assert (stopped.stopped, stopped.outcome) == (True, "interrupted")
        assert (await ma.sessions.retrieve(SCOPE, session.ref)).state == "idle"
    assert edge.cancels == ["i1", "i1"]


#: Synthetic: a child run's end in its parent's stream, and a kind the provider doesn't send.
CHILD_END: Object = {
    "event_type": "interaction.completed",
    "event_id": "child-end",
    "interaction": {"id": "i2", "status": "completed"},
}
CHILD_STATUS: Object = {
    "event_type": "interaction.status_update",
    "interaction_id": "i2",
    "status": "completed",
}
FUTURE: Object = {"event_type": "interaction.future", "status": "completed"}


@pytest.mark.parametrize(
    ("event", "answered_by", "outcome", "reads"),
    [
        pytest.param(CHILD_END, "i1", "ended", ["i1"], id="child-completed"),
        pytest.param(CHILD_STATUS, "i1", "ended", ["i1"], id="child-status"),
        pytest.param(FUTURE, "i1", "ended", [], id="unknown-kind"),
        pytest.param(CHILD_END, "i2", MISMATCH, ["i1"], id="read-answers-for-another"),
    ],
)
async def test_a_stream_event_only_wakes_a_read_of_the_root(
    event: Object, answered_by: str, outcome: str, reads: list[str]
) -> None:
    edge, holds, storage = Edge(), Holds(), MemoryStorage()
    async with protected(edge, Check(edge)) as sdk:
        ma = GeminiManagedAgents(
            FlashTransport(sdk, holds),
            storage=storage,
            state_store=MemoryStateStore(),
            account_scope_id="project",
        )
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        running = native(status="in_progress", steps=[], usage=None)
        edge.responses.append(running)
        await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        async with storage.read() as records:
            before = deepcopy(records.sessions[session.ref.id])
        # The other run is one whose reply would free a hold, were it taken for the root.
        edge.reads["i1"] = running if answered_by == "i1" else run_reply(answered_by)
        edge.streams["i1"] = [event]
        try:
            async for _ in ma.events.stream(SCOPE, session.ref):
                pass
            ended = "ended"
        except ProviderError as error:
            ended = str(error)
    assert (ended, edge.gets, holds.released) == (outcome, reads, [])
    async with storage.read() as records:
        after = records.sessions[session.ref.id]
    assert after == before
    assert (after.current, after.session.state) == ("i1", "running")


@pytest.mark.parametrize("checked", [True, False])
async def test_a_stream_passes_every_event(checked: bool) -> None:
    edge = Edge()
    # Documented: an error's keys.
    lost: Object = {"event_type": "error", "error": {"code": "lost", "message": "lost"}}
    edge.streams["i1"] = [*stream_events("i2"), FUTURE, lost]
    async with protected(edge, Check(edge) if checked else None) as sdk:
        kinds = [e["event_type"] async for e in await sdk.open_stream("i1")]
    assert kinds == [
        "interaction.created",
        "interaction.status_update",
        "step.start",
        "step.delta",
        "step.stop",
        "interaction.completed",
        "interaction.future",
        "error",
    ]


@pytest.mark.parametrize(
    ("event", "unchecked"),
    [
        pytest.param(UNREADABLE, RecursionError, id="too-deep"),
        pytest.param({**CHILD_END, "extra": nested()}, ValueError, id="unrenderable"),
    ],
)
@pytest.mark.parametrize("checked", [True, False])
async def test_a_stream_event_that_cannot_be_rendered_is_malformed_when_checked(
    event: Object | bytes, unchecked: type[Exception], checked: bool
) -> None:
    edge = Edge()
    edge.streams["i1"] = [event]
    async with protected(edge, Check(edge) if checked else None) as sdk:
        stream = await sdk.open_stream("i1")
        with pytest.raises(ProviderError if checked else unchecked) as raised:
            async for _ in stream:
                pass
    if checked:
        assert str(raised.value) == MALFORMED
