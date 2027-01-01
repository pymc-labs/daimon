"""Every provider reply that names a run or an environment, and what one that isn't ours does.

`CALLS` and `RAW_READS` are the literal lists: a new provider call, or a new read of a reply's
identity outside the transport's two checks, fails here until it is listed with the reason it
is safe. `_judge` reads every id in one order: is it text; does it hold a secret; then one of
two questions. One new to our records is admitted, once. One we hold is only compared with the
held one, whatever it looks like.
"""

import ast
import json
import re
from collections import Counter
from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from itertools import product
from pathlib import Path

import httpx
import mux.drivers.gemini
import pytest
from mux.contracts.ids import ModelRef
from mux.contracts.resources import EnvironmentSpec
from mux.drivers.gemini import DispatchFacts, GeminiManagedAgents
from mux.drivers.gemini.flash import FlashTransport
from mux.drivers.gemini.transport import Object, SDKTransport, dispatching
from mux.errors import ContinuityLost, ProviderError
from mux.state.memory import MemoryStateStore
from mux.testing.drivers.gemini.accounting import Accounting
from mux.testing.drivers.gemini.edge import Edge, run_reply, stream_events
from mux.testing.drivers.gemini.fake import MemoryStorage
from pydantic import JsonValue

from .test_core import MESSAGE, SCOPE, native
from .test_dispatch import (
    Check,
    HeldStateStore,
    agent_for,
    lose_the_save,
    protected,
    self_hosted_session,
    session_spec,
)

SOURCE = Path(mux.drivers.gemini.__file__).parent

#: Provider call -> how many, and what its reply goes through.
CALLS = {
    "catalog_transport.py SDKAgentCatalogTransport.create_agent self._agents.create": (1, "agent"),
    "catalog_transport.py SDKAgentCatalogTransport.get_agent self._agents.get": (1, "agent"),
    "completions.py GeminiCompletions.complete self._models.generate_content": (1, "names no run"),
    "transport.py SDKTransport._create_environment self._raw.post": (1, "admits"),
    "transport.py SDKTransport._environment_get self._raw.get": (1, "files, name no run"),
    "transport.py SDKTransport.cancel self._interactions.with_raw_response.cancel": (1, "matches"),
    "transport.py SDKTransport.create self._interactions.with_raw_response.create": (2, "admits"),
    "transport.py SDKTransport.delete_environment self._raw.delete": (1, "reply not read"),
    "transport.py SDKTransport.delete_interaction self._raw.delete": (1, "reply not read"),
    "transport.py SDKTransport.environment_last_used self._raw.get": (1, "a time, names no run"),
    "transport.py SDKTransport.get self._interactions.with_raw_response.get": (1, "matches"),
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
LATER = "a reply the transport has checked"
#: Function -> how often it reads one of those keys of any mapping, and what it reads there.
RAW_READS = {
    "catalog.py GeminiCatalogAdapter._owned": (1, "a named agent"),
    "catalog.py GeminiCatalogAdapter.create": (1, "a named agent"),
    "catalog.py GeminiCatalogAdapter.restore": (1, "a named agent"),
    "catalog_transport.py SDKAgentCatalogTransport.create_agent": (1, "our own definition"),
    "catalog.py native_definition": (1, "our own definition"),
    "core.py Base._get": (2, LATER),
    "core.py Base._observe": (3, LATER),
    "core.py Base._regresses": (2, LATER),
    "core.py Base._same_workspace": (1, LATER),
    "core.py GeminiEvents._observe_stop": (1, LATER),
    "core.py GeminiEvents._send": (4, LATER),
    # What a stream event may be read for: tests/test_gemini_stream_consumers.py.
    "core.py GeminiEvents.open_stream": (1, "a wake-up to read the run"),
    "core.py require_compiled_fields": (1, "our own request"),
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
    "transport.py SDKTransport._admit": (4, "admits, and our own request"),
    "transport.py named_environment": (1, "our own request"),
    "transport.py SDKTransport._match": (1, "matches"),
    "transport.py SDKTransport._sound_environment": (1, "names one safely; the driver asks"),
    "transport.py SDKTransport.create": (2, LATER),
    "transport.py SDKTransport.create_environment": (1, LATER),
    "transport.py SDKTransport.environment_last_used": (1, "matches"),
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


#: Which question each place asks of an id. Function -> how often.
QUESTIONS = {
    # New ids. Both of a create's, unless the environment is the one its request named.
    "self._admit": {"SDKTransport._create_environment": 1, "SDKTransport.create": 1},
    # Every id of a checked reply, in one order: text, secret, question.
    "self._judge": {
        "SDKTransport._admit": 2,
        "SDKTransport._match": 1,
        "SDKTransport._sound_environment": 1,
        "SDKTransport.environment_last_used": 1,
    },
    "self._holds_secret": {"SDKTransport._judge": 1},
    # The rule itself. A read can name an environment too: new if the session holds none. Only
    # the driver knows that, so it asks after the transport has judged text and secret.
    "admitted_id": {"SDKTransport._judge": 1, "Base._get": 1},
    # Held ids.
    "self._match": {"SDKTransport.get": 1, "SDKTransport.cancel": 1},
    "self._sound_environment": {"SDKTransport.get": 1},
    "self._same_workspace": {
        "Base._get": 1,
        "Base._apply_fetched": 1,
        "GeminiEvents._observe_stop": 1,
    },
}


#: Every comparison of an id outside `_judge`, and why it can't skip its order.
COMPARED = {
    "transport.py SDKTransport._judge": (1, "the one place"),
    # After it: these read only ids that `_judge` passed.
    "transport.py ReplyIdentities.new_environment": (1, "passed"),
    "transport.py ReplyIdentities.replaces": (1, "passed"),
    "core.py Base._get": (1, "passed, or no check"),
    "core.py Base._same_workspace": (1, "passed, or no check"),
    "core.py GeminiEvents._send": (1, "no check"),
    # Which echo of our own headers to clear from a body.
    "transport.py scrub_mcp_echo": (1, "our own echo"),
    "transport.py scrub_mount_echo": (1, "our own echo"),
    # Between ids of our own records.
    "core.py Base._apply_fetched": (1, "our own record"),
    "core.py Base._mcp_request": (1, "our own record"),
    "core.py Base._observe": (1, "our own record"),
    "core.py Base._reconciled": (1, "our own record"),
    "core.py Base._regresses": (1, "our own record"),
    "core.py GeminiEvents._observe_stop": (1, "our own record"),
    "core.py GeminiSessions._facts_now": (1, "our own record"),
    "core.py GeminiSessions._prepare": (1, "our own record"),
    "core.py GeminiSessions.place_file": (2, "our own record"),
}
AN_ID = re.compile(
    r"\b(held|interaction|interaction_id|\w*environment|environment_id|named|given|expected|actual)\b"
    r"|'id'|'environment_id'"
)


def is_literal(node: ast.expr) -> bool:
    if isinstance(node, ast.Tuple):
        return all(is_literal(item) for item in node.elts)
    return isinstance(node, ast.Constant)


def test_no_reply_id_is_compared_outside_the_one_order() -> None:
    found = Counter(
        f"{path.name} {name}"
        for path in (SOURCE / "core.py", SOURCE / "transport.py")
        for name, scope in scopes(ast.parse(path.read_text()))
        for node in ast.walk(scope)
        if isinstance(node, ast.Compare)
        and isinstance(node.ops[0], ast.Eq | ast.NotEq | ast.In | ast.NotIn)
        and not any(is_literal(side) for side in (node.left, *node.comparators))
        and AN_ID.search(ast.unparse(node))
    )
    assert found == {place: count for place, (count, _) in COMPARED.items()}


#: Which environment a session holds is decided in `_held_environment` only: from the record,
#: else from the saved request. Function -> how often it asks.
HELD = {
    "self._held_environment": {
        "Base._dispatch_facts": 1,
        "Base._get": 1,
        "Base._same_workspace": 1,
        # Before the request is built, for a recovery, and when the reply is compared.
        "GeminiEvents._send": 3,
    },
    # What a request names: the saved one, and the one a create sent.
    "named_environment": {"Base._held_environment": 1, "SDKTransport._admit": 1},
}
#: Every other read of the recorded id, which must not decide what is held.
RECORDED = {
    "Base._held_environment": 2,
    # The environment we make ahead of a first turn: whether it is there yet, and still ours.
    "Base._needs_environment": 1,
    "GeminiSessions._facts_now": 2,
    "GeminiSessions._leave_out": 1,
    "GeminiSessions._prepare": 3,
    "GeminiSessions._upload": 1,
    "GeminiSessions.place_file": 5,
    "GeminiEvents._send": 1,
    # What was just written, copied to the binding and its expiry; an acceptance first records
    # the environment its create named, if none is recorded.
    "Base._observe": 3,
    "GeminiEvents._accept": 3,
}


def test_one_place_decides_which_environment_a_session_holds() -> None:
    assert calls_of(HELD) == HELD
    recorded = Counter(
        name
        for name, scope in scopes(ast.parse((SOURCE / "core.py").read_text()))
        for node in ast.walk(scope)
        if isinstance(node, ast.Attribute)
        and node.attr == "environment_id"
        and isinstance(node.ctx, ast.Load)
    )
    assert recorded == RECORDED


def calls_of(names: Iterable[str]) -> dict[str, Counter[str]]:
    found = {name: Counter[str]() for name in names}
    for path in sorted(SOURCE.glob("*.py")):
        for name, scope in scopes(ast.parse(path.read_text())):
            for node in ast.walk(scope):
                if isinstance(node, ast.Call) and (call := ast.unparse(node.func)) in found:
                    found[call][name] += 1
    return found


def test_each_entrance_either_admits_a_new_id_or_matches_a_held_one() -> None:
    found = calls_of(QUESTIONS)
    assert found == QUESTIONS
    asks = {"admits": set(found["self._admit"]), "matches": set(found["self._match"])}
    listed = {
        question: {call.split()[1] for call, (_, reason) in CALLS.items() if reason == question}
        for question in asks
    }
    assert asks == listed
    assert not asks["admits"] & asks["matches"]


#: One path from an acceptance to its record. Function -> how often it makes each call.
ACCEPTANCE = {
    # One builder gathers every fact, from a create's reply or a saved receipt and its read.
    "Acceptance": {"GeminiEvents._acceptance": 1},
    "self._accepting_model": {"GeminiEvents._acceptance": 1},
    "self._sent_digests": {"GeminiEvents._acceptance": 1},
    "self._acceptance": {"GeminiEvents._send": 1, "GeminiEvents._recovered": 1},
    "self._keep": {"GeminiEvents._send": 2},
    "self._accept": {"GeminiEvents._keep": 1},
    # What only the accepting process knows: saved before the receipt, and with the rest.
    "self._remember_first": {"GeminiEvents._send": 1},
    "self._remember": {"GeminiEvents._remember_first": 1, "GeminiEvents._accept": 1},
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
    assert calls_of(ACCEPTANCE) == ACCEPTANCE


def test_the_durable_facts_of_an_acceptance_have_one_writer() -> None:
    writers = Counter[str]()
    for path in sorted(SOURCE.glob("*.py")):
        for name, scope in scopes(ast.parse(path.read_text())):
            for node in ast.walk(scope):
                if (
                    isinstance(node, ast.Subscript)
                    and isinstance(node.ctx, ast.Store)
                    and isinstance(node.value, ast.Attribute)
                    and node.value.attr in ("interaction_models", "mount_echo_digests")
                ):
                    writers[f"{name} {node.value.attr}"] += 1
    assert writers == {
        "GeminiEvents._remember interaction_models": 1,
        "GeminiEvents._remember mount_echo_digests": 1,
    }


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
#: The longest new id we admit. An id we hold, or a request names, can be longer.
LONGEST = "i" * 512
REPLIES: dict[str, str | int | None | bytes] = {
    "equal": "i1",
    "other": "i2",
    "missing": None,
    "empty": "",
    # No request can name these: two resolve to another resource, one has no UTF-8.
    "dot": ".",
    "dots": "..",
    "surrogate": "\ud800",
    # A request can, but PostgreSQL can't store it.
    "nul": "i\x001",
    "longest": LONGEST,
    "too-long": LONGEST + "i",
    "unsafe": "id-dispatch-fixture-key",
    # A secret in an id we would refuse anyway is still named as one.
    "unsafe-long": "id-dispatch-fixture-key" + "i" * 512,
    "unsafe-nul": "id-dispatch-fixture-key\x00",
    "unsafe-surrogate": "id-dispatch-fixture-key\ud800",
    "too-deep": UNREADABLE,
    "unrenderable": "i1",
}
MALFORMED = "provider error: upstream (malformed_interaction)"
MISMATCH = "provider error: upstream (interaction_identity_mismatch)"
UNSAFE = "provider error: upstream (unsafe_identity)"
MALFORMED_ENVIRONMENT = "provider error: upstream (malformed_environment)"
REPLACED = "Gemini replaced the reused workspace."

RUNNING = ("i1", "e1", "running", False)
NO_ID = ("missing", "empty", "too-deep")
#: An id, but none we may record. Where one is held, it is only another one.
NOT_ADMITTED = ("dot", "dots", "surrogate", "nul", "too-long")
HOLDS_SECRET = ("unsafe", "unsafe-long", "unsafe-nul", "unsafe-surrogate")
#: question, entrances, reply ids -> the literal result
TABLE: list[tuple[str, tuple[str, ...], tuple[str, ...], Result]] = [
    ("admits", ("create",), ("equal",), Result("queued", [], ["accepted"], RUNNING)),
    (
        "admits",
        ("create",),
        (*NO_ID, *NOT_ADMITTED, *HOLDS_SECRET),
        Result("outcome_unknown", [], ["unknown"], (None, None, "idle", True)),
    ),
    # Readable JSON that the SDK can't render: the run is known, so it is saved by its id.
    (
        "admits",
        ("create",),
        ("unrenderable",),
        Result(MALFORMED, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "admits",
        ("create",),
        ("longest",),
        Result("queued", [], ["accepted"], (LONGEST, "e1", "running", False)),
    ),
    (
        "admits",
        ("environment",),
        ("equal", "unrenderable"),
        Result("made", [], [], (None, "i1", "idle", False)),
    ),
    (
        "admits",
        ("environment",),
        ("longest",),
        Result("made", [], [], (None, LONGEST, "idle", False)),
    ),
    (
        "admits",
        ("environment",),
        (*NO_ID, *NOT_ADMITTED),
        Result(MALFORMED_ENVIRONMENT, [], [], (None, None, "idle", False)),
    ),
    ("admits", ("environment",), HOLDS_SECRET, Result(UNSAFE, [], [], (None, None, "idle", False))),
    (
        "admits",
        ("self-hosted",),
        ("equal", "longest", "unrenderable"),
        Result("made", [], [], (None, None, "none", False)),
    ),
    (
        "admits",
        ("self-hosted",),
        (*NO_ID, *NOT_ADMITTED),
        Result(MALFORMED_ENVIRONMENT, [], [], (None, None, "none", False)),
    ),
    ("admits", ("self-hosted",), HOLDS_SECRET, Result(UNSAFE, [], [], (None, None, "none", False))),
    # The environment a run's create names, when its request named none.
    (
        "admits",
        ("create-environment",),
        ("equal",),
        Result("queued", [], ["accepted"], ("i1", "i1", "running", False)),
    ),
    (
        "admits",
        ("create-environment",),
        ("longest",),
        Result("queued", [], ["accepted"], ("i1", LONGEST, "running", False)),
    ),
    (
        "admits",
        ("create-environment",),
        ("missing",),
        Result("queued", [], ["accepted"], ("i1", None, "running", False)),
    ),
    # The run is known, so it is kept without the environment.
    (
        "admits",
        ("create-environment",),
        ("empty", *NOT_ADMITTED),
        Result(MALFORMED, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "admits",
        ("create-environment",),
        HOLDS_SECRET,
        Result(UNSAFE, [], ["accepted"], ("i1", None, "running", False)),
    ),
    # The environment a read names for a session that holds none. The run is the one asked
    # for and it was cancelled unbilled, so its hold is free whatever its environment is.
    (
        "admits",
        ("get-new-environment",),
        ("equal",),
        Result("idle", ["i1"], ["accepted"], ("i1", "i1", "idle", False)),
    ),
    (
        "admits",
        ("get-new-environment",),
        ("longest",),
        Result("idle", ["i1"], ["accepted"], ("i1", LONGEST, "idle", False)),
    ),
    (
        "admits",
        ("get-new-environment",),
        ("missing",),
        Result("idle", ["i1"], ["accepted"], ("i1", None, "idle", False)),
    ),
    (
        "admits",
        ("get-new-environment",),
        NOT_ADMITTED,
        Result(MALFORMED, ["i1"], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "admits",
        ("get-new-environment",),
        ("empty",),
        Result(MALFORMED, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "admits",
        ("get-new-environment",),
        HOLDS_SECRET,
        Result(UNSAFE, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "matches",
        ("get",),
        ("equal",),
        Result("idle", ["i1"], ["accepted"], ("i1", "e1", "idle", False)),
    ),
    ("matches", ("cancel",), ("equal",), Result("requested", ["i1"], ["accepted"], RUNNING)),
    (
        "matches",
        ("get", "cancel"),
        ("other", "longest", *NOT_ADMITTED),
        Result(MISMATCH, [], ["accepted"], RUNNING),
    ),
    (
        "matches",
        ("get", "cancel"),
        (*NO_ID, "unrenderable"),
        Result(MALFORMED, [], ["accepted"], RUNNING),
    ),
    ("matches", ("get", "cancel"), HOLDS_SECRET, Result(UNSAFE, [], ["accepted"], RUNNING)),
    # The environment a read names for a session that holds `i1`.
    (
        "matches",
        ("get-held-environment",),
        ("equal", "missing"),
        Result("idle", ["i1"], ["accepted"], ("i1", "i1", "idle", False)),
    ),
    # The same, when only the saved request names it: a self-hosted one, sent without a check.
    (
        "matches",
        ("get-requested-environment",),
        ("equal",),
        Result("idle", ["i1"], ["accepted"], ("i1", "i1", "idle", False)),
    ),
    (
        "matches",
        ("get-requested-environment",),
        ("missing",),
        Result("idle", ["i1"], ["accepted"], ("i1", None, "idle", False)),
    ),
    (
        "matches",
        ("get-requested-environment",),
        ("other", "longest", *NOT_ADMITTED),
        Result(REPLACED, ["i1"], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "matches",
        ("get-requested-environment",),
        ("empty",),
        Result(MALFORMED, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "matches",
        ("get-requested-environment",),
        HOLDS_SECRET,
        Result(UNSAFE, [], ["accepted"], ("i1", None, "running", False)),
    ),
    (
        "matches",
        ("get-held-environment",),
        ("other", "longest", *NOT_ADMITTED),
        Result(REPLACED, ["i1"], ["accepted"], ("i1", "i1", "running", False)),
    ),
    (
        "matches",
        ("get-held-environment",),
        ("empty",),
        Result(MALFORMED, [], ["accepted"], ("i1", "i1", "running", False)),
    ),
    (
        "matches",
        ("get-held-environment",),
        HOLDS_SECRET,
        Result(UNSAFE, [], ["accepted"], ("i1", "i1", "running", False)),
    ),
]
CELLS = [
    pytest.param(entrance, reply, result, id=f"{entrance}-{reply}")
    for _, entrances, replies, result in TABLE
    for entrance, reply in product(entrances, replies)
]


def test_the_table_covers_every_entrance() -> None:
    cells = Counter(
        question for question, entrances, replies, _ in TABLE for _ in product(entrances, replies)
    )
    assert len({cell.id for cell in CELLS}) == len(CELLS) == 131
    # 16 replies. "Other" needs a held id. The four environments inside a run's reply leave
    # out the two unreadable bodies, which are about the run.
    assert cells == {"admits": 3 * 15 + 2 * 13, "matches": 2 * 16 + 2 * 14}


def nested() -> JsonValue:
    """Readable JSON, too deep for the SDK's models to render."""
    value: JsonValue = []
    for _ in range(500):
        value = [value]
    return value


def scripted(entrance: str, reply: str) -> Object | bytes:
    value = reply_of(entrance, reply)
    # As the wire carries it: a lone surrogate exists only as an ASCII escape.
    return json.dumps(value).encode() if reply.endswith("surrogate") else value


def reply_of(entrance: str, reply: str) -> Object | bytes:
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
    creates = entrance.startswith("create")
    run = native(status="in_progress", steps=[]) if creates else run_reply()
    if entrance.endswith("-environment"):
        environment: Object = {} if named is None else {"environment_id": named}
        times = () if creates else ("created", "updated")
        kept = {k: v for k, v in run.items() if k not in ("environment_id", *times)}
        return {**kept, **environment}
    # A read has no time: this one is written before the create reply it must follow.
    dropped = {"id", "created", "updated"} if entrance == "get" else {"id"}
    return {**{k: v for k, v in run.items() if k not in dropped}, **ids}


@pytest.mark.parametrize(("entrance", "reply", "expected"), CELLS)
async def test_what_each_reply_id_does_at_each_entrance(
    entrance: str, reply: str, expected: Result
) -> None:
    edge, holds = Edge(), Holds()
    storage, state = MemoryStorage(), MemoryStateStore()
    script = scripted(entrance, reply)
    check = Check(edge)
    async with protected(edge, check) as sdk, protected(edge, None) as unchecked:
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
            if entrance == "get-requested-environment":
                plain, flash = (
                    GeminiManagedAgents(
                        transport, storage=storage, state_store=state, account_scope_id="project"
                    )
                    for transport in (unchecked, FlashTransport(unchecked, holds))
                )
                held_only_there = await self_hosted_session(plain, edge, "i1")
                edge.responses.append(
                    native(status="in_progress", steps=[], usage=None, environment_id=None)
                )
                await flash.events.send(SCOPE, held_only_there, (MESSAGE,), key="send")
                edge.reads["i1"] = script
                return (await ma.events.reconcile(SCOPE, held_only_there)).state
            agent = await agent_for(ma)
            if entrance == "environment":
                edge.environment = script
                await ma.sessions.create(SCOPE, session_spec(agent, allowed={}), key="session")
                return "made"
            session = await ma.sessions.create(SCOPE, session_spec(agent), key="session")
            held = {"get-new-environment": None, "get-held-environment": "i1"}.get(entrance, "e1")
            accepted = native(status="in_progress", steps=[], usage=None, environment_id=held)
            edge.responses.append(script if entrance.startswith("create") else accepted)
            sent = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
            if entrance.startswith("create"):
                return sent.status
            if entrance.startswith("get"):
                edge.reads["i1"] = script
                return (await ma.events.reconcile(SCOPE, session.ref)).state
            edge.cancel_replies["i1"] = script
            receipt = await ma.events.cancel(SCOPE, session.ref, turn_id="i1", key="cancel")
            return receipt.status

        try:
            answer = await run()
        except ProviderError as error:
            answer = str(error)
        except ContinuityLost as error:
            (answer,) = error.evidence
    if reply in (*NOT_ADMITTED, *HOLDS_SECRET):
        assert REPLIES[reply] not in [identity for _, identity, _ in check.objects]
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


class PathEdge(Edge):
    """Also keeps each request's path as it was sent."""

    def __init__(self) -> None:
        super().__init__()
        self.paths: list[str] = []

    def reply(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(f"{request.method} {request.url.raw_path.decode()}")
        return super().reply(request)


@pytest.mark.parametrize(
    ("id_", "segment", "admitted"),
    [
        pytest.param(LONGEST, LONGEST, True, id="512"),
        # Counted as sent: 2 + 85 x 6 characters.
        pytest.param("ii" + "é" * 85, "ii" + "%C3%A9" * 85, True, id="512-quoted"),
        pytest.param(LONGEST + "i", LONGEST + "i", False, id="513"),
        pytest.param("iii" + "é" * 85, "iii" + "%C3%A9" * 85, False, id="513-quoted"),
        pytest.param("i" * 32_769, "i" * 32_769, False, id="32769"),
    ],
)
@pytest.mark.parametrize("checked", [True, False])
async def test_every_admitted_id_can_be_sent_back(
    id_: str, segment: str, admitted: bool, checked: bool
) -> None:
    edge, storage = PathEdge(), MemoryStorage()
    async with protected(edge, Check(edge) if checked else None) as sdk:
        ma = GeminiManagedAgents(
            sdk, storage=storage, state_store=MemoryStateStore(), account_scope_id="project"
        )
        session = await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        edge.responses.append(native(id_, status="in_progress", environment_id=None))
        sent = await ma.events.send(SCOPE, session.ref, (MESSAGE,), key="send")
        edge.paths.clear()
        if checked and not admitted:
            assert sent.status == "outcome_unknown"
        else:
            assert (sent.status, sent.input_ids) == ("queued", (id_,))
            assert (await ma.events.reconcile(SCOPE, session.ref)).state == "running"
            await sdk.cancel(id_)
            assert edge.paths == [
                f"GET /v1beta/interactions/{segment}",
                f"POST /v1beta/interactions/{segment}/cancel",
            ]
        edge.paths.clear()
        edge.environment = {"id": id_}
        if checked and not admitted:
            with pytest.raises(ProviderError) as refused:
                await sdk.create_environment({"network": "disabled"})
            assert refused.value.native_code == "malformed_environment"
            return
        made = await sdk.create_environment({"network": "disabled"})
        with dispatching(DispatchFacts("session", made, None)):
            await sdk.upload_archive(made, "skills", b"archive", overwrite=True)
        put = edge.paths[-1].split("?")[0]
        assert put == f"PUT /upload/v1beta/environments/{segment}/files/skills/"


@pytest.mark.parametrize("held", ["i" * 32_769, "i\x001"], ids=["32769", "nul"])
@pytest.mark.parametrize("kind", ["interaction", "environment"])
@pytest.mark.parametrize("then", ["read", "cancel", "recovery"])
async def test_a_run_recorded_without_a_check_goes_on_with_one(
    then: str, kind: str, held: str
) -> None:
    edge, storage, state = Edge(), MemoryStorage(), HeldStateStore()
    check = Check(edge)
    run, environment = (held, "e1") if kind == "interaction" else ("i1", held)

    def reply(id_: str, status: str) -> Object:
        return native(id_, status=status, environment_id=environment)

    def agents(sdk: SDKTransport) -> GeminiManagedAgents:
        flash = FlashTransport(sdk, Holds())
        return GeminiManagedAgents(
            flash,
            storage=storage,
            state_store=state,
            account_scope_id="project",
            model_for_interaction=flash.model_for_interaction,
        )

    async with protected(edge, None) as before, protected(edge, check) as after:
        ma = agents(before)
        session = (
            await ma.sessions.create(SCOPE, session_spec(await agent_for(ma)), key="session")
        ).ref
        edge.responses.append(reply(run, "in_progress"))
        if then == "recovery":
            await lose_the_save(ma, state, session)
        else:
            state.release.set()
            await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
        # A new process, with checks on: the provider names the ids we hold.
        ma = agents(after)
        if then == "cancel":
            edge.cancel_replies[run] = {**run_reply(run), "environment_id": environment}
            stop = await ma.events.cancel(SCOPE, session, turn_id=run, key="cancel")
            assert (stop.status, edge.cancels) == ("requested", [run])
        edge.reads[run] = reply(run, "cancelled" if then == "cancel" else "completed")
        if then == "recovery":
            if kind == "environment":
                # The save that would have kept it was lost, so we hold none: it is new.
                with pytest.raises(ProviderError) as refused:
                    await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
                assert str(refused.value) == MALFORMED
                return
            sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert (sent.status, sent.turn_id) == ("queued", run)
        assert (await ma.events.reconcile(SCOPE, session)).state == "idle"
        edge.responses.append(reply("i2", "in_progress"))
        sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="next")
        assert (sent.status, sent.turn_id) == ("queued", "i2")
    async with storage.read() as records:
        record = records.sessions[session.id]
    assert (record.current, record.environment_id, record.session.state) == (
        "i2",
        environment,
        "running",
    )
    asked = json.loads(edge.posts[-1])
    assert (asked["previous_interaction_id"], asked["environment"]) == (run, environment)
    # The environment was held, so only the new run is reported.
    assert [(kind, identity) for kind, identity, _ in check.objects] == [("interaction", "i2")]


@pytest.mark.parametrize("then", ["read", "recovery"])
@pytest.mark.parametrize("named", ["held", "none", "other"])
async def test_an_environment_only_the_saved_request_names_is_held(then: str, named: str) -> None:
    held = "e" * 513
    environment = {"held": held, "none": None, "other": "f" * 513}[named]
    edge, storage, state = Edge(), MemoryStorage(), HeldStateStore()
    check = Check(edge)

    def agents(sdk: SDKTransport) -> GeminiManagedAgents:
        return GeminiManagedAgents(
            sdk,
            storage=storage,
            state_store=state,
            account_scope_id="project",
            # A plain transport has no lookup of its own.
            model_for_interaction=lambda _: ModelRef(provider="gemini", id="gemini-3.8-flash"),
        )

    async def saved() -> tuple[str | None, str | None, str]:
        async with storage.read() as records:
            record = records.sessions[session.id]
        return record.current, record.environment_id, record.session.state

    async with protected(edge, None) as before, protected(edge, check) as after:
        ma = agents(before)
        session = await self_hosted_session(ma, edge, held)
        edge.responses.append(native(status="in_progress", environment_id=None))
        if then == "recovery":
            await lose_the_save(ma, state, session)
            assert await saved() == (None, None, "idle")
        else:
            state.release.set()
            await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
            assert await saved() == ("i1", None, "running")
        assert json.loads(edge.posts[0])["environment"] == held
        ma = agents(after)
        edge.reads["i1"] = native(status="completed", environment_id=environment)

        async def look() -> None:
            if then == "recovery":
                sent = await ma.events.send(SCOPE, session, (MESSAGE,), key="send")
                assert (sent.status, sent.turn_id) == ("queued", "i1")
            assert (await ma.events.reconcile(SCOPE, session)).state == "idle"

        if named == "other":
            with pytest.raises(ContinuityLost) as lost:
                await look()
            assert lost.value.evidence == (REPLACED,)
            unchanged = ("i1", None, "running") if then == "read" else (None, None, "idle")
            assert await saved() == unchanged
            assert len(edge.posts) == 1
            return
        await look()
        # A recovery records what the request named; a read, only what its reply named.
        recorded = None if (then, named) == ("read", "none") else held
        assert await saved() == ("i1", recorded, "idle")
        edge.responses.append(native("i2", status="in_progress", environment_id=held))
        assert (await ma.events.send(SCOPE, session, (MESSAGE,), key="next")).status == "queued"
        assert json.loads(edge.posts[1])["environment"] == held
        assert await saved() == ("i2", held, "running")
    # The environment was held all along, so it is never reported as made.
    assert [(kind, identity) for kind, identity, _ in check.objects] == [("interaction", "i2")]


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
