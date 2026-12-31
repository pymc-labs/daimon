"""Contracts found by AST: `start_run` is the only way a run is created, preflight runs
before a run is created or a step spends, and what may end a running attempt is listed.
"""

from __future__ import annotations

import ast
from pathlib import Path

PACKAGES = Path(__file__).resolve().parents[3]
RUNS = PACKAGES / "core/daimon/core/workflows/runs.py"


def _functions(tree: ast.Module) -> dict[str, ast.AsyncFunctionDef | ast.FunctionDef]:
    return {n.name: n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}


def _called(node: ast.AST, name: str) -> list[int]:
    return [
        call.lineno
        for call in ast.walk(node)
        if isinstance(call, ast.Call)
        and (
            (isinstance(call.func, ast.Name) and call.func.id == name)
            or (isinstance(call.func, ast.Attribute) and call.func.attr == name)
        )
    ]


def test_start_run_is_the_only_run_creator() -> None:
    creators: set[str] = set()
    for path in PACKAGES.glob("**/daimon/**/*.py"):
        tree = ast.parse(path.read_text())
        for fn in ast.walk(tree):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if _called(fn, "create_run"):
                creators.add(f"{path.name}:{fn.name}:create_run")
            if _called(fn, "WorkflowRun"):
                creators.add(f"{path.name}:{fn.name}:WorkflowRun")
    assert creators == {
        "runs.py:start_run:create_run",
        "workflow_runs.py:create_run:WorkflowRun",
    }, f"runs are created only through start_run: {sorted(creators)}"


#: What may end a running attempt, and why a deciding step's recorded result is safe there.
ATTEMPT_ENDERS = {
    "runs.py:_settle_locked": "asks `_decided` first",
    "runs.py:_park": "asks `_decided` first",
    "runs.py:reclaim": "only an attempt with no saved session, whose brief was never sent",
    "runs.py:resume": "only a waiting step: a deciding step never asks",
    "runs.py:settle_from_child": "only a Workflow step",
    "runs.py:settle_from_post": "only a Post step",
    "runs.py:_apply": "the run ended, or a transition cancelled the step",
    "runs.py:_cancel_items": "the run ended, or its For each did",
    "workflow_runs.py:cancel_active_steps": "the run ended",
}


def _sets_attempt_status(fn: ast.AST) -> bool:
    """`update(WorkflowAttempt)....values(status=...)`."""
    return any(
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "values"
        and any(k.arg == "status" for k in call.keywords)
        and any(
            isinstance(arg, ast.Name) and arg.id == "WorkflowAttempt"
            for update in ast.walk(call.func)
            if isinstance(update, ast.Call) and _called(update, "update")
            for arg in update.args
        )
        for call in ast.walk(fn)
    )


def test_only_the_listed_functions_end_an_attempt_and_a_recorded_decision_comes_first() -> None:
    """A new one must say here what happens to a deciding step's recorded result."""
    enders: set[str] = set()
    for path in PACKAGES.glob("**/daimon/**/*.py"):
        text = path.read_text()
        if "finish_attempt" not in text and "WorkflowAttempt" not in text:
            continue
        for fn in ast.walk(ast.parse(text)):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if _called(fn, "finish_attempt") or _sets_attempt_status(fn):
                enders.add(f"{path.name}:{fn.name}")
    assert enders - {"workflow_runs.py:finish_attempt"} == set(ATTEMPT_ENDERS), f"{sorted(enders)}"
    fns = _functions(ast.parse(RUNS.read_text()))
    for name in ("_settle_locked", "_park"):
        decided, ends = _called(fns[name], "_decided"), _called(fns[name], "finish_attempt")
        assert decided and ends and max(decided) < min(ends), f"{name} asks `_decided` first"


#: What an agent step's worker writes that another worker of the step, a later step or the run
#: reads. `_event` writes in its caller's transaction, so its callers ask.
SHARED_WRITES = (
    "put_lane",
    "set_attempt_session",
    "save_files_before",
    "mark_send_intent",
    "save_call",
    "add_activity",
    "drop_unanswered",
    "add_proposal",
    "decide_proposals",
    "claim_send",
    "settle_proposal",
    "queue_updates",
    "append_events",
    "_event",
)
#: Those that do not ask themselves whether their claim still runs the step, and why.
UNASKED = {
    "agent_step.py:_event": "in its caller's transaction, which asks",
    "agent_step.py:_before": "in `_run`'s first transaction, which asks",
    "action_step.py:record_waived": "a change a waiver let out is on record whoever sent it",
    "action_step.py:record_created": "an Action step's own call, not an agent step's",
    "action_step.py:keep": "an Action step's own call, not an agent step's",
}


def _own(fn: ast.AST) -> list[ast.AST]:
    """`fn`'s nodes but for those of the functions inside it."""
    found: list[ast.AST] = []
    todo = list(ast.iter_child_nodes(fn))
    while todo:
        node = todo.pop()
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            found.append(node)
            todo += ast.iter_child_nodes(node)
    return found


def _own_calls(fn: ast.AST, *names: str) -> list[int]:
    """The lines at which `fn` itself calls one of `names`."""
    return [
        n.lineno
        for n in _own(fn)
        if isinstance(n, ast.Call)
        and (n.func.attr if isinstance(n.func, ast.Attribute) else ast.unparse(n.func)) in names
    ]


def _unasked(name: str, source: str) -> set[str]:
    """The functions with a shared write whose transaction did not ask `still_held` or
    `must_hold` before it."""
    found: set[str] = set()
    for fn in ast.walk(ast.parse(source)):
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        asked: set[int] = set()
        for block in _own(fn):
            if isinstance(block, ast.AsyncWith) and ".begin()" in ast.unparse(block.items[0]):
                first = min(_own_calls(block, "still_held", "must_hold"), default=None)
                writes = _own_calls(block, *SHARED_WRITES)
                asked |= {w for w in writes if first is not None and first < w}
        if set(_own_calls(fn, *SHARED_WRITES)) - asked:
            found.add(f"{name}:{fn.name}")
    return found


def test_an_agent_steps_worker_asks_if_its_claim_holds_before_each_shared_write() -> None:
    found: set[str] = set()
    for name in ("agent_step.py", "action_step.py"):
        found |= _unasked(name, (RUNS.parent / name).read_text())
    assert found == set(UNASKED), f"ask `still_held` first, or say here why not: {sorted(found)}"
    planted = """
async def closes(sm, work):
    async with sm.begin() as s:
        await workflow_runs.put_lane(s)

async def asks_late(sm, work):
    async with sm.begin() as s:
        await workflow_runs.set_attempt_session(s)
        await must_hold(s, work.step)

async def asks_elsewhere(sm, work):
    async with sm.begin() as s:
        await must_hold(s, work.step)
    async with sm.begin() as s:
        await workflow_runs.put_lane(s)
"""
    assert _unasked("x", planted) == {"x:closes", "x:asks_late", "x:asks_elsewhere"}


def test_only_an_agent_steps_guarded_functions_write_its_lane_and_session() -> None:
    callers: set[str] = set()
    for path in PACKAGES.glob("**/daimon/**/*.py"):
        text = path.read_text()
        if "put_lane" not in text and "set_attempt_session" not in text:
            continue
        for fn in ast.walk(ast.parse(text)):
            if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                for write in ("put_lane", "set_attempt_session"):
                    if _own_calls(fn, write):
                        callers.add(f"{path.name}:{fn.name}:{write}")
    assert callers == {
        "agent_step.py:on_session:put_lane",
        "agent_step.py:on_session:set_attempt_session",
        "agent_step.py:_close_lane:put_lane",
        # A code step's worker is found by its attempt, and it has no lane.
        "code_worker.py:__call__:set_attempt_session",
    }, f"{sorted(callers)}"


def test_preflight_runs_before_a_run_is_created_or_a_step_spends() -> None:
    fns = _functions(ast.parse(RUNS.read_text()))
    for name, spend in (("start_run", "create_run"), ("_execute", "executor")):
        checks, spends = _called(fns[name], "check"), _called(fns[name], spend)
        assert checks and spends and max(checks) < min(spends), f"{name} checks before {spend}"
    outer = fns["execute"]
    calls = [
        call
        for call in ast.walk(outer)
        if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
    ]
    assert [call.func.id for call in calls if call.func.id in {"_execute", "executor"}] == [
        "_execute"
    ], "execute reaches the executor only through the preflighted body"
    assert any(
        isinstance(node, ast.Await)
        and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name)
        and node.value.func.id == "_execute"
        for node in ast.walk(outer)
    ), "execute awaits the preflighted body"


def test_every_trigger_path_starts_runs_through_start_run_and_ingress_starts_none() -> None:
    callers: set[str] = set()
    for path in PACKAGES.glob("**/daimon/**/*.py"):
        for fn in ast.walk(ast.parse(path.read_text())):
            named = isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)) and fn.name
            if named and named != "start_run" and _called(fn, "start_run"):
                callers.add(f"{path.name}:{named}")
    assert callers == {
        "service.py:start",  # manual and test runs, from the web, MCP and chat cards
        "service.py:rerun",
        "triggers.py:_start_one",  # schedule slots, webhook deliveries, finished runs, mentions
        "triggers.py:start_called",  # call triggers
        "webhooks.py:replay",
        "workflows.py:run",  # the test helper in daimon.testing
    }, f"a new path that starts runs joins this list: {sorted(callers)}"


def test_every_manual_start_is_a_listed_path() -> None:
    callers: set[str] = set()
    for path in PACKAGES.glob("**/daimon/**/*.py"):
        for fn in ast.walk(ast.parse(path.read_text())):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for call in ast.walk(fn):
                func = isinstance(call, ast.Call) and call.func
                if (
                    isinstance(func, ast.Attribute)
                    and func.attr == "start"
                    and isinstance(func.value, ast.Name)
                    and func.value.id == "service"
                ):
                    callers.add(f"{path.name}:{fn.name}")
    assert callers == {
        "chat_cards.py:start_on_card",  # Run and Test run pressed on a chat card
        "workflows.py:_run_workflow_impl",  # the MCP run tool
        "workflows_ops.py:start_workflow",  # the CLI's `workflows start`
        "workflows.py:start",  # the web route
        "workflows.py:workflows_router",  # the route's enclosing router
    }, f"a new path that starts manual runs joins this list: {sorted(callers)}"


#: Session openers a workflow step reaches, and the keywords each must pass so the
#: session carries its run and step stamps and its usage settles to the run.
_STAMPED = {
    "run_turn": {"step", "usage_record_factory"},
    "record_turn_usage": {"workflow_run_id"},
    "source_metadata": {"MA_METADATA_KEY_WORKFLOW_RUN", "MA_METADATA_KEY_WORKFLOW_STEP"},
}
#: Deliberate gaps, each with its reason.
_UNSTAMPED: dict[str, str] = {}


def test_every_workflow_session_is_stamped_and_settles_through_usage_recording() -> None:
    found: dict[str, set[str]] = {}
    roots = ("core/daimon/core/workflows", "adapters/scheduler/daimon/adapters/scheduler/workflows")
    for path in (p for root in roots for p in sorted((PACKAGES / root).glob("*.py"))):
        for call in ast.walk(ast.parse(path.read_text())):
            if not isinstance(call, ast.Call):
                continue
            func = call.func
            name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", "")
            if name == "partial" and call.args and isinstance(call.args[0], ast.Name):
                name = call.args[0].id
            passed = {k.arg for k in call.keywords if k.arg}
            for kw in call.keywords:
                if kw.arg == "source_metadata" and isinstance(kw.value, ast.Dict):
                    name = "source_metadata"
                    passed = {k.id for k in kw.value.keys if isinstance(k, ast.Name)}
            if name in _STAMPED:
                found[f"{path.name}:{name}"] = passed
    assert set(found) == {
        "lane_turn.py:run_turn",
        "lane_turn.py:record_turn_usage",
        "code_worker.py:source_metadata",
        *_UNSTAMPED,
    }, f"a new session path: stamp it or list it with its reason: {sorted(found)}"
    for where, passed in found.items():
        if where not in _UNSTAMPED:
            missing = _STAMPED[where.split(":")[1]] - passed
            assert not missing, f"{where} passes no {sorted(missing)}"


#: Catch-alls outside a step's executor: posts, polls, trigger and ending loops, chat cards.
BOUNDARY_FILES = {
    "chat_cards.py",
    "delivery.py",
    "endings.py",
    "loops.py",
    "polls.py",
    "triggers.py",
}
#: lane_turn's DM read: a step with no DM claims still runs.
BOUNDARY_FUNCTIONS = {"lane_turn.py:_dm_channel"}


def _catches_all(handler: ast.ExceptHandler) -> bool:
    kinds = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
    return any(
        k is None or (isinstance(k, ast.Name) and k.id in ("Exception", "BaseException"))
        for k in kinds
    )


def test_every_step_catch_all_classifies_its_error() -> None:
    """D5: a step's error is read once, by `classify_step_error`, never retried or failed raw."""
    lanes = PACKAGES / "adapters/scheduler/daimon/adapters/scheduler/workflows"
    paths = [*RUNS.parent.glob("*.py"), *lanes.glob("*.py")]
    unclassified: list[str] = []
    boundaries: set[str] = set()
    for path in paths:
        if path.name in BOUNDARY_FILES:
            continue
        for fn in ast.walk(ast.parse(path.read_text())):
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            for handler in ast.walk(fn):
                if not isinstance(handler, ast.ExceptHandler) or not _catches_all(handler):
                    continue
                if f"{path.name}:{fn.name}" in BOUNDARY_FUNCTIONS:
                    boundaries.add(f"{path.name}:{fn.name}")
                elif not _called(handler, "classify_step_error"):
                    unclassified.append(f"{path.name}:{fn.name}:{handler.lineno}")
    assert not unclassified, unclassified
    assert boundaries == BOUNDARY_FUNCTIONS, "a stale boundary entry"
