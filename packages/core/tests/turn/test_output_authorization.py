"""Progress-render cancellation must not suppress the final authorization check."""

import ast
import asyncio
import inspect
import sys
import textwrap
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, get_args

import pytest
from daimon.core.turn import run
from daimon.core.turn.admission import decide_next_input, decide_who_may
from daimon.core.turn.errors import (
    REASON_KINDS,
    AdmissionDenialReason,
    AdmissionDenied,
    DmSourceSealedError,
    SessionBusyError,
)
from daimon.core.turn.output import WITHHOLDS_ANSWER, OutputAuthorization, Question


@pytest.mark.parametrize("revoked", [False, True])
async def test_cancelled_progress_rechecks_access_for_final_delivery(revoked):
    started = asyncio.Event()
    finish = asyncio.Event()
    calls = 0

    async def authorize():
        nonlocal calls
        calls += 1
        started.set()
        await finish.wait()
        if revoked:
            raise AdmissionDenied(reason="invoker_not_allowed", detail="audience_contained")

    gate = OutputAuthorization(authorize)
    progress = asyncio.create_task(gate.check())
    await started.wait()
    progress.cancel()
    with pytest.raises(asyncio.CancelledError):
        await progress
    assert not gate.failed
    finish.set()
    if revoked:
        with pytest.raises(AdmissionDenied):
            await gate.check()
        assert gate.failed
        with pytest.raises(AdmissionDenied) as again:
            await gate.check()
        assert calls == 2  # A proved denial remains latched.
        # ...with its reason and detail, so the turn's end names the real cause.
        assert (again.value.reason, again.value.detail) == (
            "invoker_not_allowed",
            "audience_contained",
        )
        gate.close()
        assert gate.refusal is not None, "close keeps the refusal it already had"
    else:
        await gate.check()
        assert calls == 2
        assert not gate.failed


async def test_watch_progress_ticks_skip_access_and_final_rechecks():
    from unittest.mock import AsyncMock

    from daimon.core.turn.run import _DeferredFailureLifecycle
    from daimon.core.turn.state import TurnState

    inner = AsyncMock()
    authorize = AsyncMock()
    lifecycle = _DeferredFailureLifecycle(inner=inner, authorize_final=authorize)
    state = TurnState()
    for _ in range(10):
        await lifecycle.on_render(state)
    authorize.assert_not_awaited()
    inner.on_render.assert_not_awaited()
    await lifecycle.on_terminal_success(state)
    authorize.assert_awaited_once()
    inner.on_terminal_success.assert_awaited_once_with(state)


@pytest.mark.parametrize("ending", ["success", "failure"])
@pytest.mark.parametrize("denied", [False, True])
async def test_refused_watch_final_is_logged_and_cleaned_up(ending, denied, monkeypatch):
    from unittest.mock import AsyncMock

    from daimon.core.turn.run import _DeferredFailureLifecycle
    from daimon.core.turn.state import TurnState
    from structlog.testing import capture_logs

    inner = AsyncMock()
    error = AdmissionDenied(reason="invoker_not_allowed") if denied else OSError("connection reset")
    authorize = AsyncMock(side_effect=error)
    sleep = AsyncMock()
    monkeypatch.setattr("daimon.core.turn.run.asyncio.sleep", sleep)
    lifecycle = _DeferredFailureLifecycle(inner=inner, authorize_final=authorize)
    with capture_logs() as logs:
        if ending == "success":
            await lifecycle.on_terminal_success(TurnState())
        else:
            await lifecycle.on_terminal_failure(TurnState(), RuntimeError("model failed"))
            await lifecycle.flush_held_failure()
    inner.on_terminal_success.assert_not_awaited()
    inner.on_terminal_failure.assert_not_awaited()
    inner.on_output_refused.assert_awaited_once()
    assert authorize.await_count == (1 if denied else 3)
    assert [call.args[0] for call in sleep.await_args_list] == ([] if denied else [1, 2])
    assert logs == [
        {
            "event": "turn.final_output_refused",
            "error_type": type(error).__name__,
            "log_level": "warning",
        }
    ]


@pytest.mark.parametrize("ending", ["success", "failure"])
async def test_transient_final_check_retries_and_delivers(ending, monkeypatch):
    from unittest.mock import AsyncMock

    from daimon.core.turn.run import _DeferredFailureLifecycle
    from daimon.core.turn.state import TurnState

    inner = AsyncMock()
    authorize = AsyncMock(side_effect=[OSError("connection reset"), None])
    sleep = AsyncMock()
    monkeypatch.setattr("daimon.core.turn.run.asyncio.sleep", sleep)
    lifecycle = _DeferredFailureLifecycle(inner=inner, authorize_final=authorize)
    state = TurnState()
    if ending == "success":
        await lifecycle.on_terminal_success(state)
        inner.on_terminal_success.assert_awaited_once_with(state)
    else:
        error = RuntimeError("model failed")
        await lifecycle.on_terminal_failure(state, error)
        await lifecycle.flush_held_failure()
        inner.on_terminal_failure.assert_awaited_once_with(state, error)
    assert authorize.await_count == 2
    sleep.assert_awaited_once_with(1)
    inner.on_output_refused.assert_not_awaited()


@pytest.mark.parametrize("ending", ["success", "failure"])
async def test_inner_terminal_transient_error_is_logged_and_cleaned_up(ending):
    from unittest.mock import AsyncMock

    from daimon.core.turn.run import _DeferredFailureLifecycle
    from daimon.core.turn.state import TurnState
    from structlog.testing import capture_logs

    inner = AsyncMock()
    hook = inner.on_terminal_success if ending == "success" else inner.on_terminal_failure
    hook.side_effect = OSError("connection reset between chunks")
    authorize = AsyncMock()
    lifecycle = _DeferredFailureLifecycle(inner=inner, authorize_final=authorize)
    with capture_logs() as logs:
        if ending == "success":
            await lifecycle.on_terminal_success(TurnState())
        else:
            await lifecycle.on_terminal_failure(TurnState(), RuntimeError("model failed"))
            await lifecycle.flush_held_failure()
    authorize.assert_awaited_once()
    hook.assert_awaited_once()
    inner.on_output_refused.assert_awaited_once()
    assert logs == [
        {"event": "turn.final_output_refused", "error_type": "OSError", "log_level": "warning"}
    ]


@pytest.mark.parametrize("ending", ["success", "failure"])
@pytest.mark.parametrize(
    ("raised", "asking", "withheld", "termination"),
    [
        (None, "access", False, "completed"),
        (AdmissionDenied(reason="balance_depleted"), "money", False, "completed"),
        (OSError("the budget could not be read"), "money", False, "completed"),
        (
            SessionBusyError(pending_reasons=("seal",), retry_after=datetime.now(UTC)),
            "session",
            False,
            "completed",
        ),
        (AdmissionDenied(reason="backend_unsupported"), "session", False, "completed"),
        (OSError("a session setting could not be read"), "session", False, "completed"),
        (AdmissionDenied(reason="invoker_not_allowed"), "access", True, "admission_denied"),
        (AdmissionDenied(reason="membership_unavailable"), "access", True, "admission_denied"),
        (DmSourceSealedError("dm_source_limited"), "access", True, "unknown"),
        (OSError("the room could not be read"), "access", True, "unknown"),
        (OSError("the watch could not be read"), "turn", True, "unknown"),
    ],
)
async def test_the_outcome_holds_an_answer_only_when_access_did_not_withhold_it(
    ending: str,
    raised: Exception | None,
    asking: Question,
    withheld: bool,
    termination: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Every reader of a finished turn's state takes its text and files from `content`."""
    from unittest.mock import AsyncMock

    from daimon.core.errors import TurnError
    from daimon.core.turn.output import LastCheck
    from daimon.core.turn.run import _DeferredFailureLifecycle
    from daimon.core.turn.state import TextBlock, TurnState
    from daimon.core.turn.termination import TerminationReason

    check = AsyncMock(side_effect=raised)
    lifecycle = _DeferredFailureLifecycle(
        inner=AsyncMock(),
        authorize_final=check,
        last_check=LastCheck(asking),
    )
    answer = [TextBlock(kind="text", text="secret rows")]
    with monkeypatch.context() as quick:
        quick.setattr("daimon.core.turn.output.FINAL_CHECK_RETRY_S", (0.0, 0.0))
        if ending == "success":
            state = TurnState(content=answer, termination=TerminationReason.COMPLETED)
            await lifecycle.on_terminal_success(state)
        else:
            error = TurnError(kind="upstream")
            state = TurnState(content=answer, error=error, termination=TerminationReason.UPSTREAM)
            await lifecycle.on_terminal_failure(state, error)
            await lifecycle.flush_held_failure()
            termination = "upstream"
            withheld = False  # It has no answer to withhold.
    check.assert_awaited()
    outcome = lifecycle.outcome(state)
    assert outcome.content == ([] if withheld else answer)
    assert (outcome.error, outcome.termination) == (state.error, termination)
    assert lifecycle.refusal is (raised if withheld else None)


def test_every_reason_says_what_it_is_about() -> None:
    assert set(REASON_KINDS) == set(get_args(AdmissionDenialReason))
    kinds = {
        kind: {reason for reason, of in REASON_KINDS.items() if of == kind}
        for kind in ("money", "setup")
    }
    assert kinds == {
        "money": {
            "balance_depleted",
            "cap_exceeded",
            "channel_budget_exceeded",
            "allowance_exhausted",
            "provider_hold_cap_reached",
            "provider_daily_cap_reached",
            "provider_daily_ceiling_reached",
            "provider_price_unavailable",
        },
        "setup": {"backend_unsupported", "provider_setup_pending", "private_job_unconfirmed"},
    }, "every other reason is about who may have the answer"


def _refusals(start: Callable[..., object]) -> tuple[set[str], set[tuple[str, str]], set[str]]:
    """What `start` can refuse for, from its source and that of every product function it calls
    by name: the reasons written out, each place whose reason is worked out at run time, and the
    names of those functions. A method, or a function imported inside another, is not followed."""
    reasons: set[str] = set()
    worked_out: set[tuple[str, str]] = set()
    seen: set[object] = set()
    todo: list[Any] = [inspect.unwrap(start)]
    while todo:
        function = todo.pop()
        if function in seen:
            continue
        seen.add(function)
        known = vars(sys.modules[function.__module__])
        for node in ast.walk(ast.parse(textwrap.dedent(inspect.getsource(function)))):
            if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)):
                continue
            called = known.get(node.func.id)
            if called is AdmissionDenied:
                (reason,) = [word.value for word in node.keywords if word.arg == "reason"]
                either = [reason.body, reason.orelse] if isinstance(reason, ast.IfExp) else [reason]
                for one in either:
                    if isinstance(one, ast.Constant):
                        reasons.add(str(one.value))
                    else:
                        worked_out.add((function.__name__, ast.unparse(one)))
            elif inspect.isfunction(called):
                called = inspect.unwrap(called)
                if called.__module__.startswith("daimon."):
                    todo.append(called)
    return reasons, worked_out, {function.__name__ for function in seen}  # pyright: ignore[reportAttributeAccessIssue]


def test_who_may_and_the_next_input_refuse_for_their_own_reasons() -> None:
    """A last check withholds an answer for anything `decide_who_may` raises and for nothing
    `decide_next_input` raises, so neither may hold a decision of the other's."""
    reasons, worked_out, asked = _refusals(decide_who_may)
    assert reasons == {"invoker_not_allowed", "own_agents_only", "runs_elsewhere", "writers_none"}
    assert worked_out == {
        # `client_requester`, all `private_turn_hold` names.
        ("_tightened_hold", "refusal"),
        # `membership_unavailable` or `invoker_not_allowed`.
        ("decide_who_may", "membership_refusal(subject, principal_platform=principal_platform)"),
        # `own_agents_only` or `invoker_not_allowed`, by the condition above it.
        ("_require_agent_action", "decision.reason"),
    }
    named = {"client_requester", "membership_unavailable"}
    assert {REASON_KINDS[reason] for reason in (*reasons, *named)} == {"who_may"}  # type: ignore[index]

    reasons, worked_out, prepared = _refusals(decide_next_input)
    assert (reasons, worked_out) == ({"backend_unsupported"}, set())
    settings = {
        "_approval_gate_for",
        "_dm_memory_read_only",
        "check_backend",
        "configured_providers",
        "daimon_rule_tools_for",
    }
    assert settings <= prepared and not settings & asked


def _unmarked_steps(source: str) -> tuple[list[str], list[str]]:
    """The steps of `authorize_watch` in `source` with no mark of their own, and the marks. A
    step is a statement, or the condition of an `if`, that calls, awaits or raises anything.
    Asking for the room's Space is no step of this check, marked or not."""
    (function,) = [
        node
        for node in ast.walk(ast.parse(textwrap.dedent(source)))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "authorize_watch"
    ]

    def mark(node: ast.stmt | None) -> str | None:
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "check.asking":
            return str(ast.literal_eval(node.value))
        return None

    def asks(node: ast.AST, before: ast.stmt | None) -> None:
        parts = list(ast.walk(node))
        space = any(isinstance(part, ast.keyword) and part.arg == "space" for part in parts)
        if space or (
            mark(before) is None
            and any(isinstance(part, (ast.Await, ast.Call, ast.Raise)) for part in parts)
        ):
            unmarked.append(ast.unparse(node))

    def steps(body: list[ast.stmt]) -> None:
        for before, node in zip([None, *body], body, strict=False):
            if mark(node) is not None:
                marks.append(str(mark(node)))
            elif isinstance(node, ast.If):
                asks(node.test, before)
                steps(node.body)
                steps(node.orelse)
            elif ast.unparse(node) != "check = last_check or LastCheck()":
                asks(node, before)

    marks: list[str] = []
    unmarked: list[str] = []
    steps(function.body)
    return unmarked, marks


@pytest.mark.parametrize(
    ("before", "planted", "found"),
    [
        ('check.asking = "money"\n', "await other()\n        ", "await other()"),
        ('check.asking = "money"\n', "allowed = other()\n        ", "allowed = other()"),
        (
            "if before_send is not None:\n            check",
            "if await other():\n            return\n        ",
            "await other()",
        ),
        (
            "if before_send is not None:\n            check",
            "if other():\n            return\n        ",
            "other()",
        ),
    ],
    ids=["awaited", "assigned", "awaited_condition", "condition"],
)
def test_a_step_of_a_watchs_last_check_without_a_mark_is_found(
    before: str, planted: str, found: str
) -> None:
    source = inspect.getsource(run.run_prepared_turn_impl)
    assert source.count(before) == 1
    assert _unmarked_steps(source.replace(before, planted + before))[0] == [found]


def test_every_step_of_a_watchs_last_check_says_what_it_asks() -> None:
    """A step added without its own mark would be read as the question before it."""
    source = inspect.getsource(run.run_prepared_turn_impl)
    assert _unmarked_steps(source) == (
        [],
        ["turn", "access", "session", "session", "money", "access"],
    )
    assert WITHHOLDS_ANSWER == {"turn": True, "access": True, "session": False, "money": False}
    asked = "await decide_who_may(deps, admission, fresh=last_check is not None)"
    assert source.count(asked) == 1
    spaced = source.replace(asked, "await decide_who_may(deps, admission, space=space)")
    assert _unmarked_steps(spaced)[0] == [
        "who = await decide_who_may(deps, admission, space=space)"
    ], "the Space of a room says nothing of who may have an answer"
