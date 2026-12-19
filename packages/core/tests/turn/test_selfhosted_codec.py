"""Self-hosted neutral events use the existing host reducers without provider I/O."""

from datetime import UTC, datetime
from functools import partial

import pytest
from daimon.core.turn import hosted_codec
from mux.contracts.events import Event, NativeProvenance, RequiredAction, RequiresActionPayload
from mux.errors import ScopeViolation

display_batch = partial(hosted_codec.display_batch, codec=hosted_codec.SELFHOSTED)
tool_display_id = hosted_codec.SELFHOSTED.tool_display_id


def event(type_, payload, provider="selfhosted"):
    return Event(
        id="event",
        session_id="session",
        sequence=1,
        type=type_,
        turn_id="turn",
        authority="record",
        observed_at=datetime.now(UTC),
        payload=payload,
        native=NativeProvenance(provider=provider, api_revision="daimon-harness/0"),
    )


def test_tool_confirmation_displays_exact_tool_input_and_recoverable_identity():
    value = event(
        "session.requires_action",
        RequiresActionPayload(
            actions=(
                RequiredAction(
                    id="approval",
                    kind="tool_confirmation",
                    call_id="call",
                    payload={"name": "bash", "input": {"command": "echo hi"}},
                ),
            )
        ).model_dump(mode="json"),
    )
    tool, pause = display_batch(value, session_id="session")
    assert tool.type == "agent.tool_use"
    assert tool.id == tool_display_id("call")
    assert tool.name == "bash"
    assert tool.input == {"command": "echo hi"}
    assert tool.evaluated_permission == "ask"
    assert pause.type == "session.status_idle"
    assert pause.stop_reason.type == "requires_action"
    assert pause.stop_reason.event_ids == [tool.id]


def test_usage_failure_remains_neutral_and_terminal_drives_error_path():
    value = event(
        "session.error",
        {"category": "upstream", "retry_status": "terminal", "native_code": "usage_unavailable"},
    )
    assert display_batch(value, session_id="session") == ()


def test_foreign_provider_is_refused():
    value = event("session.status_running", {"root_turn_id": "turn"}, provider="openai")
    with pytest.raises(ScopeViolation):
        display_batch(value, session_id="session")


@pytest.mark.parametrize("authority", ["record", "reconciled"])
def test_mcp_confirmation_preserves_server_and_denied_tool(authority):
    from daimon.core.tool_safety import ToolSafetyPolicy, decide_tool_call
    from daimon.core.turn.approvals import tool_calls_for
    from daimon.core.turn.reducers import apply
    from daimon.core.turn.state import TurnState

    value = event(
        "session.requires_action",
        RequiresActionPayload(
            actions=(
                RequiredAction(
                    id="approval",
                    kind="tool_confirmation",
                    call_id="call",
                    payload={"name": "reports/delete_report", "input": {"id": "report"}},
                ),
            )
        ).model_dump(mode="json"),
    ).model_copy(update={"authority": authority})
    tool, pause = display_batch(value, session_id="session")
    assert tool.type == "agent.mcp_tool_use"
    assert tool.mcp_server_name == "reports"
    assert tool.name == "delete_report"
    state = apply(TurnState(), tool)
    (call,) = tool_calls_for(state, [tool.id])
    verdict = decide_tool_call(
        ToolSafetyPolicy(enabled=True, denied=("reports/delete_report",)), call, attended=True
    )
    assert verdict.outcome == "deny"
    assert decide_tool_call(ToolSafetyPolicy(enabled=True), call, attended=True).outcome == "ask"


@pytest.mark.parametrize("name,executor", [("write", "agent"), ("reports/write", "mcp")])
@pytest.mark.parametrize("approval_first", [False, True])
def test_approval_execution_and_result_update_one_call_block(name, executor, approval_first):
    from daimon.core.turn.reducers import apply
    from daimon.core.turn.state import ToolUseBlock, TurnState

    approval = event(
        "session.requires_action",
        RequiresActionPayload(
            actions=(
                RequiredAction(
                    id="approval-id",
                    kind="tool_confirmation",
                    call_id="call-id",
                    payload={"name": name, "input": {"path": "result.txt"}},
                ),
            )
        ).model_dump(mode="json"),
    )
    execution = event(
        "agent.tool_use",
        {
            "call_id": "call-id",
            "tool_name": name,
            "input": {"path": "result.txt"},
            "executor": executor,
        },
    )
    result = event(
        "agent.tool_result",
        {"call_id": "call-id", "content": [{"type": "text", "text": "written"}], "is_error": False},
    )
    state = TurnState()
    ordered = (approval, execution) if approval_first else (execution, approval)
    for value in (*ordered, result):
        for display in display_batch(value, session_id="session"):
            state = apply(state, display)
    blocks = [block for block in state.content if isinstance(block, ToolUseBlock)]
    assert len(blocks) == 1
    assert blocks[0].id == tool_display_id("call-id")
    assert blocks[0].status == "complete"
    assert blocks[0].evaluated_permission == "ask"
    assert blocks[0].result_content and blocks[0].result_content[0].text == "written"


def test_checkpoint_warning_displays_one_stable_nonterminal_notice():
    value = event("native.selfhosted.checkpoint_warning", {"message": "not durable"})
    (notice,) = display_batch(value, session_id="session")
    assert notice.type == "agent.message"
    assert notice.content[0].text == "Recent messages and files may be lost after a restart."
    replay = value.model_copy(update={"id": "later-warning", "turn_id": "later-turn"})
    (repeated,) = display_batch(replay, session_id="session")
    assert repeated.id == notice.id  # Existing display reducers replace by id.


@pytest.mark.parametrize(("asked", "restarted"), [(False, False), (True, False), (False, True)])
async def test_a_root_the_harness_interrupted_unasked_fails_live_and_on_replay(asked, restarted):
    """A harness restart ends the root interrupted: the reply fails with the usual notice,
    live and on replay. Only a stop Daimon asked for (`interrupt`) reads as stopped, and a
    stop asked before a restart is read back from its durable cancel."""
    from types import SimpleNamespace
    from typing import Any, cast

    from daimon.core.turn.driver import InterruptedDuringRecovery
    from daimon.core.turn.hosted_io import SelfHostedTurnIO
    from mux.contracts.ids import ResourceRef, Scope
    from mux.errors import ProviderError

    ended = event(
        "session.turn_ended",
        {"root_turn_id": "turn", "outcome": "interrupted", "native_reason": "process_interrupted"},
    )
    session = ResourceRef(
        id="session",
        kind="session",
        provider="selfhosted",
        account_scope_id="t",
        tenant_id="t",
        account_id="a",
    )

    class Events:
        async def list(self, scope, ref, *, page):
            return SimpleNamespace(data=[ended], has_more=False, next_cursor=None)

        async def reconcile(self, scope, ref):
            return SimpleNamespace(session=session)

    class Journal:
        async def record(self, ref, value, *, source_key=None):
            pass

        async def cancel_asked(self, ref):
            return restarted

    def turn_io() -> SelfHostedTurnIO:
        backend = SimpleNamespace(
            events=Events(), capabilities=lambda: SimpleNamespace(profile_id="selfhosted.loop")
        )
        io = SelfHostedTurnIO(
            cast(Any, backend),
            Scope(tenant_id="t", account_id="a", principal_id="p", authorization_id="z"),
            session,
            persistence=cast(Any, Journal()),
            root_turn_id="turn",
        )
        io._stop_asked = asked  # what `interrupt` sets first
        return io

    if asked or restarted:
        if asked:
            (frame,) = turn_io()._frames(ended)
            assert frame.native is not None and frame.native.type == "session.status_idle"
        with pytest.raises(InterruptedDuringRecovery):
            await turn_io().replay()
        return
    with pytest.raises(ProviderError) as live:
        turn_io()._frames(ended)
    with pytest.raises(ProviderError) as replayed:
        await turn_io().replay()
    assert live.value.native_code == replayed.value.native_code == "host_root_failed"
