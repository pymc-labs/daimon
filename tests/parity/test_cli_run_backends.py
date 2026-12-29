"""`daimon run` answers an agent on Claude and one on another provider alike.

One turn runs on a Claude session and on a self-hosted conversation, ending well and in
an error. The same NDJSON terminal line and the same exit code come out, and both turns
are exempt as `cli-operator-run`: nobody is charged for an operator's run.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
import structlog
from daimon.adapters.cli.run import chat, command
from daimon.adapters.cli.runtime import CliRuntime
from daimon.core.agent_chat_turns import conversation_of
from daimon.core.errors import TurnError
from daimon.core.turn.state import TurnState
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma_models import ma_session
from rich.console import Console
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from packages.adapters.cli.tests.chat_world import build_world
from packages.adapters.cli.tests.harness import build_cli_runtime


@pytest.fixture(autouse=True)
def _reset_structlog() -> Any:
    """`sessions create` binds structlog to this test's captured stderr; unbind it after."""
    structlog.reset_defaults()
    yield
    structlog.reset_defaults()


def _terminals(out: str) -> list[dict[str, Any]]:
    lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    return [line for line in lines if line["kind"] == "terminal"]


@pytest.mark.parametrize("outcome", [None, "error"])
async def test_a_run_ends_alike_on_a_claude_session_and_a_self_hosted_conversation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    outcome: str | None,
) -> None:
    await make_tenant(db_session, platform="cli", workspace_id="local")
    await db_session.commit()

    def runtime(client: Any) -> CliRuntime:
        return build_cli_runtime(db_session_factory, anthropic=client)

    world, rt, _, _ = await build_world(db_session, db_session_factory, runtime, monkeypatch)
    world.outcome = outcome

    billed: list[Any] = []

    async def claude_turn(**kwargs: Any) -> TurnState:
        billed.append(kwargs["billing"])
        lifecycle = kwargs["lifecycle"]
        if outcome is None:
            await lifecycle.on_terminal_success(TurnState())
            return TurnState()
        error = TurnError(kind="upstream", message="boom")
        await lifecycle.on_terminal_failure(TurnState(error=error), error)
        return TurnState(error=error)

    monkeypatch.setattr(command, "run_turn", claude_turn)
    claude_code = await command.run_conversation(
        rt=rt,
        session_id="sesn_1",
        user_message="hi",
        snapshot=ma_session(id="sesn_1", agent_id="ag_helper"),
    )
    claude = _terminals(capsys.readouterr().out)

    from daimon.adapters.cli.commands.sessions import sessions_create

    await sessions_create(
        rt=rt, console=Console(), agent_flag=None, environment_flag=None, as_json=True
    )
    handle = json.loads(capsys.readouterr().out)["session_id"]
    conversation_id = conversation_of(handle)
    assert conversation_id is not None
    chat_code = await chat.run_conversation(rt, conversation_id=conversation_id, user_message="hi")
    chatted = _terminals(capsys.readouterr().out)

    assert chat_code == claude_code == (0 if outcome is None else 1), "the same exit code"
    assert [t["status"] for t in chatted] == [t["status"] for t in claude], "the same terminal"
    assert [set(t) for t in chatted] == [set(t) for t in claude], "the same fields"
    assert [b.reason for b in billed] == ["cli-operator-run"]
    assert {a["billing_exempt"] for a in world.admitted} == {"cli-operator-run"}, (
        "the self-hosted conversation is exempt for the same reason, at creation and each turn"
    )
