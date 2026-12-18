"""Every chat path that holds a message behind a running reply offers it to that reply.

The rule is one core helper, `daimon.core.turn.steering`: a self-hosted reply takes a
message its own person sends while it runs, and a message it did not take starts the
next reply (`packages/core/tests/turn/test_steering.py`). Each arrival site offers the
message, each thread drain finishes what a reply took (`steered=`), and each direct
message burst knows its messages' keys. The paths that never steer are in `NOT_STEERED`.
"""

import ast
from pathlib import Path

import pytest
from daimon.core.dm_debounce import DmBursts

ROOT = Path(__file__).resolve().parents[2]
ADAPTERS = ROOT / "packages/adapters"

ARRIVALS = {
    "discord/daimon/adapters/discord/bot.py": "_queue_behind_inflight_turn",
    "discord/daimon/adapters/discord/commands/direct_messages.py": "on_message",
    "slack/daimon/adapters/slack/app.py": "_orchestrate",
    "slack/daimon/adapters/slack/direct_messages.py": "handle_direct_message",
    "teams/daimon/adapters/teams/app.py": "_orchestrate",
}

NOT_STEERED = {
    "web": "the web app refuses a message while a reply runs, on every backend",
    "mcp": "agent chat over MCP serves Managed Agents agents only",
    "cli and scheduler": "no person sends a message into a running reply there",
    "dm wait off": "with the direct message wait Off, each message gets its own reply",
    "files, buttons and hand-overs": "a message carrying them waits for the next reply",
}


def _tree(path: Path) -> ast.Module:
    return ast.parse(path.read_text())


def _calls(node: ast.AST, name: str) -> list[ast.Call]:
    found: list[ast.Call] = []
    for call in ast.walk(node):
        if isinstance(call, ast.Call):
            func = call.func.value if isinstance(call.func, ast.Subscript) else call.func
            if getattr(func, "attr", getattr(func, "id", None)) == name:
                found.append(call)
    return found


@pytest.mark.parametrize(("source", "function"), ARRIVALS.items())
def test_each_arrival_offers_the_message_to_the_running_reply(source: str, function: str) -> None:
    (found,) = [
        node
        for node in ast.walk(_tree(ADAPTERS / source))
        if isinstance(node, ast.AsyncFunctionDef) and node.name == function
    ]
    assert _calls(found, "offer"), f"{source}:{function} never offers a held message"


def test_each_thread_drain_finishes_what_a_reply_took() -> None:
    drains = [
        (path.name, call)
        for path in ADAPTERS.glob("*/daimon/adapters/*/**/*.py")
        for call in _calls(_tree(path), "drain")
        if isinstance(call.func, ast.Attribute)
        and isinstance(call.func.value, ast.Attribute)
        and call.func.value.attr == "_thread_queue"
    ]
    assert len(drains) == 3, drains
    for name, call in drains:
        assert any(k.arg == "steered" for k in call.keywords), name


def test_each_direct_message_burst_knows_its_message_keys() -> None:
    bursts = [
        (path.name, call)
        for path in ADAPTERS.glob("*/daimon/adapters/*/**/*.py")
        for call in _calls(_tree(path), "DmBursts")
    ]
    assert len(bursts) == 3, bursts
    for name, call in bursts:
        assert len(call.args) == 2, f"{name} builds bursts without a message key"


def test_the_paths_that_never_steer_still_hold_their_reason() -> None:
    web = (ADAPTERS / "web/daimon/adapters/web/chat.py").read_text()
    assert "Wait for the answer to finish." in web, NOT_STEERED["web"]
    mcp = _tree(ADAPTERS / "mcp/daimon/adapters/mcp/tools/agent_chat.py")
    assert _calls(mcp, "_refuse_another_provider"), NOT_STEERED["mcp"]
    for platform in ("cli", "scheduler"):
        for path in (ADAPTERS / platform).glob("daimon/**/*.py"):
            assert not _calls(_tree(path), "offer"), NOT_STEERED["cli and scheduler"]
    bursts: DmBursts[str, str] = DmBursts(str, str)
    bursts.open("chat", "first").seconds = 0
    assert bursts.join("chat", "second") is None, NOT_STEERED["dm wait off"]
