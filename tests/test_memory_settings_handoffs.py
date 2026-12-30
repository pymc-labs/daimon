"""Keep the caller's deployment settings at every memory creation hand-off."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

# Each entry names a production call that can reach one of the two store creation doors.
# A caller with no settings deliberately falls back to the process environment.
_HANDOFFS: dict[str, dict[str, tuple[int, str]]] = {
    "packages/adapters/cli/daimon/adapters/cli/commands/agents.py": {
        "convert_agent_to_anthropic": (1, "rt.settings"),
        "convert_agent_to_daimon": (1, "rt.settings"),
    },
    "packages/adapters/cli/daimon/adapters/cli/commands/sessions.py": {
        "create_session": (1, "rt.settings"),
    },
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py": {
        "create_session": (1, "runtime.settings"),
    },
    "packages/adapters/mcp/daimon/adapters/mcp/tools/agent_memory.py": {
        "HostMemory": (1, "runtime.settings"),
    },
    "packages/core/daimon/core/agent_convert.py": {"carry_memory": (2, "settings")},
    "packages/core/daimon/core/backend_refusals.py": {
        "convert_agent_to_anthropic": (1, "edit.settings"),
    },
    "packages/core/daimon/core/evals/runner/turns.py": {
        "ensure_memory_store_and_mount": (1, "deps.settings"),
    },
    "packages/core/daimon/core/headless_runner.py": {"create_session": (1, "feature_settings")},
    "packages/core/daimon/core/host_memory.py": {
        "selfhosted_store": (1, "self._settings"),
        "ensure_channel_memory_store_and_mount": (1, "self._settings"),
        "ensure_personal_memory_store_and_mount": (1, "self._settings"),
        "ensure_memory_store_and_mount": (1, "self._settings"),
    },
    "packages/core/daimon/core/memory_carry.py": {
        "memory_creation_locked_off": (2, "settings"),
        "_to_daimon": (1, "settings"),
        "_to_anthropic": (1, "settings"),
        "selfhosted_store": (1, "settings"),
        "_anthropic_mount": (1, "settings"),
        "ensure_channel_memory_store_and_mount": (1, "settings"),
        "ensure_personal_memory_store_and_mount": (1, "settings"),
        "ensure_memory_store_and_mount": (1, "settings"),
    },
    "packages/core/daimon/core/memory_resource.py": {
        "_ensure_store": (3, "settings"),
        "memory_creation_locked_off": (1, "settings"),
    },
    "packages/core/daimon/core/memory_store.py": {
        "memory_creation_locked_off": (1, "settings"),
    },
    "packages/core/daimon/core/sessions.py": {
        "ensure_channel_memory_store_and_mount": (1, "settings"),
        "ensure_personal_memory_store_and_mount": (1, "settings"),
        "ensure_memory_store_and_mount": (1, "settings"),
    },
    "packages/core/daimon/core/turn/prepare.py": {"create_session": (1, "deps.settings")},
}


@pytest.mark.parametrize("path", _HANDOFFS)
def test_memory_creation_handoffs_forward_caller_settings(path: str) -> None:
    tree = ast.parse((Path(__file__).resolve().parents[1] / path).read_text())
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    for callee, (count, value) in _HANDOFFS[path].items():
        matching = [node for node in calls if ast.unparse(node.func).split(".")[-1] == callee]
        actual: list[str | None] = []
        for node in matching:
            if callee == "memory_creation_locked_off":
                actual.append(ast.unparse(node.args[1]) if len(node.args) > 1 else None)
            else:
                setting = next((kw.value for kw in node.keywords if kw.arg == "settings"), None)
                actual.append(ast.unparse(setting) if setting is not None else None)
        assert actual == [value] * count, f"{path}: {callee} must receive {value}"
