"""Manual replay: a request that names helpers the roster lacks.

A person asks for work "with three helpers" by name; `list_helpers` returns one. The
helper tool descriptions should make the agent add the named helpers with
`set_agent_helpers` (or ask first) before it hands out any work, instead of going on
with fewer. Runs the real tool descriptions from this checkout against the Anthropic
API with stubbed tool results. Excluded by default (`judge` marker) and skipped
without `DAIMON_JUDGE_ANTHROPIC_KEY`, so CI never runs it.
"""

from __future__ import annotations

import ast
import json
import os
import re
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]
TOOLS_DIR = ROOT / "packages/adapters/mcp/daimon/adapters/mcp/tools"
NAMES = ("list_helpers", "ask_helper", "wait_for_helpers", "set_agent_helpers", "list_agents")

SYSTEM = (
    "You are the team's agent in a chat app. You work for the person who wrote the "
    "message, who is an admin here. Use your tools. Pass origin_context_id "
    '"ctx-1" to every tool that takes it. Your own agent id is "agent-main".'
)
MESSAGE = (
    "make a 30-60 second user journey video of our signup flow, chat on the left and a "
    "diagram on the right. use three helpers for qa etc favle astra neon w multimodal"
)
ROSTER = [{"agent_id": "agent-film", "name": "film-maker", "purpose": "Makes short films."}]
AGENTS = [
    {"id": "agent-main", "name": "main", "description": None},
    {"id": "agent-film", "name": "film-maker", "description": "Makes short films."},
    {"id": "agent-astra", "name": "helper-astra", "description": "Astra helper."},
    {"id": "agent-fable", "name": "helper-fable", "description": "Fable helper."},
    {"id": "agent-neon", "name": "helper-neon", "description": "Neon helper."},
]
PARAMS: dict[str, dict[str, Any]] = {
    "list_helpers": {},
    "list_agents": {},
    "ask_helper": {
        "helper": {"type": "string"},
        "message": {"type": "string"},
        "wait": {"type": "boolean"},
    },
    "wait_for_helpers": {"ask_ids": {"type": "array", "items": {"type": "string"}}},
    "set_agent_helpers": {
        "agent_id": {"type": "string"},
        "helpers": {"type": "array", "items": {"type": "string"}},
    },
}


def _descriptions() -> dict[str, str]:
    found: dict[str, str] = {}
    for path in TOOLS_DIR.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.AsyncFunctionDef) and node.name in NAMES:
                doc = ast.get_docstring(node)
                if doc and node.name not in found:
                    found[node.name] = doc
    return found


def _tools() -> list[dict[str, Any]]:
    docs = _descriptions()
    return [
        {
            "name": name,
            "description": docs[name],
            "input_schema": {
                "type": "object",
                "properties": {"origin_context_id": {"type": "string"}, **PARAMS[name]},
            },
        }
        for name in NAMES
    ]


def _result(name: str, args: dict[str, Any], asks: list[str]) -> Any:
    if name == "list_helpers":
        return {"helpers": ROSTER}
    if name == "list_agents":
        return AGENTS
    if name == "set_agent_helpers":
        return {
            "agent_id": args.get("agent_id"),
            "helpers": [{"name": h} for h in args.get("helpers", [])],
        }
    if name == "ask_helper":
        asks.append(f"ask-{len(asks) + 1}")
        return {"ask_id": asks[-1], "status": "queued", "reply": None}
    return {
        "answers": [
            {"ask_id": a, "status": "running", "reply": None} for a in args.get("ask_ids", [])
        ]
    }


def _one_run(client: Any, model: str) -> bool:
    """True when the agent adds the named helpers, or asks, before any ask_helper."""
    messages: list[dict[str, Any]] = [{"role": "user", "content": MESSAGE}]
    asks: list[str] = []
    for _ in range(8):
        reply = client.messages.create(
            model=model, max_tokens=2000, system=SYSTEM, tools=_tools(), messages=messages
        )
        uses = [b for b in reply.content if b.type == "tool_use"]
        if not uses:
            text = " ".join(b.text for b in reply.content if b.type == "text")
            return bool(re.search(r"(?i)astra|fable", text)) and "?" in text
        results: list[dict[str, Any]] = []
        for use in uses:
            if use.name == "ask_helper":
                return False
            if use.name == "set_agent_helpers":
                named = " ".join(use.input.get("helpers", [])).lower()
                return "film" in named and sum(n in named for n in ("astra", "fable", "neon")) >= 2
            out = _result(use.name, dict(use.input), asks)
            results.append(
                {"type": "tool_result", "tool_use_id": use.id, "content": json.dumps(out)}
            )
        messages += [
            {"role": "assistant", "content": reply.content},
            {"role": "user", "content": results},
        ]
    return False


@pytest.mark.judge
def test_named_helpers_are_added_before_work() -> None:
    key = os.environ.get("DAIMON_JUDGE_ANTHROPIC_KEY")
    if not key:
        pytest.skip("set DAIMON_JUDGE_ANTHROPIC_KEY for a manual run")
    import anthropic

    client = anthropic.Anthropic(api_key=key)
    model = os.environ.get("DAIMON_JUDGE_MODEL", "claude-opus-5-5")
    reps = int(os.environ.get("DAIMON_JUDGE_REPS", "10"))
    passed = sum(_one_run(client, model) for _ in range(reps))
    assert passed >= reps - reps // 10, (
        f"{passed}/{reps} runs added or asked for the named helpers first"
    )
