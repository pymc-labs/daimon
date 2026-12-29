"""A stored thread id may be a scope (`dm:<uuid>`, `ch:<uuid>`), which no platform knows.

`access_policy.real_thread_id` and `real_channel_id` say which thread or channel it stands for.
An adapter that hands a stored id to Discord or Slack without them fails in a direct message.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

import pytest
from daimon.core.access_policy import real_channel_id, real_thread_id

ROOT = Path(__file__).resolve().parents[3] / "packages/adapters"
STORED = {"thread_id", "origin_thread_id"}

#: (file, function) -> why a scope never gets there.
SERVER_ONLY = {
    ("discord", "bot.py", "retire"): "the card of a turn in a server's thread",
    ("discord", "bot.py", "_reconcile_turn_card_intent"): "the card of a turn in a server's thread",
    ("discord", "bot.py", "_post_github_request_expiry"): "a direct message is answered above",
    ("discord", "bot.py", "_open_wake_thread"): "every scope is answered above",
    ("discord", "github_requests.py", "update_requester_card"): "a server's shared admin card",
    (
        "discord",
        "credential_modals.py",
        "_dispatch_origin_thread",
    ): "a direct message is answered above",
    (
        "discord",
        "watch_access.py",
        "require_watch_thread_access",
    ): "a watch in a direct message reports another way",
    ("discord", "workflow_delivery.py", "unremind"): "where the reminder was really sent",
    ("mcp", "watches.py", "require_delivery_allowed"): "a direct message is answered above",
    ("slack", "boot_sweep.py", "_retire_orphan_row"): "the card of a turn in a channel's thread",
    (
        "slack",
        "boot_sweep.py",
        "recover_slack_card_intents",
    ): "the card of a turn in a channel's thread",
    ("slack", "workflow_delivery.py", "refusal"): "a workflow's own channel or thread",
    (
        "slack",
        "actions.py",
        "_dispatch_panel_action",
    ): "the setup window, which reads the thread from Slack",
}


def _stored(node: ast.expr) -> bool:
    """`x.thread_id`, also as one side of an `or`."""
    if isinstance(node, ast.BoolOp):
        return any(_stored(value) for value in node.values)
    return isinstance(node, ast.Attribute) and node.attr in STORED


def _handed_over(node: ast.AST) -> bool:
    match node:
        case ast.Call(func=ast.Name(id="int"), args=[arg]) if _stored(arg):
            return True
        case ast.Call(keywords=keywords):
            return any(k.arg == "thread_ts" and _stored(k.value) for k in keywords)
        case ast.Assign(targets=[ast.Name(id="thread_ts")], value=value):
            return _stored(value)
        case ast.Dict(keys=keys, values=values):
            return any(
                isinstance(key, ast.Constant) and key.value == "thread_ts" and _stored(value)
                for key, value in zip(keys, values, strict=True)
            )
        case _:
            return False


def _found(tree: ast.AST, function: str = "") -> Iterator[str]:
    for node in ast.iter_child_nodes(tree):
        inside = node.name if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) else function
        if _handed_over(node):
            yield inside
        yield from _found(node, inside)


def test_no_adapter_hands_a_stored_thread_id_to_its_platform() -> None:
    found = {
        (adapter, path.name, function)
        for adapter in ("discord", "slack", "mcp")
        for path in (ROOT / adapter / "daimon").rglob("*.py")
        for function in _found(ast.parse(path.read_text()))
    }
    assert found == SERVER_ONLY.keys(), "use real_thread_id or real_channel_id, or say why not"


@pytest.mark.parametrize("scope", ["dm:1b4e", "ch:1b4e", None])
def test_a_scope_is_no_thread(scope: str | None) -> None:
    assert real_thread_id(scope) is None
    if scope is not None:
        assert real_channel_id(scope, "333") == "333"


def test_a_thread_is_itself() -> None:
    assert (real_thread_id("444"), real_channel_id("444", "333")) == ("444", "444")
