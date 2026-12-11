"""Every Discord read check passes Discord's word that a thread is public.

A public thread lies in its parent's room only when the check says so
(`Place.public_thread`, `ChannelReadPolicy.require(..., public_thread=)`). A path
that forgets it judges a new or archived public thread as its own room and refuses
a sibling thread's turn. This test finds the checks from the code.
"""

from __future__ import annotations

import ast
from pathlib import Path

_REPO = Path(__file__).resolve().parents[4]
_MCP = _REPO / "packages/adapters/mcp/daimon/adapters/mcp"
_FILES = [
    *sorted((_MCP / "tools/discord").glob("*.py")),
    _MCP / "tools/_tidy.py",
    _MCP / "tools/lead_intake.py",
    _MCP / "watch_polling.py",
    _REPO / "packages/core/daimon/core/lead_intake_access.py",
]

#: (file name, enclosing function) -> why that check needs no flag.
_EXEMPT = {
    # A THREAD_CREATED notice carries only the thread's id: no live word about its
    # type, so an unlisted thread stays withheld (the safe side).
    ("_read.py", "_sealed_thread_named"): "notice names only an id",
    ("_read.py", "_get_message_impl"): "refuses a notice already found sealed",
    ("_search.py", "_names_a_withheld_thread"): "notice names only an id",
    # A watch reads its own thread, which is in its own origin.
    ("watch_polling.py", "authorize_source"): "the watch's own thread",
}


def _checks(path: Path) -> list[tuple[str, int]]:
    """Read checks on a child of a parent that do not pass `public_thread`."""
    tree = ast.parse(path.read_text())
    found: list[tuple[str, int]] = []

    def visit(node: ast.AST, func: str) -> None:
        for child in ast.iter_child_nodes(node):
            name = child.name if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef) else func
            if isinstance(child, ast.Call) and _missing_flag(child):
                found.append((name, child.lineno))
            visit(child, name)

    visit(tree, "<module>")
    return found


def _missing_flag(call: ast.Call) -> bool:
    keywords = {k.arg for k in call.keywords}
    if "public_thread" in keywords:
        return False
    func = call.func
    if isinstance(func, ast.Name) and func.id == "Place":
        return "parent_channel_id" in keywords
    # `read_policy.require(channel, parent)` / `.allows(channel, parent)`.
    return (
        isinstance(func, ast.Attribute)
        and func.attr in {"require", "allows"}
        and len(call.args) >= 2
    )


def test_every_discord_read_check_passes_the_public_thread_word() -> None:
    missing = [
        f"{path.relative_to(_REPO)}:{line} in {func}"
        for path in _FILES
        for func, line in _checks(path)
        if (path.name, func) not in _EXEMPT
    ]
    assert not missing, "pass public_thread= (or exempt with a reason):\n" + "\n".join(missing)


def test_every_exemption_is_still_a_read_check() -> None:
    present = {(path.name, func) for path in _FILES for func, _ in _checks(path)}
    assert set(_EXEMPT) <= present, set(_EXEMPT) - present
