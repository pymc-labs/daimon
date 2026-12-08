"""Every place product code calls the tool safety check is known.

The check has five entries. A call of one in product code is a path that decides, or lists,
what Daimon's own tools ask before; each must reach the one decision.
"""

import ast
from collections.abc import Iterator
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
PRODUCT = (*ROOT.glob("packages/*/daimon"), *ROOT.glob("packages/adapters/*/daimon"))
ENTRIES = frozenset(
    {
        "decide_tool_call",
        "tool_call_verdict",
        "session_tools_for_policy",
        "chat_session_tools",
        "confirmation_gated_tools",
    }
)

CORE = "packages/core/daimon/core"
MCP = "packages/adapters/mcp/daimon/adapters/mcp"

Site = tuple[str, str, str]
"""(entry, file from the repo root, enclosing function by its dotted name)."""

KNOWN_SITES: frozenset[Site] = frozenset(
    {
        ("decide_tool_call", f"{CORE}/turn/approvals.py", "tool_call_verdict"),
        ("decide_tool_call", f"{CORE}/turn/mcp_context.py", "tool_permission.permitted"),
        # Moved from `HostCallGate.ask` when `ask_owner` came to share its decision: both
        # reach the one decision through `_verdict`.
        ("tool_call_verdict", f"{MCP}/middleware/host_call_gate.py", "HostCallGate._verdict"),
        ("tool_call_verdict", f"{CORE}/connector_relay.py", "_verdict"),
        ("tool_call_verdict", f"{CORE}/turn/approvals.py", "interactive_decider._decide"),
        ("tool_call_verdict", f"{CORE}/turn/approvals.py", "unattended_decider._decide"),
        ("session_tools_for_policy", f"{CORE}/defaults/owned.py", "host_tools_spec"),
        # Moved from `session_tools_for_policy` when the chat session came to pass the tools
        # the server's stored card asks for, which only this entry takes (`SessionAsks`).
        ("chat_session_tools", f"{CORE}/session_snapshot.py", "session_tools"),
        (
            "session_tools_for_policy",
            f"{CORE}/turn/unattended_capabilities.py",
            "constrain_capabilities",
        ),
        ("confirmation_gated_tools", f"{MCP}/middleware/host_call_gate.py", "HostCallGate.ask"),
        (
            "confirmation_gated_tools",
            f"{MCP}/middleware/mcp_identity.py",
            "IdentityMiddleware._dispatch_for_backend",
        ),
        (
            "confirmation_gated_tools",
            f"{CORE}/turn/runtime_manifest.py",
            "_capture_source_capabilities",
        ),
    }
)
"""Every call of an entry in product code, as the code says today."""


def _called(node: ast.Call, aliases: dict[str, str]) -> str | None:
    """The entry `node` calls, by a plain name, an alias or an attribute."""
    func = node.func
    if isinstance(func, ast.Name):
        name = aliases.get(func.id, func.id)
    elif isinstance(func, ast.Attribute):
        name = func.attr
    else:
        return None
    return name if name in ENTRIES else None


def _aliases(tree: ast.Module) -> dict[str, str]:
    """Each local name an entry is imported under."""
    return {
        alias.asname: alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom)
        for alias in node.names
        if alias.asname is not None and alias.name in ENTRIES
    }


def _sites_in(tree: ast.Module, path: str) -> Iterator[Site]:
    aliases = _aliases(tree)

    def visit(node: ast.AST, scope: tuple[str, ...]) -> Iterator[Site]:
        for child in ast.iter_child_nodes(node):
            inner = scope
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                inner = (*scope, child.name)
            if isinstance(child, ast.Call) and (entry := _called(child, aliases)):
                yield entry, path, ".".join(scope) or "<module>"
            yield from visit(child, inner)

    return visit(tree, ())


def found_sites() -> set[Site]:
    """Every call of an entry in product code, tests left out.

    Only a file whose text names an entry is parsed: every way to call one (by its name, an
    attribute or an import's alias) names it somewhere in the file.
    """
    found: set[Site] = set()
    for package in PRODUCT:
        for file in package.rglob("*.py"):
            if "tests" in file.relative_to(package).parts:
                continue
            text = file.read_text()
            if not any(entry in text for entry in ENTRIES):
                continue
            path = file.relative_to(ROOT).as_posix()
            found.update(_sites_in(ast.parse(text, filename=path), path))
    return found


def test_every_call_site_of_the_safety_check_is_known() -> None:
    found = found_sites()
    new, missing = sorted(found - KNOWN_SITES), sorted(KNOWN_SITES - found)
    assert not new and not missing, (
        "The tool safety check's call sites changed.\n"
        f"New: {new}\nMissing: {missing}\n"
        "Check that each new site reaches the one decision (`decide_tool_call`, through "
        "`tool_call_verdict` where a person may be asked), then update `KNOWN_SITES`."
    )
