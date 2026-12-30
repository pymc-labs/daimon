"""Keep test MCP servers on the shared audit-writer lifecycle."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ALLOWED_CONSTRUCTIONS = {
    Path("packages/adapters/mcp/daimon/adapters/mcp/server.py"): 1,
    Path("packages/adapters/mcp/daimon/adapters/mcp/hub/app.py"): 1,
    Path("packages/testing/daimon/testing/mcp_server.py"): 1,  # shared subclass
}
SCAN_DIRS = ("packages", "tests", "apps", "scripts", "probes", "qa")


def direct_fastmcp_calls(source: str) -> list[int]:
    """Find direct construction, SDK classmethod factories and SDK subclasses."""
    tree = ast.parse(source)
    classes = {
        alias.asname or alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("fastmcp")
        for alias in node.names
        if alias.name == "FastMCP"
    }
    modules = {
        alias.asname or alias.name.split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
        if alias.name == "fastmcp" or alias.name.startswith("fastmcp.")
    }
    modules.update(
        alias.asname or alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and (node.module or "").startswith("fastmcp")
        for alias in node.names
        if alias.name != "FastMCP"
    )

    def is_server_class(expr: ast.expr) -> bool:
        if isinstance(expr, ast.Name):
            return expr.id in classes
        if not isinstance(expr, ast.Attribute) or expr.attr != "FastMCP":
            return False
        base: ast.expr = expr.value
        while isinstance(base, ast.Attribute):
            base = base.value
        return isinstance(base, ast.Name) and base.id in modules

    definitions = [node for node in ast.walk(tree) if isinstance(node, ast.ClassDef)]
    subclasses: set[int] = set()
    for node in sorted(definitions, key=lambda item: item.lineno):
        if any(is_server_class(base) for base in node.bases):
            classes.add(node.name)
            subclasses.add(node.lineno)

    def is_construction(call: ast.Call) -> bool:
        func = call.func
        if is_server_class(func):
            return True
        return (
            isinstance(func, ast.Attribute)
            and func.attr.startswith("from_")
            and is_server_class(func.value)
        )

    calls = {
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call) and is_construction(node)
    }
    return sorted(subclasses | calls)


def scan(root: Path = ROOT) -> list[str]:
    """List files that construct FastMCP outside the shared test helper."""
    violations: list[str] = []
    for directory in SCAN_DIRS:
        for path in (root / directory).rglob("*.py"):
            source = path.read_text()
            if "FastMCP" not in source:
                continue
            relative = path.relative_to(root)
            lines = direct_fastmcp_calls(source)
            expected = ALLOWED_CONSTRUCTIONS.get(relative, 0)
            if len(lines) != expected:
                violations.append(f"{relative}:{lines} (expected {expected})")
    return sorted(violations)


if __name__ == "__main__":
    if found := scan():
        raise SystemExit("Build test servers with MCPTestServer:\n" + "\n".join(found))
    print("MCP test server construction: clean")
