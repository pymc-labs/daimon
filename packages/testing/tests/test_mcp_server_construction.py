"""Test servers must run the shared audit shutdown."""

from __future__ import annotations

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PRODUCT_SERVERS = {
    Path("packages/adapters/mcp/daimon/adapters/mcp/server.py"): 1,
    Path("packages/adapters/mcp/daimon/adapters/mcp/hub/app.py"): 1,
}


def direct_fastmcp_calls(source: str) -> list[int]:
    """Find constructor calls imported from FastMCP, including aliases."""
    tree = ast.parse(source)
    names = {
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

    def imported_module(attribute: ast.Attribute) -> bool:
        base: ast.expr = attribute.value
        while isinstance(base, ast.Attribute):
            base = base.value
        return isinstance(base, ast.Name) and base.id in modules

    return [
        node.lineno
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and (
            isinstance(node.func, ast.Name)
            and node.func.id in names
            or isinstance(node.func, ast.Attribute)
            and node.func.attr == "FastMCP"
            and imported_module(node.func)
        )
    ]


def test_direct_fastmcp_construction_scan_catches_aliases() -> None:
    assert direct_fastmcp_calls("from fastmcp import FastMCP as Server\nServer()\n") == [2]
    assert direct_fastmcp_calls("import fastmcp as sdk\nsdk.FastMCP()\n") == [2]
    assert (
        direct_fastmcp_calls(
            "from daimon.testing.mcp_server import MCPTestServer\nMCPTestServer()\n"
        )
        == []
    )


def test_every_test_server_uses_the_shared_lifecycle() -> None:
    paths = [
        *ROOT.glob("packages/**/*.py"),
        *ROOT.glob("tests/**/*.py"),
        *ROOT.glob("apps/**/*.py"),
        *ROOT.glob("scripts/**/*.py"),
        *ROOT.glob("probes/**/*.py"),
    ]
    direct = [
        f"{path.relative_to(ROOT)}:{lines} (expected {PRODUCT_SERVERS.get(path.relative_to(ROOT), 0)})"
        for path in paths
        if "FastMCP" in (source := path.read_text())
        if len(lines := direct_fastmcp_calls(source))
        != PRODUCT_SERVERS.get(path.relative_to(ROOT), 0)
    ]
    assert direct == [], f"build test servers with MCPTestServer: {direct}"
