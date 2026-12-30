"""Test servers must run the shared audit shutdown."""

from __future__ import annotations

from pathlib import Path

from scripts.check_test_mcp_servers import direct_fastmcp_calls, scan


def test_direct_fastmcp_construction_scan_catches_aliases() -> None:
    assert direct_fastmcp_calls("from fastmcp import FastMCP as Server\nServer()\n") == [2]
    assert direct_fastmcp_calls("import fastmcp as sdk\nsdk.FastMCP()\n") == [2]
    assert direct_fastmcp_calls("from fastmcp import server as sdk\nsdk.FastMCP()\n") == [2]
    assert direct_fastmcp_calls("from fastmcp.server import server as sdk\nsdk.FastMCP()\n") == [2]
    assert direct_fastmcp_calls(
        "from fastmcp import FastMCP\nclass Local(FastMCP): pass\nLocal()\n"
    ) == [2, 3]
    assert direct_fastmcp_calls("from fastmcp import FastMCP\nFastMCP.from_fastapi(app)\n") == [2]
    assert direct_fastmcp_calls(
        "from fastmcp import FastMCP\nFastMCP.from_openapi(spec, client)\n"
    ) == [2]
    assert (
        direct_fastmcp_calls(
            "from daimon.testing.mcp_server import MCPTestServer\nMCPTestServer()\n"
        )
        == []
    )


def test_construction_scan_includes_qa(tmp_path: Path) -> None:
    path = tmp_path / "qa/live/tests/test_server.py"
    path.parent.mkdir(parents=True)
    path.write_text("from fastmcp import FastMCP\nserver = FastMCP('test')\n")
    assert scan(tmp_path) == ["qa/live/tests/test_server.py:[2] (expected 0)"]


def test_every_test_server_uses_the_shared_lifecycle() -> None:
    assert scan() == []
