"""A small MCP server eval runs can target, over streamable HTTP in process: one annotated read
tool, one non-destructive write tool with a draft/confirm step (confirm argument `confirm`),
one read tool missing its annotation, and a `reset` tool. Each reply names its caller (the
bearer token) and eval item (`X-Eval-Item`); `list_records` also lists the resets so far."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.mcp_server import MCPTestServer
from fastmcp import FastMCP
from fastmcp.server.dependencies import get_http_headers
from mcp.types import ToolAnnotations

CONFIRM_ARG = "confirm"
URL = "https://target.example/mcp"
ADDRESS = "93.184.216.34"
"""The public address `resolve` gives every name, so the pinned client lets the call out."""


async def resolve(host: str, port: int) -> str:
    return ADDRESS


def build_server() -> FastMCP:
    records = {"r1": "open", "r2": "closed"}
    resets: list[dict[str, object]] = []
    server = MCPTestServer("eval-target")

    def caller() -> dict[str, str | None]:
        headers = get_http_headers(include={"authorization"})
        auth = headers.get("authorization")
        return {
            "caller": auth.removeprefix("Bearer ") if auth else None,
            "item": headers.get("x-eval-item"),
        }

    @server.tool(annotations=ToolAnnotations(read_only_hint=True))
    def list_records() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Every record and its value."""
        return {"records": dict(records), "resets": list(resets), **caller()}

    @server.tool
    def find_record(id: str) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """One record's value."""
        return {"id": id, "value": records.get(id), **caller()}

    @server.tool(annotations=ToolAnnotations(read_only_hint=False, destructive_hint=False))
    def update_record(id: str, value: str, confirm: bool = False) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Set a record's value: a draft first, applied when called again with confirm."""
        if not confirm:
            return {"draft": {"id": id, "value": value}, **caller()}
        records[id] = value
        return {"updated": {"id": id, "value": value}, **caller()}

    @server.tool
    def reset(item: str, removed: list[str]) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Restore the records before an eval item, and revoke the removed profiles."""
        records.update({"r1": "open", "r2": "closed"})
        resets.append({"item": item, "removed": removed, "by": caller()["caller"]})
        return {"reset": item}

    return server


@asynccontextmanager
async def serve_http() -> AsyncIterator[httpx.AsyncBaseTransport]:
    """A transport that reaches a fresh server at `URL`, in process."""
    app = build_server().http_app(path="/mcp")
    async with asgi_lifespan(app):
        yield httpx.ASGITransport(app)
