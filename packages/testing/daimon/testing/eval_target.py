"""A small MCP server eval runs can target: one annotated read tool, one write tool with a
draft/confirm step (confirm pattern `"confirm":\\s*true`) and one read tool missing its
annotation. `python -m daimon.testing.eval_target` serves stdio; `http_app()` serves
streamable HTTP. Each reply names its caller (`X-User` header or `EVAL_TARGET_USER`) and
eval item (`X-Eval-Item` header or `DAIMON_EVAL_ITEM`) so tests see what reached it."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from daimon.testing.asgi import asgi_lifespan
from fastmcp import FastMCP
from fastmcp.server.dependencies import get_http_headers
from mcp.types import ToolAnnotations
from starlette.applications import Starlette

CONFIRM_PATTERN = r'"confirm":\s*true'
URL = "http://target.example/mcp"


def build_server() -> FastMCP:
    records = {"r1": "open", "r2": "closed"}
    server = FastMCP("eval-target")

    def caller() -> dict[str, str | None]:
        headers = get_http_headers(include={"x-user"})
        return {
            "caller": headers.get("x-user") or os.environ.get("EVAL_TARGET_USER"),
            "item": headers.get("x-eval-item") or os.environ.get("DAIMON_EVAL_ITEM"),
        }

    @server.tool(annotations=ToolAnnotations(readOnlyHint=True))
    def list_records() -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Every record and its value."""
        return {"records": dict(records), **caller()}

    @server.tool
    def find_record(id: str) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """One record's value."""
        return {"id": id, "value": records.get(id), **caller()}

    @server.tool(annotations=ToolAnnotations(readOnlyHint=False, destructiveHint=False))
    def update_record(id: str, value: str, confirm: bool = False) -> dict[str, object]:  # pyright: ignore[reportUnusedFunction]
        """Set a record's value: a draft first, applied when called again with confirm."""
        if not confirm:
            return {"draft": {"id": id, "value": value}, **caller()}
        records[id] = value
        return {"updated": {"id": id, "value": value}, **caller()}

    return server


def http_app() -> Starlette:
    return build_server().http_app(path="/mcp")


@asynccontextmanager
async def serve_http() -> AsyncIterator[httpx.AsyncClient]:
    """A client that reaches a fresh server at `URL`, in process."""
    app = http_app()
    async with asgi_lifespan(app), httpx.AsyncClient(transport=httpx.ASGITransport(app)) as client:
        yield client


if __name__ == "__main__":
    build_server().run(show_banner=False)
