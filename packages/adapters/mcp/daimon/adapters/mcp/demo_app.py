"""The demo's MCP server: the real server, with the made-up embedder (no model, no download), so
the demo chat searches by meaning with no outside call. The data store's login comes from
``DAIMON_DATA_STORE__URL`` as any server's does.

    uvicorn daimon.adapters.mcp.demo_app:create_demo_app --factory
"""

from __future__ import annotations

from daimon.adapters.mcp.server import create_mcp_app
from daimon.data.demo.embedder import MadeUpEmbedder
from starlette.applications import Starlette

__all__ = ["create_demo_app"]


def create_demo_app() -> Starlette:
    return create_mcp_app(data_embedder=MadeUpEmbedder())
