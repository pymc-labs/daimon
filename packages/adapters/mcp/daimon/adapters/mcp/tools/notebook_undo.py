"""The Undo tool's act for a published notebook: the one press, on the notebook host."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime

import httpx
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._maker import Maker
from daimon.core.ids import ChangeId
from daimon.core.notebooks import take_down


def _now() -> datetime:
    return datetime.now(UTC)


async def undo_notebook(
    runtime: McpRuntime, maker: Maker, change: ChangeId, *, client: httpx.AsyncClient | None = None
) -> str:
    """Take down the caller's own publication `change`; the person's words. A late result is
    told in the chat the claim names (`take_down.chat_teller`); `client` is a test's."""
    if client is None:
        async with httpx.AsyncClient() as http:
            return await undo_notebook(runtime, maker, change, client=http)
    settings = runtime.settings.notebook
    ask = take_down.Ask(maker.tenant_id, change, maker.person, maker.place)
    io = take_down.Io(
        take_down.host_sender(settings.host_url, settings.admin_secret, client),
        take_down.chat_teller(runtime.session_factory, now=_now),
    )
    deadline = asyncio.get_running_loop().time() + take_down.IN_CALL
    return await take_down.press(maker.engine, ask, now=_now(), io=io, deadline=deadline)
