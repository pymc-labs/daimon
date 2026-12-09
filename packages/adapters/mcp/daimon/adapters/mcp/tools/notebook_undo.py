"""The Undo tool's act for a published notebook: the one press, on the notebook host."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._maker import Maker
from daimon.core.ids import ChangeId
from daimon.core.notebooks import take_down


def _now() -> datetime:
    return datetime.now(UTC)


async def undo_notebook(
    runtime: McpRuntime, maker: Maker, change: ChangeId, deadline: float,
    *, client: httpx.AsyncClient | None = None,
) -> str:  # fmt: skip
    """Take down the caller's own publication `change` by `deadline`; the person's words. A
    late result is told in the chat the claim names (`take_down.chat_teller`)."""
    if client is None:
        async with httpx.AsyncClient() as http:
            return await undo_notebook(runtime, maker, change, deadline, client=http)
    settings = runtime.settings.notebook
    ask = take_down.Ask(maker.tenant_id, change, maker.person, maker.place)
    io = take_down.Io(
        take_down.host_sender(settings.host_url, settings.admin_secret, client),
        take_down.chat_teller(runtime.session_factory, now=_now),
    )
    return await take_down.press(maker.engine, ask, now=_now(), io=io, deadline=deadline)
