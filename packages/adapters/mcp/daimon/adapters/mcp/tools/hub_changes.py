"""Changes to company data an agent prepared, as the person's own app gets them."""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from typing import Final

from daimon.adapters.mcp.company_data_changes import ASK_IN_CHAT, CONFIRM_TOOLS, ChangeDesk
from daimon.core.stores.company_data_changes import APP_CONFIRMATION_TOOLS_REGISTERED
from fastmcp import Context
from fastmcp.server.dependencies import get_http_headers
from fastmcp.tools import ToolResult

from mcp.types import TextContent

_CLAUDE_CODE: Final = re.compile(r"claude-code/(\d+)\.(\d+)\.(\d+) \(cli[,)]")
_FIRST_THAT_ASKS: Final = (2, 1, 356)


def _app_asks(ctx: Context) -> bool:
    """Whether this app shows its person a prompt for every confirm tool: a Claude Code
    terminal new enough to honour the mark. An app built on its SDK can answer by itself."""
    request = ctx.request_context
    meta = None if request is None else request.meta
    if meta is None or "claudecode/toolUseId" not in (meta.model_extra or {}):
        return False
    client = _CLAUDE_CODE.match(get_http_headers(include={"user-agent"}).get("user-agent", ""))
    return client is not None and tuple(map(int, client.groups())) >= _FIRST_THAT_ASKS


def _instruction(tool: str, asks: bool) -> str:
    if asks:
        return (
            f"Nothing has changed yet. To make this change, call `{tool}` with exactly these "
            "values. The person is asked in the prompt."
        )
    return (
        "Nothing has changed yet. Show the person this exact change, ask them to confirm, and "
        "wait for their reply. Only after they say yes in their next message, call "
        f"`{tool}` with exactly these values."
    )


async def with_waiting_changes(
    ctx: Context,
    desk: ChangeDesk,
    result: ToolResult,
    grant: str | None,
    account: uuid.UUID,
    turn_began: datetime,
) -> ToolResult:
    """The answer, then changes prepared during its turn that still wait."""
    rows = [] if grant is None else await desk.waiting(conversation=grant, account_id=account)
    if not rows:
        return result
    asks = APP_CONFIRMATION_TOOLS_REGISTERED and _app_asks(ctx)
    said: list[TextContent] = []
    values: list[dict[str, str]] = []
    for row in rows:
        tool = CONFIRM_TOOLS.get(row.kind)
        if tool is None or row.created_at < turn_began:
            continue
        given = {"change": row.change, "request": row.code}
        if row.details is not None:
            given["details"] = row.details
        if APP_CONFIRMATION_TOOLS_REGISTERED:
            values.append({"tool": tool, **given})
            instruction = _instruction(tool, asks)
        else:
            values.append(given)
            instruction = f"Nothing has changed yet. {ASK_IN_CHAT}"
        lines = [instruction, *(f"{name}: {value}" for name, value in given.items())]
        said.append(TextContent(type="text", text="\n".join(lines)))
    if not values:
        return result
    return ToolResult(
        content=[*result.content, *said],
        structured_content={**(result.structured_content or {}), "changes": values},
    )
