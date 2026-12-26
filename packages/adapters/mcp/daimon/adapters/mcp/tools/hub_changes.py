"""Changes to company data an agent prepared, as the person's own app gets them."""

from __future__ import annotations

import re
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Final

from daimon.adapters.mcp.company_data_changes import (
    CONFIRM_TOOLS,
    NOT_FOUND,
    ChangeDesk,
    ChangeRefused,
    outcome,
    values_of,
)
from daimon.adapters.mcp.file_access import FileDesk
from daimon.adapters.mcp.hub.identity import _hub_auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._hub_labels import HUB_LABELS
from daimon.core.stores.company_data_changes import Change, Kind
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from fastmcp.server.dependencies import get_access_token, get_http_headers
from fastmcp.tools import ToolResult

from mcp.types import TextContent

_CLAUDE_CODE: Final = re.compile(r"claude-code/(\d+)\.(\d+)\.(\d+) \(cli[,)]")
_FIRST_THAT_ASKS: Final = (2, 1, 356)
SIGN_IN: Final = "Nothing changed. Sign in to Daimon again in your app, then confirm."
_ASKS: Final = {"anthropic/requiresUserInteraction": True}


def app_asks(ctx: Context) -> bool:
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


def asked(row: Change, asks: bool) -> tuple[str, dict[str, str]]:
    """What an app gets of a change that waits: what to do, and the exact values to send back."""
    tool, given = CONFIRM_TOOLS[row.kind], {"change": row.change, "request": row.code}
    if row.details is not None:
        given["details"] = row.details
    lines = [_instruction(tool, asks), *(f"{name}: {value}" for name, value in given.items())]
    return "\n".join(lines), {"tool": tool, **given}


async def with_waiting_changes(
    ctx: Context,
    desk: ChangeDesk,
    result: ToolResult,
    grant: str | None,
    account: uuid.UUID,
    turn_began: datetime,
    *,
    file_edits_available: bool,
) -> ToolResult:
    """The answer, then changes prepared during its turn that still wait."""
    rows = [] if grant is None else await desk.waiting(conversation=grant, account_id=account)
    if not rows:
        return result
    asks = app_asks(ctx)
    said: list[TextContent] = []
    values: list[dict[str, str]] = []
    for row in rows:
        if row.created_at < turn_began or (row.kind == "file" and not file_edits_available):
            continue
        text, given = asked(row, asks)
        values.append(given)
        said.append(TextContent(type="text", text=text))
    if not values:
        return result
    return ToolResult(
        content=[*result.content, *said],
        structured_content={**(result.structured_content or {}), "changes": values},
    )


def _told(row: Change) -> ToolResult:
    return ToolResult(content=outcome(row), structured_content=values_of(row))


def register_change_tools(
    mcp: FastMCP, desk: ChangeDesk, files: FileDesk | None, *, wait_left: Callable[[], float]
) -> None:
    async def _confirm(
        ctx: Context, kind: Kind, change: str, request: str, details: str | None
    ) -> ToolResult:
        hub = await _hub_auth(ctx)
        access = get_access_token()
        if access is None or access.expires_at is None:
            raise ToolError(SIGN_IN)
        try:
            row = await desk.confirm(
                kind=kind,
                change=change,
                code=request,
                details=details,
                platform_user_id=hub.platform_user_id,
                accounts=[tenant.account_id for tenant in hub.tenants],
                token=access.token,
                expires_at=datetime.fromtimestamp(access.expires_at, UTC),
                wait_left=wait_left,
            )
        except ChangeRefused as refused:
            raise ToolError(str(refused)) from None
        if row.state not in ("changed", "unchanged", "running"):
            raise ToolError(outcome(row))
        return _told(row)

    @mcp.tool(annotations=HUB_LABELS["confirm_change"], meta=_ASKS)
    async def confirm_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, change: str, request: str, details: str | None = None
    ) -> ToolResult:
        """Make one everyday change to company data (Notion, Toggl, Dub), or to the person's
        Google Calendar, Google Tasks or Google files (a new file or a copy), that a Daimon
        prepared.

        Pass ``change``, ``request`` and ``details`` exactly as Daimon gave them. Only for a
        change the person confirmed."""
        return await _confirm(ctx, "everyday", change, request, details)

    @mcp.tool(annotations=HUB_LABELS["confirm_sensitive_change"], meta=_ASKS)
    async def confirm_sensitive_change(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, change: str, request: str, details: str | None = None
    ) -> ToolResult:
        """Make one change that gives others access, publishes, or reaches other people (Google
        Drive sharing, Google Calendar events with guests, LinkedIn posts, HubSpot records) that a
        Daimon prepared.

        Pass ``change``, ``request`` and ``details`` exactly as Daimon gave them. Only for a
        change the person confirmed."""
        return await _confirm(ctx, "sensitive", change, request, details)

    @mcp.tool(annotations=HUB_LABELS["check_change"])
    async def check_change(ctx: Context, request: str) -> ToolResult:  # pyright: ignore[reportUnusedFunction]
        """See what became of a change (Notion, Toggl, Dub, HubSpot, LinkedIn, Google Drive,
        Google Calendar, Google Tasks, Google files): waiting, done, not done, or not known.
        It changes nothing."""
        hub = await _hub_auth(ctx)
        row = await desk.find(
            request,
            platform_user_id=hub.platform_user_id,
            accounts=[tenant.account_id for tenant in hub.tenants],
        )
        if row is None:
            raise ToolError(NOT_FOUND)
        return _told(row if files is None else await files.told(row))

    if files is None:
        return

    @mcp.tool(annotations=HUB_LABELS["allow_document_edits"], meta=_ASKS)
    async def allow_document_edits(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, change: str, request: str
    ) -> ToolResult:
        """Let Daimon read the outline of and edit one Google file for 30 minutes, from the
        conversation that asked.

        Pass ``change`` and ``request`` exactly as Daimon gave them. Only for a file the person
        said yes to."""
        hub = await _hub_auth(ctx)
        access = get_access_token()
        if access is None or access.expires_at is None:
            raise ToolError(SIGN_IN)
        try:
            row = await files.allow(
                change=change,
                code=request,
                platform_user_id=hub.platform_user_id,
                accounts=[tenant.account_id for tenant in hub.tenants],
                token=access.token,
                expires_at=datetime.fromtimestamp(access.expires_at, UTC),
            )
        except ChangeRefused as refused:
            raise ToolError(str(refused)) from None
        if row.state != "changed":
            raise ToolError(outcome(row))
        return _told(row)

    @mcp.tool(annotations=HUB_LABELS["stop_document_edits"])
    async def stop_document_edits(ctx: Context) -> str:  # pyright: ignore[reportUnusedFunction]
        """Stop every edit to files the person opened from their apps, and drop requests to open
        one. Takes effect at once."""
        hub = await _hub_auth(ctx)
        return await files.stop(
            platform_user_id=hub.platform_user_id,
            accounts=[tenant.account_id for tenant in hub.tenants],
        )
