"""The push door for away statuses: a feed replaces its statuses for the workspace.

Two callers see it, and no other: an operator token with the `away:write` scope (an admin still
stands behind it), and an admin's workflow Action step (`ADMIN_STEP_TOOLS`), which is checked
against the run-as person's standing now. Every other caller has the tool hidden
(`server.py`). What a status means, and what a feed may push, is
`daimon.core.away`'s; the rows are `daimon.core.stores.away`'s.
"""

from __future__ import annotations

from datetime import UTC, datetime

import structlog
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
    _require_admin,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._scopes import require_operator_scope, scope_tags
from daimon.core.admin_steps import NOT_ADMIN, UNCHECKED, may_run_admin_step
from daimon.core.away import AwayStatusEntry, FeedError, check_feed, clean_source
from daimon.core.stores import away as store
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import BaseModel

log = structlog.get_logger(__name__)


class AwayFeedResult(BaseModel):
    source: str
    stored: int
    """Statuses now kept for this source."""
    dropped: int
    """Statuses in the push that had already ended, left out."""


async def _replace(
    runtime: McpRuntime, auth: AuthIdentity, source: str, statuses: list[AwayStatusEntry]
) -> AwayFeedResult:
    if auth.action_step:
        # The credential reads non-admin by design; the run-as person's standing is asked now.
        answer = await may_run_admin_step(
            runtime.session_factory,
            runtime.settings,
            tenant_id=auth.tenant_id,
            account_id=auth.account_id,
        )
        if answer == "refused":
            raise ToolError(NOT_ADMIN)
        if answer == "unknown":
            raise ToolError(UNCHECKED)
    else:
        require_operator_scope(auth, "away:write")
        _require_admin(auth)
    if auth.platform is None:
        raise ToolError("Away statuses are not available here: this team has no chat platform.")
    try:
        name = clean_source(source)
        now = datetime.now(UTC)
        kept, dropped = check_feed(statuses, now=now)
    except FeedError as err:
        raise ToolError(f"{err} Nothing changed.") from err
    async with runtime.session_factory.begin() as session:
        stored = await store.replace_feed(
            session,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            source=name,
            entries=kept,
            now=now,
        )
    log.info("away.feed_replaced", source=name, stored=stored, dropped=dropped)
    return AwayFeedResult(source=name, stored=stored, dropped=dropped)


def register_away_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags=scope_tags("away:write"))
    async def replace_away_statuses(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, source: str, statuses: list[AwayStatusEntry]
    ) -> AwayFeedResult:
        """Replace every away status a feed has given this workspace, in one step. Only an
        admin's workflow Action step or an API token with the away:write permission can call
        it.

        ``source`` names the feed, such as ``leave-calendar``: up to 32 lowercase letters,
        digits, dots, dashes or underscores, and never ``self``. Each of ``statuses`` is a
        person (``platform_user_id``, the chat platform's own id for them), a ``kind``
        (``away`` or ``limited``) and ``starts_at`` and ``ends_at``, both with a time zone,
        such as ``2026-12-24T00:00:00+08:00``. At most 5000 statuses, each ending after it
        starts. A status that has already ended is left out and counted in ``dropped``.
        Everything this source gave before is removed in the same step, so pushing the
        same list again changes nothing, and an empty list clears the source. People's own
        ``/away`` statuses and other sources are not touched. When someone says ``/back``,
        a status from here that started at or before then stops applying to them. Where Away
        reactions is on, a message in an internal room that mentions a person away gets a
        beach umbrella, or a turtle for limited.
        """
        return await _replace(runtime, await _auth(ctx), source, statuses)


__all__ = ["register_away_tools"]
