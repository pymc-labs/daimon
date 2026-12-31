"""Current-place status tool with short text and complete structured facts."""

from __future__ import annotations

from typing import Any, cast

import discord
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import (
    OPEN_READ_POLICY,
    caller_is_foreign,
    load_read_policy,
)
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._rule_view import load_isolation_view
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.discord._read import (
    _list_channels_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.slack._client import slack_web_client
from daimon.adapters.mcp.tools.slack._read import (
    _slack_list_channels_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.teams._directory import split_thread
from daimon.adapters.mcp.tools.teams._read import (
    _teams_list_channels_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.agent_details import GitHubDeploymentFacts
from daimon.core.here_card import HereCard, for_foreign_sender, load_here_card
from daimon.core.teams_threads import conversation_of
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from slack_sdk.errors import SlackApiError


async def _setter_display_name(
    runtime: McpRuntime, auth: AuthIdentity, external_id: str
) -> str | None:
    """Resolve a human-readable name; failed lookups never expose a mention."""
    if auth.external_id is None:
        return None
    if auth.platform == "discord":
        try:
            async with rest_client(_require_bot_token(runtime)) as client:
                guild = await client.fetch_guild(int(auth.external_id))
                member = await guild.fetch_member(int(external_id))
                return member.display_name
        except (discord.HTTPException, ToolError, ValueError):
            return None
    if auth.platform == "slack":
        try:
            client = await slack_web_client(runtime, team_id=auth.external_id)
            response = await client.users_info(user=external_id)  # pyright: ignore[reportUnknownMemberType]
        except (SlackApiError, ToolError):
            return None
        user = cast(dict[str, Any], response.get("user") or {})
        profile = cast(dict[str, Any], user.get("profile") or {})
        return (
            str(profile.get("display_name") or user.get("real_name") or user.get("name") or "")
            or None
        )
    return None


async def _require_thread_in_channel(
    runtime: McpRuntime, auth: AuthIdentity, channel_id: str, thread_id: str
) -> None:
    """Reject a thread from another channel before loading its rule or binding."""
    if auth.platform == "discord":
        try:
            async with rest_client(_require_bot_token(runtime)) as client:
                thread = await client.fetch_channel(int(thread_id))
        except (discord.HTTPException, ValueError) as exc:
            raise ToolError("thread does not belong to this channel") from exc
        if not isinstance(thread, discord.Thread) or str(thread.parent_id) != channel_id:
            raise ToolError("thread does not belong to this channel")
    elif auth.platform == "slack":
        if auth.external_id is None:
            raise ToolError("thread does not belong to this channel")
        try:
            client = await slack_web_client(runtime, team_id=auth.external_id)
            response = await client.conversations_replies(  # pyright: ignore[reportUnknownMemberType]
                channel=channel_id, ts=thread_id, limit=1
            )
        except (SlackApiError, ToolError) as exc:
            raise ToolError("thread does not belong to this channel") from exc
        messages = cast(list[dict[str, Any]], response.get("messages") or [])
        if not messages or str(messages[0].get("ts")) != thread_id:
            raise ToolError("thread does not belong to this channel")
    elif auth.platform == "teams":
        # A Teams thread id names its channel: `19:…;messageid=<root>`.
        channel, root = split_thread(conversation_of(thread_id))
        if channel != channel_id or root is None:
            raise ToolError("thread does not belong to this channel")


async def _where_am_i_impl(
    runtime: McpRuntime, auth: AuthIdentity, channel_id: str | None, thread_id: str | None
) -> HereCard:
    channel_id = channel_id or (auth.hold.channel_id if auth.hold else token_channel_id(auth))
    if channel_id is None:
        raise ToolError("The current channel is unknown; pass its parent channel id.")
    # A held credential describes and lists only the channel it is held to.
    read = (
        await load_read_policy(runtime, auth, origin_context_id=None)
        if auth.hold is not None
        else OPEN_READ_POLICY
    )
    read.require(channel_id)
    caller = await load_isolation_view(runtime, auth)
    if caller.home_place(channel_id) != caller.inside_channel_id:
        raise ToolError("That channel is outside this conversation's home.")
    category_id: str | None = None
    if auth.platform == "discord":
        rows = await _list_channels_impl(runtime, auth, read)
        visible = {row.id for row in rows}
        if channel_id not in visible:
            raise ToolError("missing channel access")
        category_id = next(row.category_id for row in rows if row.id == channel_id)
    elif auth.platform == "slack":
        visible = {row.id for row in await _slack_list_channels_impl(runtime, auth, read)}
        if channel_id not in visible:
            raise ToolError("missing channel access")
    elif auth.platform == "teams":
        visible = {row.id for row in await _teams_list_channels_impl(runtime, auth, read)}
        if channel_id not in visible:
            raise ToolError("missing channel access")
    else:
        raise ToolError("where_am_i works only in a channel conversation")
    if thread_id is not None:
        await _require_thread_in_channel(runtime, auth, channel_id, thread_id)
    foreign = auth.platform == "teams" and await caller_is_foreign(runtime, auth)
    async with runtime.session_factory() as session:
        card = await load_here_card(
            session,
            runtime.client,
            tenant_id=auth.tenant_id,
            platform=auth.platform,
            channel_id=channel_id,
            thread_id=thread_id,
            category_id=category_id,
            default=runtime.deployment_default,
            github=GitHubDeploymentFacts(
                app_configured=runtime.settings.github_app.app_id is not None
                and runtime.settings.github_app.private_key is not None,
            ),
            public_mcp_url=str(runtime.settings.mcp.public_url)
            if runtime.settings.mcp.public_url is not None
            else None,
            # This result enters the model's channel turn and can be repeated
            # to everyone there. Admin-only views belong in private surfaces.
            is_admin=False,
            caller_account_id=auth.account_id,
            requester_id=auth.platform_user_id
            if auth.signed_in_person or auth.is_chat_execution
            else None,
            event_role_ids=auth.answer_role_ids,
            # Teams has no live name lookup here; the card then uses the stored name.
            resolve_setter_display=None
            if auth.platform == "teams"
            else lambda external_id: _setter_display_name(runtime, auth, external_id),
            visible_channel_ids=visible,
            bot_can_view=None,
            caller_can_view=True,
            records=runtime.session_factory,
        )
    # Someone from another organisation has no 1:1 chat to send `setup` in.
    return for_foreign_sender(card) if foreign else card


def register_here_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool
    async def where_am_i(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, channel_id: str | None = None, thread_id: str | None = None
    ) -> HereCard:
        """Return the short who-answers-here text and the full structured facts.
        Use this when someone asks which agent you are, who answers here, whether
        you can see a channel, which channel or agent rule applies, whether
        publishing needs approval, or whose token or sign-in you hold. Never
        guess these facts from the conversation. Pass the parent channel id
        from turn controls and the current thread id when present. A bound
        coding token can omit channel_id. Channel turns only. Unknown visibility is
        reported as unknown.
        """
        return await _where_am_i_impl(runtime, await _auth(ctx), channel_id, thread_id)
