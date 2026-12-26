"""Channel and agent rules.

``register_channel_rule_tools`` wires the closures. Channel and agent rules
use ``SET_CHANNEL_RULE`` and ``SET_AGENT_RULE``: server admins and operator
credentials with ``channels:write`` only. Approval-gate changes are deliberately
absent: only native /here controls may change them.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from typing import cast

import discord
import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._channel_target import parse_channel_target
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._scopes import require_scope, scope_tags
from daimon.adapters.mcp.tools._web_url import WebUrl, tenant_links
from daimon.adapters.mcp.tools.discord._client import (
    _require_bot_token,  # pyright: ignore[reportPrivateUsage]
    _require_guild_id,  # pyright: ignore[reportPrivateUsage]
    rest_client,
)
from daimon.adapters.mcp.tools.slack._client import (
    _require_team_id,  # pyright: ignore[reportPrivateUsage]
    slack_web_client,
)
from daimon.adapters.mcp.tools.teams._directory import locate_channel, require_client
from daimon.core.access_policy import ChannelReaders, ChannelWriters
from daimon.core.admin_actions import DelegatedAction
from daimon.core.agent_pins import POLICY_UNREADABLE_REFUSAL
from daimon.core.authz import Action
from daimon.core.channel_ids import InvalidChannelId, normalize_channel_id
from daimon.core.channel_rules import (
    ChannelRuleRefused,
    rule_failure_message,
    set_agent_rule,
    set_channel_rule,
)
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import DaimonError
from daimon.core.github_connect_cards import repos_come_too_line
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.security_audit import record_authz_denial
from daimon.core.stores.access_policy import AccessPolicyUnreadable, load_access_policy
from daimon.core.stores.github_connected_repos import agent_repo_summary
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from slack_sdk.errors import SlackApiError


@dataclass(frozen=True)
class SetChannelRuleResult:
    """Result returned from set_channel_rule."""

    channel_id: str
    readers: ChannelReaders
    writers: ChannelWriters
    own_agent: str | None
    """The agent this call made the channel's own."""
    copied_from: str | None
    """The agent copied to make it, when this call made one."""
    released_agents: list[str]
    changed: bool
    note: str
    web_url: WebUrl = None
    """The channel's settings on the web, when the workspace has a web app and the caller
    may open it."""


@dataclass(frozen=True)
class SetAgentRuleResult:
    """Result returned from set_agent_rule."""

    agent_name: str
    runs_in: list[str] | None
    changed: bool
    note: str
    web_url: WebUrl = None
    """The agent's page on the web, when the workspace has a web app and the caller may open it."""


def _platform(auth: AuthIdentity) -> str:
    if auth.platform not in ("discord", "slack", "teams"):
        raise ToolError("Rules aren't available here.")
    return auth.platform


def _channel(auth: AuthIdentity, channel_id: str) -> str:
    platform = _platform(auth)
    try:
        channel = normalize_channel_id(
            platform, parse_channel_target(platform, channel_id).channel_id
        )
    except InvalidChannelId as exc:
        raise ToolError(f"{exc}. Nothing was changed.") from exc
    return channel


async def _channel_label(runtime: McpRuntime, auth: AuthIdentity, channel_id: str) -> str | None:
    """The channel's name, to name a copied agent after; None when it can't be read."""
    try:
        if auth.platform == "discord":
            guild_id = _require_guild_id(auth)
            async with rest_client(_require_bot_token(runtime)) as client:
                channel = await client.fetch_channel(int(channel_id))
            if isinstance(channel, discord.abc.GuildChannel) and str(channel.guild.id) == guild_id:
                return channel.name
            return None
        if auth.platform == "teams":
            client, _ = require_client(runtime, auth)
            return (await locate_channel(runtime, auth, client, channel_id)).channel_name
        client = await slack_web_client(runtime, team_id=_require_team_id(auth))
        info = await client.conversations_info(channel=channel_id)  # pyright: ignore[reportUnknownMemberType]
        name = cast("dict[str, object]", info["channel"]).get("name")
        return name if isinstance(name, str) else None
    except (ToolError, discord.HTTPException, SlackApiError, httpx.HTTPError, ValueError):
        return None


def _refused(exc: DaimonError, action: Action) -> ToolError:
    if isinstance(exc, ChannelRuleRefused) and exc.reason in ("admin_required", "sealed_channel"):
        record_authz_denial(action, exc.reason)
    return ToolError(f"{rule_failure_message(exc)} Tell the caller.")


async def _set_channel_rule_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    readers: ChannelReaders | None = None,
    writers: ChannelWriters | None = None,
    copy_from: str | None = None,
    release_agents: bool = False,
) -> SetChannelRuleResult:
    require_scope(auth, "channels:write")
    channel = _channel(auth, channel_id)
    if readers is None and writers is None and not release_agents:
        raise ToolError("Pass readers, writers or release_agents. Nothing was changed.")
    label = await _channel_label(runtime, auth, channel) if copy_from is not None else None

    async def start_copy(
        source_name: str, source_ma_agent_id: str, copy_name: str, copy_ma_agent_id: str
    ) -> None:
        """A channel's copy of an agent on GPT or Gemini starts there too (sweep item 3).

        Called by core right after the fork, inside its archive-on-failure: any error
        here (a failed read included) archives the copy before the channel names it.
        """
        from daimon.adapters.mcp.tools.agents import (
            source_backend_for_copy,
            start_copy_on_source_backend,
        )

        carry = await source_backend_for_copy(
            runtime, auth, source_name=source_name, source_ma_agent_id=source_ma_agent_id
        )
        await start_copy_on_source_backend(
            runtime,
            auth,
            carry=carry,
            copy_name=copy_name,
            copy_ma_agent_id=copy_ma_agent_id,
        )

    try:
        change = await set_channel_rule(
            runtime.client,
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            platform=_platform(auth),
            channel_id=channel,
            readers=readers,
            writers=writers,
            subject=mcp_subject(auth, is_admin=auth.admin_for(DelegatedAction.CHANNEL_PERMISSIONS)),
            default=runtime.deployment_default,
            actor_account_id=auth.account_id,
            copy=copy_from is not None,
            copy_from=copy_from,
            channel_label=label,
            settings=runtime.settings,
            release_agents=release_agents,
            start_copy=start_copy,
        )
    except AccessPolicyUnreadable as exc:
        raise ToolError(POLICY_UNREADABLE_REFUSAL) from exc
    except DaimonError as exc:
        raise _refused(exc, Action.SET_CHANNEL_RULE) from exc
    notes = list(change.notes)
    # A released agent runs wherever it is set to answer again.
    for name in change.released:
        if await _has_repos(runtime, tenant_id=auth.tenant_id, agent_name=name):
            notes.append(repos_come_too_line(name))
    return SetChannelRuleResult(
        channel_id=change.channel_id,
        readers=change.rule.readers,
        writers=change.rule.writers,
        own_agent=change.agent_name,
        copied_from=change.copied_from,
        released_agents=list(change.released),
        changed=change.changed,
        note=" ".join(notes),
    )


async def _set_agent_rule_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    agent_name: str,
    runs_in: list[str] | None,
) -> SetAgentRuleResult:
    require_scope(auth, "channels:write")
    channels = [_channel(auth, channel) for channel in runs_in] if runs_in is not None else None
    try:
        async with runtime.session_factory() as session:
            prior = (await load_access_policy(session, tenant_id=auth.tenant_id)).agent_rules.get(
                agent_name.strip()
            )
        before = prior.runs_in if prior is not None else None
        change = await set_agent_rule(
            runtime.client,
            runtime.session_factory,
            tenant_id=auth.tenant_id,
            platform=_platform(auth),
            agent_name=agent_name.strip(),
            runs_in=channels,
            subject=mcp_subject(auth, is_admin=auth.admin_for(DelegatedAction.CHANNEL_PERMISSIONS)),
            actor_account_id=auth.account_id,
            surface="chat",
            default=runtime.deployment_default,
        )
    except AccessPolicyUnreadable as exc:
        raise ToolError(POLICY_UNREADABLE_REFUSAL) from exc
    except DaimonError as exc:
        raise _refused(exc, Action.SET_AGENT_RULE) from exc
    notes = list(change.notes)
    if (
        change.changed
        and _widens(before, change.runs_in)
        and await _has_repos(runtime, tenant_id=auth.tenant_id, agent_name=change.agent_name)
    ):
        notes.append(repos_come_too_line(change.agent_name))
    result = SetAgentRuleResult(
        agent_name=change.agent_name,
        runs_in=list(change.runs_in) if change.runs_in is not None else None,
        changed=change.changed,
        note=" ".join(notes),
    )
    return await _with_agent_link(runtime, auth, result, change.agent_id)


async def _with_agent_link(
    runtime: McpRuntime, auth: AuthIdentity, result: SetAgentRuleResult, agent_id: str | None
) -> SetAgentRuleResult:
    """`result` with the agent's page on the web, when there is one for this caller."""
    if agent_id is None:
        return result
    links = await tenant_links(runtime, auth)
    url = None if links is None else links.agent(agent_id)
    return result if url is None else replace(result, web_url=url)


def _widens(before: tuple[str, ...] | None, after: tuple[str, ...] | None) -> bool:
    """Whether a rule change lets the agent run somewhere it couldn't before.

    No rule (None) runs it wherever it is set to answer, so dropping a rule or
    naming a new channel widens it; narrowing never does.
    """
    if before is None:
        return False
    return after is None or bool(set(after) - set(before))


async def _has_repos(runtime: McpRuntime, *, tenant_id: uuid.UUID, agent_name: str) -> bool:
    agent = await find_agent_by_daimon_tag(
        runtime.client, tenant_id=tenant_id, name=agent_name, records=runtime.session_factory
    )
    if agent is None:
        return False
    async with runtime.session_factory() as session:
        summary = await agent_repo_summary(session, tenant_id=tenant_id)
    return bool(summary.by_agent.get(derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)))


def register_channel_rule_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def set_channel_rule(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        readers: ChannelReaders | None = None,
        writers: ChannelWriters | None = None,
        copy_from: str | None = None,
        release_agents: bool = False,
    ) -> SetChannelRuleResult:
        """Set who can read a channel and who can post there. Requires an
        admin. Leave one out to keep it.

        ``readers``: ``any``; ``inside``, Daimon repeats this channel only inside it,
        and where the platform has them, in a private chat to a person who can open it
        (the result says whether this one does); or ``own``,
        which also keeps it to its own agents: only they run and show there, and they
        run and show nowhere else. ``writers``: ``any``; ``own`` (only with readers
        ``own``); or ``none``, nothing posts there, daimon included.

        To isolate a channel so nothing leaks in or out, set readers and writers
        ``own``. Its default agent becomes its own agent, by an agent rule naming the
        channel alone; it must be custom and answer nowhere else. Otherwise pass
        ``copy_from`` (an agent name, usually the one answering there) to copy that
        agent, without credentials, as the channel's default. To make agent X the only
        agent in a channel, set the channel's default to X first. ``release_agents``
        drops the rules of the agents kept to the channel, once readers aren't ``own``.
        Rules are per channel: ``channel_id`` names a channel, never a thread. Pass
        the parent channel's id from turn_controls (``parent_channel_id``).
        """
        auth = await _auth(ctx)
        result = await _set_channel_rule_impl(
            runtime,
            auth,
            channel_id=channel_id,
            readers=readers,
            writers=writers,
            copy_from=copy_from,
            release_agents=release_agents,
        )
        links = await tenant_links(runtime, auth)
        url = None if links is None else links.channel(result.channel_id)
        return result if url is None else replace(result, web_url=url)

    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def set_agent_rule(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, agent_name: str, runs_in: list[str] | None
    ) -> SetAgentRuleResult:
        """Set where an agent runs: only in the ``runs_in`` channels and their threads,
        or, with null, wherever it is set to answer; an empty list runs it nowhere.
        Requires an admin.

        Outside its rule its turns are refused. An agent with a rule messages only
        whoever asked, asks before publishing, and can't be copied. A channel's own
        agent keeps its rule until that channel's readers change (``set_channel_rule``).
        Naming a channel only its own agents read makes the agent one of them, so name
        that channel alone.
        """
        auth = await _auth(ctx)
        return await _set_agent_rule_impl(runtime, auth, agent_name=agent_name, runs_in=runs_in)
