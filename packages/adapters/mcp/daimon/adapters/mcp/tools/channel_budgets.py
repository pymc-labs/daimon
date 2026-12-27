"""Channel budgets for platform admins acting directly with personal user credentials.

Chat execution, routines, external agent keys and operator tokens are refused.
Money crosses this boundary as decimal strings in both directions.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal, cast

import httpx
from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._authz_facts import mcp_subject
from daimon.adapters.mcp.tools._channel_policy import require_within_hold
from daimon.adapters.mcp.tools._channel_target import resolve_channel
from daimon.adapters.mcp.tools._ctx import (
    _auth,  # pyright: ignore[reportPrivateUsage]
    _require_platform_admin,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools._scopes import require_scope, scope_tags
from daimon.adapters.mcp.tools._web_url import WebUrl, tenant_links
from daimon.adapters.mcp.tools._words import admin_noun
from daimon.adapters.mcp.tools.setup_target import require_turn_origin
from daimon.core.authz import Action
from daimon.core.channel_budget import (
    BudgetSpec,
    ChannelBudgetError,
    ChannelBudgetStatus,
    describe_budget,
    get_channel_budget_status,
    load_budget_status,
    may_set_channel_budget,
    parse_budget_spec,
    require_alert_destination,
)
from daimon.core.channel_changes import ChannelActor, clear_budget, set_budget
from daimon.core.channel_post_check import alert_channel_problem
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.permissions import SEALED_REFUSAL
from daimon.core.security_audit import record_authz_denial, record_policy_decision
from daimon.core.stores import channel_budgets as store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.direct_messages import get_source_channel
from daimon.core.stores.domain import ChannelBudgetRow
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_active_origin, get_session_origin
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_PLATFORMS = ("discord", "slack", "teams")
_WEB = "web"
_NEEDS_CHANNEL = (
    "channel_id is required: pass your origin_context_id, the id from "
    '<channel role="parent_channel">, or the channel the user named.'
)


@dataclass(frozen=True)
class ChannelBudgetResult:
    """One channel's budget and what it has spent in the current window."""

    channel_id: str
    limit_usd: str
    window: str
    """'monthly' (UTC calendar month), 'total' (since starts_at, or ever) or 'fixed'."""
    starts_at: str | None
    ends_at: str | None
    spent_usd: str
    """Debited spend in the window, markup included."""
    remaining_usd: str
    active: bool
    """False before a total or fixed window's start, or after a fixed one ends: it gates nothing."""
    summary: str
    """The line to read back, e.g. '$1.20 of $5.00 (monthly)'."""
    on_limit: str = "stop"
    """'stop' refuses new turns at the limit; 'alert' only posts alerts."""
    alert_channel_id: str | None = None
    """Where an 'alert' budget posts; None is the workspace's support channel."""
    web_url: WebUrl = None
    """Set by ``set_channel_budget``: the channel's settings on the web, when there is one."""


@dataclass(frozen=True)
class ChannelBudgetLookup:
    """Result of get_channel_budget."""

    channel_id: str
    """The channel the budget applies to: a thread resolves to its parent."""
    budget: ChannelBudgetResult | None
    """None when the channel has no budget; only the balance and per-person caps apply."""


@dataclass(frozen=True)
class ClearChannelBudgetResult:
    channel_id: str
    cleared: bool
    """False when the channel had no budget to clear."""


def _needs_budget_admin(auth: AuthIdentity) -> str:
    return (
        f"Changing a channel's budget needs {admin_noun(auth.platform)}, and the caller is not "
        "one; a channel's own admins can't change it either. Tell them who can make it and give "
        "them a sentence that admin can say, preserving the requested action and channel. "
        "Do not retry."
    )


async def require_budget_write(runtime: McpRuntime, auth: AuthIdentity, channel_id: str) -> None:
    """Raise ``ToolError`` unless the caller may set, clear or raise ``channel_id``'s budget."""
    _require_platform_admin(auth)
    async with runtime.session_factory() as session:
        policy = await load_access_policy(session, tenant_id=auth.tenant_id)
    decision = may_set_channel_budget(
        policy, mcp_subject(auth, is_admin=auth.is_platform_admin), channel_id
    )
    if not decision:
        record_authz_denial(Action.SET_CHANNEL_BUDGET, decision.reason)
        if decision.reason == "sealed_channel":
            raise ToolError(f"{SEALED_REFUSAL} Nothing was changed. Do not retry.")
        raise ToolError(_needs_budget_admin(auth))
    record_policy_decision(Action.SET_CHANNEL_BUDGET, "allow")


def _actor(auth: AuthIdentity) -> ChannelActor:
    return ChannelActor(
        tenant_id=auth.tenant_id,
        account_id=auth.account_id,
        subject=mcp_subject(auth, is_admin=auth.is_platform_admin),
        surface="chat",
    )


def _result(status: ChannelBudgetStatus) -> ChannelBudgetResult:
    budget = status.budget
    return ChannelBudgetResult(
        channel_id=budget.channel_id,
        limit_usd=str(budget.limit_usd),
        window=budget.window,
        starts_at=budget.starts_at.isoformat() if budget.starts_at else None,
        ends_at=budget.ends_at.isoformat() if budget.ends_at else None,
        spent_usd=str(status.spent_usd),
        remaining_usd=str(status.remaining_usd),
        active=status.is_active,
        summary=describe_budget(status),
        on_limit=budget.on_limit,
        alert_channel_id=budget.alert_channel_id,
    )


def _require_platform(auth: AuthIdentity) -> str:
    if auth.platform not in _PLATFORMS:
        raise ToolError("channel budgets aren't available here")
    return cast(str, auth.platform)


def _require_channel_id(channel_id: str | None) -> str:
    if channel_id is None or not channel_id.strip():
        raise ToolError(
            'channel_id is required: the id from <channel role="parent_channel"> '
            "or the channel the user named."
        )
    return channel_id.strip()


async def _budget_channel(runtime: McpRuntime, auth: AuthIdentity, channel_id: str) -> str:
    """The channel id a budget is stored under, after confirming the caller can see it."""
    _require_platform(auth)
    return (await resolve_channel(runtime, auth, channel_id)).channel_id


def _is_dm_scope(thread_id: str) -> bool:
    return thread_id.startswith("dm:")


@dataclass(frozen=True)
class OriginSpend:
    """Where a tool call's spend is attributed: the channel and the agent that made it."""

    channel_id: str | None = None
    agent_id: str | None = None


async def origin_spend(
    sessionmaker: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    origin_context_id: str | None,
) -> OriginSpend:
    """The channel and agent a tool call's spend counts against: its turn's.

    The channel is the turn's parent channel. A DM counts toward the channel it was
    started from, and an agent key minted in a channel toward that channel. Both are
    None without a live origin of this caller and responder, or in an older DM, so the
    call is simply not attributed; one that names no origin counts as its session's running
    turn, which a model often leaves out; tools that need a channel use `require_turn_origin`
    instead, which explains the refusal. The agent is the origin's responder, unknown
    for a key bound to a channel since a key names its agent by a derived id only.

    A web chat's turn is the same, on the `web` platform: its token names the platform
    of the account it runs as, which may be a linked chat one.
    """
    bound = token_channel_id(auth)
    if bound is not None:
        return OriginSpend(channel_id=bound)
    if (
        auth.platform not in (*_PLATFORMS, _WEB)
        or auth.chat_session_id is None
        or not (origin_context_id or auth.chat_agent_id)
    ):
        return OriginSpend()
    try:
        origin_id = uuid.UUID(origin_context_id) if origin_context_id else None
    except ValueError:
        return OriginSpend()
    async with sessionmaker() as session:
        origin = None
        for platform in dict.fromkeys((cast(str, auth.platform), _WEB)):
            if origin_id is None:
                origin = await get_session_origin(
                    session,
                    tenant_id=auth.tenant_id,
                    account_id=auth.requester_account_id or auth.account_id,
                    platform=platform,
                    chat_session_id=auth.chat_session_id,
                    now=datetime.now(UTC),
                )
            else:
                origin = await get_active_origin(
                    session,
                    origin_id=origin_id,
                    tenant_id=auth.tenant_id,
                    account_id=auth.account_id,
                    platform=platform,
                    now=datetime.now(UTC),
                )
            if origin is not None:
                break
        # A chat turn's credential names its agent as chat_agent_id (`require_turn_origin`).
        executing_agent = auth.agent_id or auth.chat_agent_id
        if (
            origin is None
            or origin.chat_session_id != auth.chat_session_id
            or (
                executing_agent is not None
                and executing_agent
                != derive_agent_uuid(
                    tenant_id=auth.tenant_id, ma_agent_id=origin.responder_ma_agent_id
                )
            )
        ):
            return OriginSpend()
        agent_id = origin.responder_ma_agent_id
        if _is_dm_scope(origin.thread_id):
            return OriginSpend(
                channel_id=await get_source_channel(
                    session, tenant_id=auth.tenant_id, scope_id=origin.thread_id
                ),
                agent_id=agent_id,
            )
    return OriginSpend(channel_id=origin.parent_channel_id, agent_id=agent_id)


async def origin_budget_channel(
    sessionmaker: async_sessionmaker[AsyncSession],
    auth: AuthIdentity,
    origin_context_id: str | None,
) -> str | None:
    """The channel a tool call's spend counts against; see `origin_spend`."""
    return (await origin_spend(sessionmaker, auth, origin_context_id)).channel_id


async def _origin_channel(
    runtime: McpRuntime, auth: AuthIdentity, origin_context_id: str | None
) -> str:
    """The calling turn's parent channel, or its DM's source; the origin proves access."""
    if not origin_context_id:
        raise ToolError(_NEEDS_CHANNEL)
    origin = await require_turn_origin(runtime, auth, origin_context_id)
    if not _is_dm_scope(origin.thread_id):
        return origin.parent_channel_id
    async with runtime.session_factory() as session:
        source = await get_source_channel(
            session, tenant_id=auth.tenant_id, scope_id=origin.thread_id
        )
    if source is None:
        raise ToolError("a direct message belongs to no channel, so no channel budget applies")
    return source


async def _get_channel_budget_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    channel_id: str | None,
    origin_context_id: str | None = None,
) -> ChannelBudgetLookup:
    _require_platform_admin(auth)
    require_scope(auth, "tenant:read")
    platform = _require_platform(auth)
    if channel_id is not None and channel_id.strip():
        target = await _budget_channel(runtime, auth, channel_id.strip())
    else:
        target = await _origin_channel(runtime, auth, origin_context_id)
    await require_within_hold(runtime, auth, target, origin_context_id=origin_context_id)
    async with runtime.session_factory() as session:
        status = await get_channel_budget_status(
            session,
            tenant_id=auth.tenant_id,
            platform=platform,
            channel_id=target,
            now=datetime.now(UTC),
        )
    return ChannelBudgetLookup(
        channel_id=target, budget=_result(status) if status is not None else None
    )


async def _list_channel_budgets_impl(
    runtime: McpRuntime, auth: AuthIdentity
) -> list[ChannelBudgetResult]:
    _require_platform_admin(auth)
    require_scope(auth, "tenant:read")
    _require_platform_admin(auth)
    platform = _require_platform(auth)
    now = datetime.now(UTC)
    async with runtime.session_factory() as session:
        budgets = await store.list_channel_budgets(session, tenant_id=auth.tenant_id)
        return [
            _result(await load_budget_status(session, budget, now=now))
            for budget in budgets
            if budget.platform == platform
        ]


async def _set_channel_budget_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    *,
    channel_id: str,
    limit_usd: str,
    window: str,
    starts_at: str | None,
    ends_at: str | None,
    on_limit: str | None = None,
    alert_channel_id: str | None = None,
) -> ChannelBudgetResult:
    """Validate everything before the write: a refused call leaves no row behind."""
    _require_platform_admin(auth)
    require_scope(auth, "channels:write")
    platform = _require_platform(auth)

    def parse(current: ChannelBudgetRow | None) -> BudgetSpec:
        try:
            return parse_budget_spec(
                limit_usd=limit_usd,
                window=window,
                starts_at=starts_at,
                ends_at=ends_at,
                on_limit=on_limit,
                alert_channel_id=alert_channel_id,
                current=current,
            )
        except ChannelBudgetError as err:
            raise ToolError(f"{err}. Nothing was saved.") from err

    if on_limit is not None or alert_channel_id is None:
        parse(None)  # refused before any lookup or write; a lone alert_channel needs the row
    target = await _budget_channel(runtime, auth, _require_channel_id(channel_id))
    async with runtime.session_factory() as session:
        spec = parse(
            await store.get_channel_budget(
                session, tenant_id=auth.tenant_id, platform=platform, channel_id=target
            )
        )
    if alert_channel_id is not None:
        # As a support channel is: a channel of this workspace the caller can see.
        alert_id = await _budget_channel(runtime, auth, alert_channel_id)
        await _require_alert_channel_postable(runtime, auth, platform, alert_id)
        spec = replace(spec, alert_channel_id=alert_id)
    async with runtime.session_factory() as session:
        try:
            await require_alert_destination(
                session,
                spec,
                tenant_id=auth.tenant_id,
                platform=platform,
                settings=runtime.settings,
            )
        except ChannelBudgetError as err:
            raise ToolError(f"{err}. Nothing was saved.") from err
    await require_budget_write(runtime, auth, target)
    budget = await set_budget(
        runtime.session_factory,
        _actor(auth),
        platform=platform,
        channel_id=target,
        spec=spec,
    )
    async with runtime.session_factory() as session:
        return _result(await load_budget_status(session, budget, now=datetime.now(UTC)))


async def _require_alert_channel_postable(
    runtime: McpRuntime, auth: AuthIdentity, platform: str, channel_id: str
) -> None:
    async with runtime.session_factory() as session:
        tenant = await get_tenant(session, auth.tenant_id)
    if tenant is None:
        raise ToolError("Daimon isn't set up here. Nothing was saved.")
    async with httpx.AsyncClient(timeout=10.0) as http:
        problem = await alert_channel_problem(
            http,
            platform=platform,
            workspace_id=tenant.external_id,
            channel_id=channel_id,
            label=channel_id,
            settings=runtime.settings,
            sessionmaker=runtime.session_factory,
            fernet=runtime.fernet,
        )
    if problem is not None:
        raise ToolError(f"{problem} Nothing was saved.")


async def _clear_channel_budget_impl(
    runtime: McpRuntime, auth: AuthIdentity, channel_id: str
) -> ClearChannelBudgetResult:
    """Clear a channel's budget; a visible Discord thread clears its parent's.

    Any other id is used as given, so a budget on a channel since deleted or
    hidden can still be cleared.
    """
    _require_platform_admin(auth)
    require_scope(auth, "channels:write")
    platform = _require_platform(auth)
    target = (
        await resolve_channel(runtime, auth, _require_channel_id(channel_id), lenient=True)
    ).channel_id
    await require_budget_write(runtime, auth, target)
    cleared = await clear_budget(
        runtime.session_factory, _actor(auth), platform=platform, channel_id=target
    )
    return ClearChannelBudgetResult(channel_id=target, cleared=cleared)


def register_channel_budget_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(tags={"discord", "slack", "teams", *scope_tags("tenant:read")})
    async def get_channel_budget(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, channel_id: str | None = None, origin_context_id: str | None = None
    ) -> ChannelBudgetLookup:
        """Show a channel's spending budget: its limit, window and what it has spent.

        Pass the channel id; a thread id resolves to its parent channel. Only a
        platform admin acting directly with a personal CLI
        credential may read budgets; chat and routines are refused. ``budget`` is null when the
        channel has none. Read ``summary`` back to the user.
        """
        return await _get_channel_budget_impl(
            runtime, await _auth(ctx), channel_id, origin_context_id
        )

    @mcp.tool(tags={"admin", *scope_tags("tenant:read")})
    async def list_channel_budgets(ctx: Context) -> list[ChannelBudgetResult]:  # pyright: ignore[reportUnusedFunction]
        """List channel budgets with a personal platform-admin CLI credential."""
        return await _list_channel_budgets_impl(runtime, await _auth(ctx))

    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def set_channel_budget(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        channel_id: str,
        limit_usd: str,
        window: Literal["monthly", "total", "fixed"],
        starts_at: str | None = None,
        ends_at: str | None = None,
        on_limit: Literal["stop", "alert"] | None = None,
        alert_channel_id: str | None = None,
    ) -> ChannelBudgetResult:
        """Set or replace a channel's spending budget. Admin-only.

        With ``on_limit`` ``stop``, once the channel's spend in the window
        reaches ``limit_usd`` (a decimal string such as ``"25.00"``; ``"0"``
        stops the channel), new turns there are refused, including routines
        that post there. With ``alert``, turns continue and Daimon posts an
        alert at the limit and each further multiple, to ``alert_channel_id``
        or the support channel. Omitted, ``on_limit`` keeps the budget's mode;
        a new budget stops. Spend is the channel's debits, markup included.

        ``window``: ``monthly`` resets each UTC calendar month and takes no
        dates; ``total`` counts everything since ``starts_at`` (or ever);
        ``fixed`` counts only between ``starts_at`` and ``ends_at`` and gates
        nothing outside them. Dates are ISO 8601, read as UTC without an
        offset. A thread id resolves to its parent channel.
        """
        auth = await _auth(ctx)
        result = await _set_channel_budget_impl(
            runtime,
            auth,
            channel_id=channel_id,
            limit_usd=limit_usd,
            window=window,
            starts_at=starts_at,
            ends_at=ends_at,
            on_limit=on_limit,
            alert_channel_id=alert_channel_id,
        )
        links = await tenant_links(runtime, auth)
        url = None if links is None else links.channel(result.channel_id)
        return result if url is None else replace(result, web_url=url)

    @mcp.tool(tags={"admin", *scope_tags("channels:write")})
    async def clear_channel_budget(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, channel_id: str
    ) -> ClearChannelBudgetResult:
        """Remove a channel's spending budget, so only the balance and caps apply. Admin-only.

        A thread id clears its parent channel's budget.
        """
        return await _clear_channel_budget_impl(runtime, await _auth(ctx), channel_id)
