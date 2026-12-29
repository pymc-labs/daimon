"""Delivers the channel budget notice (`daimon.core.channel_budget_notice`) by member DM,
and an alert-only budget's alert in its channel."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import timedelta
from typing import cast

import aiohttp
import structlog
from daimon.adapters.discord.card import notice_card
from daimon.adapters.discord.names import server_name
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_gate import audience_fact
from daimon.core.authz import Action, Place, Subject, authorize
from daimon.core.channel_budget_notice import (
    AlertOutcome,
    BudgetAlert,
    BudgetAlerter,
    BudgetNotice,
    BudgetNotifier,
)
from daimon.core.config import env_dm_policy
from daimon.core.discord_card import card_blocks, component_text
from daimon.core.dm_access import roles_by_membership, sender_admits
from daimon.core.notice_facts import thing_in
from daimon.core.stores.watches import (
    REFUSED,
    UNCLEAR,
    NoticeAttempt,
    Refused,
    SentNotice,
    Unclear,
)
from daimon.core.turn.deps import TurnDeps
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

log = structlog.get_logger()

OpenDm = Callable[[int, int], Awaitable[discord.abc.Messageable]]


def discord_budget_notifier(
    runtime: DiscordRuntime,
    open_dm: OpenDm,
    is_closed: Callable[[], bool],
    client: discord.Client | None = None,
) -> BudgetNotifier:
    """DM each recipient the DM policy allows who is still a human member of the guild.

    With `client` the notice names the server, since an admin may run Daimon in several.

    Once the client is closed nothing more can be sent, so the rest count as
    undelivered rather than raising: with none delivered the window is freed.
    """

    async def send(notice: BudgetNotice) -> int:
        policies = runtime.settings.direct_message_policies
        server = server_name(client, notice.workspace_id) if client is not None else None
        text = notice.text(thing_in(f"<#{notice.channel_id}>", server))
        delivered = 0

        async def admits(user_id: str) -> bool:
            return await _default_agent_admits(
                runtime, notice.tenant_id, notice.workspace_id, user_id
            )

        for user_id in await notice.allowed_recipients(
            env_dm_policy(policies, notice.tenant_id), admits
        ):
            if is_closed():
                log.info("channel_budget.notice_undelivered", err_type="ClientClosed")
                break
            try:
                landed = await _deliver_notice(
                    open_dm, workspace_id=notice.workspace_id, recipient_id=user_id, text=text
                )
                delivered += int(landed)
            except (discord.HTTPException, LookupError, ValueError) as exc:
                log.info("channel_budget.notice_undelivered", err_type=type(exc).__name__)
            except RuntimeError as exc:
                # aiohttp's "Session is closed": the client closed mid-notice, nothing went out.
                if not is_closed():
                    raise
                log.info("channel_budget.notice_undelivered", err_type=type(exc).__name__)
                break
        return delivered

    return send


def discord_budget_alerter(
    client: discord.Client, sessionmaker: async_sessionmaker[AsyncSession] | None = None
) -> BudgetAlerter:
    """Post the alert as a neutral card; `refused` when the channel is gone or closed to Daimon.

    With `sessionmaker` the alert takes the room-audience gate (`audience_hold`) first: it
    names another channel and what it spent, so a destination that outsiders can read gets
    none (`refused`: the claim stays and the next multiple tries again). A background alert
    runs under no hold. An audience that cannot be read is `failed`, tried again next poll.
    The deployment's own alert channel, in another workspace, is the operator's and not gated.
    """

    async def audience_refuses(alert: BudgetAlert, channel: object) -> bool | None:
        """True when the gate refuses, None when it cannot say, False when it passes."""
        if sessionmaker is None or not alert.own:
            return False
        parent = str(channel.parent_id) if isinstance(channel, discord.Thread) else None
        try:
            fact = await audience_fact(
                sessionmaker,
                tenant_id=alert.tenant_id,
                platform="discord",
                channel_id=alert.destination_id,
                parent_id=parent,
                hold=None,
            )
        except Exception as exc:
            log.warning("channel_budget.alert_audience_unreadable", err_type=type(exc).__name__)
            return None
        return fact is not None and not authorize(
            TenantAccessPolicy(),
            subject=Subject(),
            action=Action.POST,
            place=Place(channel_id=alert.destination_id, parent_channel_id=parent),
            audience=fact,
        )

    async def send(alert: BudgetAlert) -> AlertOutcome:
        try:
            channel_id = int(alert.destination_id)
            channel = client.get_channel(channel_id) or await client.fetch_channel(channel_id)
            if not isinstance(channel, discord.abc.Messageable):
                return "refused"
            refused = await audience_refuses(alert, channel)
            if refused is None:
                return "failed"
            if refused:
                log.info("channel_budget.alert_refused", err_type="audience_contained")
                return "refused"
            guild = client.get_guild(int(alert.workspace_id))
            ref = alert.channel_ref(f"<#{alert.channel_id}>", guild.name if guild else None)
            await channel.send(
                view=notice_card(alert.text(ref)),
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except (discord.Forbidden, discord.NotFound, ValueError) as exc:
            log.info("channel_budget.alert_refused", err_type=type(exc).__name__)
            return "refused"
        except discord.HTTPException as exc:
            log.info("channel_budget.alert_undelivered", err_type=type(exc).__name__)
            return "failed"
        return "sent"

    return send


def with_budget_notifier(
    runtime: DiscordRuntime,
    open_dm: OpenDm,
    is_closed: Callable[[], bool],
    client: discord.Client | None = None,
) -> DiscordRuntime:
    """`runtime` whose turns send the notice; a stand-in test runtime comes back unchanged.

    With `client`, a recipient matched by a stored role must still hold it.
    """
    real = cast(object, runtime)
    deps = cast(object, runtime.turn_deps)
    if not isinstance(real, DiscordRuntime) or not isinstance(deps, TurnDeps):
        return runtime
    return replace(
        real,
        turn_deps=replace(
            deps,
            budget_notifier=discord_budget_notifier(real, open_dm, is_closed, client),
        ),
    )


async def _default_agent_admits(
    runtime: DiscordRuntime, tenant_id: uuid.UUID, guild_id: str, recipient_id: str
) -> bool:
    """A notice has no sending agent: the workspace default agent's grant decides, by roles."""
    return await sender_admits(
        runtime.turn_deps.sessionmaker,
        tenant_id=tenant_id,
        agent_name=None,
        user_id=recipient_id,
        groups=roles_by_membership(
            runtime.turn_deps.membership_resolver, tenant_id=tenant_id, guild_id=guild_id
        ),
    )


async def send_member_notice(
    runtime: DiscordRuntime,
    open_dm: OpenDm,
    is_closed: Callable[[], bool],
    *,
    tenant_id: uuid.UUID,
    workspace_id: str,
    recipient_id: str,
    text: str,
) -> bool:
    """Existing private member-notice transport, also used for watch migration DMs."""
    policy = env_dm_policy(runtime.settings.direct_message_policies, tenant_id)
    if is_closed() or not policy.allows(recipient_id):
        return False
    if not await _default_agent_admits(runtime, tenant_id, workspace_id, recipient_id):
        return False
    return await _deliver_notice(
        open_dm, workspace_id=workspace_id, recipient_id=recipient_id, text=text
    )


async def _deliver_notice(
    open_dm: OpenDm, *, workspace_id: str, recipient_id: str, text: str
) -> bool:
    try:
        dm = await open_dm(int(workspace_id), int(recipient_id))
        await dm.send(view=notice_card(text), allowed_mentions=discord.AllowedMentions.none())
        return True
    except (discord.HTTPException, LookupError, ValueError):
        return False


# Discord's clock and ours can disagree; look a little before the earlier attempt.
_HISTORY_SKEW = timedelta(minutes=1)
# Unknown Member, Unknown User, Cannot send messages to this user (DMs closed or blocked).
_UNREACHABLE_CODES = frozenset({10007, 10013, 50007})


def _is_notice(message: discord.Message, text: str) -> bool:
    """Whether `message` is the notice `text`: as a card, or as the plain text it once was."""
    shown = "\n".join(component_text(message.components))
    return shown == "\n".join(card_blocks(text)) or message.content == text


async def send_watch_notice(
    runtime: DiscordRuntime,
    open_dm: OpenDm,
    is_closed: Callable[[], bool],
    *,
    bot_user_id: int | None,
    tenant_id: uuid.UUID,
    workspace_id: str,
    recipient_id: str,
    text: str,
    attempt: NoticeAttempt,
) -> SentNotice | Unclear | Refused | None:
    """The member-notice transport for watch owner notices, sent at most once per notice.

    The nonce makes Discord return the first message for a concurrent resend
    within its dedup window. After an earlier attempt the DM is read first, and a
    matching message from the bot counts as sent. A failed read sends nothing,
    so the claim retries later. A timeout or server error on the send itself is
    `UNCLEAR`: Discord may have stored the message, so the next attempt checks.
    An owner Discord will never deliver to (a bot, gone from the server, DMs
    closed or the bot blocked) is `REFUSED`.
    """
    policy = env_dm_policy(runtime.settings.direct_message_policies, tenant_id)
    if is_closed() or not policy.allows(recipient_id):
        return None
    if not await _default_agent_admits(runtime, tenant_id, workspace_id, recipient_id):
        return None
    try:
        dm = await open_dm(int(workspace_id), int(recipient_id))
    except LookupError:
        return REFUSED  # The owner is not a human member of the server.
    except discord.HTTPException as exc:
        return REFUSED if exc.code in _UNREACHABLE_CODES else None
    except ValueError:
        return None
    try:
        if attempt.since is not None:
            if bot_user_id is None:
                return None
            async for earlier in dm.history(after=attempt.since - _HISTORY_SKEW, limit=50):
                if earlier.author.id == bot_user_id and _is_notice(earlier, text):
                    return SentNotice(str(earlier.channel.id), str(earlier.id))
    except (discord.HTTPException, LookupError, ValueError):
        return None
    try:
        message = await dm.send(
            view=notice_card(text),
            allowed_mentions=discord.AllowedMentions.none(),
            nonce=attempt.nonce,
        )
    except discord.HTTPException as exc:
        # Discord refused a 4xx outright; a 5xx may have been stored before it failed.
        if exc.status >= 500:
            return UNCLEAR
        return REFUSED if exc.code in _UNREACHABLE_CODES else None
    except (TimeoutError, aiohttp.ClientError, OSError):
        return UNCLEAR
    return SentNotice(str(message.channel.id), str(message.id))
