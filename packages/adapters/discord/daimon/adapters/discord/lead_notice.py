"""Delivers lead intake's notices (`daimon.core.lead_intake_notices`) by DM, as a notice card
with a link button."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping

import structlog
from daimon.adapters.discord.card import card_rows, card_view
from daimon.core.config import DirectMessagePolicy, env_admits
from daimon.core.discord_rest import classify_discord_member_404
from daimon.core.lead_intake_notices import LeadNotice, SendNotice
from daimon.core.lead_named_hold_notices import Send as SendNamedHold
from daimon.core.stores.lead_intake_notices import Outcome

import discord

log = structlog.get_logger()

OpenDm = Callable[[int, int], Awaitable[discord.abc.Messageable]]
#: Whether a member may read a channel's history: the lead read rule's native part.
CanRead = Callable[[int, int, int], Awaitable[bool]]

# Unknown User, Cannot send messages to this user (DMs closed or blocked).
_UNREACHABLE = frozenset({10013, 50007})


def discord_lead_notifier(
    open_dm: OpenDm,
    can_read: CanRead,
    is_closed: Callable[[], bool],
    policies: Mapping[uuid.UUID, DirectMessagePolicy],
) -> SendNotice:
    """DM a notice to one recipient: `refused` when they cannot get or may not read it, or
    the deployment's DM policy keeps them out."""

    async def send(notice: LeadNotice, recipient: str) -> Outcome:
        if is_closed():
            return "retry"
        if not env_admits(policies, notice.tenant_id, recipient):
            log.info("lead_intake.notice_refused", why="dm_policy")
            return "refused"
        try:
            guild, user = int(notice.guild_id), int(recipient)
            if notice.channel_id and not await can_read(guild, int(notice.channel_id), user):
                log.info("lead_intake.notice_refused", why="cannot_read_sales_channel")
                return "refused"
            controls = []
            if notice.link:
                label, url = notice.link
                controls = card_rows(
                    [discord.ui.Button[discord.ui.LayoutView](label=label, url=url)]
                )
            dm = await open_dm(guild, user)
            await dm.send(
                view=card_view(notice.text, controls=controls),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return "sent"
        except discord.HTTPException as exc:
            if (
                exc.code in _UNREACHABLE
                or exc.status == 403
                or (exc.status == 404 and exc.code in (10003, 10004))  # Gone channel or server
                or classify_discord_member_404(exc.status, {"code": exc.code}) == "not_member"
            ):
                log.info("lead_intake.notice_refused", err_type=type(exc).__name__)
                return "refused"
            log.info("lead_intake.notice_undelivered", err_type=type(exc).__name__)
            return "retry"
        except (LookupError, ValueError) as exc:  # not a member, or not a user id at all
            log.info("lead_intake.notice_refused", err_type=type(exc).__name__)
            return "refused"

    return send


def discord_named_hold_notifier(
    open_dm: OpenDm,
    is_closed: Callable[[], bool],
    policies: Mapping[uuid.UUID, DirectMessagePolicy],
) -> SendNamedHold:
    """The captured recipient needs no permission to read the sales channel."""

    async def send(
        tenant_id: uuid.UUID, guild_id: str, recipient: str, url: str
    ) -> tuple[str, str | None]:
        if is_closed():
            return "retry", None
        if not env_admits(policies, tenant_id, recipient):
            return "retry", None
        try:
            dm = await open_dm(int(guild_id), int(recipient))
            await dm.send(
                view=card_view(
                    "A mail in the shared inbox needs you.\n"
                    "Open it in Gmail and act on it; Daimon leaves it unread.",
                    controls=card_rows(
                        [
                            discord.ui.Button[discord.ui.LayoutView](
                                label="Open it in Gmail", url=url
                            )
                        ]
                    ),
                ),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return "sent", None
        except discord.HTTPException as exc:
            if (
                exc.code in _UNREACHABLE
                or exc.status == 403
                or classify_discord_member_404(exc.status, {"code": exc.code}) == "not_member"
            ):
                return "refused", "Discord could not deliver a private message"
            return "retry", None
        except (LookupError, ValueError):
            return "refused", "Recipient is unavailable"

    return send
