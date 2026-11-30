"""Delivers lead intake's notices (`daimon.core.lead_intake_notices`) by DM, as a notice card."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

import structlog
from daimon.adapters.discord.notice_card import build_notice_embed
from daimon.core.lead_intake_notices import LeadNotice, SendNotice

import discord

log = structlog.get_logger()

OpenDm = Callable[[int, int], Awaitable[discord.abc.Messageable]]


def discord_lead_notifier(open_dm: OpenDm, is_closed: Callable[[], bool]) -> SendNotice:
    """DM the notice to each recipient; how many got it. Nothing is sent once closed."""

    async def send(notice: LeadNotice) -> int:
        delivered = 0
        for user_id in notice.recipient_ids:
            if is_closed():
                break
            try:
                dm = await open_dm(int(notice.guild_id), int(user_id))
                await dm.send(
                    embed=build_notice_embed(notice.text, neutral=not notice.failure),
                    allowed_mentions=discord.AllowedMentions.none(),
                )
                delivered += 1
            except (discord.HTTPException, LookupError, ValueError) as exc:
                log.info("lead_intake.notice_undelivered", err_type=type(exc).__name__)
        return delivered

    return send
