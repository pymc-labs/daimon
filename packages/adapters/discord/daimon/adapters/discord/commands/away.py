"""`/away` and `/back`: a person says when they are away, and when they are back early.

Both are per person and reply only to the caller. The words are parsed by
`daimon.core.away.plan_span`; this module renders its answer. PEP-563 deferred evaluation
breaks discord.py 2.x slash-param introspection, so this module does not enable annotations
futures.
"""

import uuid
from datetime import UTC, datetime
from typing import cast

import structlog
from daimon.adapters.discord.checks import require_registered_guild
from daimon.adapters.discord.errors import generate_request_id, render_error
from daimon.adapters.discord.notice_card import build_notice_embed
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.away import AwayKind, AwaySpan, SpanProblem, plan_span
from daimon.core.errors import DaimonError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.platform_words import DESCRIPTIONS
from daimon.core.stores import away as away_store
from sqlalchemy.exc import SQLAlchemyError

import discord
from discord import Interaction, app_commands
from discord.ext import commands

log = structlog.get_logger()
BotInteraction = Interaction[commands.Bot]

_PROBLEMS: dict[SpanProblem, str] = {
    SpanProblem.UNKNOWN_END: "I could not read that end date. Try `Dec 24` or `2w`.",
    SpanProblem.UNKNOWN_START: "I could not read that start date. Try `friday` or `2026-12-24`.",
    SpanProblem.OVER_ALREADY: "That end date is already over. Pick today or a later day.",
    SpanProblem.END_BEFORE_START: "The end date has to come after the start. Check both dates.",
    SpanProblem.TOO_FAR: "That end date is more than a year away. Pick a nearer one.",
}


def away_notice(span: AwaySpan, kind: AwayKind) -> str:
    """What `/away` says back: the exact period, as times each reader sees in their own zone."""
    state = "away" if kind is AwayKind.AWAY else "on limited availability"
    return (
        f"You are {state} from {discord.utils.format_dt(span.starts_at, 'f')} "
        f"until {discord.utils.format_dt(span.ends_at, 'f')}.\n"
        "Run `/back` to end it early."
    )


def _get_runtime(interaction: BotInteraction) -> DiscordRuntime:
    return cast(DiscordRuntime, interaction.client.runtime)  # type: ignore[attr-defined]  # DaimonBot.runtime not on Bot type


def _tenant_of(interaction: BotInteraction) -> uuid.UUID:
    return derive_tenant_uuid(platform="discord", workspace_id=str(interaction.guild_id))


async def _failed(interaction: BotInteraction, command: str, exc: Exception) -> None:
    rid = generate_request_id()
    log.warning("away.command_failed", command=command, rid=rid, error=str(exc))
    await interaction.response.send_message(
        embed=build_notice_embed(render_error(exc, request_id=rid)), ephemeral=True
    )


@app_commands.guild_only()
class AwayCog(commands.Cog):
    """Away status: set it with `/away`, end it early with `/back`."""

    def __init__(self, bot: commands.Bot) -> None:
        super().__init__()
        self.bot: commands.Bot = bot

    @app_commands.command(name="away", description=DESCRIPTIONS["away"])
    @app_commands.describe(
        until="Your last day away: 2026-12-24, Dec 24, friday, tomorrow, 3d or 2w",
        start="Your first day away, in the same words. Default: now",
        limited="Set true if you can still be reached for urgent things",
    )
    @app_commands.rename(start="from")
    @require_registered_guild
    async def away(
        self,
        interaction: BotInteraction,
        until: str,
        start: str | None = None,
        limited: bool = False,
    ) -> None:
        now = datetime.now(UTC)
        planned = plan_span(until, start, now=now)
        if isinstance(planned, SpanProblem):
            await interaction.response.send_message(
                embed=build_notice_embed(_PROBLEMS[planned]), ephemeral=True
            )
            return
        kind = AwayKind.LIMITED if limited else AwayKind.AWAY
        user_id = str(interaction.user.id)
        try:
            async with _get_runtime(interaction).sessionmaker.begin() as session:
                await away_store.set_own(
                    session,
                    tenant_id=_tenant_of(interaction),
                    platform="discord",
                    platform_user_id=user_id,
                    kind=kind,
                    starts_at=planned.starts_at,
                    ends_at=planned.ends_at,
                    now=now,
                )
        except (DaimonError, SQLAlchemyError) as exc:
            await _failed(interaction, "away", exc)
            return
        await interaction.response.send_message(
            embed=build_notice_embed(away_notice(planned, kind), neutral=True), ephemeral=True
        )

    @app_commands.command(name="back", description=DESCRIPTIONS["back"])
    @require_registered_guild
    async def back(self, interaction: BotInteraction) -> None:
        try:
            async with _get_runtime(interaction).sessionmaker.begin() as session:
                ended = await away_store.end_own(
                    session,
                    tenant_id=_tenant_of(interaction),
                    platform="discord",
                    platform_user_id=str(interaction.user.id),
                    now=datetime.now(UTC),
                )
        except (DaimonError, SQLAlchemyError) as exc:
            await _failed(interaction, "back", exc)
            return
        await interaction.response.send_message(
            embed=build_notice_embed(
                "Welcome back. Your away status has ended."
                if ended
                else "You had no away status to end.",
                neutral=True,
            ),
            ephemeral=True,
        )
