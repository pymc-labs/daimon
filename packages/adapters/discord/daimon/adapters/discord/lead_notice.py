"""Delivers lead intake's notices (`daimon.core.lead_intake_notices`) by DM, as a notice card
with a link button."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace

import structlog
from daimon.adapters.discord.card import card_rows, card_view
from daimon.core.config import DirectMessagePolicy, env_admits
from daimon.core.discord_rest import classify_discord_member_404
from daimon.core.lead_intake_notices import LeadNotice, SendNotice
from daimon.core.lead_named_hold_notices import Attempt, Prepare
from daimon.core.notice_facts import fact_lines, with_server
from daimon.core.stores.lead_intake_notices import Outcome
from daimon.core.stores.lead_named_holds import (
    OUTCOME_BY_CONDITION,
    Condition,
)
from daimon.core.stores.lead_named_holds import (
    Outcome as HoldOutcome,
)

import discord

log = structlog.get_logger()

OpenDm = Callable[[int, int], Awaitable[discord.abc.Messageable]]
#: Whether a member may read a channel's history: the lead read rule's native part.
CanRead = Callable[[int, int, int], Awaitable[bool]]

# Unknown User, Cannot send messages to this user (DMs closed or blocked).
_UNREACHABLE = frozenset({10013, 50007})


def _permanent_delivery_refusal(exc: discord.HTTPException) -> bool:
    """Share the platform's final delivery failures across both notice queues."""
    return (
        exc.code in _UNREACHABLE
        or exc.status == 403
        or (exc.status == 404 and exc.code in (10003, 10004))
        or classify_discord_member_404(exc.status, {"code": exc.code}) == "not_member"
    )


def discord_lead_notifier(
    open_dm: OpenDm,
    can_read: CanRead,
    is_closed: Callable[[], bool],
    policies: Mapping[uuid.UUID, DirectMessagePolicy],
    server_of: Callable[[str], str | None] = lambda _guild_id: None,
) -> SendNotice:
    """DM a notice to one recipient: `refused` when they cannot get or may not read it, or
    the deployment's DM policy keeps them out. `server_of` names the notice's server."""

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
            where = fact_lines(("Server", server_of(notice.guild_id)))
            told = replace(notice, facts=(where, *notice.facts)) if where else notice
            await dm.send(
                view=card_view(told.text, controls=controls),
                allowed_mentions=discord.AllowedMentions.none(),
            )
            return "sent"
        except discord.HTTPException as exc:
            if _permanent_delivery_refusal(exc):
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
    server_of: Callable[[str], str | None] = lambda _guild_id: None,
) -> Prepare:
    """Send a content-free card naming its server; a client request is not recalled."""

    async def prepare(
        tenant_id: uuid.UUID,
        guild_id: str,
        recipient: str,
    ) -> Attempt | tuple[HoldOutcome, str | None]:
        if is_closed():
            return OUTCOME_BY_CONDITION[Condition.WORKER_STOPPING], None
        if not env_admits(policies, tenant_id, recipient):
            return OUTCOME_BY_CONDITION[
                Condition.POLICY_BLOCKED
            ], "Private message blocked by delivery policy"
        try:
            dm = await open_dm(int(guild_id), int(recipient))
        except discord.HTTPException as exc:
            if _permanent_delivery_refusal(exc):
                return OUTCOME_BY_CONDITION[
                    Condition.PERMANENT_FAILURE
                ], "Discord could not deliver a private message"
            return OUTCOME_BY_CONDITION[Condition.TEMPORARY_FAILURE], None
        except (LookupError, ValueError):
            return OUTCOME_BY_CONDITION[Condition.PERMANENT_FAILURE], "Recipient is unavailable"

        async def attempt(
            url: str, nonce: str, should_stop: Callable[[], bool]
        ) -> tuple[HoldOutcome, str | None]:
            if not env_admits(policies, tenant_id, recipient):
                return (
                    OUTCOME_BY_CONDITION[Condition.POLICY_BLOCKED],
                    "Private message blocked by delivery policy",
                )
            try:
                text = with_server(
                    "A mail in the shared inbox needs you.\n"
                    "Open it in Gmail and act on it; Daimon leaves it unread.",
                    server_of(guild_id),
                )
                view = card_view(
                    text,
                    controls=card_rows(
                        [
                            discord.ui.Button[discord.ui.LayoutView](
                                label="Open it in Gmail", url=url
                            )
                        ]
                    ),
                )
                allowed_mentions = discord.AllowedMentions.none()
                # This is the last synchronous step before handing the request
                # to the client. A request already handed off is not recalled.
                if should_stop():
                    return OUTCOME_BY_CONDITION[Condition.WORKER_STOPPING], None
                await dm.send(
                    view=view,
                    allowed_mentions=allowed_mentions,
                    nonce=nonce,
                )
                return OUTCOME_BY_CONDITION[Condition.DELIVERED], None
            except discord.HTTPException as exc:
                if _permanent_delivery_refusal(exc):
                    return OUTCOME_BY_CONDITION[
                        Condition.PERMANENT_FAILURE
                    ], "Discord could not deliver a private message"
                return OUTCOME_BY_CONDITION[Condition.TEMPORARY_FAILURE], None
            except discord.RateLimited:
                return OUTCOME_BY_CONDITION[Condition.TEMPORARY_FAILURE], None
            except (LookupError, ValueError):
                return OUTCOME_BY_CONDITION[Condition.PERMANENT_FAILURE], "Recipient is unavailable"

        return attempt

    return prepare
