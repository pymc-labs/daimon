"""Lead intake's notices go by DM as a notice card: neutral to act on, red for a failure."""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock

import discord
from daimon.adapters.discord.lead_notice import discord_lead_notifier
from daimon.adapters.discord.theme import COLOR_BLURPLE, COLOR_RED
from daimon.core.lead_intake_notices import LeadNotice


def _notice(*, failure: bool) -> LeadNotice:
    return LeadNotice(
        tenant_id=uuid.uuid4(),
        guild_id="1",
        key="held:x",
        recipient_ids=("400", "401"),
        lines=("A mail in the shared inbox needs a person.", "Open it and act on it."),
        failure=failure,
    )


async def test_each_recipient_gets_one_card_and_a_refusal_is_not_counted() -> None:
    dms: dict[int, MagicMock] = {}

    async def open_dm(guild: int, user: int) -> MagicMock:
        if user == 401:
            raise discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "closed")
        dms[user] = MagicMock(send=AsyncMock())
        return dms[user]

    send = discord_lead_notifier(open_dm, lambda: False)
    assert await send(_notice(failure=False)) == 1
    sent = dms[400].send.await_args.kwargs
    assert sent["embed"].color.value == COLOR_BLURPLE
    assert sent["embed"].description.startswith("A mail in the shared inbox needs a person.")
    assert sent["allowed_mentions"].users is False or not sent["allowed_mentions"].users

    assert await send(_notice(failure=True)) == 1
    assert dms[400].send.await_args.kwargs["embed"].color.value == COLOR_RED
    assert await discord_lead_notifier(open_dm, lambda: True)(_notice(failure=False)) == 0
