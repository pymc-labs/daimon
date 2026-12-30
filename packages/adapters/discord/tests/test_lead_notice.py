"""Lead intake's notices go by DM, one person at a time, as a notice card with a link button,
and only to people who may read the sales channel."""

from __future__ import annotations

import uuid
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.lead_notice import discord_lead_notifier
from daimon.core.config import DirectMessagePolicy
from daimon.core.discord_card import component_text
from daimon.core.lead_intake_notices import LeadNotice
from daimon.core.stores.lead_intake_notices import Outcome


def _notice(*, failure: bool = False, channel: str | None = None) -> LeadNotice:
    return LeadNotice(
        tenant_id=uuid.uuid4(),
        guild_id="1",
        key="held:x",
        recipient_ids=("400",),
        headline="A mail in the shared inbox needs a person.",
        action="Open it and act on it.",
        facts=("A notice from the mail provider about this account.",),
        link=("Open it in Gmail", "https://mail.google.com/mail/u/a@b.example/#all/x"),
        channel_id=channel,
        failure=failure,
    )


async def test_a_card_with_a_button_reaches_one_person_or_is_refused() -> None:
    dm = MagicMock(send=AsyncMock())
    readers = {400}

    async def open_dm(guild: int, user: int) -> MagicMock:
        if user == 402:
            raise discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "closed")
        return dm

    async def can_read(guild: int, channel: int, user: int) -> bool:
        return user in readers

    send = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await send(_notice(), "400") == "sent"
    sent = dm.send.await_args.kwargs
    assert "embed" not in sent
    (container,) = sent["view"].to_components()
    assert container["accent_color"] is None
    assert component_text([container])[0].startswith(
        "A mail in the shared inbox needs a person.\nOpen it and act on it.\n\nA notice"
    )
    (row,) = (part for part in container["components"] if part["type"] == 1)
    (button,) = row["components"]
    assert (button["label"], button["url"]) == ("Open it in Gmail", _notice().link[1])  # pyright: ignore[reportOptionalSubscript]
    assert await send(_notice(failure=True), "400") == "sent"
    assert "view" in dm.send.await_args.kwargs
    assert await send(_notice(), "402") == "refused", "DMs closed: not tried again"
    assert await send(_notice(channel="2"), "401") == "refused", "cannot read the channel"
    assert (
        await discord_lead_notifier(open_dm, can_read, lambda: True, {})(_notice(), "400")
        == "retry"
    )
    notice = _notice()
    blocked = {notice.tenant_id: DirectMessagePolicy(mode="disabled")}
    assert (
        await discord_lead_notifier(open_dm, can_read, lambda: False, blocked)(notice, "400")
        == "refused"
    )


async def test_a_lead_notice_names_the_server_it_is_about() -> None:
    dm = MagicMock(send=AsyncMock())

    async def open_dm(guild: int, user: int) -> MagicMock:
        return dm

    async def can_read(guild: int, channel: int, user: int) -> bool:
        return True

    send = discord_lead_notifier(
        open_dm, can_read, lambda: False, {}, server_of=lambda guild_id: "Acme"
    )
    assert await send(_notice(), "400") == "sent"
    shown = "\n".join(component_text(dm.send.await_args.kwargs["view"].to_components()))
    assert "Server: Acme" in shown and shown.index("Server: Acme") < shown.index("A notice from")
    quiet = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await quiet(_notice(), "400") == "sent"
    shown = "\n".join(component_text(dm.send.await_args.kwargs["view"].to_components()))
    assert "Server:" not in shown, "an unreadable server name is left out"


@pytest.mark.parametrize("stage", ["read", "open"])
@pytest.mark.parametrize(
    ("payload", "outcome"),
    [
        ({"code": 10004}, "refused"),
        ("<html>gone</html>", "retry"),
        ({"code": 10007}, "refused"),
        ({"code": 10013}, "refused"),
        ({"code": 10003}, "refused"),
    ],
)
async def test_a_lead_notice_retries_an_unverified_404(
    stage: str, payload: dict[str, int] | str, outcome: Outcome
) -> None:
    error = discord.NotFound(MagicMock(status=404, reason="Not Found"), payload)
    can_read = AsyncMock(return_value=True, side_effect=error if stage == "read" else None)
    open_dm = AsyncMock(side_effect=error if stage == "open" else None)
    send = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await send(_notice(channel="2"), "400") == outcome
