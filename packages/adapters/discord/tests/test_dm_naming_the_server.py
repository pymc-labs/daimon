"""A direct message the bot sends on its own says which server it is about."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import discord
import pytest
from daimon.adapters.discord.bot import (
    _naming,  # pyright: ignore[reportPrivateUsage]
    protected_channel_notice,
)
from daimon.adapters.discord.card import notice_card
from daimon.core.discord_card import component_text
from daimon.core.turn.protection import ConfirmedProtection


@pytest.mark.parametrize("scope", ["channel", "category"])
def test_the_protected_channel_notice_names_the_server(scope: Any) -> None:
    protection = ConfirmedProtection(scope=scope, rule_id="55")
    named = protected_channel_notice(protection, channel_id="7", server="Acme")
    assert "in Acme" in named
    plain = protected_channel_notice(protection, channel_id="7")
    assert "Acme" not in plain, "an unreadable server name is left out"
    if scope == "category":
        assert "for Acme" in named and "this server" in plain


def test_a_card_for_the_owner_ends_with_the_server_it_is_about() -> None:
    guild = cast(discord.Guild, SimpleNamespace(name="Acme"))
    card = _naming(notice_card("Daimon joined, but could not post."), guild)
    shown = component_text(card.to_components())
    assert shown[0] == "Daimon joined, but could not post." and shown[-1] == "Server: Acme"
