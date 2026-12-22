"""The admission boundary accepts a reader supplied by its caller."""

from __future__ import annotations

import asyncio

from daimon.core import discord_admission
from daimon.core.config import Settings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_contents import ScanFacts
from daimon.core.stores.discord_raw_facts import RawFacts
from pydantic import SecretStr


async def test_live_discord_reader_is_injected_and_scoped() -> None:
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://example.invalid/example"},
            "discord": {"bot_token": "example-token"},
        }
    )
    guild = "4000"
    tenant = derive_tenant_uuid(platform="discord", workspace_id=guild)
    deadline = asyncio.get_running_loop().time() + 10
    calls: list[tuple[str, float]] = []
    observed = discord_admission.LiveGuild(
        RawFacts(guild, "10"),
        ScanFacts({}, ()),
        "40",
        deadline,
        lambda policy, checked_at: {},
    )

    async def reader(
        token: SecretStr, guild_id: str, ready_by: float
    ) -> discord_admission.LiveGuild:
        assert token.get_secret_value() == "example-token"
        calls.append((guild_id, ready_by))
        return observed

    async def read() -> discord_admission.LiveGuild | discord_admission.DiscordFailure:
        return await discord_admission.read_discord(
            settings, tenant_id=tenant, guild_id=guild, ready_by=deadline
        )

    assert hasattr(discord_admission, "using_discord_reader")
    with discord_admission.using_discord_reader(reader):
        assert await read() is observed
    assert await read() == "unavailable"
    assert calls == [(guild, deadline)]
