"""The admission reader asks Discord only about its own tenant's server."""

from __future__ import annotations

import asyncio

from daimon.core.discord_admission import DiscordAdmission
from daimon.core.ma_identity import derive_tenant_uuid
from structlog.testing import capture_logs

from .discord_admission import DiscordAPI, scan_failures
from .stores.test_discord_raw_facts import FACTS, GUILD
from .test_config import _personal_registration_settings


async def test_live_discord_reads_only_the_tenants_server_with_a_token(monkeypatch):
    settings = _personal_registration_settings([])
    unconfigured = DiscordAdmission(settings)
    discord = DiscordAPI(monkeypatch, settings, FACTS)
    other = derive_tenant_uuid(platform="discord", workspace_id="4001")
    ready_by = asyncio.get_running_loop().time() + 5
    assert await discord.reader.read(tenant_id=other, guild_id=GUILD, ready_by=ready_by) == "denied"
    with capture_logs() as logs:
        assert await discord.observe(reader=unconfigured) == "unavailable"
    assert scan_failures(logs) == [("unavailable", "no_bot_token")]
    assert discord.bot_reads == 0


async def test_live_discord_nonproduction_reads_only_its_configured_servers(monkeypatch):
    settings = _personal_registration_settings([])
    discord = DiscordAPI(monkeypatch, settings, FACTS)
    settings.environment.name = "staging"
    settings.discord.command_guild_ids = [4001]
    with capture_logs() as logs:
        assert await discord.observe() == "denied"
    assert scan_failures(logs) == [("denied", "server_not_allowed")]
    assert discord.bot_reads == 0 and not discord.server.reads
    settings.discord.command_guild_ids.append(int(GUILD))
    assert await discord.observe() != "denied"
    assert discord.bot_reads == 1
