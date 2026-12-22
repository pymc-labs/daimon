"""Request-local Discord facts for signed admission."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from functools import cache
from importlib.metadata import PackageNotFoundError, distribution
from typing import Literal, cast
from uuid import UUID

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_contents import ScanFacts, is_canonical_id
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.discord_raw_facts import RawFacts
from pydantic import SecretStr


@dataclass(frozen=True, slots=True, repr=False)
class LiveGuild:
    raw: RawFacts
    scan: ScanFacts
    bot_user_id: str
    ready_by: float
    rooms: Callable[[TenantAccessPolicy, datetime], dict[str, StoredRoom]]


type DiscordFailure = Literal["denied", "unavailable"]
type DiscordReader = Callable[
    [SecretStr, str, float],
    Awaitable[LiveGuild | DiscordFailure],
]


@cache
def _reader() -> DiscordReader:
    package = distribution("daimon-adapter-discord")
    (entry,) = package.entry_points.select(group="daimon.admission", name="discord")
    return cast(DiscordReader, entry.load())


async def read_discord(
    settings: Settings,
    *,
    tenant_id: UUID,
    guild_id: str,
    ready_by: float,
) -> LiveGuild | DiscordFailure:
    if (
        not is_canonical_id(guild_id)
        or derive_tenant_uuid(platform="discord", workspace_id=guild_id) != tenant_id
    ):
        return "denied"
    discord = settings.discord
    if discord is None or not discord.bot_token.get_secret_value().strip():
        return "unavailable"
    if asyncio.get_running_loop().time() >= ready_by:
        return "unavailable"
    try:
        reader = _reader()
    except (PackageNotFoundError, ImportError, AttributeError, ValueError):
        return "unavailable"
    result = await reader(discord.bot_token, guild_id, ready_by)
    if isinstance(result, str):
        return result
    if (
        result.raw.guild_id != guild_id
        or result.ready_by != ready_by
        or not is_canonical_id(result.bot_user_id)
        or asyncio.get_running_loop().time() >= ready_by
    ):
        return "unavailable"
    return result
