"""Read and validate one complete Discord guild for admission."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from functools import lru_cache
from typing import cast

import httpx
from daimon.adapters.discord.audience_raw import raw_facts_of
from daimon.adapters.discord.audience_rest import (
    DiscordRestReader,
    ParsedScan,
    ReadFailed,
    ScopeDenied,
    ValidationError,
    rooms_from_snapshot,
    validate_rest_payloads,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.discord_admission import DiscordFailure, LiveGuild
from daimon.core.signed_contents import is_canonical_id
from daimon.core.stores.audience_facts import StoredRoom
from daimon_door import strict_json
from pydantic import SecretStr


class _AdmissionReader(DiscordRestReader):
    def _payload(self, response: httpx.Response) -> object:
        try:
            body = strict_json(response.content.decode("utf-8"))
        except ValueError:
            raise ReadFailed("not_json") from None
        status = response.status_code
        if status != 200:
            code = body.get("code") if isinstance(body, dict) else None
            if type(code) is int and (
                (status == 403 and code in (50001, 50013))
                or (status == 404 and code in (10003, 10004, 10007))
            ):
                raise ScopeDenied(f"http_{status}")
            raise ReadFailed(f"http_{status}")
        return body

    async def authenticated_bot(self, ready_by: float) -> str:
        headers = {
            "Authorization": f"Bot {self._token.get_secret_value()}",
            "User-Agent": "DiscordBot (https://github.com/pymc-labs/daimon, 1)",
        }
        async with httpx.AsyncClient(
            base_url=self._api,
            headers=headers,
            transport=self._transport,
            timeout=self._request_timeout_s,
        ) as http:
            body = await self._get(http, "self", "/users/@me", None, deadline=ready_by)
        if not isinstance(body, dict):
            raise ReadFailed("bot_identity")
        parsed = cast("dict[str, object]", body)
        if parsed.get("bot") is not True:
            raise ReadFailed("bot_identity")
        user_id = parsed.get("id")
        if not is_canonical_id(user_id):
            raise ReadFailed("bot_identity")
        return user_id


@lru_cache(maxsize=1)
def _reader(token: SecretStr) -> _AdmissionReader:
    return _AdmissionReader(token)


async def read_guild(
    token: SecretStr,
    guild_id: str,
    ready_by: float,
) -> LiveGuild | DiscordFailure:
    reader = _reader(token)
    parsed: list[ParsedScan] = []
    try:
        async with asyncio.timeout_at(ready_by):
            bot = await reader.authenticated_bot(ready_by)
            snapshot = await reader.read(
                int(guild_id),
                now=datetime.now(UTC),
                on_parsed=parsed.append,
                ready_by=ready_by,
            )
            if len(parsed) != 1:
                return "unavailable"
            (payload,) = parsed
            if payload.guild_id != guild_id or payload.snapshot is not snapshot:
                return "unavailable"
            validated = await asyncio.to_thread(
                validate_rest_payloads,
                guild_id,
                guild=payload.guild,
                channels=payload.channels,
                threads=payload.threads,
                member_pages=payload.member_pages,
                bot_user_id=bot,
                now=payload.now,
            )
            if isinstance(validated, ValidationError) or validated.bot_user_id != bot:
                return "unavailable"
            raw = raw_facts_of(snapshot)
    except ScopeDenied:
        return "denied"
    except (ReadFailed, httpx.HTTPError, TimeoutError, ValueError, TypeError, OverflowError):
        return "unavailable"

    def rooms(
        policy: TenantAccessPolicy,
        checked_at: datetime,
    ) -> dict[str, StoredRoom]:
        members = tuple(
            replace(
                member,
                timed_out=(
                    (until := snapshot.timeouts.get(member.user_id)) is not None
                    and until > checked_at
                ),
            )
            for member in snapshot.members
        )
        return rooms_from_snapshot(
            replace(snapshot, members=members),
            internal_role_ids=policy.internal_role_ids,
            team_role_ids=policy.team_role_ids,
            team_room_ids=policy.team_room_ids,
        )

    return LiveGuild(raw, validated.scan_facts, bot, ready_by, rooms)
