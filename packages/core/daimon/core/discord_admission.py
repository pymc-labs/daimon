"""What Discord states about a server now, read to decide whether one signed read may start."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal, cast
from uuid import UUID

import httpx
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.discord_rest import (
    DiscordRestReader,
    GuildSnapshot,
    ReadFailed,
    ValidationError,
    raw_facts_of,
    rooms_from_snapshot,
    snapshot_from_payloads,
    validate_rest_payloads,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_contents import THREAD_PARENT_TYPES, ScanFacts, is_canonical_id
from daimon.core.stores.audience_facts import FACTS_WAIT_S, StoredRoom
from daimon.core.stores.discord_raw_facts import RawFacts
from daimon_door import strict_json

type DiscordFailure = Literal["denied", "unavailable"]


@dataclass(frozen=True, slots=True, repr=False)
class LiveGuild:
    snapshot: GuildSnapshot
    raw: RawFacts
    scan: ScanFacts
    bot_user_id: str
    ready_by: float

    def rooms(self, policy: TenantAccessPolicy, checked_at: datetime) -> dict[str, StoredRoom]:
        timeouts = self.snapshot.timeouts
        members = tuple(
            replace(
                member,
                timed_out=(until := timeouts.get(member.user_id)) is not None
                and until > checked_at,
            )
            for member in self.snapshot.members
        )
        return rooms_from_snapshot(
            replace(self.snapshot, members=members),
            internal_role_ids=policy.internal_role_ids,
            team_role_ids=policy.team_role_ids,
            team_room_ids=policy.team_room_ids,
        )


class _ScopeDenied(ReadFailed):
    """Discord explicitly refused access to the requested scope."""


class _Reader(DiscordRestReader):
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
                raise _ScopeDenied(f"http_{status}")
            raise ReadFailed(f"http_{status}")
        return body

    async def scan(self, guild_id: str, ready_by: float) -> LiveGuild:
        """The server's structure, its member list once, then the structure again.

        With the structure unchanged at both ends, each person's access was true when that
        person was read."""
        async with self.client() as http:

            async def get(route: str, path: str, params: dict[str, str] | None = None) -> object:
                return await self._get(http, route, path, params, deadline=ready_by)

            async def structure() -> tuple[object, ...]:
                async with asyncio.TaskGroup() as group:
                    reads = self._structure(guild_id, get, group)
                return tuple(read.result() for read in reads)

            bot = await get("self", "/users/@me")
            bot_id = cast("dict[str, object]", bot).get("id") if isinstance(bot, dict) else None
            if not is_canonical_id(bot_id):
                raise ReadFailed("bot_identity")
            before = await structure()
            pages = await self._member_pages(guild_id, get)
            after = await structure()

        def checked(structure: tuple[object, ...]) -> tuple[GuildSnapshot, ScanFacts]:
            guild, channels, threads = structure
            now = datetime.now(UTC)
            valid = validate_rest_payloads(
                guild_id,
                guild=guild,
                channels=channels,
                threads=threads,
                member_pages=pages,
                bot_user_id=bot_id,
                now=now,
            )
            if isinstance(valid, ValidationError):
                raise ReadFailed(valid.reason)
            snapshot = snapshot_from_payloads(
                guild_id,
                guild=guild,
                channels=channels,
                threads=threads,
                member_pages=pages,
                now=now,
            )
            return snapshot, valid.scan_facts

        def agreed() -> LiveGuild:
            snapshot, facts = checked(after)
            if not _same_permissions(checked(before), (snapshot, facts)):
                raise ReadFailed("structure_changed")
            return LiveGuild(snapshot, raw_facts_of(snapshot), facts, bot_id, ready_by)

        return await asyncio.to_thread(agreed)


def _same_permissions(
    first: tuple[GuildSnapshot, ScanFacts], last: tuple[GuildSnapshot, ScanFacts]
) -> bool:
    """Whether two structure reads state the same permissions. Names and activity may differ,
    and threads may open or close: the decision reads `last`, which lacks a closed thread."""

    def permissions(read: tuple[GuildSnapshot, ScanFacts]) -> tuple[object, dict[str, object]]:
        guild, facts = read
        rooms: dict[str, object] = {}
        threads: dict[str, object] = {}
        for room in guild.channels:
            kind = threads if room.type in THREAD_PARENT_TYPES else rooms
            kind[room.id] = (room.type, room.parent_id, frozenset(room.overwrites))
        return (guild.owner_id, guild.role_permissions, facts, rooms), threads

    fixed, threads = permissions(first)
    last_fixed, last_threads = permissions(last)
    return fixed == last_fixed and all(
        threads[thread] == last_threads[thread] for thread in threads.keys() & last_threads.keys()
    )


@dataclass(slots=True)
class _Scan:
    task: asyncio.Task[LiveGuild | DiscordFailure]
    waiting: int = 0


class DiscordAdmission:
    """Reads servers as the configured bot. One per application, so that its requests share
    Discord's cooldowns and each server's running scan."""

    def __init__(self, settings: Settings) -> None:
        self._reader = _Reader(settings.discord.bot_token) if settings.discord else None
        self._scans: dict[str, _Scan] = {}

    async def read(
        self, *, tenant_id: UUID, guild_id: str, ready_by: float
    ) -> LiveGuild | DiscordFailure:
        if derive_tenant_uuid(platform="discord", workspace_id=guild_id) != tenant_id:
            return "denied"
        if self._reader is None:
            return "unavailable"
        # A request that joins a running scan can miss a change made seconds before it asked.
        scan = self._scans.get(guild_id)
        if scan is None:
            scan = _Scan(asyncio.create_task(_run(self._reader, guild_id)))
            self._scans[guild_id] = scan
        scan.waiting += 1
        try:
            async with asyncio.timeout_at(ready_by):
                result = await asyncio.shield(scan.task)
        except TimeoutError:
            return "unavailable"
        finally:
            scan.waiting -= 1
            if not scan.waiting:
                del self._scans[guild_id]
                scan.task.cancel()
        return result if isinstance(result, str) else replace(result, ready_by=ready_by)


async def _run(reader: _Reader, guild_id: str) -> LiveGuild | DiscordFailure:
    result: LiveGuild | DiscordFailure = "unavailable"
    ready_by = asyncio.get_running_loop().time() + FACTS_WAIT_S
    try:
        async with asyncio.timeout_at(ready_by):
            result = await reader.scan(guild_id, ready_by)
    except* _ScopeDenied:
        result = "denied"
    except* (ReadFailed, httpx.HTTPError, TimeoutError):
        pass
    return result
