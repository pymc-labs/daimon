"""What Discord states about a server now, read to decide whether one signed read may start."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Literal, cast
from uuid import UUID

import httpx
import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import is_client_name
from daimon.core.config import Settings, serves_discord_guild
from daimon.core.discord_rest import (
    DiscordRestReader,
    GuildSnapshot,
    ReadFailed,
    ValidatedScan,
    ValidationError,
    raw_facts_of,
    rooms_from_snapshot,
    validate_rest_payloads,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_contents import ROOM_TYPES, ScanFacts, is_canonical_id
from daimon.core.stores.audience_facts import FACTS_WAIT_S, StoredRoom
from daimon.core.stores.discord_raw_facts import RawFacts
from daimon_door import strict_json

log = structlog.get_logger(__name__)

#: `bot_refused`: Discord refused the bot's own read, which says nothing about a person.
type DiscordFailure = Literal["denied", "bot_refused", "unavailable"]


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
                try:
                    async with asyncio.TaskGroup() as group:
                        reads = self._structure(guild_id, get, group)
                except ExceptionGroup as failed:
                    raise failed.exceptions[0] from None
                return tuple(read.result() for read in reads)

            bot = await get("self", "/users/@me")
            bot_id = cast("dict[str, object]", bot).get("id") if isinstance(bot, dict) else None
            if not is_canonical_id(bot_id):
                raise ReadFailed("bot_identity")
            before = await structure()
            pages = await self._member_pages(guild_id, get)
            after = await structure()

        def checked(structure: tuple[object, ...]) -> ValidatedScan:
            guild, channels, threads = structure
            valid = validate_rest_payloads(
                guild_id,
                guild=guild,
                channels=channels,
                threads=threads,
                member_pages=pages,
                bot_user_id=bot_id,
                now=datetime.now(UTC),
            )
            if isinstance(valid, ValidationError):
                raise ReadFailed(valid.reason)
            return valid

        def agreed() -> LiveGuild:
            last = checked(after)
            if not _same_permissions(checked(before), last):
                raise ReadFailed("structure_changed")
            snapshot = last.snapshot
            return LiveGuild(snapshot, raw_facts_of(snapshot), last.scan_facts, bot_id, ready_by)

        return await asyncio.to_thread(agreed)


def _same_permissions(first: ValidatedScan, last: ValidatedScan) -> bool:
    """Whether two structure reads state the same permissions. Activity and ordinary names may
    differ, and channels may come and go: the decision reads `last`, which lacks one that went.
    """

    def permissions(read: ValidatedScan) -> tuple[object, dict[str, object]]:
        guild, facts = read.snapshot, read.scan_facts
        return (guild.owner_id, guild.role_permissions, facts.preview_features), {
            room.id: (
                room.type,
                room.parent_id,
                facts.categories.get(room.id),
                room.type in ROOM_TYPES and is_client_name(room.name),
                frozenset(room.overwrites),
            )
            for room in guild.channels
        }

    server, rooms = permissions(first)
    last_server, last_rooms = permissions(last)
    return server == last_server and all(
        rooms[room] == last_rooms[room] for room in rooms.keys() & last_rooms.keys()
    )


@dataclass(slots=True)
class _Scan:
    task: asyncio.Task[LiveGuild | DiscordFailure]
    waiting: int = 0


class DiscordAdmission:
    """Reads servers as the configured bot. One per application, so that its requests share
    Discord's cooldowns and each server's running scan."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._reader = _Reader(settings.discord.bot_token) if settings.discord else None
        self._scans: dict[str, _Scan] = {}

    async def read(
        self, *, tenant_id: UUID, guild_id: str, ready_by: float
    ) -> LiveGuild | DiscordFailure:
        if derive_tenant_uuid(platform="discord", workspace_id=guild_id) != tenant_id:
            return "denied"
        if self._reader is None:
            return _failed(guild_id, "unavailable", "no_bot_token")
        if not serves_discord_guild(self._settings, int(guild_id)):
            return _failed(guild_id, "denied", "server_not_allowed")
        # A request that joins a running scan can miss a change made seconds before it asked,
        # and it ends with that scan.
        scan = self._scans.get(guild_id)
        if scan is None:
            scan = _Scan(asyncio.create_task(self._scan(self._reader, guild_id)))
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
                self._forget(guild_id, scan.task)
                scan.task.cancel()
        return result if isinstance(result, str) else replace(result, ready_by=ready_by)

    def _forget(self, guild_id: str, task: object) -> None:
        """Let nobody else join a scan that is over."""
        scan = self._scans.get(guild_id)
        if scan is not None and scan.task is task:
            del self._scans[guild_id]

    async def _scan(self, reader: _Reader, guild_id: str) -> LiveGuild | DiscordFailure:
        ready_by = asyncio.get_running_loop().time() + FACTS_WAIT_S
        try:
            async with asyncio.timeout_at(ready_by):
                return await reader.scan(guild_id, ready_by)
        except ReadFailed as failed:
            outcome = "bot_refused" if isinstance(failed, _ScopeDenied) else "unavailable"
            return _failed(guild_id, outcome, failed.reason)
        except httpx.HTTPError as failed:
            return _failed(guild_id, "unavailable", type(failed).__name__)
        except TimeoutError:
            return _failed(guild_id, "unavailable", "deadline")
        except asyncio.CancelledError:
            _failed(guild_id, "unavailable", "abandoned")
            raise
        finally:
            self._forget(guild_id, asyncio.current_task())


def _failed(guild_id: str, outcome: DiscordFailure, reason: str) -> DiscordFailure:
    log.warning("discord.admission.scan_failed", guild_id=guild_id, outcome=outcome, reason=reason)
    return outcome
