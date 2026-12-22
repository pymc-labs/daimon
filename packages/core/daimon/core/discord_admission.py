"""What Discord states about a server now, read to decide whether one signed read may start."""

from __future__ import annotations

import asyncio
from asyncio import sleep
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Literal, cast
from uuid import UUID, uuid4

import httpx
import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import is_client_name
from daimon.core.config import Settings, serves_discord_guild
from daimon.core.discord_rest import (
    DiscordRestReader,
    GuildSnapshot,
    RateLimited,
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
from daimon.core.stores.discord_admission_kv import (
    DbNow,
    DiscordAdmissionStore,
    SerializedGuildObservation,
    StoredAdmissionRow,
    database_now,
)
from daimon.core.stores.discord_raw_facts import RawFacts
from daimon_door import strict_json
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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

    async def scan(
        self,
        guild_id: str,
        ready_by: float,
        *,
        before_channels: Callable[[], Awaitable[None]] | None = None,
    ) -> LiveGuild:
        """The server's structure, its member list once, then the structure again.

        With the structure unchanged at both ends, each person's access was true when that
        person was read."""
        async with self.client() as http:

            async def get(route: str, path: str, params: dict[str, str] | None = None) -> object:
                return await self._get(
                    http,
                    route,
                    path,
                    params,
                    deadline=ready_by,
                    before_send=before_channels if route == f"channels:{guild_id}" else None,
                    abort_on_429=before_channels is not None,
                )

            async def structure() -> tuple[object, ...]:
                try:
                    async with asyncio.TaskGroup() as group:
                        reads = self._structure(guild_id, get, group)
                except ExceptionGroup as failed:
                    # A firm refusal takes precedence over a temporary failure in a sibling.
                    if before_channels is not None:
                        for error in failed.exceptions:
                            if isinstance(error, httpx.HTTPError):
                                continue
                            if not isinstance(error, ReadFailed) or error.reason not in _FALLBACK:
                                raise error from None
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

    def __init__(
        self,
        settings: Settings,
        sessionmaker: async_sessionmaker[AsyncSession] | None = None,
        *,
        db_now: DbNow = database_now,
    ) -> None:
        self._settings = settings
        self._reader = _Reader(settings.discord.bot_token) if settings.discord else None
        self._scans: dict[str, _Scan] = {}
        self._shared = (
            _SharedAdmission(self._reader, DiscordAdmissionStore(sessionmaker, db_now))
            if self._reader is not None and sessionmaker is not None
            else None
        )

    async def read(
        self, *, tenant_id: UUID, guild_id: str, ready_by: float
    ) -> LiveGuild | DiscordFailure:
        if derive_tenant_uuid(platform="discord", workspace_id=guild_id) != tenant_id:
            return "denied"
        if self._reader is None:
            return _failed(guild_id, "unavailable", "no_bot_token")
        if not serves_discord_guild(self._settings, int(guild_id)):
            return _failed(guild_id, "denied", "server_not_allowed")
        if self._shared is not None:
            return await self._shared.read(tenant_id, guild_id, ready_by)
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


_SCAN_S = 8.0
_POLL_S = 0.25
_CLAIM_TTL = timedelta(seconds=10)
_FRESH = timedelta(seconds=20)
_WINDOW = timedelta(seconds=60)
_MAX_SENDS = 6
_FALLBACK = frozenset({"rate_limited", "attempts_exhausted", "deadline", "httpx"})


def _trim_sends(row: StoredAdmissionRow, now: datetime) -> None:
    row.send_timestamps = [sent for sent in row.send_timestamps if now - sent < _WINDOW]


def _snapshot(
    row: StoredAdmissionRow, now: datetime, age: timedelta
) -> SerializedGuildObservation | None:
    at = row.snapshot_at
    if (
        at is None
        or now - at > age
        or (row.invalidated_at is not None and at <= row.invalidated_at)
    ):
        return None
    return row.observation


def _restore(observation: SerializedGuildObservation, ready_by: float) -> LiveGuild:
    snapshot = observation.snapshot
    return LiveGuild(
        snapshot,
        raw_facts_of(snapshot),
        ScanFacts(observation.categories, observation.preview_features),
        observation.bot_user_id,
        ready_by,
    )


@dataclass(slots=True)
class _Coordinator:
    task: asyncio.Task[LiveGuild | DiscordFailure | None]
    waiters: dict[object, float]


@dataclass(frozen=True)
class _Claim:
    id: str
    started_at: datetime
    deadline: float


class _SharedAdmission:
    def __init__(self, reader: _Reader, store: DiscordAdmissionStore) -> None:
        self._reader = reader
        self._store = store
        self._coordinators: dict[UUID, _Coordinator] = {}

    async def read(
        self, tenant_id: UUID, guild_id: str, ready_by: float
    ) -> LiveGuild | DiscordFailure:
        waiter = object()
        shared = self._coordinators.get(tenant_id)
        if shared is None:
            waiters = {waiter: ready_by}

            async def observe() -> LiveGuild | DiscordFailure | None:
                cached = await self._run(tenant_id, guild_id, waiters)
                return (
                    _restore(cached, ready_by)
                    if isinstance(cached, SerializedGuildObservation)
                    else cached
                )

            task = asyncio.create_task(observe())
            shared = self._coordinators[tenant_id] = _Coordinator(task, waiters)
        else:
            shared.waiters[waiter] = ready_by
        try:
            async with asyncio.timeout_at(ready_by):
                result = await asyncio.shield(shared.task)
        except TimeoutError:
            try:
                async with self._store.lock(tenant_id) as (row, now):
                    cached = _snapshot(row, now, _WINDOW)
                result = None if cached is None else _restore(cached, ready_by)
            except Exception as error:
                return _failed(guild_id, "unavailable", type(error).__name__)
        finally:
            del shared.waiters[waiter]
        if isinstance(result, LiveGuild):
            return replace(result, ready_by=ready_by)
        return "unavailable" if result is None else result

    async def _run(
        self, tenant_id: UUID, guild_id: str, waiters: dict[object, float]
    ) -> SerializedGuildObservation | DiscordFailure | None:
        loop = asyncio.get_running_loop()
        try:
            while waiters:
                claim = None
                look_started = loop.time()
                async with self._store.lock(tenant_id) as (row, now):
                    fresh = _snapshot(row, now, _FRESH)
                    if fresh is not None:
                        return fresh
                    remaining = max(waiters.values(), default=0.0) - loop.time()
                    if remaining <= 0:
                        return _snapshot(row, now, _WINDOW)
                    _trim_sends(row, now)
                    active = (
                        row.claim_id is not None
                        and row.claim_expires_at is not None
                        and row.claim_expires_at > now
                    )
                    if not active:
                        if (
                            row.next_allowed_start_at is not None
                            and now < row.next_allowed_start_at
                        ) or len(row.send_timestamps) + 2 > _MAX_SENDS:
                            return _snapshot(row, now, _WINDOW)
                        claim = _Claim(str(uuid4()), now, look_started + _SCAN_S)
                        row.claim_id = claim.id
                        row.claim_expires_at = now + _CLAIM_TTL
                        row.last_started_at = now
                if claim is not None:
                    return await self._scan(tenant_id, guild_id, claim)
                await sleep(min(_POLL_S, remaining))
            return None
        except Exception as error:
            _failed(guild_id, "unavailable", type(error).__name__)
            return None
        finally:
            del self._coordinators[tenant_id]

    async def _reserve_send(self, tenant_id: UUID, claim: str, deadline: float) -> None:
        async with self._store.lock(tenant_id) as (row, now):
            if row.claim_id != claim or row.claim_expires_at is None or row.claim_expires_at <= now:
                raise ReadFailed("claim_lost")
            if asyncio.get_running_loop().time() >= deadline:
                raise ReadFailed("deadline")
            _trim_sends(row, now)
            if len(row.send_timestamps) < _MAX_SENDS:
                row.send_timestamps = [*row.send_timestamps, now]
                return
        raise RateLimited()

    async def _scan(
        self, tenant_id: UUID, guild_id: str, claim: _Claim
    ) -> SerializedGuildObservation | DiscordFailure | None:
        async def reserve() -> None:
            await self._reserve_send(tenant_id, claim.id, claim.deadline)

        observation = None
        failure = None
        outcome: DiscordFailure = "unavailable"
        retry_after = 0.0
        try:
            async with asyncio.timeout_at(claim.deadline):
                live = await self._reader.scan(guild_id, claim.deadline, before_channels=reserve)
            observation = SerializedGuildObservation(
                live.snapshot,
                dict(live.scan.categories),
                live.scan.preview_features,
                live.bot_user_id,
            )
        except ReadFailed as error:
            failure = error.reason
            if isinstance(error, _ScopeDenied):
                outcome = "bot_refused"
            if isinstance(error, RateLimited):
                retry_after = error.retry_after
        except httpx.HTTPError:
            failure = "httpx"
        except TimeoutError:
            failure = "deadline"
        except Exception as error:
            # A failed reservation can come from PostgreSQL, as well as a lost claim.
            # Try to settle the claim even when the reservation's transaction failed.
            failure = type(error).__name__

        if failure is not None:
            _failed(guild_id, outcome, failure)
        async with self._store.lock(tenant_id) as (row, now):
            if row.claim_id != claim.id:
                return _snapshot(row, now, _FRESH)
            row.claim_id = None
            row.claim_expires_at = None
            if observation is not None:
                if row.invalidated_at is not None and row.invalidated_at >= claim.started_at:
                    return None
                row.observation = observation
                row.snapshot_at = claim.started_at
                row.snapshot_claim_id = claim.id
                row.next_allowed_start_at = None
                return observation
            row.next_allowed_start_at = claim.started_at + _FRESH
            if failure in _FALLBACK:
                if retry_after:
                    row.next_allowed_start_at = max(
                        row.next_allowed_start_at, now + timedelta(seconds=retry_after)
                    )
                return _snapshot(row, now, _WINDOW)
            row.clear_snapshot()
            return outcome
