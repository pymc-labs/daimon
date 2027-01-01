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
    ThreadMismatch,
    ValidatedScan,
    ValidationError,
    raw_facts_of,
    rooms_from_snapshot,
    validate_rest_payloads,
)
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.signed_contents import ROOM_TYPES, THREAD_PARENT_TYPES, ScanFacts, is_canonical_id
from daimon.core.stores.audience_facts import StoredRoom
from daimon.core.stores.discord_admission_kv import (
    DbNow,
    DiscordAdmissionStore,
    SerializedGuildObservation,
    StoredAdmissionRow,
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
    snapshot_at: datetime | None = None
    _store: DiscordAdmissionStore | None = None

    async def confirm_in(self, session: AsyncSession, tenant_id: UUID, *, deadline: float) -> bool:
        if self._store is None:
            return True
        return self.snapshot_at is not None and await self._store.observation_is_current_in(
            session, tenant_id, snapshot_at=self.snapshot_at, max_age=_WINDOW, deadline=deadline
        )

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

    def __init__(self, status: int, code: int) -> None:
        super().__init__(f"http_{status}")
        self.code = code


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
                raise _ScopeDenied(status, code)
            raise ReadFailed(f"http_{status}")
        return body

    async def scan(
        self,
        guild_id: str,
        ready_by: float,
        *,
        before_channels: Callable[[], Awaitable[None]],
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
                    abort_on_429=True,
                )

            async def structure() -> tuple[object, ...]:
                try:
                    async with asyncio.TaskGroup() as group:
                        reads = self._structure(guild_id, get, group)
                except ExceptionGroup as failed:
                    # A firm refusal takes precedence over a temporary failure in a sibling.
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


def unserved(settings: Settings, guild_id: str) -> tuple[DiscordFailure, str] | None:
    """Why this process reads nothing of the server, whoever asks; None where it reads it."""
    if settings.discord is None:
        return "unavailable", "no_bot_token"
    if not serves_discord_guild(settings, int(guild_id)):
        return "denied", "server_not_allowed"
    return None


class DiscordAdmission:
    """Reads servers as the configured bot. One per application, so that its requests share
    Discord's cooldowns and each server's running scan."""

    def __init__(
        self,
        settings: Settings,
        sessionmaker: async_sessionmaker[AsyncSession],
        *,
        db_now: DbNow | None = None,
    ) -> None:
        self._settings = settings
        self._reader = _Reader(settings.discord.bot_token) if settings.discord else None
        self._shared = (
            _SharedAdmission(self._reader, DiscordAdmissionStore(sessionmaker, db_now))
            if self._reader is not None
            else None
        )

    async def read(
        self, *, tenant_id: UUID, guild_id: str, ready_by: float
    ) -> LiveGuild | DiscordFailure:
        return await self._read(tenant_id, guild_id, ready_by, ())

    async def read_for_room(
        self,
        *,
        tenant_id: UUID,
        guild_id: str,
        parent_id: str,
        thread_id: str | None,
        ready_by: float,
    ) -> LiveGuild | DiscordFailure:
        """Read shared room permissions and look up a missing thread for this read."""
        live = await self._read(tenant_id, guild_id, ready_by, (parent_id,))
        if not isinstance(live, LiveGuild) or thread_id is None or self._reader is None:
            return live
        channels = {channel.id: channel for channel in live.snapshot.channels}
        parent = channels.get(parent_id)
        if parent is None or thread_id in channels:
            return live

        try:
            thread = await self._reader.fetch_thread(guild_id, thread_id, deadline=ready_by)
        except ThreadMismatch:
            return live
        except _ScopeDenied as error:
            if error.code in (10003, 50001):
                return live
            return _failed(guild_id, "unavailable", error.reason)
        except ReadFailed as error:
            return _failed(guild_id, "unavailable", error.reason)
        if (
            thread.type not in (10, 11)
            or thread.parent_id != parent_id
            or parent.type not in THREAD_PARENT_TYPES[thread.type]
        ):
            return live

        snapshot = replace(live.snapshot, channels=(*live.snapshot.channels, thread))
        return replace(live, snapshot=snapshot, raw=raw_facts_of(snapshot))

    async def _read(
        self, tenant_id: UUID, guild_id: str, ready_by: float, room_ids: tuple[str, ...]
    ) -> LiveGuild | DiscordFailure:
        if derive_tenant_uuid(platform="discord", workspace_id=guild_id) != tenant_id:
            return "denied"
        if (why := unserved(self._settings, guild_id)) is not None:
            return _failed(guild_id, *why)
        assert self._shared is not None, "built with the bot's settings"
        return await self._shared.read(tenant_id, guild_id, ready_by, room_ids)


def _failed(guild_id: str, outcome: DiscordFailure, reason: str) -> DiscordFailure:
    log.warning("discord.admission.scan_failed", guild_id=guild_id, outcome=outcome, reason=reason)
    return outcome


_SCAN_S = 8.0
_POLL_S = 0.25
_SEND_MARGIN_S = 1.0
_CLAIM_TTL = timedelta(seconds=10)
_FRESH = timedelta(seconds=20)
_WINDOW = timedelta(seconds=60)
_MAX_SENDS = 6
_ROOM_SEND_LIMIT = 8
_FALLBACK = frozenset({"rate_limited", "attempts_exhausted", "deadline", "httpx"})


def _trim_sends(row: StoredAdmissionRow, now: datetime) -> None:
    # A reservation can precede request dispatch by up to the write budget.
    window = _WINDOW + timedelta(seconds=_SEND_MARGIN_S)
    row.send_timestamps = [sent for sent in row.send_timestamps if now - sent < window]


@dataclass(frozen=True)
class _ServedObservation:
    observation: SerializedGuildObservation
    snapshot_at: datetime
    fallback: bool


def _snapshot(
    row: StoredAdmissionRow, now: datetime, *, fallback: bool = False
) -> _ServedObservation | None:
    at = row.snapshot_at
    if (
        at is None
        or row.observation is None
        or now - at > (_WINDOW if fallback else _FRESH)
        or (row.invalidated_at is not None and at <= row.invalidated_at)
    ):
        return None
    return _ServedObservation(row.observation, at, fallback)


def _restore(
    served: _ServedObservation, ready_by: float, store: DiscordAdmissionStore
) -> LiveGuild:
    observation = served.observation
    snapshot = observation.snapshot
    return LiveGuild(
        snapshot,
        raw_facts_of(snapshot),
        ScanFacts(observation.categories, observation.preview_features),
        observation.bot_user_id,
        ready_by,
        snapshot_at=served.snapshot_at,
        _store=store,
    )


@dataclass(slots=True)
class _Waiter:
    ready_by: float
    room_ids: tuple[str, ...]


def _requested_rooms(waiters: dict[object, _Waiter]) -> set[str]:
    return {room for waiter in waiters.values() for room in waiter.room_ids}


type _SharedResult = tuple[LiveGuild, bool] | DiscordFailure | None


@dataclass(slots=True)
class _Coordinator:
    task: asyncio.Task[_SharedResult]
    waiters: dict[object, _Waiter]


@dataclass(frozen=True)
class _Claim:
    id: str
    started_at: datetime
    deadline: float
    send_limit: int


class _SendBudgetReached(RateLimited):
    """The shared channel request limit was reached during a scan."""


class _SharedAdmission:
    def __init__(self, reader: _Reader, store: DiscordAdmissionStore) -> None:
        self._reader = reader
        self._store = store
        self._coordinators: dict[UUID, _Coordinator] = {}

    async def read(
        self, tenant_id: UUID, guild_id: str, ready_by: float, room_ids: tuple[str, ...]
    ) -> LiveGuild | DiscordFailure:
        if asyncio.get_running_loop().time() >= ready_by:
            return "unavailable"
        waiter = object()
        request = _Waiter(ready_by, room_ids)
        shared = self._coordinators.get(tenant_id)
        if shared is None:
            waiters = {waiter: request}

            async def observe() -> _SharedResult:
                cached = await self._run(tenant_id, guild_id, waiters)
                if isinstance(cached, _ServedObservation):
                    return _restore(cached, ready_by, self._store), cached.fallback
                return cached

            task = asyncio.create_task(observe())
            shared = self._coordinators[tenant_id] = _Coordinator(task, waiters)
        else:
            shared.waiters[waiter] = request
        try:
            async with asyncio.timeout_at(ready_by):
                result = await asyncio.shield(shared.task)
        except TimeoutError:
            return "unavailable"
        finally:
            del shared.waiters[waiter]
        if isinstance(result, tuple):
            live, fallback = result
            if (
                fallback
                and request.room_ids
                and not {channel.id for channel in live.snapshot.channels}.issuperset(
                    request.room_ids
                )
            ):
                return "unavailable"
            return replace(live, ready_by=ready_by)
        return "unavailable" if result is None else result

    def _forget(self, tenant_id: UUID) -> None:
        shared = self._coordinators.get(tenant_id)
        if shared is not None and shared.task is asyncio.current_task():
            del self._coordinators[tenant_id]

    async def _run(
        self, tenant_id: UUID, guild_id: str, waiters: dict[object, _Waiter]
    ) -> _ServedObservation | DiscordFailure | None:
        loop = asyncio.get_running_loop()
        observed_claim = None
        missed_snapshot = None
        try:
            while waiters:
                claim = None
                ready_by = max(waiter.ready_by for waiter in waiters.values())
                async with self._store.lock(tenant_id, deadline=ready_by) as (row, now):
                    if observed_claim is not None:
                        refused_until = row.bot_refused_claims.get(observed_claim)
                        if refused_until is not None and now < refused_until:
                            return "bot_refused"
                    fresh = _snapshot(row, now)
                    send_limit = _MAX_SENDS
                    if fresh is not None:
                        # If a replacement published while we waited, it already checked
                        # Discord on behalf of this request, even if the room is still missing.
                        replaced = (
                            observed_claim is not None and row.snapshot_claim_id != missed_snapshot
                        )
                        rooms = _requested_rooms(waiters)
                        if replaced:
                            row.remember_missing_rooms(rooms)
                        if (
                            replaced
                            or not rooms
                            or rooms.difference(row.missing_room_ids)
                            <= {channel.id for channel in fresh.observation.snapshot.channels}
                        ):
                            # A new caller can have different room requirements while this
                            # cache hit commits its transaction.
                            self._forget(tenant_id)
                            return fresh
                        missed_snapshot = row.snapshot_claim_id
                        send_limit = _ROOM_SEND_LIMIT
                    latest = max((waiter.ready_by for waiter in waiters.values()), default=0.0)
                    remaining = latest - loop.time()
                    if remaining <= 0:
                        return None
                    _trim_sends(row, now)
                    active = (
                        row.claim_id is not None
                        and row.claim_expires_at is not None
                        and row.claim_expires_at > now
                    )
                    if active:
                        if remaining <= _POLL_S:
                            stale = _snapshot(row, now, fallback=True)
                            if stale is not None:
                                return stale
                        observed_claim = row.claim_id
                    else:
                        if (
                            row.next_allowed_start_at is not None
                            and now < row.next_allowed_start_at
                        ) or len(row.send_timestamps) + 2 > send_limit:
                            self._forget(tenant_id)
                            return _snapshot(row, now, fallback=True)
                        scan_by = loop.time() + _SCAN_S
                        if send_limit == _ROOM_SEND_LIMIT:
                            scan_by = min(scan_by, latest)
                        claim = _Claim(str(uuid4()), now, scan_by, send_limit)
                        row.claim_id = claim.id
                        row.claim_expires_at = now + _CLAIM_TTL
                        row.last_started_at = now
                if claim is not None:
                    return await self._scan(tenant_id, guild_id, claim, waiters)
                await sleep(min(_POLL_S, remaining))
            return None
        except Exception as error:
            _failed(guild_id, "unavailable", type(error).__name__)
            return None
        finally:
            self._forget(tenant_id)

    async def _reserve_send(self, tenant_id: UUID, claim: _Claim) -> None:
        loop = asyncio.get_running_loop()
        send_by = min(claim.deadline, loop.time() + _SEND_MARGIN_S)
        try:
            async with self._store.lock(tenant_id, deadline=send_by) as (row, now):
                if (
                    row.claim_id != claim.id
                    or row.claim_expires_at is None
                    or row.claim_expires_at <= now
                ):
                    raise ReadFailed("claim_lost")
                _trim_sends(row, now)
                allowed = len(row.send_timestamps) < claim.send_limit
                if allowed:
                    row.send_timestamps = [*row.send_timestamps, now]
        except TimeoutError:
            raise ReadFailed("reservation_database_timeout") from None
        if not allowed:
            raise _SendBudgetReached()
        if loop.time() >= send_by:
            raise ReadFailed("deadline")

    async def _scan(
        self, tenant_id: UUID, guild_id: str, claim: _Claim, waiters: dict[object, _Waiter]
    ) -> _ServedObservation | DiscordFailure | None:
        async def reserve() -> None:
            await self._reserve_send(tenant_id, claim)

        observation = None
        failure = None
        outcome: DiscordFailure = "unavailable"
        retry_after = 0.0
        budget_reached = False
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
            budget_reached = isinstance(error, _SendBudgetReached)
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
                return _snapshot(row, now)
            row.claim_id = None
            row.claim_expires_at = None
            row.bot_refused_claims = {
                claim_id: until for claim_id, until in row.bot_refused_claims.items() if until > now
            }
            if observation is not None:
                if row.invalidated_at is not None and row.invalidated_at >= claim.started_at:
                    return None
                row.observation = observation
                row.missing_room_ids = []
                row.remember_missing_rooms(_requested_rooms(waiters))
                row.snapshot_at = claim.started_at
                row.snapshot_claim_id = claim.id
                row.next_allowed_start_at = None
                return _ServedObservation(observation, claim.started_at, fallback=False)
            row.next_allowed_start_at = claim.started_at + _FRESH
            if failure in _FALLBACK:
                if retry_after:
                    row.next_allowed_start_at = max(
                        row.next_allowed_start_at, now + timedelta(seconds=retry_after)
                    )
                if budget_reached:
                    self._forget(tenant_id)
                return _snapshot(row, now, fallback=True)
            row.clear_snapshot()
            if outcome == "bot_refused":
                row.bot_refused_claims = row.bot_refused_claims | {claim.id: now + _WINDOW}
            return outcome
