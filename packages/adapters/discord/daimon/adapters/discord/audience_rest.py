"""Reads one Discord server by REST for its room facts: our own reader, not discord.py's.

`DiscordRestReader.read` fetches the server (its owner and roles), its channels, its
active threads and every member page, and turns the raw payloads straight into the
inputs of `daimon.core.audience_facts.compute_room_facts`. A member's roles are the raw
role ids, checked against the role list read with them. Nothing comes from the gateway
cache.

A read is all or nothing. It raises `ReadFailed` for a missing or malformed field, a
member holding a role the role list lacks, an owner who is not a member, a member page
out of order, or a scan that did not reach the last page. A failed read publishes
nothing.

The whole read has one deadline (`SCAN_DEADLINE_S`), and each request is retried a few
times. A 429 sets a cooldown, global or for its route, that every later request of this
reader waits out, in this read and the next; a wait that would pass the deadline fails
the read at once. All of this is plain asyncio work over httpx, so cancelling a read
leaves no lock or flag behind (discord.py's own HTTP client can, so it is never used
here or cancelled).
"""

from __future__ import annotations

import asyncio
import math
from asyncio import AbstractEventLoop, Lock
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, cast
from weakref import WeakKeyDictionary, WeakValueDictionary

import httpx
import structlog
from daimon.adapters.discord.signed_events import guard_observation
from daimon.core.audience_facts import (
    AudienceChannel,
    AudienceMember,
    compute_room_facts,
)
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.config import Settings
from daimon.core.signed_contents import (
    COSMETIC_CHANNEL_FLAGS,
    ROOM_TYPES,
    THREAD_PARENT_TYPES,
    ScanFacts,
    is_canonical_id,
    preview_features,
)
from daimon.core.stores.audience_facts import StoredRoom, stored_rooms
from pydantic import SecretStr

log = structlog.get_logger(__name__)

DISCORD_API = "https://discord.com/api/v10"
#: Discord's largest member page.
MEMBER_PAGE = 1000
#: A whole read (every request, retry and cooldown) must end within this.
SCAN_DEADLINE_S = 60.0
#: One request must answer within this.
REQUEST_TIMEOUT_S = 10.0
#: Tries per request, for a 429, a 5xx or a lost connection.
ATTEMPTS = 4
#: The wait before a retry that Discord gave no time for.
RETRY_BACKOFF_S = 0.5
#: Thread channel types: none is in the channel list, all come from the active list.
_THREAD_TYPES = frozenset({10, 11, 12})


class ReadFailed(Exception):
    """The server could not be read in full. `reason` is safe to log."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


class ScopeDenied(ReadFailed):
    """Discord explicitly refused access to the requested scope."""


@dataclass(frozen=True)
class GuildSnapshot:
    """One full read of a server, as the room rule needs it."""

    guild_id: str
    owner_id: str
    role_permissions: Mapping[str, int]
    """Every role's permission bits, @everyone's (the server id) included."""
    channels: tuple[AudienceChannel, ...]
    """The server's channels, then its active threads."""
    members: tuple[AudienceMember, ...]
    member_pages: int
    timeouts: Mapping[str, datetime] = field(default_factory=dict[str, datetime])
    """When each timed-out member's time-out ends, as Discord states it (only members with
    one). The room rule reads only whether it has ended; the raw facts keep the moment."""


@dataclass(frozen=True)
class ValidatedScan:
    scan_facts: ScanFacts
    bot_user_id: str


@dataclass(frozen=True)
class ValidationError:
    reason: str


@dataclass(frozen=True)
class ParsedScan:
    guild_id: str
    guild: object
    channels: object
    threads: object
    member_pages: Sequence[object]
    snapshot: GuildSnapshot
    now: datetime


@dataclass
class RateLimits:
    """Discord allowance on one monotonic clock, shared by concurrent reads."""

    global_until: float = 0.0
    routes: dict[str, float] = field(default_factory=dict[str, float])
    buckets: dict[str, str] = field(default_factory=dict[str, str])
    allowance: dict[str, tuple[int, float]] = field(default_factory=dict[str, tuple[int, float]])
    locks: WeakValueDictionary[str, Lock] = field(default_factory=WeakValueDictionary[str, Lock])

    def key(self, route: str) -> str:
        return self.buckets.get(route, route)

    def until(self, route: str) -> float:
        key = self.key(route)
        return max(self.global_until, self.routes.get(key, 0.0))

    def learn(self, route: str, bucket: str) -> None:
        # Discord's bucket hash excludes the major guild identifier.
        major = route.partition(":")[2]
        key = f"bucket:{bucket}:{major}"
        previous = self.key(route)
        if key == previous:
            return
        self.buckets[route] = key
        lock = self.locks.get(previous)
        if lock is not None:
            self.locks.setdefault(key, lock)
        if previous in self.routes:
            self.routes[key] = max(self.routes.get(key, 0.0), self.routes[previous])
        if previous in self.allowance and key not in self.allowance:
            self.allowance[key] = self.allowance[previous]

    @asynccontextmanager
    async def turn(self, route: str) -> AsyncIterator[None]:
        while True:
            key = self.key(route)
            lock = self.locks.setdefault(key, Lock())
            async with lock:
                # A response ahead of this waiter may have identified a shared bucket.
                current = self.key(route)
                if self.locks.setdefault(current, lock) is not lock:
                    continue
                yield
                return

    def reserve(self, route: str, now: float) -> None:
        key = self.key(route)
        known = self.allowance.get(key)
        if known is None:
            return
        remaining, until = known
        if until <= now:
            del self.allowance[key]
            return
        remaining = max(0, remaining - 1)
        self.allowance[key] = (remaining, until)
        if remaining == 0:
            self.routes[key] = max(self.routes.get(key, 0.0), until)


_token_limits: WeakKeyDictionary[AbstractEventLoop, dict[tuple[str, SecretStr], RateLimits]] = (
    WeakKeyDictionary()
)


class DiscordRestReader:
    """Reads servers with the bot token. One per process; reads may run at once."""

    def __init__(
        self,
        token: SecretStr,
        *,
        api: str = DISCORD_API,
        transport: httpx.AsyncBaseTransport | None = None,
        scan_deadline_s: float = SCAN_DEADLINE_S,
        request_timeout_s: float = REQUEST_TIMEOUT_S,
        attempts: int = ATTEMPTS,
        retry_backoff_s: float = RETRY_BACKOFF_S,
        monotonic: Callable[[], float] | None = None,
    ) -> None:
        self._token = token
        self._api = api
        self._transport = transport
        self._scan_deadline_s = scan_deadline_s
        self._request_timeout_s = request_timeout_s
        self._attempts = attempts
        self._retry_backoff_s = retry_backoff_s
        self._monotonic = monotonic
        self._local_limits = (
            RateLimits() if transport is not None or monotonic is not None else None
        )

    @property
    def limits(self) -> RateLimits:
        """Share real API allowance by token and loop, isolating injected transports."""
        if self._local_limits is not None:
            return self._local_limits
        loop = asyncio.get_running_loop()
        readers = _token_limits.setdefault(loop, {})
        key = (self._api, self._token)
        limits = readers.get(key)
        if limits is None:
            limits = RateLimits()
            readers[key] = limits
        return limits

    def _now(self) -> float:
        return self._monotonic() if self._monotonic else asyncio.get_running_loop().time()

    def client(self) -> httpx.AsyncClient:
        """One authenticated client for all requests belonging to a scan."""
        headers = {
            "Authorization": f"Bot {self._token.get_secret_value()}",
            "User-Agent": "DiscordBot (https://github.com/pymc-labs/daimon, 1)",
        }
        return httpx.AsyncClient(
            base_url=self._api,
            headers=headers,
            transport=self._transport,
            timeout=self._request_timeout_s,
        )

    async def read(
        self,
        guild_id: int,
        *,
        now: datetime,
        on_parsed: Callable[[ParsedScan], None] | None = None,
        ready_by: float | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> GuildSnapshot:
        """Read the whole server within the caller's remaining budget."""
        started = self._now()
        deadline = started + self._scan_deadline_s
        if ready_by is not None:
            deadline = min(deadline, ready_by)
        budget = deadline - started
        if not math.isfinite(budget) or budget <= 0:
            raise ReadFailed("deadline")
        gid = str(guild_id)
        resource = self.client() if client is None else nullcontext(client)
        try:
            async with asyncio.timeout(budget), resource as http:

                async def get(
                    route: str, path: str, params: dict[str, str] | None = None
                ) -> object:
                    return await self._get(http, route, path, params, deadline=deadline)

                async with asyncio.TaskGroup() as group:
                    guild = group.create_task(get(f"guild:{gid}", f"/guilds/{gid}"))
                    channels = group.create_task(get(f"channels:{gid}", f"/guilds/{gid}/channels"))
                    threads = group.create_task(
                        get(f"threads:{gid}", f"/guilds/{gid}/threads/active")
                    )
                    pages = group.create_task(self._member_pages(gid, get))
        except TimeoutError:
            raise ReadFailed("deadline") from None
        except ExceptionGroup as group_error:
            for failure in group_error.exceptions:
                if isinstance(failure, ScopeDenied):
                    raise failure from None
            first = _first(group_error)
            if isinstance(first, ReadFailed):
                raise first from None
            if isinstance(first, httpx.HTTPError):
                raise ReadFailed(type(first).__name__) from None
            raise
        snapshot = snapshot_from_payloads(
            gid,
            guild=guild.result(),
            channels=channels.result(),
            threads=threads.result(),
            member_pages=pages.result(),
            now=now,
        )
        if on_parsed is not None:
            guard_observation(
                None,
                lambda: on_parsed(
                    ParsedScan(
                        gid,
                        guild.result(),
                        channels.result(),
                        threads.result(),
                        pages.result(),
                        snapshot,
                        now,
                    )
                ),
            )
        return snapshot

    async def _member_pages(self, gid: str, get: Callable[..., Awaitable[object]]) -> list[object]:
        """Every member page, to the first short one. A full last page needs one more
        request, which comes back empty."""
        pages: list[object] = []
        after = "0"
        while True:
            page = await get(
                f"members:{gid}",
                f"/guilds/{gid}/members",
                {"limit": str(MEMBER_PAGE), "after": after},
            )
            members = _list(page, "members")
            pages.append(members)
            if len(members) < MEMBER_PAGE:
                return pages
            after = member_id_from_payload(members[-1])

    async def _get(
        self,
        http: httpx.AsyncClient,
        route: str,
        path: str,
        params: dict[str, str] | None,
        *,
        deadline: float,
    ) -> object:
        for _attempt in range(self._attempts):
            limits = self.limits
            try:
                async with limits.turn(route):
                    while True:
                        now = self._now()
                        if now >= deadline:
                            raise ReadFailed("deadline")
                        until = limits.until(route)
                        if until <= now:
                            break
                        if until >= deadline:
                            raise ReadFailed("rate_limited")
                        await asyncio.sleep(until - now)
                    limits.reserve(route, now)
                    response = await http.get(path, params=params)
                    self._note_bucket(route, response)
                    if response.status_code == 429:
                        self._note_429(route, response)
                        continue
            except httpx.TransportError:
                await self._backoff(deadline)
                continue
            if response.status_code >= 500:
                await self._backoff(deadline)
                continue
            return self._payload(response)
        raise ReadFailed("attempts_exhausted")

    def _payload(self, response: httpx.Response) -> object:
        if response.status_code != 200:
            raise ReadFailed(f"http_{response.status_code}")
        try:
            return response.json()
        except ValueError:
            raise ReadFailed("not_json") from None

    async def _backoff(self, deadline: float) -> None:
        if self._now() + self._retry_backoff_s > deadline:
            raise ReadFailed("deadline")
        await asyncio.sleep(self._retry_backoff_s)

    def _note_bucket(self, route: str, response: httpx.Response) -> None:
        """Learn Discord's bucket and the allowance available to the next caller."""
        limits = self.limits
        bucket = response.headers.get("X-RateLimit-Bucket")
        if bucket:
            limits.learn(route, bucket)
        raw = response.headers.get("X-RateLimit-Remaining")
        reset = _seconds(response.headers.get("X-RateLimit-Reset-After"))
        if raw is None or reset is None or not raw.isascii() or not raw.isdecimal():
            return
        try:
            remaining = int(raw)
        except ValueError:
            return
        until = self._now() + reset
        if not math.isfinite(until):
            return
        key = limits.key(route)
        limits.allowance[key] = (remaining, until)
        if remaining == 0:
            self._cool(route, reset, is_global=False)

    def _note_429(self, route: str, response: httpx.Response) -> None:
        body: dict[str, Any] = {}
        try:
            parsed = response.json()
            if isinstance(parsed, dict):
                body = cast("dict[str, Any]", parsed)
        except ValueError:
            pass  # Cloudflare's own 429 page: only the header says how long
        retry_after = _seconds(body.get("retry_after"))
        if retry_after is None:
            retry_after = _seconds(response.headers.get("Retry-After"))
        is_global = body.get("global") is True or response.headers.get("X-RateLimit-Global") in (
            "true",
            "True",
        )
        if body == {} and response.headers.get("X-RateLimit-Scope") is None:
            is_global = True  # not Discord's API answering: hold every route back
        self._cool(route, self._retry_backoff_s if retry_after is None else retry_after, is_global)
        log.warning(
            "discord.audience.rate_limited",
            route=route.split(":", 1)[0],
            is_global=is_global,
            retry_after=retry_after,
        )

    def _cool(self, route: str, seconds: float, is_global: bool) -> None:
        until = self._now() + seconds
        if not math.isfinite(until):
            return
        limits = self.limits
        if is_global:
            limits.global_until = max(limits.global_until, until)
        else:
            key = limits.key(route)
            limits.routes[key] = max(limits.routes.get(key, 0.0), until)


def reader_from_settings(settings: Settings) -> DiscordRestReader | None:
    """The reader for the bot's own token; None without Discord settings."""
    if settings.discord is None:
        return None
    return DiscordRestReader(settings.discord.bot_token)


def _first(group: BaseExceptionGroup[BaseException]) -> BaseException:
    """The group's first error. The task group runs plain coroutines, so none nests."""
    return group.exceptions[0]


def _seconds(value: object) -> float | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        seconds = float(cast("str | float", value))
    except (TypeError, ValueError, OverflowError):
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


# --- payloads to the room rule's inputs -------------------------------------------------


def snapshot_from_payloads(
    guild_id: str,
    *,
    guild: object,
    channels: object,
    threads: object,
    member_pages: Sequence[object],
    now: datetime,
) -> GuildSnapshot:
    """The room rule's inputs from Discord's raw JSON, or `ReadFailed`. Pure.

    Every field the rule needs must be present and well formed. A member's role must be
    in the role list; the owner must be a member; member pages must ascend by id from
    the cursor and the last must be short."""
    body = _dict(guild, "guild")
    if _snowflake(body.get("id"), "guild_id") != guild_id:
        raise ReadFailed("guild_id_mismatch")
    owner_id = _snowflake(body.get("owner_id"), "owner_id")
    role_permissions: dict[str, int] = {}
    for raw in _list(body.get("roles"), "roles"):
        role_id, bits = role_from_payload(raw)
        if role_id in role_permissions:
            raise ReadFailed("role_duplicate")
        role_permissions[role_id] = bits
    if guild_id not in role_permissions:
        raise ReadFailed("everyone_role_missing")

    rooms = [channel_from_payload(raw) for raw in _list(channels, "channels")]
    thread_body = _dict(threads, "threads")
    rooms += [_thread(raw) for raw in _list(thread_body.get("threads"), "threads")]

    members: list[AudienceMember] = []
    timeouts: dict[str, datetime] = {}
    seen: set[str] = set()
    after = 0
    for number, page in enumerate(member_pages):
        listed = _list(page, "members")
        if len(listed) > MEMBER_PAGE:
            raise ReadFailed("member_page_too_long")
        if number < len(member_pages) - 1 and len(listed) < MEMBER_PAGE:
            raise ReadFailed("member_page_short")
        for raw in listed:
            member = member_from_payload(raw, role_permissions, owner_id=owner_id, now=now)
            if int(member.user_id) <= after or member.user_id in seen:
                raise ReadFailed("member_order")
            after = int(member.user_id)
            seen.add(member.user_id)
            members.append(member)
            until = timeout_from_payload(raw)
            if until is not None:
                timeouts[member.user_id] = until
    if not member_pages or len(_list(member_pages[-1], "members")) >= MEMBER_PAGE:
        raise ReadFailed("member_pages_incomplete")
    if owner_id not in seen:
        raise ReadFailed("owner_not_a_member")
    return GuildSnapshot(
        guild_id=guild_id,
        owner_id=owner_id,
        role_permissions=role_permissions,
        channels=tuple(rooms),
        members=tuple(members),
        member_pages=len(member_pages),
        timeouts=timeouts,
    )


def rooms_from_snapshot(
    snapshot: GuildSnapshot,
    *,
    internal_role_ids: tuple[str, ...],
    team_role_ids: tuple[str, ...],
    team_room_ids: tuple[str, ...] = (),
) -> dict[str, StoredRoom]:
    """Each room's and active thread's facts, with a thread's parent. Pure.

    An archived thread is not in the read: the store gives it its parent's "contained"
    and makes it narrow."""
    facts = compute_room_facts(
        guild_id=snapshot.guild_id,
        members=snapshot.members,
        role_permissions=snapshot.role_permissions,
        channels=snapshot.channels,
        internal_role_ids=internal_role_ids,
        team_role_ids=team_role_ids,
        team_room_ids=team_room_ids,
    )
    return stored_rooms(facts, snapshot.channels)


def channel_from_payload(raw: object) -> AudienceChannel:
    """A channel as the room rule sees it, from Discord's JSON, or `ReadFailed`."""
    channel = _dict(raw, "channel")
    channel_type = _int(channel.get("type"), "channel_type")
    overwrites = tuple(
        _overwrite(o) for o in _list(channel.get("permission_overwrites"), "overwrites")
    )
    return AudienceChannel(
        _snowflake(channel.get("id"), "channel_id"),
        channel_type,
        _str(channel.get("name"), "channel_name"),
        overwrites=overwrites,
    )


def _thread(raw: object) -> AudienceChannel:
    thread = _dict(raw, "thread")
    thread_type = _int(thread.get("type"), "thread_type")
    if thread_type not in _THREAD_TYPES:
        raise ReadFailed("thread_type")
    return AudienceChannel(
        _snowflake(thread.get("id"), "thread_id"),
        thread_type,
        _str(thread.get("name"), "thread_name"),
        parent_id=_snowflake(thread.get("parent_id"), "thread_parent"),
    )


def _overwrite(raw: object) -> DiscordOverwrite:
    overwrite = _dict(raw, "overwrite")
    kind = _int(overwrite.get("type"), "overwrite_type")
    if kind not in (0, 1):
        raise ReadFailed("overwrite_type")
    return DiscordOverwrite(
        _snowflake(overwrite.get("id"), "overwrite_id"),
        kind,
        _bits(overwrite.get("allow"), "overwrite_allow"),
        _bits(overwrite.get("deny"), "overwrite_deny"),
    )


def member_from_payload(
    raw: object, role_permissions: Mapping[str, int], *, owner_id: str, now: datetime
) -> AudienceMember:
    """A member as the room rule sees it, from Discord's JSON, or `ReadFailed`."""
    member = _dict(raw, "member")
    user = _dict(member.get("user"), "member_user")
    user_id = _snowflake(user.get("id"), "member_id")
    role_ids = frozenset(_snowflake(r, "member_role") for r in _list(member.get("roles"), "roles"))
    if not role_ids <= role_permissions.keys():
        raise ReadFailed("member_role_unresolved")
    is_bot = user.get("bot", False)
    if not isinstance(is_bot, bool):
        raise ReadFailed("member_bot")
    return AudienceMember(
        user_id=user_id,
        role_ids=role_ids,
        is_bot=is_bot,
        is_owner=user_id == owner_id,
        timed_out=_timed_out(member.get("communication_disabled_until"), now),
    )


def member_id_from_payload(raw: object) -> str:
    """The user id of a member, or of a member removal, from Discord's JSON, or `ReadFailed`."""
    return _snowflake(_dict(_dict(raw, "member").get("user"), "member_user").get("id"), "member_id")


def role_from_payload(raw: object) -> tuple[str, int]:
    """A role's id and permission bits from Discord's JSON, or `ReadFailed`."""
    role = _dict(raw, "role")
    return _snowflake(role.get("id"), "role_id"), _bits(role.get("permissions"), "role_permissions")


def id_from_payload(value: object, what: str) -> str:
    """A snowflake field from Discord's JSON, or `ReadFailed` naming `what`."""
    return _snowflake(value, what)


def timeout_from_payload(raw: object) -> datetime | None:
    """When a member's time-out ends, from Discord's member JSON (None when it has none), or
    `ReadFailed`."""
    return _until(_dict(raw, "member").get("communication_disabled_until"))


def _until(value: object) -> datetime | None:
    if value is None:
        return None
    try:
        return datetime.fromisoformat(_str(value, "timeout"))
    except ValueError:
        raise ReadFailed("timeout") from None


def _timed_out(value: object, now: datetime) -> bool:
    until = _until(value)
    return until is not None and until > now


def _dict(value: object, what: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ReadFailed(f"{what}_missing")
    return cast("dict[str, Any]", value)


def _list(value: object, what: str) -> list[Any]:
    if not isinstance(value, list):
        raise ReadFailed(f"{what}_missing")
    return cast("list[Any]", value)


def _str(value: object, what: str) -> str:
    if not isinstance(value, str):
        raise ReadFailed(f"{what}_missing")
    return value


def _int(value: object, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ReadFailed(f"{what}_missing")
    return value


def _snowflake(value: object, what: str) -> str:
    if not isinstance(value, str) or not value.isdigit():
        raise ReadFailed(f"{what}_missing")
    return value


def _bits(value: object, what: str) -> int:
    """Discord sends permission bits as a decimal string."""
    if not isinstance(value, str) or not value.isdigit():
        raise ReadFailed(f"{what}_missing")
    return int(value)


def _canonical_id(value: object) -> str:
    if not is_canonical_id(value):
        raise ReadFailed("invalid_id")
    return value


def _signed_permission(value: object, what: str) -> None:
    bits = _str(value, what)
    if not bits.isascii() or not bits.isdecimal():
        raise ReadFailed("permission_bits")
    try:
        integer = int(bits)
    except ValueError:
        raise ReadFailed("permission_bits") from None
    if integer >= 1 << 63:
        raise ReadFailed("permission_bits")


def _nested_guild(row: Mapping[str, object], guild_id: str) -> None:
    if "guild_id" in row and _canonical_id(row["guild_id"]) != guild_id:
        raise ReadFailed("guild_id_mismatch")


def validate_rest_payloads(
    guild_id: str,
    *,
    guild: object,
    channels: object,
    threads: object,
    member_pages: Sequence[object],
    bot_user_id: str,
    now: datetime,
) -> ValidatedScan | ValidationError:
    try:
        if not isinstance(now, datetime) or now.utcoffset() is None:  # pyright: ignore[reportUnnecessaryIsInstance]
            raise ReadFailed("now_timezone")
        _canonical_id(guild_id)
        _canonical_id(bot_user_id)
        body = _dict(guild, "guild")
        actual_guild = _canonical_id(_snowflake(body.get("id"), "guild_id"))
        if actual_guild != guild_id:
            raise ReadFailed("guild_id_mismatch")
        _canonical_id(_snowflake(body.get("owner_id"), "owner_id"))
        roles = [_dict(role, "role") for role in _list(body.get("roles"), "roles")]
        channel_rows = [_dict(row, "channel") for row in _list(channels, "channels")]
        thread_body = _dict(threads, "threads")
        thread_rows = [_dict(row, "thread") for row in _list(thread_body.get("threads"), "threads")]
        # Preflight the values whose ordinary conversion can raise outside ReadFailed.
        for role in roles:
            _canonical_id(_snowflake(role.get("id"), "role_id"))
            _signed_permission(role.get("permissions"), "role_permissions")
        for channel in channel_rows:
            for value in _list(channel.get("permission_overwrites"), "overwrites"):
                overwrite = _dict(value, "overwrite")
                _signed_permission(overwrite.get("allow"), "overwrite_allow")
                _signed_permission(overwrite.get("deny"), "overwrite_deny")
        member_rows: list[dict[str, Any]] = []
        for number, page in enumerate(member_pages):
            listed = _list(page, "members")
            if len(listed) > MEMBER_PAGE:
                raise ReadFailed("member_page_too_long")
            if number < len(member_pages) - 1 and len(listed) < MEMBER_PAGE:
                raise ReadFailed("member_page_short")
            for value in listed:
                row = _dict(value, "member")
                member_id = _canonical_id(member_id_from_payload(row))
                try:
                    int(member_id)
                except ValueError:
                    raise ReadFailed("invalid_id") from None
                until = timeout_from_payload(row)
                if until is not None and until.utcoffset() is None:
                    raise ReadFailed("timeout_timezone")
                member_roles = [
                    _canonical_id(_snowflake(role, "member_role"))
                    for role in _list(row.get("roles"), "roles")
                ]
                if len(set(member_roles)) != len(member_roles):
                    raise ReadFailed("member_role_duplicate")
                member_rows.append(row)
        snapshot = snapshot_from_payloads(
            guild_id,
            guild=guild,
            channels=channels,
            threads=threads,
            member_pages=member_pages,
            now=now,
        )
        _nested_guild(body, guild_id)
        for role in roles:
            _nested_guild(role, guild_id)
        for row in member_rows:
            _nested_guild(row, guild_id)
            _nested_guild(_dict(row["user"], "member_user"), guild_id)
        bot = next((member for member in snapshot.members if member.user_id == bot_user_id), None)
        if bot is None or not bot.is_bot:
            raise ReadFailed("bot_missing" if bot is None else "bot_not_bot")

        if "features" not in body:
            raise ReadFailed("guild_features_missing")
        try:
            preview = preview_features(body["features"])
        except ValueError as exc:
            raise ReadFailed("guild_features_invalid") from exc

        channel_types = {room.id: room.type for room in snapshot.channels}
        if len(channel_types) != len(snapshot.channels):
            raise ReadFailed("channel_duplicate")
        categories: dict[str, str] = {}
        for row in (*channel_rows, *thread_rows):
            _canonical_id(row["id"])
            _nested_guild(row, guild_id)
            flags = row.get("flags", 0)
            if type(flags) is not int or flags < 0:
                raise ReadFailed("channel_flags")
            if flags & (1 << 17):
                raise ReadFailed("channel_masked")
            if flags & ~COSMETIC_CHANNEL_FLAGS:
                raise ReadFailed("channel_flags")
            if "permissions" in row:
                raise ReadFailed("permission_shape")
        for row, room in zip(channel_rows, snapshot.channels, strict=False):
            if room.type not in ROOM_TYPES and room.type != 4:
                raise ReadFailed("channel_type")
            targets: set[tuple[int, str]] = set()
            for overwrite, raw in zip(room.overwrites, row["permission_overwrites"], strict=True):
                target = (overwrite.type, _canonical_id(overwrite.id))
                _nested_guild(_dict(raw, "overwrite"), guild_id)
                if target in targets:
                    raise ReadFailed("overwrite_duplicate")
                if overwrite.type == 0 and overwrite.id not in snapshot.role_permissions:
                    raise ReadFailed("overwrite_role_unresolved")
                targets.add(target)
            if room.type != 4 and "parent_id" not in row:
                raise ReadFailed("category_missing")
            parent_id = row.get("parent_id")
            if "thread_metadata" in row or "category_id" in row or "category" in row:
                raise ReadFailed("category_invalid")
            if parent_id is not None:
                parent = _canonical_id(parent_id)
                if parent == room.id or room.type == 4 or channel_types.get(parent) != 4:
                    raise ReadFailed("category_invalid")
                categories[room.id] = parent

        _nested_guild(thread_body, guild_id)
        for row in thread_rows:
            parent = _canonical_id(row["parent_id"])
            kind = row["type"]
            if parent == row["id"] or channel_types.get(parent) not in THREAD_PARENT_TYPES[kind]:
                raise ReadFailed("thread_parent_unresolved")
            metadata: Any = row.get("thread_metadata")
            if (
                not isinstance(metadata, dict)
                or type(cast("dict[str, object]", metadata).get("archived")) is not bool
                or "permission_overwrites" in row
            ):
                raise ReadFailed("thread_metadata")
            archived = cast("dict[str, bool]", metadata)["archived"]
            if "archived" in row and (
                type(row["archived"]) is not bool or row["archived"] != archived
            ):
                raise ReadFailed("thread_metadata")
            if archived:
                raise ReadFailed("thread_archived")
            for optional_id in ("owner_id", "last_message_id"):
                if row.get(optional_id) is not None:
                    _canonical_id(row[optional_id])
        for member in _list(thread_body.get("members", []), "members"):
            row = _dict(member, "member")
            _nested_guild(row, guild_id)
            for field in ("id", "user_id"):
                if field in row:
                    _canonical_id(row[field])
        return ValidatedScan(ScanFacts(categories, preview), bot_user_id)
    except ReadFailed as error:
        return ValidationError(error.reason)
