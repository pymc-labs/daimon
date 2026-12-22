"""Recognize gateway changes that can invalidate a Discord admission scan."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import cast

from daimon.adapters.discord.audience_sync import AUDIENCE_EVENTS
from daimon.core.discord_rest import ReadFailed, member_id_from_payload, timeout_from_payload

_MEMBER_EVENTS = {"GUILD_MEMBER_ADD", "GUILD_MEMBER_UPDATE", "GUILD_MEMBER_REMOVE"}
_MAX_MEMBERS = 10_000


class AdmissionEvents:
    """Track only access-relevant member facts observed on this gateway connection."""

    def __init__(self, *, clock: Callable[[], datetime] = lambda: datetime.now(UTC)) -> None:
        self._clock = clock
        self._members: OrderedDict[tuple[int, str], tuple[frozenset[str], datetime | None]] = (
            OrderedDict()
        )

    def clear(self) -> None:
        """Forget member state when the gateway may have missed events."""
        self._members.clear()

    def forget(self, guild_id: int) -> None:
        """Forget member state for one server that lost gateway coverage."""
        for key in [key for key in self._members if key[0] == guild_id]:
            del self._members[key]

    def is_material(self, event: str, guild_id: int, data: Mapping[str, object]) -> bool:
        if event not in _MEMBER_EVENTS:
            return event in AUDIENCE_EVENTS

        payload = dict(data)
        try:
            key = guild_id, member_id_from_payload(payload)
            previous = self._members.pop(key, None)
            if event == "GUILD_MEMBER_REMOVE":
                return True
            until = timeout_from_payload(payload)
        except ReadFailed:
            return True

        raw_roles = payload.get("roles")
        roles = cast("list[object]", raw_roles) if isinstance(raw_roles, list) else None
        if (
            roles is None
            or any(not isinstance(role, str) or not role.isdecimal() for role in roles)
            or (until is not None and until.utcoffset() is None)
        ):
            return True

        role_ids = frozenset(cast("list[str]", roles))
        self._members[key] = role_ids, until
        if len(self._members) > _MAX_MEMBERS:
            self._members.popitem(last=False)
        if previous is None or event == "GUILD_MEMBER_ADD":
            return True

        now = self._clock()
        old_roles, old_until = previous
        old_timeout = old_until if old_until is not None and old_until > now else None
        timeout = until if until is not None and until > now else None
        return old_roles != role_ids or old_timeout != timeout


@dataclass
class _PendingInvalidation:
    task: asyncio.Task[None] | None = None
    writing: bool = False
    repeat: bool = False


class AdmissionInvalidations:
    """Share queued work per guild and bound concurrent database writers."""

    def __init__(self) -> None:
        self._slots = asyncio.Semaphore(4)
        self._pending: dict[int, _PendingInvalidation] = {}

    async def invalidate(self, guild_id: int, write: Callable[[int], Awaitable[None]]) -> None:
        pending = self._pending.get(guild_id)
        if pending is None:
            pending = self._pending[guild_id] = _PendingInvalidation()
            pending.task = asyncio.create_task(self._run(guild_id, pending, write))
        elif pending.writing:
            # The current write may already have sampled its timestamp. Cover newer
            # events with one more write while sharing the same pending task.
            pending.repeat = True
        assert pending.task is not None
        await asyncio.shield(pending.task)

    async def _run(
        self, guild_id: int, pending: _PendingInvalidation, write: Callable[[int], Awaitable[None]]
    ) -> None:
        try:
            while True:
                async with self._slots:
                    pending.writing = True
                    pending.repeat = False
                    await write(guild_id)
                    pending.writing = False
                if not pending.repeat:
                    return
        finally:
            del self._pending[guild_id]
