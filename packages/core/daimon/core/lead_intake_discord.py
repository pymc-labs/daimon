"""Lead intake's Discord facts for one member, over Discord's REST API, for paths with no
chat client (a workflow run's in-process steps).

`RestNativeLeadPermissions` answers `NativeLeadPermissions` as the MCP adapter's
`McpNativeLeadPermissions` does over discord.py, with core's permission rule
(`channel_visibility`): a thread takes its parent's permissions, and a private thread also
needs membership unless the member may manage threads. Each refusal reads as the Discord
tools' own (`missing view_channel permission` and the rest), so both paths refuse alike;
As Discord does, a member who cannot see a channel has none of its other permissions.
`tests/parity/test_lead_read_parity.py` checks the two agree for every member and place.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, Final, cast

import httpx
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_MANAGE_THREADS,
    DISCORD_READ_HISTORY,
    DISCORD_SEND_MESSAGES,
    DISCORD_SEND_MESSAGES_IN_THREADS,
    DISCORD_VIEW_CHANNEL,
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_channel_permissions,
)
from daimon.core.discord_membership import discord_get
from daimon.core.lead_intake_access import WRITE_FACTS_UNKNOWN, NativeChannel

DISCORD_CREATE_PUBLIC_THREADS: Final = 1 << 35
#: Text and announcement channels; forums; public, private and announcement threads.
_TEXT: Final = frozenset({0, 5})
_FORUM: Final = 15
_THREADS: Final = frozenset({10, 11, 12})
_PRIVATE_THREAD: Final = 12
_HIDDEN: Final = "missing view_channel permission"

type _Json = dict[str, Any]


class RestNativeLeadPermissions:
    """One member's lead facts per channel, fetched once each."""

    def __init__(self, client: httpx.AsyncClient, *, guild_id: str, user_id: str) -> None:
        self.client, self.guild_id, self.user_id = client, guild_id, user_id
        self._seen: dict[str, NativeChannel | None] = {}
        self._member: tuple[DiscordMember, int] | None = None
        self._everyone = 0

    async def channel(self, channel_id: str) -> NativeChannel | None:
        if channel_id not in self._seen:
            self._seen[channel_id] = await self._fetch(channel_id)
        return self._seen[channel_id]

    async def _get(self, path: str) -> _Json | None:
        """A Discord object, or None when it is missing or Daimon may not see it."""
        response = await discord_get(self.client, path)
        if response.status_code in (403, 404):
            return None
        response.raise_for_status()
        body: object = response.json()
        return cast(_Json, body) if isinstance(body, dict) else None

    async def _subject(self) -> tuple[DiscordMember, int]:
        """The member and their guild-wide permissions, read once."""
        if self._member is None:
            member = await self._get(f"guilds/{self.guild_id}/members/{self.user_id}")
            guild = await self._get(f"guilds/{self.guild_id}")
            roles = await discord_get(self.client, f"guilds/{self.guild_id}/roles")
            roles.raise_for_status()
            if member is None or guild is None:
                raise LookupError("not a member of the server")
            subject = DiscordMember(
                user_id=self.user_id,
                role_ids=frozenset(str(r) for r in cast(list[object], member.get("roles") or [])),
                is_owner=str(guild.get("owner_id")) == self.user_id,
                timed_out=_timed_out(member.get("communication_disabled_until")),
            )
            bits = {str(r["id"]): int(r["permissions"]) for r in cast(list[_Json], roles.json())}
            self._everyone = bits.get(self.guild_id, 0)
            base = discord_base_permissions(subject, guild_id=self.guild_id, role_permissions=bits)
            if subject.is_owner:
                base |= DISCORD_ADMINISTRATOR
            self._member = subject, base
        return self._member

    def _bits(self, channel: _Json, member: DiscordMember, base: int) -> int:
        overwrites = [
            DiscordOverwrite(
                id=str(o["id"]), type=int(o["type"]), allow=int(o["allow"]), deny=int(o["deny"])
            )
            for o in cast(list[_Json], channel.get("permission_overwrites") or [])
        ]
        return discord_channel_permissions(
            member, guild_id=self.guild_id, base_permissions=base, overwrites=overwrites
        )

    def _everyone_views(self, channel: _Json) -> bool:
        """Whether @everyone sees the channel: its role and the channel's @everyone overwrite."""
        nobody = DiscordMember(user_id="", role_ids=frozenset())
        return bool(self._bits(channel, nobody, self._everyone) & DISCORD_VIEW_CHANNEL)

    async def _fetch(self, channel_id: str) -> NativeChannel | None:
        found = await self._get(f"channels/{channel_id}")
        if found is None or str(found.get("guild_id")) != self.guild_id:
            return None
        member, base = await self._subject()
        admin = bool(base & DISCORD_ADMINISTRATOR)
        kind = int(found.get("type", -1))
        if kind in _THREADS:
            parent = await self._get(f"channels/{found.get('parent_id')}")
            if parent is None:
                return None
            bits = self._bits(parent, member, base)
            private = kind == _PRIVATE_THREAD
            joined: bool | None = None

            async def in_thread() -> bool:
                nonlocal joined
                if joined is None:
                    joined = (
                        await self._get(f"channels/{channel_id}/thread-members/{self.user_id}")
                    ) is not None
                return joined

            manages = admin or bool(bits & DISCORD_MANAGE_THREADS)
            views = admin or bool(bits & DISCORD_VIEW_CHANNEL)
            hidden = not views or (private and not manages and not await in_thread())
            return NativeChannel(
                id=channel_id,
                guild_id=self.guild_id,
                parent_id=str(found.get("parent_id")),
                category_id=str(parent["parent_id"]) if parent.get("parent_id") else None,
                is_text=False,
                is_thread=True,
                private_thread=private,
                everyone_can_view=self._everyone_views(parent),
                can_view=views,
                can_read_history=views and (admin or bool(bits & DISCORD_READ_HISTORY)),
                in_thread_or_manages=not private or manages or await in_thread(),
                thread_view_refusal=None if admin or not hidden else _HIDDEN,
                view_refusal=None if views else _HIDDEN,
                send_refusal=_send_refusal(bits, admin, thread=True),
                create_thread_refusal=None,
            )
        bits = self._bits(found, member, base)
        views = admin or bool(bits & DISCORD_VIEW_CHANNEL)
        return NativeChannel(
            id=channel_id,
            guild_id=self.guild_id,
            parent_id=None,
            category_id=str(found["parent_id"]) if found.get("parent_id") else None,
            is_text=kind in _TEXT,
            is_thread=False,
            private_thread=False,
            everyone_can_view=self._everyone_views(found),
            can_view=views,
            can_read_history=views and (admin or bool(bits & DISCORD_READ_HISTORY)),
            in_thread_or_manages=True,
            thread_view_refusal=None,
            view_refusal=None if views else _HIDDEN,
            send_refusal=_send_refusal(bits, admin, thread=False),
            create_thread_refusal=_create_thread_refusal(bits, admin, forum=kind == _FORUM)
            if kind in _TEXT or kind == _FORUM
            else WRITE_FACTS_UNKNOWN,
        )


def _timed_out(until: object) -> bool:
    """Under a communication timeout now: Discord leaves only viewing and reading history."""
    if not isinstance(until, str) or not until:
        return False
    try:
        return datetime.fromisoformat(until) > datetime.now(UTC)
    except ValueError:
        return False


def _send_refusal(bits: int, admin: bool, *, thread: bool) -> str | None:
    """The Discord tools' send check (`_check_send_permission`) on computed bits."""
    if admin:
        return None
    if not bits & DISCORD_VIEW_CHANNEL:
        return _HIDDEN
    if thread:
        ok = bits & DISCORD_SEND_MESSAGES_IN_THREADS
        return None if ok else "missing send_messages_in_threads permission"
    return None if bits & DISCORD_SEND_MESSAGES else "missing send_messages permission"


def _create_thread_refusal(bits: int, admin: bool, *, forum: bool) -> str | None:
    """The Discord tools' thread creation check (`_check_create_thread_permission`)."""
    if admin:
        return None
    if not bits & DISCORD_VIEW_CHANNEL:
        return _HIDDEN
    if forum:
        return None if bits & DISCORD_SEND_MESSAGES else "missing send_messages permission"
    if not bits & DISCORD_CREATE_PUBLIC_THREADS:
        return "missing create_public_threads permission"
    if not bits & DISCORD_SEND_MESSAGES_IN_THREADS:
        return "missing send_messages_in_threads permission"
    return None
