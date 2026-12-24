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
    DISCORD_VIEW_CHANNEL,
    MISSING_VIEW,
    DiscordMember,
    DiscordOverwrite,
    create_thread_refusal,
    discord_base_permissions,
    discord_channel_permissions,
    send_refusal,
)
from daimon.core.discord_membership import discord_get
from daimon.core.discord_rest import classify_discord_member_404
from daimon.core.lead_intake_access import WRITE_FACTS_UNKNOWN, NativeChannel
from daimon.core.lead_intake_service import FailedForNow

#: Text and announcement channels; forum and media channels; public, private and
#: announcement threads.
_TEXT: Final = frozenset({0, 5})
_FORUMS: Final = frozenset({15, 16})
_THREADS: Final = frozenset({10, 11, 12})
_PRIVATE_THREAD: Final = 12


class _Unreadable(Exception):
    """Discord would not say: the channel's facts are unknown, as when it is missing."""


type _Json = dict[str, Any]


class RestNativeLeadPermissions:
    """One member's lead facts per channel, fetched once each."""

    def __init__(self, client: httpx.AsyncClient, *, guild_id: str, user_id: str) -> None:
        self.client, self.guild_id, self.user_id = client, guild_id, user_id
        self._seen: dict[str, NativeChannel | None] = {}
        self._member: tuple[DiscordMember, int] | None = None
        self._everyone = 0
        self._unreadable = False

    async def channel(self, channel_id: str) -> NativeChannel | None:
        """The channel's facts for the member; None when it, the member or the server's
        roles cannot be read, as the chat path answers."""
        if channel_id not in self._seen:
            try:
                self._seen[channel_id] = (
                    await self._fetch(channel_id) if _snowflake(channel_id) else None
                )
            except _Unreadable:
                self._seen[channel_id] = None
        return self._seen[channel_id]

    async def _get(self, path: str, *, membership: bool = False) -> _Json | None:
        """A Discord object, or None when it is missing or Daimon may not see it."""
        response = await discord_get(self.client, path)
        if response.status_code == 403 or (not membership and response.status_code == 404):
            return None
        if membership and response.is_error:
            if classify_discord_member_404(response.status_code, response.content) == "not_member":
                return None
            raise FailedForNow("membership_unavailable")
        response.raise_for_status()
        body: object = response.json()
        return cast(_Json, body) if isinstance(body, dict) else None

    async def _subject(self) -> tuple[DiscordMember, int]:
        """The member and their guild-wide permissions, read once; unreadable once is
        unreadable for every channel."""
        if self._unreadable:
            raise _Unreadable
        if self._member is None:
            member = await self._get(
                f"guilds/{self.guild_id}/members/{self.user_id}", membership=True
            )
            guild = await self._get(f"guilds/{self.guild_id}", membership=True)
            roles = await discord_get(self.client, f"guilds/{self.guild_id}/roles")
            if roles.is_error and roles.status_code != 403:
                raise FailedForNow("membership_unavailable")
            if roles.status_code == 403 or member is None or guild is None:
                self._unreadable = True  # not a member now, or the server's roles are closed
                raise _Unreadable
            roles.raise_for_status()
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
        bits = discord_channel_permissions(
            member, guild_id=self.guild_id, base_permissions=base, overwrites=overwrites
        )
        if bits & DISCORD_ADMINISTRATOR:
            return bits
        # As Discord does: a channel the member cannot see grants nothing else there.
        return bits if bits & DISCORD_VIEW_CHANNEL else 0

    def _everyone_views(self, channel: _Json) -> bool:
        """Whether @everyone sees the channel: its role and the channel's @everyone overwrite."""
        nobody = DiscordMember(user_id="", role_ids=frozenset())
        bits = self._bits(channel, nobody, self._everyone)
        return bool(bits & (DISCORD_ADMINISTRATOR | DISCORD_VIEW_CHANNEL))

    async def _fetch(self, channel_id: str) -> NativeChannel | None:
        found = await self._get(f"channels/{channel_id}")
        if found is None or str(found.get("guild_id")) != self.guild_id:
            return None
        member, base = await self._subject()
        admin = bool(base & DISCORD_ADMINISTRATOR)
        kind = int(found.get("type", -1))
        if kind in _THREADS:
            parent_id = str(found.get("parent_id"))
            parent = await self._get(f"channels/{parent_id}") if _snowflake(parent_id) else None
            if parent is None:
                return None
            bits = self._bits(parent, member, base)
            private = kind == _PRIVATE_THREAD
            joined: bool | None = None

            async def in_thread() -> bool:
                nonlocal joined
                if joined is None:
                    path = f"channels/{channel_id}/thread-members/{self.user_id}"
                    response = await discord_get(self.client, path)
                    if (
                        classify_discord_member_404(response.status_code, response.content)
                        == "not_member"
                    ):
                        joined = False
                    else:
                        if response.status_code == 403:
                            raise _Unreadable
                        if response.status_code == 404:
                            try:
                                error: object = response.json()
                            except ValueError:
                                error = None
                            if isinstance(error, dict) and cast(_Json, error).get("code") == 10003:
                                raise _Unreadable  # The thread is gone.
                        if not response.is_success:
                            raise FailedForNow("membership_unavailable")
                        joined = True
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
                thread_view_refusal=None if admin or not hidden else MISSING_VIEW,
                view_refusal=None if views else MISSING_VIEW,
                send_refusal=send_refusal(bits, admin=admin, thread=True),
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
            view_refusal=None if views else MISSING_VIEW,
            send_refusal=send_refusal(bits, admin=admin, thread=False),
            create_thread_refusal=create_thread_refusal(bits, admin=admin, forum=kind in _FORUMS)
            if kind in _TEXT or kind in _FORUMS
            else WRITE_FACTS_UNKNOWN,
        )


def _snowflake(value: str) -> bool:
    """A Discord id: ASCII digits only, as `int()` reads it on the chat path."""
    return value.isascii() and value.isdigit()


def _timed_out(until: object) -> bool:
    """Under a communication timeout now: Discord leaves only viewing and reading history."""
    if not isinstance(until, str) or not until:
        return False
    try:
        return datetime.fromisoformat(until) > datetime.now(UTC)
    except ValueError:
        return False
