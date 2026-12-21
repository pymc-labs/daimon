"""Each server's member list, which web access follows.

A full reload per server from the gateway's member chunks, then join, leave, role and
owner changes keep it current. Admin is the server owner, Administrator or Manage Server.
Needs the privileged server members intent. Events during a reload are noted and written
again after it (`member_reloads`), so the older read never undoes them.

The list never decides a room fact: a reload only asks `AudienceSync` for its own REST
reconcile of the server, and a reload that fails or stalls leaves the facts alone.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import structlog
from daimon.adapters.discord._guild_identity import tenant_of as tenant_of
from daimon.adapters.discord.checks import is_member_guild_admin
from daimon.adapters.discord.signed_events import guard_observation, observed_write
from daimon.core.member_reloads import MemberState, ReloadChanges, overlay
from daimon.core.stores import workspace_members as members_store
from daimon.core.stores.tenants import get_tenant
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

import discord

if TYPE_CHECKING:
    from daimon.adapters.discord.audience_sync import AudienceSync
    from daimon.adapters.discord.signed_events import SignedObservationHandle

log = structlog.get_logger(__name__)

#: A server's member chunks must arrive within this; reloads run one at a time, so a
#: stuck one would hold up every later one.
CHUNK_TIMEOUT_S = 300.0


def _utcnow() -> datetime:
    return datetime.now(UTC)


def member_state(guild: discord.Guild, member: discord.Member) -> MemberState:
    """Whether the member is a server admin, and their roles (not @everyone)."""
    return MemberState(
        is_admin=is_member_guild_admin(member, guild_owner_id=guild.owner_id),
        role_ids=tuple(str(role.id) for role in member.roles if not role.is_default()),
    )


def member_states(
    guild: discord.Guild, members: Iterable[discord.Member]
) -> dict[str, MemberState]:
    """Each human member's id and state."""
    return {str(m.id): member_state(guild, m) for m in members if not m.bot}


class MemberSync:
    """Writes what the gateway says about a server's members."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        clock: Callable[[], datetime] = _utcnow,
        audience: AudienceSync | None = None,
        *,
        signed_observer: SignedObservationHandle | None = None,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._clock = clock
        self._audience = audience
        self._signed_observer = signed_observer
        self._changes = ReloadChanges()

    def _mirror_started(self, t: uuid.UUID) -> None:
        observer = self._signed_observer
        if observer is not None:
            guard_observation(observer, lambda: observer.mirror_started(t))

    def _mirror_finished(self, t: uuid.UUID, *, ok: bool, is_reload: bool) -> None:
        observer = self._signed_observer
        if observer is not None:
            guard_observation(
                observer, lambda: observer.mirror_finished(t, ok=ok, is_reload=is_reload)
            )

    async def reload(self, guild: discord.Guild) -> None:
        """Replace the server's list with its full member list, for a live install."""
        tenant_id = tenant_of(guild.id)
        ok = False
        self._mirror_started(tenant_id)
        try:
            if self._audience is not None:
                # Ask for room facts now so a slow member chunk never holds up the read.
                self._audience.request_reconcile(guild)
            self._changes.start(tenant_id)
            try:
                loaded = await self._replace(guild, tenant_id)
            finally:
                late = self._changes.finish(tenant_id)
            if loaded and late:
                async with observed_write(self._sessionmaker, self._signed_observer) as session:
                    await members_store.apply_changes(
                        session, tenant_id=tenant_id, changes=late, now=self._clock()
                    )
            ok = loaded
        finally:
            self._mirror_finished(tenant_id, ok=ok, is_reload=True)

    async def _replace(self, guild: discord.Guild, tenant_id: uuid.UUID) -> bool:
        """Whether the server is installed, and so its list written."""
        if not guild.chunked:
            await asyncio.wait_for(guild.chunk(cache=True), CHUNK_TIMEOUT_S)
        async with observed_write(self._sessionmaker, self._signed_observer) as session:
            tenant = await get_tenant(session, tenant_id)
            if tenant is None or tenant.archived_at is not None:
                return False
            members = overlay(member_states(guild, guild.members), self._changes.seen(tenant_id))
            await members_store.replace_members(
                session,
                tenant_id=tenant_id,
                members=members,
                workspace_name=guild.name,
                now=self._clock(),
            )
        log.info("discord.members.reloaded", guild_id=str(guild.id), members=len(members))
        return True

    async def reload_all(self, guilds: Iterable[discord.Guild]) -> None:
        """One server at a time, so chunking never floods the gateway; one failure
        leaves the rest to load."""
        for guild in guilds:
            try:
                await self.reload(guild)
            except (
                discord.ClientException,
                discord.HTTPException,
                TimeoutError,
                SQLAlchemyError,
            ) as err:
                log.warning(
                    "discord.members.reload_failed",
                    guild_id=str(guild.id),
                    err_type=type(err).__name__,
                )

    async def joined(self, member: discord.Member) -> None:
        """A member joined, or changed roles: listed, with their admin flag and roles."""
        if member.bot:
            return
        tenant_id = tenant_of(member.guild.id)
        ok = False
        self._mirror_started(tenant_id)
        try:
            state = member_state(member.guild, member)
            self._changes.note(tenant_id, str(member.id), state)
            async with observed_write(self._sessionmaker, self._signed_observer) as session:
                await members_store.upsert_member(
                    session,
                    tenant_id=tenant_id,
                    platform_user_id=str(member.id),
                    is_admin=state.is_admin,
                    role_ids=state.role_ids,
                    now=self._clock(),
                )
            ok = True
        finally:
            self._mirror_finished(tenant_id, ok=ok, is_reload=False)

    async def left(self, guild_id: int, user_id: int) -> None:
        """A member left, was kicked or banned."""
        tenant_id = tenant_of(guild_id)
        ok = False
        self._mirror_started(tenant_id)
        try:
            self._changes.note(tenant_id, str(user_id), None)
            async with observed_write(self._sessionmaker, self._signed_observer) as session:
                await members_store.delete_member(
                    session, tenant_id=tenant_id, platform_user_id=str(user_id)
                )
            ok = True
        finally:
            self._mirror_finished(tenant_id, ok=ok, is_reload=False)

    async def admins_changed(self, guild: discord.Guild, members: Iterable[discord.Member]) -> None:
        """Recompute the admin flag and roles of `members` after a role or owner change."""
        states = member_states(guild, members)
        if not states:
            return
        tenant_id = tenant_of(guild.id)
        ok = False
        self._mirror_started(tenant_id)
        try:
            for user_id, state in states.items():
                self._changes.note(tenant_id, user_id, state)
            async with observed_write(self._sessionmaker, self._signed_observer) as session:
                await members_store.update_member_states(
                    session, tenant_id=tenant_id, states=states, now=self._clock()
                )
            ok = True
        finally:
            self._mirror_finished(tenant_id, ok=ok, is_reload=False)

    async def removed(self, guild_id: int) -> None:
        """The bot left the server: forget its list."""
        tenant_id = tenant_of(guild_id)
        ok = False
        self._mirror_started(tenant_id)
        try:
            async with observed_write(self._sessionmaker, self._signed_observer) as session:
                await members_store.clear_members(session, tenant_id=tenant_id)
            ok = True
        finally:
            self._mirror_finished(tenant_id, ok=ok, is_reload=False)
