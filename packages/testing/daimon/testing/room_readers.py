"""A small workspace on Discord, Slack or Teams: its people, its rooms and who reads each, as the
platform tells Daimon. Discord's are stored facts; Slack and Teams answer a request."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta

import httpx
from cryptography.fernet import MultiFernet
from daimon.core._models import SharedChannel
from daimon.core.channel_visibility import DISCORD_ADMINISTRATOR, DISCORD_VIEW_CHANNEL
from daimon.core.github_credentials import encrypt_token
from daimon.core.member_reloads import MemberState
from daimon.core.stores.accounts import set_role
from daimon.core.stores.audience_facts import publish_facts
from daimon.core.stores.discord_raw_facts import (
    Channel,
    Member,
    Overwrite,
    RawFacts,
    replace_raw_facts,
)
from daimon.core.stores.domain import Role, TenantRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.workspace_members import apply_changes, replace_members
from sqlalchemy.ext.asyncio import AsyncSession

HOME = "11111111-2222-3333-4444-555555555555"
"""The Microsoft tenant that a Teams workspace here belongs to."""
_ADMIN_ROLE = "9000"


@dataclass
class Rooms:
    tenant: TenantRow
    team: Sequence[str]
    guests: Sequence[str] = ()
    admins: Sequence[str] = ()
    roles: Mapping[str, Sequence[str]] = field(default_factory=dict[str, Sequence[str]])
    """The roles a person holds, on Discord."""
    rooms: Mapping[str, Sequence[str] | None] = field(
        default_factory=dict[str, Sequence[str] | None]
    )
    """Who reads each room; None is everyone, guests too on Discord and Teams."""
    shared: Sequence[str] = ()
    """The rooms that people from outside read."""
    cut: bool = False
    """The platform stops in the middle of a list."""

    async def store(self, session: AsyncSession, fernet: MultiFernet, now: datetime) -> None:
        for room in self.shared:
            session.add(
                SharedChannel(
                    tenant_id=self.tenant.id,
                    platform=self.tenant.platform,
                    channel_id=room,
                    source="platform",
                )
            )
        await self.store_members(session, now)
        if self.tenant.platform == "slack":
            await upsert_slack_bot_token(
                session,
                team_id=self.tenant.external_id,
                encrypted_token=encrypt_token(fernet, "xoxb-test"),
            )
        if self.tenant.platform == "discord":
            await self._store_facts(session, now)

    async def store_members(self, session: AsyncSession, now: datetime) -> None:
        """The member list as each platform's sync writes it. That of Teams is never the whole
        list and names no admin: an admin is known by the role stored when they used Daimon."""
        teams = self.tenant.platform == "teams"
        members = {
            person: MemberState(
                person in self.admins and not teams, None, is_guest=person in self.guests
            )
            for person in (*self.team, *self.guests)
        }
        if not teams:
            await replace_members(
                session,
                tenant_id=self.tenant.id,
                members=members,
                workspace_name="Example",
                now=now,
            )
            return
        await apply_changes(session, tenant_id=self.tenant.id, changes=members, now=now)
        for person in self.admins:
            admin = await get_or_create_platform_principal(
                session, tenant_id=self.tenant.id, platform="teams", external_id=person
            )
            await set_role(session, admin.account_id, Role.ADMIN)

    async def _store_facts(self, session: AsyncSession, now: datetime) -> None:
        def channel(room: str, readers: Sequence[str] | None) -> Channel:
            if readers is None:
                return Channel(room, 0)
            everyone = Overwrite(0, self.tenant.external_id, 0, DISCORD_VIEW_CHANNEL)
            allowed = [Overwrite(1, person, DISCORD_VIEW_CHANNEL, 0) for person in readers]
            return Channel(room, 0, overwrites=(everyone, *allowed))

        until = now + timedelta(days=36500)
        generation = await publish_facts(
            session, tenant_id=self.tenant.id, rooms={}, now=now, fresh_until=until
        )
        held = {
            person: (*self.roles.get(person, ()), *([_ADMIN_ROLE] if person in self.admins else []))
            for person in self.team
        }
        await replace_raw_facts(
            session,
            tenant_id=self.tenant.id,
            facts=RawFacts(
                guild_id=self.tenant.external_id,
                owner_id="1",
                roles={
                    self.tenant.external_id: DISCORD_VIEW_CHANNEL,
                    _ADMIN_ROLE: DISCORD_ADMINISTRATOR,
                    **{role: 0 for roles in self.roles.values() for role in roles},
                },
                channels=tuple(channel(*room) for room in self.rooms.items()),
                members=tuple(Member(person, roles) for person, roles in held.items()),
            ),
            generation=generation + 1 if self.cut else generation,
            now=now,
        )

    def answer(self, request: httpx.Request) -> httpx.Response | None:
        """The platform's answer, None when the request is not for it."""
        match request.url.host:
            case "slack.com":
                return httpx.Response(200, json=self._slack(request))
            case "login.microsoftonline.com":
                return httpx.Response(200, json={"access_token": "bot", "expires_in": 3600})
            case "smba.trafficmanager.net":
                return httpx.Response(200, json=self._teams(request))
            case _:
                return None

    def _slack(self, request: httpx.Request) -> dict[str, object]:
        room, method = request.url.params["channel"], request.url.path.rpartition("/")[2]
        if room not in self.rooms:
            return {"ok": False, "error": "channel_not_found"}
        readers = self.rooms[room]
        if method == "conversations.info":
            return {"ok": True, "channel": {"id": room, "is_private": readers is not None}}
        page, more = self._page(readers or (), request.url.params.get("cursor"))
        return {"ok": True, "members": page, "response_metadata": {"next_cursor": more or ""}}

    def _teams(self, request: httpx.Request) -> dict[str, object]:
        readers = self.rooms[request.url.path.split("/")[-2]]
        everyone = (*self.team, *self.guests) if readers is None else readers
        page, more = self._page(everyone, request.url.params.get("continuationToken"))
        members = [
            {
                "id": f"29:{person}",
                "aadObjectId": person,
                "tenantId": HOME,
                "userRole": "guest" if person in self.guests else "user",
            }
            for person in page
        ]
        answer: dict[str, object] = {"members": members}
        return answer | ({"continuationToken": more} if more else {})

    def _page(self, readers: Sequence[str], cursor: str | None) -> tuple[list[str], str | None]:
        """One person a page, as a list longer than a page comes in several."""
        at = int(cursor or 0)
        more = None if at + 1 >= len(readers) else str(at + 1)
        return list(readers[at : at + 1]), "0" if self.cut else more


__all__ = ["HOME", "Rooms"]
