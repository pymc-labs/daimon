"""Who is in the teams Daimon is installed in or has a 1:1 chat with it, and who is a guest.

`workspace_members.is_guest` is what "everyone here" reads. The Bot Framework gives each
team's roster with everyone's `userRole` and needs no Graph permission, so that is the source:
read soon after start, every few hours, and when Teams says someone joined or left or the app
was added to or removed from a team or a 1:1 chat. It is one call for each 500 people of a team.
A 1:1 chat has the same roster, with the one person in it. It is read for who is in no team:
one call each.

The list is never marked as the workspace's whole list (`replace_members`): a person who has
not written to Daimon yet may be in no team, and the web app would refuse them. So someone left
only when an earlier read listed them, every team and chat was read now, and none has them.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable, Iterable, Sequence
from contextlib import suppress
from datetime import UTC, datetime

import structlog
from daimon.adapters.teams.identity import canonical_uuid
from daimon.adapters.teams.lifecycle import TEAMS_SEND_ERRORS
from daimon.core.connections import requests as connection_requests
from daimon.core.member_reloads import MemberState
from daimon.core.stores import workspace_members
from daimon.core.stores.feature_values import lock_tenant
from daimon.core.stores.teams_installations import list_teams_chats, list_teams_installations
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.teams_threads import is_group_chat
from httpx import HTTPStatusError
from microsoft_teams.api import ConversationUpdateActivity, TeamsChannelAccount
from microsoft_teams.apps import ActivityContext, App
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger(__name__)

#: Everyone in one team or chat, by its id.
Roster = Callable[[str], Awaitable[Sequence[TeamsChannelAccount]]]

#: After a start, so a restart answers people first.
FIRST_ROUND_S = 20.0
ROUND_S = 6 * 3600.0
#: Between a change and the round it wakes, so a burst of joins is one round.
WAKE_GAP_S = 30.0
TEAM_GAP_S = 1.0
CHAT_GAP_S = 0.1
#: The Bot Framework client has no timeout of its own.
TEAM_TIMEOUT_S = 120.0
#: The most people one page may hold:
#: https://learn.microsoft.com/microsoftteams/platform/bots/how-to/get-teams-context
PAGE_SIZE = 500


def sdk_roster(app: App) -> Roster:
    async def roster(team_id: str) -> Sequence[TeamsChannelAccount]:
        conversations = app.api.from_service_url(SERVICE_URL).conversations
        found: list[TeamsChannelAccount] = []
        token: str | None = None
        while True:
            page = await conversations.get_paged_members(team_id, PAGE_SIZE, token)
            found += page.members
            if not (token := page.continuation_token):
                return found

    return roster


def is_guest(account: TeamsChannelAccount, *, ours: str) -> bool | None:
    """Whether a roster shows the person as someone from outside; None when it does not say.
    An owner is never one: Teams lets no guest own a team."""
    if account.tenant_id and canonical_uuid(account.tenant_id) != ours:
        return True
    match (account.user_role or "").lower():
        case "user" | "owner":
            return False
        case "guest" | "anonymous":
            return True
        case _:
            return None


def listed(
    rosters: Iterable[Sequence[TeamsChannelAccount]], *, ours: str
) -> dict[str, bool | None]:
    """Everyone the rosters name, by Entra id. A guest anywhere is a guest; bots have no id."""
    found: dict[str, bool | None] = {}
    for roster in rosters:
        for account in roster:
            user_id = canonical_uuid(account.aad_object_id)
            if user_id is None:
                continue
            said = (found.get(user_id), is_guest(account, ours=ours))
            found[user_id] = True if True in said else False if False in said else None
    return found


def in_chat(roster: Sequence[TeamsChannelAccount], *, ours: str) -> dict[str, bool | None]:
    """The person of a 1:1 chat. No team vouches for them, so an account invited from outside is
    a guest whatever its role: Entra puts `#EXT#` in its sign-in name."""
    found = listed([roster], ours=ours)
    invited = any("#ext#" in (account.user_principal_name or "").lower() for account in roster)
    return dict.fromkeys(found, True) if invited else found


class TeamMembers:
    """Keeps `workspace_members` for the one organisation this service serves."""

    def __init__(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        roster: Roster,
        *,
        tenant_id: uuid.UUID,
        entra_tenant_id: str,
        team_gap_s: float = TEAM_GAP_S,
        chat_gap_s: float = CHAT_GAP_S,
        team_timeout_s: float = TEAM_TIMEOUT_S,
    ) -> None:
        self._sessionmaker = sessionmaker
        self._roster = roster
        self._tenant_id = tenant_id
        self._ours = canonical_uuid(entra_tenant_id) or entra_tenant_id
        self._team_gap_s = team_gap_s
        self._chat_gap_s = chat_gap_s
        self._team_timeout_s = team_timeout_s
        self._woken = asyncio.Event()
        #: Who a 1:1 chat is with, as last read: it is not read again while a team lists them.
        self._partner: dict[str, str] = {}

    def wake(self) -> None:
        """Read the rosters again soon."""
        self._woken.set()

    async def on_conversation_update(
        self, ctx: ActivityContext[ConversationUpdateActivity]
    ) -> None:
        """Someone joined or left a team or a channel."""
        if ctx.activity.members_added or ctx.activity.members_removed:
            self.wake()
        await ctx.next()

    async def run(self, *, should_stop: Callable[[], bool]) -> None:
        await asyncio.sleep(FIRST_ROUND_S)
        while not should_stop():
            self._woken.clear()
            try:
                if not await self.read_once():
                    self.wake()
            except Exception:
                # Boundary: a failed round is tried again; until then the last answer stands.
                log.exception("teams.members.round_failed")
            with suppress(TimeoutError):
                await asyncio.wait_for(self._woken.wait(), ROUND_S)
            await asyncio.sleep(WAKE_GAP_S)

    async def read_once(self) -> bool:
        """Read the rosters and store who is in one. False when a team came or went meanwhile, or
        a chat ended: what was read is dropped, or its people would look as if they had left."""
        teams, chats = await self._places()
        rosters: list[Sequence[TeamsChannelAccount]] = []
        for position, team_id in enumerate(teams):
            if position:
                await asyncio.sleep(self._team_gap_s)
            try:
                rosters.append(await self._read(team_id))
            except TEAMS_SEND_ERRORS as err:
                log.info("teams.members.team_failed", error=type(err).__name__)
        found = listed(rosters, ours=self._ours)
        complete = len(rosters) == len(teams)
        read = [chat for chat in chats if self._partner.get(chat) not in found]
        alone: dict[str, bool | None] = {}
        for chat in read:
            await asyncio.sleep(self._chat_gap_s)
            try:
                person = in_chat(await self._read(chat), ours=self._ours)
            except TEAMS_SEND_ERRORS as err:
                # The bot is out of the chat, or it is gone: nobody is in it.
                gone = isinstance(err, HTTPStatusError) and err.response.status_code in (403, 404)
                complete = complete and gone
                log.info("teams.members.chat_failed", error=type(err).__name__)
                continue
            for user_id in person:
                self._partner[chat] = user_id
            alone |= person
        found = alone | found  # what a team says of a person counts
        async with self._sessionmaker.begin() as session:
            # Serial with `TeamInstalls.on_uninstall`, which takes people off the list.
            await lock_tenant(session, self._tenant_id)
            teams_now, chats_now = await self._places(session)
            if teams_now != teams or not set(read) <= set(chats_now):
                return False
            before = await workspace_members.list_member_ids(session, tenant_id=self._tenant_id)
            left = before - found.keys() if complete else frozenset[str]()
            await workspace_members.apply_changes(
                session,
                tenant_id=self._tenant_id,
                # Admins are the admin team's owners, read live for each press.
                changes={u: MemberState(is_admin=False, is_guest=g) for u, g in found.items()}
                | dict.fromkeys(left),
                now=datetime.now(UTC),
            )
            await connection_requests.forget_left(
                session, tenant_id=self._tenant_id, platform="teams", user_ids=left
            )
        log.info("teams.members.read", teams=len(rosters), people=len(found), left=len(left))
        return True

    async def _read(self, conversation_id: str) -> Sequence[TeamsChannelAccount]:
        async with asyncio.timeout(self._team_timeout_s):  # a TimeoutError is an OSError
            return await self._roster(conversation_id)

    async def _places(self, session: AsyncSession | None = None) -> tuple[list[str], list[str]]:
        """The teams the bot is in, and its 1:1 chats."""
        if session is None:
            async with self._sessionmaker() as own:
                return await self._places(own)
        rows = await list_teams_installations(session, tenant_id=self._tenant_id)
        chats = await list_teams_chats(session, tenant_id=self._tenant_id)
        return sorted(row.team_id for row in rows), [c for c in chats if not is_group_chat(c)]


__all__ = ["Roster", "TeamMembers", "is_guest", "listed", "sdk_roster"]
