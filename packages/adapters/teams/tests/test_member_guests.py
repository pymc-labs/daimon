"""The roster of each team keeps whether a person is a guest, and "everyone here" follows it."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.teams.installations import TeamInstalls
from daimon.adapters.teams.member_sync import TeamMembers, sdk_roster
from daimon.core.connections.access import reachable
from daimon.core.connections.model import Person
from daimon.core.mcp_auth import mint_chat_mcp_token
from daimon.core.stores import connections as store
from daimon.core.stores.mcp_tokens import get_mcp_token
from daimon.core.stores.teams_installations import (
    record_teams_chat,
    record_teams_installation,
)
from daimon.core.workspace_admission import AllowedWorkspaces
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.sim.teams import BotFrameworkAPI, roster_member
from microsoft_teams.api import UninstalledActivity
from microsoft_teams.apps import App
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import (
    ENTRA_TENANT_ID,
    TeamsApiFake,
    build_teams_runtime,
    make_channel_activity,
    post_activity,
    running_service,
)

_NOW = datetime(2026, 5, 1, tzinfo=UTC)
_ELSEWHERE = str(uuid.UUID(int=99))
MEMBER, GUEST, ANONYMOUS, OUTSIDER, SILENT, UNLISTED = (
    str(uuid.UUID(int=n)) for n in range(10, 16)
)

Sessions = async_sessionmaker[AsyncSession]


class Organisation:
    """A Teams organisation with a connection shared with everyone and a person for each user
    id; its member list is written only by `TeamMembers`, from the simulated rosters."""

    def __init__(self, sessions: Sessions, teams: BotFrameworkAPI, app: App) -> None:
        self.sessions, self.teams, self.app = sessions, teams, app
        self.people: dict[str, Person] = {}
        self.running: dict[str, uuid.UUID] = {}
        self.woken = 0

    async def start(self, *users: str) -> None:
        async with self.sessions.begin() as session:
            tenant = await make_tenant(session, platform="teams", workspace_id=ENTRA_TENANT_ID)
            adder = await make_account(session, tenant=tenant)
            connection = await store.create_connection(
                session, tenant_id=tenant.id, key="docs", name="Docs",
                url="https://docs.example.com/mcp", sign_in="none", signed_server=None,
                added_by=adder.id,
            )  # fmt: skip
            await store.add_share(
                session, tenant_id=tenant.id, connection_id=connection.id, audience="everyone",
                state="approved", requested_by=adder.id,
            )  # fmt: skip
            for user in users:
                account = await make_account(session, tenant=tenant)
                await make_platform_principal(
                    session, platform="teams", external_id=user, tenant=tenant, account=account
                )
                self.people[user] = Person(tenant.id, account.id, "teams", user, ENTRA_TENANT_ID)
        self.tenant_id, self.connection_id, self.adder_id = tenant.id, connection.id, adder.id
        self.sync = TeamMembers(
            self.sessions, sdk_roster(self.app),
            tenant_id=tenant.id, entra_tenant_id=ENTRA_TENANT_ID, team_gap_s=0,
            chat_gap_s=0,
        )  # fmt: skip

    async def install(self, team: str, *roster: dict[str, Any]) -> None:
        self.teams.rosters[team] = list(roster)
        async with self.sessions.begin() as session:
            await record_teams_installation(
                session, tenant_id=self.tenant_id, team_id=team, group_id=f"g-{team}", name=team
            )

    async def chat(self, chat: str, *roster: dict[str, Any]) -> None:
        self.teams.rosters[chat] = list(roster)
        async with self.sessions.begin() as session:
            await record_teams_chat(session, tenant_id=self.tenant_id, conversation_id=chat)

    async def uninstall(self, team: str, *, by: str | None = None) -> None:
        """Remove the app from a team, or from the 1:1 chat of the person `by`."""

        def woken() -> None:
            self.woken += 1

        installs = TeamInstalls(
            self.sessions, cast(Any, None), tenant_id=self.tenant_id,
            entra_tenant_id=ENTRA_TENANT_ID, teams_changed=woken, allowed=AllowedWorkspaces(),
        )  # fmt: skip
        payload = {
            "type": "installationUpdate", "action": "remove", "id": "a1", "channelId": "msteams",
            "from": {"id": "29:admin", "aadObjectId": by}, "recipient": {"id": "28:bot"},
            "conversation": {
                "id": team, "conversationType": "personal" if by else "channel",
                "tenantId": ENTRA_TENANT_ID,
            },
            "channelData": {} if by else {"team": {"id": team}},
        }  # fmt: skip
        context = SimpleNamespace(activity=UninstalledActivity.model_validate(payload))
        await installs.on_uninstall(cast(Any, context))

    async def share_with(self, user: str) -> None:
        async with self.sessions.begin() as session:
            await store.add_share(
                session, tenant_id=self.tenant_id, connection_id=self.connection_id,
                audience="person", person_id=self.people[user].account_id, state="approved",
                requested_by=self.adder_id,
            )  # fmt: skip

    async def start_work(self) -> None:
        """An agent starts answering each person: its credential, live for an hour."""
        async with self.sessions.begin() as session:
            for user, person in self.people.items():
                _, self.running[user], _ = await mint_chat_mcp_token(
                    session, account_id=person.account_id, agent_id=self.adder_id,
                    secret=b"s" * 32, now=datetime.now(UTC), ttl=timedelta(hours=1),
                )  # fmt: skip

    async def working_for(self) -> set[str]:
        async with self.sessions() as session:
            rows = {
                user: await get_mcp_token(session, jti=jti) for user, jti in self.running.items()
            }
        return {user for user, row in rows.items() if row is not None and row.revoked_at is None}

    async def reaches(self, user: str) -> bool:
        return bool(await reachable(self.sessions, self.people[user], now=_NOW))

    async def guests(self) -> dict[str, bool | None]:
        async with self.sessions() as session:
            rows = await session.execute(
                text("SELECT platform_user_id, is_guest FROM workspace_members")
            )
            return {user: guest for user, guest in rows.tuples()}


@pytest.fixture
async def organisation(
    db_session: AsyncSession, db_session_factory: Sessions, stub_bot_token: None
) -> AsyncIterator[Organisation]:
    del db_session, stub_bot_token
    teams = BotFrameworkAPI(tenant=ENTRA_TENANT_ID)
    network = ProviderNetwork({teams.host: teams})
    with network.installed():
        app = App(client_id="bot", client_secret="s", tenant_id=ENTRA_TENANT_ID)
        yield Organisation(db_session_factory, teams, app)


async def test_a_round_records_who_is_a_guest(organisation: Organisation) -> None:
    o = organisation
    await o.start(MEMBER, GUEST, ANONYMOUS, OUTSIDER, SILENT, UNLISTED)
    await o.install(
        "t1",
        roster_member(MEMBER, tenant=ENTRA_TENANT_ID),
        roster_member(GUEST, role="guest", tenant=ENTRA_TENANT_ID),
        roster_member(ANONYMOUS, role="anonymous"),
        roster_member(OUTSIDER, tenant=_ELSEWHERE),
        roster_member(SILENT, role=None),
        {"id": "28:bot", "name": "daimon"},
    )
    assert await o.sync.read_once(), "no team came or went meanwhile"

    assert await o.guests() == {
        MEMBER: False, GUEST: True, ANONYMOUS: True, OUTSIDER: True, SILENT: None,
    }, "the bot is nobody"  # fmt: skip
    reached = {user for user in o.people if await o.reaches(user)}
    assert reached == {MEMBER}, "only a listed member the roster says is not a guest is the team"


async def test_every_page_of_every_team_is_read(organisation: Organisation) -> None:
    o = organisation
    await o.start()
    many = [str(uuid.UUID(int=n)) for n in range(1000, 1600)]
    await o.install("t1", *(roster_member(user) for user in many))
    await o.install("t2", roster_member(MEMBER))
    await o.sync.read_once()
    assert await o.guests() == dict.fromkeys([*many, MEMBER], False), "601 people in two teams"


async def test_someone_in_no_team_any_more_loses_what_was_shared_with_them(
    organisation: Organisation,
) -> None:
    o = organisation
    await o.start(MEMBER, GUEST, UNLISTED)
    for user in o.people:
        await o.share_with(user)
    await o.install("t1", roster_member(MEMBER), roster_member(GUEST, role="guest"))
    await o.install("t2", roster_member(MEMBER))
    await o.sync.read_once()
    await o.start_work()

    o.teams.rosters["t1"] = []
    del o.teams.rosters["t2"]
    await o.sync.read_once()
    assert set(await o.guests()) == {MEMBER, GUEST}, "a team that cannot be read proves nothing"
    assert await o.reaches(GUEST), "so nobody lost their share"
    assert await o.working_for() == set(o.people), "and nothing running was cut off"

    o.teams.rosters["t2"] = [roster_member(MEMBER)]
    await o.sync.read_once()
    assert await o.guests() == {MEMBER: False}, "the guest is in no team now"
    assert not await o.reaches(GUEST), "the share by name is gone"
    assert await o.reaches(UNLISTED), "a person no team ever listed did not leave"
    assert await o.working_for() == {MEMBER, UNLISTED}, "what ran for the guest has ended"


async def test_removing_the_app_from_a_team_is_not_its_people_leaving(
    organisation: Organisation,
) -> None:
    o = organisation
    await o.start(MEMBER, GUEST)
    await o.share_with(GUEST)
    await o.install("t1", roster_member(MEMBER))
    await o.install("t2", roster_member(GUEST, role="guest"))
    await o.sync.read_once()
    await o.start_work()
    await o.uninstall("t2")
    assert (await o.guests(), o.woken) == ({}, 1), "the list starts over, soon"
    await o.sync.read_once()
    assert await o.working_for() == {MEMBER, GUEST}
    assert await o.guests() == {MEMBER: False}, "the team that is left"
    assert await o.reaches(GUEST), "what was shared by name stays"


async def test_who_only_writes_in_a_1_1_chat_is_the_team_unless_a_guest(
    organisation: Organisation,
) -> None:
    o = organisation
    await o.start(MEMBER, GUEST, ANONYMOUS, OUTSIDER, SILENT, UNLISTED)
    await o.install("t1", roster_member(ANONYMOUS, role="guest"))
    await o.chat("a:1member", roster_member(MEMBER, tenant=ENTRA_TENANT_ID))
    await o.chat("a:1guest", roster_member(GUEST, role="guest"))
    await o.chat("a:1anonymous", roster_member(ANONYMOUS))
    await o.chat("a:1outsider", roster_member(OUTSIDER, login="o_example.com#EXT#@example.org"))
    await o.chat("a:1silent", roster_member(SILENT, role=None))
    await o.chat("19:group@thread.v2", roster_member(UNLISTED))
    await o.sync.read_once()

    assert await o.guests() == {
        MEMBER: False, GUEST: True, ANONYMOUS: True, OUTSIDER: True, SILENT: None,
    }, "a team's word counts before a chat's, and a group chat is nobody's own"  # fmt: skip
    assert {user for user in o.people if await o.reaches(user)} == {MEMBER}


async def test_a_1_1_chat_keeps_a_person_on_the_list(organisation: Organisation) -> None:
    o = organisation
    await o.start(MEMBER, GUEST)
    for user in o.people:
        await o.share_with(user)
    await o.install("t1", roster_member(MEMBER))
    await o.chat("a:1member", roster_member(MEMBER))
    await o.chat("a:1guest", roster_member(GUEST, role="guest"))
    await o.sync.read_once()
    o.teams.rosters["t1"] = []
    await o.sync.read_once()
    assert await o.guests() == {MEMBER: False, GUEST: True}, "in no team, but in a chat"

    await o.start_work()
    await o.uninstall("a:1guest", by=GUEST)
    assert (await o.guests(), o.woken) == ({MEMBER: False}, 1)
    await o.sync.read_once()
    assert await o.working_for() == {MEMBER, GUEST}, "an agent in a channel goes on for them"
    assert await o.reaches(GUEST), "ending the chat is not leaving: a share by name stays"

    del o.teams.rosters["a:1member"]
    await o.sync.read_once()
    assert await o.guests() == {}, "in no team and in no chat"
    assert not await o.reaches(MEMBER)


@pytest.mark.parametrize("team", ["t2", "a:1guest"])
async def test_a_read_that_an_uninstall_overtakes_is_dropped(
    organisation: Organisation, team: str
) -> None:
    o = organisation
    await o.start()
    await o.install("t1", roster_member(MEMBER))
    await o.install("t2", roster_member(GUEST, role="guest"))
    await o.chat("a:1guest", roster_member(UNLISTED))
    read = o.sync._roster

    async def slow(place: str) -> Any:
        people = await read(place)
        if place == team:
            await o.uninstall(team, by=UNLISTED if team == "a:1guest" else None)
        return people

    o.sync._roster = slow
    assert not await o.sync.read_once(), "read again"
    assert await o.guests() == {}, "nothing of the older read is written"


async def test_someone_joining_a_team_or_starting_a_chat_wakes_a_round(
    db_session_factory: Sessions, provisioned_tenant: None, entra_env: None, stub_bot_token: None
) -> None:
    del provisioned_tenant, entra_env, stub_bot_token
    async with running_service(build_teams_runtime(db_session_factory), TeamsApiFake()) as service:
        members = service.turns._members
        assert members is not None and not members._woken.is_set(), "nothing happened yet"
        joined = make_channel_activity() | {
            "type": "conversationUpdate", "membersAdded": [{"id": "29:new"}],
            "channelData": {"team": {"id": "t1"}, "eventType": "teamMemberAdded"},
        }  # fmt: skip
        await post_activity(service, joined)
        assert members._woken.is_set(), "a joiner is read soon, not in hours"

        members._woken.clear()
        started = make_channel_activity() | {
            "type": "installationUpdate", "action": "add", "channelData": {},
            "conversation": {
                "id": "a:1new", "conversationType": "personal", "tenantId": ENTRA_TENANT_ID,
            },
        }  # fmt: skip
        await post_activity(service, started)
        assert members._woken.is_set(), "so is who starts a 1:1 chat"
        members._woken.clear()
        await post_activity(service, started)
        assert not members._woken.is_set(), "once"
