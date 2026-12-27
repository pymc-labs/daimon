"""The member list keeps whether Slack calls each member a guest, and "everyone here" follows it."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.adapters.slack.member_sync import SlackMemberSync
from daimon.core.connections.access import agents_shared, reachable
from daimon.core.connections.model import Person
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores import connections as store
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.sim.slack import SlackAPI, aiohttp_routed
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_TEAM = "T01"
_NOW = datetime(2026, 5, 1, tzinfo=UTC)

Sessions = async_sessionmaker[AsyncSession]


def _user(user_id: str, **flags: object) -> dict[str, Any]:
    return {"id": user_id, "team_id": _TEAM, **flags}


class Workspace:
    """A Slack workspace with a real install, a connection shared with everyone, and a person
    for each user id; its member list is written only by `SlackMemberSync`."""

    def __init__(self, sessions: Sessions, slack: SlackAPI) -> None:
        self.sessions = sessions
        self.slack = slack
        self.fernet = make_fernet()
        runtime = SimpleNamespace(sessionmaker=sessions, fernet=self.fernet, slack_http=None)
        self.sync = SlackMemberSync(runtime, clock=lambda: _NOW)  # type: ignore[arg-type]
        self.people: dict[str, Person] = {}

    async def start(self, users: tuple[str, ...]) -> None:
        async with self.sessions.begin() as session:
            tenant = await make_tenant(session, platform="slack", workspace_id=_TEAM)
            adder = await make_account(session, tenant=tenant)
            await upsert_slack_bot_token(
                session, team_id=_TEAM, encrypted_token=encrypt_token(self.fernet, "xoxb-sim")
            )
            connection = await store.create_connection(
                session, tenant_id=tenant.id, key="docs", name="Docs",
                url="https://docs.example.com/mcp", sign_in="none", signed_server=None,
                added_by=adder.id,
            )  # fmt: skip
            await store.add_share(
                session, tenant_id=tenant.id, connection_id=connection.id, audience="everyone",
                state="approved", requested_by=adder.id,
            )  # fmt: skip
            self.shared_agent = connection.id
            for user in users:
                account = await make_account(session, tenant=tenant)
                await make_platform_principal(
                    session, platform="slack", external_id=user, tenant=tenant, account=account
                )
                self.people[user] = Person(tenant.id, account.id, "slack", user, _TEAM)

    async def reaches(self, user: str) -> bool:
        return bool(await reachable(self.sessions, self.people[user], now=_NOW))

    async def guests(self) -> dict[str, bool | None]:
        async with self.sessions() as session:
            rows = await session.execute(
                text("SELECT platform_user_id, is_guest FROM workspace_members")
            )
            return {user: guest for user, guest in rows.tuples()}


@asynccontextmanager
async def _slack(sessions: Sessions) -> AsyncIterator[Workspace]:
    slack = SlackAPI(team=_TEAM)
    network = ProviderNetwork({slack.host: slack})
    async with aiohttp_routed(network):
        yield Workspace(sessions, slack)
    network.assert_clean()


@pytest.fixture
async def workspace(
    db_session: AsyncSession, db_session_factory: Sessions
) -> AsyncIterator[Workspace]:
    del db_session
    async with _slack(db_session_factory) as world:
        yield world


async def test_a_full_load_records_who_is_a_guest(workspace: Workspace) -> None:
    w = workspace
    await w.start(("U_MEMBER", "U_GUEST", "U_SINGLE", "U_SILENT", "U_UNLISTED"))
    w.slack.members = [
        _user("U_MEMBER", is_restricted=False, is_ultra_restricted=False),
        _user("U_GUEST", is_restricted=True, is_ultra_restricted=False),
        _user("U_SINGLE", is_restricted=False, is_ultra_restricted=True),
        _user("U_SILENT"),
    ]
    assert w.sync.claim_load(_TEAM)
    await w.sync.load(_TEAM)

    assert await w.guests() == {
        "U_MEMBER": False, "U_GUEST": True, "U_SINGLE": True, "U_SILENT": None,
    }  # fmt: skip
    reached = {user: await w.reaches(user) for user in w.people}
    assert reached == {
        "U_MEMBER": True, "U_GUEST": False, "U_SINGLE": False, "U_SILENT": False,
        "U_UNLISTED": False,
    }, "only a listed member the list says is not a guest is the team"  # fmt: skip
    assert await agents_shared(w.sessions, w.people["U_GUEST"], now=_NOW) == frozenset()


async def test_a_member_who_becomes_a_guest_and_back_follows_by_event_and_by_reload(
    workspace: Workspace,
) -> None:
    w = workspace
    await w.start(("U1",))
    joined = _user("U1", is_restricted=False, is_ultra_restricted=False)
    guest = _user("U1", is_restricted=True, is_ultra_restricted=False)
    single = _user("U1", is_restricted=False, is_ultra_restricted=True)

    await w.sync.user_event(_TEAM, joined)
    assert (await w.guests(), await w.reaches("U1")) == ({"U1": False}, True), "team_join"
    await w.sync.user_event(_TEAM, guest)
    assert (await w.guests(), await w.reaches("U1")) == ({"U1": True}, False), "became a guest"
    await w.sync.user_event(_TEAM, _user("U1"))
    assert (await w.guests(), await w.reaches("U1")) == ({"U1": True}, False), (
        "an event that does not say leaves the stored value"
    )
    await w.sync.user_event(_TEAM, joined)
    assert await w.reaches("U1"), "and back"
    await w.sync.user_event(_TEAM, single)
    assert not await w.reaches("U1"), "a single-channel guest"

    w.slack.members = [joined]
    assert w.sync.claim_load(_TEAM, again=True)
    await w.sync.load(_TEAM)
    assert (await w.guests(), await w.reaches("U1")) == ({"U1": False}, True), "back, by reload"
    w.slack.members = [guest]
    assert w.sync.claim_load(_TEAM, again=True)
    await w.sync.load(_TEAM)
    assert (await w.guests(), await w.reaches("U1")) == ({"U1": True}, False), "guest, by reload"
