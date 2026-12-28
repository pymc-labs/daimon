"""A signed server that answers per person may list a tool for some people only. Nobody else reads
its name, its words or the server's instructions from anything Daimon shows, admins included, whether
the server answers or not, and also not what an earlier release stored."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime

import pytest
from daimon.core import audit_trail
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.agent_servers import reached_by
from daimon.core.agent_tool_rule_admin import connection_choices
from daimon.core.authz import Subject
from daimon.core.call_place import CallPlace
from daimon.core.connections import calls, manage
from daimon.core.connections.agent_use import AgentTurn, AgentUse, agent_use
from daimon.core.connections.model import Actor, Done, Person, Refused
from daimon.core.connections.turn_line import _titles  # pyright: ignore[reportPrivateUsage]
from daimon.core.connections.views import detail
from daimon.core.stores import connections as store
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_connections import (
    PeopleServer,
    SharedConnection,
    share_people_server,
    tool,
)
from daimon.testing.shared_helpers import settings as make_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

AGENT = "agent_01Helper"
SHARED, PAY, RAISE = "find_page", "read_pay", "raise_pay"
#: What only Ana may ever read, by name, words or instructions.
SECRETS = (PAY, RAISE, "Pay of everyone", "instructions for ana")


@dataclass
class Office:
    """Ana, whom the server lists its pay tools for, and Ben, an admin it does not."""

    records: SharedConnection
    server: PeopleServer
    ana: Person
    ben: Person

    async def stored(self) -> set[str]:
        conn = self.records.conn
        async with self.records.sessions() as session:
            rows = await store.list_tools(session, tenant_id=conn.tenant_id, connection_id=conn.id)
        return {row.name for row in rows}


@pytest.fixture
async def office(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Office:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        people: list[Person] = []
        for user in ("ana", "ben"):
            account = await make_account(session, tenant=tenant)
            await make_platform_principal(
                session, platform="discord", external_id=user, tenant=tenant, account=account
            )
            people.append(Person(tenant.id, account.id, "discord", user, tenant.external_id))
    words = {"title": "Pay of everyone", "description": "Pay of everyone"}
    tools = [
        tool(SHARED, reads=True),
        tool(PAY, reads=True) | words,
        tool(RAISE, reads=False) | words,
    ]
    server = PeopleServer(tools, only={PAY: "ana", RAISE: "ana"})
    records = await share_people_server(
        sessions, make_settings(), tenant_id=tenant.id, server=server
    )
    for name in (SHARED, PAY):
        await calls.record(
            sessions, people[0], connection_key="records", connection_id=records.conn.id,
            tool=name, reason="ran",
        )  # fmt: skip
    return Office(records, server, people[0], people[1])


Reader = Callable[[Office, Person], Awaitable[object]]


async def connection_screen(office: Office, who: Person) -> object:
    deps = office.records.deps
    shown = await detail(deps, Actor(who, admin=True), office.records.conn.id)
    assert shown is not None
    return shown


async def rule_choices(office: Office, who: Person) -> object:
    deps = office.records.deps
    edits = AgentEditDeps(deps.changes.client, office.records.sessions, None, deps.settings)
    actor = AgentActor(who.tenant_id, who.account_id, Subject(is_admin=True), "web")
    return await connection_choices(edits, actor=actor, calls=deps)


async def workflow_editor(office: Office, who: Person) -> object:
    deps, conn = office.records.deps, office.records.conn
    return await reached_by(
        office.records.sessions, tenant_id=conn.tenant_id, account_id=who.account_id, calls=deps
    )


async def record_of_uses(office: Office, who: Person) -> object:
    return await calls.recent(office.records.deps, who, connection=office.records.conn)


async def record_of_the_workspace(office: Office, who: Person) -> object:
    return await calls.recent(office.records.deps, who)


READERS: list[Reader] = [
    connection_screen,
    rule_choices,
    workflow_editor,
    record_of_uses,
    record_of_the_workspace,
]


@pytest.mark.parametrize("down", [False, True], ids=["answers", "down"])
@pytest.mark.parametrize("read", READERS, ids=lambda read: read.__name__)
async def test_only_whom_a_tool_is_listed_for_reads_of_it(
    office: Office, read: Reader, down: bool
) -> None:
    """The earlier release's rows are in the database throughout (`share_people_server`)."""
    office.server.down = down
    anas, bens = [repr(await read(office, who)) for who in (office.ana, office.ben)]

    assert not [secret for secret in SECRETS if secret in bens], bens
    assert (PAY in anas) is (not down), "she has her own tools, and nobody can say which now"
    assert (SHARED in bens) is (not down), "a tool he has too is his to read"


async def test_what_no_single_person_reads_names_no_such_tool(office: Office) -> None:
    """The audit trail is read by every admin, and a tool in use is shown in a room."""
    sessions, conn = office.records.sessions, office.records.conn
    async with sessions() as session:
        page = await audit_trail.list_entries(session, tenant_id=conn.tenant_id)
        kinds = await audit_trail.list_kinds(session, tenant_id=conn.tenant_id)
        named = await audit_trail.list_entries(
            session, tenant_id=conn.tenant_id,
            query=audit_trail.AuditFilter(source="security", kind=f"records/{PAY}"),
        )  # fmt: skip
    settings = office.records.deps.settings
    use = await agent_use(sessions, settings, _turn(office.ana), now=datetime.now(UTC))
    assert isinstance(use, AgentUse), use
    titles = await _titles(sessions, settings, use, tenant_id=conn.tenant_id)

    assert "records/tool not shown" in repr(page), page
    shown = repr((page, kinds, titles))
    assert not [secret for secret in SECRETS if secret in shown], shown
    assert named == [], "a guessed name finds nothing"
    assert "records" in titles


def _turn(who: Person) -> AgentTurn:
    place = CallPlace(
        who.tenant_id, "turn", "discord", "dm", who.account_id, who.platform_user_id, None,
        attended=True,
    )  # fmt: skip
    return AgentTurn(place, AGENT, who, asks=True, own=True, asked=True, agent_name="Helper")


async def test_a_listing_is_not_kept_and_a_level_holds_for_everyone(office: Office) -> None:
    records, conn = office.records, office.records.conn
    ana, ben = Actor(office.ana, admin=True), Actor(office.ben, admin=True)
    office.server.tools = [*office.server.tools, tool("fresh", reads=True)]

    async def set_level(who: Actor, name: str, level: store.Level) -> object:
        listed = await calls.own_listing(records.deps, who.person, conn)
        return await manage.set_tools(
            records.deps.changes, who, conn.id, {name: level}, listed=listed
        )

    async def levels(who: Person) -> dict[str, store.Level | None]:
        shown = await calls.own_tools(records.deps, who, conn)
        return {t.name: t.level for t in shown if t.name in (SHARED, PAY, RAISE, "fresh")}

    unset, kept = await levels(office.ana), await office.stored()
    refused = await set_level(ben, PAY, "none")
    by_ben, by_ana = await set_level(ben, SHARED, "none"), await set_level(ana, PAY, "none")

    assert unset == {SHARED: "full", PAY: "full", RAISE: "ask", "fresh": "full"}, (
        "by what each does"
    )
    assert "fresh" not in kept, "a listing leaves no row"
    assert isinstance(refused, Refused) and "does not list that tool" in refused.text, refused
    assert isinstance(by_ben, Done) and isinstance(by_ana, Done), (by_ben, by_ana)
    assert await levels(office.ana) == {
        SHARED: "none", PAY: "none", RAISE: "ask", "fresh": "full",
    }  # fmt: skip
    assert await levels(office.ben) == {SHARED: "none", "fresh": "full"}
    ran = await calls.call(records.deps, office.ana, "records", PAY, {}, via="use_tool")
    assert isinstance(ran, Refused) and office.server.calls == [], "an admin turned it off"


async def test_an_unset_read_runs_and_an_unset_change_asks_first(office: Office) -> None:
    """With no row of either: only the person's own listing says what a tool does."""
    deps, server = office.records.deps, office.server
    server.tools = [tool("new_read", reads=True), tool("new_change", reads=False)]
    server.only = dict.fromkeys(("new_read", "new_change"), "ana")

    read = await calls.call(deps, office.ana, "records", "new_read", {}, via="use_tool")
    change = await calls.call(deps, office.ana, "records", "new_change", {}, via="use_tool")
    his = await calls.call(deps, office.ben, "records", "new_read", {}, via="use_tool")

    assert isinstance(read, dict), read
    assert isinstance(change, Refused) and "make_change" in change.text, change
    assert isinstance(his, Refused), "the server did not list it for him"
    assert [name for name, _ in server.calls] == ["new_read"]
