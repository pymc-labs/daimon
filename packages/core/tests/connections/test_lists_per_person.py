"""A signed server that answers per person may list a tool for some people only. Nobody else reads
its name, its words or the server's instructions from anything Daimon shows, admins included, whether
the server answers or not, and also not what an earlier release stored."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core import audit_trail
from daimon.core.agent_editing import AgentActor, AgentEditDeps
from daimon.core.agent_servers import reached_by
from daimon.core.agent_tool_rule_admin import connection_choices
from daimon.core.authz import Subject
from daimon.core.call_place import CallPlace
from daimon.core.connections import calls, declared, manage, review
from daimon.core.connections.agent_use import AgentTurn, AgentUse, agent_use
from daimon.core.connections.model import Actor, Done, Person, Refused
from daimon.core.connections.rule_names import rule_names
from daimon.core.connections.turn_line import _titles  # pyright: ignore[reportPrivateUsage]
from daimon.core.connections.views import detail, listing
from daimon.core.stores import connection_moves
from daimon.core.stores import connections as store
from daimon.core.stores.security_audit import append_event
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.shared_connections import (
    PeopleServer,
    SharedConnection,
    moved_row,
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
    # Refused before any connection was reached, so kept as she typed them.
    for key in ("records", "Records", "rec0rds"):
        await calls.record(sessions, people[0], connection_key=key, tool=PAY, reason="not_shared")
    async with sessions.begin() as session:
        await append_event(
            session, tenant_id=tenant.id, account_id=people[0].account_id, agent_id=None,
            platform=None, platform_user_id=None, tool_name="Records/share", outcome="allowed",
            operation="connection_shared", reason="done",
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
    records = office.records
    return await calls.recent(records.sessions, who, deps=records.deps, connection=records.conn)


async def record_of_the_workspace(office: Office, who: Person) -> object:
    return await calls.recent(office.records.sessions, who, deps=office.records.deps)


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

    assert {row.kind for row in page} == {
        "records/tool not shown", "Records/tool not shown", "rec0rds/tool not shown",
        "Records/share",
    }, "a use's tool is masked however its connection was spelled, and nothing else"  # fmt: skip
    shown = repr((page, kinds, titles))
    assert not [secret for secret in SECRETS if secret in shown], shown
    assert named == [], "a guessed name finds nothing"
    assert [each.kind for each in kinds] == ["Records/share"], "no kind is a tool not shown"
    assert "records" in titles


async def test_a_rule_names_no_such_tool_by_whatever_name_or_address_an_agent_has_it(
    office: Office,
) -> None:
    conn = office.records.conn
    before = moved_row(tenant_id=conn.tenant_id, connection_id=conn.id, name="old")
    names = await calls.tool_names([conn], moves=[before])
    relayed = "https://daimon.example.com/mcp-identity/records"

    for key, address in (
        ("records", ""), ("old", ""), ("own", conn.url), ("own", f"{conn.url}/"), ("own", relayed),
    ):  # fmt: skip
        assert names.ruled(f"{key}/{PAY}", address) == f"{key}/tool not shown", (key, address)
    assert names.ruled(f"docs/{PAY}", "https://docs.example.com/mcp") == f"docs/{PAY}"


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


async def test_only_levels_are_stored_and_stay_once_it_answers_everyone_alike(
    office: Office,
) -> None:
    """Everyone reads what is stored of a server that lists the same for everyone."""
    records, conn = office.records, office.records.conn
    sessions, ids = records.sessions, {"tenant_id": conn.tenant_id, "connection_id": conn.id}

    async def stored() -> dict[str, tuple[store.Level | None, bool]]:
        async with sessions() as session:
            rows = await store.list_tools(session, **ids)
        return {row.name: (row.level, bool(row.snapshot)) for row in rows}

    listed = await calls.own_listing(records.deps, office.ana, conn)
    ana = Actor(office.ana, admin=True)
    await manage.set_tools(records.deps.changes, ana, conn.id, {PAY: "none"}, listed=listed)
    async with sessions.begin() as session:  # a server agents had before, listed the first time
        await connection_moves.save(session, moved_row(name="records", **ids))
        await store.set_approve_until(session, **ids, until=datetime.now(UTC) + timedelta(days=1))
        moved = await store.get_connection(session, **ids)
        assert moved is not None
        first = [each for each in listed if each["name"] == SHARED]
        await review.note_listing(session, moved, first)
    before = await stored()
    identity = records.deps.upstream.identity
    alike = [each.model_copy(update={"answers_per_person": False}) for each in identity.servers]
    await declared.refresh(sessions, identity.model_copy(update={"servers": alike}))

    level, _ = before[SHARED]
    assert level is not None and before[PAY] == ("none", False)
    assert before == {
        SHARED: (level, False), PAY: ("none", False),
        RAISE: (None, True), review.INSTRUCTIONS: (None, True),
    }, "a level is stored with no words; the rest is an earlier release's"  # fmt: skip
    assert await stored() == {SHARED: (level, False), PAY: ("none", False)}


async def test_one_taken_away_stays_so_that_its_record_names_no_such_tool(office: Office) -> None:
    """Without its row nothing says its tools were listed per person. An ordinary connection goes,
    and what was used of it keeps its name."""
    records, conn, now = office.records, office.records.conn, datetime.now(UTC)
    sessions, ben = records.sessions, Actor(office.ben, admin=True)
    async with sessions.begin() as session:
        docs = await store.create_connection(
            session, tenant_id=conn.tenant_id, key="docs", name="Docs",
            url="https://docs.example.com/mcp", sign_in="none", signed_server=None,
            added_by=office.ben.account_id,
        )  # fmt: skip
    await calls.record(
        sessions, office.ana, connection_key="docs", connection_id=docs.id, tool="search",
        reason="ran",
    )  # fmt: skip
    identity = records.deps.upstream.identity
    await declared.refresh(sessions, identity.model_copy(update={"servers": []}))

    stays = await manage.remove(records.deps.changes, ben, conn.id)
    goes = await manage.remove(records.deps.changes, ben, docs.id)

    assert isinstance(stays, Refused) and "records stays here, turned off" in stays.text, stays
    assert isinstance(goes, Done), goes
    assert await listing(sessions, Actor(office.ana, admin=False), now=now) == [], "admins only"
    uses = await record_of_the_workspace(office, office.ben)
    async with sessions() as session:
        trail = await audit_trail.list_entries(session, tenant_id=conn.tenant_id)
        kinds = await audit_trail.list_kinds(session, tenant_id=conn.tenant_id)
        rules = await rule_names(session, tenant_id=conn.tenant_id)  # the channel history's too
    shown = repr((uses, trail, kinds, rules.ruled(f"records/{PAY}", conn.url)))
    assert not [secret for secret in SECRETS if secret in shown], shown
    assert "docs/search" in {k.kind for k in kinds} and "tool='search'" in repr(uses), (
        "an ordinary one's"
    )
