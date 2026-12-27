"""The connections tables come and go with their migrations, the credential form's check takes
the `connect` and `connection_sign_in` kinds only while they exist, and what people had said yes
to, shared and set is kept when the first use starts to ask."""

import uuid
from collections.abc import Callable

import pytest
from alembic.migration import MigrationContext
from alembic.operations import Operations
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.migrations import load_migration
from sqlalchemy import Connection, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES = {
    "connections",
    "connection_shares",
    "connection_tools",
    "connection_skills",
    "connection_requests",
    "connection_consents",
}


def _run(step: str, slug: str = "connections") -> Callable[[Connection], None]:
    migration = load_migration(slug)

    def inner(sync: Connection) -> None:
        with Operations.context(MigrationContext.configure(sync)):
            getattr(migration, step)()

    return inner


async def _before_first_use(session: AsyncSession) -> None:
    """The tables as the release before had them, empty."""
    connection = await session.connection()
    await connection.run_sync(_run("downgrade", "connection_openings"))
    await connection.run_sync(_run("downgrade", "connections_first_use"))


async def _tables(session: AsyncSession) -> set[str]:
    rows = await session.execute(
        text(
            "SELECT table_name FROM information_schema.tables"
            " WHERE table_schema = current_schema() AND table_name = ANY(:names)"
        ),
        {"names": sorted(TABLES)},
    )
    return set(rows.scalars())


async def _kind_check(session: AsyncSession) -> str:
    return str(
        await session.scalar(
            text(
                "SELECT pg_get_constraintdef(oid) FROM pg_constraint"
                " WHERE conname = 'ck_credential_requests_kind'"
                " AND conrelid = to_regclass('credential_requests')"
            )
        )
    )


@pytest.mark.fresh_schema
async def test_the_tables_and_the_kind_round_trip(db_session: AsyncSession) -> None:
    connection = await db_session.connection()
    await _before_first_use(db_session)
    assert await _tables(db_session) == TABLES
    assert "connection_sign_in" in await _kind_check(db_session)
    await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == set()
    assert "connection_sign_in" not in await _kind_check(db_session)
    await connection.run_sync(_run("upgrade"))
    assert await _tables(db_session) == TABLES
    assert "'connect'" in await _kind_check(db_session)


async def _owner_column(session: AsyncSession) -> tuple[str, str]:
    """Whether `agent_owner.owner_account_id` takes none, and what its account's going does."""
    nullable = await session.scalar(
        text(
            "SELECT is_nullable FROM information_schema.columns WHERE table_name = 'agent_owner'"
            " AND column_name = 'owner_account_id' AND table_schema = current_schema()"
        )
    )
    on_delete = await session.scalar(
        text(
            "SELECT confdeltype::text FROM pg_constraint WHERE conname = 'fk_agent_owner_accounts'"
            " AND conrelid = to_regclass('agent_owner')"
        )
    )
    return str(nullable), str(on_delete)


@pytest.mark.fresh_schema
async def test_an_owner_whose_account_goes_is_kept_without_one_and_dropped_on_downgrade(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await _before_first_use(db_session)
    tenant = await make_tenant(db_session)
    assert await _owner_column(db_session) == ("YES", "n"), "set null"
    await db_session.execute(
        text(
            "INSERT INTO agent_owner (tenant_id, agent_id, owner_account_id, source)"
            " VALUES (:t, gen_random_uuid(), NULL, 'created')"
        ),
        {"t": tenant.id},
    )
    await connection.run_sync(_run("downgrade"))
    assert await _owner_column(db_session) == ("NO", "c"), "cascade, and an owner is required"
    assert await db_session.scalar(text("SELECT count(*) FROM agent_owner")) == 0, (
        "a row with no owner cannot go back and goes"
    )
    await connection.run_sync(_run("upgrade"))
    assert await _owner_column(db_session) == ("YES", "n")


@pytest.mark.fresh_schema
async def test_a_downgrade_waits_until_moved_servers_are_back_on_their_agents(
    db_session: AsyncSession,
) -> None:
    connection = await db_session.connection()
    await _before_first_use(db_session)
    tenant = await make_tenant(db_session)
    await db_session.execute(
        text(
            "INSERT INTO connection_moves (tenant_id, agent_id, name, agent_name, url, entry, safety)"
            " VALUES (:t, 'agent_a', 'tracker', 'Helper', 'https://t.example.com', '{}', '{}'),"
            " (:t, 'agent_a', 'declared', 'Helper', 'https://d.example.com', NULL, '{}')"
        ),
        {"t": tenant.id},
    )
    with pytest.raises(RuntimeError, match="daimon connections move --undo"):
        await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == TABLES, "nothing was dropped"
    await db_session.execute(
        text("UPDATE connection_moves SET undone_at = now() WHERE name = 'tracker'")
    )
    await connection.run_sync(_run("downgrade"))
    assert await _tables(db_session) == set(), "an operator's server was never in a definition"


async def _insert(session: AsyncSession, table: str, *rows: dict[str, object]) -> None:
    for row in rows:
        names = ", ".join(f'"{n}"' for n in row)
        values = ", ".join(
            f"CAST(:{n} AS jsonb)" if n in ("payload", "snapshot") else f":{n}" for n in row
        )
        await session.execute(text(f"INSERT INTO {table} ({names}) VALUES ({values})"), row)


async def _rows(session: AsyncSession, query: str) -> list[tuple[object, ...]]:
    return [tuple(row) for row in await session.execute(text(query))]


@pytest.mark.fresh_schema
async def test_the_first_use_keeps_yeses_shares_and_levels_and_sends_nothing(
    db_session: AsyncSession,
) -> None:
    await _before_first_use(db_session)
    connection = await db_session.connection()
    tenant = await make_tenant(db_session)
    ana, ben = [(await make_account(db_session, tenant=tenant)).id for _ in range(2)]
    t = {"tenant_id": tenant.id}
    added, moved, own, declared = (uuid.uuid4() for _ in range(4))
    base = {**t, "url": "https://x.example.com/mcp", "sign_in": "none"}
    await _insert(
        db_session,
        "connections",
        {**base, "id": added, "key": "added", "name": "Added", "added_by": ana, "skills": "free"},
        {**base, "id": moved, "key": "moved", "name": "Moved", "paused": True},
        {**base, "id": own, "key": "own", "name": "Own"},
        {**base, "id": declared, "key": "ops", "name": "Ops", "sign_in": "signed",
         "signed_server": "ops"},
    )  # fmt: skip
    await db_session.execute(
        text(
            "INSERT INTO connection_moves (tenant_id, agent_id, name, agent_name, url, entry,"
            " safety, connection_id, own_connection_id)"
            " VALUES (:t, 'agent_a', 'moved', 'Helper', 'https://x.example.com', '{}', '{}', :m, :o)"
        ),
        {"t": tenant.id, "m": moved, "o": own},
    )
    yes = {**t, "agent_id": "agent_a", "connection_id": added, "account_id": ana}
    await _insert(
        db_session,
        "connection_consents",
        {**yes, "kind": "private", "platform": "", "place_id": ""},
        {**yes, "kind": "conversation", "platform": "slack", "place_id": "c1"},
        {**yes, "kind": "routine", "platform": "", "place_id": "r1", "account_id": ben},
        {**yes, "kind": "channel", "platform": "slack", "place_id": "c1", "connection_id": moved},
        {**yes, "kind": "channel", "platform": "slack", "place_id": "c1", "connection_id": moved,
         "account_id": None},
    )  # fmt: skip
    stands, waits, unasked = (uuid.uuid4() for _ in range(3))
    await _insert(
        db_session,
        "connection_shares",
        {**t, "id": stands, "connection_id": added, "audience": "everyone", "state": "approved"},
        {**t, "id": waits, "connection_id": own, "audience": "everyone", "state": "pending"},
        {**t, "id": unasked, "connection_id": moved, "audience": "everyone", "state": "pending"},
    )
    ask = {**t, "kind": "share"}
    await _insert(
        db_session,
        "connection_requests",
        {**ask, "connection_id": own, "share_id": waits, "payload": "{}"},
        {**ask, "connection_id": moved, "share_id": unasked, "payload": '{"moved": true}'},
        {**ask, "kind": "tools", "connection_id": added, "payload": "{}"},
        {**ask, "state": "declined", "connection_id": added, "payload": "{}"},
    )
    tool = {**t, "connection_id": added, "kind": "read", "snapshot": "{}"}
    await _insert(
        db_session,
        "connection_tools",
        {**tool, "name": "find", "digest": "a", "level": "full"},
        {**tool, "name": "find", "digest": "b", "level": None},
        {**tool, "name": "drop", "digest": "a", "level": "none"},
        {**tool, "name": "drop", "digest": "b", "level": "full"},
        {**tool, "name": "new", "digest": "a", "level": None},
    )
    await _insert(
        db_session,
        "connection_skills",
        {**t, "connection_id": added, "uri": "skill://a", "name": "A", "digest": "a"},
    )
    run = {**t, "agent_id": "agent_a", "kind": "routine", "connection_id": added}
    await _insert(
        db_session,
        "connection_run_asks",
        {**run, "place_id": "r1", "account_id": ana, "state": "failed"},
        {**run, "place_id": "r2", "account_id": ana, "state": "pending"},
        {**run, "place_id": "r3", "account_id": None, "state": "failed"},
    )
    await _insert(
        db_session,
        "feature_values",
        {**t, "tier": "workspace", "key": "agent_connections", "value": "ask", "surface": "web"},
    )
    await _insert(
        db_session,
        "message_choices",
        {**t, "account_id": ana, "kind": "answers", "off": True},
        {**t, "account_id": ana, "kind": "publish", "off": False},
        {**t, "account_id": ben, "kind": "answers", "off": False},
        {**t, "account_id": ben, "kind": "review", "off": True},
    )

    await connection.run_sync(_run("upgrade", "connections_first_use"))
    choices = 'SELECT account_id, kind, "off" FROM message_choices'
    assert set(await _rows(db_session, choices)) == {
        (ana, "publish", False),
        (ana, "routines", True),
    }, "who turned answers off still gets none"
    approvals = "SELECT connection_id, account_id FROM connection_approvals"
    assert set(await _rows(db_session, approvals)) == {(added, ana), (added, ben), (moved, ana)}
    assert (
        await _rows(db_session, "SELECT connection_id, place_id FROM connection_consents")
        == [(moved, "c1")] * 2
    ), "only the channels of the move stay"
    assert await _rows(
        db_session, "SELECT name, preapproved, paused_by FROM connections ORDER BY name"
    ) == [("Added", False, None), ("Moved", True, None), ("Ops", True, None), ("Own", True, None)]
    assert set(await _rows(db_session, "SELECT id FROM connection_shares")) == {
        (stands,),
        (waits,),
    }, "what a person asked for stands, what the move proposed by itself does not"
    assert await _rows(db_session, "SELECT name, level FROM connection_tools ORDER BY name") == [
        ("drop", "none"),
        ("find", "full"),
        ("new", None),
    ], "the strictest an admin set"
    assert await _rows(
        db_session, "SELECT to_regclass('connection_requests'), to_regclass('connection_skills')"
    ) == [(None, None)]
    assert await _rows(
        db_session, "SELECT place_id FROM connection_run_asks ORDER BY place_id"
    ) == [("r2",), ("r3",)], "an owner's failed ask is dropped, so the first use asks again"
    value = "SELECT value FROM feature_values WHERE key = 'agent_connections'"
    assert await _rows(db_session, value) == [("on",)]

    await _before_first_use(db_session)
    assert await _rows(db_session, value) == [("ask",)], "and an agent's connections ask again"
    assert await _tables(db_session) == TABLES
    assert await _rows(
        db_session, "SELECT state, count(*) FROM connection_shares GROUP BY state"
    ) == [("approved", 2)]
    assert await _rows(
        db_session, "SELECT kind, count(*) FROM connection_consents GROUP BY kind"
    ) == [("channel", 2)]
    for table in ("connection_tools", "connection_requests", "connection_skills"):
        assert await _rows(db_session, f"SELECT * FROM {table}") == [], f"{table} starts anew"
