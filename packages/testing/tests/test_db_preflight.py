"""Fixture admission precedes engine allocation, schema DDL and cleanup."""

from __future__ import annotations

import ast
import importlib.metadata
import importlib.util
import json
import os
import sys
from pathlib import Path

import pytest
from daimon.testing.db import (
    DatabasePreflight,
    isolated_test_schema,
    preflight_test_database,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.pool import NullPool

pytest_plugins = ["pytester"]

_LANE = "postgresql+asyncpg://localhost/daimon_test_nc_N8"
_SHARED = "postgresql+asyncpg://localhost/daimon_test"


@pytest.fixture
def clean_ci(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GITHUB_ACTIONS", raising=False)
    monkeypatch.delenv("CI", raising=False)


@pytest.mark.usefixtures("clean_ci")
@pytest.mark.parametrize("host", ["localhost", "127.0.0.1"])
@pytest.mark.parametrize("lane", ["N8", "n5_worker", "x" * 48])
def test_preflight_admits_lane_without_constructing_engine(
    monkeypatch: pytest.MonkeyPatch, host: str, lane: str
) -> None:
    import daimon.testing.db as db

    def forbidden(*args: object, **kwargs: object) -> None:
        raise RuntimeError("preflight constructed an engine")

    monkeypatch.setattr(db, "create_async_engine", forbidden)
    url = f"postgresql+asyncpg://fixture:private-marker@{host}/daimon_test_nc_{lane}"
    monkeypatch.setenv("DAIMON_DATABASE__TEST_URL", url)
    admitted = preflight_test_database(f"test_w{os.getpid()}_1234abcd")
    if admitted.url != url or "private-marker" in repr(admitted):
        raise RuntimeError("preflight changed configuration or exposed credentials")


@pytest.mark.usefixtures("clean_ci")
@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://fixture:private-marker@localhost/operator_test",
        "postgresql+asyncpg://localhost/test_production",
        "postgresql+asyncpg://localhost/daimon",
        "postgresql+asyncpg://remote.invalid/daimon_test_nc_N8",
        _LANE + "?host=remote.invalid",
        _SHARED + "?application_name=other",
        "postgresql+asyncpg://localhost/daimon_test_nc_",
        "postgresql+asyncpg://localhost/daimon_test_nc_N8-other",
        "postgresql+asyncpg://localhost/daimon_test_nc_" + "x" * 49,
        "sqlite:///daimon_test_nc_N8",
        "mysql://localhost/daimon_test_nc_N8",
        "private-marker-not-a-url",
        "postgresql+asyncpg://fixture:private-marker@localhost:bad-port/daimon_test_nc_N8",
    ],
)
def test_preflight_refuses_foreign_target_without_credentials_in_error(
    monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__TEST_URL", url)
    with pytest.raises(ValueError, match="owned local") as caught:
        preflight_test_database(f"test_w{os.getpid()}_1234abcd")
    if "private-marker" in str(caught.value):
        raise RuntimeError("preflight refusal exposed credentials")


@pytest.mark.parametrize(
    "github,ci,kind,expected",
    [
        ("true", "true", "w", "admit"),
        ("true", "true", "f", "admit"),
        (None, None, "w", "skip"),
        (None, "true", "w", "skip"),
        ("true", None, "w", "skip"),
        ("TRUE", "true", "w", "skip"),
        ("true", "1", "w", "skip"),
        ("true", "true", "foreign", "refuse"),
        ("true", "true", "public", "refuse"),
        ("true", "true", "custom", "refuse"),
    ],
)
def test_ci_preflight_obeys_exact_flags_and_process_schema(
    monkeypatch: pytest.MonkeyPatch,
    github: str | None,
    ci: str | None,
    kind: str,
    expected: str,
) -> None:
    monkeypatch.setenv("DAIMON_DATABASE__TEST_URL", _SHARED)
    for name, value in (("GITHUB_ACTIONS", github), ("CI", ci)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    schema = {
        "w": f"test_w{os.getpid()}_1234abcd",
        "f": f"test_f{os.getpid()}_1234abcd",
        "foreign": f"test_w{os.getpid() + 1}_1234abcd",
        "public": "public",
        "custom": "test_custom",
    }[kind]
    if expected == "skip":
        with pytest.raises(pytest.skip.Exception, match="owned lane"):
            preflight_test_database(schema)
    elif expected == "refuse":
        with pytest.raises(ValueError, match="owned local"):
            preflight_test_database(schema)
    elif preflight_test_database(schema) != DatabasePreflight(_SHARED, schema):
        raise RuntimeError("CI preflight changed the fixture configuration")


def test_missing_dsn_fails_without_allocating_engine(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DAIMON_DATABASE__TEST_URL", raising=False)
    with pytest.raises(RuntimeError, match="must be set"):
        preflight_test_database(f"test_w{os.getpid()}_1234abcd")


def test_plugin_is_installed_without_conftest_imports() -> None:
    points = importlib.metadata.entry_points(group="pytest11")
    if not any(
        point.name == "daimon_db_preflight" and point.value == "daimon.testing.pytest_plugin"
        for point in points
    ):
        raise RuntimeError("shared preflight plugin is not installed")


def test_database_free_tests_load_plugin_without_reading_dsn_or_models(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("DAIMON_DATABASE__TEST_URL", raising=False)
    # Needs a fresh interpreter: it asserts which modules the plugin leaves
    # unimported, and an in-process run shares this process's sys.modules.
    pytester.makepyfile(
        """
import sys
def test_no_database(request):
    if not request.config.pluginmanager.has_plugin("daimon_db_preflight"):
        raise RuntimeError("preflight plugin missing")
    if "daimon.testing.db" in sys.modules:
        raise RuntimeError("plugin loaded database models for a database-free test")
"""
    )
    pytester.runpytest_subprocess("-q", timeout=120).assert_outcomes(passed=1)


async def test_valid_real_fixture_pools_and_schema_remain_unchanged(
    db_preflight: DatabasePreflight,
    db_engine: AsyncEngine,
    db_nullpool_engine: AsyncEngine,
    db_schema: str,
) -> None:
    if (
        db_preflight.schema != db_schema
        or isolated_test_schema(db_engine) != db_schema
        or isolated_test_schema(db_nullpool_engine) != db_schema
        or not isinstance(db_nullpool_engine.pool, NullPool)
    ):
        raise RuntimeError("preflight changed fixture schema or NullPool behavior")
    actual: list[tuple[str, str]] = []
    for engine in (db_engine, db_nullpool_engine):
        async with engine.connect() as connection:
            actual.append(
                (
                    await connection.scalar(text("SELECT current_database()")),
                    await connection.scalar(text("SELECT current_schema()")),
                )
            )
    if actual != [(db_engine.url.database, db_schema), (db_engine.url.database, db_schema)]:
        raise RuntimeError("fixture pools do not reach the admitted physical database/schema")


@pytest.mark.usefixtures("db_preflight")
def test_core_and_testing_conftest_reexports_keep_their_real_schema(
    pytester: pytest.Pytester,
) -> None:
    """Run the evaluator's exact cross-package combination in one worker."""
    root = Path(__file__).resolve().parents[3]
    result = pytester.runpytest_subprocess(
        "-q",
        "-n",
        "0",
        "-c",
        str(root / "pyproject.toml"),
        str(root / "packages/core/tests/test_agent_faces.py"),
        f"{Path(__file__).resolve()}::test_valid_real_fixture_pools_and_schema_remain_unchanged",
        timeout=180,
    )
    result.assert_outcomes(passed=12, deselected=1)


@pytest.mark.usefixtures("db_preflight")
def test_committing_cards_are_isolated_in_producer_order(pytester: pytest.Pytester) -> None:
    root = Path(__file__).resolve().parents[3]
    cards = root / "packages/core/tests/stores/test_host_call_cards.py"
    pytester.makepyfile(
        card_clock="""
from datetime import UTC, datetime

import pytest


class FixedDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        fixed = datetime(2026, 12, 1, tzinfo=UTC)
        return fixed.astimezone(tz) if tz is not None else fixed.replace(tzinfo=None)


@pytest.fixture(autouse=True)
def fixed_card_clock(request, monkeypatch):
    if request.node.path.name == "test_host_call_cards.py":
        monkeypatch.setattr(request.module, "datetime", FixedDatetime)
"""
    )
    result = pytester.runpytest_subprocess(
        "-q",
        "-n",
        "0",
        "-p",
        "no:randomly",
        "-p",
        "card_clock",
        "-c",
        str(root / "pyproject.toml"),
        f"{cards}::test_two_consumers_run_it_once_and_a_mismatch_runs_nothing",
        f"{cards}::test_sweep_fails_an_approved_call_nobody_ran_as_not_run",
        timeout=60,
    )
    result.assert_outcomes(passed=2, deselected=0)


@pytest.mark.usefixtures("db_preflight")
def test_prepared_engine_routes_share_one_boundary(pytester: pytest.Pytester) -> None:
    root = Path(__file__).resolve().parents[3]
    pytester.syspathinsert(root / "tests")
    pytester.makeconftest(
        """
from collections import Counter

import pytest
from daimon.testing import db as shared
from daimon.testing.db import (
    committing_sessionmaker, db_clean, db_committing_engine, db_committing_pool,
    db_engine, db_nullpool_engine, db_schema, db_session, db_session_factory,
)
from packages.core.tests.creation_exit_checks.conftest import bounded_engine
from packages.core.tests.workflows.conftest import apart_sm
from integration.conftest import schema_engine
from integration.test_direct_messages import pooled_dm_sessionmaker
from sqlalchemy import event

ordinary_alias = db_engine

@pytest.fixture(scope="session", autouse=True)
def recorded():
    wipes = []
    builds = []
    disposals = Counter()
    schema_builds = Counter()
    schema_drops = Counter()
    worker_handles = {}
    with pytest.MonkeyPatch.context() as patch:
        wipe_schema = shared.wipe_schema
        build_test_engine = shared.build_test_engine
        create_schema = shared._create_schema_with_tables
        drop_schema = shared._drop_schema

        async def wipe(engine, schema, **options):
            wipes.append(schema)
            await wipe_schema(engine, schema, **options)

        def build(url, schema, **options):
            engine = build_test_engine(url, schema, **options)
            builds.append(engine)

            def disposed(_engine):
                disposals[engine] += 1

            event.listen(engine.sync_engine, "engine_disposed", disposed)
            return engine

        async def create(engine, schema):
            schema_builds[schema] += 1
            await create_schema(engine, schema)

        async def drop(engine, schema):
            schema_drops[schema] += 1
            await drop_schema(engine, schema)

        patch.setattr(shared, "wipe_schema", wipe)
        patch.setattr(shared, "build_test_engine", build)
        patch.setattr(shared, "_create_schema_with_tables", create)
        patch.setattr(shared, "_drop_schema", drop)
        yield wipes, builds, worker_handles

        for schema, handles in worker_handles.items():
            assert schema_builds[schema] == 1, "worker schema is built once"
            assert schema_drops[schema] == 1, "worker schema is dropped once"
            for engine, _ in handles:
                assert builds.count(engine) == 1, "each retained engine is constructed once"
                assert disposals[engine] == 1, "each retained engine is disposed once"
"""
    )
    module = """
import asyncio
import os
from contextlib import asynccontextmanager

import pytest
from daimon.testing.db import build_test_engine
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession
from sqlalchemy.pool import NullPool


@asynccontextmanager
async def session_on(handle):
    if isinstance(handle, AsyncSession):
        yield handle
    elif isinstance(handle, AsyncEngine):
        async with AsyncSession(handle) as session:
            yield session
    else:
        async with handle() as session:
            yield session


async def seed(handle, schema, name):
    async with session_on(handle) as session:
        assert await session.scalar(text("SELECT current_schema()")) == schema, (
            "route reaches its resolved schema"
        )
        await make_tenant(session, workspace_id=name)
        await session.commit()


async def tenant_count(handle, schema):
    async with session_on(handle) as session:
        assert await session.scalar(text("SELECT current_schema()")) == schema, (
            "route reaches its resolved schema"
        )
        return await session.scalar(text("SELECT count(*) FROM tenants"))


@asynccontextmanager
async def verifier(preflight, schema):
    engine = build_test_engine(preflight.url, schema, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            yield conn
    finally:
        await engine.dispose()


async def verify_committed(db_preflight, db_schema, name):
    async with verifier(db_preflight, db_schema) as conn:
        assert await conn.scalar(
            text("SELECT count(*) FROM tenants WHERE external_id = :name"), {"name": name}
        ) == 1, "a separate connection sees the commit"


@pytest.fixture
def wipe_start(recorded):
    return len(recorded[0])


@pytest.fixture
async def mixed_seed(wipe_start, db_engine, db_schema):
    await seed(db_engine, db_schema, "mixed")


@pytest.mark.parametrize("bounded_engine", [1], indirect=True)
async def test_mixed_access_prepares_once(
    wipe_start, mixed_seed, db_clean, db_engine, db_committing_engine,
    db_committing_pool, db_nullpool_engine, bounded_engine, apart_sm,
    committing_sessionmaker, db_session, db_session_factory, db_schema, recorded,
):
    assert recorded[0][wipe_start:] == [db_schema], "mixed access prepares exactly once"
    assert db_committing_engine is db_committing_pool, "both handles use the same pool"
    for handle in (
        db_engine, db_committing_engine, db_nullpool_engine, bounded_engine, apart_sm,
        committing_sessionmaker, db_session, db_session_factory,
    ):
        assert await tenant_count(handle, db_schema) == 1, "later fixtures retain the seed"


@pytest.fixture
async def session_loop():
    return asyncio.get_running_loop()


def test_dynamic_engine_prepares_once(request, session_loop, db_schema, recorded, wipe_start):
    unpooled = request.getfixturevalue("db_nullpool_engine")
    session_loop.run_until_complete(seed(unpooled, db_schema, "dynamic"))
    committing = request.getfixturevalue("db_committing_engine")
    pool = request.getfixturevalue("db_committing_pool")
    ordinary = request.getfixturevalue("db_engine")
    request.getfixturevalue("db_clean")
    assert committing is pool, "dynamic requests share the committing pool"
    assert recorded[0][wipe_start:] == [db_schema], "dynamic requests prepare exactly once"
    for handle in (unpooled, committing, ordinary):
        assert session_loop.run_until_complete(tenant_count(handle, db_schema)) == 1, (
            "later dynamic requests retain the seed"
        )

    from daimon.testing import db as shared
    from sqlalchemy.engine import make_url

    admitted = make_url(request.getfixturevalue("db_preflight").url)
    selected = request.getfixturevalue("db_test_schema")
    assert selected == db_schema
    allocated = []
    create = shared.create_async_engine

    def checked_create(url, **options):
        same_target = make_url(url) == admitted
        assert same_target, "dedicated engine used an address outside its admission"
        engine = create(url, **options)
        allocated.append(engine)
        return engine

    async def verify(factory, tenant_id):
        async with factory() as session:
            actual = (
                await session.execute(text("SELECT current_database(), current_schema()"))
            ).one()
            assert tuple(actual) == (admitted.database, selected)
            assert await session.scalar(
                text("SELECT count(*) FROM tenants WHERE id = :id"), {"id": tenant_id}
            ) == 1, "both dedicated pools see the funded tenant"
            assert await tenant_count(session, selected) == 2, "the original seed survived"

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(shared, "create_async_engine", checked_create)
        patch.setenv(
            "DAIMON_DATABASE__TEST_URL",
            "postgresql+asyncpg://127.0.0.1:1/unadmitted_database",
        )
        engine, routines, tenant_id = request.getfixturevalue("schema_engine")
        messages = request.getfixturevalue("pooled_dm_sessionmaker")
        assert allocated == [engine, messages.kw["bind"]]
        for factory in (routines, messages):
            session_loop.run_until_complete(verify(factory, tenant_id))
    assert recorded[0][wipe_start:] == [db_schema], "dedicated pools must not wipe again"


async def verify_worker_handles(recorded, db_schema, db_engine, db_nullpool_engine, db_committing_pool):
    engines = (db_engine, db_nullpool_engine, db_committing_pool)
    handles = tuple((engine, engine.pool) for engine in engines)
    before = recorded[2].setdefault(db_schema, handles)
    assert handles == before, "the resolved schema keeps its original engines and pools"
    for engine in engines:
        await tenant_count(engine, db_schema)


async def test_engine_alias_reuses_pool(
    ordinary_alias, db_engine, db_nullpool_engine, db_committing_pool, db_schema, recorded,
):
    assert ordinary_alias is db_engine, "engine aliases share a pool"
    await verify_worker_handles(
        recorded, db_schema, db_engine, db_nullpool_engine, db_committing_pool,
    )


class TestOtherWorkerSchema:
    @pytest.fixture(scope="session")
    def db_schema(self):
        return f"test_w{os.getpid()}_a0763ef1"

    async def test_two_worker_schema_definitions_stay_distinct(
        self, db_engine, db_nullpool_engine, db_committing_pool, db_schema, recorded,
    ):
        assert len(recorded[2]) == 1, "the first schema's engines are still registered"
        first_handles = next(iter(recorded[2].values()))
        first_engines = {engine for engine, _ in first_handles}
        assert all(
            engine not in first_engines
            for engine in (db_engine, db_nullpool_engine, db_committing_pool)
        ), "the other schema gets independent physical engines"
        await verify_worker_handles(
            recorded, db_schema, db_engine, db_nullpool_engine, db_committing_pool,
        )


async def test_return_to_first_worker_schema(
    ordinary_alias, db_engine, db_nullpool_engine, db_committing_pool, db_schema, recorded,
):
    assert ordinary_alias is db_engine, "the original schema's aliases still share a pool"
    await verify_worker_handles(
        recorded, db_schema, db_engine, db_nullpool_engine, db_committing_pool,
    )


async def test_worker_sentinel(db_engine, db_schema):
    await seed(db_engine, db_schema, "sentinel")


@pytest.mark.fresh_schema
async def test_ddl_leaves_worker_sentinel_alone(db_engine, db_session, db_preflight, db_schema):
    selected = await db_session.scalar(text("SELECT current_schema()"))
    async with verifier(db_preflight, db_schema) as worker:
        assert await worker.scalar(text("SELECT external_id FROM tenants")) == "sentinel", (
            "marked setup leaves the worker sentinel alone"
        )
    assert await tenant_count(db_engine, selected) == 0, "DDL cannot see the worker sentinel"
    await seed(db_engine, selected, "ddl")
    async with db_engine.begin() as writer:
        await writer.execute(text("ALTER TABLE tenants ADD COLUMN isolation_probe integer"))


async def test_next_ordinary_setup_removes_worker_sentinel(db_engine, db_schema):
    assert await tenant_count(db_engine, db_schema) == 0, "ordinary setup removes the sentinel"


@pytest.mark.fresh_schema
async def test_next_marked_setup_restores_the_original_table(db_engine, db_session):
    selected = await db_session.scalar(text("SELECT current_schema()"))
    assert await tenant_count(db_engine, selected) == 0, "the next DDL test starts empty"
    async with db_engine.connect() as conn:
        assert await conn.scalar(
            text(
                "SELECT count(*) FROM information_schema.columns WHERE table_schema = :schema "
                "AND table_name = 'tenants' AND column_name = 'isolation_probe'"
            ),
            {"schema": selected},
        ) == 0, "the next DDL test has the original table"
"""
    routes = {
        "ordinary": "db_engine",
        "committing": "db_committing_engine",
        "unpooled": "db_nullpool_engine",
        "committing_pool": "db_committing_pool",
        "bounded": "bounded_engine",
        "sibling": "apart_sm",
        "independent_factory": "committing_sessionmaker",
        "session": "db_session",
        "shared_factory": "db_session_factory",
    }
    ordered = []
    for case, fixture in routes.items():
        decorator = suffix = ""
        if case == "bounded":
            decorator = '@pytest.mark.parametrize("bounded_engine", [1], indirect=True)\n'
            suffix = "[1]"
        module += f"""
{decorator}async def test_produce_{case}({fixture}, db_schema, db_preflight):
    await seed({fixture}, db_schema, {case!r})
    await verify_committed(db_preflight, db_schema, {case!r})


{decorator}async def test_consume_{case}({fixture}, db_schema):
    assert await tenant_count({fixture}, db_schema) == 0, "the earlier commit was wiped"
"""
        ordered.extend((f"test_produce_{case}{suffix}", f"test_consume_{case}{suffix}"))
    ordered.extend(
        (
            "test_mixed_access_prepares_once[1]",
            "test_dynamic_engine_prepares_once",
            "test_engine_alias_reuses_pool",
            "TestOtherWorkerSchema::test_two_worker_schema_definitions_stay_distinct",
            "test_return_to_first_worker_schema",
            "test_worker_sentinel",
            "test_ddl_leaves_worker_sentinel_alone",
            "test_next_ordinary_setup_removes_worker_sentinel",
            "test_next_marked_setup_restores_the_original_table",
        )
    )
    path = pytester.makepyfile(test_routes=module)
    result = pytester.runpytest_inprocess(
        "-q",
        "-n",
        "0",
        "-p",
        "no:randomly",
        "--tb=short",
        "-c",
        str(root / "pyproject.toml"),
        *(f"{path}::{node}" for node in ordered),
    )
    result.assert_outcomes(passed=len(ordered), deselected=0)


def test_dedicated_database_fixtures_require_a_prepared_target() -> None:
    root = Path(__file__).resolve().parents[3]
    fixtures = {
        "packages/core/tests/creation_exit_checks/conftest.py": (
            "bounded_engine",
            "db_test_schema",
        ),
        "packages/core/tests/test_place_decision.py": ("locker", "db_test_schema"),
        "packages/adapters/discord/tests/test_signed_worker.py": ("factory", "db_test_schema"),
        "tests/integration/test_direct_messages.py": ("pooled_dm_sessionmaker", "db_test_schema"),
        "tests/integration/conftest.py": ("schema_engine", "db_test_schema"),
        "packages/adapters/teams/tests/conftest.py": ("service_session_factory", "db_test_schema"),
        "packages/adapters/discord/tests/test_dm_routine_real_path.py": (
            "harness",
            "db_test_schema",
        ),
        "packages/adapters/mcp/tests/hub/test_personal_oauth.py": (
            "oauth_storage",
            "db_test_schema",
        ),
        "packages/core/tests/test_form_consume_pin.py": ("race_engine", "sibling_nullpool_engine"),
        "packages/core/tests/test_thread_handoff.py": ("race_engine", "sibling_nullpool_engine"),
        "packages/adapters/slack/tests/test_support_escalation_races.py": (
            "race_engine",
            "sibling_nullpool_engine",
        ),
        "packages/core/tests/test_usage_live_sweep_race.py": (
            "usage_race_engine",
            "sibling_nullpool_engine",
        ),
        "packages/core/tests/conftest.py": ("origin_clock", "db_test_schema"),
        "packages/adapters/discord/tests/test_gateway_lease.py": ("lock_key", "db_test_schema"),
        "packages/adapters/discord/tests/test_worker_owner.py": ("owner_key", "db_test_schema"),
        "packages/core/tests/workflows/conftest.py": ("apart_sm", "sibling_nullpool_engine"),
        "packages/adapters/mcp/tests/test_tool_search_queries.py": ("search_apps", "db_engine"),
    }
    missing = []
    for file, (name, required) in fixtures.items():
        tree = ast.parse((root / file).read_text())
        fixture = next(
            node
            for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name
        )
        dependencies = {arg.arg for arg in fixture.args.args}
        calls = [
            node
            for node in ast.walk(fixture)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        ]
        if required == "sibling_nullpool_engine":
            siblings = [call for call in calls if call.func.id == required]
            prepared = (
                "db_engine" in dependencies
                and bool(siblings)
                and all(
                    len(call.args) == 1 and ast.unparse(call.args[0]) == "db_engine"
                    for call in siblings
                )
            )
        elif name == "search_apps":
            factories = [call for call in calls if call.func.id == "async_sessionmaker"]
            prepared = (
                {"db_engine", "db_schema", "db_test_schema", "_search_apps_cache"} <= dependencies
                and bool(factories)
                and all(
                    call.args and ast.unparse(call.args[0]) == "db_engine" for call in factories
                )
            )
        elif name == "oauth_storage":
            storage = [call for call in calls if call.func.id == "build_hub_kv_base"]
            urls = [
                keyword.value
                for call in storage
                for keyword in call.keywords
                if keyword.arg == "database_url"
            ]
            prepared = (
                required in dependencies
                and bool(storage)
                and len(urls) == len(storage)
                and all(
                    isinstance(url, ast.JoinedStr)
                    and len(url.values) >= 2
                    and isinstance(url.values[-2], ast.Constant)
                    and str(url.values[-2].value).endswith("search_path%3D")
                    and isinstance(url.values[-1], ast.FormattedValue)
                    and ast.unparse(url.values[-1].value) == required
                    for url in urls
                )
            )
        elif name == "origin_clock":
            qualified = {
                target.id
                for node in ast.walk(fixture)
                if isinstance(node, ast.Assign) and isinstance(node.value, ast.JoinedStr)
                for target in node.targets
                if isinstance(target, ast.Name)
                and len(node.value.values) >= 2
                and isinstance(node.value.values[1], ast.FormattedValue)
                and ast.unparse(node.value.values[1].value) == required
            }
            prepared = required in dependencies and {"table_sql", "clock_sql"} <= qualified
        else:
            builder = "wipe_schema" if name in {"lock_key", "owner_key"} else "build_test_engine"
            builders = [call for call in calls if call.func.id == builder]
            prepared = (
                required in dependencies
                and bool(builders)
                and all(
                    len(call.args) >= 2 and ast.unparse(call.args[1]) == required
                    for call in builders
                )
            )
            if name in {"schema_engine", "pooled_dm_sessionmaker"}:
                prepared = (
                    prepared
                    and "db_preflight" in dependencies
                    and all(ast.unparse(call.args[0]) == "db_preflight.url" for call in builders)
                )
        if not prepared:
            missing.append(f"{file}::{name} must use {required} in its database construction")
    assert not missing, "\n".join(missing)


@pytest.mark.usefixtures("db_preflight")
def test_engine_fixture_aliases_share_worker_schema_lifetime(pytester: pytest.Pytester) -> None:
    """A local base-engine alias and the next module's engine share one owner."""
    pytester.makeconftest(
        """
import pytest
import daimon.testing.db as shared
from daimon.testing.db import db_engine, db_schema

@pytest.fixture(scope="session", autouse=True)
def schema_lifetime():
    counts = {"create": 0, "drop": 0}
    create = shared._create_schema_with_tables
    drop = shared._drop_schema
    patch = pytest.MonkeyPatch()
    async def tracked_create(*args):
        counts["create"] += 1
        await create(*args)
    async def tracked_drop(*args):
        counts["drop"] += 1
        await drop(*args)
    patch.setattr(shared, "_create_schema_with_tables", tracked_create)
    patch.setattr(shared, "_drop_schema", tracked_drop)
    yield
    patch.undo()
    assert counts == {"create": 1, "drop": 1}
"""
    )
    first = pytester.path / "test_alias.py"
    first.write_text(
        """
import daimon.testing.db as shared
from sqlalchemy import text
base_db_engine = shared.db_engine

async def test_alias(base_db_engine, db_engine, db_schema):
    assert base_db_engine is db_engine
    async with base_db_engine.begin() as connection:
        await connection.execute(text(f'CREATE TABLE "{db_schema}".fixture_lifetime (n int)'))
        await connection.execute(text(f'INSERT INTO "{db_schema}".fixture_lifetime VALUES (7)'))
"""
    )
    second = pytester.path / "test_next_module.py"
    second.write_text(
        """
from sqlalchemy import text
async def test_next_module(db_engine, db_schema):
    async with db_engine.connect() as connection:
        assert await connection.scalar(text(f'SELECT n FROM "{db_schema}".fixture_lifetime')) == 7
"""
    )
    root = Path(__file__).resolve().parents[3]
    result = pytester.runpytest_inprocess(
        "-q",
        "-n",
        "0",
        "-p",
        "no:randomly",
        "-c",
        str(root / "pyproject.toml"),
        str(first),
        str(second),
    )
    result.assert_outcomes(passed=2)


@pytest.mark.parametrize("ci", [False, True])
def test_distinct_schema_definitions_each_admit_before_session_consumers(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch, ci: bool
) -> None:
    """Conftest and class overrides cannot reuse another schema's admission."""
    monkeypatch.setenv("DAIMON_DATABASE__TEST_URL", _SHARED if ci else _LANE)
    for name in ("CI", "GITHUB_ACTIONS"):
        if ci:
            monkeypatch.setenv(name, "true")
        else:
            monkeypatch.delenv(name, raising=False)
    pytester.makeconftest(
        """
import os
import pytest
@pytest.fixture(scope="session")
def db_schema():
    return f"test_w{os.getpid()}_1234abcd"
@pytest.fixture(scope="session")
def admitted_consumer(db_preflight, db_schema):
    if db_preflight.schema != db_schema:
        raise RuntimeError("session consumer received another schema's admission")
    return db_preflight
"""
    )
    first = pytester.path / "first"
    second = pytester.path / "second"
    first.mkdir()
    second.mkdir()
    (first / "test_schema.py").write_text(
        """
def test_first(admitted_consumer, db_schema):
    if admitted_consumer.schema != db_schema:
        raise RuntimeError("first admission changed")
"""
    )
    (second / "conftest.py").write_text(
        """
import os
import pytest
@pytest.fixture(scope="session")
def db_schema():
    return f"test_w{os.getpid()}_5678abcd"
"""
    )
    (second / "test_other_schema.py").write_text(
        """
import os
import pytest
def test_second(admitted_consumer, db_preflight, db_schema):
    if admitted_consumer.schema != db_schema or db_preflight.schema != db_schema:
        raise RuntimeError("second admission changed")
class TestClassOverride:
    @pytest.fixture(scope="session")
    def db_schema(self):
        return f"test_w{os.getpid()}_90abcdef"
    def test_class(self, admitted_consumer, db_preflight, db_schema):
        if admitted_consumer.schema != db_schema or db_preflight.schema != db_schema:
            raise RuntimeError("class admission changed")
"""
    )
    pytester.runpytest_inprocess("-q").assert_outcomes(passed=3)


def _import_probe_module(path: Path) -> None:
    # pydantic imports this lazily, and a sys.modules restore would unload it.
    importlib.import_module("pydantic.root_model")
    spec = importlib.util.spec_from_file_location("new15_owned_preload", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)


@pytest.mark.parametrize(
    "case,expected_builds,expected_connections,expected_skips",
    [
        ("foreign", 0, 0, 0),
        ("remote", 0, 0, 0),
        ("local_shared", 0, 0, 8),
        ("ci_foreign_schema", 0, 0, 0),
        ("lane", 1, 1, 0),
        ("ci", 1, 1, 0),
        ("ci_unregistered", 1, 0, 0),
        ("injected_remote", 1, 0, 0),
    ],
)
def test_real_fixture_graph_stops_before_connection_or_ddl(
    pytester: pytest.Pytester,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    expected_builds: int,
    expected_connections: int,
    expected_skips: int,
) -> None:
    monkeypatch.setenv("PREFLIGHT_PROBE_CASE", case)
    probe_file = Path(__file__).with_name("test_channel_accounting.py")
    monkeypatch.setenv("PREFLIGHT_NEW15_TEST_FILE", str(probe_file))
    # The inner session runs in this process and pytester restores sys.modules
    # after each run. Import the probe's heavy provider stack first, so it is
    # part of the snapshot and survives instead of being half-unloaded (which
    # breaks pydantic generics on the next case).
    _import_probe_module(probe_file)
    # No db_preflight import: existing consumers discover it automatically.
    pytester.makeconftest(
        r"""
import json
import importlib.util
import os
import sys
from pathlib import Path
import pytest
import daimon.testing.db as shared
from daimon.testing.db import (
    db_schema, db_engine, db_nullpool_engine, db_clean, db_session, db_session_factory,
)
from sqlalchemy import event
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import create_async_engine

spec = importlib.util.spec_from_file_location("new15_owned_probe", os.environ["PREFLIGHT_NEW15_TEST_FILE"])
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
context = module.context

@pytest.fixture(scope="session", autouse=True)
def connection_and_factory_trap():
    patch = pytest.MonkeyPatch()
    case = os.environ["PREFLIGHT_PROBE_CASE"]
    url = "postgresql+asyncpg://localhost/daimon_test_nc_N8"
    if case in ("ci", "ci_foreign_schema", "ci_unregistered", "local_shared"):
        url = "postgresql+asyncpg://localhost/daimon_test"
    elif case == "foreign":
        url = "postgresql+asyncpg://localhost/operator_test"
    elif case == "remote":
        url = "postgresql+asyncpg://remote.invalid/daimon_test_nc_N8"
    patch.setenv("DAIMON_DATABASE__TEST_URL", url)
    for name in ("CI", "GITHUB_ACTIONS"):
        if case.startswith("ci"):
            patch.setenv(name, "true")
        else:
            patch.delenv(name, raising=False)
    if case == "ci_foreign_schema":
        patch.setattr(shared, "_new_schema_name", lambda _: f"test_w{os.getpid()+1}_1234abcd")
    counts = {"builds": 0, "connections": 0, "ddl": 0, "body": 0}
    original_builder = shared.build_test_engine
    def allocate(*args, **kwargs):
        counts["builds"] += 1
        if case == "ci_unregistered":
            return create_async_engine(url)
        if case == "injected_remote":
            return original_builder("postgresql+asyncpg://remote.invalid/daimon_test_nc_N8", args[1])
        return original_builder(*args, **kwargs)
    def connection_trap(*args, **kwargs):
        counts["connections"] += 1
        raise RuntimeError("ACCEPTED_CONFIGURATION_CONNECTION_TRAP")
    async def ddl_trap(*args, **kwargs):
        counts["ddl"] += 1
        raise RuntimeError("UNEXPECTED_SCHEMA_DDL")
    patch.setattr(shared, "build_test_engine", allocate)
    patch.setattr(shared, "_create_schema_with_tables", ddl_trap)
    event.listen(Engine, "do_connect", connection_trap)
    yield counts
    event.remove(Engine, "do_connect", connection_trap)
    patch.undo()
    Path("trap.json").write_text(json.dumps(counts))
"""
    )
    pytester.makeini(
        """[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = session
asyncio_default_test_loop_scope = session
"""
    )
    pytester.makepyfile(
        """
import pytest
@pytest.mark.parametrize("fixture", ["db_engine", "db_nullpool_engine", "db_clean", "db_session", "db_session_factory"])
def test_old_conftest_consumers(request, fixture, connection_and_factory_trap):
    request.getfixturevalue(fixture)
    connection_and_factory_trap["body"] += 1
    raise RuntimeError("test body must never run past trap")

async def test_original_new15_consumer(context, connection_and_factory_trap):
    connection_and_factory_trap["body"] += 1
    raise RuntimeError("NEW15 context must never run past trap")
"""
    )
    # The inner session runs in this process, but its conftest traps every
    # engine connection and all schema DDL, so no real DB access can escape.
    result = pytester.runpytest_inprocess("-q", "--tb=short")
    if expected_skips:
        result.assert_outcomes(skipped=expected_skips)
    else:
        result.assert_outcomes(failed=5, errors=3)
        diagnostic = (
            "ACCEPTED_CONFIGURATION_CONNECTION_TRAP" if expected_connections else "owned local"
        )
        result.stdout.fnmatch_lines([f"*{diagnostic}*"])
    actual = json.loads((pytester.path / "trap.json").read_text())
    if actual != {
        "builds": expected_builds,
        "connections": expected_connections,
        "ddl": 0,
        "body": 0,
    }:
        raise RuntimeError(f"fixture preflight/connection ordering changed: {actual}")
