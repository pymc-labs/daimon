"""The headless bindings drive real product paths and report what happened.

QA-I7-MCP-OAUTH-DISCOVERY and QA-NEW24-EXPIRED-LINK-HTML-PAGE: the frozen
`http_check`s against the real MCP, notebook and report apps on loopback.

The bindings report; they do not judge. Where these tests pin a verdict, it
is today's evidence for the cell, and a fix to the product flips it here.
"""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from daimon.testing.db import DatabasePreflight
from daimon.testing.headless_bindings import (
    DbCheckInvalid,
    bind_placeholders,
    db_check,
    expand_url,
    http_check,
    http_check_holds,
    serve_catalog_hosts,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# Verbatim from the frozen catalog scenarios.
I7 = (
    {
        "kind": "http_check",
        "url": "{env.mcp_public_url}/.well-known/oauth-protected-resource/mcp",
        "expect_status": 200,
    },
    {
        "kind": "http_check",
        "url": "{env.mcp_public_url}/.well-known/oauth-protected-resource/mcp/",
        "expect_status": 200,
    },
)
NEW24 = (
    {
        "kind": "http_check",
        "url": "{env.notebook_host}/qa-missing-{nonce}/",
        "expect_content_type": "text/html",
        "body_absent": '\\{\\"detail\\"',
    },
    {
        "kind": "http_check",
        "url": "{env.report_host}/r/qa-missing-{nonce}",
        "expect_content_type": "text/html",
        "body_absent": '\\{\\"detail\\"',
    },
)
NEW27_SQL = "select used_at is null from credential_requests where id = '{headless.request_id}'"


@pytest.fixture
def db_session_factory(
    db_preflight: DatabasePreflight,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> async_sessionmaker[AsyncSession]:
    """The suite's factory, after the shared preflight has admitted this database.

    `db_preflight` resolves first: it skips the contributor's plain local
    `daimon_test` and refuses every other unowned target before any engine.
    """
    del db_preflight
    return db_session_factory


def test_placeholders_bind_only_known_uuid_values() -> None:
    values = {"headless.request_id": "6f0d3c1e-8a52-4f3b-9d43-2a3c1d9e7b10"}
    assert bind_placeholders(NEW27_SQL, values).endswith("'6f0d3c1e-8a52-4f3b-9d43-2a3c1d9e7b10'")
    with pytest.raises(ValueError, match="unbound placeholder"):
        bind_placeholders(NEW27_SQL, {})
    with pytest.raises(ValueError):
        bind_placeholders(NEW27_SQL, {"headless.request_id": "x' or '1'='1"})


async def test_db_check_runs_exactly_one_read_only_select(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    assert await db_check(db_session_factory, "select 1", {}) == 1
    with pytest.raises(ValueError, match="one SELECT"):
        await db_check(db_session_factory, "select 1; select 2", {})
    with pytest.raises(ValueError, match="one SELECT"):
        await db_check(db_session_factory, "delete from credential_requests", {})
    with pytest.raises(ValueError, match="one value"):
        await db_check(db_session_factory, "select 1, 2", {})
    # `credential_requests` has no `id` column: a catalog defect, never a FAIL.
    with pytest.raises(DbCheckInvalid, match="SQLSTATE 42703"):
        await db_check(
            db_session_factory,
            NEW27_SQL,
            {"headless.request_id": "6f0d3c1e-8a52-4f3b-9d43-2a3c1d9e7b10"},
        )


async def test_i7_and_new24_against_the_real_apps(
    tmp_path: Path,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.adapters.mcp import server

    built: list[object] = []
    real_create = server.create_mcp_app

    def no_engine(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("the MCP app built its own engine from a bare DSN")

    def recording_create(**kwargs: object) -> object:
        built.append(kwargs.get("sessionmaker"))
        return real_create(**kwargs)  # pyright: ignore[reportArgumentType]

    # The app must run on the validated factory itself (schema, routing and
    # provenance kept), never rebuild an engine from settings.
    monkeypatch.setattr(server, "build_engine", no_engine)
    monkeypatch.setattr(server, "create_mcp_app", recording_create)
    async with serve_catalog_hosts(db_session_factory, tmp_path) as origins:
        values = {**origins, "nonce": "n2-headless"}
        i7 = [await http_check(str(a["url"]), values) for a in I7]
        new24 = [await http_check(str(a["url"]), values) for a in NEW24]

    assert built == [db_session_factory]
    # I7: the base MCP app serves no protected-resource metadata at either path
    # (OAuth metadata is served only under hub mounts), so the cell FAILs.
    assert [(r.status, http_check_holds(a, r)) for a, r in zip(I7, i7, strict=True)] == [
        (404, False),
        (404, False),
    ]
    # NEW24: a missing notebook and an invalid report link answer JSON, not an
    # HTML page (friction NEW-24), so the cell FAILs.
    assert [r.content_type for r in new24] == ["application/json", "application/json"]
    assert all('{"detail"' in r.body for r in new24)
    assert [http_check_holds(a, r) for a, r in zip(NEW24, new24, strict=True)] == [False, False]


def test_http_check_semantics_and_url_safety() -> None:
    from daimon.testing.headless_bindings import HttpReceipt

    page = HttpReceipt(url="u", status=200, content_type="text/html; charset=utf-8", body="<p>")
    assert http_check_holds(NEW24[0], page)
    assert http_check_holds(I7[0], page)
    json_page = HttpReceipt(url="u", status=200, content_type="text/html", body='{"detail": 1}')
    assert not http_check_holds(NEW24[0], json_page)
    assert not http_check_holds(I7[0], HttpReceipt(url="u", status=404, content_type=None, body=""))
    origin = {"env.notebook_host": "http://127.0.0.1:9", "nonce": "abc"}
    assert expand_url(str(NEW24[0]["url"]), origin) == "http://127.0.0.1:9/qa-missing-abc/"
    with pytest.raises(ValueError, match="loopback only"):
        expand_url(str(NEW24[0]["url"]), {**origin, "env.notebook_host": "https://example.com"})
    with pytest.raises(ValueError, match="unsafe value"):
        expand_url(str(NEW24[0]["url"]), {**origin, "nonce": "../admin"})
    with pytest.raises(ValueError, match="unbound placeholder"):
        expand_url(str(NEW24[0]["url"]), {"env.notebook_host": "http://127.0.0.1:9"})


# Safety boundaries: refusals happen before any connection or client exists.


class _NeverOpened(async_sessionmaker[AsyncSession]):
    """A factory that fails the test if a binding ever opens a session from it."""

    def __call__(self, **local_kw: object) -> AsyncSession:  # type: ignore[override]
        raise AssertionError("a refused binding opened a session")


def _factory_for(url: str, connects: list[object]) -> async_sessionmaker[AsyncSession]:
    from sqlalchemy import event
    from sqlalchemy.ext.asyncio import create_async_engine

    engine = create_async_engine(url)
    event.listen(engine.sync_engine, "connect", lambda *_: connects.append(url))
    return _NeverOpened(bind=engine)


@pytest.mark.parametrize(
    "url",
    [
        # Never connected to: the factories below are refused before any session.
        "postgresql+asyncpg://daimon:daimon@localhost:5432/daimon",
        # The shared CI name outside a registered CI schema.
        "postgresql+asyncpg://daimon:daimon@localhost:5432/daimon_test",
        "postgresql+asyncpg://daimon:daimon@db.example.com:5432/daimon_test_nc_n2",
        "postgresql+asyncpg://daimon:daimon@localhost:5432/qa?host=db.example.com",
    ],
)
async def test_a_binding_refuses_a_database_it_does_not_own_before_connecting(url: str) -> None:
    from daimon.testing.headless_bindings import BindingRefused

    connects: list[object] = []
    factory = _factory_for(url, connects)
    with pytest.raises(BindingRefused):
        await db_check(factory, "select 1", {})
    with pytest.raises(BindingRefused):
        async with serve_catalog_hosts(factory, Path("/nonexistent")):
            pass
    assert connects == []


async def test_a_binding_refuses_a_factory_without_one_explicit_bind() -> None:
    from daimon.testing.headless_bindings import BindingRefused

    with pytest.raises(BindingRefused):
        await db_check(_NeverOpened(), "select 1", {})
    with pytest.raises(BindingRefused):
        await db_check(_NeverOpened(binds={object: object()}), "select 1", {})


async def test_a_remote_per_model_bind_is_refused_before_connecting(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The main bind is owned; one routed bind points elsewhere. Nothing connects."""
    from daimon.testing.headless_bindings import BindingRefused, credential_request_route

    connects: list[object] = []
    remote = _factory_for(
        "postgresql+asyncpg://daimon:daimon@db.example.com:5432/daimon_test_nc_n2", connects
    ).kw["bind"]
    factory = _NeverOpened(
        bind=db_session_factory.kw["bind"], binds=credential_request_route(remote)
    )
    with pytest.raises(BindingRefused):
        await db_check(factory, "select 1", {})
    with pytest.raises(BindingRefused):
        async with serve_catalog_hosts(factory, Path("/nonexistent")):
            pass
    assert connects == []


@pytest.mark.parametrize(
    "template",
    [
        "https://external.invalid/secret",
        "https://external.invalid/?next={env.notebook_host}",
        "http://user:pw@127.0.0.1:9/x",
        "http://127.0.0.1:10/qa-missing-{nonce}/",
        "http://localhost:9/x",
    ],
)
async def test_http_check_refuses_any_final_url_off_the_served_origins(
    template: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from daimon.testing.headless_bindings import BindingRefused

    def no_client(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("a client was built for a refused URL")

    monkeypatch.setattr(httpx, "AsyncClient", no_client)
    with pytest.raises(BindingRefused):
        await http_check(template, {"env.notebook_host": "http://127.0.0.1:9", "nonce": "abc"})
