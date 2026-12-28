"""Daimon-owned connector tokens: one refresh per grant, bounded scope, pinned HTTP."""

from __future__ import annotations

import ast
import asyncio
import socket
import uuid
from collections.abc import Awaitable, Callable, Coroutine
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
import structlog.testing
from cryptography.fernet import MultiFernet
from daimon.core.config import McpOAuthClientSettings
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_oauth import connector_tokens as refresh_service
from daimon.core.mcp_oauth.connector_tokens import (
    ConnectorScopeWidenedError,
    connector_access_token,
    connector_token_for_turn,
    refresh_connector_token,
    refresh_due_grants,
)
from daimon.core.mcp_oauth.discovery import discover_authorization_server
from daimon.core.mcp_oauth.flow import (
    McpOAuthFlowError,
    McpOAuthTokenRefusedError,
    exchange_authorization_code,
    refresh_access_token,
)
from daimon.core.mcp_oauth.models import ClientRegistration
from daimon.core.mcp_personal_servers import hidden_mcp_server_names
from daimon.core.mcp_tool_call import (
    AddressRefusedError,
    pinned_http_client,
    resolve_public_address,
)
from daimon.core.stores import connector_tokens as store
from daimon.core.stores.domain import ConnectorTokenRow, McpOAuthGrantRow
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.server_keys import save_agent_mcp_credential
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_URL = "https://mcp.example.com/mcp"
_TOKEN_URL = "https://auth.example.com/token"
_PUBLIC_IP = "93.184.216.34"
_AGENT = uuid.UUID("00000000-0000-0000-0000-0000000000b7")
_CLIENT = ClientRegistration(client_id="cid", client_secret=None, token_endpoint_auth_method="none")

Handler = Callable[[httpx.Request], Coroutine[Any, Any, httpx.Response]]


async def _seed(
    session: AsyncSession,
    fernet: MultiFernet,
    *,
    account_id: uuid.UUID | None,
    tenant_id: uuid.UUID,
    expires_in: timedelta = timedelta(seconds=10),
) -> ConnectorTokenRow:
    now = datetime.now(UTC)
    row = await store.upsert_connector_token(
        session,
        tenant_id=tenant_id,
        account_id=account_id,
        agent_id=_AGENT,
        server_url=_URL,
        access_token_encrypted=encrypt_token(fernet, "old-at"),
        refresh_token_encrypted=encrypt_token(fernet, "rt-1"),
        token_endpoint=_TOKEN_URL,
        client_id="cid",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope="read",
        resource=_URL,
        expires_at=now + expires_in,
        refresh_owner="daimon",
        now=now,
    )
    await session.commit()
    return row


def _pinned(handler: Handler, resolved: list[str] | None = None) -> Callable[[], httpx.AsyncClient]:
    async def resolve(host: str, _port: int) -> str:
        if resolved is not None:
            resolved.append(host)
        return _PUBLIC_IP

    return lambda: pinned_http_client(resolve=resolve, transport=httpx.MockTransport(handler))


async def test_concurrent_refreshes_make_one_token_call_and_rotate(
    db_session: AsyncSession, db_committing_engine: AsyncEngine
) -> None:
    # Real connections: the shared-connection factory would interleave the
    # callers' transactions on one connection.
    factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(db_session, fernet, account_id=None, tenant_id=tenant.id)
    forms: list[dict[str, list[str]]] = []
    waiting = 0
    all_waiting = asyncio.Event()
    stored = asyncio.Event()

    async def handler(req: httpx.Request) -> httpx.Response:
        forms.append(parse_qs(req.content.decode()))
        await all_waiting.wait()
        return httpx.Response(
            200, json={"access_token": "new-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    async def sleep(_seconds: float) -> None:
        nonlocal waiting
        waiting += 1
        if waiting == 3:
            all_waiting.set()
        await stored.wait()

    async def refresh() -> ConnectorTokenRow:
        result = await refresh_connector_token(
            factory,
            tenant_id=tenant.id,
            token_id=row.id,
            fernet=fernet,
            http_factory=_pinned(handler),
            sleep=sleep,
        )
        stored.set()
        return result

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        refreshes = [tasks.create_task(refresh()) for _ in range(4)]
    results = [task.result() for task in refreshes]
    assert len(forms) == 1, "concurrent refreshes must spend the refresh token once"
    assert forms[0]["refresh_token"] == ["rt-1"] and forms[0]["scope"] == ["read"], (
        "the refresh asks for the stored scope with the stored refresh token"
    )
    assert forms[0]["resource"] == [_URL], "the refresh is bound to the server's resource"
    tokens = {decrypt_token(fernet, r.access_token_encrypted) for r in results}
    assert tokens == {"new-at"}, "every caller gets the winner's token"
    rotated = results[0].refresh_token_encrypted
    assert rotated is not None and decrypt_token(fernet, rotated) == "rt-2", "rotation is stored"
    assert results[0].refresh_started_at is None, "the claim is released after the write"


@pytest.mark.parametrize("failed_response", ["refused", "already_expired"])
async def test_waiter_uses_the_same_refresh_result_as_the_holder(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, failed_response: str
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(
        db_session, fernet, account_id=None, tenant_id=tenant.id, expires_in=timedelta(seconds=-5)
    )
    now = row.updated_at + timedelta(seconds=1)
    requesting = asyncio.Event()
    waiter_polled = asyncio.Event()
    holder_done = asyncio.Event()

    def clock() -> datetime:
        return now + timedelta(seconds=int(waiter_polled.is_set()))

    async def handler(_req: httpx.Request) -> httpx.Response:
        requesting.set()
        await waiter_polled.wait()
        if failed_response == "refused":
            return httpx.Response(400, json={"error": "temporarily_unavailable"})
        return httpx.Response(
            200, json={"access_token": "already-expired", "refresh_token": "rt-2", "expires_in": 0}
        )

    async def sleep(_seconds: float) -> None:
        waiter_polled.set()
        await holder_done.wait()

    async def unexpected_request(_req: httpx.Request) -> httpx.Response:
        pytest.fail("the waiter made its own token request")

    async def hold_claim() -> ConnectorTokenRow | None:
        try:
            return await refresh_connector_token(
                sessions,
                tenant_id=tenant.id,
                token_id=row.id,
                fernet=fernet,
                clock=clock,
                http_factory=_pinned(handler),
            )
        except McpOAuthTokenRefusedError:
            assert failed_response == "refused"
            return None
        finally:
            holder_done.set()

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        holder = tasks.create_task(hold_claim())
        await requesting.wait()

        async def wait_for_result() -> ConnectorTokenRow:
            return await refresh_connector_token(
                sessions,
                tenant_id=tenant.id,
                token_id=row.id,
                fernet=fernet,
                clock=clock,
                http_factory=_pinned(unexpected_request),
                sleep=sleep,
            )

        if failed_response == "refused":
            with pytest.raises(McpOAuthFlowError, match="another refresh.*failed"):
                await wait_for_result()
        else:
            assert await wait_for_result() == await holder


@pytest.mark.parametrize("point", ["http_close", "persist", "cancel_deadline"])
async def test_cancelled_refresh_commits_the_rotated_token_before_exiting(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    point: str,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(db_session, fernet, account_id=None, tenant_id=tenant.id)
    updated = asyncio.Event()
    allow_commit = asyncio.Event()
    deadline = point == "cancel_deadline"
    exchange: asyncio.Task[Any] | None = None

    async def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, json={"access_token": "new-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    update = store.update_refreshed_token

    async def update_then_pause(session: AsyncSession, **kwargs: Any) -> ConnectorTokenRow | None:
        nonlocal exchange
        exchange = asyncio.current_task()
        result = await update(session, **kwargs)
        updated.set()
        await allow_commit.wait()
        return result

    class PausedClose(httpx.AsyncClient):
        async def __aexit__(self, *exc: object) -> None:
            try:
                updated.set()
                await allow_commit.wait()
            finally:
                await self.aclose()

    def http():
        return PausedClose(transport=httpx.MockTransport(handler))

    if point != "http_close":
        monkeypatch.setattr(store, "update_refreshed_token", update_then_pause)
    if deadline:
        monkeypatch.setattr(refresh_service, "_CANCEL_REFRESH_WAIT_S", 0.0, raising=False)

    async def read() -> ConnectorTokenRow:
        async with sessions() as session:
            token = await store.get_connector_token_by_id(
                session, tenant_id=tenant.id, token_id=row.id
            )
            assert token is not None
            return token

    async def refresh() -> ConnectorTokenRow:
        return await refresh_connector_token(
            sessions,
            tenant_id=tenant.id,
            token_id=row.id,
            fernet=fernet,
            http_factory=http if point == "http_close" else _pinned(handler),
        )

    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        holder = tasks.create_task(refresh())
        await updated.wait()
        holder.cancel()
        await asyncio.sleep(0)
        holder.cancel()
        await asyncio.sleep(0)
        try:
            before_commit = await read()
            assert before_commit.access_token_encrypted == row.access_token_encrypted
            if deadline:
                assert holder.done(), "the caller must stop waiting at its cancellation deadline"
                assert exchange in refresh_service._PENDING_EXCHANGES  # pyright: ignore[reportPrivateUsage]
            else:
                assert not holder.done(), "cancellation must wait for the commit"
        finally:
            allow_commit.set()
        with pytest.raises(asyncio.CancelledError):
            await holder

        if deadline:
            assert exchange is not None
            await asyncio.wait({exchange})

    written = await read()
    assert decrypt_token(fernet, written.access_token_encrypted) == "new-at"
    assert written.refresh_token_encrypted is not None
    assert decrypt_token(fernet, written.refresh_token_encrypted) == "rt-2"
    assert written.refresh_started_at is None


async def test_three_callers_reuse_the_refresh_after_reading_the_old_grant(
    db_session: AsyncSession, db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(
        db_session, fernet, account_id=None, tenant_id=tenant.id, expires_in=timedelta(seconds=-5)
    )
    all_read = asyncio.Event()
    refreshed = asyncio.Event()
    readers = 0
    calls = 0

    async def old_grant(*_args: object, **_kwargs: object) -> ConnectorTokenRow:
        nonlocal readers
        readers += 1
        if readers == 1:
            await all_read.wait()
        else:
            if readers == 3:
                all_read.set()
            await refreshed.wait()
        return row

    async def handler(_req: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls > 1:
            return httpx.Response(400, json={"error": "temporarily_unavailable"})
        return httpx.Response(200, json={"access_token": "new-at", "expires_in": 3600})

    async def read() -> str | None:
        token = await connector_access_token(
            sessions,
            tenant_id=tenant.id,
            agent_id=_AGENT,
            server_url=_URL,
            requester_account_id=None,
            hide_personal=False,
            fernet=fernet,
            http_factory=_pinned(handler),
        )
        refreshed.set()
        return token

    monkeypatch.setattr(refresh_service, "connector_token_for_turn", old_grant)
    async with asyncio.timeout(4), asyncio.TaskGroup() as tasks:
        results = [tasks.create_task(read()) for _ in range(3)]
    assert [task.result() for task in results] == ["new-at"] * 3
    assert calls == 1


@pytest.mark.parametrize("release_fails", [False, True])
async def test_failed_token_save_releases_the_claim_without_masking_the_failure(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    release_fails: bool,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(db_session, fernet, account_id=None, tenant_id=tenant.id)
    save_error = RuntimeError("save failed")
    release = store.release_refresh
    attempted = False

    async def fail_save(*_args: object, **_kwargs: object) -> None:
        raise save_error

    async def release_claim(session: AsyncSession, **kwargs: Any) -> bool:
        nonlocal attempted
        attempted = True
        if release_fails:
            raise OSError("release failed")
        return await release(session, **kwargs)

    async def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "new-at", "refresh_token": "rt-2"})

    monkeypatch.setattr(store, "update_refreshed_token", fail_save)
    monkeypatch.setattr(store, "release_refresh", release_claim)

    with (
        structlog.testing.capture_logs() as logs,
        pytest.raises(RuntimeError, match="save failed") as raised,
    ):
        await refresh_connector_token(
            sessions,
            tenant_id=tenant.id,
            token_id=row.id,
            fernet=fernet,
            http_factory=_pinned(handler),
        )

    assert raised.value is save_error
    assert attempted
    assert any(log["event"] == "connector_token.release_failed" for log in logs) == release_fails
    async with sessions() as session:
        persisted = await store.get_connector_token_by_id(
            session, tenant_id=tenant.id, token_id=row.id
        )
    assert persisted is not None
    if not release_fails:
        assert persisted.refresh_started_at is None


async def test_a_fresh_grant_is_usable_while_a_longer_turn_refreshes_it(
    db_session: AsyncSession,
    db_committing_engine: AsyncEngine,
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(
        db_session, fernet, account_id=None, tenant_id=tenant.id, expires_in=timedelta(minutes=10)
    )
    now = row.updated_at + timedelta(seconds=1)
    async with sessions.begin() as session:
        claimed = await store.claim_refresh(
            session,
            tenant_id=tenant.id,
            token_id=row.id,
            read_at=row.updated_at,
            stale_before=now - timedelta(minutes=1),
            now=now,
        )
    assert claimed is not None and claimed.refresh_started_at is not None

    async def unexpected_wait(_seconds: float) -> None:
        pytest.fail("the fresh token should be available without waiting")

    actual = await refresh_connector_token(
        sessions,
        tenant_id=tenant.id,
        token_id=row.id,
        fernet=fernet,
        clock=lambda: now,
        refresh_early=timedelta(minutes=1),
        sleep=unexpected_wait,
    )
    assert actual == claimed


async def test_a_widened_scope_is_refused_and_nothing_is_stored(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    fernet = make_fernet()
    row = await _seed(db_session, fernet, account_id=None, tenant_id=tenant.id)

    async def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"access_token": "x", "scope": "read write"})

    with pytest.raises(ConnectorScopeWidenedError):
        await refresh_connector_token(
            db_session_factory,
            tenant_id=tenant.id,
            token_id=row.id,
            fernet=fernet,
            http_factory=_pinned(handler),
        )
    async with db_session_factory() as session:
        kept = await store.get_connector_token_by_id(session, tenant_id=tenant.id, token_id=row.id)
    assert kept is not None and kept.scope == "read", "the granted scope is never widened"
    assert decrypt_token(fernet, kept.access_token_encrypted) == "old-at", "no token is stored"
    assert kept.refresh_started_at is None, "a refused refresh releases its claim"


async def test_invalid_grant_deletes_the_row_so_a_reconnect_shows(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    fernet = make_fernet()
    await _seed(db_session, fernet, account_id=account.id, tenant_id=tenant.id)

    async def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(400, json={"error": "invalid_grant"})

    token = await connector_access_token(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=_AGENT,
        server_url=_URL,
        requester_account_id=account.id,
        hide_personal=False,
        fernet=fernet,
        http_factory=_pinned(handler),
    )
    assert token is None, "a refused grant reads as not connected"
    async with db_session_factory() as session:
        urls = await store.list_connector_token_urls(
            session, tenant_id=tenant.id, agent_id=_AGENT, account_id=account.id
        )
    assert urls == frozenset(), "the dead grant is gone"


@pytest.mark.parametrize("code", ["invalid_client", "unauthorized_client"])
@pytest.mark.parametrize("operators", [False, True, None])
async def test_a_refused_client_is_made_again_only_where_daimon_registered_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    code: str,
    operators: bool | None,
) -> None:
    """The server forgot the client Daimon registered: sign in again, which registers anew. An
    operator's own client is theirs to fix, so its sign-in stays, as it does where the caller
    does not say which clients are the operator's (None)."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    fernet = make_fernet()
    await _seed(
        db_session, fernet, account_id=account.id, tenant_id=tenant.id,
        expires_in=timedelta(seconds=-1),
    )  # fmt: skip
    clients = (
        [
            McpOAuthClientSettings(
                authorization_server_host="auth.example.com",
                mcp_servers=[_URL],
                client_id="cid",
                client_secret=SecretStr("s"),
            )
        ]
        if operators
        else (None if operators is None else [])
    )

    async def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(401, json={"error": code})

    async def read() -> str | None:
        return await connector_access_token(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=_AGENT,
            server_url=_URL,
            requester_account_id=account.id,
            hide_personal=False,
            fernet=fernet,
            http_factory=_pinned(handler),
            clients=clients,
        )

    async with db_session_factory() as session:
        before = await store.list_connector_token_urls(
            session, tenant_id=tenant.id, agent_id=_AGENT, account_id=account.id
        )
    assert before == {_URL}
    if operators is not False:
        with pytest.raises(McpOAuthTokenRefusedError):
            await read()
    else:
        assert await read() is None, "reads as not connected"
    async with db_session_factory() as session:
        urls = await store.list_connector_token_urls(
            session, tenant_id=tenant.id, agent_id=_AGENT, account_id=account.id
        )
    assert urls == (frozenset() if operators is False else before)


async def test_no_personal_token_where_personal_servers_are_hidden(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    fernet = make_fernet()
    await _seed(db_session, fernet, account_id=account.id, tenant_id=tenant.id)

    async def lookup(requester: uuid.UUID, *, hide: bool) -> ConnectorTokenRow | None:
        return await connector_token_for_turn(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=_AGENT,
            server_url=_URL,
            requester_account_id=requester,
            hide_personal=hide,
        )

    mine = await lookup(account.id, hide=False)
    assert mine is not None and mine.account_id == account.id, "the requester gets their own"
    hidden = await lookup(account.id, hide=True)
    assert hidden is None, "hide_personal_for must never yield a personal token"
    other = await make_account(db_session, tenant=tenant)
    theirs = await lookup(other.id, hide=False)
    assert theirs is None, "a token is keyed by its requester, never shared with another"


async def test_a_vault_mirror_refreshes_only_a_grant_that_would_lapse_mid_turn(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Before an Anthropic turn: within `VAULT_REFRESH_EARLY` the grant is
    refreshed; a token endpoint outage keeps the current token and no error."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    fernet = make_fernet()
    row = await _seed(
        db_session,
        fernet,
        account_id=account.id,
        tenant_id=tenant.id,
        expires_in=timedelta(minutes=10),
    )
    calls: list[int] = []

    async def down(_req: httpx.Request) -> httpx.Response:
        calls.append(503)
        return httpx.Response(503)

    async def up(_req: httpx.Request) -> httpx.Response:
        calls.append(200)
        return httpx.Response(200, json={"access_token": "new-at", "expires_in": 3600})

    async def tokens() -> str:
        async with db_session_factory() as session:
            current = await store.get_connector_token_by_id(
                session, tenant_id=tenant.id, token_id=row.id
            )
        assert current is not None, "the grant is kept"
        return decrypt_token(fernet, current.access_token_encrypted)

    for handler in (down, up, up):
        await refresh_due_grants(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=_AGENT,
            account_id=account.id,
            fernet=fernet,
            http_factory=_pinned(handler),
        )
        if handler is down:
            assert await tokens() == "old-at", "an outage keeps the current token"
    assert calls == [503, 200], "a token good for the next hour is not refreshed again"
    assert await tokens() == "new-at", "the refreshed token is stored"


async def test_the_agents_stored_bearer_serves_a_relayed_turn_without_a_grant(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A token-form connector has no OAuth grant: the relay uses the agent's bearer,
    in a shared thread too, as every Managed Agents vault does."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    fernet = make_fernet()
    await save_agent_mcp_credential(
        sessionmaker=db_session_factory,
        fernet=fernet,
        tenant_id=tenant.id,
        agent_id=_AGENT,
        mcp_server_url=_URL + "/",
        plaintext_token="agent-bearer",
    )

    async def token(url: str, *, hide: bool) -> str | None:
        return await connector_access_token(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=_AGENT,
            server_url=url,
            requester_account_id=account.id,
            hide_personal=hide,
            fernet=fernet,
        )

    assert await token(_URL, hide=False) == "agent-bearer", "the bearer serves the server"
    assert await token(_URL, hide=True) == "agent-bearer", "it is agent-wide, so shared too"
    assert await token("https://other.example.com/mcp", hide=False) is None, (
        "another server never gets it"
    )


def test_a_grant_without_a_daimon_token_reads_as_ungranted() -> None:
    account, agent = uuid.uuid4(), uuid.uuid4()
    grant = McpOAuthGrantRow(agent_id=agent, account_id=account, mcp_server_url=_URL)

    def hidden(tokens: list[str] | None) -> frozenset[str]:
        return hidden_mcp_server_names(
            [grant],
            agent_id=agent,
            account_id=account,
            shared_server_urls=[],
            server_urls={"notion": _URL},
            connector_token_urls=tokens,
        )

    assert hidden(None) == frozenset(), "MA: the marker is enough"
    assert hidden([]) == {"notion"}, "non-MA: a marker with no Daimon token shows as a reconnect"
    shown = hidden([_URL + "/"])
    assert shown == frozenset(), "a held token satisfies the grant, trailing slash ignored"


# Pinned HTTP: refresh, exchange and discovery refuse redirects, private
# addresses and rebinding.


async def _refresh(http: httpx.AsyncClient) -> object:
    return await refresh_access_token(
        http,
        token_endpoint=_TOKEN_URL,
        refresh_token="rt",
        client=_CLIENT,
        scope=None,
        resource=None,
    )


async def _exchange(http: httpx.AsyncClient) -> object:
    return await exchange_authorization_code(
        http,
        token_endpoint=_TOKEN_URL,
        code="c",
        code_verifier="v" * 64,
        client=_CLIENT,
        redirect_uri="https://daimon.example/cb",
        resource=None,
    )


async def _discover(http: httpx.AsyncClient) -> object:
    return await discover_authorization_server(http, mcp_server_url=_URL)


_CALLS = pytest.mark.parametrize("call", [_refresh, _exchange, _discover], ids=lambda c: c.__name__)


@_CALLS
async def test_redirects_are_never_followed(
    call: Callable[[httpx.AsyncClient], Awaitable[object]],
) -> None:
    seen: list[str] = []

    async def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req.headers["host"])
        return httpx.Response(302, headers={"location": "https://169.254.169.254/latest"})

    with pytest.raises(Exception):  # noqa: B017 - each call reports a non-200 its own way
        async with _pinned(handler)() as http:
            await call(http)
    assert seen and "169.254.169.254" not in seen, "the redirect target is never requested"


@_CALLS
async def test_private_addresses_are_refused(
    call: Callable[[httpx.AsyncClient], Awaitable[object]], monkeypatch: pytest.MonkeyPatch
) -> None:
    def private(*_args: object, **_kwargs: object) -> list[tuple[object, ...]]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.0.0.5", 443))]

    monkeypatch.setattr(socket, "getaddrinfo", private)
    requested: list[str] = []

    async def handler(req: httpx.Request) -> httpx.Response:
        requested.append(str(req.url))
        return httpx.Response(200, json={})

    client = pinned_http_client(
        resolve=resolve_public_address, transport=httpx.MockTransport(handler)
    )
    with pytest.raises((AddressRefusedError, McpOAuthTokenRefusedError)):
        async with client as http:
            await call(http)
    assert requested == [], "a name resolving to a private address is never connected to"


async def test_one_resolution_per_host_so_rebinding_cannot_move_it() -> None:
    resolved: list[str] = []
    connected: list[tuple[str, str]] = []

    async def handler(req: httpx.Request) -> httpx.Response:
        connected.append((req.url.host, req.headers["host"]))
        return httpx.Response(404)

    with pytest.raises(Exception):  # noqa: B017 - nothing is discoverable here
        async with _pinned(handler, resolved)() as http:
            await _discover(http)
    assert resolved.count("mcp.example.com") == 1, "each host is resolved once per client"
    assert len(connected) > 1, "discovery makes several requests to the same host"
    assert {ip for ip, _ in connected} == {_PUBLIC_IP}, "every request goes to the pinned address"
    assert {host for _, host in connected} == {"mcp.example.com"}, "the Host header is kept"


def test_watches_never_read_connector_tokens() -> None:
    root = Path(__file__).resolve().parents[2] / "daimon" / "core"
    readers: list[str] = []
    for path in root.rglob("*.py"):
        if "watch" not in path.name:
            continue
        for node in ast.walk(ast.parse(path.read_text())):
            names = (
                [node.module or ""] + [a.name for a in node.names]
                if isinstance(node, ast.ImportFrom)
                else [a.name for a in node.names]
                if isinstance(node, ast.Import)
                else []
            )
            if any("connector_tokens" in name for name in names):
                readers.append(str(path.relative_to(root)))
    assert readers == [], f"watch code must not read connector tokens: {readers}"


def test_a_vault_copy_is_refreshed_early_enough_to_outlive_the_longest_turn() -> None:
    """Nothing refreshes a vault copy mid-turn, so the margin covers the whole ceiling."""
    from daimon.core.mcp_oauth.connector_tokens import VAULT_REFRESH_EARLY
    from daimon.core.turn.ceiling import LONGEST_TURN_CEILING_S

    assert timedelta(seconds=LONGEST_TURN_CEILING_S) < VAULT_REFRESH_EARLY, (
        f"{VAULT_REFRESH_EARLY} must exceed the {LONGEST_TURN_CEILING_S}s turn ceiling"
    )
