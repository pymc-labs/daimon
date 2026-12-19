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
from cryptography.fernet import MultiFernet
from daimon.core.agent_mcp_credentials import save_agent_mcp_credential
from daimon.core.github_credentials import decrypt_token, encrypt_token
from daimon.core.mcp_oauth.connector_tokens import (
    ConnectorScopeWidenedError,
    connector_access_token,
    connector_token_for_turn,
    refresh_connector_token,
    refresh_due_grants,
)
from daimon.core.mcp_oauth.discovery import discover_authorization_server
from daimon.core.mcp_oauth.flow import (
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


async def _no_wait(_seconds: float) -> None:
    await asyncio.sleep(0.01)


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

    async def handler(req: httpx.Request) -> httpx.Response:
        forms.append(parse_qs(req.content.decode()))
        await asyncio.sleep(0.2)  # hold the claim while the others arrive
        return httpx.Response(
            200, json={"access_token": "new-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    results = await asyncio.gather(
        *(
            refresh_connector_token(
                factory,
                tenant_id=tenant.id,
                token_id=row.id,
                fernet=fernet,
                http_factory=_pinned(handler),
                sleep=_no_wait,
            )
            for _ in range(4)
        )
    )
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


@pytest.mark.parametrize(
    "point",
    [
        "claim_exit",
        "http_reply",
        "replacement",
        "replacement_exit",
        "reconnect_reread",
        "disconnect_reread",
        "refused_delete",
        "transient_release",
        "failed_release_exit",
        "ordinary_replacement_error",
        "protected_replacement_error",
    ],
)
async def test_protected_refresh_cancellation_releases_only_its_claim(
    committing_sessionmaker, monkeypatch, point
):
    from contextlib import nullcontext

    from daimon.core.session_exit import creation_sessions
    from daimon.testing.db import sibling_nullpool_engine
    from sqlalchemy.ext.asyncio import AsyncSessionTransaction
    from structlog.testing import capture_logs

    from ..creation_exit_checks.evidence import HeldOperation, join, wait_for_event_or_caller

    source = committing_sessionmaker
    fernet = make_fernet()
    async with source() as db:
        tenant = await make_tenant(db)
        row = await _seed(db, fernet, account_id=None, tenant_id=tenant.id)

    observer = sibling_nullpool_engine(source.kw["bind"])
    other = async_sessionmaker(observer)
    now = row.updated_at + timedelta(seconds=1)
    primary, cleanup = HeldOperation(), HeldOperation()
    deferred = asyncio.Event()
    shield = asyncio.shield
    caller = None
    delivered, requests, releases, deletions = [], [], [], []
    fault = RuntimeError("connector transaction failure")
    original_exit = AsyncSessionTransaction.__aexit__
    claim_refresh = store.claim_refresh
    replace_token = store.update_refreshed_token
    release_refresh = store.release_refresh
    delete_token = store.delete_connector_token
    read_token = store.get_connector_token_by_id
    reconnect = None
    lost = point in {"reconnect_reread", "disconnect_reread"}
    replacement_error = point.endswith("replacement_error")

    async def http(request):
        nonlocal reconnect
        requests.append((request.method, request.url.path))
        if point in {"http_reply", "failed_release_exit"}:
            await primary.hold()
        if point == "refused_delete":
            return httpx.Response(400, json={"error": "invalid_grant"})
        if point == "transient_release":
            return httpx.Response(503)
        if point == "reconnect_reread":
            async with other() as db:
                reconnect = await _seed(db, fernet, account_id=None, tenant_id=tenant.id)
        if point == "disconnect_reread":
            async with other.begin() as db:
                await delete_token(db, tenant_id=tenant.id, token_id=row.id)
        return httpx.Response(
            200, json={"access_token": "new-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    async def claim(db, **kwargs):
        result = await claim_refresh(db, **kwargs)
        db.info["connector_operation"] = "claim"
        return result

    async def replace(db, **kwargs):
        written = await replace_token(db, **kwargs)
        db.info["connector_operation"] = "replacement"
        if point == "replacement":
            await primary.hold()
        if replacement_error:
            raise fault
        return written

    async def read(db, **kwargs):
        if lost and db.info.get("connector_operation") == "replacement":
            await primary.hold()
        return await read_token(db, **kwargs)

    async def release(db, **kwargs):
        releases.append(kwargs["read_at"])
        await release_refresh(db, **kwargs)
        db.info["connector_operation"] = "release"
        if point in {"http_reply", "transient_release"}:
            await cleanup.hold()

    async def delete(db, **kwargs):
        deletions.append(kwargs["read_at"])
        await delete_token(db, **kwargs)
        await cleanup.hold()

    async def exit_transaction(transaction, *triple):
        await original_exit(transaction, *triple)
        phase = transaction.session.info.get("connector_operation")
        if point in {"claim_exit", "replacement_exit"} and phase == point.removesuffix("_exit"):
            await primary.hold()
        if point == "failed_release_exit" and phase == "release":
            raise fault

    async def intercept(awaitable):
        try:
            return await shield(awaitable)
        except asyncio.CancelledError as error:
            if asyncio.current_task() is caller:
                delivered.append(error)
                deferred.set()
            raise

    monkeypatch.setattr(store, "claim_refresh", claim)
    monkeypatch.setattr(store, "update_refreshed_token", replace)
    monkeypatch.setattr(store, "get_connector_token_by_id", read)
    monkeypatch.setattr(store, "release_refresh", release)
    monkeypatch.setattr(store, "delete_connector_token", delete)
    monkeypatch.setattr(AsyncSessionTransaction, "__aexit__", exit_transaction)
    monkeypatch.setattr(asyncio, "shield", intercept)

    async def invoke():
        try:
            boundary = (
                nullcontext(source)
                if point == "ordinary_replacement_error"
                else creation_sessions(source)
            )
            with boundary as maker:
                await refresh_connector_token(
                    maker,
                    tenant_id=tenant.id,
                    token_id=row.id,
                    fernet=fernet,
                    clock=lambda: now,
                    http_factory=_pinned(http),
                )
        except (Exception, asyncio.CancelledError) as error:
            return error
        pytest.fail("refresh returned after an interruption")

    try:
        with capture_logs() as logs:
            caller = asyncio.create_task(invoke())
            try:
                if point not in {"refused_delete", "transient_release"} and not replacement_error:
                    assert await wait_for_event_or_caller(primary.entered, caller)
                    assert caller.cancel("first")
                    if point in {"claim_exit", "replacement_exit"}:
                        assert await wait_for_event_or_caller(deferred, caller)
                        assert not primary.cancelled.is_set()
                    primary.release.set()
                if point in {"http_reply", "refused_delete", "transient_release"}:
                    assert await wait_for_event_or_caller(cleanup.entered, caller), (
                        "claim cleanup never started"
                    )
                    for message in ("during cleanup", "again"):
                        deferred.clear()
                        assert caller.cancel(message)
                        assert await wait_for_event_or_caller(deferred, caller), (
                            "the caller interrupted claim cleanup"
                        )
                        assert not cleanup.cancelled.is_set() and not caller.done()
            finally:
                primary.release.set()
                cleanup.release.set()
                error = await join(caller)
        if replacement_error:
            assert error is fault and error.__cause__ is None
        else:
            assert error is (primary.interruption or delivered[0])
        assert requests == ([] if point == "claim_exit" else [("POST", "/token")])
        assert releases == (
            [now]
            if point
            in {
                "claim_exit",
                "http_reply",
                "replacement",
                "transient_release",
                "failed_release_exit",
            }
            else []
        )
        assert deletions == ([now] if point == "refused_delete" else [])
        assert sum(entry["event"] == "session.door_db_release_failed" for entry in logs) == int(
            point == "failed_release_exit"
        )
        async with other() as db:
            persisted = await read_token(db, tenant_id=tenant.id, token_id=row.id)
            if point in {"refused_delete", "disconnect_reread"}:
                assert persisted is None
            elif point == "reconnect_reread":
                assert reconnect is not None and persisted == reconnect
            else:
                assert persisted is not None
                assert persisted.refresh_started_at == (now if replacement_error else None)
                assert decrypt_token(fernet, persisted.access_token_encrypted) == (
                    "new-at" if point == "replacement_exit" else "old-at"
                )
    finally:
        await observer.dispose()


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
