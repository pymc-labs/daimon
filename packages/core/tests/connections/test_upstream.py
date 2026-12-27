"""Opening a session by sign-in kind: addresses members add stay on public https, a key or a
person's token goes only to its own connection's address, and tokens never cross people."""

from __future__ import annotations

import json
import uuid
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from daimon.core.config import McpIdentitySettings
from daimon.core.connections.model import Person, Refused
from daimon.core.connections.upstream import NeedsSignIn, UpstreamDeps, open_upstream, signed_out
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_tool_call import McpCallError, McpToolSession
from daimon.core.stores import connections as store
from daimon.core.stores import connector_tokens as token_store
from daimon.core.stores.connections import ConnectionRow
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
FERNET = make_fernet()
URL = "https://docs.example.com/mcp"


class Wire:
    """A server that answers the handshake and records each request's bearer."""

    def __init__(self, status: int = 200) -> None:
        self.status = status
        self.bearers: list[str | None] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        self.bearers.append(request.headers.get("authorization"))
        if self.status != 200:
            return httpx.Response(self.status)
        message = json.loads(request.content)
        if message["method"] == "notifications/initialized":
            return httpx.Response(202)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": message["id"], "result": {}})


async def _public(_host: str, _port: int) -> str:
    return "93.184.216.34"


def _deps(wire: Wire, sessions: async_sessionmaker[AsyncSession]) -> UpstreamDeps:
    return UpstreamDeps(
        sessions=sessions,
        fernet=FERNET,
        identity=McpIdentitySettings(),
        clock=lambda: NOW,
        resolve=_public,
        wire=httpx.MockTransport(wire),
    )


async def _conn(
    session: AsyncSession,
    tenant_id: uuid.UUID,
    sign_in: store.SignIn,
    *,
    url: str = URL,
    key: str = "docs",
    added_by: uuid.UUID | None = None,
) -> ConnectionRow:
    return await store.create_connection(
        session,
        tenant_id=tenant_id,
        key=key,
        name="Docs",
        url=url,
        sign_in=sign_in,
        signed_server=None,
        added_by=added_by,
    )


async def _people(session: AsyncSession) -> tuple[Person, Person]:
    tenant = await make_tenant(session)
    first = await make_account(session, tenant=tenant)
    second = await make_account(session, tenant=tenant)
    return (
        Person(tenant.id, first.id, "discord", "u-1", "g-1"),
        Person(tenant.id, second.id, "discord", "u-2", "g-1"),
    )


async def _open(
    deps: UpstreamDeps, person: Person, conn: ConnectionRow
) -> McpToolSession | NeedsSignIn | Refused:
    async with AsyncExitStack() as stack:
        return await open_upstream(deps, person, conn, stack=stack)


async def test_no_sign_in_sends_no_credential_and_a_key_goes_to_its_own_address(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, _ = await _people(db_session)
    open_docs = await _conn(db_session, ana.tenant_id, "none")
    keyed = await _conn(
        db_session, ana.tenant_id, "key", url="https://keyed.example.com/mcp", key="keyed"
    )
    await store.set_key(
        db_session,
        tenant_id=ana.tenant_id,
        connection_id=keyed.id,
        ciphertext=encrypt_token(FERNET, "the-key"),
    )
    keyed = await store.get_connection(db_session, tenant_id=ana.tenant_id, connection_id=keyed.id)
    assert keyed is not None
    wire = Wire()
    deps = _deps(wire, db_session_factory)

    assert isinstance(await _open(deps, ana, open_docs), McpToolSession)
    assert set(wire.bearers) == {None}, "a connection without sign-in is sent no credential"
    wire.bearers.clear()
    assert isinstance(await _open(deps, ana, keyed), McpToolSession)
    assert set(wire.bearers) == {"Bearer the-key"}


async def test_a_key_that_is_missing_or_refused_is_a_plain_refusal(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, bob = await _people(db_session)
    keyed = await _conn(db_session, ana.tenant_id, "key", added_by=ana.account_id)
    assert await _open(_deps(Wire(), db_session_factory), ana, keyed) == Refused(
        "Docs has no key yet. Save its key first."
    ), "the person who added it is the one to save its key"
    assert await _open(_deps(Wire(), db_session_factory), bob, keyed) == Refused(
        "Docs has no key yet. Ask whoever added it."
    )
    await store.set_key(
        db_session,
        tenant_id=ana.tenant_id,
        connection_id=keyed.id,
        ciphertext=encrypt_token(FERNET, "old"),
    )
    keyed = await store.get_connection(db_session, tenant_id=ana.tenant_id, connection_id=keyed.id)
    assert keyed is not None
    assert await _open(_deps(Wire(401), db_session_factory), ana, keyed) == Refused(
        "Docs did not accept its key. Ask its owner."
    )


@pytest.mark.parametrize(
    ("sign_in", "status", "expected"),
    [
        ("none", 401, "Docs did not let you in. Ask whoever added it."),
        ("none", 403, "Docs did not let you in. Ask whoever added it."),
        ("key", 403, "Docs did not let you in. Ask whoever added it."),
        ("person", 403, "Docs did not let you in. Ask whoever added it."),
        ("none", 500, None),
    ],
)
async def test_a_server_that_refuses_the_person_says_so_and_one_that_is_down_does_not(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    sign_in: store.SignIn,
    status: int,
    expected: str | None,
) -> None:
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, "none")
    assert signed_out(conn.model_copy(update={"sign_in": sign_in}), status) == (
        None if expected is None else Refused(expected)
    )


@pytest.mark.parametrize("sign_in", ["none", "key", "person"])
@pytest.mark.parametrize("url", ["https://10.0.0.5/mcp", "http://docs.example.com/mcp"])
async def test_an_address_a_member_adds_never_leaves_public_https(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    sign_in: store.SignIn,
    url: str,
) -> None:
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, sign_in, url=url)
    await store.set_key(
        db_session,
        tenant_id=ana.tenant_id,
        connection_id=conn.id,
        ciphertext=encrypt_token(FERNET, "k"),
    )
    conn = await store.get_connection(db_session, tenant_id=ana.tenant_id, connection_id=conn.id)  # type: ignore[assignment]
    await _token(db_session, ana, conn, "t")
    wire = Wire()
    with pytest.raises(McpCallError) as refused:
        await _open(_deps(wire, db_session_factory), ana, conn)
    assert refused.value.kind == "address" and wire.bearers == [], "nothing was sent, no credential"


async def _token(
    session: AsyncSession,
    person: Person,
    conn: ConnectionRow,
    access: str,
    *,
    expires_in: timedelta = timedelta(hours=1),
) -> None:
    await token_store.upsert_connector_token(
        session,
        tenant_id=person.tenant_id,
        account_id=person.account_id,
        agent_id=conn.id,
        server_url=conn.url,
        access_token_encrypted=encrypt_token(FERNET, access),
        refresh_token_encrypted=encrypt_token(FERNET, "rt"),
        token_endpoint="https://auth.example.com/token",
        client_id="cid",
        client_secret_encrypted=None,
        token_endpoint_auth_method="none",
        scope=None,
        resource=None,
        expires_at=NOW + expires_in,
        refresh_owner="daimon",
        now=NOW,
    )


async def test_a_persons_token_serves_only_that_person_on_that_connection(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, ben = await _people(db_session)
    mine = await _conn(db_session, ana.tenant_id, "person")
    other = await _conn(
        db_session, ana.tenant_id, "person", url="https://other.example.com/mcp", key="other"
    )
    await _token(db_session, ana, mine, "ana-token")
    await db_session.commit()
    wire = Wire()
    deps = _deps(wire, db_session_factory)

    assert isinstance(await _open(deps, ana, mine), McpToolSession)
    assert set(wire.bearers) == {"Bearer ana-token"}, "her own token, sent to her connection"
    assert await _open(deps, ben, mine) == NeedsSignIn(mine), "another person has none"
    assert await _open(deps, ana, other) == NeedsSignIn(other), "another connection has none"
    assert len(wire.bearers) == 2, "the refused openings sent nothing"


async def test_a_token_the_server_no_longer_accepts_asks_for_a_new_sign_in(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, "person")
    await _token(db_session, ana, conn, "revoked")
    await db_session.commit()
    assert await _open(_deps(Wire(401), db_session_factory), ana, conn) == NeedsSignIn(conn)


async def _kept(
    factory: async_sessionmaker[AsyncSession], person: Person, conn: ConnectionRow
) -> bool:
    async with factory() as session:
        row = await token_store.get_connector_token(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=conn.id,
            server_url=conn.url,
        )
    return row is not None


async def test_a_token_the_server_refuses_is_forgotten_so_the_sign_in_can_be_made_again(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, "person")
    await _token(db_session, ana, conn, "revoked")
    await db_session.commit()
    wire = Wire(401)
    deps = _deps(wire, db_session_factory)

    assert await _open(deps, ana, conn) == NeedsSignIn(conn)
    assert not await _kept(db_session_factory, ana, conn), "the refused token is gone"
    assert await _open(deps, ana, conn) == NeedsSignIn(conn)
    assert wire.bearers == ["Bearer revoked"], "and nothing is sent the second time"


async def test_a_token_refused_only_at_the_first_call_is_forgotten_too(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Some servers open a session for anybody and ask who it is at the first call."""
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, "person")
    await _token(db_session, ana, conn, "revoked")
    await db_session.commit()
    wire = Wire()

    with pytest.raises(McpCallError):
        async with AsyncExitStack() as stack:
            opened = await open_upstream(_deps(wire, db_session_factory), ana, conn, stack=stack)
            assert isinstance(opened, McpToolSession)
            assert await _kept(db_session_factory, ana, conn)
            wire.status = 401
            await opened.list_tools()
    assert not await _kept(db_session_factory, ana, conn)


async def test_a_token_made_while_the_refused_one_was_sent_is_kept(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The person signed in again between the send and the answer: that token was not refused."""
    ana, _ = await _people(db_session)
    conn = await _conn(db_session, ana.tenant_id, "person")
    await _token(db_session, ana, conn, "old")
    await db_session.commit()

    class SignsInAgain(Wire):
        async def __call__(self, request: httpx.Request) -> httpx.Response:
            async with db_session_factory.begin() as session:
                await _token(session, ana, conn, "new")
            return await super().__call__(request)

    deps = _deps(SignsInAgain(401), db_session_factory)
    assert await _open(deps, ana, conn) == NeedsSignIn(conn)
    assert await _kept(db_session_factory, ana, conn), "the new sign-in stands"


async def test_another_workspaces_connection_is_never_dialled(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    ana, _ = await _people(db_session)
    foreign = await _conn(db_session, (await make_tenant(db_session)).id, "none")
    wire = Wire()
    assert isinstance(await _open(_deps(wire, db_session_factory), ana, foreign), Refused)
    assert wire.bearers == []
