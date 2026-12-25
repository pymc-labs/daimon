"""Ending an MCP sign-in removes the vault copy, Daimon's own token and the finished mark."""

from __future__ import annotations

import asyncio
import re
import uuid
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

import anthropic
import httpx
import pytest
from anthropic import AsyncAnthropic
from cryptography.fernet import MultiFernet
from daimon.core._models import ConnectorToken
from daimon.core.agent_mcp_credentials import (
    mirror_stored_credentials,
)
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.authz import Subject
from daimon.core.mcp_oauth.connector_tokens import (
    ConnectorReconnectRequiredError,
    connector_access_token,
    refresh_connector_token,
    refresh_due_grants,
)
from daimon.core.mcp_tool_call import pinned_http_client
from daimon.core.mcp_vault import hold_agent_vault_lock
from daimon.core.mux_backend import resource_scope
from daimon.core.profile import disconnect_mcp_sign_in, list_connections
from daimon.core.stores import connector_tokens as tokens_store
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.mcp_sign_ins import SIGN_IN_URL, SignInVaults, record_sign_in, store_token
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

_OTHER_URL = "https://other.example.com/mcp"
_AGENT, _OTHER_AGENT = uuid.UUID(int=0xA1), uuid.UUID(int=0xA2)


@dataclass
class World:
    engine: AsyncEngine
    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    me: uuid.UUID
    other: uuid.UUID
    fernet: MultiFernet = field(default_factory=make_fernet)
    vaults: SignInVaults = field(default_factory=SignInVaults)

    async def sign_in(
        self,
        account_id: uuid.UUID,
        agent_id: uuid.UUID = _AGENT,
        url: str = SIGN_IN_URL,
        *,
        without: str = "",
        expires_in: timedelta = timedelta(hours=8),
    ) -> uuid.UUID | None:
        """A finished sign-in in every place that keeps one, less those named in `without`."""
        owner = {"tenant_id": self.tenant_id, "account_id": account_id, "agent_id": agent_id}
        row = None
        async with self.sessions.begin() as db:
            if "record" not in without:
                await record_sign_in(db, url=url, **owner)
            if "token" not in without:
                row = await store_token(db, self.fernet, url=url, expires_in=expires_in, **owner)
        if "vault" not in without:
            self.vaults.hold(account_id, agent_id, url)
        return row

    async def disconnect(
        self,
        url: str = SIGN_IN_URL,
        client: AsyncAnthropic | None = None,
        sessions: async_sessionmaker[AsyncSession] | None = None,
    ) -> bool:
        return await disconnect_mcp_sign_in(
            client or self.vaults.client(),
            sessionmaker=sessions or self.sessions,
            subject=Subject(),
            tenant_id=self.tenant_id,
            account_id=self.me,
            agent_id=_AGENT,
            server_url=url,
        )

    async def relay_key(
        self, account_id: uuid.UUID, agent_id: uuid.UUID = _AGENT, url: str = SIGN_IN_URL
    ) -> str | None:
        """The key Daimon's relay sends for this person."""
        return await connector_access_token(
            self.sessions,
            tenant_id=self.tenant_id,
            agent_id=agent_id,
            server_url=url,
            requester_account_id=account_id,
            hide_personal=False,
            fernet=self.fernet,
        )

    async def listed(self) -> list[tuple[uuid.UUID | None, str]]:
        async with self.sessions() as db:
            found = await list_connections(
                db, subject=Subject(), tenant_id=self.tenant_id, account_id=self.me
            )
        return [(c.agent_id, c.key) for c in found]

    async def rows(self) -> list[tuple[uuid.UUID | None, uuid.UUID, str]]:
        async with self.sessions() as db:
            found = await db.execute(
                select(
                    ConnectorToken.account_id, ConnectorToken.agent_id, ConnectorToken.server_url
                )
            )
        return [(account, agent, url) for account, agent, url in found.tuples()]

    async def assert_signed_out(self) -> None:
        assert await self.rows() == [], "Daimon keeps no token"
        assert self.vaults.credentials == {}, "no vault keeps a copy"
        assert await self.listed() == [], "the profile no longer lists it"

    @contextmanager
    def failing(self, statement: str) -> Iterator[None]:
        """Refuse every statement that starts so."""

        def refuse(_c: Any, _cur: Any, sql: str, *_: Any) -> None:
            if re.sub(r'"?[a-z_0-9]+"?\.', "", sql).startswith(statement):
                raise RuntimeError("database refused")

        event.listen(self.engine.sync_engine, "before_cursor_execute", refuse)
        try:
            yield
        finally:
            event.remove(self.engine.sync_engine, "before_cursor_execute", refuse)


@pytest.fixture
async def world(db_session: AsyncSession, db_committing_engine: AsyncEngine) -> World:
    tenant = await make_tenant(db_session)
    me = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    return World(db_committing_engine, sessions, tenant.id, me.id, other.id)


def _token_endpoint(
    answer: Callable[[], Awaitable[None]] | None = None, seen: list[str] | None = None
) -> Callable[[], httpx.AsyncClient]:
    async def handler(request: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append(request.url.path)
        if answer is not None:
            await answer()
        return httpx.Response(
            200, json={"access_token": "fresh-at", "refresh_token": "rt-2", "expires_in": 3600}
        )

    async def resolve(_host: str, _port: int) -> str:
        return "93.184.216.34"

    return lambda: pinned_http_client(resolve=resolve, transport=httpx.MockTransport(handler))


@pytest.mark.parametrize(
    "asked", [SIGN_IN_URL, SIGN_IN_URL + "/", "https://MCP.example.com:443/mcp"]
)
async def test_disconnect_leaves_no_copy_and_nothing_renews_it(world: World, asked: str) -> None:
    await world.sign_in(world.me, expires_in=timedelta(seconds=5))
    world.vaults.hold(world.me, _AGENT, suffix=":slack")

    assert await world.disconnect(asked), "the person had this sign-in"

    await world.assert_signed_out()
    assert await world.relay_key(world.me) is None, "the relay has no key for them"
    renewed: list[str] = []
    owner = {"tenant_id": world.tenant_id, "agent_id": _AGENT}
    await refresh_due_grants(
        world.sessions,
        account_id=world.me,
        fernet=world.fernet,
        http_factory=_token_endpoint(seen=renewed),
        **owner,
    )
    assert renewed == [], "no job renews it"
    vault_id = next(iter(world.vaults.vaults))
    await mirror_stored_credentials(
        world.vaults.client(),
        sessionmaker=world.sessions,
        fernet=world.fernet,
        lock_account_id=world.me,
        vault_id=vault_id,
        scope=resource_scope(tenant_id=str(world.tenant_id), account_id=str(world.me)),
        **owner,
    )
    assert world.vaults.credentials == {}, "the next Claude turn does not put it back"


async def test_disconnect_keeps_every_other_sign_in_and_the_shared_keys(world: World) -> None:
    kept = [
        (world.other, _AGENT, SIGN_IN_URL),
        (world.me, _OTHER_AGENT, SIGN_IN_URL),
        (world.me, _AGENT, _OTHER_URL),
    ]
    for each in kept:
        await world.sign_in(*each)
    shared = world.vaults.hold(world.me, _AGENT, kind="static_bearer")
    async with world.sessions.begin() as db:
        await store_token(
            db,
            world.fernet,
            tenant_id=world.tenant_id,
            account_id=None,
            agent_id=_AGENT,
            access="shared-at",
        )
    held = set(world.vaults.credentials)
    await world.sign_in(world.me)

    assert await world.disconnect()

    assert set(await world.rows()) == {*kept, (None, _AGENT, SIGN_IN_URL)}
    assert set(world.vaults.credentials) == held and shared in held
    assert set(await world.listed()) == {(_OTHER_AGENT, SIGN_IN_URL), (_AGENT, _OTHER_URL)}
    assert await world.relay_key(world.me) == "shared-at", "only the agent's shared key is left"
    assert [await world.relay_key(*each) for each in kept] == ["own-at"] * 3


@pytest.mark.parametrize(
    "broken", ["vault", "DELETE FROM connector_tokens", "UPDATE mcp_oauth_flows"]
)
async def test_a_half_that_fails_is_never_reported_done_and_a_retry_finishes(
    world: World, broken: str
) -> None:
    await world.sign_in(world.me)
    if broken == "vault":
        world.vaults.refusing = True
        with pytest.raises(anthropic.APIError):
            await world.disconnect()
        world.vaults.refusing = False
        assert await world.relay_key(world.me) is None, "Daimon's own copy went first"
    else:
        with world.failing(broken), pytest.raises(RuntimeError, match="database refused"):
            await world.disconnect()
    assert await world.listed() == [(_AGENT, SIGN_IN_URL)], "still shown, so they can try again"

    assert await world.disconnect(), "the second try finishes the job"
    await world.assert_signed_out()


@pytest.mark.parametrize(
    "gone", ["record", "token", "vault", "record token", "record vault", "token vault"]
)
async def test_disconnect_finishes_what_is_left(world: World, gone: str) -> None:
    await world.sign_in(world.me, without=gone)
    assert await world.disconnect(), f"something was left with no {gone}"
    await world.assert_signed_out()
    assert not await world.disconnect(), "nothing is left to disconnect"


async def test_disconnect_needs_no_anthropic_key(world: World) -> None:
    await world.sign_in(world.me, without="vault")
    keyless = world.vaults.client().with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    assert await world.disconnect(client=keyless)
    assert world.vaults.calls == 0, "with no key there is no vault to ask"
    await world.assert_signed_out()


async def test_a_refresh_in_flight_does_not_write_the_token_back(world: World) -> None:
    row = await world.sign_in(world.me, expires_in=timedelta(seconds=5))
    assert row is not None

    async def disconnect_meanwhile() -> None:
        assert await world.disconnect()

    with pytest.raises(ConnectorReconnectRequiredError):
        await refresh_connector_token(
            world.sessions,
            tenant_id=world.tenant_id,
            token_id=row,
            fernet=world.fernet,
            http_factory=_token_endpoint(disconnect_meanwhile),
        )
    await world.assert_signed_out()


async def test_disconnect_waits_out_a_refresh_that_is_writing(world: World) -> None:
    row_id = await world.sign_in(world.me)
    assert row_id is not None
    async with world.sessions() as refresher:
        row = await tokens_store.get_connector_token_by_id(
            refresher, tenant_id=world.tenant_id, token_id=row_id
        )
        assert row is not None
        now = datetime.now(UTC)
        written = await tokens_store.update_refreshed_token(
            refresher,
            tenant_id=world.tenant_id,
            token_id=row_id,
            read_at=row.updated_at,
            access_token_encrypted=b"fresh",
            refresh_token_encrypted=b"fresh",
            scope=None,
            expires_at=now + timedelta(hours=1),
            now=now,
        )
        assert written is not None
        disconnecting = asyncio.create_task(world.disconnect())
        done, _ = await asyncio.wait({disconnecting}, timeout=0.2)
        assert not done, "the delete waits for the row the refresh holds"
        await refresher.commit()
    assert await disconnecting
    await world.assert_signed_out()


async def test_a_sign_in_that_lands_during_a_disconnect_is_not_left_half_ended(
    world: World,
) -> None:
    await world.sign_in(world.me)
    async with hold_agent_vault_lock(world.sessions, account_id=world.me, agent_id=_AGENT):
        disconnecting = asyncio.create_task(world.disconnect())
        async with asyncio.timeout(4):
            while await world.rows():  # its first step commits before it needs the lock
                await asyncio.sleep(0.01)
        await world.sign_in(world.me, without="vault")
    assert await disconnecting
    await world.assert_signed_out()


async def test_a_sign_in_that_lands_at_the_very_end_never_stays_unlisted(world: World) -> None:
    await world.sign_in(world.me)
    landed = False

    class SignInLands(AsyncSession):
        """Finishes a new sign-in just before the last delete, once the old token is gone."""

        async def execute(self, statement: Any, *args: Any, **kwargs: Any) -> Any:  # pyright: ignore[reportIncompatibleMethodOverride]
            nonlocal landed
            last = str(statement).startswith("DELETE FROM connector_tokens")
            if last and not landed and not await world.rows():
                landed = True
                await world.sign_in(world.me, without="vault")
            return await super().execute(statement, *args, **kwargs)

    lands: async_sessionmaker[AsyncSession] = async_sessionmaker(
        world.engine, class_=SignInLands, expire_on_commit=False
    )
    assert await world.disconnect(sessions=lands)
    assert await world.relay_key(world.me) == "own-at", "the new sign-in works"
    assert await world.listed() == [(_AGENT, SIGN_IN_URL)], "so the person can disconnect it"


async def test_a_vault_deleted_during_a_disconnect_counts_as_cleared(world: World) -> None:
    await world.sign_in(world.me)
    async with hold_agent_vault_lock(world.sessions, account_id=world.me, agent_id=_AGENT):
        disconnecting = asyncio.create_task(world.disconnect())
        async with asyncio.timeout(4):
            while not world.vaults.calls:  # it has listed the vaults, and waits for the lock
                await asyncio.sleep(0.01)
        world.vaults.vaults.clear()
        world.vaults.credentials.clear()
    assert await disconnecting
    await world.assert_signed_out()
