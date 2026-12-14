"""The built-in integrations' rig: their tools on a server of their own, a key home in
miniature, and a vendor fake at the HTTP boundary.

Every request a test did not fake fails, so no test here reaches a vendor. The rig's tools
run with the workspace's `builtin_integrations` and `spaces` switches On and the key home
answering; a test turns them back to prove what each check stops.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Mapping
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools import integrations
from daimon.adapters.mcp.tools.integrations import _host, _vendor
from daimon.core import key_home, space_access
from daimon.core.call_place import CallPlace
from daimon.core.key_home import KeyAsk, KeyHome, NoKey, SavedKey
from daimon.core.stores import space_keys
from daimon.core.stores.agent_tool_rules import AgentToolRule
from daimon.core.stores.domain import FeatureTarget, Role
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.spaces import workspace_space_id
from daimon.core.stores.tenants import delete_tenant, get_tenant
from daimon.testing.factories import make_account, make_tenant, make_workspace_space
from fastmcp import Client, FastMCP
from fastmcp.server.middleware import CallNext, Middleware, MiddlewareContext
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

PERSON = uuid.uuid4()


class Vendor:
    """A vendor's API: records each request, answers with `reply` (a response, an
    exception, or a function of the request) or with `default`."""

    def __init__(self, host: str, default: Callable[[httpx.Request], httpx.Response]) -> None:
        self.host = host
        self.default = default
        self.calls: list[httpx.Request] = []
        self.reply: httpx.Response | Exception | None = None

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.host == self.host, f"a call to {request.url.host}"
        self.calls.append(request)
        if isinstance(self.reply, Exception):
            raise self.reply
        return self.reply if self.reply is not None else self.default(request)

    def params(self) -> dict[str, str]:
        return dict(self.calls[-1].url.params)

    def body(self) -> dict[str, Any]:
        return json.loads(self.calls[-1].content)


def _unfaked(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a test reached {request.url.host}, which it did not fake")


@pytest.fixture(autouse=True)
def no_vendor(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(_unfaked))
    yield


def fake_vendor(
    monkeypatch: pytest.MonkeyPatch, host: str, default: Callable[[httpx.Request], httpx.Response]
) -> Vendor:
    vendor = Vendor(host, default)
    monkeypatch.setattr(_vendor, "TRANSPORT", httpx.MockTransport(vendor))
    return vendor


@dataclass
class Home:
    """A key home in miniature: one key per integration, whoever asks; records each ask
    and each replacement."""

    keys: dict[str, SavedKey | NoKey] = field(default_factory=dict[str, SavedKey | NoKey])
    asks: list[tuple[KeyAsk, str]] = field(default_factory=list[tuple[KeyAsk, str]])
    replaced: list[str] = field(default_factory=list[str])

    async def saved_integrations(self, session: AsyncSession, ask: KeyAsk) -> frozenset[str]:
        return frozenset(k for k, v in self.keys.items() if isinstance(v, SavedKey))

    async def saved_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str
    ) -> SavedKey | NoKey:
        self.asks.append((ask, integration))
        return self.keys.get(integration, NoKey())

    async def replace_key(
        self, session: AsyncSession, ask: KeyAsk, integration: str, old: SavedKey,
        values: Mapping[str, Any],
    ) -> bool:  # fmt: skip
        """Writes `values` only over the copy `old` read, as the real home does."""
        if self.keys.get(integration) != old:
            return False
        self.keys[integration] = SavedKey(dict(values), old.whose, f"{old.version}+")
        self.replaced.append(integration)
        return True

    async def credential_urls(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[uuid.UUID, object]
    ) -> dict[uuid.UUID, frozenset[str]]:
        return {}

    async def tool_rules(
        self, session: AsyncSession, tenant_id: uuid.UUID, agents: Mapping[str, str]
    ) -> list[AgentToolRule]:
        return []


def after_reads(
    monkeypatch: pytest.MonkeyPatch, home: Home, integration: str, reads: int, *,
    failing: bool = False,
) -> None:  # fmt: skip
    """After the home has given `integration`'s key `reads` times, an admin removes it (the
    next read finds none), or, `failing`, the next read fails as a database failing for a
    moment does."""
    real = home.saved_key

    async def saved_key(session: AsyncSession, ask: KeyAsk, name: str) -> SavedKey | NoKey:
        if name == integration and sum(1 for _, n in home.asks if n == name) >= reads:
            if failing:
                raise OSError("the database is restarting")
            home.keys.pop(name, None)
        return await real(session, ask, name)

    monkeypatch.setattr(home, "saved_key", saved_key)


class _As(Middleware):
    """Stands in for the identity middleware: one identity on every request."""

    def __init__(self, rig: Rig) -> None:
        self._rig = rig

    async def on_request(self, context: MiddlewareContext, call_next: CallNext) -> object:
        assert context.fastmcp_context is not None
        await context.fastmcp_context.set_state("auth", self._rig.auth, serializable=False)
        return await call_next(context)


@dataclass
class Rig:
    sessions: async_sessionmaker[AsyncSession]
    tenant_id: uuid.UUID
    home: Home
    """The miniature key home; unused where the rig reads the real one (`home_rig`)."""
    mcp: FastMCP
    runtime: McpRuntime
    auth: AuthIdentity
    place: CallPlace
    gaps: list[str] = field(default_factory=list[str])
    """The tools whose card proof was asked (`session_card_gap`)."""
    card: bool = True
    """Whether the conversation shows the card for this call."""

    async def call(self, tool: str, arguments: dict[str, Any]) -> dict[str, Any]:
        async with Client(self.mcp) as client:
            result = await client.call_tool(tool, arguments)
        assert result.structured_content is not None
        return result.structured_content

    async def switch(self, key: str, value: str) -> None:
        async with self.sessions() as session, session.begin():
            await set_feature_value(
                session,
                tenant_id=self.tenant_id,
                target=FeatureTarget("workspace"),
                key=key,
                value=value,
                set_by=None,
                surface="cli",
            )


def room_place(tenant_id: uuid.UUID, **fields: Any) -> CallPlace:
    """A chat turn in a shared room, for `PERSON`."""
    base: dict[str, Any] = {
        "tenant_id": tenant_id,
        "entry": "turn",
        "platform": "discord",
        "kind": "channel",
        "person": PERSON,
        "asker_user_id": "u-ana",
        "room_id": "C1",
        "attended": True,
    }
    return CallPlace(**(base | fields))


async def save_key(rig: Rig, integration: str, values: Mapping[str, Any]) -> None:
    """`integration`'s key saved for everyone in the workspace's Space (`home_rig`)."""
    async with rig.sessions() as session, session.begin():
        await space_keys.save_shared_key(
            session,
            tenant_id=rig.tenant_id,
            space_id=workspace_space_id(rig.tenant_id),
            integration=integration,
            values=values,
        )


async def remove_key(rig: Rig, integration: str) -> None:
    """Every saved copy of `integration`'s key removed, as an admin disconnecting it leaves
    the store (`home_rig`)."""
    async with rig.sessions() as session, session.begin():
        await session.execute(
            text(
                "DELETE FROM agent_mcp_credentials WHERE tenant_id = :tenant "
                "AND mcp_server_url = :target"
            ),
            {"tenant": rig.tenant_id, "target": space_keys.integration_target(integration)},
        )


async def save_sign_in(rig: Rig, integration: str, values: Mapping[str, Any]) -> uuid.UUID:
    """A person's own sign-in to `integration` in the workspace's Space (`home_rig`), for an
    account made for them; the account's id."""
    async with rig.sessions() as session, session.begin():
        tenant = await get_tenant(session, rig.tenant_id)
        account = (await make_account(session, tenant=tenant)).id
        await space_keys.save_own_sign_in(
            session,
            tenant_id=rig.tenant_id,
            space_id=workspace_space_id(rig.tenant_id),
            account_id=account,
            integration=integration,
            values=values,
        )
    return account


async def saved_values(rig: Rig, integration: str) -> Mapping[str, Any] | None:
    """The values the key home gives the rig's place now."""
    async with rig.sessions() as session:
        found = await key_home.saved_key(session, rig.place, integration)
    return found.values if isinstance(found, SavedKey) else None


async def _rig(
    sessions: async_sessionmaker[AsyncSession],
    tenant: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
    real: KeyHome | None = None,
) -> Rig:
    home = Home()
    monkeypatch.setattr(space_access, "KEY_HOME", real or home)
    mcp = FastMCP("integrations")
    runtime = cast(McpRuntime, SimpleNamespace(session_factory=sessions))
    auth = AuthIdentity(
        account_id=PERSON,
        tenant_id=tenant,
        role=Role.USER,
        platform="discord",
        platform_user_id="u-ana",
        chat_session_id="s1",
        chat_agent_id=uuid.uuid4(),
    )
    built = Rig(sessions, tenant, home, mcp, runtime, auth, room_place(tenant))
    mcp.add_middleware(_As(built))
    integrations.register_tools(mcp, runtime)

    async def place(_runtime: object, _auth: AuthIdentity) -> CallPlace:
        return built.place

    async def no_origin(_runtime: object, _auth: AuthIdentity) -> None:
        return None

    async def gap(_runtime: object, _auth: AuthIdentity, _origin: object, *, tool_name: str) -> str | None:  # fmt: skip
        built.gaps.append(tool_name)
        return None if built.card else "session_not_gated"

    monkeypatch.setattr(_host, "call_place", place)
    monkeypatch.setattr(_host, "get_session_turn_origin", no_origin)
    monkeypatch.setattr(_host, "session_card_gap", gap)
    for key in ("builtin_integrations", "spaces"):
        await built.switch(key, "on")
    return built


@pytest.fixture
async def rig(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> Rig:
    tenant = (await make_tenant(db_session)).id
    await db_session.commit()
    return await _rig(db_session_factory, tenant, monkeypatch)


@pytest.fixture
async def home_rig(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[Rig]:
    """The rig with the key home Daimon runs with (`space_access.SpaceKeyHome`): keys saved
    through `stores.space_keys` (`save_key`, `save_sign_in`) and reached through the place's
    Spaces decision. The workspace names no Space, so its one Space is open everywhere. The
    decision reads in transactions of its own, so this rig commits, and deletes its
    workspace after."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as session, session.begin():
        tenant = (await make_tenant(session)).id
        await make_workspace_space(session, tenant_id=tenant)
    yield await _rig(sessions, tenant, monkeypatch, space_access.SpaceKeyHome())
    async with sessions() as session, session.begin():
        await delete_tenant(session, tenant_id=tenant)
