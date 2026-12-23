"""The chat tools that post a connection's key form and sign-in card: nobody is offered a form
they could not use. The rules are the core's; the cards are tested in the Discord adapter."""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.tools import connection_forms as forms
from daimon.adapters.mcp.tools import connections
from daimon.core.config import McpIdentitySettings
from daimon.core.connections.calls import NO_OWN_SIGN_IN, CallDeps
from daimon.core.connections.model import NOT_YOURS, Deps
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.stores import connections as store
from daimon.core.stores.domain import Role
from daimon.core.web_links import TenantLinks
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
URL = "https://docs.example.com/mcp"


@dataclass
class Scene:
    runtime: Any
    admin: AuthIdentity
    member: AuthIdentity


def _auth(tenant_id: uuid.UUID, account_id: uuid.UUID, user: str, *, admin: bool) -> AuthIdentity:
    return AuthIdentity(
        account_id=account_id,
        tenant_id=tenant_id,
        role=Role.ADMIN if admin else Role.USER,
        platform="discord",
        platform_user_id=user,
        external_id="g-1",
        is_admin=admin,
        is_platform_admin=admin,
    )


@pytest.fixture
async def scene(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> Scene:
    sessions = committing_sessionmaker
    async with sessions.begin() as session:
        tenant = await make_tenant(session)
        admin = await make_account(session, tenant=tenant)
        member = await make_account(session, tenant=tenant)
    deps = CallDeps(
        upstream=UpstreamDeps(
            sessions=sessions,
            fernet=make_fernet(),
            identity=McpIdentitySettings(),
            clock=lambda: NOW,
            wire=httpx.MockTransport(lambda _request: httpx.Response(500)),
        ),
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url="https://daimon.example.com",
        changes=Deps(
            sessions=sessions,
            client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
            fernet=make_fernet(),
            identity=McpIdentitySettings(),
            public_url=None,
            clock=lambda: NOW,
        ),
    )
    runtime = SimpleNamespace(session_factory=sessions, connections=deps, client=None)
    return Scene(
        runtime,
        _auth(tenant.id, admin.id, "1", admin=True),
        _auth(tenant.id, member.id, "2", admin=False),
    )


async def _shared_to_all(scene: Scene, sign_in: store.SignIn) -> str:
    async with scene.runtime.session_factory.begin() as session:
        conn = await store.create_connection(
            session,
            tenant_id=scene.admin.tenant_id,
            key="docs",
            name="Docs",
            url="https://docs.example.com/mcp",
            sign_in=sign_in,
            signed_server=None,
            added_by=scene.admin.account_id,
        )
        await store.add_share(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            audience="everyone",
            state="approved",
            requested_by=scene.admin.account_id,
        )
    return conn.key


async def test_someone_who_does_not_manage_a_connection_gets_no_key_form(scene: Scene) -> None:
    handle = await _shared_to_all(scene, "key")
    with pytest.raises(ToolError, match=NOT_YOURS):
        await forms.set_connection_key_impl(
            scene.runtime, scene.member, connection=handle, origin_context_id=None
        )


async def test_a_connection_with_another_sign_in_gets_no_sign_in_card(scene: Scene) -> None:
    handle = await _shared_to_all(scene, "key")
    with pytest.raises(ToolError, match=NO_OWN_SIGN_IN):
        await forms.sign_in_to_connection_impl(
            scene.runtime, scene.admin, connection=handle, sign_out=False, origin_context_id=None
        )


async def test_adding_a_shared_key_connection_leads_to_its_key_form_or_the_next_step(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    posted: list[str] = []

    async def post(*_args: object, conn: Any, **_kwargs: object) -> str:
        posted.append(conn.name)
        return "The form is below."

    monkeypatch.setattr(forms, "_post_form", post)
    monkeypatch.setattr(connections, "require_card_in", AsyncMock())  # each add was approved
    kwargs: dict[str, Any] = {"url": None, "signed_server": None}
    keyed = await forms.add_connection_impl(
        scene.runtime, scene.admin, name="Docs", sign_in="key", **{**kwargs, "url": URL}
    )
    plain = await forms.add_connection_impl(
        scene.runtime, scene.admin, name="Wiki", sign_in="none", **{**kwargs, "url": URL + "2"}
    )

    assert posted == ["Docs"], "only a shared key asks for a key"
    assert keyed.endswith("The form is below.") and "private form" not in plain

    async def refuse(*_args: object, **_kwargs: object) -> str:
        raise ToolError("Ask for this in your own conversation with me.")

    monkeypatch.setattr(forms, "_post_form", refuse)
    later = await forms.add_connection_impl(
        scene.runtime, scene.admin, name="Notes", sign_in="key", **{**kwargs, "url": URL + "3"}
    )
    assert "Notes is added." in later and "ask me to set its shared key" in later


async def _row(scene: Scene, sign_in: store.SignIn) -> store.ConnectionRow:
    handle = await _shared_to_all(scene, sign_in)
    async with scene.runtime.session_factory() as session:
        conn = await store.get_connection_by_key(
            session, tenant_id=scene.admin.tenant_id, key=handle
        )
    assert conn is not None
    return conn


def _web_turn(
    monkeypatch: pytest.MonkeyPatch, *, links: TenantLinks | None, helper_of: str | None = None
) -> list[str]:
    """A web chat turn: its origin is found, `links` is what the caller may open there, and
    a card (`_mint_and_post`) is recorded rather than posted."""
    posted: list[str] = []

    async def origin(*_args: object) -> Any:
        return SimpleNamespace(attended=True, helper_of=helper_of)

    async def found(*_args: object) -> TenantLinks | None:
        return links

    async def card(*_args: object, **_kwargs: object) -> None:
        posted.append("card")

    monkeypatch.setattr(forms, "get_web_turn_origin", origin)
    monkeypatch.setattr(forms, "tenant_links", found)
    monkeypatch.setattr(forms, "_mint_and_post", card)
    return posted


async def test_a_web_chat_gets_the_step_on_the_connections_page_not_a_card(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _row(scene, "key")
    links = TenantLinks(
        "https://app.example.com", conn.tenant_id, frozenset({"integrations"}), True
    )
    posted = _web_turn(monkeypatch, links=links)

    key = await forms.set_connection_key_impl(
        scene.runtime, scene.admin, connection=conn.key, origin_context_id="ctx"
    )

    assert posted == [], "the web app has no card to press here"
    assert (
        f"Docs under Connections in the web app (https://app.example.com/w/{conn.tenant_id}" in key
    )
    assert f"/integrations/mcp?connection={conn.id})" in key, "the link opens that connection"
    assert "Key row" in key and "never typed in chat" in key

    member = TenantLinks(
        "https://app.example.com", conn.tenant_id, frozenset({"integrations"}), False
    )
    assert member.connection(conn.id) is not None, "a member opens their connections too"
    off = TenantLinks("https://app.example.com", conn.tenant_id, frozenset({"agents"}), True)
    assert off.connection(conn.id) is None, "no link where the Integrations module is off"

    person = await _row_for(scene, "person")
    linked = await forms.sign_in_to_connection_impl(
        scene.runtime, scene.admin, connection=person, sign_out=False, origin_context_id="ctx"
    )
    assert posted == [] and "press Sign in on its Your sign-in row" in linked


async def _row_for(scene: Scene, sign_in: store.SignIn) -> str:
    async with scene.runtime.session_factory.begin() as session:
        conn = await store.create_connection(
            session,
            tenant_id=scene.admin.tenant_id,
            key="wiki",
            name="Wiki",
            url="https://wiki.example.com/mcp",
            sign_in=sign_in,
            signed_server=None,
            added_by=scene.admin.account_id,
        )
    return conn.key


async def test_a_web_chat_with_web_links_off_still_gets_the_step_without_a_link(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _row(scene, "key")
    posted = _web_turn(monkeypatch, links=None)

    text = await forms.set_connection_key_impl(
        scene.runtime, scene.admin, connection=conn.key, origin_context_id="ctx"
    )

    assert posted == []
    assert text.startswith("Tell the person to open Docs under Connections in the web app and ")
    assert "http" not in text


async def test_a_web_chat_that_is_a_helper_or_unattended_gets_no_step(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _row(scene, "key")
    _web_turn(monkeypatch, links=None, helper_of="parent")
    with pytest.raises(ToolError, match="helping another agent"):
        await forms.set_connection_key_impl(
            scene.runtime, scene.admin, connection=conn.key, origin_context_id="ctx"
        )

    async def unattended(*_args: object) -> Any:
        return SimpleNamespace(attended=False, helper_of=None)

    monkeypatch.setattr(forms, "get_web_turn_origin", unattended)
    with pytest.raises(ToolError, match="your own conversation"):
        await forms.set_connection_key_impl(
            scene.runtime, scene.admin, connection=conn.key, origin_context_id="ctx"
        )


async def test_a_chat_turn_still_gets_its_card(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    conn = await _row(scene, "key")
    posted = _web_turn(monkeypatch, links=None)

    async def no_web(*_args: object) -> None:
        return None

    async def chat_origin(*_args: object) -> Any:
        return SimpleNamespace(
            attended=True,
            helper_of=None,
            responder_ma_agent_id="ma_1",
            thread_id="t-1",
        )

    async def agent(*_args: object, **_kwargs: object) -> Any:
        return SimpleNamespace(id="ma_1", name="Analyst")

    monkeypatch.setattr(forms, "get_web_turn_origin", no_web)
    monkeypatch.setattr(forms, "require_turn_origin", chat_origin)
    monkeypatch.setattr(forms, "retrieve_agent", agent)
    monkeypatch.setattr(forms, "resource_scope", lambda **_: None)

    text = await forms.set_connection_key_impl(
        scene.runtime, scene.admin, connection=conn.key, origin_context_id="ctx"
    )

    assert posted == ["card"], "a chat turn posts the private form as before"
    assert "web app" not in text
