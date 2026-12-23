"""A connection's shared key and a person's sign-in, from a card only the asker can use."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import structlog
from cryptography.fernet import Fernet
from daimon.adapters.discord.connection_forms import ConnectionKeyModal, start_sign_in_from_click
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.config import McpIdentitySettings
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import NOT_YOURS, Deps
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.connector_relay import ToolsCache
from daimon.core.credential_requests import CredentialRequestKind, mint_request_token
from daimon.core.github_credentials import build_multifernet, decrypt_token
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.notebooks._rate_limit import RateLimiter
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import connection_agent_people
from daimon.core.stores import connections as store
from daimon.core.stores.credential_requests import (
    create_credential_request,
    peek_credential_request,
)
from daimon.core.stores.domain import CredentialRequestRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.testing.factories import make_tenant
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    build_stub_anthropic,
    make_fake_ma_handler,
)
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_GUILD_ID = 111
_REQUESTER = 100000000000000001
_KEY = "connection-shared-key-sentinel-do-not-leak-" + "k" * 24
_URL = "https://docs.example.com/mcp"
_ROOT = "https://daimon.example.com"
_NOW = datetime(2030, 1, 1, tzinfo=UTC)


def _runtime(sessionmaker: async_sessionmaker[AsyncSession], fernet: Any) -> DiscordRuntime:
    changes = Deps(
        sessions=sessionmaker,
        client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
        fernet=fernet,
        identity=McpIdentitySettings(),
        public_url=None,
        clock=lambda: datetime.now(UTC),
    )
    connections = CallDeps(
        upstream=UpstreamDeps(
            sessions=sessionmaker,
            fernet=fernet,
            identity=McpIdentitySettings(),
            clock=lambda: datetime.now(UTC),
            wire=httpx.MockTransport(lambda _request: httpx.Response(500)),
        ),
        settings=make_settings(),
        tools=ToolsCache(),
        app_root_url=_ROOT,
        changes=changes,
    )
    return DiscordRuntime(
        settings=MagicMock(),
        anthropic=build_stub_anthropic(),
        sessionmaker=sessionmaker,
        notebook_rate_limiter=RateLimiter(max_requests=999),
        billing_config=None,
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        turn_deps=replace(deps_for(None, None), fernet=fernet),
        connections=connections,
    )


async def _seed(
    sessionmaker: async_sessionmaker[AsyncSession], *, kind: CredentialRequestKind
) -> tuple[CredentialRequestRow, uuid.UUID]:
    """A card for a connection its requester added; the connection's id."""
    async with sessionmaker() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=str(_GUILD_ID))
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant.id, platform="discord", external_id=str(_REQUESTER)
        )
        conn = await store.create_connection(
            session,
            tenant_id=tenant.id,
            key="docs",
            name="Docs",
            url=_URL,
            sign_in="key" if kind == "connection_key" else "person",
            signed_server=None,
            added_by=principal.account_id,
        )
        row = await create_credential_request(
            session,
            token=mint_request_token(),
            kind=kind,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-bound"),
            account_id=principal.account_id,
            target=conn.name,
            mcp_server_url=None,
            connection_id=conn.id,
            requester_platform_user_id=str(_REQUESTER),
            channel_id="333",
            platform="discord",
            parent_channel_id="222",
            origin_thread_id="333",
            posted_message_id="444",
            expires_at=_NOW + timedelta(days=36500),
            idempotency_key=uuid.uuid4(),
            target_ma_agent_id="agent-bound",
            target_name="analyst",
            requested_work=None,
        )
    return row, conn.id


def _interaction(user_id: int = _REQUESTER) -> MagicMock:
    interaction = MagicMock()
    interaction.guild_id = _GUILD_ID
    interaction.user.id = user_id
    interaction.type = discord.InteractionType.modal_submit
    interaction.message = None
    interaction.channel_id = 333
    interaction.channel = MagicMock(spec=discord.Thread)
    interaction.channel.parent_id = 222
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    card = interaction.client.get_partial_messageable.return_value.get_partial_message
    card.return_value.edit = AsyncMock()
    return interaction


def _shown(calls: list[Any]) -> str:
    """Every word and link in the views these calls sent or edited in."""
    items = [
        item
        for call in calls
        if isinstance(call.kwargs.get("view"), discord.ui.LayoutView)
        for item in call.kwargs["view"].walk_children()
    ]
    texts = [item.content for item in items if isinstance(item, discord.ui.TextDisplay)]
    links = [item.url for item in items if isinstance(item, discord.ui.Button) and item.url]
    return "\n".join([*texts, *map(str, links)])


def _public_card(interaction: MagicMock) -> str:
    card = interaction.client.get_partial_messageable.return_value.get_partial_message
    return _shown(card.return_value.edit.call_args_list)


async def test_a_submitted_key_is_stored_for_the_connection_and_shown_nowhere(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    row, conn_id = await _seed(db_session_factory, kind="connection_key")
    modal = ConnectionKeyModal(runtime=_runtime(db_session_factory, fernet), request_row=row)
    modal.key_input._value = _KEY  # pyright: ignore[reportPrivateUsage]
    interaction = _interaction()

    with structlog.testing.capture_logs() as logs:
        await modal.on_submit(interaction)

    async with db_session_factory() as session:
        conn = await store.get_connection(session, tenant_id=row.tenant_id, connection_id=conn_id)
        spent = await peek_credential_request(session, token=row.token)
    assert conn is not None and conn.key_ciphertext is not None
    assert decrypt_token(fernet, conn.key_ciphertext) == _KEY
    assert spent is not None and spent.used_at is not None and spent.outcome == "applied"
    said = _shown(interaction.followup.send.call_args_list) + _public_card(interaction)
    assert _KEY not in repr(logs) + said + repr(interaction.mock_calls)


async def test_someone_elses_press_stores_no_key(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    row, conn_id = await _seed(db_session_factory, kind="connection_key")
    modal = ConnectionKeyModal(runtime=_runtime(db_session_factory, fernet), request_row=row)
    modal.key_input._value = _KEY  # pyright: ignore[reportPrivateUsage]
    interaction = _interaction(user_id=_REQUESTER + 1)

    await modal.on_submit(interaction)

    async with db_session_factory() as session:
        conn = await store.get_connection(session, tenant_id=row.tenant_id, connection_id=conn_id)
        live = await peek_credential_request(session, token=row.token)
    assert conn is not None and conn.key_ciphertext is None
    assert live is not None and live.used_at is None, "the requester's card is still usable"
    assert _KEY not in _shown(interaction.followup.send.call_args_list)


async def test_a_requester_who_no_longer_manages_the_connection_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    row, conn_id = await _seed(db_session_factory, kind="connection_key")
    async with db_session_factory.begin() as session:
        await session.execute(text("UPDATE connections SET added_by = NULL"))
    modal = ConnectionKeyModal(runtime=_runtime(db_session_factory, fernet), request_row=row)
    modal.key_input._value = _KEY  # pyright: ignore[reportPrivateUsage]
    interaction = _interaction()

    await modal.on_submit(interaction)

    async with db_session_factory() as session:
        conn = await store.get_connection(session, tenant_id=row.tenant_id, connection_id=conn_id)
    assert conn is not None and conn.key_ciphertext is None
    assert NOT_YOURS in _shown(interaction.followup.send.call_args_list)


async def test_the_sign_in_press_answers_only_the_presser_with_a_link(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """And their press is their yes to the agent the card was for, where it was given one."""
    fernet = build_multifernet((Fernet.generate_key().decode(),))
    row, conn_id = await _seed(db_session_factory, kind="connection_sign_in")
    async with db_session_factory.begin() as session:
        await store.give_agent(
            session, tenant_id=row.tenant_id, connection_id=conn_id, agent_id="agent-bound",
            name="docs", given_by=None,
        )  # fmt: skip
    interaction = _interaction()
    interaction.type = discord.InteractionType.component
    interaction.message = MagicMock()
    interaction.message.id = 444

    await start_sign_in_from_click(
        interaction, runtime=_runtime(db_session_factory, fernet), row=row
    )

    sent = interaction.followup.send.call_args_list
    assert len(sent) == 1 and sent[0].kwargs["ephemeral"] is True
    link = next(line for line in _shown(sent).splitlines() if line.startswith(_ROOT))
    assert link not in _public_card(interaction), "the card everyone sees never holds the link"
    async with db_session_factory() as session:
        spent = await peek_credential_request(session, token=row.token)
        yes = await connection_agent_people.list_people(session, tenant_id=row.tenant_id)
    assert yes == {row.account_id}
    assert spent is not None and spent.used_at is not None
