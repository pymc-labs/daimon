"""A Discord private form for a pinned agent, asked for outside its channels, is refused
before it is consumed."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from daimon.adapters.discord.credential_origin import resolve_credential_target
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_pins import PIN_WRITE_REFUSAL
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import CredentialRequestRow
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _assert_notice_sent(send: Any, text: str) -> None:
    """The one call to `send` was a private card with exactly `text` and no embed."""
    (call,) = send.call_args_list
    assert "embed" not in call.kwargs and call.kwargs["ephemeral"] is True
    assert "\n".join(component_text(call.kwargs["view"].to_components())) == text


async def test_a_pinned_target_is_refused_before_the_form_is_consumed(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="guild-pin-form")
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={"acme-config": ("111",)}),
    )
    await db_session.commit()
    router = MARouter()
    router.add_agent_list(
        ma_agent(
            id="ag_acme", name="Acme", tenant_id=tenant.id, metadata={"daimon_name": "acme-config"}
        )
    )
    runtime = SimpleNamespace(
        anthropic=build_fake_anthropic(router.dispatch), sessionmaker=db_session_factory
    )
    now = datetime.now(UTC)
    row = CredentialRequestRow(
        token="tok",
        kind="env",
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_acme"),
        account_id=uuid.uuid4(),
        target="NOTES_TOKEN",
        mcp_server_url=None,
        requester_platform_user_id="42",
        channel_id="222",
        platform="discord",
        parent_channel_id="999",
        origin_thread_id="222",
        idempotency_key=uuid.uuid4(),
        target_name="old-name",
        created_at=now,
        expires_at=now + timedelta(minutes=30),
        used_at=None,
    )
    interaction = SimpleNamespace(
        user=SimpleNamespace(id=0),
        guild_id=None,
        message=None,
        response=SimpleNamespace(is_done=lambda: True),
        followup=SimpleNamespace(send=AsyncMock()),
    )

    target = await resolve_credential_target(
        interaction,  # type: ignore[arg-type]
        runtime=runtime,  # type: ignore[arg-type]
        row=row,
    )

    assert target is None
    _assert_notice_sent(interaction.followup.send, PIN_WRITE_REFUSAL)


@pytest.mark.parametrize(("channel", "inside"), [(222, True), (333, False)])
async def test_an_admin_form_for_a_private_channels_agent_works_only_from_inside_it(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    channel: int,
    inside: bool,
) -> None:
    """The click's own channel must be the form's channel; then the submitter is inside it."""
    from daimon.core.access_policy import AgentRule, ChannelRule
    from daimon.core.permissions import SEALED_REFUSAL
    from daimon.core.stores.accounts import set_role
    from daimon.core.stores.domain import Role
    from daimon.testing.factories import make_account, make_platform_principal

    tenant = await make_tenant(db_session, platform="discord", workspace_id="guild-seal-form")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, tenant=tenant, account=account, platform="discord", external_id="42"
    )
    await set_role(db_session, account.id, Role.ADMIN)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            channel_rules={"222": ChannelRule(readers="own", writers="own")},
            agent_rules={"acme-config": AgentRule(runs_in=("222",))},
        ),
    )
    await db_session.commit()
    router = MARouter()
    router.add_agent_list(
        ma_agent(
            id="ag_acme", name="Acme", tenant_id=tenant.id, metadata={"daimon_name": "acme-config"}
        )
    )
    runtime = SimpleNamespace(
        anthropic=build_fake_anthropic(router.dispatch), sessionmaker=db_session_factory
    )
    now = datetime.now(UTC)
    row = CredentialRequestRow(
        token="tok",
        kind="env",
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_acme"),
        account_id=account.id,
        target="NOTES_TOKEN",
        mcp_server_url=None,
        requester_platform_user_id="42",
        channel_id="222",
        platform="discord",
        parent_channel_id="222",
        origin_thread_id=None,
        idempotency_key=uuid.uuid4(),
        target_name="acme-config",
        created_at=now,
        expires_at=now + timedelta(minutes=30),
        used_at=None,
    )
    interaction = SimpleNamespace(
        user=SimpleNamespace(id=42),
        guild_id="guild-seal-form",
        channel_id=channel,
        channel=SimpleNamespace(),
        message=None,
        response=SimpleNamespace(is_done=lambda: True),
        followup=SimpleNamespace(send=AsyncMock()),
    )
    from daimon.adapters.discord.credential_origin import refuse_if_pinned_elsewhere

    agent = ma_agent(
        id="ag_acme", name="Acme", tenant_id=tenant.id, metadata={"daimon_name": "acme-config"}
    )
    refused = await refuse_if_pinned_elsewhere(
        interaction,  # type: ignore[arg-type]
        runtime=runtime,  # type: ignore[arg-type]
        row=row,
        agent=agent,
    )
    assert refused is not inside
    if not inside:
        _assert_notice_sent(interaction.followup.send, SEALED_REFUSAL)
