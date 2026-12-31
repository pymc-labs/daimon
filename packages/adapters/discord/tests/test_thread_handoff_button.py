"""The Hand over button on a thread whose channel now answers with another agent.

Driven through the real `HandOverButton.callback` against real Postgres and an
MA fake: a click explains that Daimon picks the agent and leaves the thread unchanged.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import replace
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.feedback_button import FeedbackButton
from daimon.adapters.discord.support_escalation import SupportEscalateButton
from daimon.adapters.discord.thread_handoff import (
    HandOverButton,
    build_custom_id,
    hand_over_controls,
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.discord_card import component_text
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, ScopeContext
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.thread_agent_bindings import get_binding
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_GUILD = "700000009"
_PARENT = 111111111111111111
_THREAD = 222222222222222222
_DEFAULT = DeploymentDefault(agent_name="daimon")


async def _seed(db_session: AsyncSession, *, policy: TenantAccessPolicy | None = None) -> Any:
    tenant = await make_tenant(db_session, platform="discord", workspace_id=_GUILD)
    # The channel now answers with research-bot.
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=str(_PARENT)),
        tenant_id=tenant.id,
        agent_name="research-bot",
    )
    if policy is not None:
        await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()
    return tenant


def _interaction(sessionmaker: async_sessionmaker[AsyncSession], tenant_id: Any) -> MagicMock:
    router = MARouter()
    router.add_agent(ma_agent(id="ag_research", name="research-bot", tenant_id=tenant_id))
    runtime = SimpleNamespace(
        anthropic=build_fake_anthropic(router.dispatch),
        sessionmaker=sessionmaker,
        turn_deps=replace(deps_for(None, None), deployment_default=_DEFAULT),
    )
    thread = MagicMock(spec=discord.Thread)
    thread.id = _THREAD
    thread.parent_id = _PARENT
    thread.send = AsyncMock()
    interaction = MagicMock()
    tasks: list[Any] = []
    interaction.client = SimpleNamespace(
        runtime=runtime, application_id=77, _spawn=tasks.append, on_message=AsyncMock(), tasks=tasks
    )
    interaction.id = 999999999999999999
    interaction.message.id = 456
    interaction.message.channel = thread
    interaction.message.add_reaction = AsyncMock()
    interaction.message.remove_reaction = AsyncMock()

    async def history(**kwargs: Any) -> AsyncIterator[Any]:
        yield SimpleNamespace(
            author=SimpleNamespace(id=42, bot=False), content="Please finish the analysis."
        )

    thread.history = history
    interaction.guild_id = int(_GUILD)
    interaction.channel = thread
    interaction.user = SimpleNamespace(id=42, mention="<@42>")
    interaction.response.defer = AsyncMock()
    interaction.response.send_message = AsyncMock()
    interaction.response.is_done = MagicMock(return_value=True)
    interaction.followup.send = AsyncMock()
    interaction.message.edit = AsyncMock()
    interaction.message.author.name = "Daimon"
    interaction.message.components = []  # a notice posted as an embed, before cards
    interaction.message.webhook_id = None
    interaction.message.application_id = None
    interaction.delete_original_response = AsyncMock()
    return interaction


@pytest.mark.parametrize("clicks", [1, 2])
async def test_a_switch_click_explains_the_rule_and_writes_nothing(
    clicks: int, db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await _seed(db_session)
    interaction = _interaction(db_session_factory, tenant.id)

    for _ in range(clicks):
        await HandOverButton(agent_id="ag_research").callback(interaction)

    assert interaction.followup.send.await_count == clicks
    for call in interaction.followup.send.await_args_list:
        assert call.kwargs["ephemeral"] is True
        assert "Daimon picks the agent now." in "".join(
            component_text(call.kwargs["view"].to_components())
        )
    interaction.message.edit.assert_not_awaited()
    interaction.channel.send.assert_not_awaited()
    interaction.client.on_message.assert_not_awaited()
    assert interaction.client.tasks == []
    async with db_session_factory() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=str(_PARENT),
            thread_id=str(_THREAD),
        )
        routed = await resolve(
            session,
            context=ScopeContext(
                tenant_id=tenant.id,
                channel_id=str(_PARENT),
                thread_id=str(_THREAD),
                platform="discord",
            ),
            default=_DEFAULT,
        )
    assert binding is None
    assert routed.agent_name == "research-bot"
    assert routed.thread_binding_kind is None


async def test_the_button_id_remains_distinct_until_the_button_is_removed() -> None:
    (row,) = hand_over_controls(agent_id="agent_011CSabc", agent_name="agent-b")
    (button,) = row.children
    custom_id = build_custom_id("agent_011CSabc")
    assert getattr(button, "custom_id", None) == custom_id
    assert HandOverButton.__discord_ui_compiled_template__.fullmatch(custom_id)
    for other in (FeedbackButton, SupportEscalateButton):
        assert other.__discord_ui_compiled_template__.fullmatch(custom_id) is None
