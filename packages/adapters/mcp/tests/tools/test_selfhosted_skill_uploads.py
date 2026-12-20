"""A skill added from chat on a self-hosted channel lands in Daimon's catalog, not Anthropic's."""

from __future__ import annotations

import dataclasses
from typing import Any, cast

import pytest
from daimon.adapters.mcp.tools.skill_uploads import (
    _add_skill_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.mux_backend import resource_scope
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_skill_uploads import _MD, ROOM, _cards_off_turn, _reply, _world

_LOCAL = BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")


def _no_host(**_: object) -> object:
    pytest.fail("the OpenAI resource host served a self-hosted channel")


async def test_a_chat_add_on_a_self_hosted_channel_pins_a_stored_skill(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    world = await _world(db_session_factory)
    world.state.agents.clear()
    scope = resource_scope(tenant_id=str(world.tenant_id), account_id=str(world.account_id))
    agents = SelfHostedAgents(db_session_factory)
    record = await agents.create(
        scope,
        AgentSpec(
            name="helper",
            model=ModelRef(provider="selfhosted", id="gpt-6-luna"),
            metadata={"daimon_account": str(world.account_id)},
        ),
        key="create",
    )
    async with world.runtime.session_factory.begin() as session:
        await set_channel_backend(session, channel_ref(world.tenant_id, "discord", ROOM), _LOCAL)
    # An operator with an OpenAI deployment: its host must not take a self-hosted channel.
    world.runtime = dataclasses.replace(world.runtime, resource_hosts=cast(Any, _no_host))
    auth, origin = await _cards_off_turn(world)

    preview = await _add_skill_impl(
        world.runtime,
        auth,
        agent_name="helper",
        expected_ma_agent_id=record.ref.id,
        skill_md=_MD,
        origin_context_id=origin,
    )
    async with _reply(world, auth, "yes") as reply:
        added = await _add_skill_impl(
            world.runtime,
            auth,
            agent_name="helper",
            expected_ma_agent_id=record.ref.id,
            skill_md=_MD,
            origin_context_id=reply,
            content_hash=preview.preview.content_hash,
        )

    assert added.status == "added" and added.added is not None
    assert world.created == [] and world.published == [], "nothing reached the Anthropic skills"
    pinned = (await agents.retrieve(scope, record.ref)).spec.skills or ()
    assert [pin.id for pin in pinned] == [added.added.skill_id]
