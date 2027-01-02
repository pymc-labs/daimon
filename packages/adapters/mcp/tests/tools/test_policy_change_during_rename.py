"""A chat tool's change of the access policy that meets an agent's rename is refused and keeps it."""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.confirmed_call import host_confirmed_call
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.provider_config import (
    _request_selfhosted_models_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.scope_settings import (
    _change_setting_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.policy_races import ASSISTANT, change_during_rename, stored_policy
from daimon.testing.sim.discord import DiscordAPI
from daimon.testing.sim.network import ProviderNetwork
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity, discord_turn_origin

GUILD, PERSON = "900000000000000777", "900000000000000778"
Call = Callable[[McpRuntime, AuthIdentity, str], Awaitable[object]]


async def _approvals_off(runtime: McpRuntime, auth: AuthIdentity, origin: str) -> object:
    return await _change_setting_impl(
        runtime, auth, key="approvals", tier="workspace", value="off", origin_context_id=origin
    )


async def _models(runtime: McpRuntime, auth: AuthIdentity, origin: str) -> object:
    preview = await _request_selfhosted_models_impl(
        runtime, auth, models=("gw/a",), origin_context_id=origin
    )
    return await _request_selfhosted_models_impl(
        runtime,
        auth,
        models=("gw/a",),
        expected_revision=preview.expected_revision,
        preview_digest=preview.preview_digest,
        origin_context_id=origin,
    )


@pytest.mark.parametrize("call", [_approvals_off, _models], ids=["approvals", "models"])
async def test_a_tool_s_change_that_starts_during_a_rename_is_refused_and_keeps_it(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    call: Call,
) -> None:
    before = TenantAccessPolicy(internal_role_ids=("222",))
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=GUILD)
        person = await make_account(session, tenant=tenant)
        await seed_access_policy(session, tenant_id=tenant.id, policy=before)
    settings = Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@h/db"},
            "anthropic": {"api_key": "test"},
            "discord": {"bot_token": "test"},
            "tool_safety": {"enabled": True},
        }
    )
    runtime = McpRuntime(
        session_factory=committing_sessionmaker,
        client=build_fake_anthropic(make_fake_ma_handler(FakeMAState())),
        settings=settings,
        deployment_default=DeploymentDefault(agent_name="daimon"),
    )
    approved = uuid.uuid4()
    auth = auth_identity(
        person.id,
        tenant.id,
        platform="discord",
        platform_user_id=PERSON,
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agt_daimon"),
        chat_session_id="test-session",
        confirmed_call_id=approved,
    )

    async def press(origin_id: str) -> object:
        host_confirmed_call.set(approved)  # the person pressed Approve; it ends with this task
        return await call(runtime, auth, origin_id)

    discord = DiscordAPI(guild=int(GUILD), owner=int(PERSON))
    async with discord_turn_origin(committing_sessionmaker, tenant, person) as origin:
        with ProviderNetwork({discord.host: discord}).installed():
            refused = await change_during_rename(
                committing_sessionmaker, tenant.id, lambda: press(str(origin.id))
            )

    kept = before.model_copy(update={"agent_rules": ASSISTANT})
    assert await stored_policy(committing_sessionmaker, tenant.id) == (kept, 3), refused
    assert isinstance(refused, ToolError), refused
    assert str(refused) == (
        "The access settings changed since you opened them. Open them again and make your "
        "change there. Nothing was changed."
    )
