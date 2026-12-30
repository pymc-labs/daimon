"""Executable record that a multi-step form (`post_wizard`) is not posted in a Discord DM.

A form's answers start a turn in the thread it stands in, which a direct message does not
have. One person is asked there, so the agent asks in its reply and reads the answer as the
next message. Before a form is posted in a DM, its presses must run there
(`daimon.adapters.discord.wizard`) and its answers start the DM's next turn; then replace this.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.wizard import (
    _post_wizard_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import create_origin
from daimon.core.wizard.spec import Step, StepKind
from daimon.testing.factories import make_platform_principal, make_tenant
from fastmcp.exceptions import ToolError
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("named", ["the chat", "its scope"])
async def test_a_direct_message_takes_no_form_and_says_to_ask_in_the_reply(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], named: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="111")
    maya = await make_platform_principal(
        db_session, platform="discord", external_id="42", tenant=tenant
    )
    now = datetime.now(UTC)
    origin = await create_origin(
        db_session, tenant_id=tenant.id, account_id=maya.account_id, platform="discord",
        parent_channel_id="333", thread_id=f"dm:{uuid.uuid4()}", responder_ma_agent_id="agent_x",
        responder_name="Researcher", configuration_target_ma_agent_id=None,
        configuration_target_name=None, role=Role.USER, sender_foreign=False,
        shared_channel=False, expires_at=now + timedelta(minutes=10), now=now,
        chat_session_id="session-1",
    )  # fmt: skip
    await db_session.commit()
    auth = AuthIdentity(
        account_id=maya.account_id, tenant_id=tenant.id, role=Role.USER, platform="discord",
        external_id="111", platform_user_id="42", chat_session_id="session-1",
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_x"),
    )  # fmt: skip
    # No bot token: a form that got as far as Discord would fail with other words.
    runtime = McpRuntime(
        session_factory=db_session_factory,
        client=MagicMock(),
        settings=Settings(
            database=DatabaseSettings(url="postgresql+asyncpg://x/y"),  # pyright: ignore[reportArgumentType]
            anthropic=AnthropicSettings(api_key=SecretStr("k")),
        ),
        deployment_default=DeploymentDefault(),
    )

    with pytest.raises(ToolError) as refused:
        await _post_wizard_impl(
            runtime,
            auth,
            prompt="One question",
            steps=[Step(question="Which quarter?", kind=StepKind.TEXT)],
            channel_id=origin.parent_channel_id if named == "the chat" else origin.thread_id,
        )
    assert str(refused.value) == (
        "Forms don't work in a direct message. Ask your questions in your reply instead."
    ), "the agent is told what to do instead"
