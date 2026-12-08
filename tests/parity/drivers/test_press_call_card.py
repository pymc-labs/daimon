"""`DiscordDriver.press_call_card`: a press on a posted call card, through Discord's transport.

The card is posted by the MCP process's own poster and pressed through the real button
handler, both over the driver's transport stub, on real Postgres.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from daimon.adapters.discord.posted_controls.host_call import NOT_YOURS
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._own_card import post_own_card
from daimon.core import host_calls
from daimon.core.config import AnthropicSettings, DatabaseSettings, DiscordSettings, Settings
from daimon.core.continuity.wakes import WakeBell
from daimon.core.described.presentation import presentation_for
from daimon.core.described.table import TABLE
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.posted_controls import PostedCard
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import host_call_cards
from daimon.core.stores.domain import Role
from daimon.core.stores.turn_origins import create_origin
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .discord_driver import DiscordDriver

GUILD = "4400000000000001"
CHANNEL = "4400000000000002"
THREAD = "4400000000000003"
ASKER = "4400000000000004"
SOMEONE_ELSE = "4400000000000005"
AGENT = "agent_press"
NOTEBOOK = {"what": "notebook", "slug": "q3-forecast"}


async def _rang(bell: WakeBell) -> bool:
    """Whether `bell` was rung, read without waiting: a ring returns at once."""
    try:
        async with asyncio.timeout(0):
            await bell.wait(60)
    except TimeoutError:
        return False
    return True


async def _posted_owner_card(
    sessions: async_sessionmaker[AsyncSession], driver: DiscordDriver
) -> tuple[uuid.UUID, uuid.UUID]:
    """A notebook card on the owner's rule, posted into the thread as the gate posts it."""
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=GUILD)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id=ASKER, tenant=tenant, account=account
        )
        origin = await create_origin(
            session, tenant_id=tenant.id, account_id=account.id, platform="discord",
            parent_channel_id=CHANNEL, thread_id=THREAD, responder_ma_agent_id=AGENT,
            responder_name="Researcher", configuration_target_ma_agent_id=None,
            configuration_target_name=None, role=Role.USER,
            expires_at=now + timedelta(hours=1), now=now, sender_foreign=False,
            shared_channel=False, chat_session_id="grant-press",
        )  # fmt: skip
        created = await host_call_cards.create_card(
            session, tenant_id=tenant.id, origin_id=origin.id, requester_account_id=account.id,
            requester_platform_user_id=ASKER, platform="discord", channel_id=CHANNEL,
            thread_id=THREAD, executing_agent_id=derive_agent_uuid(
                tenant_id=tenant.id, ma_agent_id=AGENT
            ), executing_ma_agent_id=AGENT, agent_name="Researcher", tool_name="publish",
            args_digest="d", reference={
                "route": "daimon", "args": NOTEBOOK, "digest": 2, "part": "notebook",
                "revision": TABLE["publish"].revision, "rule": "owner", "off_switch": None,
            }, expires_at=now + timedelta(minutes=10),
        )  # fmt: skip
    assert created is not None
    runtime = McpRuntime(
        session_factory=sessions,
        client=build_fake_anthropic(MARouter().dispatch),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://press/press")),
            anthropic=AnthropicSettings(api_key=SecretStr("press")),
            discord=DiscordSettings(bot_token=SecretStr("press-bot-token")),
        ),
        deployment_default=DeploymentDefault(),
    )
    auth = AuthIdentity(
        account_id=account.id, tenant_id=tenant.id, role=Role.USER, platform="discord",
        external_id=GUILD, platform_user_id=ASKER, audience_mode="off",
    )  # fmt: skip

    async def post(card: PostedCard) -> str:
        return await post_own_card(runtime, auth, origin=origin, card=card)

    with driver.serve_call_cards(guild_id=GUILD, channel_id=THREAD, user_id=ASKER):
        assert await host_calls.post_call_card(
            sessions,
            created.row,
            post=post,
            presentation=presentation_for("publish", "notebook"),
        )
    return tenant.id, created.row.id


async def test_a_wrong_persons_press_leaves_the_card(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Someone else's Approve is answered only to them: the card, its buttons and the
    call are as posted, and the bell stays quiet. The asker's own press then closes it."""
    driver = DiscordDriver()
    tenant_id, card_id = await _posted_owner_card(db_session_factory, driver)
    [posted] = driver.captured_cards()
    assert posted.button_labels == ("Approve", "Deny"), posted

    after = await driver.press_call_card(
        sessionmaker=db_session_factory, card_id=card_id, action="approve", user_id=SOMEONE_ELSE
    )

    assert after == posted, "the card is left as it was"
    assert driver.private_replies() == [NOT_YOURS], "only the presser hears why"
    assert not await _rang(driver.wake_bell), "nothing was queued to wake"
    async with db_session_factory() as session:
        rows = await host_call_cards.list_cards(session, tenant_id=tenant_id)
    assert [row.status for row in rows] == ["pending"], "the call still waits"

    closed = await driver.press_call_card(
        sessionmaker=db_session_factory, card_id=card_id, action="approve", user_id=ASKER
    )

    assert (closed.headline, closed.button_labels) == ("✅ Approved. It runs in a moment.", ())
    assert await _rang(driver.wake_bell), "the asker's press rings this process's bell"
