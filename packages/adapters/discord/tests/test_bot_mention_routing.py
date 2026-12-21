"""Tests for per-guild tenant resolution + the non-ready self-heal gate in DaimonBot.

- on_message derives tenant_id via derive_tenant_uuid + reads liveness via get_tenant_liveness,
  threading the per-message tenant_id into _orchestrate — guild A never sees guild B's tenant.
- The unified non-ready self-heal gate: an unprovisioned/archived guild triggers
  ensure_provisioning + replies "setting up"; a 'failed' guild spawns a background re-seed
  + replies "setting up" (the word "failed" is never user-visible); 'pending' replies
  "setting up"; only 'ready' proceeds to resolve_agent.
- The plain agent-resolve-miss path: MAResolverMissError on a ready guild collapses to the
  "out of date" notice — no retry, no per-user-active fallthrough.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import discord
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.config import ThreadNamingSettings
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_tenant_uuid as _derive_tenant_uuid
from daimon.core.ma_resolver import MAResolverMissError, new_resolver_cache
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.stores.tenants import (
    get_tenant_liveness,
    set_provision_status,
)
from daimon.core.turn.deps import build_turn_deps
from daimon.testing.builders import provision_workspace
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.settings_mock import mock_settings
from mux.testing.drivers.anthropic.ma_models import ma_session
from sqlalchemy import event
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.util import await_only

from .harness import make_bot


def _make_runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> DiscordRuntime:
    # runtime no longer carries tenant_id; on_message resolves it per-message.
    from decimal import Decimal

    settings = mock_settings()
    settings.mcp.public_url = None
    settings.defaults_root = MagicMock()
    settings.billing.markup = Decimal("1.0")
    settings.billing.signup_credit = Decimal("0")
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 100  # effectively uncapped in tests
    discord_settings.thread_open_notice_after_s = 3.0
    settings.discord = discord_settings
    settings.thread_naming = ThreadNamingSettings(enabled=False)
    anthropic = AsyncMock()
    anthropic.beta.agents.retrieve = AsyncMock(return_value=ma_agent())
    anthropic.beta.environments.retrieve = AsyncMock(return_value=ma_environment())
    resolver_cache = new_resolver_cache()
    deployment_default = DeploymentDefault()
    return discord_runtime(
        settings=settings,
        anthropic=anthropic,
        sessionmaker=sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        turn_deps=build_turn_deps(
            settings,
            anthropic,
            sessionmaker,
            deployment_default=deployment_default,
            resolver_cache=resolver_cache,
            billing_config=None,
        ),
    )


def _make_channel_message(
    *,
    content: str = "<@999> hello",
    guild_id: int = 123456,
    channel_id: int = 789,
    author_id: int = 111,
) -> discord.Message:
    message = MagicMock(spec=discord.Message)
    message.content = content
    message.author = MagicMock()
    message.author.bot = False
    message.author.id = author_id
    message.guild = MagicMock(spec=discord.Guild)
    message.guild.id = guild_id
    message.channel = MagicMock()
    message.channel.__class__ = discord.TextChannel
    message.channel.id = channel_id
    message.channel.send = AsyncMock()
    message.create_thread = AsyncMock()
    message.add_reaction = AsyncMock()
    message.attachments = []
    message.mentions = [SimpleNamespace(id=999)]
    return message


class TestAgentResolveMiss:
    """A miss on a ready guild collapses to the plain 'out of date' notice —
    no retry, no per-user-active fallthrough."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_non_user_active_miss_preserves_no_longer_exists_error(
        self,
        mock_resolve_config: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        """On a ready guild, an MAResolverMissError sends the plain 'out of date'
        notice — a single resolve_config call, no retry, no session/turn."""
        from daimon.core.defaults.provisioning import provision_tenant

        guild_id = "710000001"
        await provision_tenant(db_session_factory, platform="discord", workspace_id=guild_id)
        tenant_id = _derive_tenant_uuid(platform="discord", workspace_id=guild_id)

        mock_resolve_config.return_value = ResolvedConfig(
            agent_name="legacy-bot",
            agent_name_tier="tenant",
            environment_name="test-env",
            environment_name_tier="tenant",
        )
        mock_find_agent.side_effect = MAResolverMissError(
            kind="agent", tenant_id=tenant_id, daimon_tag="legacy-bot"
        )
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message(guild_id=int(guild_id))

        await bot.on_message(message)

        # No retry — resolve_config called exactly once.
        assert mock_resolve_config.call_count == 1, "agent-resolve miss must not trigger any retry"
        # No session created, no turn run — error path fired.
        mock_create_session.assert_not_called()
        mock_run_turn.assert_not_called()
        message.channel.send.assert_called_once()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
        sent_text: str = "\n".join(
            component_text(message.channel.send.call_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        assert sent_text == (
            "This channel's setup is out of date.\n\nAsk an admin to check `/agent-setup`."
        ), "should render the plain 'out of date' notice"


class TestPerMessageTenantResolution:
    """on_message resolves TenantContext per-guild and threads tenant_id into _orchestrate
    (per_message_tenant invariant). Only 'ready' guilds proceed."""

    @patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock)
    @patch("daimon.core.turn.run.run_turn", new_callable=AsyncMock)
    @patch("daimon.core.turn.prepare.create_session", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_on_message_resolves_tenant_per_guild(
        self,
        mock_resolve_config: AsyncMock,
        mock_create_session: AsyncMock,
        mock_run_turn: AsyncMock,
        mock_find_env: AsyncMock,
        mock_find_agent: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        from daimon.core.defaults.provisioning import provision_tenant

        guild_a = "700000001"
        guild_b = "700000002"
        await provision_tenant(db_session_factory, platform="discord", workspace_id=guild_a)
        await provision_tenant(db_session_factory, platform="discord", workspace_id=guild_b)
        tenant_a = _derive_tenant_uuid(platform="discord", workspace_id=guild_a)

        mock_resolve_config.return_value = ResolvedConfig(
            agent_name="ws-bot",
            agent_name_tier="tenant",
            environment_name="test-env",
            environment_name_tier="tenant",
        )
        mock_create_session.return_value = ma_session(id="sess-a")
        mock_find_agent.return_value = "ag_test"
        mock_find_env.return_value = "env_test"

        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message(guild_id=int(guild_a))
        mock_thread = MagicMock(spec=discord.Thread)
        mock_thread.id = 7001
        mock_thread.send = AsyncMock()
        message.create_thread.return_value = mock_thread  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        # The ScopeContext threaded into resolve_config carries guild A's tenant_id,
        # never guild B's.
        mock_resolve_config.assert_called_once()
        scope = mock_resolve_config.call_args.kwargs["context"]
        assert scope.tenant_id == tenant_a, "must thread guild A's derived tenant_id, not B's"

    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_on_message_pending_guild_sends_setting_up(
        self,
        mock_resolve_config: AsyncMock,
        db_session: AsyncSession,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:

        guild_id = "700000003"
        result = await provision_workspace(db_session_factory, guild_id)
        await set_provision_status(db_session_factory, tenant_id=result.tenant_id, status="pending")

        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        message = _make_channel_message(guild_id=int(guild_id))

        await bot.on_message(message)

        mock_resolve_config.assert_not_called()
        message.channel.send.assert_awaited_once()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
        sent_text: str = "\n".join(
            component_text(message.channel.send.await_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        assert "setting up" in sent_text.lower(), "pending guild must reply 'setting up'"  # pyright: ignore[reportUnknownMemberType]


class TestNonReadySelfHealGate:
    """failed/unprovisioned guilds self-heal (spawn a bg seed) and reply 'setting up';
    'failed' is never user-visible (provisioning_pending invariant)."""

    @patch("daimon.adapters.discord.bot.reconcile_tenant_defaults", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_on_message_failed_guild_self_heals_and_sends_setting_up(
        self,
        mock_resolve_config: AsyncMock,
        mock_reconcile: AsyncMock,
        db_clean: None,
        db_committing_engine: AsyncEngine,
    ) -> None:
        from daimon.core.defaults.report import ApplyReport

        db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        mock_reconcile.return_value = ApplyReport()
        guild_id = "700000004"
        result = await provision_workspace(db_session_factory, guild_id)
        await set_provision_status(db_session_factory, tenant_id=result.tenant_id, status="failed")

        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        # The follow-up post (✅/⚠️) is covered in test_on_guild_join; here the bare
        # MagicMock guild has no awaitable channel, so stub the post-back path.
        bot._post_to_guild = AsyncMock()  # type: ignore[method-assign]
        message = _make_channel_message(guild_id=int(guild_id))

        status_open: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        release_status = asyncio.Event()
        background: list[int] = []
        foreground: list[int] = []

        def observe(connection: Connection, _cursor: object, statement: str, *_: object) -> None:
            sql = " ".join(statement.split())
            driver_id = id(connection.connection.driver_connection)
            if sql.startswith("UPDATE tenants SET ") and "provision_status" in sql:
                assert connection.in_transaction()
                background.append(driver_id)
                assert not status_open.done()
                status_open.set_result(None)
                await_only(release_status.wait())
            elif sql.startswith("UPDATE discord_message_admissions SET ") and "handled" in sql:
                assert status_open.done() and not release_status.is_set()
                foreground.append(driver_id)
                release_status.set()

        async def wait_for_background_status(*, view: object) -> None:
            pending: set[asyncio.Future[None]] = {status_open}
            pending.update(bot._bg_tasks)  # pyright: ignore[reportPrivateUsage]
            while not status_open.done() and len(pending) > 1:
                _, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            assert status_open.done(), "the seed ended without writing provision_status"

        send = AsyncMock(side_effect=wait_for_background_status)
        engine = db_committing_engine.sync_engine
        event.listen(engine, "after_cursor_execute", observe)
        try:
            with patch.object(message.channel, "send", send):
                async with asyncio.timeout(4):
                    await bot.on_message(message)
        finally:
            release_status.set()
            try:
                async with asyncio.timeout(4):
                    await _drain_bg_tasks(bot)
            finally:
                event.remove(engine, "after_cursor_execute", observe)

        mock_resolve_config.assert_not_called()
        mock_reconcile.assert_awaited_once()
        assert len(background) == len(foreground) == 1
        assert background[0] != foreground[0], (
            "background provisioning and foreground admission need separate connections"
        )
        tenant = await get_tenant_liveness(db_session_factory, result.tenant_id)
        assert tenant is not None and tenant.provision_status == "ready"
        send.assert_awaited_once()
        assert send.await_args is not None
        sent_text = "\n".join(component_text(send.await_args.kwargs["view"].to_components()))
        assert "setting up" in sent_text.lower()
        assert "failed" not in sent_text.lower(), "'failed' must never be shown to the user"

    @patch("daimon.adapters.discord.bot.reconcile_tenant_defaults", new_callable=AsyncMock)
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_on_message_unprovisioned_guild_self_heals(
        self,
        mock_resolve_config: AsyncMock,
        mock_reconcile: AsyncMock,
        db_session: AsyncSession,
        db_committing_engine: AsyncEngine,
    ) -> None:
        from daimon.core.defaults.report import ApplyReport

        # Provisioning and admission can run concurrently; each task needs its
        # own connection rather than the test fixture's shared transaction.
        db_session_factory = async_sessionmaker(db_committing_engine, expire_on_commit=False)
        mock_reconcile.return_value = ApplyReport()
        guild_id = "700000005"  # NO tenant row — get_tenant_liveness returns None

        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        bot._post_to_guild = AsyncMock()  # type: ignore[method-assign]
        message = _make_channel_message(guild_id=int(guild_id))
        # discord.py resolves a guild message through its guild cache before
        # dispatch. Mirror that cache-before-dispatch state so this exercises
        # self-heal for a live guild; a post-remove stale message has no cache
        # entry and must not provision/unarchive the tenant.
        bot._connection._guilds[int(guild_id)] = message.guild  # pyright: ignore[reportPrivateUsage]
        assert bot.get_guild(int(guild_id)) is message.guild

        await bot.on_message(message)
        await _drain_bg_tasks(bot)

        # ensure_provisioning ran: a tenant row now exists, and a bg seed was spawned.
        tenant_id = _derive_tenant_uuid(platform="discord", workspace_id=guild_id)
        tr = await get_tenant_liveness(db_session_factory, tenant_id)
        assert tr is not None, "unprovisioned guild must be provisioned by the self-heal gate"
        mock_reconcile.assert_awaited()
        mock_resolve_config.assert_not_called()
        message.channel.send.assert_awaited_once()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]
        sent_text: str = "\n".join(
            component_text(message.channel.send.await_args.kwargs["view"].to_components())
        )  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType, reportUnknownVariableType]
        assert "setting up" in sent_text.lower()  # pyright: ignore[reportUnknownMemberType]


class TestEveryoneMentionIgnored:
    """@everyone / @here must NOT trigger the bot. discord.py's user.mentioned_in
    returns True for any mass ping (it short-circuits on message.mention_everyone);
    on_message gates on message.mentions instead, which excludes @everyone/@here."""

    @patch("daimon.adapters.discord.bot.derive_tenant_uuid")
    @patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock)
    async def test_on_message_everyone_ping_is_ignored(
        self,
        mock_resolve_config: AsyncMock,
        mock_derive_tenant: MagicMock,
        db_session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        # The workflow-ask check resolves the tenant for every guild message, so the
        # patch hands it a real id; the turn gate is what must stay shut.
        mock_derive_tenant.return_value = _derive_tenant_uuid(platform="discord", workspace_id="1")
        runtime = _make_runtime(db_session_factory)
        bot = make_bot(runtime)
        # @everyone ping: discord populates mention_everyone but the bot is NOT in
        # message.mentions. mentioned_in would still return True, so assert we don't
        # rely on it.
        bot._connection.user.mentioned_in = MagicMock(return_value=True)  # pyright: ignore[reportPrivateUsage]
        message = _make_channel_message(content="@everyone heads up")
        message.mentions = []  # pyright: ignore[reportAttributeAccessIssue]
        message.mention_everyone = True  # pyright: ignore[reportAttributeAccessIssue]

        await bot.on_message(message)

        mock_resolve_config.assert_not_called(), "@everyone must not start a turn"  # pyright: ignore[reportUnusedExpression]
        message.create_thread.assert_not_awaited()  # pyright: ignore[reportAttributeAccessIssue, reportUnknownMemberType]


async def _drain_bg_tasks(bot: DaimonBot) -> None:
    while bot._bg_tasks:  # pyright: ignore[reportPrivateUsage]
        await asyncio.gather(*list(bot._bg_tasks))  # pyright: ignore[reportPrivateUsage]
