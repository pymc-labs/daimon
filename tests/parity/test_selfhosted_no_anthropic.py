"""Self-hosted threads never consult an Anthropic client: participation, side calls, timers."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Coroutine
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.discord.thread_participation import ThreadParticipant
from daimon.adapters.teams.identity import TeamsInbound
from daimon.adapters.teams.participation import TeamsParticipation
from daimon.adapters.teams.thread_reader import ThreadReader
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import ThreadParticipationSettings
from daimon.core.discord_card import component_text
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.participation_gates import ParticipationGates
from daimon.core.scope import DeploymentDefault
from daimon.core.scope_cascade import CascadeMode
from daimon.core.stores import mux_state
from daimon.core.thread_participation import ClassifierMessage
from daimon.testing.db import (  # noqa: F401
    db_clean,
    db_engine,
    db_schema,
)
from daimon.testing.db import (
    db_session as db_session,
)
from daimon.testing.db import (
    db_session_factory as db_session_factory,
)
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ThreadRef
from mux.contracts.resources import ProviderBinding
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


class NoAnthropic:
    def __getattribute__(self, name: str) -> object:
        raise AssertionError(f"selfhosted flow accessed Anthropic.{name}")


@pytest.mark.parametrize("switched", [False, True], ids=["current", "retained_after_switch"])
async def test_selfhosted_discord_and_teams_followed_threads_stay_mention_only(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], switched: bool
) -> None:
    client = cast(AsyncAnthropic, NoAnthropic())
    settings = ThreadParticipationSettings(mode=CascadeMode.ON, quiet_seconds=0.01)
    tenants = {}
    for platform in ("discord", "teams"):
        tenant = await make_tenant(db_session, platform=platform, workspace_id=platform)
        tenants[platform] = tenant
        channel = channel_ref(tenant.id, platform, "4200")
        original = await set_channel_backend(
            db_session,
            channel,
            BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna"),
        )
        if switched:
            account = await make_account(db_session, tenant=tenant)
            await make_platform_principal(
                db_session,
                platform=platform,
                external_id="2" if platform == "discord" else "user",
                tenant=tenant,
                account=account,
            )
            await mux_state.put_binding(
                db_session,
                ProviderBinding(
                    id=f"{platform}-selfhosted",
                    thread=ThreadRef(
                        channel=channel, thread_id="4242" if platform == "discord" else "thread"
                    ),
                    provider=original.backend,
                    profile=original.profile,
                    native_refs={},
                    generation=1,
                    config_revision=original.local,
                    legacy_account_id=str(account.id),
                ),
                expected_generation=0,
            )
            await set_channel_backend(db_session, channel, BackendConfig())
    await db_session.commit()

    participant = ThreadParticipant(
        settings=settings,
        sessionmaker=db_session_factory,
        anthropic=client,
        bot_user_id=999,
        bot_display_name="Daimon",
        markup=Decimal("1"),
        deployment_default=DeploymentDefault(),
    )
    thread = MagicMock(spec=discord.Thread)
    thread.id, thread.parent_id = 4242, 4200
    thread.history = MagicMock(side_effect=AssertionError("history must not be read"))
    message = cast(
        discord.Message,
        SimpleNamespace(id=1, author=SimpleNamespace(id=2, display_name="user"), content="private"),
    )
    assert not await participant.should_respond(
        thread,
        [message],
        trigger=message,
        tenant_id=tenants["discord"].id,
        resolved=ResolvedFeature("participation", "on", "deployment"),
    )

    gates = ParticipationGates(
        platform="teams",
        settings=settings,
        sessionmaker=db_session_factory,
        anthropic=client,
        bot_display_name="Daimon",
        markup=Decimal("1"),
        deployment_default=DeploymentDefault(),
    )
    tasks: list[asyncio.Task[None]] = []

    def spawn(coro: Coroutine[Any, Any, None], *, name: str) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name=name)
        tasks.append(task)
        return task

    fire = AsyncMock()
    reader = MagicMock(spec=ThreadReader)
    reader.read_window = AsyncMock(side_effect=AssertionError("history must not be read"))
    teams = TeamsParticipation(
        gates=gates,
        settings=settings,
        reader=reader,
        spawn=spawn,
        fire=fire,
        is_busy=lambda _: False,
    )
    inbound = TeamsInbound(
        kind="channel",
        entra_tenant_id="tenant",
        user_id="user",
        conversation_id="thread",
        channel_id="4200",
        activity_id="1",
        text="private",
        service_url=None,
        unprompted=True,
    )
    await teams.observe(inbound, tenants["teams"].id, admitted=AsyncMock(return_value=inbound))
    await asyncio.gather(*tasks)
    reader.read_window.assert_not_awaited()
    fire.assert_not_awaited()


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("ready", [False, True], ids=["runtime_unavailable", "runtime_ready"])
async def test_selfhosted_timer_dispatch_never_resolves_at_anthropic(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    platform: str,
    ready: bool,
) -> None:
    from datetime import UTC, datetime, timedelta
    from uuid import uuid4

    from daimon.adapters.discord.continuation_dispatch import (
        dispatch_pending_continuations as discord_dispatch,
    )
    from daimon.adapters.slack.continuation_dispatch import (
        dispatch_pending_continuations as slack_dispatch,
    )
    from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic_allowed
    from daimon.core.continuity.continuation import ContinuationRequest
    from daimon.core.continuity.dispatch import dispatch_pending_continuations as core_dispatch
    from daimon.core.continuity.wakes import enqueue_wake
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.core.stores.task_continuations import get_continuation
    from daimon.testing.factories import make_account
    from mux.contracts.ids import ModelRef, Scope
    from mux.contracts.resources import AgentSpec

    tenant = await make_tenant(db_session, platform=platform)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    scope = Scope(
        tenant_id=str(tenant.id),
        account_id=str(account.id),
        principal_id="test",
        authorization_id="test",
    )
    target = await SelfHostedAgents(db_session_factory).create(
        scope,
        AgentSpec(name="timer-agent", model=ModelRef(provider="selfhosted", id="gpt-6-luna")),
        key="timer-target",
    )
    monkeypatch.setattr(
        "daimon.core.turn.runtimes.hosted_backend", lambda _: object() if ready else None
    )
    now = datetime.now(UTC)
    request = ContinuationRequest(
        tenant_id=tenant.id,
        platform=platform,
        parent_channel_id="4200",
        thread_id="4242",
        requester_account_id=account.id,
        requester_external_user_id="user",
        target_ma_agent_id=target.ref.id,
        target_name="timer-agent",
        requested_work="Check the build now",
        reason="timer",
        idempotency_key=uuid4(),
    )
    await enqueue_wake(db_session_factory, request, available_at=now - timedelta(seconds=1))
    notices: list[str] = []
    seeds: list[str] = []

    async def run(_row: object, decision: object) -> None:
        with pytest.raises(AnthropicDisabled):
            require_anthropic_allowed()
        seeds.append(str(decision))

    async def post(text: str | None = None, *, view: discord.ui.LayoutView | None = None) -> None:
        notices.append("\n".join(component_text(view.to_components())) if view else str(text))

    client = cast(AsyncAnthropic, NoAnthropic())
    if platform == "discord":
        thread = MagicMock(spec=discord.Thread)
        thread.id = 4242
        thread.send = AsyncMock(side_effect=post)
        await discord_dispatch(
            db_session_factory,
            client,
            tenant_id=tenant.id,
            thread=thread,
            run_follow_up=run,
            may_post=AsyncMock(return_value=True),
        )
    elif platform == "slack":
        web = MagicMock()
        web.conversations_replies = AsyncMock(return_value={"messages": []})
        web.chat_postMessage = AsyncMock()
        await slack_dispatch(
            db_session_factory,
            client,
            web,
            tenant_id=tenant.id,
            channel="4200",
            thread_id="4242",
            active_turn=False,
            run_follow_up=run,
        )
        notices.extend(str(call) for call in web.chat_postMessage.call_args_list)
    else:
        await core_dispatch(
            db_session_factory,
            client,
            tenant_id=tenant.id,
            platform="teams",
            thread_id="4242",
            run_follow_up=run,
            post_notice=post,
            latest_user_message_at=AsyncMock(return_value=None),
        )
    async with db_session_factory() as session:
        after = await get_continuation(session, idempotency_key=request.idempotency_key)
    assert after is not None
    assert after.status == ("delivered" if ready else "skipped")
    assert bool(seeds) == ready
    if not ready:
        assert after.skip_reason == "blocked_preparation_failed"
        assert "set up on this Daimon" in str(notices)
    require_anthropic_allowed()


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_selfhosted_adapter_turn_enters_guard_before_dispatch(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    platform: str,
) -> None:
    from daimon.adapters.discord.bot import DaimonBot
    from daimon.adapters.slack.app import SlackApp
    from daimon.adapters.teams.app import TeamsApp
    from daimon.core.anthropic_guard import AnthropicDisabled, require_anthropic_allowed

    tenant = await make_tenant(db_session, platform=platform)
    await set_channel_backend(
        db_session,
        channel_ref(tenant.id, platform, "4200"),
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna"),
    )
    await db_session.commit()
    client = cast(AsyncAnthropic, NoAnthropic())

    async def probe(*_args: object, **_kwargs: object) -> None:
        # Model calls and sessions at Anthropic are refused; agent records stay readable.
        with pytest.raises(AnthropicDisabled):
            require_anthropic_allowed()

    app = MagicMock()
    app.runtime = SimpleNamespace(
        sessionmaker=db_session_factory, anthropic=client, deployment_default=DeploymentDefault()
    )
    if platform == "discord":
        app._orchestrate_observed_guarded = AsyncMock(side_effect=probe)
        message = MagicMock(spec=discord.Message)
        message.channel = SimpleNamespace(id=4200)
        message.author = SimpleNamespace(id=111)
        await DaimonBot._orchestrate_observed(app, message, "guild", tenant.id)
        app._orchestrate_observed_guarded.assert_awaited_once()
    elif platform == "slack":
        app._run_thread_turn_observed_guarded = AsyncMock(side_effect=probe)
        await SlackApp._run_thread_turn_observed(
            app,
            {},
            channel="4200",
            web_client=MagicMock(),
            tenant_id=tenant.id,
            thread_id="4242",
            team_id="team",
        )
        app._run_thread_turn_observed_guarded.assert_awaited_once()
    else:
        app._run_turn_observed_guarded = AsyncMock(side_effect=probe)
        inbound = MagicMock(spec=TeamsInbound)
        inbound.channel_id = "4200"
        inbound.kind = "channel"
        inbound.thread_id = "4242"
        inbound.user_id = "111"
        await TeamsApp._run_turn_observed(
            app,
            inbound,
            tenant.id,
            handoff=None,
            reraise=True,
            continuation=None,
        )
        app._run_turn_observed_guarded.assert_awaited_once()
    require_anthropic_allowed()


TOKEN_VAR = "DAIMON_SELFHOSTED__HARNESS_TOKEN_SIDE"
FLASH: dict[str, Any] = {
    "id": "openrouter/mistralai/mistral-5-flash",
    "provider": "openrouter",
    "name": "Flash",
    "supports": ["tools"],
    "price": {
        "input": "0.105",
        "output": "0.3",
        "source": "reported",
        "as_of": "2026-12-01T00:00:00Z",
    },
}


class SideHarness:
    """A tenant's harness: `complete` listed or not, answering or failing."""

    def __init__(self, mode: str, text: str) -> None:
        self.mode, self.text, self.paths = mode, text, list[str]()

    def handle(self, request: httpx.Request) -> httpx.Response:
        self.paths.append(request.url.path)
        assert request.headers["Authorization"] == "Bearer side-token", "its own token only"
        if request.url.path == "/v0/healthz":
            listed = [] if self.mode == "no_complete" else ["complete", "providers"]
            body = {"protocol": "daimon-harness/0", "version": "t", "capabilities": listed}
            return httpx.Response(200, json=body)
        if self.mode == "down":
            return httpx.Response(500, json={"detail": "down"})
        body = json.loads(request.content)
        usage = {
            "request_id": f"gen-{len(self.paths)}",
            "model": body["model"],
            "input_tokens": 1000,
            "cached_input_tokens": 0,
            "output_tokens": 100,
            "reasoning_tokens": 0,
            "cost_usd": "0.0001",
        }
        answer = {"request_id": body["request_id"], "state": "completed", "text": self.text}
        return httpx.Response(200, json=answer | {"usage": usage})


async def _selfhosted_tenant(
    session: AsyncSession, monkeypatch: pytest.MonkeyPatch, harness: SideHarness, *, funded: bool
) -> Any:
    """A tenant whose channel 4200 is self-hosted on a setup with a fresh price for FLASH."""
    from datetime import UTC, datetime

    from daimon.core import selfhosted_models
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.defaults.owned import owned_scope
    from daimon.core.stores import selfhosted_catalog, tenant_ledger
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.domain import SelfHostedSetupRow
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments
    from mux.contracts.extensions import ExtensionConfig
    from mux.contracts.resources import EnvironmentSpec
    from mux.drivers.selfhosted.wire import ModelEntry

    tenant = await make_tenant(session)
    if funded:
        await tenant_ledger.insert_entry(
            session, tenant_id=tenant.id, delta_usd=Decimal(10), reason="trial", idempotency_key="t"
        )
    await session.commit()
    native = {"harness_url": "https://harness.example/", "auth_ref": TOKEN_VAR}
    environment = await SelfHostedEnvironments(
        async_sessionmaker(bind=session.bind, expire_on_commit=False)
    ).create(
        owned_scope(tenant.id, None),
        EnvironmentSpec(
            name="default",
            execution="self_hosted",
            native_config=ExtensionConfig(
                namespace="selfhosted.environment", version=1, value=native
            ),
        ),
        key="test-environment",
    )
    environment_id = environment.ref.id
    await set_access_policy(
        session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(enabled_backends=("anthropic", "selfhosted")),
    )
    setup = SelfHostedSetupRow(
        tenant_id=tenant.id,
        environment_id=environment_id,
        agent_id="sh_agent_a",
        harness_origin="https://harness.example",
        auth_ref=TOKEN_VAR,
        default_model=FLASH["id"],
    )
    await selfhosted_catalog.upsert_setup(session, setup)
    row = selfhosted_models.catalog_row(
        ModelEntry.model_validate(FLASH),
        tenant_id=tenant.id,
        environment_id=environment_id,
        now=datetime.now(UTC),
    )
    await selfhosted_catalog.replace_models(
        session, tenant_id=tenant.id, environment_id=environment_id, rows=[row]
    )
    await set_channel_backend(
        session,
        channel_ref(tenant.id, "discord", "4200"),
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model=FLASH["id"]),
    )
    await session.commit()
    monkeypatch.setenv(TOKEN_VAR, "side-token")
    monkeypatch.setattr(
        selfhosted_models,
        "_side_call_http",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(harness.handle)),
    )
    return tenant


async def _billed(sm: async_sessionmaker[AsyncSession], tenant_id: Any) -> list[Any]:
    from daimon.core.stores import usage_events

    async with sm() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=tenant_id)
    return [(row.model, row.settled_usd) for row in rows]


MODES = ["served", "no_complete", "down"]


@pytest.mark.parametrize("mode", [*MODES, "unfunded"])
async def test_selfhosted_classifier_runs_on_the_tenants_harness_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Billed once at the frozen price, capped by the reported cost; silent when the harness
    cannot answer; no harness call at all on an empty balance."""
    harness = SideHarness(mode, '{"decision": "respond", "reason": "asked"}')
    tenant = await _selfhosted_tenant(db_session, monkeypatch, harness, funded=mode != "unfunded")
    gates = ParticipationGates(
        platform="discord",
        settings=ThreadParticipationSettings(mode=CascadeMode.ON),
        sessionmaker=db_session_factory,
        anthropic=cast(AsyncAnthropic, NoAnthropic()),
        bot_display_name="Daimon",
        markup=Decimal(2),
        deployment_default=DeploymentDefault(),
    )
    message = ClassifierMessage("user-2", "what do you think?", is_bot=False)

    async def recent() -> list[ClassifierMessage]:
        return [message]

    responded = await gates.should_respond(
        tenant_id=tenant.id,
        channel_id="4200",
        thread_id="4242",
        caller_id="2",
        candidates=[message],
        recent=recent,
        resolved=ResolvedFeature("participation", "on", "deployment"),
    )
    assert responded == (mode == "served")
    if mode == "unfunded":
        assert harness.paths == [], "an empty balance never reaches the harness"
    else:
        assert harness.paths[-1] == ("/v0/healthz" if mode == "no_complete" else "/v0/complete")
    expected = [(FLASH["id"], Decimal("0.0001"))] if mode == "served" else []
    assert await _billed(db_session_factory, tenant.id) == expected, (
        "the lower of the reported and the frozen-price cost, on the row caps count"
    )


@pytest.mark.parametrize("mode", MODES)
async def test_selfhosted_thread_title_runs_on_the_tenants_harness_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """An empty answer is a failed call that is still billed; the fallback title is kept."""
    from daimon.adapters.discord.thread_naming import generate_thread_name
    from daimon.core.selfhosted_models import open_side_calls

    harness = SideHarness(mode, "")
    tenant = await _selfhosted_tenant(db_session, monkeypatch, harness, funded=True)
    async with open_side_calls(
        db_session_factory, tenant.id, "selfhosted", agent_id=None, settings=None
    ) as calls:
        title = await generate_thread_name(
            fallback="Opening words",
            message_text="please look at the build",
            message_id=77,
            anthropic=cast(AsyncAnthropic, NoAnthropic()),
            sessionmaker=db_session_factory,
            tenant_id=tenant.id,
            platform_user_id="2",
            markup=Decimal(1),
            max_input_chars=500,
            timeout_seconds=5,
            provider="selfhosted",
            selfhosted=calls,
        )
    assert title == "Opening words"
    billed = await _billed(db_session_factory, tenant.id)
    assert billed == ([(FLASH["id"], Decimal("0.0001"))] if mode == "served" else [])


@pytest.mark.parametrize("mode", MODES)
async def test_selfhosted_owner_notice_runs_on_the_tenants_harness_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    from datetime import UTC, datetime

    from daimon.core import owner_notices
    from daimon.core.auxiliary_calls import AuxiliaryUnavailable
    from daimon.core.config import Settings
    from daimon.core.routine_owner_notice import OwnerNoticeFacts
    from daimon.core.stores.routines import create_routine
    from daimon.core.stores.selfhosted_resources import SelfHostedAgents
    from daimon.testing.factories import make_account
    from mux.contracts.ids import ModelRef, Scope
    from mux.contracts.resources import AgentSpec
    from mux.errors import ProviderError

    harness = SideHarness(mode, "Your routine failed.")
    tenant = await _selfhosted_tenant(db_session, monkeypatch, harness, funded=True)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    scope = Scope(
        tenant_id=str(tenant.id), account_id=str(account.id), principal_id="t", authorization_id="t"
    )
    agent = await SelfHostedAgents(db_session_factory).create(
        scope,
        AgentSpec(
            name="analyst",
            system="You are Analyst.",
            model=ModelRef(provider="selfhosted", id=FLASH["id"]),
        ),
        key="notice-agent",
    )
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="2",
        agent_id=agent.ref.id,
        agent_name="analyst",
        name="Weekly readout",
        cron_expr="0 9 * * 1",
        timezone_="UTC",
        trigger_message="summarise",
        next_fire_at=datetime.now(UTC),
        destination_kind="channel",
        destination_id="4200",
    )
    await db_session.commit()
    settings = Settings(database={"url": "postgresql+asyncpg://localhost/unused"})
    facts = OwnerNoticeFacts(
        routine="Weekly readout",
        agent="analyst",
        what_failed="the run failed",
        failed_at="now",
        channel_told=True,
        next_run=None,
        pause="pause it",
        link=None,
    )
    call = owner_notices._agent_text(  # pyright: ignore[reportPrivateUsage]
        db_session_factory, settings, cast(AsyncAnthropic, NoAnthropic()), row, facts, "discord"
    )
    if mode == "served":
        assert await call == "Your routine failed."
    else:
        with pytest.raises((AuxiliaryUnavailable, ProviderError)):  # the card is sent instead
            await call
    billed = await _billed(db_session_factory, tenant.id)
    assert billed == ([(FLASH["id"], Decimal("0.0001"))] if mode == "served" else [])
