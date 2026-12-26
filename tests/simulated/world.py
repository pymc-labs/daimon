"""One fresh install, as production builds it, on the simulated provider network."""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from uuid import UUID

from anthropic import AsyncAnthropic, DefaultAsyncHttpxClient
from daimon.core import backend_capture, output_delivery
from daimon.core.authz import build_subject
from daimon.core.channel_backend import (
    AgentBackendService,
    BackendActor,
    load_backend_agent,
    make_backend_service,
)
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    DiscordSettings,
    McpSettings,
    Settings,
    TurnSettings,
)
from daimon.core.defaults.loader import parse_deployment_default
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.skills.rate_limit import SkillsRateLimitedTransport
from daimon.core.stores import usage_events
from daimon.core.stores.access_policy import (
    load_access_policy,
    policy_write_transaction,
    set_access_policy,
)
from daimon.core.stores.domain import Platform
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.thread_model_flow import thread_pick_result
from daimon.core.thread_model_switch import pick_thread, pick_value, thread_pick_for
from daimon.core.turn.deps import TurnDeps, build_turn_deps
from daimon.core.turn.openai_late_usage import LATE_USAGE
from daimon.core.turn.outcomes import drain_outcomes
from daimon.testing.shared_helpers import OfflineSettings
from daimon.testing.sim.anthropic import AnthropicAPI
from daimon.testing.sim.gemini import GeminiAPI
from daimon.testing.sim.network import ProviderNetwork
from daimon.testing.sim.openai import OpenAIAPI
from daimon.testing.sim.script import Script
from mux.contracts.ids import Provider
from mux.drivers.openai import skills as openai_skills
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ROOT = Path(__file__).resolve().parents[2]


def turn_settings() -> TurnSettings:
    """The code default, or the CI leg's pins (`DAIMON_TURN__*_BACKENDS=false`)."""
    pins = {
        name: os.environ[f"DAIMON_TURN__{name.upper()}"].lower() == "true"
        for name in ("channel_backends", "agent_backends")
        if f"DAIMON_TURN__{name.upper()}" in os.environ
    }
    return TurnSettings.model_validate(pins)


@dataclass
class World:
    """Settings, the production clients and turn deps, and every provider fake.

    The fakes and the database outlive `restart`, as the providers and Postgres
    outlive a worker; the clients, caches and turn deps are built afresh.
    """

    settings: Settings
    sessions: async_sessionmaker[AsyncSession]
    script: Script
    network: ProviderNetwork
    api: AnthropicAPI
    openai: OpenAIAPI
    gemini: GeminiAPI
    anthropic: AsyncAnthropic = field(init=False)
    deps: TurnDeps = field(init=False)

    def start(self) -> None:
        # The client build_runtime makes; only its socket layer is simulated.
        self.anthropic = AsyncAnthropic(
            api_key=self.settings.anthropic.resolved_api_key(),
            max_retries=0,
            http_client=DefaultAsyncHttpxClient(transport=SkillsRateLimitedTransport(600)),
        )
        self.deps = build_turn_deps(
            self.settings,
            self.anthropic,
            self.sessions,
            deployment_default=parse_deployment_default(self.settings.defaults_root),
            resolver_cache=new_resolver_cache(),
            billing_config=None,
        )

    async def stop(self) -> None:
        await drain_outcomes()
        await self.deps.provider_clients.aclose()
        await self.anthropic.close()

    async def restart(self) -> None:
        """A worker restart: every in-process client, cache and journal is new."""
        await self.stop()
        self.start()


async def enable_backend(world: World, tenant_id: UUID, backend: str) -> None:
    """An owner turning another model provider on for the workspace."""
    async with policy_write_transaction(world.sessions, tenant_id=tenant_id) as session:
        policy = await load_access_policy(session, tenant_id=tenant_id)
        if backend not in policy.enabled_backends:
            enabled = {
                **policy.model_dump(),
                "enabled_backends": (*policy.enabled_backends, backend),
            }
            await set_access_policy(
                session, tenant_id=tenant_id, policy=type(policy).model_validate(enabled)
            )


async def _backends(
    world: World, tenant_id: UUID, platform: Platform, user_id: str
) -> tuple[AgentBackendService, BackendActor]:
    """The provider-switch service and admin actor every switch surface builds."""
    async with world.sessions() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=user_id
        )
        await session.commit()
    subject = build_subject(is_admin=True, platform_user_id=user_id)
    actor = BackendActor(tenant_id=tenant_id, account_id=principal.account_id, subject=subject)
    capture = backend_capture.for_agent(
        world.deps, account_id=principal.account_id, subject=subject
    )
    return make_backend_service(world.sessions, world.settings.turn, capture_source=capture), actor


async def set_agent_backend(
    world: World, tenant_id: UUID, *, platform: Platform, user_id: str, backend: Provider
) -> None:
    """An admin moving the default agent onto `backend` in its settings card."""
    service, actor = await _backends(world, tenant_id, platform, user_id)
    name = world.deps.deployment_default.agent_name
    assert name, "the deployment default names an agent"
    agent = await load_backend_agent(
        world.anthropic,
        world.sessions,
        tenant_id=tenant_id,
        agent_name=name,
    )
    current = await service.current(agent)
    await service.set_backend(agent, backend, current.local if current else 0, actor)


async def switch_to(
    world: World, tenant_id: UUID, provider: Provider, *, platform: Platform, user_id: str
) -> None:
    """Turn `provider` on and move the default agent onto it; Anthropic needs neither."""
    if provider != "anthropic":
        await enable_backend(world, tenant_id, provider)
        await set_agent_backend(
            world, tenant_id, platform=platform, user_id=user_id, backend=provider
        )


async def metering(
    world: World, tenant_id: UUID, provider: Provider
) -> tuple[list[tuple[int | None, int | None]], list[tuple[int, int]]]:
    """The usage rows Daimon wrote, and the calls the providers billed."""
    async with world.sessions() as session:
        rows = await usage_events.list_for_tenant(session, tenant_id=tenant_id)
    fake = {"anthropic": world.api, "openai": world.openai, "gemini": world.gemini}[provider]
    # Daimon's own small Claude calls (thread titles) are billed whichever provider answers.
    billed = world.api.reported + ([] if fake is world.api else fake.reported)
    return sorted((r.input_tokens, r.output_tokens) for r in rows), sorted(billed)


async def pick_model(
    world: World,
    tenant_id: UUID,
    *,
    platform: Platform,
    channel_id: str,
    thread_id: str,
    user_id: str,
    value: str,
) -> str:
    """`/model <value>` in a conversation, as the command keeps it; returns the reply."""
    service, actor = await _backends(world, tenant_id, platform, user_id)
    pick = await thread_pick_for(
        service=service,
        anthropic=world.anthropic,
        sessionmaker=world.sessions,
        settings=world.settings,
        default=world.deps.deployment_default,
        actor=actor,
        platform=platform,
        channel_id=channel_id,
        thread_id=thread_id,
        platform_user_id=user_id,
    )
    assert pick is not None, "no agent answers in this conversation"
    done = await pick_thread(pick, pick_value(value), thread_id=thread_id, admin=True)
    return thread_pick_result(done)


@contextmanager
def _compressed_waits() -> Iterator[None]:
    """Output settling, late usage re-reads and OpenAI's skill upload backoff at 1/100 speed:
    the same waits, in milliseconds."""
    saved = output_delivery._POLL_DELAYS_S, output_delivery._MIN_SETTLE_S  # pyright: ignore[reportPrivateUsage]
    late = LATE_USAGE._delays  # pyright: ignore[reportPrivateUsage]
    skill = openai_skills._RETRY_DELAYS_S  # pyright: ignore[reportPrivateUsage]
    openai_skills._RETRY_DELAYS_S = tuple(d / 100 for d in skill)  # pyright: ignore[reportPrivateUsage]
    output_delivery._POLL_DELAYS_S = tuple(d / 100 for d in saved[0])  # pyright: ignore[reportPrivateUsage]
    output_delivery._MIN_SETTLE_S = saved[1] / 100  # pyright: ignore[reportPrivateUsage]
    LATE_USAGE._delays = tuple(d / 100 for d in late)  # pyright: ignore[reportPrivateUsage]
    try:
        yield
    finally:
        output_delivery._POLL_DELAYS_S, output_delivery._MIN_SETTLE_S = saved  # pyright: ignore[reportPrivateUsage]
        openai_skills._RETRY_DELAYS_S = skill  # pyright: ignore[reportPrivateUsage]
        LATE_USAGE._delays = late  # pyright: ignore[reportPrivateUsage]
        for task in LATE_USAGE._tasks.values():  # pyright: ignore[reportPrivateUsage]
            task.cancel()


def _describe(task: asyncio.Task[Any]) -> str:
    """A task by what it runs and where it waits, not by `Task-N`: the coroutine, then each
    coroutine it awaits, then the line the innermost one stopped at."""
    names: list[str] = []
    waiting: Any = task.get_coro()
    where = ""
    while waiting is not None:
        code = getattr(waiting, "cr_code", None) or getattr(waiting, "gi_code", None)
        frame = getattr(waiting, "cr_frame", None) or getattr(waiting, "gi_frame", None)
        if code is None:
            names.append(type(waiting).__name__)
            break
        names.append(code.co_qualname)
        if frame is not None:
            where = f"{code.co_filename.rsplit('/', 1)[-1]}:{frame.f_lineno}"
        waiting = getattr(waiting, "cr_await", None) or getattr(waiting, "gi_yieldfrom", None)
    return f"{task.get_name()} {' > '.join(names)} waiting at {where}"


def _is_session_close(task: asyncio.Task[Any]) -> bool:
    """SQLAlchemy closes a session in a task of its own, under `asyncio.shield`, so the close
    goes on after the task that was inside `async with session` is cancelled: the task
    `AsyncSession.__aexit__` starts (`close`) and the one `sessionmaker.begin()` starts (`go`)."""
    coro: Any = task.get_coro()
    code, frame = getattr(coro, "cr_code", None), getattr(coro, "cr_frame", None)
    if code is None or frame is None:
        return False
    if code.co_qualname == "_AsyncSessionContextManager.__aexit__.<locals>.go":
        return True
    return code.co_name == "close" and isinstance(frame.f_locals.get("self"), AsyncSession)


async def _end_leftover_work(
    started_before: set[asyncio.Task[Any]], *, closing_s: float = 5.0
) -> list[str]:
    """Cancel the tasks a test left running, and name them.

    Tests share one event loop. A task that outlives its world runs inside the next test,
    or between two tests, where the network is the real one. A session close that a
    cancelled task left behind ends by itself: it gets `closing_s` to end before it counts."""
    names: set[str] = set()
    while True:  # a cancelled task's callback may start another
        await asyncio.sleep(0)
        left = [
            task
            for task in asyncio.all_tasks() - started_before
            if task is not asyncio.current_task() and not task.done()
        ]
        # Anything but a session close is named and cancelled at once, whatever a close is
        # doing beside it. A close is waited for only when it is all that is left.
        others = [task for task in left if not _is_session_close(task)]
        if not others:
            if not left:
                return sorted(names)
            await asyncio.wait(left, timeout=closing_s)
            others = [task for task in left if not task.done()]
            if not others:
                continue
        names.update(_describe(task) for task in others)
        for task in others:
            task.cancel()
        await asyncio.gather(*others, return_exceptions=True)


@asynccontextmanager
async def world(
    sessions: async_sessionmaker[AsyncSession],
    *,
    keyed: tuple[Provider, ...] = ("anthropic", *DEFAULT_KEY_ENV),
    **overrides: Any,
) -> AsyncIterator[World]:
    """`overrides` replace whole top-level settings, e.g. a surface's own block.

    `keyed` names the providers whose deployment key the install holds."""
    base: dict[str, Any] = {
        "database": DatabaseSettings(
            url=PostgresDsn("postgresql+asyncpg://sim:sim@localhost:5432/daimon_test_nc_sim")
        ),
        "anthropic": AnthropicSettings(api_key=SecretStr("sim") if "anthropic" in keyed else None),
        "discord": DiscordSettings(bot_token=SecretStr("sim"), thread_open_notice_after_s=0),
        "mcp": McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp")),
        "turn": turn_settings(),
        "defaults_root": ROOT / "defaults",
    }
    settings = OfflineSettings(**(base | overrides))
    script = Script()
    api, openai, gemini = AnthropicAPI(script), OpenAIAPI(script=script), GeminiAPI(script=script)
    network = ProviderNetwork({fake.host: fake for fake in (api, openai, gemini)})
    envs = {"anthropic": "DAIMON_ANTHROPIC__API_KEY", **DEFAULT_KEY_ENV}
    saved = {env: os.environ.pop(env, None) for env in envs.values()}
    os.environ.update({env: "sim" for p, env in envs.items() if p in keyed})
    sim = World(settings, sessions, script, network, api, openai, gemini)
    started_before = asyncio.all_tasks()
    try:
        with network.installed(), _compressed_waits():
            sim.start()
            try:
                yield sim
            finally:
                try:
                    await sim.stop()
                finally:
                    left = await _end_leftover_work(started_before)
            assert not left, f"the test left work running after its world: {left}"
    finally:
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
