"""A routine on a fresh install fires from the scheduler's tick and records its answer."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from daimon.adapters.mcp.server import create_mcp_app  # pyright: ignore[reportUnknownVariableType]
from daimon.adapters.scheduler.main import _build_fire  # pyright: ignore[reportPrivateUsage]
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX
from daimon.core.authz import Subject, build_subject
from daimon.core.config import McpIdentitySettings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.direct_messages import run_channel_timer
from daimon.core.routine_service import (
    NewRoutine,
    Placement,
    RoutineCaller,
    RoutineEnv,
    create_routine,
)
from daimon.core.scheduler import run_one_tick
from daimon.core.stores import agent_tool_rules
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role, RoutineRow
from daimon.core.stores.routines import get_routine
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.tenants import get_tenant
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolSafetyPolicy
from daimon.testing.asgi import asgi_lifespan
from daimon.testing.factories import make_account
from daimon.testing.sim.discord import DiscordAPI
from daimon.testing.sim.script import Tool, Turn
from mux.drivers.gemini.core import BUILTIN_TOOLS
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .discord import CHANNEL, GUILD, PERSON, Discord
from .test_without_anthropic import MCP, _Daimon  # pyright: ignore[reportPrivateUsage]
from .world import World, metering, switch_to, world


async def test_a_routine_fires_and_records_its_answer(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """An admin schedules the default agent; the tick runs it headless and meters it."""
    sessions = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    async with world(sessions) as w:
        rest = DiscordAPI(guild=GUILD, owner=PERSON)  # the scheduler checks membership over REST
        w.network.fakes[rest.host] = rest
        discord = Discord(w)
        await discord.install()
        tenant_id = discord.tenant_id
        caller = RoutineCaller(
            tenant_id=tenant_id,
            subject=build_subject(is_admin=True, platform_user_id=str(PERSON)),
            platform="discord",
            is_admin=True,
        )
        new = NewRoutine(
            agent_name=w.deps.deployment_default.agent_name or "",
            cron_expr="0 9 * * *",
            timezone="UTC",
            trigger_message="find the launch notes",
        )
        routine = await create_routine(RoutineEnv(w.sessions, w.anthropic), caller, new)
        assert routine.next_fire_at is not None, "a new routine is scheduled"
        tool = Tool("discord_search_messages", {"query": "launch notes"}, server="daimon-mcp")
        w.script.add(Turn("Found the launch notes.", tool, input_tokens=1500, output_tokens=90))
        fire = await _build_fire(
            client=w.anthropic,
            sm=w.sessions,
            settings=w.settings,
            deployment_default=w.deps.deployment_default,
            resolver_cache=w.deps.resolver_cache,
        )
        await run_one_tick(
            now=routine.next_fire_at + timedelta(seconds=1),
            sm=w.sessions,
            fire=fire,
            max_age=timedelta(minutes=15),
            max_concurrent_fires=1,
            dispatch_timeout_s=60,
            wait_for_completion=True,
        )
        async with w.sessions() as db:
            fired = await get_routine(db, routine.id, tenant_id=tenant_id)
        assert fired is not None and fired.last_error is None, f"it ran: {fired}"
        assert "Found the launch notes." in (fired.last_result_tail or ""), fired.last_result_tail
        metered, billed = await metering(w, tenant_id, "anthropic")
        assert metered == billed, f"the routine's turn is metered: {metered} != {billed}"
        w.network.assert_clean()


@asynccontextmanager
async def _gemini_install(
    engine: AsyncEngine, **overrides: Any
) -> AsyncIterator[tuple[World, Discord]]:
    """A Gemini-only install with Daimon's own MCP server reachable, as the provider sees it."""
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    overrides = {"keyed": ("gemini",), **overrides}
    async with world(sessions, mcp=MCP, **overrides) as w:
        rest = DiscordAPI(guild=GUILD, owner=PERSON)
        w.network.fakes[rest.host] = rest
        app = create_mcp_app(settings=w.settings, sessionmaker=w.sessions, anthropic=w.anthropic)
        daimon = _Daimon(httpx.ASGITransport(app=app))  # pyright: ignore[reportArgumentType]
        w.network.fakes[daimon.host] = daimon
        async with asgi_lifespan(app):
            discord = Discord(w)
            await discord.install()
            yield w, discord


async def _scheduled(w: World, discord: Discord, **destination: Any) -> RoutineRow:
    """The admin's daily routine for the default agent."""
    caller = RoutineCaller(
        tenant_id=discord.tenant_id,
        subject=build_subject(is_admin=True, platform_user_id=str(PERSON)),
        platform="discord",
        is_admin=True,
    )
    new = NewRoutine(
        agent_name=w.deps.deployment_default.agent_name or "",
        cron_expr="0 9 * * *",
        timezone="UTC",
        trigger_message="find the launch notes",
        **destination,
    )

    async def placed(kind: str, destination_id: str) -> Placement:
        # A thread posts under the one channel this install has.
        return Placement(destination_id, str(CHANNEL) if kind == "thread" else None)

    env = RoutineEnv(w.sessions, w.anthropic, resolve_destination=placed)
    routine = await create_routine(env, caller, new)
    assert routine.next_fire_at is not None, "a new routine is scheduled"
    return routine


async def _fire(w: World, routine: RoutineRow) -> RoutineRow:
    """Fire `routine` from the scheduler's tick and read it back."""
    assert routine.next_fire_at is not None
    fire = await _build_fire(
        client=w.anthropic,
        sm=w.sessions,
        settings=w.settings,
        deployment_default=w.deps.deployment_default,
        resolver_cache=w.deps.resolver_cache,
        dm_turn_deps=w.deps,
    )
    await run_one_tick(
        now=routine.next_fire_at + timedelta(seconds=1),
        sm=w.sessions,
        fire=fire,
        max_age=timedelta(minutes=15),
        max_concurrent_fires=1,
        dispatch_timeout_s=60,
        wait_for_completion=True,
    )
    async with w.sessions() as db:
        fired = await get_routine(db, routine.id, tenant_id=routine.tenant_id)
    assert fired is not None
    return fired


async def test_a_gemini_routine_runs_on_gemini_without_built_in_tools(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A Gemini-only install's routine runs on Gemini through the chat path, metered, with
    no Anthropic request. Without an operator's sandbox opt-in its session leaves the
    seeded agent's built-in tools out, as Managed Agents does."""
    async with _gemini_install(db_nullpool_engine) as (w, discord):
        routine = await _scheduled(w, discord)
        w.script.add(Turn("Found the launch notes.", input_tokens=1500, output_tokens=90))
        fired = await _fire(w, routine)
        assert fired.last_error is None, f"it ran: {fired}"
        assert "Found the launch notes." in (fired.last_result_tail or ""), fired.last_result_tail
        sent = [t for i in w.gemini.interactions.values() for t in i.raw.get("tools") or []]
        assert sent and not [t for t in sent if t.get("type") in BUILTIN_TOOLS], sent
        metered, billed = await metering(w, discord.tenant_id, "gemini")
        assert metered == billed and w.gemini.reported, f"metered on Gemini: {metered} != {billed}"
        assert not w.api.seen, f"no Anthropic request on a keyless install: {w.api.seen}"
        w.network.assert_clean()


async def test_a_gemini_routine_follows_its_channels_tool_rules_unattended(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A rule in the routine's channel reaches the call on Gemini, which the MCP server
    decides by the fire's unattended origin, in the words a Claude routine gets."""
    safety = ToolSafetyPolicy(enabled=True, agent_rules=True)
    async with _gemini_install(db_nullpool_engine, tool_safety=safety) as (w, discord):
        routine = await _scheduled(
            w, discord, destination_kind="channel", destination_id=str(CHANNEL)
        )
        async with w.sessions.begin() as db:
            await agent_tool_rules.set_rule(
                db,
                tenant_id=discord.tenant_id,
                agent_id=routine.agent_id,
                agent_name=routine.agent_name,
                tool_key=f"{DAIMON_SERVER_NAME}/list_agents",
                channel_id=str(CHANNEL),
                server_url=str(MCP.public_url),
                rule="deny",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
        listed = Tool("list_agents", server="daimon_mcp", live=True)
        w.script.add(Turn("Listed.", tool=listed))
        fired = await _fire(w, routine)
    assert fired.last_error is None, f"it ran: {fired}"
    assert _mcp_results(w) == [DENIED], "the channel's deny decides the call, as on Claude"


DENIED = (
    f"Refused: this agent's tool rule denies {DAIMON_SERVER_NAME}/list_agents. Do not retry it."
)


def _mcp_results(w: World) -> list[str]:
    """What Daimon's MCP server answered the Gemini fires' tool calls."""
    return [
        step["result"]
        for interaction in w.gemini.interactions.values()
        for step in interaction.raw["steps"]
        if step["type"] == "mcp_server_tool_result"
    ]


def _hosted_read_receiver() -> McpIdentitySettings:
    return McpIdentitySettings.model_validate(
        {
            "servers": [
                {
                    "name": "records",
                    "audience": "records",
                    "issuer": "example",
                    "url": "https://records.example/mcp",
                    "agents": ["default"],
                    "workspaces": [f"discord:{GUILD}"],
                    "channel_scoped": False,
                    "door": {"tools": [["summary", "read"]]},
                }
            ]
        }
    )


HOSTED_RECEIVER_URL = f"{MCP.public_url}/connectors/records"


async def test_a_dm_routine_runs_on_gemini_under_its_agents_tool_rules(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A routine that DMs its owner runs as their private turn on Gemini, and its
    agent's rules decide its calls unattended, as on Claude."""
    safety = ToolSafetyPolicy(enabled=True, agent_rules=True)
    async with _gemini_install(
        db_nullpool_engine,
        tool_safety=safety,
        mcp_identity=_hosted_read_receiver(),
    ) as (w, discord):
        async with w.sessions.begin() as db:
            await set_dm_enabled(db, tenant_id=discord.tenant_id, enabled=True)
        routine = await _scheduled(w, discord, destination_kind="dm", destination_id=str(PERSON))
        async with w.sessions.begin() as db:
            await agent_tool_rules.set_rule(
                db,
                tenant_id=discord.tenant_id,
                agent_id=routine.agent_id,
                agent_name=routine.agent_name,
                tool_key=f"{DAIMON_SERVER_NAME}/list_agents",
                channel_id=None,
                server_url=str(MCP.public_url),
                rule="ask",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
        listed = Tool("list_agents", server="daimon_mcp", live=True)
        w.script.add(Turn("Your plate is clear.", tool=listed))
        fired = await _fire(w, routine)
    assert fired.last_error is None, f"it ran: {fired}"
    assert "Your plate is clear." in (fired.last_result_tail or ""), fired.last_result_tail
    assert _mcp_results(w) == [
        f"Refused: this agent's tool rule requires approval for {DAIMON_SERVER_NAME}/list_agents, "
        "and nobody is here to approve. Do not retry it."
    ], "the agent's ask is decided unattended, as on Claude"

    # Keep the receiver in the private chat's provider configuration. The
    # routine only called Daimon's own MCP tools and sent no receiver request.
    (turn,) = w.gemini.interactions.values()
    (receiver,) = [tool for tool in turn.raw["tools"] if tool.get("name") == "records"]
    assert receiver["url"] == HOSTED_RECEIVER_URL
    assert not w.api.seen, "the agent is Daimon's own record: nothing asks Anthropic for it"
    w.network.assert_clean()


async def test_a_routine_into_a_thread_runs_on_the_provider_the_thread_kept(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A thread keeps the provider it started on after the agent moves; a routine
    posting there runs on that one too, not on the agent's new provider."""
    async with _gemini_install(db_nullpool_engine, keyed=("gemini", "openai")) as (w, discord):
        moved = {"platform": "discord", "user_id": str(PERSON)}
        await switch_to(w, discord.tenant_id, "gemini", **moved)
        w.script.add(Turn("Hello."))
        await discord.say("hello")
        thread = discord.thread_of_last_reply()
        await switch_to(w, discord.tenant_id, "openai", **moved)
        routine = await _scheduled(
            w, discord, destination_kind="thread", destination_id=str(thread)
        )
        w.script.add(Turn("Found the launch notes."))
        ran = len(w.gemini.reported)
        fired = await _fire(w, routine)
    assert fired.last_error is None, f"it ran, on the thread's Gemini: {fired.last_error}"
    assert len(w.gemini.reported) == ran + 1, "the fire ran on Gemini"


async def test_a_channel_timer_runs_on_gemini_unattended_and_metered(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    """A Gemini agent's channel timer runs as a routine does there: unattended in a fresh
    scope of its channel, with no built-in tools, metered, and no Anthropic request."""
    async with _gemini_install(db_nullpool_engine) as (w, discord):
        agent_id = (await _scheduled(w, discord)).agent_id
        async with w.sessions.begin() as db:
            account = await make_account(db, tenant=await get_tenant(db, discord.tenant_id))
        request = ContinuationRequest(
            tenant_id=discord.tenant_id,
            platform="discord",
            parent_channel_id=str(CHANNEL),
            thread_id=f"{CHANNEL_SCOPE_PREFIX}{uuid.uuid4()}",
            requester_account_id=account.id,
            requester_external_user_id=str(PERSON),
            target_ma_agent_id=agent_id,
            target_name=w.deps.deployment_default.agent_name or "",
            requested_work="stretch",
            reason="timer",
            idempotency_key=uuid.uuid4(),
        )
        await enqueue_wake(w.sessions, request, available_at=datetime.now(UTC))
        async with w.sessions() as db:
            row = await get_continuation(db, idempotency_key=request.idempotency_key)
        assert row is not None
        w.script.add(Turn("Time to stretch.", input_tokens=900, output_tokens=40))
        reply = await run_channel_timer(w.deps, row, prompt="stretch", role=Role.ADMIN)
        assert reply.text == "Time to stretch." and not reply.on_managed_agents, reply
        sent = [t for i in w.gemini.interactions.values() for t in i.raw.get("tools") or []]
        assert not [t for t in sent if t.get("type") in BUILTIN_TOOLS], sent
        metered, billed = await metering(w, discord.tenant_id, "gemini")
        assert metered == billed and w.gemini.reported, f"metered on Gemini: {metered} != {billed}"
        assert not w.api.seen, f"no Anthropic request on a keyless install: {w.api.seen}"


async def test_an_openai_owner_dm_routine_keeps_its_provider_and_receiver_configuration(
    db_preflight: None, db_nullpool_engine: AsyncEngine
) -> None:
    from daimon.core.features.service import FeatureActor
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.routine_sandbox import change_sandbox, current_agent_pin

    async with _gemini_install(
        db_nullpool_engine,
        keyed=("openai",),
        mcp_identity=_hosted_read_receiver(),
    ) as (w, discord):
        await switch_to(w, discord.tenant_id, "openai", platform="discord", user_id=str(PERSON))
        async with w.sessions.begin() as db:
            await set_dm_enabled(db, tenant_id=discord.tenant_id, enabled=True)
        routine = await _scheduled(w, discord, destination_kind="dm", destination_id=str(PERSON))

        async def operator(_action: object) -> bool:
            return True

        pin = await current_agent_pin(
            w.anthropic,
            w.sessions,
            tenant_id=discord.tenant_id,
            agent_name=routine.agent_name,
            environment_name=None,
            default=w.deps.deployment_default,
        )
        await change_sandbox(
            w.sessions,
            w.settings,
            FeatureActor(discord.tenant_id, None, "cli", None, operator, operator=True),
            FeaturePlace(discord.tenant_id, "discord", agent_id=routine.agent_id),
            value="on",
            pin=pin,
        )
        w.script.add(Turn("Here is the update."))
        fired = await _fire(w, routine)
        assert fired.last_error is None and fired.last_result_tail == "Here is the update."
        assert len(w.openai.reported) == 1
        (session,) = [session for session in w.openai.sessions.values() if session.turns]
        (receiver,) = [
            tool for tool in session.raw["agent"]["tools"] if tool.get("server_label") == "records"
        ]
        assert receiver["transport"]["server_url"] == HOSTED_RECEIVER_URL
        w.network.assert_clean()
