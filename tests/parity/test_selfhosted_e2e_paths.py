"""Each way a self-hosted reply starts, end to end: the platform's own entry point, the real
admission, the harness on pi and the ledger. Only the chat platform's API, pi and the model
gateway are fakes."""

from __future__ import annotations

import asyncio
import json
import re
import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import httpx
import pytest
from aioresponses import aioresponses
from anthropic import AsyncAnthropic
from cryptography.fernet import Fernet
from daimon.adapters.discord import timer_delivery
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.adapters.discord.timer_delivery import ChannelAccess
from daimon.adapters.scheduler.main import _build_fire  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.scheduler.workflows import (
    HeadlessLaneTurn,
    ProviderLaneTurn,
    WorkflowEngine,
    run_once,
)
from daimon.adapters.slack import direct_messages as slack_dms
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.adapters.teams.runtime import TeamsRuntime
from daimon.adapters.web.app import create_app
from daimon.adapters.web.cookies import new_session_token, token_sha256
from daimon.adapters.web.runtime import WebRuntime
from daimon.adapters.web.turns import WebTurns
from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, TenantAccessPolicy
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.config import McpIdentitySettings, Settings, WebSettings
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.timers import schedule_timer
from daimon.core.continuity.wakes import enqueue_wake, poll_wakes_once
from daimon.core.continuity.watch_reports import poll_watch_reports_once
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scheduler import run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import (
    accounts,
    tenants,
    watches,
    web_logins,
    web_people,
    web_sessions,
)
from daimon.core.stores.access_policy import configured_providers
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import create_routine, get_routine
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.stores.workflow_runs import RunRow
from daimon.core.workflows.agent_step import AgentStepExecutor
from daimon.core.workflows.runs import start_run
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_platform_principal, mark_principal_foreign
from daimon.testing.membership import FixtureMembershipResolver
from daimon.testing.watch_fixtures import add_firing
from daimon.testing.workflows import make_world
from mux.testing.drivers.anthropic.ma import MARouter
from mux.testing.fake_model_server import Usage, say
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from .drivers.discord_driver import DiscordDriver
from .drivers.slack_driver import (
    SlackDriver,
    _extract_posted_texts,  # pyright: ignore[reportPrivateUsage]
    _register_slack_defaults,  # pyright: ignore[reportPrivateUsage]
)
from .drivers.teams_driver import TeamsDriver
from .selfhosted_e2e import (
    CHANNEL,
    E2E,
    MARKUP,
    MODEL,
    PERSON,
    PROMPT,
    SETTLED,
    WORKSPACE,
    CallNext,
    cost,
    replying,
    selfhosted_e2e,
)

SLACK_API = "https://slack.com/api"


@pytest.fixture
async def e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(sm, tmp_path, monkeypatch) as kit:
        yield kit


async def billed_once(e2e: E2E, input_tokens: int, output_tokens: int) -> None:
    [debit] = await e2e.ledger()
    assert (debit.reason, debit.estimate) == ("turn_debit", None)
    assert -debit.delta_usd == cost(input_tokens, output_tokens) * MARKUP


@dataclass
class SelfHostedSlack(SlackDriver):
    """The Slack app over the kit's turn parts; Slack's Web API is faked by the driver."""

    e2e: Any = None

    def _make_runtime(self, *args: Any, **kwargs: Any) -> SlackRuntime:
        runtime = super()._make_runtime(*args, **kwargs)
        deps = self.e2e.deps
        settings = runtime.settings
        settings.mcp = deps.mcp
        return replace(runtime, turn_deps=deps, anthropic=deps.anthropic)

    async def mention(self, text: str) -> list[str]:
        return await self.dispatch_turn(
            sessionmaker=self.e2e.sessionmaker,
            router=MARouter(),
            tenant_id=self.e2e.tenant_id,
            workspace_id=WORKSPACE,
            channel_id=CHANNEL,
            user_id=PERSON,
            text=text,
        )

    async def direct_message(self, text: str, *, timer: str | None = None) -> list[str]:
        """`/dm-me` in the channel, then a private message there, answered at once. With `timer`
        the agent sets one there for it, and it comes due."""
        e2e, key = self.e2e, Fernet.generate_key().decode()
        async with e2e.sessionmaker.begin() as db:
            token = encrypt_token(build_multifernet((key,)), "xoxb-e2e")
            await upsert_slack_bot_token(db, team_id=WORKSPACE, encrypted_token=token)
            for feature, value in (("direct_messages", "on"), ("dm_debounce_seconds", "0")):
                await set_feature_value(
                    db,
                    tenant_id=e2e.tenant_id,
                    target=FeatureTarget("workspace"),
                    key=feature,
                    value=value,
                    set_by=None,
                    surface="cli",
                )
        await self.set_no_request_channel(e2e.sessionmaker, e2e.tenant_id)
        runtime = self._make_runtime(e2e.sessionmaker, MARouter(), fernet_key=key)
        member = {"id": PERSON, "team_id": WORKSPACE, "deleted": False, "is_bot": False}
        dm = {"type": "message", "channel_type": "im", "channel": "D1", "user": PERSON}
        with aioresponses() as slack:
            slack.get(  # pyright: ignore[reportUnknownMemberType]
                re.compile(r"https://slack\.com/api/users\.info.*"),
                payload={"ok": True, "user": member},
                headers={"X-OAuth-Scopes": "im:history,im:write"},
                repeat=True,
            )
            _register_slack_defaults(slack, team_id=WORKSPACE)
            replies: dict[str, dict[str, object]] = {
                "conversations.history": {"ok": True, "messages": []},
                "conversations.open": {"ok": True, "channel": {"id": "D1"}},
                "reactions.remove": {"ok": True},
            }
            for method, payload in replies.items():
                url = re.compile(rf"{SLACK_API}/{method}.*")
                slack.get(url, payload=payload, repeat=True)  # pyright: ignore[reportUnknownMemberType]
                slack.post(url, payload=payload, repeat=True)  # pyright: ignore[reportUnknownMemberType]
            command = {"team_id": WORKSPACE, "user_id": PERSON, "channel_id": CHANNEL, "text": ""}
            await slack_dms.handle_dm_command(runtime, command)
            await slack_dms.handle_direct_message(
                runtime, {**dm, "ts": f"{time.time():.6f}", "text": text}, team_id=WORKSPACE
            )
            if timer is not None:
                await self.timer_comes_due(runtime, timer)
            return _extract_posted_texts(slack)

    async def timer_comes_due(self, runtime: SlackRuntime, note: str) -> None:
        e2e, app = self.e2e, SlackApp(runtime=runtime)
        async with e2e.sessionmaker() as db:
            chat = (
                await db.execute(text("SELECT scope_id FROM direct_message_conversations"))
            ).scalar_one()
        await schedule_timer(
            e2e.sessionmaker, tenant_id=e2e.tenant_id, platform="slack", parent_channel_id="D1",
            thread_id=chat, requester_account_id=e2e.account_id, requester_external_user_id=PERSON,
            target_ma_agent_id=e2e.agent_id, target_name="e2e", note=note,
            fire_at=datetime.now(UTC) + timedelta(hours=1),
        )  # fmt: skip
        async with e2e.sessionmaker.begin() as db:
            await db.execute(text("UPDATE task_continuations SET available_at = now()"))
        await poll_wakes_once(
            e2e.sessionmaker, platform="slack", open_thread=app._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
            now=datetime.now(UTC) + timedelta(seconds=1),
        )  # fmt: skip
        while tasks := list(app._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await asyncio.gather(*tasks)


async def test_a_slack_channel_mention_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello from the harness"))
    e2e.gateway.script(
        [say("Hello from the harness", usage=Usage(input_tokens=100, output_tokens=20))]
    )

    posted = await SelfHostedSlack(e2e=e2e).mention("Say hello")

    assert any("Hello from the harness" in text for text in posted), posted
    await billed_once(e2e, 100, 20)


async def test_a_slack_private_message_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello in private"))
    e2e.gateway.script([say("Hello in private", usage=Usage(input_tokens=100, output_tokens=20))])

    posted = await SelfHostedSlack(e2e=e2e).direct_message("Say hello")

    assert any("Hello in private" in text for text in posted), posted
    await billed_once(e2e, 100, 20)


async def test_a_timer_runs_in_a_slack_private_chat_opened_from_a_channel(e2e: E2E) -> None:
    """An agent on Claude is refused there (`provider_at_fire`); this one never was."""
    e2e.pi.script(replying("Time to stretch"))
    usage = Usage(input_tokens=100, output_tokens=20)
    e2e.gateway.script([say("Time to stretch", usage=usage), say("Time to stretch", usage=usage)])

    await SelfHostedSlack(e2e=e2e).direct_message("Say hello", timer="remind me to stretch")

    asked = [str(command) for command in e2e.pi.records("command")]
    assert sum("remind me to stretch" in each for each in asked) == 1, asked
    async with e2e.sessionmaker() as db:
        [[status, why]] = await db.execute(
            text("SELECT status, skip_reason FROM task_continuations")
        )
    assert (status, why) == ("delivered", None)


# Teams names its organisations and people by Entra id.
ENTRA_TENANT, ENTRA_PERSON = str(uuid.UUID(int=1)), str(uuid.UUID(int=2))
TEAMS_CHANNEL = "19:e2e@thread.tacv2"


@pytest.fixture
async def teams_e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(
        sm, tmp_path, monkeypatch, platform="teams", workspace_id=ENTRA_TENANT, person=ENTRA_PERSON
    ) as kit:
        yield kit


@dataclass
class SelfHostedTeams(TeamsDriver):
    """The Teams service over the kit's turn parts; the Bot Framework API is faked."""

    e2e: Any = None

    def _runtime(self, *args: Any, **kwargs: Any) -> TeamsRuntime:
        runtime = super()._runtime(*args, **kwargs)
        deps = self.e2e.deps
        runtime.settings.mcp = deps.mcp
        return replace(runtime, turn_deps=deps, anthropic=deps.anthropic)

    async def mention(self, text: str) -> list[str]:
        return await self.dispatch_turn(
            sessionmaker=self.e2e.sessionmaker,
            router=MARouter(),
            tenant_id=self.e2e.tenant_id,
            workspace_id=ENTRA_TENANT,
            channel_id=TEAMS_CHANNEL,
            user_id=ENTRA_PERSON,
            text=text,
        )


async def test_a_teams_channel_mention_gets_a_self_hosted_reply(teams_e2e: E2E) -> None:
    teams_e2e.pi.script(replying("Hello on Teams"))
    teams_e2e.gateway.script(
        [say("Hello on Teams", usage=Usage(input_tokens=100, output_tokens=20))]
    )

    posted = await SelfHostedTeams(e2e=teams_e2e).mention("Say hello")

    assert any("Hello on Teams" in text for text in posted), posted
    await billed_once(teams_e2e, 100, 20)


WEB_URL = "https://web.example.com"


def no_anthropic(request: httpx.Request) -> httpx.Response:
    raise AssertionError(f"a self-hosted web chat reached Anthropic: {request.url}")


async def web_chat(e2e: E2E, text: str) -> dict[str, Any]:
    """A team member signed in to the web app, on the account their Slack identity holds, sends
    `text` in a new chat through the app's own routes; the event that ends its stream."""
    token, now = new_session_token(), datetime.now(UTC)
    async with e2e.sessionmaker.begin() as db:
        person = await web_people.upsert_member(
            db,
            tenant_id=e2e.tenant_id,
            account_id=e2e.account_id,
            display_name="Ada",
            workspace_name="Acme",
            email="ada@example.com",
            new_person_id=uuid.uuid4(),
        )
        login = await web_logins.prove_account(
            db, provider="slack", subject=PERSON, display_name="Ada", now=now
        )
        await web_sessions.create_session(
            db,
            token_sha256=token_sha256(token),
            provider="slack",
            issuer="",
            subject=PERSON,
            people=[person],
            ttl=timedelta(days=1),
            now=now,
            login_id=login.login_id,
        )
    settings = Settings(_env_file=None)  # pyright: ignore[reportCallIssue]
    web = WebSettings.model_validate({"public_url": WEB_URL, "render_interval_s": 0.01})
    # As on an install with no Anthropic key, whose agents are all Daimon's own records.
    keyless = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(no_anthropic)),
    )
    turns = WebTurns(settings, web, replace(e2e.deps, anthropic=keyless))
    async with httpx.AsyncClient() as http:
        runtime = WebRuntime(
            settings=settings,
            web=web,
            sessionmaker=e2e.sessionmaker,
            http_client=http,
            fernet=build_multifernet((Fernet.generate_key().decode(),)),
            turns=turns,
        )
        transport = httpx.ASGITransport(app=create_app(runtime))
        async with httpx.AsyncClient(transport=transport, base_url=WEB_URL) as client:
            client.cookies.set("__Host-daimon_web", token, domain="web.example.com")
            client.headers.update({"X-Daimon-Web": "1", "Origin": WEB_URL})
            [agent] = (await client.get("/api/chat/agents")).json()
            chat = (await client.post("/api/chat/sessions", json={"agent_id": agent["id"]})).json()
            sent = await client.post(
                f"/api/chat/sessions/{chat['id']}/messages",
                json={"id": str(uuid.uuid4()), "content": text, "attachments": []},
            )
            await turns.drain(10)
    frames = [
        json.loads(line.removeprefix("data: "))
        for line in sent.text.splitlines()
        if line.startswith("data: ")
    ]
    return frames[-1]


async def test_a_web_chat_gets_a_self_hosted_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("Hello on the web"))
    e2e.gateway.script([say("Hello on the web", usage=Usage(input_tokens=100, output_tokens=20))])

    done = await web_chat(e2e, "Say hello")

    assert done["type"] == "done" and "Hello on the web" in done["message"]["content"], done
    await billed_once(e2e, 100, 20)


async def fire_due_routines(e2e: E2E) -> None:
    """One scheduler tick, as the scheduler process builds it, run to completion."""
    fire = await _build_fire(
        client=e2e.deps.anthropic,
        sm=e2e.sessionmaker,
        settings=Settings(_env_file=None),  # pyright: ignore[reportCallIssue]
        deployment_default=DeploymentDefault(),
        resolver_cache=new_resolver_cache(),
        dm_turn_deps=e2e.deps,
    )
    dispatcher = await run_one_tick(
        now=datetime.now(UTC),
        sm=e2e.sessionmaker,
        fire=fire,
        max_age=timedelta(minutes=15),
        max_concurrent_fires=4,
        dispatch_timeout_s=60.0,
    )
    await asyncio.wait_for(dispatcher.drain(), timeout=60)


async def test_a_routine_fires_unattended_and_gets_a_self_hosted_reply(
    e2e: E2E, instant_routine_file_settle: None
) -> None:
    e2e.pi.script(replying("The daily digest"))
    e2e.gateway.script([say("The daily digest", usage=Usage(input_tokens=100, output_tokens=20))])
    async with e2e.sessionmaker.begin() as db:
        routine = await create_routine(
            db,
            tenant_id=e2e.tenant_id,
            created_by_user_id=PERSON,
            agent_id=e2e.agent_id,
            agent_name="e2e",
            cron_expr="0 9 * * *",
            timezone_="UTC",
            trigger_message="Post the daily digest",
            next_fire_at=datetime.now(UTC) - timedelta(minutes=1),
            destination_kind="channel",
            destination_id=CHANNEL,
        )

    await fire_due_routines(e2e)

    async with e2e.sessionmaker() as db:
        fired = await get_routine(db, routine.id, tenant_id=e2e.tenant_id)
    assert fired is not None and fired.last_error is None, fired
    assert fired.delivery_status == "pending", fired
    assert "The daily digest" in (fired.delivery_payload or ""), fired
    await billed_once(e2e, 100, 20)
    # Nobody opted the routine into its sandbox, so pi is given no built-in to write with.
    [start] = e2e.pi.records("start")
    assert "write" not in {tool["name"] for tool in json.loads(start["bridge"])["tools"]}


async def test_a_workflow_step_pinned_to_a_self_hosted_model_gets_its_reply(e2e: E2E) -> None:
    e2e.pi.script(replying("The weekly summary"))
    e2e.gateway.script([say("The weekly summary", usage=Usage(input_tokens=100, output_tokens=20))])
    step = {"kind": "agent", "agent": "e2e", "model": MODEL, "instructions": "Sum up the week."}
    nodes = {"a": {**step, "next": "f"}, "f": {"kind": "finish"}}
    async with e2e.sessionmaker() as db:
        tenant = await tenants.get_tenant(db, e2e.tenant_id)
        world = await make_world(db, nodes, "a", tenant=tenant, home=CHANNEL)
        owner = await accounts.get_account(db, world.owner)
        await make_platform_principal(
            db, tenant=tenant, account=owner, platform="slack", external_id="U2"
        )
        await set_funding_mode(db, tenant_id=e2e.tenant_id, funding_mode="prepaid")
        await db.commit()
    # As the scheduler builds it on an install with no Anthropic key.
    settings = Settings(_env_file=None, features={"workflows": "on"})  # pyright: ignore[reportCallIssue]
    keyless = AsyncAnthropic(
        api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(no_anthropic)),
    )
    turn = HeadlessLaneTurn(
        keyless,
        e2e.sessionmaker,
        settings,
        DeploymentDefault(),
        new_resolver_cache(),
        provider=ProviderLaneTurn(replace(e2e.deps, anthropic=keyless)),
    )
    executor = AgentStepExecutor(e2e.sessionmaker, settings, turn)
    engine = WorkflowEngine(e2e.sessionmaker, settings, {"agent": executor}, owner="w1")
    run = await start_run(
        e2e.sessionmaker,
        settings,
        tenant_id=e2e.tenant_id,
        start=world.start(),
        now=datetime.now(UTC),
    )
    assert isinstance(run, RunRow), run

    for _ in range(10):
        await run_once(engine)
        if (await world.get(run.id)).status != "running":
            break

    finished = await world.get(run.id)
    ran = (await world.steps(run.id))["a"]
    assert finished.status == "succeeded", (finished, ran)
    assert "The weekly summary" in (ran.summary or ""), ran
    await billed_once(e2e, 100, 20)


async def test_a_reply_at_its_time_limit_shows_what_a_claude_reply_shows(
    e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    async with e2e.sessionmaker.begin() as db:
        await set_feature_value(
            db,
            tenant_id=e2e.tenant_id,
            target=FeatureTarget("workspace"),
            key="turn_time_limit",
            value="15",
            set_by=None,
            surface="cli",
        )
    # The shortest limit a workspace can set, in seconds a test can wait.
    seconds = {15: 10.0}
    monkeypatch.setattr("daimon.core.turn.admission.limit_ceiling_s", seconds.__getitem__)
    e2e.pi.script([PROMPT, {"hang": {}}])

    started = time.monotonic()
    posted = await SelfHostedSlack(e2e=e2e).mention("Take your time")

    assert e2e.pi.records("command"), "the reply was with the agent when its time ran out"
    assert time.monotonic() - started >= seconds[15]
    assert any("This took too long, so Daimon stopped waiting." in text for text in posted), posted
    assert not any("AI service failed" in text for text in posted), posted


# Discord names its servers, rooms and people by snowflake.
GUILD, ROOM, MEMBER = "710000099", "4241", "555000111"


@pytest.fixture
async def discord_e2e(
    db_committing_engine: AsyncEngine,
    db_clean: None,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncIterator[E2E]:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with selfhosted_e2e(
        sm, tmp_path, monkeypatch, platform="discord", workspace_id=GUILD, person=MEMBER
    ) as kit:
        yield kit


@dataclass
class SelfHostedDiscord(DiscordDriver):
    """The Discord bot over the kit's turn parts."""

    e2e: Any = None

    def _make_runtime(self, *args: Any, **kwargs: Any) -> DiscordRuntime:
        runtime = super()._make_runtime(*args, **kwargs)
        deps = self.e2e.deps
        runtime.settings.mcp = deps.mcp
        return replace(runtime, turn_deps=deps, anthropic=deps.anthropic)

    def _make_bot(self, runtime: DiscordRuntime) -> DaimonBot:
        bot = super()._make_bot(runtime)
        # A member of the server.
        bot.membership_resolver = FixtureMembershipResolver(MEMBER)  # type: ignore[assignment]
        deps = replace(bot.runtime.turn_deps, membership_resolver=bot.membership_resolver)
        bot.runtime = replace(bot.runtime, turn_deps=deps)
        return bot

    async def channel_timer_comes_due(self, monkeypatch: pytest.MonkeyPatch, work: str) -> str:
        """A timer the agent set in a channel, polled once it is due; what the bot posted there.
        The owner's access to the channel is taken as proved (the adapter's own tests prove
        the REST check)."""
        e2e = self.e2e
        request = ContinuationRequest(
            tenant_id=e2e.tenant_id,
            platform="discord",
            parent_channel_id=ROOM,
            thread_id=f"{CHANNEL_SCOPE_PREFIX}{uuid.uuid4()}",
            requester_account_id=e2e.account_id,
            requester_external_user_id=MEMBER,
            target_ma_agent_id=e2e.agent_id,
            target_name="e2e",
            requested_work=work,
            reason="timer",
            idempotency_key=uuid.uuid4(),
        )
        await enqueue_wake(
            e2e.sessionmaker, request, available_at=datetime.now(UTC) - timedelta(seconds=1)
        )
        return await self.poll_timers(monkeypatch)

    async def poll_timers(self, monkeypatch: pytest.MonkeyPatch) -> str:
        e2e = self.e2e
        member = MagicMock(spec=discord.Member)
        member.id, member.roles = MEMBER, []
        member.guild = MagicMock(owner_id=1)
        member.guild_permissions = discord.Permissions.none()
        monkeypatch.setattr(
            timer_delivery,
            "require_channel_timer_access",
            AsyncMock(return_value=ChannelAccess(member=member, category_id=None)),
        )
        bot = self._make_bot(self._make_runtime(e2e.sessionmaker, MARouter()))
        channel = MagicMock(send=AsyncMock())
        bot.get_partial_messageable = MagicMock(return_value=channel)  # pyright: ignore[reportAttributeAccessIssue]
        await poll_wakes_once(
            e2e.sessionmaker,
            platform="discord",
            open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
            now=datetime.now(UTC),
        )
        for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task
        return "".join(call.kwargs["content"] for call in channel.send.await_args_list)

    async def mention(self, text: str) -> list[str]:
        """`text` in thread 4242 of the room; what the bot posted there."""
        e2e = self.e2e
        return await self.dispatch_turn(
            sessionmaker=e2e.sessionmaker,
            router=MARouter(),
            tenant_id=e2e.tenant_id,
            workspace_id=GUILD,
            channel_id=str(int(ROOM) + 1),
            user_id=MEMBER,
            text=text,
        )

    async def watch_reports_by_dm(self, monkeypatch: pytest.MonkeyPatch, event: str) -> str:
        """A watch the member made in thread 4242 to report in their DM, fired by a post to its
        secret link; what the bot sent to that DM. The post is stored as the link's database
        port stores it (the sidecar's own tests prove the port)."""
        e2e, now = self.e2e, datetime.now(UTC)
        monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
        made_in = ContinuationRequest(
            tenant_id=e2e.tenant_id,
            platform="discord",
            parent_channel_id=ROOM,
            thread_id=str(int(ROOM) + 1),
            requester_account_id=e2e.account_id,
            requester_external_user_id=MEMBER,
            target_ma_agent_id=e2e.agent_id,
            target_name="e2e",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )
        fired = made_in.model_copy(
            update={"reason": "watch_report", "idempotency_key": uuid.uuid4()}
        )
        async with e2e.sessionmaker.begin() as db:
            await watches.set_watch_control(db, scope="global", enabled=True)
            await set_feature_value(
                db,
                tenant_id=e2e.tenant_id,
                target=FeatureTarget("workspace"),
                key="direct_messages",
                value="on",
                set_by=None,
                surface="cli",
            )
            watch, _token = await watches.register_callback_watch(
                db,
                made_in,
                instructions="Summarize the posted event.",
                lifetime=timedelta(days=1),
                now=now,
                delivery="dm",
            )
            await enqueue_wake(db, fired, available_at=now - timedelta(seconds=1))
            add_firing(db, fired.idempotency_key, watch, [{"body": event}])
        return await self.poll_watch_reports()

    async def poll_watch_reports(self, *, member_left: bool = False) -> str:
        e2e = self.e2e
        runtime = self._make_runtime(e2e.sessionmaker, MARouter())
        runtime.settings.mcp_identity = McpIdentitySettings()
        runtime.settings.direct_message_policies = {}
        bot = self._make_bot(runtime)
        dm = MagicMock(send=AsyncMock())
        member = MagicMock(bot=False, create_dm=AsyncMock(return_value=dm))
        guild = MagicMock(get_member=MagicMock(return_value=member))
        guild.fetch_member = AsyncMock(return_value=member)
        if member_left:
            bot.membership_resolver = FixtureMembershipResolver()  # type: ignore[assignment]
            gone = MagicMock(status=404, reason="Not Found")
            unknown = discord.NotFound(gone, {"code": 10007, "message": "Unknown Member"})
            guild.fetch_member = AsyncMock(side_effect=unknown)
        bot.get_guild = MagicMock(return_value=guild)  # pyright: ignore[reportAttributeAccessIssue]
        await poll_watch_reports_once(
            e2e.sessionmaker,
            platform="discord",
            open_report=bot._open_watch_report,  # pyright: ignore[reportPrivateUsage]
            now=datetime.now(UTC),
        )
        for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task
        return "".join(call.kwargs["content"] for call in dm.send.await_args_list)


async def test_a_timer_the_agent_set_gets_a_self_hosted_reply_when_due(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    discord_e2e.pi.script(replying("Time to stretch"))
    discord_e2e.gateway.script(
        [say("Time to stretch", usage=Usage(input_tokens=100, output_tokens=20))]
    )

    posted = await SelfHostedDiscord(e2e=discord_e2e).channel_timer_comes_due(
        monkeypatch, "remind the room to stretch"
    )

    assert "Time to stretch" in posted, posted
    await billed_once(discord_e2e, 100, 20)


async def unavailable(request: Request, call_next: CallNext) -> Response:
    return JSONResponse({"detail": "down"}, 503, headers={"Retry-After": "0"})


async def due_again(e2e: E2E) -> None:
    """The harness is back, and the wait of what it could not run is over."""
    e2e.fault = None
    async with e2e.sessionmaker.begin() as db:
        # A second ago: the database's clock may run ahead of the poll's.
        await db.execute(
            text("UPDATE task_continuations SET available_at = now() - interval '1 second'")
        )


async def bindings(e2e: E2E) -> int | None:
    async with e2e.sessionmaker() as db:
        return await db.scalar(text("SELECT count(*) FROM provider_binding"))


async def test_a_timer_due_while_the_harness_is_away_runs_once_it_is_back(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    discord_e2e.pi.script(replying("Time to stretch"))
    discord, discord_e2e.fault = SelfHostedDiscord(e2e=discord_e2e), unavailable
    assert not await discord.channel_timer_comes_due(monkeypatch, "remind the room to stretch")
    kept = await bindings(discord_e2e)
    await due_again(discord_e2e)
    assert "Time to stretch" in await discord.poll_timers(monkeypatch)
    assert await bindings(discord_e2e) == kept, "each try runs on the same session"


async def test_a_report_due_while_the_harness_is_away_is_sent_once_it_is_back(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await discord_e2e.start_harness()
    discord = SelfHostedDiscord(e2e=discord_e2e)
    discord_e2e.pi.script(replying("I will watch the deploy"))
    await discord.mention("Watch it")
    discord_e2e.pi.script(replying("The deploy finished"))
    discord_e2e.fault = unavailable
    assert not await discord.watch_reports_by_dm(monkeypatch, "deploy finished")
    kept = await bindings(discord_e2e)
    await due_again(discord_e2e)
    assert "The deploy finished" in await discord.poll_watch_reports()
    assert await bindings(discord_e2e) == kept, "each try runs on the same session"


async def busy(request: Request, call_next: CallNext) -> Response:
    return JSONResponse({"detail": "busy"}, 429, headers={"Retry-After": "0"})


async def report_wake(e2e: E2E) -> tuple[str, str | None]:
    async with e2e.sessionmaker() as db:
        found = await db.execute(
            text("SELECT status, skip_reason FROM task_continuations WHERE reason = 'watch_report'")
        )
    [(status, reason)] = found.all()
    return status, reason


@pytest.mark.parametrize("member_left", [False, True])
async def test_a_report_a_busy_harness_never_took_runs_once_at_its_next_offer(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch, member_left: bool
) -> None:
    """Unless its owner left the server meanwhile: then that offer refuses it."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await discord_e2e.start_harness()
    discord = SelfHostedDiscord(e2e=discord_e2e)
    discord_e2e.pi.script(replying("I will watch the deploy"))
    await discord.mention("Watch it")
    spent = len(await discord_e2e.ledger())
    discord_e2e.pi.script(replying("The deploy finished"))
    discord_e2e.gateway.script(
        [say("The deploy finished", usage=Usage(input_tokens=200, output_tokens=40))]
    )
    discord_e2e.fault = busy
    assert await discord.watch_reports_by_dm(monkeypatch, "deploy finished") == ""
    assert await report_wake(discord_e2e) == ("pending", None)
    assert len(await discord_e2e.ledger()) == spent, "nothing ran"

    await due_again(discord_e2e)
    sent = await discord.poll_watch_reports(member_left=member_left)
    assert await discord.poll_watch_reports() == "", "and never again"

    assert sent.count("The deploy finished") == (0 if member_left else 1), sent
    assert await report_wake(discord_e2e) == (
        ("skipped", "admission_denied:invoker_not_allowed") if member_left else ("delivered", None)
    )
    charged = [-row.delta_usd for row in (await discord_e2e.ledger())][spent:]
    assert charged == ([] if member_left else [cost(200, 40) * MARKUP]), charged


async def test_a_report_whose_self_hosted_turn_failed_ends_as_that_though_its_owner_left(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A failed turn has no answer to withhold: who may have the next one is asked then, as
    `test_a_dm_report_whose_turn_failed_ends_as_that_and_the_next_one_is_refused` shows."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await discord_e2e.start_harness()
    discord = SelfHostedDiscord(e2e=discord_e2e)
    discord_e2e.pi.script(replying("I will watch the deploy"))
    await discord.mention("Watch it")
    failed = {"role": "assistant", "content": [], "stopReason": "error"}
    discord_e2e.pi.script([PROMPT, {"emit": {"type": "message_end", "message": failed}}, SETTLED])

    async def left(request: Request, call_next: CallNext) -> Response:
        if request.method == "POST" and request.url.path == "/v0/turns":
            async with discord_e2e.sessionmaker.begin() as db:
                await mark_principal_foreign(db, account_id=discord_e2e.account_id)
        return await call_next(request)

    discord_e2e.fault = left
    assert await discord.watch_reports_by_dm(monkeypatch, "deploy finished") == ""
    assert await report_wake(discord_e2e) == ("skipped", "dispatch_failed")


@pytest.mark.parametrize(
    ("changes", "copies", "end"),
    [
        (("provider_removed",), 1, ("delivered", None)),
        (("provider_removed", "room_sealed"), 0, ("cancelled", "watch_revoked")),
        (("owner_is_a_guest",), 0, ("skipped", "admission_denied:client_requester")),
    ],
    ids=["provider_removed", "and_its_room_sealed", "owner_is_a_guest"],
)
async def test_a_self_hosted_report_stays_back_only_for_who_may_read_it(
    discord_e2e: E2E,
    monkeypatch: pytest.MonkeyPatch,
    changes: tuple[str, ...],
    copies: int,
    end: tuple[str, str | None],
) -> None:
    """The harness answers, and something changes before the answer leaves. Which provider may
    serve the next turn says nothing of who may read this one, nor hides what does."""
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await discord_e2e.start_harness()
    discord = SelfHostedDiscord(e2e=discord_e2e)
    discord_e2e.pi.script(replying("I will watch the deploy"))
    await discord.mention("Watch it")
    discord_e2e.pi.script(replying("The deploy finished"))

    async def changed(request: Request, call_next: CallNext) -> Response:
        answer = await call_next(request)
        if request.method == "POST" and request.url.path == "/v0/turns":
            async with discord_e2e.sessionmaker.begin() as db:
                if "provider_removed" in changes:
                    await db.execute(text("DELETE FROM selfhosted_setups"))
                if "room_sealed" in changes:
                    policy = TenantAccessPolicy(sealed_channel_ids=(ROOM,))
                    await seed_access_policy(db, tenant_id=discord_e2e.tenant_id, policy=policy)
                if "owner_is_a_guest" in changes:
                    await mark_principal_foreign(db, account_id=discord_e2e.account_id)
        return answer

    discord_e2e.fault = changed
    sent = await discord.watch_reports_by_dm(monkeypatch, "deploy finished")

    async with discord_e2e.sessionmaker() as db:
        left = await configured_providers(db, tenant_id=discord_e2e.tenant_id)
    assert ("selfhosted" in left) is ("provider_removed" not in changes)
    assert len(discord_e2e.pi.records("start")) == 2, "the report's turn ran"
    assert (sent.count("The deploy finished"), await report_wake(discord_e2e)) == (copies, end), (
        sent
    )


async def test_a_watch_reports_a_self_hosted_reply_in_its_owners_dm(
    discord_e2e: E2E, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The report runs read-only: pi is given no built-in, where the thread's reply had one."""
    # The report is a conversation of its own, beside the thread's, on one harness.
    monkeypatch.setenv("HARNESS_SESSION_MODE", "multi")
    await discord_e2e.start_harness()
    discord = SelfHostedDiscord(e2e=discord_e2e)
    discord_e2e.pi.script(replying("I will watch the deploy"))
    discord_e2e.gateway.script(
        [say("I will watch the deploy", usage=Usage(input_tokens=100, output_tokens=20))]
    )
    assert any("I will watch the deploy" in text for text in await discord.mention("Watch it"))
    discord_e2e.pi.script(replying("The deploy finished"))
    discord_e2e.gateway.script(
        [say("The deploy finished", usage=Usage(input_tokens=200, output_tokens=40))]
    )

    sent = await discord.watch_reports_by_dm(monkeypatch, "deploy finished")

    assert "The deploy finished" in sent, sent
    debits = sorted(-row.delta_usd for row in await discord_e2e.ledger())
    assert debits == [cost(100, 20) * MARKUP, cost(200, 40) * MARKUP], debits
    replied, reported = (
        {tool["name"] for tool in json.loads(start["bridge"])["tools"]}
        for start in discord_e2e.pi.records("start")
    )
    assert "write" in replied and "write" not in reported, reported
