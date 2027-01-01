"""`schedule` and `schedules` through real stores: each job, each guard of the older tools
they front, and the same result as the older tool on the same input."""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from unittest.mock import AsyncMock

import daimon.adapters.mcp.tools.routines as routines_mod
import daimon.adapters.mcp.tools.schedules as schedules_mod
import httpx
import pytest
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.middleware.held_tools import held_tool_refusal
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.channels import Place
from daimon.adapters.mcp.tools.own_tool_texts import SCHEDULE_TEXT, SCHEDULES_TEXT
from daimon.adapters.mcp.tools.routine_run import RoutineRunQueued
from daimon.adapters.mcp.tools.routines import (
    _create_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _get_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _list_routines_impl,  # pyright: ignore[reportPrivateUsage]
    _update_routine_impl,  # pyright: ignore[reportPrivateUsage]
    _viewed,  # pyright: ignore[reportPrivateUsage]
    _views,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.schedules import (
    Action,
    Changed,
    Removed,
    Scheduled,
    ScheduleList,
    _schedule_impl,  # pyright: ignore[reportPrivateUsage]
    _schedules_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.timers import (
    Timer,
    _create_timer_impl,  # pyright: ignore[reportPrivateUsage]
    _list_timers_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.mcp.tools.watches import list_watches_impl, manage_watch_impl
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.channel_backend import set_channel_backend
from daimon.core.config import AnthropicSettings, DatabaseSettings, DiscordSettings, Settings
from daimon.core.continuity import timers
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.wakes import claim_wake
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.discord_membership import verify_discord_source
from daimon.core.features.deployment import env_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.private_job_words import PRIVATE_JOB_CONFIRMATION
from daimon.core.scope import DeploymentDefault
from daimon.core.security_audit import capture_decision
from daimon.core.stores import watches
from daimon.core.stores.agent_backends import put_revision
from daimon.core.stores.agent_tool_rules import set_rule
from daimon.core.stores.domain import (
    AccountRow,
    FeatureTarget,
    Role,
    RoutineRow,
    TenantRow,
    TurnOriginRow,
    WatchRow,
)
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.routines import claim_due_fireable, create_routine, get_routine
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.stores.turn_origins import bind_origin_session
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn_hold import TurnHold
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.watch_fixtures import install_poll_ports
from fastmcp.exceptions import ToolError
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ChannelRef
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_model_config
from pydantic import BaseModel, HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..harness import auth_identity, discord_turn_origin

AGENT = "agt_daimon"
PARENT, THREAD = "4241", "4242"
EVERY: dict[str, Any] = {"every": "0 9 * * 1", "timezone": "UTC"}
UNKNOWN = "Nothing you can see here has the id"
PUBLIC_URL = "https://mcp.example.com/mcp"


@dataclass
class _World:
    sm: async_sessionmaker[AsyncSession]
    runtime: McpRuntime
    tenant: TenantRow
    account: AccountRow
    auth: AuthIdentity

    @asynccontextmanager
    async def origin(self) -> AsyncIterator[TurnOriginRow]:
        async with discord_turn_origin(
            self.sm, self.tenant, self.account, parent_channel_id=PARENT, thread_id=THREAD
        ) as origin:
            yield origin

    async def routine(
        self,
        trigger: str = "post the Cedar digest",
        *,
        owner: str = "42",
        due: datetime | None = None,
    ) -> RoutineRow:
        async with self.sm.begin() as s:
            return await create_routine(
                s,
                tenant_id=self.tenant.id,
                created_by_user_id=owner,
                agent_id=AGENT,
                agent_name="daimon",
                cron_expr="0 9 * * 1",
                timezone_="UTC",
                trigger_message=trigger,
                next_fire_at=due or datetime.now(UTC) + timedelta(days=1),
            )

    async def reminder(self, note: str = "check the deploy") -> Timer:
        async with self.origin() as origin:
            made = await _schedule_impl(
                self.runtime, self.auth, do=note, at=_in(hours=2), origin_context_id=str(origin.id)
            )
        assert isinstance(made, Timer)
        return made

    async def watch(self) -> WatchRow:
        now = datetime.now(UTC)
        async with self.sm.begin() as db:
            await install_poll_ports(db)
            return await watches.register_poll_watch(
                db,
                ContinuationRequest(
                    tenant_id=self.tenant.id,
                    platform="discord",
                    parent_channel_id=PARENT,
                    thread_id=THREAD,
                    requester_account_id=self.account.id,
                    requester_external_user_id="42",
                    target_ma_agent_id=AGENT,
                    target_name="daimon",
                    requested_work=None,
                    reason="watch_fired",
                    idempotency_key=uuid.uuid4(),
                ),
                instructions="Report changes.",
                tool="read_thread",
                arguments={"thread_id": "4343"},
                projection=".rows",
                rule="change",
                interval=60,
                expires_at=now + timedelta(days=1),
                now=now,
            )

    async def stored(self, routine_id: uuid.UUID) -> RoutineRow | None:
        async with self.sm() as s:
            return await get_routine(s, routine_id, tenant_id=self.tenant.id)


def _in(**delta: float) -> str:
    return (datetime.now(UTC) + timedelta(**delta)).replace(microsecond=0).isoformat()


@pytest.fixture
async def world(
    committing_sessionmaker: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> _World:
    sm = committing_sessionmaker
    async with sm.begin() as s:
        tenant = await make_tenant(s, platform="discord")
        account = await make_account(s, tenant=tenant)
        # A watch binds its owner's platform identity and the live session in its thread.
        await make_platform_principal(
            s, platform="discord", external_id="42", tenant=tenant, account=account
        )
        await create_thread_session(
            s, tenant_id=tenant.id, platform="discord", thread_id=THREAD, channel_id=PARENT,
            account_id=account.id, ma_session_id="session-bound", ma_agent_id=AGENT,
        )  # fmt: skip
    agent = ma_agent(
        id=AGENT,
        name="daimon",
        model=ma_model_config("claude-sonnet-4-6", speed="standard"),
        metadata={MA_METADATA_KEY_TENANT: str(tenant.id), MA_METADATA_KEY_NAME: "daimon"},
    ).model_dump(mode="json")
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _req, _m: list_response([agent]))
    runtime = McpRuntime(
        session_factory=sm,
        client=build_fake_anthropic(router.dispatch),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test")),
            anthropic=AnthropicSettings(api_key=SecretStr("test")),
        ),
        deployment_default=DeploymentDefault(),
    )
    auth = auth_identity(
        account.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        external_id="g1",
        platform_user_id="42",
        chat_session_id="test-session",
        chat_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=AGENT),
    )
    # The platform's own check that the caller may post in the thread they deliver to.
    monkeypatch.setattr(
        routines_mod, "_resolve_discord_destination", AsyncMock(return_value=(PARENT, None))
    )
    monkeypatch.setattr(schedules_mod, "_discord_kind", AsyncMock(return_value="thread"))
    return _World(sm, runtime, tenant, account, auth)


_SAVED = (
    "agent_id", "agent_name", "cron_expr", "timezone", "trigger_message", "enabled",
    "catch_up_policy", "next_fire_at", "destination_kind", "destination_id", "channel_id",
    "made_in_channel_id", "source_channel_id", "source_thread_id", "created_by_user_id",
)  # fmt: skip


def _saved(row: RoutineRow) -> dict[str, Any]:
    return {name: getattr(row, name) for name in _SAVED}


async def test_schedule_makes_what_create_timer_and_create_routine_make(world: _World) -> None:
    async with world.origin() as origin:
        here = str(origin.id)
        at = _in(hours=2)
        old_timer = await _create_timer_impl(
            world.runtime, world.auth, origin_context_id=here, fire_at=at, note="check the deploy"
        )
        new_timer = await _schedule_impl(
            world.runtime, world.auth, do="check the deploy", at=at, origin_context_id=here
        )
        old_routine = await _create_routine_impl(
            world.runtime, world.auth, agent_name="daimon", cron_expr="0 9 * * 1",
            timezone="UTC", trigger_message="post the digest", destination_kind="thread",
            destination_id=THREAD, origin_context_id=here,
        )  # fmt: skip
        new_routine = await _schedule_impl(
            world.runtime, world.auth, do="post the digest", **EVERY, origin_context_id=here
        )
    assert isinstance(new_timer, Timer)
    assert new_timer.model_dump(exclude={"timer_id"}) == old_timer.model_dump(exclude={"timer_id"})
    async with world.sm() as s:
        rows = [
            await get_continuation(s, idempotency_key=uuid.UUID(t.timer_id))
            for t in (old_timer, new_timer)
        ]
    assert [
        (r.requester_external_user_id, r.target_ma_agent_id, r.platform) for r in rows if r
    ] == [("42", AGENT, "discord")] * 2, (
        "a reminder runs as the person who asked, in this conversation"
    )
    assert not isinstance(new_routine, Timer)
    assert _saved(new_routine) == _saved(old_routine), "delivered here: this thread"
    assert new_routine.created_by_user_id == "42", "its owner is the person asking"


async def test_schedule_private_uses_the_same_owner_gate(world: _World) -> None:
    async with world.origin() as origin:
        with pytest.raises(ToolError, match="Only the owner"):
            await _schedule_impl(
                world.runtime,
                world.auth,
                do="digest",
                **EVERY,
                origin_context_id=str(origin.id),
                private=True,
            )


async def test_schedules_private_switch_uses_the_same_owner_gate(world: _World) -> None:
    routine = await world.routine()
    with pytest.raises(ToolError, match="Only the owner"):
        await _schedules_impl(
            world.runtime,
            world.auth,
            action="change",
            id=str(routine.id),
            changes={"private": True},
        )


def test_schedules_tells_agent_when_owner_takeover_makes_job_shared() -> None:
    assert "This job became shared because its owner changed." in SCHEDULES_TEXT


@pytest.mark.parametrize(
    ("hosted", "backend", "confirmation"),
    [
        (False, "anthropic", None),
        (True, "anthropic", PRIVATE_JOB_CONFIRMATION),
        (
            True,
            "gemini",
            "This is a private job: it reads the rooms you can read and reports only to you. "
            "On Gemini it does not read your mail, calendar, tasks or documents. "
            "It cannot message other people or use the web.",
        ),
    ],
)
async def test_attended_owner_creates_switches_and_remakes_a_private_schedule(
    world: _World,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    hosted: bool,
    backend: Any,
    confirmation: str | None,
) -> None:
    """Its owner is told what it does not read by the save itself, which knows its agent."""
    if hosted:
        monkeypatch.setenv("DAIMON_FEATURES__PROVIDER_PRIVATE_JOBS", "on")
        world.runtime.settings.features = {"provider_private_jobs": "on"}
        env_features.cache_clear()  # a process reads its env once
        request.addfinalizer(env_features.cache_clear)
    async with world.sm.begin() as session:
        await put_revision(
            session, tenant_id=world.tenant.id, local=1, backend=backend, agent_name="daimon",
            agent_id=derive_agent_uuid(tenant_id=world.tenant.id, ma_agent_id=AGENT),
            digest="0" * 64, previous_local=None, preview_digest="0" * 64,
        )  # fmt: skip

    def told(reply: BaseModel) -> object:
        said = reply.model_dump(mode="json")
        return said.get("routine", said).get("confirmation")

    def discord_channel(request: httpx.Request) -> httpx.Response:
        channel = request.url.path.rsplit("/", 1)[1]
        return httpx.Response(
            200,
            json={
                "id": channel,
                "guild_id": "424242",
                "type": 11 if channel == THREAD else 0,
                "parent_id": PARENT,
            },
        )

    original_verify = verify_discord_source

    async def verify(token: str, **kwargs: Any) -> tuple[str, str | None]:
        return await original_verify(
            token, **kwargs, transport=httpx.MockTransport(discord_channel)
        )

    monkeypatch.setattr(routines_mod, "verify_discord_source", verify)
    world.runtime.settings.discord = DiscordSettings(bot_token=SecretStr("offline"))
    world.auth = replace(world.auth, external_id="424242")
    assert PRIVATE_JOB_CONFIRMATION in SCHEDULE_TEXT
    assert PRIVATE_JOB_CONFIRMATION in SCHEDULES_TEXT

    async with world.origin() as origin:
        async with world.sm.begin() as session:
            await bind_origin_session(
                session, origin_id=origin.id, chat_session_id="test-session",
                human_invocation=True,
            )  # fmt: skip
        made = await _schedule_impl(
            world.runtime, world.auth, do="digest", **EVERY,
            origin_context_id=str(origin.id), private=True,
        )  # fmt: skip
        assert not isinstance(made, Timer) and made.private
        assert told(made) == confirmation
        assert made.destination_kind == "dm" and made.destination_id == "42"
        assert (await world.stored(made.id)).private  # type: ignore[union-attr]
        with pytest.raises(ToolError, match="A private job reports to your private chat"):
            await _schedule_impl(
                world.runtime, world.auth, do="digest", **EVERY,
                deliver="here", origin_context_id=str(origin.id), private=True,
            )  # fmt: skip
        off = await _schedules_impl(
            world.runtime, world.auth, action="change", id=str(made.id),
            changes={"private": False},
        )  # fmt: skip
        assert isinstance(off, Changed) and off.after["private"] is False
        assert told(off) is None
        on = await _schedules_impl(
            world.runtime, world.auth, action="change", id=str(made.id),
            changes={"private": True},
        )  # fmt: skip
        assert isinstance(on, Changed) and on.after["private"] is True
        assert told(on) == confirmation
        with pytest.raises(ToolError, match="one-time reminder cannot be private"):
            await _schedule_impl(
                world.runtime, world.auth, do="once", at=_in(hours=2),
                origin_context_id=str(origin.id), private=True,
            )  # fmt: skip
        with pytest.raises(ToolError, match="true or false"):
            await _schedules_impl(
                world.runtime, world.auth, action="change", id=str(made.id),
                changes={"private": "true"},
            )  # fmt: skip
        removed = await _schedules_impl(world.runtime, world.auth, action="remove", id=str(made.id))
        assert isinstance(removed, Removed) and removed.remake["private"] is True
        shared = await world.routine()
        gone = await _schedules_impl(world.runtime, world.auth, action="remove", id=str(shared.id))
        assert isinstance(gone, Removed) and "private" not in gone.remake


@pytest.mark.parametrize(
    ("arguments", "refusal"),
    [
        ({}, "exactly one of `at`"),
        ({"at": "AT", **EVERY}, "exactly one of `at`"),
        ({"at": "AT", "deliver": "dm"}, "make a routine with `every`"),
        ({"at": "AT", "agent": "research-bot"}, "comes back to the agent in this conversation"),
        ({"every": "0 9 * * 1"}, "needs `timezone`"),
    ],
)
async def test_schedule_refuses_and_saves_nothing(
    world: _World, arguments: dict[str, Any], refusal: str
) -> None:
    if arguments.get("at") == "AT":
        arguments = {**arguments, "at": _in(hours=2)}
    async with world.origin() as origin:
        with pytest.raises(ToolError, match=refusal):
            await _schedule_impl(
                world.runtime, world.auth, do="x", origin_context_id=str(origin.id), **arguments
            )
    assert await _list_timers_impl(world.runtime, world.auth) == []
    assert await _list_routines_impl(world.runtime, world.auth) == []


async def test_schedule_delivers_to_a_place_given_by_name_or_link(
    world: _World, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`deliver` takes a name or link through the resolver `post` uses; what it resolves to
    is saved as the id would be, and a place it cannot name saves nothing."""
    asked: list[str] = []

    async def resolve(_runtime: object, _auth: object, to: str) -> Place:
        asked.append(to)
        if to == "#nowhere":
            raise ToolError('No channel or thread here you can see is called "#nowhere".')
        return Place(THREAD, "planning")

    monkeypatch.setattr(schedules_mod, "resolve_place", resolve)
    async with world.origin() as origin:
        here = str(origin.id)
        by_name = await _schedule_impl(
            world.runtime,
            world.auth,
            do="digest",
            **EVERY,
            deliver="#planning",
            origin_context_id=here,
        )
        by_id = await _schedule_impl(
            world.runtime, world.auth, do="digest", **EVERY, deliver=THREAD, origin_context_id=here
        )
        with pytest.raises(ToolError, match="#nowhere"):
            await _schedule_impl(
                world.runtime,
                world.auth,
                do="digest",
                **EVERY,
                deliver="#nowhere",
                origin_context_id=here,
            )
    assert asked == ["#planning", "#nowhere"], "an id never goes through the resolver"
    assert not isinstance(by_name, Timer) and not isinstance(by_id, Timer)
    assert _saved(by_name) == _saved(by_id)
    assert len(await _list_routines_impl(world.runtime, world.auth)) == 2


async def test_schedule_refuses_a_routine_for_a_caller_with_no_platform_identity(
    world: _World,
) -> None:
    """A routine always has an owner: nobody's routine is never saved."""
    nobody = replace(world.auth, platform_user_id=None)
    async with world.origin() as origin:
        with pytest.raises(ToolError, match="platform user identity"):
            await _schedule_impl(
                world.runtime, nobody, do="x", **EVERY, origin_context_id=str(origin.id)
            )
    assert await _list_routines_impl(world.runtime, world.auth) == []


async def test_a_reminder_that_could_never_run_here_is_refused_by_both_tools(
    world: _World,
) -> None:
    """In a channel moved to OpenAI, a new conversation saves neither kind; one already open
    on Claude stays there, so its reminder is kept."""
    async with world.sm.begin() as s:
        await set_channel_backend(
            s,
            ChannelRef(tenant_id=str(world.tenant.id), platform="discord", channel_id=PARENT),
            BackendConfig(backend="openai", model="gpt-5"),
        )
    at = _in(hours=2)
    async with discord_turn_origin(
        world.sm, world.tenant, world.account, parent_channel_id=PARENT, thread_id="4243"
    ) as origin:
        here = str(origin.id)
        with pytest.raises(ToolError, match="runs on OpenAI.*Nothing was saved"):
            await _create_timer_impl(
                world.runtime, world.auth, origin_context_id=here, fire_at=at, note="check"
            )
        with pytest.raises(ToolError, match="runs on OpenAI.*Nothing was saved"):
            await _schedule_impl(
                world.runtime, world.auth, do="check", at=at, origin_context_id=here
            )
    async with world.origin() as origin:
        await _schedule_impl(
            world.runtime, world.auth, do="check", at=at, origin_context_id=str(origin.id)
        )
    kept = await timers.list_timers(
        world.sm, tenant_id=world.tenant.id, account_id=world.account.id
    )
    assert [row.thread_id for row in kept] == [THREAD]


async def test_one_list_of_routines_reminders_and_watches_the_callers_own_by_default(
    world: _World,
) -> None:
    mine, theirs = await world.routine(), await world.routine("their digest", owner="77")
    timer, watch = await world.reminder(), await world.watch()
    listed = await _schedules_impl(world.runtime, world.auth, action="list")
    assert isinstance(listed, ScheduleList)
    assert [(item.kind, item.id) for item in listed.items] == [
        ("routine", str(mine.id)),
        ("reminder", timer.timer_id),
        ("watch", str(watch.id)),
    ]
    # Each part reads as its older tool lists it.
    assert [item.routine for item in listed.items if item.routine] == await _views(
        world.runtime, world.auth, await _list_routines_impl(world.runtime, world.auth)
    )
    assert [i.reminder for i in listed.items if i.reminder] == await _list_timers_impl(
        world.runtime, world.auth
    )
    assert [i.watch for i in listed.items if i.watch] == await list_watches_impl(
        world.runtime, world.auth
    )
    only = await _schedules_impl(world.runtime, world.auth, action="list", kind="reminder")
    assert isinstance(only, ScheduleList) and [i.kind for i in only.items] == ["reminder"]
    with pytest.raises(ToolError, match="Only an admin"):
        await _schedules_impl(world.runtime, world.auth, action="list", scope="all")
    admin = replace(world.auth, is_admin=True)
    own = await _schedules_impl(world.runtime, admin, action="list", kind="routine")
    every = await _schedules_impl(world.runtime, admin, action="list", kind="routine", scope="all")
    assert isinstance(own, ScheduleList) and isinstance(every, ScheduleList)
    assert [i.id for i in own.items] == [str(mine.id)], "an admin's list is theirs by default"
    assert {i.id for i in every.items} == {str(mine.id), str(theirs.id)}


async def test_a_few_words_name_one_routine_or_reminder_and_otherwise_change_nothing(
    world: _World,
) -> None:
    cedar = await world.routine("Post the Cedar digest to the team")
    birch = await world.routine("Post the Birch digest")
    timer = await world.reminder("check the Cedar deploy")
    shown = await _schedules_impl(world.runtime, world.auth, action="show", id="the Cedar digest")
    assert isinstance(shown, Scheduled) and (shown.kind, shown.id) == ("routine", str(cedar.id))
    assert shown.routine == await _viewed(
        world.runtime,
        world.auth,
        await _get_routine_impl(world.runtime, world.auth, routine_id=cedar.id),
    ), "as get_routine shows it"
    reminder = await _schedules_impl(world.runtime, world.auth, action="show", id="cedar deploy")
    assert isinstance(reminder, Scheduled) and reminder.reminder == timer
    with pytest.raises(ToolError, match=r"2 match 'cedar'") as several:
        await _schedules_impl(world.runtime, world.auth, action="pause", id="cedar")
    assert str(cedar.id) in str(several.value) and timer.timer_id in str(several.value)
    with pytest.raises(ToolError, match="Nothing of yours matches") as none:
        await _schedules_impl(world.runtime, world.auth, action="pause", id="the oak digest")
    assert str(birch.id) in str(none.value), "the candidates are listed"
    with pytest.raises(ToolError, match="by its id"):
        await _schedules_impl(world.runtime, world.auth, action="show", id="cedar", kind="watch")
    with pytest.raises(ToolError, match="is a routine, not a reminder"):
        await _schedules_impl(
            world.runtime, world.auth, action="remove", id=str(cedar.id), kind="reminder"
        )
    assert all(
        row is not None and row.enabled
        for row in [await world.stored(r.id) for r in (cedar, birch)]
    )


async def test_change_takes_set_flat_by_name_as_update_routine_does(world: _World) -> None:
    routine, twin = await world.routine(), await world.routine("twin")
    changes: dict[str, object] = {"every": "0 10 * * 1", "timezone": "Europe/Berlin"}
    changed = await _schedules_impl(
        world.runtime, world.auth, action="change", id=str(routine.id), changes=changes
    )
    assert isinstance(changed, Changed)
    assert (changed.before, changed.after) == ({"every": "0 9 * * 1", "timezone": "UTC"}, changes)
    old = await _update_routine_impl(
        world.runtime, world.auth, routine_id=twin.id, cron_expr="0 10 * * 1",
        timezone="Europe/Berlin",
    )  # fmt: skip
    assert _saved(changed.routine) | {"trigger_message": "twin"} == _saved(old)
    wrongs: list[tuple[dict[str, object], str]] = [
        ({"schedule": {"every": "0 8 * * 1"}}, "not one of them"),
        ({"every": {"cron": "0 8 * * 1"}}, "is text, flat"),
        ({}, "only the fields to change"),
        ({"catch_up": "always"}, "skip or run-once"),
    ]
    for wrong, refusal in wrongs:
        with pytest.raises(ToolError, match=refusal):
            await _schedules_impl(
                world.runtime, world.auth, action="change", id=str(routine.id), changes=wrong
            )
    stored = await world.stored(routine.id)
    assert stored is not None and stored.cron_expr == "0 10 * * 1", "a refused change saves nothing"


@pytest.mark.parametrize("surface", ["update_routine", "schedules"])
async def test_tool_writers_make_a_newer_private_job_shared_on_owner_transfer(
    world: _World, surface: str
) -> None:
    row = await world.routine(owner="43")
    async with world.sm.begin() as db:
        await db.execute(text("UPDATE routines SET private = true WHERE id = :id"), {"id": row.id})
    admin = replace(world.auth, is_admin=True)

    if surface == "update_routine":
        view = await _update_routine_impl(
            world.runtime, admin, routine_id=row.id, trigger_message="new words"
        )
    else:
        changed = await _schedules_impl(
            world.runtime, admin, action="change", id=str(row.id), changes={"do": "new words"}
        )
        assert isinstance(changed, Changed)
        view = changed.routine
    assert view.became_shared_because_owner_changed is True
    assert view.model_dump(mode="json")["became_shared_because_owner_changed"] is True
    stored = await world.stored(row.id)
    assert stored is not None
    assert stored.created_by_user_id == "42"
    assert stored.private is False
    assert "This job became shared because its owner changed." in SCHEDULES_TEXT


async def test_a_paused_routine_never_runs_and_one_run_now_claims_one_slot(
    world: _World,
) -> None:
    due = await world.routine(due=datetime.now(UTC) - timedelta(minutes=1))
    paused = await _schedules_impl(world.runtime, world.auth, action="pause", id=str(due.id))
    assert isinstance(paused, Scheduled) and paused.routine and not paused.routine.enabled

    async def claimed() -> set[uuid.UUID]:
        async with world.sm.begin() as s:
            return {row.id for row in await claim_due_fireable(s, now=datetime.now(UTC))}

    assert due.id not in await claimed(), "a paused routine is never claimed"
    with pytest.raises(ToolError, match="paused"):
        await _schedules_impl(world.runtime, world.auth, action="run", id=str(due.id))
    resumed = await _schedules_impl(world.runtime, world.auth, action="resume", id=str(due.id))
    assert isinstance(resumed, Scheduled) and resumed.routine and resumed.routine.enabled

    later = await world.routine("later")
    ran = await _schedules_impl(world.runtime, world.auth, action="run", id=str(later.id))
    assert isinstance(ran, RoutineRunQueued) and ran.routine_id == str(later.id)
    assert later.id in await claimed()
    assert later.id not in await claimed(), "one slot runs once"


async def test_remove_answers_with_what_schedule_makes_again(world: _World) -> None:
    async with world.origin() as origin:
        here = str(origin.id)
        made = await _schedule_impl(
            world.runtime, world.auth, do="post the digest", **EVERY, origin_context_id=here
        )
        assert not isinstance(made, Timer)
        removed = await _schedules_impl(world.runtime, world.auth, action="remove", id=str(made.id))
        assert isinstance(removed, Removed) and removed.owner == "42"
        assert "approvals and history do not come back" in removed.note
        assert removed.remake == {
            "do": "post the digest", "every": "0 9 * * 1", "timezone": "UTC",
            "deliver": THREAD, "catch_up": "skip", "agent": "daimon",
        }  # fmt: skip
        assert await world.stored(made.id) is None, "it stops now"
        again = await _schedule_impl(
            world.runtime,
            world.auth,
            **cast("dict[str, Any]", removed.remake),
            origin_context_id=here,
        )
    assert not isinstance(again, Timer) and _saved(again) == _saved(made)

    timer = await world.reminder()
    gone = await _schedules_impl(world.runtime, world.auth, action="remove", id=timer.timer_id)
    assert isinstance(gone, Removed)
    assert gone.remake == {"do": timer.note, "at": timer.fire_at.isoformat()}
    assert (
        await claim_wake(
            world.sm, idempotency_key=uuid.UUID(timer.timer_id), now=timer.fire_at + timedelta(1)
        )
        is None
    ), "a removed reminder never fires"
    with pytest.raises(ToolError, match=UNKNOWN):
        await _schedules_impl(world.runtime, world.auth, action="remove", id=timer.timer_id)


async def test_a_watch_is_shown_and_paused_here_and_its_other_steps_stay_with_its_tools(
    world: _World,
) -> None:
    watch = await world.watch()
    shown = await _schedules_impl(world.runtime, world.auth, action="show", id=str(watch.id))
    assert isinstance(shown, Scheduled)
    assert shown.watch == await manage_watch_impl(
        world.runtime, world.auth, watch_id=str(watch.id), action="show"
    )
    elsewhere: list[tuple[Action, str]] = [
        ("change", "update_watch"),
        ("resume", "resume_watch"),
        ("remove", "delete_watch"),
        ("run", "can't be run"),
    ]
    for action, tool in elsewhere:
        with pytest.raises(ToolError, match=tool):
            await _schedules_impl(world.runtime, world.auth, action=action, id=str(watch.id))
    paused = await _schedules_impl(world.runtime, world.auth, action="pause", id=str(watch.id))
    assert isinstance(paused, Scheduled) and paused.watch and paused.watch.status == "paused"
    assert paused.watch == await manage_watch_impl(
        world.runtime, world.auth, watch_id=str(watch.id), action="show"
    ), "as pause_watch leaves it"


async def test_a_held_turn_reaches_only_its_own_reminders(world: _World) -> None:
    assert held_tool_refusal("schedule") is None and held_tool_refusal("schedules") is None
    held = replace(world.auth, hold=TurnHold(platform="discord", channel_id=PARENT, client=False))
    routine, watch = await world.routine(), await world.watch()
    async with world.origin() as origin:
        timer = await _schedule_impl(
            world.runtime, held, do="check", at=_in(hours=1), origin_context_id=str(origin.id)
        )
        with pytest.raises(ToolError, match="only its reminders"):
            await _schedule_impl(
                world.runtime, held, do="x", **EVERY, origin_context_id=str(origin.id)
            )
    assert isinstance(timer, Timer)
    listed = await _schedules_impl(world.runtime, held, action="list")
    assert isinstance(listed, ScheduleList)
    assert [(i.kind, i.id) for i in listed.items] == [("reminder", timer.timer_id)]
    with capture_decision() as decision, pytest.raises(ToolError, match="only its reminders"):
        await _schedules_impl(world.runtime, held, action="list", kind="routine")
    assert decision.reason == "held_tool_not_allowed", "audited as the held allowlist audits"
    for target in (routine.id, watch.id):
        with pytest.raises(ToolError, match=UNKNOWN):
            await _schedules_impl(world.runtime, held, action="pause", id=str(target))
    assert isinstance(
        await _schedules_impl(world.runtime, held, action="remove", id=timer.timer_id), Removed
    )


async def test_a_workflow_step_lists_and_shows_but_changes_no_automation(world: _World) -> None:
    step = replace(world.auth, workflow_run_id=uuid.uuid4())
    routine = await world.routine()
    with pytest.raises(ToolError, match="cannot change automations"):
        await _schedule_impl(world.runtime, step, do="x", **EVERY)
    async with world.origin() as origin:
        reminder = await _schedule_impl(
            world.runtime, step, do="check", at=_in(hours=1), origin_context_id=str(origin.id)
        )
    assert isinstance(reminder, Timer), (
        "a reminder is no automation: create_timer's own checks decide"
    )
    for action in ("change", "pause", "resume", "run", "remove"):
        with pytest.raises(ToolError, match="cannot change automations"):
            await _schedules_impl(world.runtime, step, action=action, id=str(routine.id))
    assert isinstance(await _schedules_impl(world.runtime, step, action="list"), ScheduleList)
    shown = await _schedules_impl(world.runtime, step, action="show", id=str(routine.id))
    assert isinstance(shown, Scheduled)
    assert (await world.stored(routine.id)) == routine, "nothing changed"


async def test_with_routines_off_a_reminder_still_works_and_a_routine_is_refused(
    world: _World,
) -> None:
    routine = await world.routine()
    async with world.sm.begin() as s:
        await set_feature_value(
            s, tenant_id=world.tenant.id, target=FeatureTarget("workspace"), key="routines",
            value="off", set_by=None, surface="chat",
        )  # fmt: skip
    timer = await world.reminder()
    listed = await _schedules_impl(world.runtime, world.auth, action="list")
    assert isinstance(listed, ScheduleList)
    assert [(i.kind, i.id) for i in listed.items] == [("reminder", timer.timer_id)]
    assert any("turned off" in note for note in listed.notes)
    for action in ("show", "pause", "remove"):
        with pytest.raises(ToolError, match="turned off"):
            await _schedules_impl(world.runtime, world.auth, action=action, id=str(routine.id))
    with pytest.raises(ToolError, match="turned off"):
        await _schedules_impl(world.runtime, world.auth, action="list", kind="routine")
    with pytest.raises(ToolError, match="Nothing of yours matches") as unmatched:
        await _schedules_impl(world.runtime, world.auth, action="show", id="the oak digest")
    assert timer.timer_id in str(unmatched.value), "the reminders it searched are listed"
    assert str(routine.id) not in str(unmatched.value), "a part that is Off is not searched"
    async with world.origin() as origin:
        with pytest.raises(ToolError, match="turned off"):
            await _schedule_impl(
                world.runtime, world.auth, do="x", **EVERY, origin_context_id=str(origin.id)
            )
    assert await world.stored(routine.id) == routine


async def test_a_deny_on_listing_routines_keeps_them_out_of_the_list_and_of_words(
    world: _World,
) -> None:
    routine, timer = await world.routine("post the Cedar digest"), await world.reminder()
    async with world.sm.begin() as s:
        await set_rule(
            s, tenant_id=world.tenant.id, agent_id=AGENT, agent_name="daimon",
            tool_key="daimon-mcp/list_routines", channel_id=None, server_url=PUBLIC_URL,
            rule="deny", scope="chat", set_by="admin", actor=Subject(is_admin=True),
        )  # fmt: skip
    settings = world.runtime.settings
    runtime = replace(
        world.runtime,
        settings=settings.model_copy(
            update={
                "tool_safety": ToolSafetyPolicy(enabled=True, agent_rules=True),
                "mcp": settings.mcp.model_copy(update={"public_url": HttpUrl(PUBLIC_URL)}),
            }
        ),
    )
    listed = await _schedules_impl(runtime, world.auth, action="list")
    assert isinstance(listed, ScheduleList)
    assert [(i.kind, i.id) for i in listed.items] == [("reminder", timer.timer_id)]
    with pytest.raises(ToolError, match='denies "List routines"'):
        await _schedules_impl(runtime, world.auth, action="list", kind="routine")
    with pytest.raises(ToolError, match="Nothing of yours matches") as unmatched:
        await _schedules_impl(runtime, world.auth, action="show", id="cedar")
    assert str(routine.id) not in str(unmatched.value) and timer.timer_id in str(unmatched.value)


async def test_what_the_caller_may_not_see_reads_as_an_id_that_does_not_exist(
    world: _World,
) -> None:
    """Another person's routine or reminder: one answer, the same as for no such id, and
    nothing removed. The caller's own reminder set past an isolated channel's line (in it,
    or for its own agent) is not shown, and is removed as cancel_timer removes it, with
    its note withheld."""
    async with world.sm.begin() as s:
        other = await make_account(s, tenant=world.tenant)
        await seed_access_policy(
            s,
            tenant_id=world.tenant.id,
            policy=TenantAccessPolicy(
                channel_rules={"9000": ChannelRule(readers="own", writers="own")},
                agent_rules={"secret": AgentRule(runs_in=("9000",))},
            ),
        )
    theirs = await world.routine("their digest", owner="77")
    fire = datetime.now(UTC) + timedelta(hours=2)
    hidden: list[uuid.UUID] = []
    for parent, agent, owner in ((PARENT, "daimon", other), ("9000", "daimon", world.account),
                                 (PARENT, "secret", world.account)):  # fmt: skip
        hidden.append(
            await timers.schedule_timer(
                world.sm,
                tenant_id=world.tenant.id,
                platform="discord",
                parent_channel_id=parent,
                thread_id=f"{parent}{agent}",
                requester_account_id=owner.id,
                requester_external_user_id="42",
                target_ma_agent_id=AGENT,
                target_name=agent,
                note=f"private note {parent}",
                fire_at=fire,
            )  # fmt: skip
        )

    def blanked(err: pytest.ExceptionInfo[ToolError], ref: object) -> str:
        return str(err.value).replace(str(ref), "<id>")

    with pytest.raises(ToolError, match=UNKNOWN) as missing:
        await _schedules_impl(world.runtime, world.auth, action="show", id=str(uuid.uuid4()))
    expected = str(missing.value).split(" has the id ")[0]
    for ref in (theirs.id, *hidden):
        for action in ("show", "remove") if ref in (theirs.id, hidden[0]) else ("show",):
            with pytest.raises(ToolError, match=UNKNOWN) as refused:
                await _schedules_impl(world.runtime, world.auth, action=action, id=str(ref))
            assert "private note" not in str(refused.value)
            assert blanked(refused, ref).startswith(expected), "one answer for both"
    for ref in hidden[1:]:
        gone = await _schedules_impl(world.runtime, world.auth, action="remove", id=str(ref))
        assert isinstance(gone, Removed) and gone.remake == {} and gone.owner is None
        assert "private note" not in gone.model_dump_json() and "not shown" in gone.note
    async with world.sm() as s:
        rows = [await get_continuation(s, idempotency_key=key) for key in hidden]
    assert [row.status for row in rows if row] == ["pending", "cancelled", "cancelled"]
    assert await world.stored(theirs.id) == theirs


async def test_an_admin_removes_another_owners_reminder_without_reading_it(
    world: _World,
) -> None:
    """Who may remove a reminder is who cancel_timer lets cancel it; its note comes back
    only to the person who set it."""
    async with world.sm.begin() as s:
        other = await make_account(s, tenant=world.tenant)
    key = await timers.schedule_timer(
        world.sm, tenant_id=world.tenant.id, platform="discord", parent_channel_id=PARENT,
        thread_id=THREAD, requester_account_id=other.id, requester_external_user_id="77",
        target_ma_agent_id=AGENT, target_name="daimon", note="their private note",
        fire_at=datetime.now(UTC) + timedelta(hours=2),
    )  # fmt: skip

    async def status() -> str | None:
        async with world.sm() as s:
            row = await get_continuation(s, idempotency_key=key)
        return None if row is None else row.status

    with pytest.raises(ToolError, match=UNKNOWN):
        await _schedules_impl(world.runtime, world.auth, action="remove", id=str(key))
    assert await status() == "pending", "a member who is not its owner removes nothing"
    admin = replace(world.auth, is_admin=True)
    with pytest.raises(ToolError, match=UNKNOWN):
        await _schedules_impl(world.runtime, admin, action="show", id=str(key))
    gone = await _schedules_impl(world.runtime, admin, action="remove", id=str(key))
    assert isinstance(gone, Removed) and (gone.remake, gone.owner) == ({}, None)
    assert "their private note" not in gone.model_dump_json() and "not shown" in gone.note
    assert await status() == "cancelled"
