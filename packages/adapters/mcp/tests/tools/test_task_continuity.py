"""Handing a task over, and starting fresh, through real stores and SDK transport.

The load-bearing properties: a switch costs no billed turn and writes exactly
one thread-scoped row; every refusal writes nothing at all; and neither tool
ever touches channel or workspace routing.
"""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest
from anthropic import AsyncAnthropic
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools.task_continuity import (
    _hand_off_task_impl,  # pyright: ignore[reportPrivateUsage]
    _refusal_text,  # pyright: ignore[reportPrivateUsage]
    _start_fresh_task_impl,  # pyright: ignore[reportPrivateUsage]
)
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.continuity.handoff import HandoffRefused
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.scope import ChannelScopeRef, DeploymentDefault, ScopeContext
from daimon.core.security_audit import capture_decision
from daimon.core.session_snapshot import SessionSnapshot
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Platform, Role
from daimon.core.stores.scoped_config_read import list_propagations_for_tenant
from daimon.core.stores.scoped_config_read import resolve as resolve_config
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.task_continuations import list_pending_continuations
from daimon.core.stores.thread_agent_bindings import (
    create_binding,
    get_binding,
    take_handoff_summary,
)
from daimon.core.stores.thread_sessions import create_thread_session, get_live_thread_session
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn_origin import turn_origin
from daimon.testing.db import build_test_engine, isolated_test_schema
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent, ma_agent_payload
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from mux.testing.drivers.anthropic.ma_models import ma_model_config
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from sqlalchemy.pool import AsyncAdaptedQueuePool

from packages.core.tests.test_signed_evidence import ASKER, GENERAL, THREAD, _at
from packages.core.tests.test_signed_evidence import certified_room as certified_room
from packages.core.tests.test_signed_evidence import sessions as sessions

from ..harness import auth_identity, discord_turn_origin

_DESTINATION_ID = "agt_research"
_DESTINATION_NAME = "research-bot"
_RESPONDER_ID = "agt_daimon"


def _runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
    client: AsyncAnthropic,
    *,
    default_agent_name: str | None = _DESTINATION_NAME,
) -> McpRuntime:
    return McpRuntime(
        session_factory=sessionmaker,
        client=client,
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://test/test")),
            anthropic=AnthropicSettings(api_key=SecretStr("test")),
        ),
        # The deployment default is the cheapest way to make one agent
        # reachable: on a tenant with no config rows it is what every mention
        # resolves to.
        deployment_default=DeploymentDefault(agent_name=default_agent_name),
    )


def _destination(
    tenant_id: uuid.UUID, *, agent_id: str = _DESTINATION_ID, managed: bool = False
) -> dict[str, object]:
    agent = ma_agent(
        id=agent_id,
        name=_DESTINATION_NAME,
        model=ma_model_config("claude-sonnet-5", speed="standard"),
        metadata={
            MA_METADATA_KEY_TENANT: str(tenant_id),
            MA_METADATA_KEY_NAME: _DESTINATION_NAME,
        }
        | ({MA_METADATA_KEY_MANAGED: "true"} if managed else {}),
    )
    return agent.model_dump(mode="json")


def _client(agents: list[dict[str, object]]) -> AsyncAnthropic:
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response(agents))
    return build_fake_anthropic(router.dispatch)


def _snapshot(*, repo_url: str | None) -> SessionSnapshot:
    return SessionSnapshot(
        ma_agent_id=_RESPONDER_ID,
        model_id="claude-sonnet-5",
        system_sha256=None,
        skills_sha256="skills",
        environment_id="env_1",
        repo_url=repo_url,
        repo_branch=None if repo_url is None else "main",
        memory_store_id=None,
        vault_id=None,
        tools_sha256="tools",
        mcp_servers_sha256="mcp",
        env_sha256=None,
        agent_version=1,
        agent_name="daimon",
    )


async def _count_routing_rows(session: AsyncSession, tenant_id: uuid.UUID) -> tuple[int, int]:
    """How many channel-scope and workspace-scope routing rows this tenant has.

    Read through the store rather than the ORM: what matters is what the
    cascade would resolve, which is exactly what this read returns.
    """
    tenant_row, channel_rows = await list_propagations_for_tenant(session, tenant_id=tenant_id)
    return len(channel_rows), 0 if tenant_row is None else 1


async def _asked_by_person(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin_id: uuid.UUID,
    human: bool | None = True,
    *,
    chat_session_id: str = "test-session",
) -> None:
    """Record whether a person's own message started this turn (`human_invocation`)."""
    from daimon.core.stores.turn_origins import bind_origin_session

    async with sessionmaker() as db:
        await bind_origin_session(
            db, origin_id=origin_id, chat_session_id=chat_session_id, human_invocation=human
        )
        await db.commit()


async def test_handoff_binds_the_thread_and_writes_no_channel_or_workspace_routing(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A switch alone: one thread row, no routing change, no billed turn."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        result = await _hand_off_task_impl(
            runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
        )

    assert result.destination_ma_agent_id == _DESTINATION_ID, "the concrete identity is bound"
    assert result.previous_responder_name == "daimon", "the result names who was answering"
    assert result.continuation_recorded is False, "a switch alone queues no work"
    assert result.confirmation == (
        "research-bot is taking over from your next message.\n"
        "It keeps this conversation and its files."
    ), "the tool returns final copy the model can relay without a model turn"
    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
        channels, tenants = await _count_routing_rows(session, tenant.id)
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
        )
    assert binding is not None and binding.kind == "handoff", "the thread records a handoff"
    assert binding.responder_ma_agent_id == _DESTINATION_ID, "the destination answers from now on"
    assert (channels, tenants) == (0, 0), (
        "parent-channel and workspace routing must be untouched by a handoff"
    )
    assert pending == [], "no continuation is queued when none was asked for"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("attended", [False, True])
async def test_handoff_with_a_continuation_queues_the_work_bounded_to_its_limit(
    platform: str,
    attended: bool,
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform=platform,
        platform_user_id="42",
        chat_session_id="test-session",
    )
    long_request = "finish the churn writeup " * 40

    async with turn_origin(
        committing_sessionmaker,
        tenant_id=tenant.id,
        account_id=caller.id,
        platform=platform,
        parent_channel_id="C_PARENT",
        thread_id="T_THREAD",
        responder_ma_agent_id=_RESPONDER_ID,
        responder_name="daimon",
        role=Role.USER,
        attended=attended,
        chat_session_id="test-session",
        sender_foreign=False,
        shared_channel=False,
        platform_message_id="M1",
    ) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation=long_request,
        )

    assert result.continuation_recorded is True, "work was queued for the destination"
    async with committing_sessionmaker() as session:
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform=platform, thread_id="T_THREAD"
        )
    assert len(pending) == 1, "exactly one continuation is queued per handoff"
    queued = pending[0]
    assert queued.target_ma_agent_id == _DESTINATION_ID, (
        "the continuation is addressed to the concrete agent the caller chose"
    )
    assert queued.reason == "task_handoff", "the producer is recorded for the audit trail"
    assert queued.requested_work is not None and len(queued.requested_work) == 500, (
        "the person's words are bounded before they reach a turn"
    )
    assert queued.requested_work == long_request[:500], "and otherwise preserved verbatim"

    from daimon.core.continuity.continuation import continuation_attended

    assert queued.attended is attended
    assert continuation_attended(queued) is attended


@pytest.mark.parametrize(
    "continuation",
    ["", "   ", "ok", "short-1", _DESTINATION_NAME, f"  {_DESTINATION_NAME.upper()}  "],
    ids=["empty", "blank", "too_short", "seven_chars", "destination_name", "destination_name_ci"],
)
async def test_handoff_nulls_a_fabricated_or_switch_only_continuation(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    continuation: str,
) -> None:
    """Issue 2 (staging QA, 2026-09-13): a bare "take over" must never bill a
    second turn. The deterministic guard catches the shapes that are never a
    real work description regardless of wording -- empty, too short, or just
    the destination's own name -- and nulls them before a continuation is
    ever queued."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation=continuation,
        )

    assert result.continuation_recorded is False, (
        f"continuation={continuation!r} must be nulled, not queued as work"
    )
    assert "First:" not in result.confirmation, (
        "a nulled continuation must not surface in the person-facing confirmation"
    )
    async with committing_sessionmaker() as session:
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
        )
    assert pending == [], "nothing is queued when the continuation was nulled"


@pytest.mark.parametrize(
    ("platform", "parent"),
    [
        ("discord", "C_PARENT"),
        ("teams", "19:C_PARENT@thread.tacv2"),
        ("teams", "a:C_PARENT"),
    ],
)
async def test_handoff_confirmation_omits_the_raw_channel_id(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    platform: Platform,
    parent: str,
) -> None:
    """Issue 3 (staging QA, 2026-09-13): the confirmation must never print a
    raw platform channel id."""
    tenant = await make_tenant(db_session, platform=platform)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform=platform,
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with turn_origin(
        committing_sessionmaker,
        tenant_id=tenant.id,
        account_id=caller.id,
        platform=platform,
        parent_channel_id=parent,
        thread_id="T_THREAD",
        responder_ma_agent_id=_RESPONDER_ID,
        responder_name="daimon",
        role=Role.USER,
        chat_session_id="test-session",
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        result = await _hand_off_task_impl(
            runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
        )

    assert result.confirmation.startswith("research-bot is taking over from your next message.")
    assert parent not in result.confirmation, "the raw channel id stays out of person-facing copy"


def test_handoff_membership_refusal_tells_the_agent_the_caller_can_retry() -> None:
    refusal = HandoffRefused(reason="membership_unavailable", destination_name="research-bot")
    text = _refusal_text(refusal, channel="this channel", admin="an admin")
    assert "Try again in a minute." in text
    assert "Do not retry" not in text


async def test_handoff_unreachable_refusal_renders_the_channel_as_a_mention(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        with pytest.raises(ToolError, match=r"<#C_PARENT>") as excinfo:
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )
    assert "make research-bot answer in <#C_PARENT>" in str(excinfo.value)


async def test_handoff_refuses_an_agent_nobody_can_reach_and_writes_nothing(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        with pytest.raises(ToolError, match="does not answer anywhere here"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    assert binding is None, "a refused handoff leaves the thread unbound"


async def test_handoff_refuses_inside_a_setup_conversation(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Setup threads answer as Daimon; admission would break if one were rebound."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="C_PARENT",
        thread_id="SETUP",
        responder_ma_agent_id=_RESPONDER_ID,
        responder_name="daimon",
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, thread_id="SETUP", is_setup=True
    ) as origin:
        with pytest.raises(ToolError, match="Setup conversations always answer as Daimon"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="SETUP",
        )
    assert binding is not None and binding.responder_ma_agent_id == _RESPONDER_ID, (
        "the setup conversation keeps its Daimon responder"
    )
    assert binding.kind == "setup", "and stays a setup conversation"


async def test_handoff_refuses_a_recreated_namesakes_old_id(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Identity is the id: the name still resolves, the id the caller held does not."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id, agent_id="agt_research_v2")])
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        with pytest.raises(ToolError, match="recreated and has a new id"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    assert binding is None, "a namesake must not silently receive the task"


async def test_handoff_refuses_the_agent_that_already_answers_here(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        responder_ma_agent_id=_DESTINATION_ID,
        responder_name=_DESTINATION_NAME,
    ) as origin:
        with pytest.raises(ToolError, match="already answers in this conversation"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )


async def test_handoff_asks_once_about_uncommitted_work_then_proceeds_with_the_answer(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A bound repo is the meaningful-choice case: ask, write nothing, and let the
    answer ride the retry."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        account_id=caller.id,
        ma_session_id="sess_1",
        effective_config=_snapshot(repo_url="https://github.com/acme/data"),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        with pytest.raises(ToolError, match="uncommitted changes in https://github.com/acme/data"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )
        async with committing_sessionmaker() as session:
            unwritten = await get_binding(
                session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
            )
        assert unwritten is None, "asking the question must change nothing"

        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            unsaved_work="leave",
        )

    assert result.destination_ma_agent_id == _DESTINATION_ID, "the answered retry goes through"

    async with committing_sessionmaker() as session:
        row = await get_live_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="T_THREAD",
            account_id=caller.id,
        )
    assert row is not None and row.pending_unsaved_work == "leave", (
        "the replacement happens at the caller's next message, so the answer has to be stored "
        "rather than lost with this turn"
    )


async def test_handoff_never_asks_about_uncommitted_work_when_no_repo_is_bound(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        account_id=caller.id,
        ma_session_id="sess_1",
        effective_config=_snapshot(repo_url=None),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        result = await _hand_off_task_impl(
            runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
        )

    assert result.destination_name == _DESTINATION_NAME, (
        "a thread with nothing to lose is never interrupted with the question"
    )


@pytest.mark.parametrize("mismatch", ["caller", "tenant", "platform", "expired", "invalid"])
async def test_handoff_rejects_a_wrong_or_expired_origin_before_touching_ma(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mismatch: str,
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    now = datetime.now(UTC)
    origin = await create_origin(
        db_session,
        tenant_id=tenant.id,
        account_id=caller.id,
        platform="slack",
        parent_channel_id="C123",
        thread_id="123.456",
        responder_ma_agent_id=_RESPONDER_ID,
        responder_name="daimon",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        sender_foreign=False,
        shared_channel=False,
        now=now,
        expires_at=now + timedelta(minutes=-1 if mismatch == "expired" else 10),
        chat_session_id="test-session",
    )
    await db_session.commit()
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="slack",
        platform_user_id="U1",
        chat_session_id="test-session",
    )
    if mismatch == "caller":
        auth = replace(auth, account_id=uuid.uuid4())
    elif mismatch == "tenant":
        auth = replace(auth, tenant_id=uuid.uuid4())
    elif mismatch == "platform":
        auth = replace(auth, platform="discord")
    # No agent route registered: reaching MA at all would raise from the router.
    runtime = _runtime(committing_sessionmaker, build_fake_anthropic(MARouter().dispatch))

    with pytest.raises(ToolError, match="origin"):
        await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id="invalid" if mismatch == "invalid" else str(origin.id),
            agent_id=_DESTINATION_ID,
        )


async def test_fresh_start_marks_the_callers_live_session_without_tearing_it_down(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    mine = await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        account_id=caller.id,
        ma_session_id="sess_mine",
    )
    theirs = await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        account_id=other.id,
        ma_session_id="sess_theirs",
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, build_fake_anthropic(MARouter().dispatch))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        result = await _start_fresh_task_impl(runtime, auth, origin_context_id=str(origin.id))

    assert "Starting fresh from your next message here." in result.confirmation, (
        "the person is told what a fresh start leaves behind"
    )
    async with committing_sessionmaker() as session:
        still_live = await get_live_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="T_THREAD",
            account_id=caller.id,
        )
        neighbour = await get_live_thread_session(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="T_THREAD",
            account_id=other.id,
        )
    assert still_live is not None and still_live.id == mine.id, (
        "nothing is removed until the new working files are ready"
    )
    assert still_live.fresh_start_requested_at is not None, "the request is recorded for next bind"
    assert neighbour is not None and neighbour.id == theirs.id, (
        "a fresh start is caller-scoped and never touches another participant's session"
    )
    assert neighbour.fresh_start_requested_at is None, "and leaves their work alone"


async def test_fresh_start_confirms_even_when_the_caller_has_no_live_session(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Nothing to retire is the same outcome the person asked for."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, build_fake_anthropic(MARouter().dispatch))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        result = await _start_fresh_task_impl(runtime, auth, origin_context_id=str(origin.id))

    assert "Starting fresh from your next message here." in result.confirmation, (
        "the confirmation does not depend on there being a session to retire"
    )


async def test_fresh_start_does_not_change_who_answers_in_the_thread(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="C_PARENT",
        thread_id="T_THREAD",
        responder_ma_agent_id=_DESTINATION_ID,
        responder_name=_DESTINATION_NAME,
        kind="handoff",
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, build_fake_anthropic(MARouter().dispatch))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        responder_ma_agent_id=_DESTINATION_ID,
        responder_name=_DESTINATION_NAME,
    ) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        await _start_fresh_task_impl(runtime, auth, origin_context_id=str(origin.id))

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
        channels, tenants = await _count_routing_rows(session, tenant.id)
    assert binding is not None and binding.responder_ma_agent_id == _DESTINATION_ID, (
        "who answers here does not change"
    )
    assert (channels, tenants) == (0, 0), "and neither does channel or workspace routing"


async def test_handoff_with_an_answer_and_no_live_session_still_switches_the_responder(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A caller who has no session yet has no row to hold the answer. The
    switch must still happen: their first message starts a clean workspace,
    which is what an answer about uncommitted work would have governed."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            unsaved_work="copy",
        )

    assert result.destination_ma_agent_id == _DESTINATION_ID
    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    assert binding is not None and binding.kind == "handoff", (
        "the responder switch is the part that must not depend on a session existing"
    )


@pytest.mark.parametrize(
    ("parent", "reachable"),
    [("C_ROOM", False), ("C_PARENT", True)],
    ids=["inside-isolated", "outside"],
)
async def test_handoff_stays_on_its_side_of_an_isolated_channel(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    parent: str,
    reachable: bool,
) -> None:
    """research-bot is shared (the deployment default), so a thread under the
    isolated C_ROOM can't hand to it, while one elsewhere still can."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="C_ROOM"),
        tenant_id=tenant.id,
        agent_name="room-bot",
        mode="agent",
    )
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            sealed_channel_ids=("C_ROOM",),
            isolated_channel_ids=("C_ROOM",),
            agent_channel_pins={"room-bot": ("C_ROOM",)},
        ),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, parent_channel_id=parent, responder_name="room-bot"
    ) as origin:
        if reachable:
            result = await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )
            assert result.destination_name == _DESTINATION_NAME, "outside, shared agents stay"
        else:
            with pytest.raises(ToolError, match="not here"):
                await _hand_off_task_impl(
                    runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
                )


async def test_handoff_refuses_an_agent_pinned_to_other_channels_and_writes_nothing(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A pinned agent is reachable (it answers in its own channels), which must
    not let anyone carry it into a conversation elsewhere."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={_DESTINATION_NAME: ("C_RX",)}),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        is_admin=Role.ADMIN is Role.ADMIN,
        is_platform_admin=Role.ADMIN is Role.ADMIN,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, role=Role.ADMIN
    ) as origin:
        with pytest.raises(ToolError, match="only runs in other channels"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    assert binding is None, "a refused handoff must leave the thread unbound"


async def test_handoff_admits_a_pinned_agent_inside_its_own_channel(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={_DESTINATION_NAME: ("C_RX",)}),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, parent_channel_id="C_RX"
    ) as origin:
        result = await _hand_off_task_impl(
            runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
        )

    assert result.destination_name == _DESTINATION_NAME


@pytest.mark.parametrize("role", [Role.USER, Role.ADMIN])
async def test_handoff_to_another_channels_agent_is_admin_only(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    role: Role,
) -> None:
    """research-bot answers in another client's channel, not here. Handing this
    thread to it would run the thread with that client's repo, keys and memory."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="C_ACME"),
        tenant_id=tenant.id,
        agent_name=_DESTINATION_NAME,
        mode="agent",
    )
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = AuthIdentity(
        account_id=caller.id,
        tenant_id=tenant.id,
        role=role,
        platform="discord",
        platform_user_id="42",
        is_admin=role is Role.ADMIN,
        is_platform_admin=role is Role.ADMIN,
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, parent_channel_id="C_CLIENTB", role=role
    ) as origin:
        if role is Role.USER:
            with pytest.raises(ToolError, match="only a server admin can do it"):
                await _hand_off_task_impl(
                    runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
                )
        else:
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_CLIENTB",
            thread_id="T_THREAD",
        )
    if role is Role.USER:
        assert binding is None, "a refused handoff must leave the thread unbound"
    else:
        assert binding is not None and binding.responder_ma_agent_id == _DESTINATION_ID


async def test_handoff_from_a_dm_is_outside_every_pin(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A private DM conversation runs in no channel. Even when its recorded channel
    is one the agent is pinned to, the DM scope must count as outside."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={_DESTINATION_NAME: ("C_PARENT",)}),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        thread_id="dm:3f1c0a52-0000-4000-8000-000000000000",
        role=Role.ADMIN,
    ) as origin:
        with pytest.raises(ToolError, match="only runs in other channels"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )


async def test_handoff_refuses_an_agent_pinned_by_its_display_name(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The destination's config name is unpinned; its MA display name is pinned."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={"Research Display": ("C_RX",)}),
    )
    await db_session.commit()
    destination = ma_agent_payload(
        id=_DESTINATION_ID,
        name="Research Display",
        model=ma_model_config("claude-sonnet-5", speed="standard"),
        metadata={MA_METADATA_KEY_TENANT: str(tenant.id), MA_METADATA_KEY_NAME: _DESTINATION_NAME},
    )
    runtime = _runtime(committing_sessionmaker, _client([destination]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, role=Role.ADMIN
    ) as origin:
        with pytest.raises(ToolError, match="only runs in other channels"):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )


# --- Same-thread switch to an agent scoped to this channel --------------------------


async def _bound_to(
    sessionmaker: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> str | None:
    async with sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant_id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    return None if binding is None else binding.responder_ma_agent_id


async def test_a_member_hands_the_thread_to_an_agent_pinned_to_this_channel(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={_DESTINATION_NAME: ("C_PARENT",)}),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )
    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        result = await _hand_off_task_impl(
            runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
        )
    assert result.destination_ma_agent_id == _DESTINATION_ID
    assert await _bound_to(committing_sessionmaker, tenant.id) == _DESTINATION_ID


@pytest.mark.parametrize(
    ("old_seal", "queued"),
    [("C_PARENT", True), ("C_ELSEWHERE", False)],
    ids=["seal-inside-this-thread", "seal-from-elsewhere"],
)
async def test_queued_work_follows_the_carry_rule_for_the_callers_old_session(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    old_seal: str,
    queued: bool,
) -> None:
    """The next bind carries the old session only to an agent that could read it
    here; the continuation text, written in that session, follows the same rule."""
    from daimon.core.defaults.metadata import (
        MA_METADATA_KEY_CHANNEL,
        MA_METADATA_KEY_SEALED,
        MA_METADATA_KEY_THREAD,
    )
    from mux.testing.drivers.anthropic.ma_models import ma_session

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await create_thread_session(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        account_id=caller.id,
        ma_session_id="sess_old",
        ma_agent_id=_RESPONDER_ID,
    )
    await db_session.commit()
    router = MARouter()
    router.add("GET", r"/v1/agents", lambda _r, _m: list_response([_destination(tenant.id)]))
    router.add_session(
        ma_session(
            id="sess_old",
            metadata={
                MA_METADATA_KEY_CHANNEL: "C_PARENT",
                MA_METADATA_KEY_THREAD: "T_THREAD",
                MA_METADATA_KEY_SEALED: old_seal,
            },
        )
    )
    runtime = _runtime(committing_sessionmaker, build_fake_anthropic(router.dispatch))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, platform_message_id="M1"
    ) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation="finish the churn writeup from the sealed numbers",
        )

    async with committing_sessionmaker() as session:
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
        )
    assert result.continuation_recorded is queued
    assert len(pending) == (1 if queued else 0)
    assert ("churn writeup" in result.confirmation) is queued, (
        "no continuation text reaches a destination outside the old session's seal"
    )


async def test_a_policy_refused_handoff_is_audited_as_an_authz_denial(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A handoff the access policy refuses is recorded as an `authorize` denial."""
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_channel_pins={_DESTINATION_NAME: ("C_RX",)}),
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )
    async with discord_turn_origin(committing_sessionmaker, tenant, caller) as origin:
        with capture_decision() as decision, pytest.raises(ToolError):
            await _hand_off_task_impl(
                runtime, auth, origin_context_id=str(origin.id), agent_id=_DESTINATION_ID
            )
    assert (decision.operation, decision.denied, decision.reason) == (
        "hand_off",
        True,
        "authz:runs_elsewhere",
    ), "the refusal is audited as the policy's denial, not a tool error"


_SUMMARY = "Carlos asked for a copy on Argon; we agreed to keep the same prompt and skills."


async def _unsealed(db_session: AsyncSession, ma_session_id: str) -> None:
    """Stamp a recorded session as run unsealed, as a live one is (NULL reads as sealed)."""
    from sqlalchemy import text

    await db_session.execute(
        text("UPDATE thread_sessions SET seal_ids = '[]'::jsonb WHERE ma_session_id = :s"),
        {"s": ma_session_id},
    )


@pytest.mark.parametrize(
    ("pinned", "summary"),
    [
        ("unpinned", None),
        ("older_session", None),
        ("older_session", _SUMMARY),
        ("shared_binding", _SUMMARY),
    ],
)
async def test_a_hand_off_to_another_provider_moves_only_with_a_summary(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    pinned: str,
    summary: str | None,
) -> None:
    """A copy on Gemini, routed nowhere: an admin may hand an unpinned thread to it
    (its own provider applies). A thread on Claude (an older session) moves to it
    only with the handing agent's summary: this caller's slot is released and the
    summary waits for the copy's first turn. Without one, or in a shared
    conversation (moving would drop its history for everyone), it is refused and
    nothing is bound or released."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends, mux_state
    from daimon.core.thread_release import caller_slot, pending_releases
    from daimon.testing.factories import make_thread_session
    from mux.contracts.config import DEFAULT_BACKEND
    from mux.contracts.resources import ProviderBinding
    from mux.profiles import MANAGED_AGENTS

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    if pinned == "older_session":
        await make_thread_session(
            db_session,
            tenant=tenant,
            account=caller,
            thread_id="T_THREAD",
            channel_id="C_PARENT",
            ma_session_id="sess_old",
            ma_agent_id=_RESPONDER_ID,
        )
        await _unsealed(db_session, "sess_old")
    await db_session.commit()
    async with committing_sessionmaker.begin() as session:
        await agent_backends.put_revision(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_DESTINATION_ID),
            local=1,
            backend="gemini",
            digest="d" * 64,
            previous_local=None,
            agent_name="research-bot",
            preview_digest="p" * 64,
        )
        if pinned == "shared_binding":
            slot = caller_slot(
                tenant_id=tenant.id,
                platform="discord",
                channel_id="C_PARENT",
                thread_id="T_THREAD",
                account_id=caller.id,
            )
            await mux_state.put_binding(
                session,
                ProviderBinding(
                    id="shared-binding",
                    thread=slot.thread,
                    provider=DEFAULT_BACKEND,
                    profile=MANAGED_AGENTS.profile_id,
                    native_refs={"session": "sess_shared"},
                    generation=1,
                    config_revision=0,
                    legacy_account_id=None,
                ),
                expected_generation=0,
            )
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="provider-handoff-grant",
    )
    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        chat_session_id="provider-handoff-grant",
        role=Role.ADMIN,
        platform_message_id="M1",
    ) as origin:
        await _asked_by_person(
            committing_sessionmaker, origin.id, chat_session_id="provider-handoff-grant"
        )
        moves = pinned == "older_session" and summary is not None
        if pinned == "unpinned" or moves:
            result = await _hand_off_task_impl(
                runtime,
                auth,
                origin_context_id=str(origin.id),
                agent_id=_DESTINATION_ID,
                summary=summary,
            )
            assert result.confirmation == (
                "research-bot is taking over on Gemini 3.8 Flash, starting now.\n"
                "It has a summary of this conversation; earlier files stay behind."
                if moves
                else "research-bot is taking over, starting now.\n"
                "It keeps this conversation and its files."
            ), "a person-asked move starts the destination on its provider, with the summary"
        else:
            match = "shared on Anthropic" if pinned == "shared_binding" else "with `summary`"
            with pytest.raises(ToolError, match=f"runs on Gemini.*{match}"):
                await _hand_off_task_impl(
                    runtime,
                    auth,
                    origin_context_id=str(origin.id),
                    agent_id=_DESTINATION_ID,
                    summary=summary,
                )
    async with committing_sessionmaker() as session:
        released = await pending_releases(session, tenant_id=tenant.id)
        handed = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
    assert len(released) == (1 if moves else 0), "only a move releases this caller's slot"
    bound = pinned == "unpinned" or moves
    assert (handed is not None) == bound, "a refusal rolls the hand-off back"
    if moves:
        from daimon.core.stores.thread_agent_bindings import take_handoff_summary

        async with committing_sessionmaker.begin() as session:
            taken = await take_handoff_summary(
                session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
                responder_ma_agent_id=_DESTINATION_ID,
                account_id=caller.id,
            )
            again = await take_handoff_summary(
                session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
                responder_ma_agent_id=_DESTINATION_ID,
                account_id=caller.id,
            )
        assert taken == ("daimon", _SUMMARY, None) and again is None, "taken once"


async def test_historical_room_handoff_neither_moves_provider_nor_delivers_summary(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """An old room hand-over cannot release or seed the current answer's turn."""
    from daimon.adapters.mcp.tools.agents import _move_this_thread
    from daimon.core.stores.thread_agent_bindings import take_handoff_summary
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.core.thread_release import pending_releases
    from daimon.core.turn.run import _with_handoff_summary
    from daimon.testing.factories import make_thread_session

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    row = await make_thread_session(
        db_session,
        tenant=tenant,
        account=caller,
        thread_id="T_THREAD",
        channel_id="C_PARENT",
        ma_session_id="sess_old",
        ma_agent_id=_RESPONDER_ID,
    )
    await record_snapshot(
        db_session,
        id=row.id,
        snapshot=_snapshot(repo_url=None).model_copy(
            update={"chat_session_id": "sess_old", "space_binding": "north"}
        ),
        identity_fingerprint="identity",
        mutable_fingerprint="mutable",
    )
    await _unsealed(db_session, "sess_old")
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="sess_old",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, role=Role.ADMIN, chat_session_id="sess_old"
    ) as origin:
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            summary=_SUMMARY,
        )
        assert "it has a summary" not in result.confirmation, "same provider: nothing moved"
        async with committing_sessionmaker() as session:
            assert await pending_releases(session, tenant_id=tenant.id) == []
        moved = await _move_this_thread(
            runtime, auth, origin, "research-bot", "gemini", pinned_here=False
        )
    assert "isn't the one answering here" in moved
    async with committing_sessionmaker() as session:
        config = await resolve_config(
            session,
            context=ScopeContext(
                tenant_id=tenant.id,
                platform="discord",
                channel_id="C_PARENT",
                thread_id="T_THREAD",
                account_id=caller.id,
            ),
            default=DeploymentDefault(agent_name="daimon"),
        )
    assert config.agent_name == "daimon" and config.thread_binding_kind is None
    message, seeded = await _with_handoff_summary(
        cast(Any, SimpleNamespace(sessionmaker=committing_sessionmaker)),
        cast(
            Any,
            SimpleNamespace(
                admission=SimpleNamespace(
                    origin_channel_id="C_PARENT",
                    config=config,
                ),
            ),
        ),
        tenant_id=tenant.id,
        platform="discord",
        thread_id="T_THREAD",
        user_message="new request",
    )
    assert (message, seeded) == ("new request", None)
    async with committing_sessionmaker.begin() as session:
        assert await pending_releases(session, tenant_id=tenant.id) == []
        historical = await take_handoff_summary(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
            responder_ma_agent_id=_DESTINATION_ID,
            account_id=caller.id,
            space_binding="north",
        )
    assert historical == ("daimon", _SUMMARY, "north"), "the current turn did not consume it"


@pytest.mark.parametrize(
    ("provider", "shared", "proof"),
    [
        ("openai", False, "lease"),
        ("openai", False, "binding"),
        ("gemini", False, "lease"),
        ("openai", True, "lease"),
        ("openai", True, "binding"),
        ("openai", False, "origin"),
        ("openai", True, "origin"),
        ("gemini", False, "origin"),
        ("gemini", True, "origin"),
        ("selfhosted", False, "origin"),
        ("selfhosted", True, "origin"),
    ],
)
@pytest.mark.parametrize("current_space", ["north", "south"])
async def test_hosted_handoff_summary_uses_the_source_sessions_space(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    provider: str,
    shared: bool,
    current_space: str,
    proof: str,
) -> None:
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.shared_threads import shared_slot
    from daimon.core.stores import agent_backends, mux_state
    from daimon.core.stores.turn_origins import bind_origin_session
    from daimon.core.thread_release import caller_slot
    from daimon.testing.factories import bind_origin_to_lease
    from mux.contracts.resources import ProviderBinding

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    slot = (
        shared_slot(tenant.id, "discord", "C_PARENT", "T_THREAD")
        if shared
        else caller_slot(
            tenant_id=tenant.id,
            platform="discord",
            channel_id="C_PARENT",
            thread_id="T_THREAD",
            account_id=caller.id,
        )
    )
    await mux_state.put_binding(
        db_session,
        ProviderBinding(
            id="hosted-source",
            thread=slot.thread,
            provider=provider,
            profile=f"{provider}.persistent_workspace",
            native_refs={
                "session": "hosted-source-session",
                "space_binding": "north",
                **({"daimon_chat_session_id": "openai-grant"} if provider == "openai" else {}),
            },
            generation=1,
            config_revision=0,
            legacy_account_id=None if shared else slot.account_id,
        ),
        expected_generation=0,
    )
    if shared:
        await agent_backends.put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_DESTINATION_ID),
            local=1,
            backend=provider,
            digest="d" * 64,
            previous_local=None,
            agent_name="research-bot",
            preview_digest="p" * 64,
        )
    lease = (
        await mux_state.acquire_lease(
            db_session,
            slot,
            holder="hosted-turn",
            turn_id="hosted-turn",
            clock=mux_state.fixed_clock(datetime.now(UTC)),
            ttl=timedelta(minutes=10),
        )
        if proof == "lease"
        else None
    )
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        platform_message_id="M1" if proof == "origin" else None,
    ) as origin:
        if proof == "origin":
            await _asked_by_person(committing_sessionmaker, origin.id)
        grant = "openai-grant" if provider == "openai" and proof == "binding" else str(origin.id)
        async with committing_sessionmaker.begin() as db:
            await bind_origin_session(db, origin_id=origin.id, chat_session_id=grant)
            if lease:
                await bind_origin_to_lease(
                    db, origin_id=origin.id, holder=lease.holder, fence=lease.fence
                )
        auth = auth_identity(
            caller.id,
            tenant.id,
            platform="discord",
            platform_user_id="42",
            chat_session_id=grant,
        )
        await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            summary=_SUMMARY,
            continuation="finish the source work" if proof == "origin" else None,
        )
    if proof == "origin":
        async with committing_sessionmaker() as session:
            pending = await list_pending_continuations(
                session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
            )
        assert len(pending) == 1 and pending[0].source_space_binding == "north"
    async with committing_sessionmaker.begin() as session:
        assert await take_handoff_summary(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
            responder_ma_agent_id=_DESTINATION_ID,
            account_id=caller.id,
            space_binding=current_space,
        ) == (("daimon", _SUMMARY, "north") if current_space == "north" else None)


async def test_claude_handoff_summary_uses_the_session_grant(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.testing.factories import make_thread_session

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, chat_session_id="claude-grant"
    ) as origin:
        async with committing_sessionmaker.begin() as db:
            row = await make_thread_session(
                db,
                tenant=tenant,
                account=caller,
                thread_id="T_THREAD",
                channel_id="C_PARENT",
                ma_session_id="claude-native-session",
                ma_agent_id=_RESPONDER_ID,
            )
            await record_snapshot(
                db,
                id=row.id,
                snapshot=_snapshot(repo_url=None).model_copy(
                    update={"chat_session_id": "claude-grant", "space_binding": "north"}
                ),
                identity_fingerprint="identity",
                mutable_fingerprint="mutable",
            )
            await _unsealed(db, "claude-native-session")
        auth = auth_identity(
            caller.id,
            tenant.id,
            platform="discord",
            platform_user_id="42",
            chat_session_id="claude-grant",
        )
        await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            summary=_SUMMARY,
        )
    async with committing_sessionmaker.begin() as db:
        assert await take_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
            responder_ma_agent_id=_DESTINATION_ID,
            account_id=caller.id,
            space_binding="north",
        ) == ("daimon", _SUMMARY, "north")


async def test_legacy_claude_handoff_adopts_the_known_room_space(
    certified_room, db_committing_engine: AsyncEngine
) -> None:
    """Read with one connection in the pool: the room is looked up after the session's row."""
    from daimon.core.stores.accounts import get_account
    from daimon.core.stores.tenants import get_tenant
    from daimon.core.stores.thread_sessions import record_snapshot
    from daimon.testing.factories import make_thread_session

    room = certified_room
    async with room.sessions() as db:
        tenant = await get_tenant(db, room.tenant_id)
        caller = await get_account(db, room.caller.person)
    assert tenant is not None and caller is not None
    async with room.sessions.begin() as db:
        row = await make_thread_session(
            db,
            tenant=tenant,
            account=caller,
            thread_id=THREAD,
            channel_id=GENERAL,
            ma_session_id="legacy-native-session",
            ma_agent_id=_RESPONDER_ID,
        )
        await record_snapshot(
            db,
            id=row.id,
            snapshot=_snapshot(repo_url=None).model_copy(
                update={"chat_session_id": "legacy-grant", "space_binding": None}
            ),
            identity_fingerprint="identity",
            mutable_fingerprint="mutable",
        )
        await _unsealed(db, "legacy-native-session")
    schema = isolated_test_schema(db_committing_engine)
    assert schema is not None
    one = build_test_engine(
        db_committing_engine.url.render_as_string(hide_password=False),
        schema,
        poolclass=AsyncAdaptedQueuePool,
        pool_size=1,
        max_overflow=0,
        pool_timeout=0.05,
    )
    runtime = _runtime(
        async_sessionmaker(one, expire_on_commit=False), _client([_destination(tenant.id)])
    )
    async with discord_turn_origin(
        room.sessions,
        tenant,
        caller,
        parent_channel_id=GENERAL,
        thread_id=THREAD,
        chat_session_id="legacy-grant",
        public_thread=True,
    ) as origin:
        await _hand_off_task_impl(
            runtime,
            auth_identity(
                caller.id,
                tenant.id,
                platform="discord",
                platform_user_id=ASKER,
                chat_session_id="legacy-grant",
            ),
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            summary=_SUMMARY,
            clock=lambda: _at(3),
        )
    await one.dispose()
    async with room.sessions.begin() as db:
        assert await take_handoff_summary(
            db,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=GENERAL,
            thread_id=THREAD,
            responder_ma_agent_id=_DESTINATION_ID,
            account_id=caller.id,
            space_binding="north",
        ) == ("daimon", _SUMMARY, "north")


@pytest.mark.parametrize("why", ["sealed_elsewhere", "another_participant"])
async def test_a_move_is_refused_when_the_summary_may_not_reach_the_destination(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    why: str,
) -> None:
    """The summary retells the conversation: a destination that may not read it
    (its session was sealed by a place outside this thread) is refused rather than
    started blind; and a thread another participant is also talking in can't move."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends
    from daimon.core.thread_release import pending_releases
    from daimon.testing.factories import make_thread_session
    from sqlalchemy import text

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await make_thread_session(
        db_session,
        tenant=tenant,
        account=caller,
        thread_id="T_THREAD",
        channel_id="C_PARENT",
        ma_session_id="sess_old",
        ma_agent_id=_RESPONDER_ID,
    )
    if why == "sealed_elsewhere":
        await db_session.execute(
            text(
                "UPDATE thread_sessions SET seal_ids = '[\"C_SOMEWHERE_ELSE\"]'::jsonb "
                "WHERE ma_session_id = 'sess_old'"
            )
        )
    else:
        await make_thread_session(
            db_session,
            tenant=tenant,
            account=await make_account(db_session, tenant=tenant),
            thread_id="T_THREAD",
            channel_id="C_PARENT",
            ma_session_id="sess_other",
            ma_agent_id=_RESPONDER_ID,
        )
    await db_session.commit()
    async with committing_sessionmaker.begin() as session:
        await agent_backends.put_revision(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_DESTINATION_ID),
            local=1,
            backend="gemini",
            digest="d" * 64,
            previous_local=None,
            agent_name="research-bot",
            preview_digest="p" * 64,
        )
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, role=Role.ADMIN
    ) as origin:
        match = "can't read this conversation" if why == "sealed_elsewhere" else "shared on"
        with pytest.raises(ToolError, match=match):
            await _hand_off_task_impl(
                runtime,
                auth,
                origin_context_id=str(origin.id),
                agent_id=_DESTINATION_ID,
                summary=_SUMMARY,
            )
    async with committing_sessionmaker() as session:
        assert await pending_releases(session, tenant_id=tenant.id) == []
        assert (
            await get_binding(
                session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
            )
            is None
        ), "nothing bound, released or stored"


def test_a_summary_carries_no_turn_ids_or_credentials_and_isnt_a_stub() -> None:
    from daimon.adapters.mcp.tools.task_continuity import _clean_summary

    cleaned = _clean_summary(
        "Carlos wants a copy on Argon. Key sk-ant-api03-abcdefghijklmnopqrstuv was set; "
        "token ghp_abcdefghijklmnopqrstuvwxyz0123 and Bearer eyJabcdefghijk.lmnopqrstuv.wx "
        "and AKIAABCDEFGHIJKLMNOP.\n\n\n\nOpen: confirm the switch."
    )
    assert cleaned is not None
    for secret in ("sk-ant", "ghp_", "eyJ", "AKIA"):
        assert secret not in cleaned, secret
    assert cleaned.count("[redacted]") >= 3
    assert "\n\n\n" not in cleaned and cleaned.endswith("Open: confirm the switch.")
    # What a summary legitimately names stays: paths, file names, identifiers, SHAs.
    path = "packages/adapters/mcp/daimon/adapters/mcp/tools/task_continuity.py"
    sha = "6519711d7c4be309f2d7a166af4f2eb836ad8037"
    name = "test_a_hand_off_to_another_provider_moves_only_with_a_summary"
    kept = _clean_summary(f"We changed {path} in commit {sha}; see {name}.")
    assert kept == f"We changed {path} in commit {sha}; see {name}."
    labelled = _clean_summary(
        f"Set api_key={sha} and a run QWxhZGRpbjpvcGVuIHNlc2FtZQ1234567890abcdefXYZ0QWxhZGRp."
    )
    assert labelled is not None and sha not in labelled and "QWxhZGRpbj" not in labelled
    with pytest.raises(ToolError, match="too short"):
        _clean_summary("ok, moving")
    assert _clean_summary(None) is None


async def test_a_same_provider_hand_off_says_when_its_summary_cant_go(
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A session whose seal was never recorded (NULL) reads as sealed, so the
    destination may not read this conversation: the hand-off still goes ahead on
    the same provider, but says the summary didn't go, and stores none."""
    from daimon.core.stores.thread_agent_bindings import take_handoff_summary
    from daimon.testing.factories import make_thread_session

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await make_thread_session(  # seal_ids left NULL: read as sealed, on purpose
        db_session,
        tenant=tenant,
        account=caller,
        thread_id="T_THREAD",
        channel_id="C_PARENT",
        ma_session_id="sess_old",
        ma_agent_id=_RESPONDER_ID,
    )
    await db_session.commit()
    runtime = _runtime(
        committing_sessionmaker, _client([_destination(tenant.id)]), default_agent_name="daimon"
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, role=Role.ADMIN
    ) as origin:
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            summary=_SUMMARY,
        )
    assert result.confirmation.endswith(
        "It can't read this conversation, so it starts fresh: tell it what you need."
    ), "an unreadable destination starts fresh, and the summary doesn't go"
    async with committing_sessionmaker.begin() as session:
        assert (
            await take_handoff_summary(
                session,
                tenant_id=tenant.id,
                platform="discord",
                parent_channel_id="C_PARENT",
                thread_id="T_THREAD",
                responder_ma_agent_id=_DESTINATION_ID,
                account_id=caller.id,
            )
            is None
        )


@pytest.mark.parametrize(
    "human", [None, False, True], ids=["legacy-null-refused", "wake-refused", "human-allowed"]
)
async def test_handoff_uses_calling_principal_before_binding_or_queueing(
    human: bool | None,
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    from unittest.mock import AsyncMock

    from daimon.core.access_policy import AgentRule
    from daimon.core.membership import CachedMembershipResolver, Membership

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            agent_rules={_DESTINATION_NAME: AgentRule(invoker_role_ids=("123",))},
        ),
    )
    await db_session.commit()
    runtime = replace(
        _runtime(committing_sessionmaker, _client([_destination(tenant.id)])),
        membership_resolver=CachedMembershipResolver(
            AsyncMock(
                return_value=Membership(
                    is_member=True,
                    role_ids=("123",),
                    is_admin=True,
                )
            )
        ),
    )
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
    )
    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, attended=True, platform_message_id="M1"
    ) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id, human)
        call = _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation="run this task",
        )
        if human:
            await call
        else:
            with pytest.raises(ToolError, match="limited to certain people"):
                await call
    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
        assert (binding is not None) is bool(human)
        queued = await list_pending_continuations(
            session,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="T_THREAD",
        )
        assert bool(queued) is bool(human)


@pytest.mark.parametrize("work", [None, "finish the churn writeup"], ids=["seed", "named"])
@pytest.mark.parametrize(
    "gate",
    ["person", "wake", "legacy", "resumed", "agent_key", "cannot_start", "switch_check", "switch"],
)
async def test_only_a_persons_own_message_starts_the_destination_now(
    gate: str,
    work: str | None,
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.continuity.continuation import HANDOFF_PICKUP_SEED
    from daimon.core.ma_identity import derive_agent_uuid

    if gate == "cannot_start":

        async def _selfhosted(*_args: object, **_kwargs: object) -> str:
            return "selfhosted"

        monkeypatch.setattr("daimon.core.channel_backend.effective_thread_backend", _selfhosted)
        # No self-hosted runtime in this process: the turn would not run, so it is not promised.
        monkeypatch.setattr("daimon.core.turn.runtimes.hosted_backend", lambda _profile: None)
    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    runtime = _runtime(committing_sessionmaker, _client([_destination(tenant.id)]))
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=_RESPONDER_ID)
        if gate == "agent_key"
        else None,
    )
    async with discord_turn_origin(
        committing_sessionmaker,
        tenant,
        caller,
        attended=True,
        platform_message_id=None if gate == "resumed" else "M1",
    ) as origin:
        human = {"wake": False, "legacy": None}.get(gate, True)
        await _asked_by_person(committing_sessionmaker, origin.id, human)
        result = await _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation=work,
            switch={"switch_check": "check", "switch": "commit"}.get(gate),  # type: ignore[arg-type]
        )
    async with committing_sessionmaker() as session:
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
        )
    first = "" if work is None else "\nFirst: finish the churn writeup."
    if gate == "person":
        assert [(p.requested_work, p.created_at) for p in pending] == [
            (work or HANDOFF_PICKUP_SEED, origin.created_at)
        ], "one turn, superseded by any message newer than the one that asked"
        assert result.continuation_recorded is True
        assert result.confirmation.startswith("research-bot is taking over, starting now.")
        assert result.confirmation.endswith(first or "its files.")
    else:
        assert pending == [], f"{gate}: nothing is queued"
        assert result.continuation_recorded is False
        assert result.confirmation.startswith("research-bot is taking over from your next message.")
        assert "First:" not in result.confirmation


_RELAY_APP = "https://daimon.example.com/mcp"


def _relay_server() -> list[dict[str, str]]:
    from daimon.core.mcp_identity import relay_url

    return [{"type": "url", "name": "old-records", "url": relay_url(_RELAY_APP, "old-records")}]


@pytest.mark.parametrize("case", ["relay_channel", "relay_dm", "to_relay", "plain"])
async def test_a_relay_agent_hands_nothing_off_and_is_handed_nothing(
    case: str,
    db_session: AsyncSession,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A relay agent (channel turn: relay hold; DM: relay server) refuses to hand off. Handing
    a thread to a relay agent binds it but leaves no summary or queued work; between agents with
    no relay server the summary and work are kept as before."""
    from daimon.core.turn_hold import TurnHold

    tenant = await make_tenant(db_session)
    caller = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    destination = ma_agent_payload(
        id=_DESTINATION_ID,
        name=_DESTINATION_NAME,
        model=ma_model_config("claude-sonnet-5", speed="standard"),
        metadata={
            MA_METADATA_KEY_TENANT: str(tenant.id),
            MA_METADATA_KEY_NAME: _DESTINATION_NAME,
        },
        mcp_servers=_relay_server() if case == "to_relay" else [],
    )
    responder = ma_agent_payload(
        id=_RESPONDER_ID,
        name="daimon",
        model=ma_model_config("claude-sonnet-5", speed="standard"),
        metadata={MA_METADATA_KEY_TENANT: str(tenant.id), MA_METADATA_KEY_NAME: "daimon"},
        mcp_servers=_relay_server() if case == "relay_dm" else [],
    )
    runtime = _runtime(committing_sessionmaker, _client([destination, responder]))
    runtime.settings.mcp.public_url = HttpUrl(_RELAY_APP)  # pyright: ignore[reportAttributeAccessIssue]
    auth = auth_identity(
        caller.id,
        tenant.id,
        role=Role.USER,
        platform="discord",
        platform_user_id="42",
        chat_session_id="test-session",
        hold=TurnHold("discord", "C_PARENT", client=False, relay=True)
        if case == "relay_channel"
        else None,
    )

    async with discord_turn_origin(
        committing_sessionmaker, tenant, caller, platform_message_id="M1"
    ) as origin:
        await _asked_by_person(committing_sessionmaker, origin.id)
        call = _hand_off_task_impl(
            runtime,
            auth,
            origin_context_id=str(origin.id),
            agent_id=_DESTINATION_ID,
            continuation="finish the churn writeup",
            summary="We decided to drop the annual plan and keep monthly billing.",
        )
        if case in ("relay_channel", "relay_dm"):
            with pytest.raises(ToolError, match="can't hand"):
                await call
        else:
            await call

    async with committing_sessionmaker() as session:
        binding = await get_binding(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
        )
        pending = await list_pending_continuations(
            session, tenant_id=tenant.id, platform="discord", thread_id="T_THREAD"
        )
        summary = await take_handoff_summary(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="C_PARENT",
            thread_id="T_THREAD",
            responder_ma_agent_id=_DESTINATION_ID,
            account_id=caller.id,
        )
    if case in ("relay_channel", "relay_dm"):
        assert binding is None and pending == [] and summary is None
    elif case == "to_relay":
        assert binding is not None and summary is None and pending == []
    else:
        assert binding is not None and summary is not None
        assert len(pending) == 1
