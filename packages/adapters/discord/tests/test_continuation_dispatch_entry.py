"""Tests for `DaimonBot`'s continuation-dispatch entry points.

`dispatch_continuations_in_thread` is the entry a caller OUTSIDE a turn uses
(a private-form submission, say); it takes the same per-thread `_processing`
guard a mention takes, then delegates to `_dispatch_continuations`, which the
turn tail calls directly because it already owns the guard.

`_run_continuation_turn` is exercised with `bind_session` /
`run_prepared_turn` patched at the names `bot.py` imports (the precedent in
`test_continuity_orchestration.py`) so the assertion is about the turn
controls the follow-up runs with, not the session-preparation pipeline.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, patch

import discord
import pytest
from daimon.adapters.discord.bot import DaimonBot
from daimon.adapters.discord.request_guard import wanted_now
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_audience import channel_has_outsiders
from daimon.core.config import McpSettings, ThreadNamingSettings
from daimon.core.continuity.continuation import (
    ContinuationDecision,
    ContinuationRequest,
    ResponderChanged,
)
from daimon.core.continuity.wakes import enqueue_wake, poll_wakes_once
from daimon.core.discord_card import component_text
from daimon.core.features.service import set_workspace_feature
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.outside_access import outside_access
from daimon.core.scope import DeploymentDefault, ResolvedConfig
from daimon.core.stores import host_call_cards as host_cards
from daimon.core.stores import tenant_ledger
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import ContinuationReason, Role, TaskContinuationRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.task_continuations import (
    get_continuation,
    list_pending_continuations,
    record_continuation,
)
from daimon.core.stores.thread_sessions import list_orphaned_turns, mark_turn_active
from daimon.core.stores.workspace_members import upsert_member
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TurnState
from daimon.testing.db_faults import MARK_TURN, database_refuses
from daimon.testing.discord_builders import discord_runtime
from daimon.testing.factories import make_account, make_tenant, make_thread_session
from daimon.testing.ma_models import ma_agent, ma_environment
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import make_bot
from .shared_fakes import AsyncIter as _AsyncIter

_resolved_config = partial(
    ResolvedConfig,
    agent_name="test-agent",
    agent_name_tier="tenant",
    environment_name="test-env",
    environment_name_tier="tenant",
)


_THREAD_ID = 4242


def _make_guild(
    *,
    member: object = None,
    fetch_error: Exception | None = None,
    cached_member: object = None,
) -> MagicMock:
    """A guild whose `fetch_member` returns `member` for the requester.

    With no `member`, `fetch_member` raises `fetch_error` -- by default
    Discord's "unknown member" (the requester left). `cached_member` is what
    the member cache (`get_member`) would say, which may be stale.
    """
    guild = MagicMock(spec=discord.Guild)
    guild.owner_id = 1
    guild.unavailable = False
    if member is not None:
        member.guild = guild
    guild.get_member = MagicMock(return_value=cached_member)
    if member is not None:
        guild.fetch_member = AsyncMock(return_value=member)
    else:
        guild.fetch_member = AsyncMock(
            side_effect=fetch_error
            or discord.NotFound(MagicMock(status=404, reason="Not Found"), {"code": 10007})
        )
    return guild


def _make_member(*, admin: bool) -> MagicMock:
    member = MagicMock(spec=discord.Member)
    member.id = 555
    member.roles = []
    member.guild_permissions.administrator = admin
    member.guild_permissions.manage_guild = False
    return member


def _make_thread(*, thread_id: int = _THREAD_ID, guild: MagicMock | None = None) -> MagicMock:
    thread = MagicMock(spec=discord.Thread)
    thread.id = thread_id
    thread.guild = guild if guild is not None else _make_guild(member=_make_member(admin=False))
    thread.parent_id = thread_id - 1
    thread.history = MagicMock(return_value=_AsyncIter([]))
    message_ref = MagicMock()
    message_ref.id = 42
    message_ref.edit = AsyncMock()
    message_ref.delete = AsyncMock()
    thread.send = AsyncMock(return_value=message_ref)
    return thread


def _make_runtime(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    agent: object = None,
    agents: dict[str, object] | None = None,
) -> DiscordRuntime:
    settings = MagicMock()
    settings.mcp = McpSettings()
    settings.billing.markup = Decimal("1.0")
    settings.billing.signup_credit = Decimal("0")
    discord_settings = MagicMock()
    discord_settings.max_concurrent_turns_per_tenant = 100
    discord_settings.thread_open_notice_after_s = 3.0
    settings.discord = discord_settings
    settings.thread_naming = ThreadNamingSettings(enabled=False)
    anthropic = AsyncMock()
    anthropic.beta.agents.retrieve = AsyncMock(return_value=ma_agent())
    if agent is not None:
        anthropic.beta.agents.retrieve.return_value = agent
    if agents is not None:
        anthropic.beta.agents.retrieve.side_effect = lambda agent_id, **_: agents[agent_id]
    anthropic.beta.environments.retrieve = AsyncMock(return_value=ma_environment())
    anthropic.beta.agents.list = MagicMock(return_value=_AsyncIter([]))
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


async def _seed_pending_row(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    requested_work: str | None,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Seed one pending continuation for `_THREAD_ID`; return (tenant_id, key)."""
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=workspace_id)
        account = await make_account(session, tenant=tenant)
        idempotency_key = uuid.uuid4()
        await record_continuation(
            session,
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id=str(_THREAD_ID - 1),
            thread_id=str(_THREAD_ID),
            requester_account_id=account.id,
            requester_external_user_id="555",
            target_ma_agent_id="ag_target",
            target_name="target-agent",
            reason="task_handoff",
            idempotency_key=idempotency_key,
            requested_work=requested_work,
        )
    return tenant.id, idempotency_key


async def test_excluded_guild_dispatch_disables_identity(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    runtime = _make_runtime(db_session_factory)
    runtime.settings.agent_identity.enabled = True
    runtime.settings.agent_identity.excluded_discord_guild_ids = ["710000001"]
    bot = make_bot(runtime)
    thread = _make_thread()
    with patch(
        "daimon.adapters.discord.bot.dispatch_pending_continuations", new_callable=AsyncMock
    ) as dispatch:
        await bot._dispatch_continuations(  # pyright: ignore[reportPrivateUsage]
            tenant_id=uuid.uuid4(), thread=thread, guild_id="710000001"
        )
    assert dispatch.await_args.kwargs["identity_enabled"] is False


async def test_dispatch_continuations_in_thread_skips_a_thread_already_processing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A thread with a turn in flight is left alone, guard and row untouched.

    The running turn reaches `_dispatch_continuations` at its own tail, so the
    row is not dropped -- and the guard this call did not take must not be
    released by it either.
    """
    tenant_id, key = await _seed_pending_row(
        db_session_factory, workspace_id="710000001", requested_work="pick up the report"
    )
    bot = make_bot(_make_runtime(db_session_factory))
    thread = _make_thread()
    bot._processing.add(thread.id)  # pyright: ignore[reportPrivateUsage]

    await bot.dispatch_continuations_in_thread(
        tenant_id=tenant_id, thread=thread, guild_id="710000001"
    )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
        pending = await list_pending_continuations(
            session, tenant_id=tenant_id, platform="discord", thread_id=str(_THREAD_ID)
        )
    assert row is not None, "the seeded continuation should still exist"
    assert row.status == "pending", (
        "a thread already processing must not have its continuation claimed"
    )
    assert len(pending) == 1, (
        f"the row must stay pending for the running turn's tail, got {pending}"
    )
    assert thread.id in bot._processing, (  # pyright: ignore[reportPrivateUsage]
        "the guard belongs to the turn that took it; a skipped call must not release it"
    )


async def test_dispatch_continuations_in_thread_releases_the_guard_after_dispatch(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The guard is taken for the dispatch and released once it is done.

    A save-only continuation (`requested_work=None`) settles `skip_save_only`
    without running a turn, which is enough to prove the dispatch really ran
    inside the guard rather than being skipped by it.
    """
    tenant_id, key = await _seed_pending_row(
        db_session_factory, workspace_id="710000002", requested_work=None
    )
    bot = make_bot(_make_runtime(db_session_factory))
    thread = _make_thread()

    await bot.dispatch_continuations_in_thread(
        tenant_id=tenant_id, thread=thread, guild_id="710000002"
    )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None, "the seeded continuation should still exist"
    assert row.status == "skipped", "the dispatch must have run and settled the row"
    assert row.skip_reason == "skip_save_only", f"unexpected skip reason {row.skip_reason}"
    assert thread.id not in bot._processing, (  # pyright: ignore[reportPrivateUsage]
        "the guard must be released once the dispatch finishes"
    )


async def test_dispatch_continuations_in_thread_releases_the_guard_when_dispatch_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A dispatch that blows up must not strand the thread's guard forever."""
    bot = make_bot(_make_runtime(db_session_factory))
    thread = _make_thread()
    tenant_id = uuid.uuid4()

    with (
        patch(
            "daimon.adapters.discord.bot.dispatch_pending_continuations",
            new_callable=AsyncMock,
            side_effect=RuntimeError("boom"),
        ),
        pytest.raises(RuntimeError),
    ):
        await bot.dispatch_continuations_in_thread(
            tenant_id=tenant_id, thread=thread, guild_id="710000003"
        )

    assert thread.id not in bot._processing, (  # pyright: ignore[reportPrivateUsage]
        "a raising dispatch must still release the guard"
    )


def _make_continuation_row(
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    reason: ContinuationReason,
    target_ma_agent_id: str = "ag_test",
) -> TaskContinuationRow:
    """A claimed row queued for `target_ma_agent_id`; by default the agent admission resolves."""
    now = datetime.now(UTC)
    return TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        platform="discord",
        thread_id=str(_THREAD_ID),
        parent_channel_id=str(_THREAD_ID - 1),
        requester_account_id=account_id,
        requester_external_user_id="555",
        target_ma_agent_id=target_ma_agent_id,
        target_name="test-agent" if target_ma_agent_id == "ag_test" else "target-agent",
        requested_work="finish the migration",
        reason=reason,
        attended=True,
        status="claimed",
        skip_reason=None,
        idempotency_key=uuid.uuid4(),
        created_at=now,
        claimed_at=now,
        delivered_at=None,
    )


def _make_prepared_turn(*, account_id: uuid.UUID) -> PreparedTurn:
    from daimon.core.turn.admission import Admission

    async def _noop_recorder(*, event: object) -> None:
        return None

    return PreparedTurn(
        admission=Admission(
            account_id=account_id,
            agent=ma_agent(),
            environment=ma_environment(),
            config=_resolved_config(),
        ),
        ma_session_id="sess_test",
        mapping_id=None,
        watermark=None,
        reused=True,
        session_account_id=account_id,
        _record=_noop_recorder,
        continuity=ContinuityOutcome(state="continued", transfer_kind="none"),
    )


async def _run_continuation_and_capture_controls(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    reason: ContinuationReason,
) -> str:
    """Run one continuation turn and return the `user_message` it ran with."""
    controls, _ = await _run_continuation(
        db_session_factory, workspace_id=workspace_id, reason=reason
    )
    return controls


async def _run_continuation(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    reason: ContinuationReason,
    attended: bool = True,
    guild: MagicMock | None = None,
    prior_role: Role | None = None,
    target_ma_agent_id: str = "ag_test",
    membership_refusal_at: str | None = None,
    audience_setup: bool = False,
    audience_mode_value: str = "on",
    stored_roles: tuple[str, ...] | None = ("9001",),
    recorded: bool = False,
    marked_by: str | None = None,
    lost: list[bool] | None = None,
) -> tuple[str, uuid.UUID]:
    """Run one continuation turn; return its `user_message` and the tenant id.

    `prior_role` pre-stamps the requester's account as a previous turn would
    have, so a test can show the continuation re-derives the role rather than
    inheriting it. `recorded` binds the turn to a stored session record, which it marks;
    another turn's message `marked_by` already does. With `lost` the process has lost its
    messages when the card ends, and the list says for each edit whether it may still go out;
    a run that refuses nothing else then returns with its answer refused by the room.
    """
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=workspace_id)
        await tenant_ledger.insert_entry(
            session,
            tenant_id=tenant.id,
            delta_usd=Decimal("100.00"),
            reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )
        account = await make_account(session, tenant=tenant)
        if audience_setup:
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id="555"
            )
            requester_account = await get_account(session, principal.account_id)
            assert requester_account is not None
            account = requester_account
            await set_access_policy(
                session,
                tenant_id=tenant.id,
                policy=TenantAccessPolicy(internal_role_ids=("9001",)),
            )
            await set_workspace_feature(
                session,
                None,
                tenant_id=tenant.id,
                platform="discord",
                key="audience_hold",
                value=audience_mode_value,
                account_id=None,
                surface="chat",
            )
            now = datetime.now(UTC)
            await publish_facts(
                session,
                tenant_id=tenant.id,
                rooms={str(_THREAD_ID - 1): StoredRoom(RoomFacts(False, False))},
                now=now,
                fresh_until=now + timedelta(hours=1),
            )
            if stored_roles is not None:
                await upsert_member(
                    session,
                    tenant_id=tenant.id,
                    platform_user_id="555",
                    is_admin=False,
                    now=now,
                    role_ids=stored_roles,
                )
        if prior_role is not None:
            principal = await get_or_create_platform_principal(
                session, tenant_id=tenant.id, platform="discord", external_id="555"
            )
            await set_role(session, principal.account_id, prior_role)
        record = (
            await make_thread_session(
                session, tenant=tenant, account=account, thread_id=str(_THREAD_ID)
            )
            if recorded
            else None
        )
        if record is not None and marked_by is not None:
            await mark_turn_active(
                session, id=record.id, active_turn_message_id=marked_by, now=datetime.now(UTC)
            )

    bot = make_bot(_make_runtime(db_session_factory))
    thread = _make_thread(guild=guild)
    if lost is not None:

        async def edit(**_: object) -> None:
            lost.append(wanted_now()())

        bot.may_show_failure = lambda: False
        thread.send.return_value.edit = AsyncMock(side_effect=edit)
    bot.get_guild = MagicMock(return_value=thread.guild)
    bot.fetch_guild = AsyncMock(return_value=thread.guild)
    if audience_setup and reason in ("watch_fired", "watch_report", "job_finished"):
        from .watch_fixtures import WatchDiscordRest

        rest = WatchDiscordRest(bot)
        # Synthetic guild: everyone may use the thread even after the owner's custom roles vanish.
        rest.member_roles = []
        rest.everyone_permissions = rest.permissions.value
    if guild is not None:
        from daimon.adapters.discord.membership import GatewayMembershipResolver

        bot.membership_resolver = GatewayMembershipResolver(bot)
        bot.runtime = replace(
            bot.runtime,
            turn_deps=replace(bot.runtime.turn_deps, membership_resolver=bot.membership_resolver),
        )
    row = _make_continuation_row(
        tenant_id=tenant.id,
        account_id=account.id,
        reason=reason,
        target_ma_agent_id=target_ma_agent_id,
    )
    decision = ContinuationDecision(action="dispatch", seed_user_message="finish the migration")

    row = row.model_copy(update={"attended": attended})
    replacement = MagicMock(spec=discord.Message)
    replacement.id = 43
    replacement.delete = AsyncMock()

    with (
        patch(
            "daimon.core.turn.admission.resolve_config", new_callable=AsyncMock
        ) as resolve_config,
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch("daimon.adapters.discord.bot.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock) as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_test"
        resolve_env.return_value = "env_test"
        bind.return_value = replace(
            _make_prepared_turn(account_id=account.id), mapping_id=record and record.id
        )

        async def refuse_membership(*_args, send_attempted: bool = False, **_kwargs):
            from daimon.core.turn.errors import AdmissionDenied

            thread.send.assert_awaited_once()
            thread.send.return_value.delete.assert_not_awaited()
            denial = AdmissionDenied(reason="membership_unavailable")
            denial.send_attempted = send_attempted
            raise denial

        if membership_refusal_at == "bind":
            bind.side_effect = refuse_membership
        run_turn.return_value = RunOutcome(
            state=TurnState(),
            ma_session_id="sess_test",
            mapping_id=None,
            recovered=False,
        )

        async def check_origin(*args, **kwargs):
            from daimon.core.stores.turn_origins import get_active_origin
            from daimon.core.turn_origin import current_origin_id

            origin_id = current_origin_id.get()
            assert origin_id is not None
            async with db_session_factory() as session:
                principal = await get_or_create_platform_principal(
                    session,
                    tenant_id=tenant.id,
                    platform=row.platform,
                    external_id=row.requester_external_user_id,
                )
                origin = await get_active_origin(
                    session,
                    origin_id=origin_id,
                    tenant_id=tenant.id,
                    account_id=principal.account_id,
                    platform=row.platform,
                    now=datetime.now(UTC),
                )
            assert origin is not None
            assert origin.attended is kwargs["attended"]
            async with db_session_factory() as evidence_db:
                assert (
                    await evidence_db.scalar(
                        text(
                            "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                            "FROM turn_origins WHERE id = :id"
                        ),
                        {"id": origin.id},
                    )
                    is True
                )
            assert (origin.direct_mention_message_id, origin.lease_holder) == (None, None), (
                "a continuation has no gateway evidence or lease holder for a read"
            )
            if membership_refusal_at == "send":
                await refuse_membership()
            if membership_refusal_at == "sent":
                await refuse_membership(send_attempted=True)
            if membership_refusal_at == "ended":
                await kwargs["lifecycle"].end_card("Already finished.")
                await refuse_membership()
            if membership_refusal_at == "replaced":
                kwargs["lifecycle"]._message_ref = replacement
                await refuse_membership()
            if lost is not None:
                from daimon.core.audience_refusal import AUDIENCE_CONTAINED
                from daimon.core.turn.errors import AdmissionDenied
                from daimon.core.turn.output import OutputAuthorization

                async def outsiders() -> None:
                    raise AdmissionDenied(reason="invoker_not_allowed", detail=AUDIENCE_CONTAINED)

                latch = OutputAuthorization(outsiders)
                kwargs["lifecycle"].set_audience_latch(latch)
                with pytest.raises(AdmissionDenied):
                    await latch.check()
            return run_turn.return_value

        run_turn.side_effect = check_origin
        if membership_refusal_at is not None:
            from daimon.core.stores.turn_card_intents import list_recoverable_turn_card_intents
            from daimon.core.turn.errors import AdmissionDenied

            with pytest.raises(AdmissionDenied, match="membership_unavailable"):
                await bot._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
                    row, decision, thread=thread, tenant_id=tenant.id, guild_id=workspace_id
                )
            thread.send.assert_awaited_once()
            initial = thread.send.return_value
            if membership_refusal_at in ("bind", "send"):
                initial.edit.assert_not_awaited()
                initial.delete.assert_awaited_once()
            else:
                initial.delete.assert_not_awaited()
            if membership_refusal_at in ("sent", "ended"):
                initial.edit.assert_awaited_once()
                contents = component_text(initial.edit.await_args.kwargs["view"].to_components())
                expected = (
                    "Try again in a minute."
                    if membership_refusal_at == "sent"
                    else "Already finished."
                )
                assert expected in "\n".join(contents)
            if membership_refusal_at == "replaced":
                replacement.delete.assert_awaited_once()
            async with db_session_factory() as session:
                intents = await list_recoverable_turn_card_intents(session, platform="discord")
            if membership_refusal_at in ("ended", "replaced"):
                (intent,) = intents
                assert intent.message_id == "42"
            else:
                assert not intents
            return "", tenant.id
        await bot._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row, decision, thread=thread, tenant_id=tenant.id, guild_id=workspace_id
        )

    assert run_turn.await_args is not None, "the follow-up turn should have run"
    assert (run_turn.await_args.kwargs.get("before_send") is not None) is (
        reason in ("watch_fired", "watch_report", "job_finished")
    )
    from daimon.core.stores.turn_card_intents import get_turn_card_intent

    async with db_session_factory() as session:
        intent = await get_turn_card_intent(
            session, id=run_turn.await_args.kwargs["turn_card_intent_id"]
        )
    assert intent is not None
    assert (intent.tenant_id, intent.platform, intent.channel_id, intent.thread_id) == (
        tenant.id,
        "discord",
        row.parent_channel_id,
        str(thread.id),
    )
    assert run_turn.await_args.kwargs["attended"] is (
        row.attended and row.reason not in ("timer", "watch_fired", "watch_report", "job_finished")
    )
    # The answer is kept with the question the work was queued under, never the seed.
    assert run_turn.await_args.kwargs["continues"] == row
    assert run_turn.await_args.kwargs.get("request_text") is None
    user_message = run_turn.await_args.kwargs["user_message"]
    assert isinstance(user_message, str), "user_message should be the rendered controls + seed"
    return user_message, tenant.id


@pytest.mark.parametrize("phase", ["bind", "send"])
async def test_continuation_posts_progress_immediately_and_discards_it_on_membership_retry(
    db_session_factory: async_sessionmaker[AsyncSession],
    phase: str,
) -> None:
    await _run_continuation(
        db_session_factory,
        workspace_id="710000178",
        reason="task_handoff",
        guild=_make_guild(member=_make_member(admin=False)),
        membership_refusal_at=phase,
    )


@pytest.mark.parametrize("phase", ["sent", "ended", "replaced"])
async def test_continuation_keeps_sent_or_ended_cards_and_can_recover_the_original(
    db_session_factory: async_sessionmaker[AsyncSession], phase: str
) -> None:
    await _run_continuation(
        db_session_factory,
        workspace_id="710000179",
        reason="task_handoff",
        guild=_make_guild(member=_make_member(admin=False)),
        membership_refusal_at=phase,
    )


@pytest.mark.parametrize("refusal", ["sent", None])
async def test_a_continuations_card_does_not_become_an_error_once_its_messages_are_lost(
    db_session_factory: async_sessionmaker[AsyncSession], refusal: str | None
) -> None:
    """Its run failed, or returned with the answer refused by the room."""
    lost: list[bool] = []
    await _run_continuation(
        db_session_factory,
        workspace_id="710000188",
        reason="task_handoff",
        guild=_make_guild(member=_make_member(admin=False)),
        membership_refusal_at=refusal,
        lost=lost,
    )
    assert lost == [False]


async def test_continuation_turn_omits_handoff_notice_for_private_input(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """`private_input_applied` re-runs the SAME agent, so there is no handoff.

    A `task_handoff` row still gets the notice -- the suppression is keyed on
    the row's `reason`, not on the dispatch path.
    """
    private_controls = await _run_continuation_and_capture_controls(
        db_session_factory, workspace_id="710000004", reason="private_input_applied"
    )
    assert '"handoff"' not in private_controls, (
        f"a private-input continuation must carry no handoff block, got {private_controls}"
    )
    assert "If handoff is present" not in private_controls, (
        "the handoff instruction paragraph must be absent with no handoff block"
    )
    assert private_controls.endswith("finish the migration"), (
        "the requester's own words still seed the turn"
    )

    handoff_controls = await _run_continuation_and_capture_controls(
        db_session_factory, workspace_id="710000005", reason="task_handoff"
    )
    assert '"handoff"' in handoff_controls, (
        f"a task handoff must still carry the one-time notice, got {handoff_controls}"
    )


@pytest.mark.parametrize("reason", ["task_handoff", "private_input_applied"])
async def test_continuation_turn_refuses_work_queued_for_another_agent(
    db_session_factory: async_sessionmaker[AsyncSession], reason: ContinuationReason
) -> None:
    """Every wake runs only as the agent it was queued for, not only a timer."""
    with pytest.raises(ResponderChanged, match="queued for target-agent"):
        await _run_continuation(
            db_session_factory,
            workspace_id="710000020" if reason == "task_handoff" else "710000021",
            reason=reason,
            target_ma_agent_id="ag_target",
        )


async def _requester_account_role(
    db_session_factory: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID
) -> Role:
    async with db_session_factory() as session, session.begin():
        principal = await get_or_create_platform_principal(
            session, tenant_id=tenant_id, platform="discord", external_id="555"
        )
        account = await get_account(session, principal.account_id)
    assert account is not None, "admit must have resolved the requester's account"
    return account.role


async def test_continuation_turn_runs_as_admin_when_requester_is_a_guild_admin(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A private form an admin submitted resumes as admin.

    The continuation used to hardcode USER, so an admin's setup run lost its
    admin tools on the turn that applied their answer and stopped there.
    """
    controls, tenant_id = await _run_continuation(
        db_session_factory,
        workspace_id="710000010",
        reason="private_input_applied",
        guild=_make_guild(member=_make_member(admin=True)),
    )
    assert '"current_role": "admin"' in controls, (
        f"an admin requester's continuation must carry the admin role, got {controls}"
    )
    assert await _requester_account_role(db_session_factory, tenant_id) == Role.ADMIN, (
        "the live-role gate the resumed turn's MCP calls read must say admin"
    )


@pytest.mark.parametrize(
    ("workspace_id", "guild", "refusal"),
    [
        pytest.param(
            "710000020", _make_guild(member=_make_member(admin=False)), None, id="non-admin-member"
        ),
        pytest.param(
            "710000021", _make_guild(), "invoker_not_allowed", id="requester-left-the-guild"
        ),
        pytest.param(
            "710000023",
            _make_guild(member=_make_member(admin=False), cached_member=_make_member(admin=True)),
            None,
            id="stale-cached-admin-lost-the-role",
        ),
        pytest.param(
            "710000024",
            _make_guild(cached_member=_make_member(admin=True)),
            "invoker_not_allowed",
            id="stale-cached-admin-left-the-guild",
        ),
        pytest.param(
            "710000022",
            _make_guild(fetch_error=discord.HTTPException(MagicMock(status=503), "unavailable")),
            "membership_unavailable",
            id="discord-lookup-failed",
        ),
    ],
)
async def test_continuation_turn_never_runs_as_admin_without_a_live_admin_requester(
    db_session_factory: async_sessionmaker[AsyncSession],
    workspace_id: str,
    guild: MagicMock,
    refusal: str | None,
) -> None:
    """A non-admin's form never produces an admin continuation -- even when
    the requester's account was admin on an earlier turn."""
    if refusal is not None:
        from daimon.core.ma_identity import derive_tenant_uuid
        from daimon.core.turn.errors import AdmissionDenied

        with pytest.raises(AdmissionDenied, match=refusal):
            await _run_continuation(
                db_session_factory,
                workspace_id=workspace_id,
                reason="private_input_applied",
                guild=guild,
                prior_role=Role.ADMIN,
            )
        tenant_id = derive_tenant_uuid(platform="discord", workspace_id=workspace_id)
        assert await _requester_account_role(db_session_factory, tenant_id) == Role.USER
        return
    controls, tenant_id = await _run_continuation(
        db_session_factory,
        workspace_id=workspace_id,
        reason="private_input_applied",
        guild=guild,
        prior_role=Role.ADMIN,
    )
    assert '"current_role": "user"' in controls, f"continuation must run as user, got {controls}"
    assert await _requester_account_role(db_session_factory, tenant_id) == Role.USER, (
        "a stale admin stamp must not survive into the continuation"
    )


@pytest.mark.parametrize(
    ("reason", "membership"),
    [
        ("watch_fired", "no_roles"),
        ("watch_report", "no_roles"),
        ("job_finished", "no_roles"),
        ("private_input_applied", "no_roles"),
        ("private_input_applied", "left"),
        ("private_input_applied", "lookup_failed"),
    ],
)
async def test_continuation_uses_known_empty_roles_before_an_older_member_record(
    db_session_factory: async_sessionmaker[AsyncSession],
    reason: ContinuationReason,
    membership: str,
) -> None:
    """The continuation's live member evidence wins over an older internal role."""
    from daimon.adapters.discord import bot as bot_module
    from daimon.core.turn.errors import AdmissionDenied

    guild = _make_guild(
        member=_make_member(admin=False) if membership == "no_roles" else None,
        fetch_error=(
            discord.HTTPException(MagicMock(status=503), "unavailable")
            if membership == "lookup_failed"
            else None
        ),
    )
    seen_roles: list[tuple[str, ...] | None] = []
    seen_answer_roles: list[tuple[str, ...] | None] = []
    seen_holds: list[bool] = []
    seen_authorization: list[tuple[tuple[str, ...], bool | None]] = []
    real_admit = bot_module.admit
    seen_people: list[str] = []

    async def observe_admit(*args: Any, **kwargs: Any) -> Any:
        seen_roles.append(kwargs["standing"].event_role_ids)
        seen_answer_roles.append(kwargs["event_role_ids"])
        seen_authorization.append((kwargs["role_ids"], kwargs["verified_membership"]))
        admission = await real_admit(*args, **kwargs)
        seen_people.append(admission.person)
        seen_holds.append(admission.hold is not None)
        return admission

    async def run() -> None:
        await _run_continuation(
            db_session_factory,
            workspace_id="710000099",
            reason=reason,
            guild=guild,
            audience_setup=True,
        )

    with patch.object(bot_module, "admit", side_effect=observe_admit):
        if membership in ("lookup_failed", "left"):
            denial = (
                "membership_unavailable" if membership == "lookup_failed" else "invoker_not_allowed"
            )
            with pytest.raises(AdmissionDenied, match=denial):
                await run()
        elif reason in ("watch_fired", "watch_report"):
            with pytest.raises(AdmissionDenied, match="runs_elsewhere"):
                await run()
        else:
            await run()
    assert seen_roles == ([None] if membership == "lookup_failed" else [()])
    assert seen_answer_roles == seen_roles, "the answer reads the same live roles as standing"
    assert seen_authorization == [
        ((), True if reason in ("watch_fired", "watch_report", "job_finished") else None)
    ]
    assert seen_people == (["not_internal"] if membership == "no_roles" else [])
    if membership == "no_roles":
        assert seen_holds == [True]


@pytest.mark.parametrize("membership", ["no_roles", "left"])
@pytest.mark.parametrize(
    ("mode", "stored_roles"),
    [("on", ("9001",)), ("shadow", ("9001",)), ("off", ("9001",)), ("on", None)],
)
async def test_continuation_empty_roles_change_standing_without_changing_authorization(
    db_session_factory: async_sessionmaker[AsyncSession],
    membership: str,
    mode: str,
    stored_roles: tuple[str, ...] | None,
) -> None:
    from daimon.adapters.discord import bot as bot_module
    from daimon.core.ma_identity import derive_tenant_uuid
    from daimon.core.turn.errors import AdmissionDenied

    workspace_id = "710000099"
    guild = _make_guild(member=_make_member(admin=False) if membership == "no_roles" else None)
    seen_roles: list[tuple[str, ...] | None] = []
    seen_people: list[str] = []
    admitted: list[Any] = []
    real_admit = bot_module.admit

    async def observe_admit(*args: Any, **kwargs: Any) -> Any:
        seen_roles.append(kwargs["standing"].event_role_ids)
        assert kwargs["role_ids"] == ()
        assert kwargs["verified_membership"] is None
        result = await real_admit(*args, **kwargs)
        admitted.append(result)
        seen_people.append(result.person)
        return result

    async def run() -> None:
        await _run_continuation(
            db_session_factory,
            workspace_id=workspace_id,
            reason="private_input_applied",
            guild=guild,
            prior_role=Role.ADMIN,
            audience_setup=True,
            audience_mode_value=mode,
            stored_roles=stored_roles,
        )

    with patch.object(bot_module, "admit", side_effect=observe_admit):
        if membership == "left":
            with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
                await run()
        else:
            await run()

    assert seen_roles == [()]
    assert seen_people == (
        ["not_internal" if mode != "off" else None] if membership == "no_roles" else []
    )
    assert guild.fetch_member.await_count >= 1

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=workspace_id)
    assert await _requester_account_role(db_session_factory, tenant_id) is (
        Role.ADMIN if mode == "on" else Role.USER
    )
    async with db_session_factory() as session:
        audience = await channel_has_outsiders(
            session,
            tenant_id=tenant_id,
            platform="discord",
            channel_id=str(_THREAD_ID - 1),
            mode=mode,
        )
    if admitted:
        github = outside_access(mode=mode, audience=audience, standing=seen_people[0]).github
        assert github.answer == ("keep" if mode == "off" else "withhold")
        assert admitted[0].github == github
        assert (admitted[0].hold is not None) is (mode == "on")


async def test_failed_continuation_lookup_uses_mains_second_live_check(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A failed event lookup cannot replace main's authorization lookup."""
    from daimon.adapters.discord import bot as bot_module

    member = _make_member(admin=False)
    role = MagicMock(spec=discord.Role)
    role.id = 9001
    role.is_default.return_value = False
    member.roles = [role]
    guild = _make_guild(member=member)
    fetches: list[tuple[str, int]] = []

    async def fetch(user_id: int) -> MagicMock:
        if not fetches:
            fetches.append(("failed", user_id))
            raise discord.HTTPException(MagicMock(status=503), "unavailable")
        fetches.append(("member", user_id))
        return member

    guild.fetch_member = AsyncMock(side_effect=fetch)
    seen_roles: list[tuple[str, ...] | None] = []
    admitted: list[Any] = []
    real_admit = bot_module.admit

    async def observe_admit(*args: Any, **kwargs: Any) -> Any:
        seen_roles.append(kwargs["standing"].event_role_ids)
        result = await real_admit(*args, **kwargs)
        admitted.append(result)
        return result

    with patch.object(bot_module, "admit", side_effect=observe_admit):
        await _run_continuation(
            db_session_factory,
            workspace_id="710000099",
            reason="private_input_applied",
            guild=guild,
            audience_setup=True,
            stored_roles=None,
        )

    assert fetches == [("failed", 555), ("member", 555)]
    assert guild.fetch_member.await_count == 2
    assert seen_roles == [None]
    assert len(admitted) == 1
    assert admitted[0].person == "internal"


async def test_dispatch_skipped_while_processing_runs_when_the_thread_is_released(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A form submitted after the owner's own dispatch is not stranded.

    An owner holds the thread's `_processing` slot and has already run its
    dispatch (the turn tail) when the credential modal's dispatch arrives, so
    that call is skipped. When the owner releases the thread, the skipped
    dispatch must run (formal/thread_queue `FormDuringTail`), not wait for
    the next message in the thread.
    """
    tenant_id, key = await _seed_pending_row(
        db_session_factory, workspace_id="710000006", requested_work=None
    )
    bot = make_bot(_make_runtime(db_session_factory))
    thread = _make_thread()
    real_dispatch = bot._dispatch_continuations  # pyright: ignore[reportPrivateUsage]
    calls = 0

    async def _owner_tail_then_form(**kwargs: object) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            # The owner's tail dispatch has run; the form lands now.
            await bot.dispatch_continuations_in_thread(
                tenant_id=tenant_id, thread=thread, guild_id="710000006"
            )
            return
        await real_dispatch(**kwargs)  # pyright: ignore[reportArgumentType]

    with patch.object(bot, "_dispatch_continuations", side_effect=_owner_tail_then_form):
        await bot.dispatch_continuations_in_thread(
            tenant_id=tenant_id, thread=thread, guild_id="710000006"
        )
        for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert row.status == "skipped" and row.skip_reason == "skip_save_only", (
        f"the skipped dispatch must run once the thread is released, got {row.status}"
    )
    assert thread.id not in bot._processing  # pyright: ignore[reportPrivateUsage]


async def _seed_due_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    funded: bool,
    reason: ContinuationReason = "task_handoff",
    approved_call: bool = False,
) -> tuple[uuid.UUID, uuid.UUID]:
    """Seed one wake already due in `_THREAD_ID`; return (tenant_id, key).

    `approved_call` also leaves one press-approved host call in the thread for the target.
    """
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=workspace_id)
        if funded:
            await tenant_ledger.insert_entry(
                session,
                tenant_id=tenant.id,
                delta_usd=Decimal("100.00"),
                reason="trial",
                idempotency_key=f"trial:{tenant.id}",
            )
        account = await make_account(session, tenant=tenant)
        if approved_call:
            created = await host_cards.create_card(
                session,
                tenant_id=tenant.id,
                origin_id=uuid.uuid4(),
                requester_account_id=account.id,
                requester_platform_user_id="555",
                platform="discord",
                channel_id=str(_THREAD_ID - 1),
                thread_id=str(_THREAD_ID),
                executing_agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_target"),
                executing_ma_agent_id="ag_target",
                agent_name="target-agent",
                tool_name="delete_allowance",
                args_digest="d1",
                reference={"args": {"allowance_id": "a1"}},
                expires_at=datetime.now(UTC) + timedelta(minutes=10),
            )
            assert created is not None, "the call is recorded"
            claimed = await host_cards.claim(
                session,
                tenant_id=tenant.id,
                card_id=created.row.id,
                to="approved",
                now=datetime.now(UTC),
            )
            assert claimed is not None, "the press approves it"
    request = ContinuationRequest(
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id=str(_THREAD_ID - 1),
        thread_id=str(_THREAD_ID),
        requester_account_id=account.id,
        requester_external_user_id="555",
        target_ma_agent_id="ag_target",
        target_name="target-agent",
        requested_work="check the build again",
        reason=reason,
        idempotency_key=uuid.uuid4(),
    )
    await enqueue_wake(
        db_session_factory, request, available_at=datetime.now(UTC) - timedelta(seconds=1)
    )
    return tenant.id, request.idempotency_key


def _wake_bot(
    db_session_factory: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
) -> tuple[DaimonBot, MagicMock]:
    """A bot whose MA stub knows the wake's target agent, and a live thread for it."""
    target = ma_agent(id="ag_target", name="target-agent", tenant_id=tenant_id)
    bot = make_bot(_make_runtime(db_session_factory, agent=target))
    thread = _make_thread(guild=_make_guild(member=_make_member(admin=False)))
    return bot, thread


def _admission_patches() -> tuple[Any, ...]:
    return (
        patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock),
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock),
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock),
        patch("daimon.adapters.discord.bot.bind_session", new_callable=AsyncMock),
        patch("daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock),
    )


async def test_a_wake_denied_by_admission_settles_skipped_and_never_runs(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A wake goes through the same balance gate a mention does, and stops there."""
    tenant_id, key = await _seed_due_wake(
        db_session_factory, workspace_id="710000007", funded=False
    )
    bot, thread = _wake_bot(db_session_factory, tenant_id)

    p_config, p_agent, p_env, p_bind, p_run = _admission_patches()
    with (
        p_config as resolve_config,
        p_agent as resolve_agent,
        p_env as resolve_env,
        p_bind as bind,
        p_run as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_target"
        resolve_env.return_value = "env_test"
        await bot.dispatch_continuations_in_thread(
            tenant_id=tenant_id, thread=thread, guild_id="710000007"
        )

    bind.assert_not_awaited()
    run_turn.assert_not_awaited()
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert row.status == "skipped"
    assert row.skip_reason == "admission_denied:balance_depleted"


async def test_the_wake_poller_opens_the_thread_and_runs_the_wake_once(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Poll → open thread → admit/bind/run → delivered; a second poll finds nothing."""
    tenant_id, key = await _seed_due_wake(db_session_factory, workspace_id="710000008", funded=True)
    bot, thread = _wake_bot(db_session_factory, tenant_id)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    p_config, p_agent, p_env, p_bind, p_run = _admission_patches()
    with (
        p_config as resolve_config,
        p_agent as resolve_agent,
        p_env as resolve_env,
        p_bind as bind,
        p_run as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_target"
        resolve_env.return_value = "env_test"
        bind.return_value = _make_prepared_turn(account_id=uuid.uuid4())
        run_turn.return_value = RunOutcome(
            state=TurnState(), ma_session_id="sess_test", mapping_id=None, recovered=False
        )
        for _ in range(2):
            await poll_wakes_once(
                db_session_factory,
                platform="discord",
                open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
                now=datetime.now(UTC),
            )
            for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
                await task

    run_turn.assert_awaited_once()
    assert run_turn.await_args is not None
    assert run_turn.await_args.kwargs["user_message"].endswith("check the build again")
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status == "delivered" and row.attempts == 1


async def test_a_fired_timer_resumes_the_thread_with_its_note(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """A timer's turn runs in its thread with the note, framed as a timer, once."""
    tenant_id, key = await _seed_due_wake(
        db_session_factory, workspace_id="710000010", funded=True, reason="timer"
    )
    bot, thread = _wake_bot(db_session_factory, tenant_id)
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    p_config, p_agent, p_env, p_bind, p_run = _admission_patches()
    with (
        p_config as resolve_config,
        p_agent as resolve_agent,
        p_env as resolve_env,
        p_bind as bind,
        p_run as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_target"
        resolve_env.return_value = "env_test"
        bind.return_value = _make_prepared_turn(account_id=uuid.uuid4())
        run_turn.return_value = RunOutcome(
            state=TurnState(), ma_session_id="sess_test", mapping_id=None, recovered=False
        )
        for _ in range(2):
            await poll_wakes_once(
                db_session_factory,
                platform="discord",
                open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
                now=datetime.now(UTC),
            )
            for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
                await task

    run_turn.assert_awaited_once()
    assert run_turn.await_args is not None
    assert run_turn.await_args.kwargs["attended"] is False
    user_message = run_turn.await_args.kwargs["user_message"]
    assert "[timer] You set this timer" in user_message
    assert user_message.endswith("check the build again")
    assert '"handoff"' not in user_message, "a timer is the same agent, not a handoff"
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status == "delivered" and row.attempts == 1


async def test_the_wake_poller_settles_wakes_for_a_thread_that_is_gone(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id, key = await _seed_due_wake(db_session_factory, workspace_id="710000009", funded=True)
    bot, _thread = _wake_bot(db_session_factory, tenant_id)
    bot.get_channel = MagicMock(return_value=None)  # pyright: ignore[reportAttributeAccessIssue]
    bot.fetch_channel = AsyncMock(  # pyright: ignore[reportAttributeAccessIssue]
        side_effect=discord.NotFound(MagicMock(status=404, reason="Not Found"), "Unknown Channel")
    )

    await poll_wakes_once(
        db_session_factory,
        platform="discord",
        open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
        now=datetime.now(UTC),
    )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert row.status == "skipped" and row.skip_reason == "thread_unavailable"


async def test_a_timer_never_runs_as_an_agent_it_was_not_set_with(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The thread was rerouted to another agent while the timer waited.

    The route now resolves to ag_other; both agents exist. The timer must be
    refused after admission, before any card, session bind or turn, with a
    notice in the thread. bind_session and run_prepared_turn are spies around
    the real functions, not replacements.
    """
    from daimon.adapters.discord import bot as bot_module

    tenant_id, key = await _seed_due_wake(
        db_session_factory, workspace_id="710000011", funded=True, reason="timer"
    )
    agents: dict[str, object] = {
        "ag_target": ma_agent(id="ag_target", name="target-agent", tenant_id=tenant_id),
        "ag_other": ma_agent(id="ag_other", name="other-agent", tenant_id=tenant_id),
    }
    bot = make_bot(_make_runtime(db_session_factory, agents=agents))
    thread = _make_thread(guild=_make_guild(member=_make_member(admin=False)))
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]

    with (
        patch("daimon.core.turn.admission.resolve_config", new_callable=AsyncMock) as config,
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve,
        patch("daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock) as env,
        patch.object(bot_module, "bind_session", side_effect=bot_module.bind_session) as bind,
        patch.object(
            bot_module, "run_prepared_turn", side_effect=bot_module.run_prepared_turn
        ) as run_turn,
    ):
        config.return_value = _resolved_config(agent_name="other-agent")
        resolve.return_value = "ag_other"
        env.return_value = "env_test"
        await poll_wakes_once(
            db_session_factory,
            platform="discord",
            open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
            now=datetime.now(UTC),
        )
        for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task

    bind.assert_not_called()
    run_turn.assert_not_called()
    sent = [
        "\n".join(component_text(call.kwargs["view"].to_components()))
        for call in thread.send.await_args_list
    ]
    assert any("set with target-agent" in text and "other-agent" in text for text in sent), sent
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert row.status == "skipped" and row.skip_reason == "skip_target_changed"


async def test_continuation_turn_admin_cards_read_no_agent_source(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A continuation turn builds its admin cards once, and they read no agent source."""
    from daimon.core import confirmation
    from daimon.core.config import TurnSettings

    workspace_id = "710000099"
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform="discord", workspace_id=workspace_id)
        await tenant_ledger.insert_entry(
            session,
            tenant_id=tenant.id,
            delta_usd=Decimal("100.00"),
            reason="trial",
            idempotency_key=f"trial:{tenant.id}",
        )
        account = await make_account(session, tenant=tenant)

    runtime = _make_runtime(db_session_factory)
    runtime.settings.turn = TurnSettings(channel_backends=True)
    bot = make_bot(runtime)
    thread = _make_thread()
    row = _make_continuation_row(tenant_id=tenant.id, account_id=account.id, reason="task_handoff")
    decision = ContinuationDecision(action="dispatch", seed_user_message="finish the migration")

    services: list[Any] = []
    real_callbacks = confirmation.backend_switch_callbacks

    def spy_callbacks(service: Any, **kwargs: Any) -> Any:
        services.append(service)
        return real_callbacks(service, **kwargs)

    monkeypatch.setattr(confirmation, "backend_switch_callbacks", spy_callbacks)

    with (
        patch(
            "daimon.core.turn.admission.resolve_config", new_callable=AsyncMock
        ) as resolve_config,
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch("daimon.adapters.discord.bot.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.discord.bot.run_prepared_turn", new_callable=AsyncMock) as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_test"
        resolve_env.return_value = "env_test"
        bind.return_value = _make_prepared_turn(account_id=account.id)
        run_turn.return_value = RunOutcome(
            state=TurnState(), ma_session_id="sess_test", mapping_id=None, recovered=False
        )
        await bot._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row, decision, thread=thread, tenant_id=tenant.id, guild_id=workspace_id
        )

    (service,) = services
    read_only = service._read_only  # pyright: ignore[reportPrivateUsage]
    assert read_only, "an allowlist or pin card changes no agent"
    assert service._capture_source is None, "and reads no agent source"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("attended", [False, True])
async def test_handoff_retains_initiation_at_dispatch(db_session_factory, attended):
    await _run_continuation(
        db_session_factory, workspace_id="710000177", reason="task_handoff", attended=attended
    )


async def test_job_wake_refuses_revoked_private_thread_before_preparation(
    db_session_factory, monkeypatch
):
    """The review probe must stop before admit, card intent, bind or turn."""
    from daimon.adapters.discord import bot as bot_module
    from daimon.core.turn.errors import AdmissionDenied

    from .watch_fixtures import WatchDiscordRest

    original = make_bot
    rests = []

    def bot_with_denied_membership(runtime):
        bot = original(runtime)
        rest = WatchDiscordRest(bot)
        rest.private = True
        rest.membership_error = discord.NotFound(
            MagicMock(status=404, reason="gone"), {"code": 10007}
        )
        rests.append(rest)
        return bot

    monkeypatch.setattr(
        __import__(__name__, fromlist=["make_bot"]), "make_bot", bot_with_denied_membership
    )
    admit_spy = AsyncMock(wraps=bot_module.admit)
    card_spy = AsyncMock()
    monkeypatch.setattr(bot_module, "admit", admit_spy)
    monkeypatch.setattr(bot_module, "post_initial_turn_card", card_spy)
    with pytest.raises(AdmissionDenied):
        await _run_continuation(
            db_session_factory,
            workspace_id="710000099",
            reason="job_finished",
            attended=False,
            guild=_make_guild(member=_make_member(admin=False)),
        )
    rests[0].http.get_thread_member.assert_awaited_once()
    admit_spy.assert_not_awaited()
    card_spy.assert_not_awaited()


async def _run_wake(
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    reason: ContinuationReason,
    approved_call: bool,
    mcp: McpSettings | None = None,
) -> tuple[AsyncMock, list[object], uuid.UUID, uuid.UUID]:
    """Poll one due wake with the turn faked; the fake, the send-prefix hooks it saw, the ids."""
    from daimon.core.turn.mutation_gate import initial_send_prefix

    tenant_id, key = await _seed_due_wake(
        db_session_factory,
        workspace_id=workspace_id,
        funded=True,
        reason=reason,
        approved_call=approved_call,
    )
    bot, thread = _wake_bot(db_session_factory, tenant_id)
    if mcp is not None:
        bot.runtime.settings.mcp = mcp
    bot.get_channel = MagicMock(return_value=thread)  # pyright: ignore[reportAttributeAccessIssue]
    hooks: list[object] = []

    async def run(*_: object, **__: object) -> RunOutcome:
        hooks.append(initial_send_prefix.get())
        return RunOutcome(
            state=TurnState(), ma_session_id="sess_test", mapping_id=None, recovered=False
        )

    p_config, p_agent, p_env, p_bind, p_run = _admission_patches()
    with (
        p_config as resolve_config,
        p_agent as resolve_agent,
        p_env as resolve_env,
        p_bind as bind,
        p_run as run_turn,
    ):
        resolve_config.return_value = _resolved_config()
        resolve_agent.return_value = "ag_target"
        resolve_env.return_value = "env_test"
        bind.return_value = _make_prepared_turn(account_id=uuid.uuid4())
        run_turn.side_effect = run
        await poll_wakes_once(
            db_session_factory,
            platform="discord",
            open_thread=bot._open_wake_thread,  # pyright: ignore[reportPrivateUsage]
            now=datetime.now(UTC),
        )
        for task in list(bot._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task
    return run_turn, hooks, tenant_id, key


_MCP = McpSettings(public_url="https://mcp.example.com/mcp", jwt_secret="s" * 32)  # pyright: ignore[reportArgumentType]


async def test_a_confirmed_call_wake_runs_its_turn_with_the_approved_calls_hook(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The wake that has an approved call sends its results ahead of the first message."""
    run_turn, hooks, _, key = await _run_wake(
        db_session_factory,
        workspace_id="710000020",
        reason="confirmed_call",
        approved_call=True,
        mcp=_MCP,
    )

    run_turn.assert_awaited_once()
    assert len(hooks) == 1 and callable(hooks[0]), "the turn carries the once-only prefix hook"
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status == "delivered", f"the wake ran: {row}"


async def test_a_confirmed_call_wake_with_nothing_approved_runs_no_turn(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """An earlier wake already ran the calls, so this one must not spend a turn."""
    run_turn, hooks, _, key = await _run_wake(
        db_session_factory,
        workspace_id="710000021",
        reason="confirmed_call",
        approved_call=False,
        mcp=_MCP,
    )

    run_turn.assert_not_awaited()
    assert hooks == [], "no turn means no hook"
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status == "skipped", f"the wake is settled: {row}"
    assert row.skip_reason == "skip_superseded", f"nothing left to run: {row.skip_reason}"


async def test_other_wakes_carry_no_confirmed_call_hook(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Only a confirmed-call wake runs approved calls."""
    run_turn, hooks, _, _ = await _run_wake(
        db_session_factory,
        workspace_id="710000022",
        reason="task_handoff",
        approved_call=True,
        mcp=_MCP,
    )

    run_turn.assert_awaited_once()
    assert hooks == [None], "a handoff turn sends nothing ahead of its message"


async def test_a_confirmed_call_wake_without_the_mcp_server_has_no_hook(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """With no MCP url or secret the gate never posted a card, so there is nothing to run."""
    _, hooks, _, _ = await _run_wake(
        db_session_factory,
        workspace_id="710000023",
        reason="confirmed_call",
        approved_call=True,
    )

    assert hooks == [None], "no server, no hook"


async def test_the_confirmed_call_hook_runs_the_threads_calls_once(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The hook runs this thread's and agent's approved calls, and a resend runs nothing."""
    from daimon.core import host_calls

    runners: list[host_calls.ConfirmedCallRunner] = []

    async def run_calls(runner: host_calls.ConfirmedCallRunner) -> str:
        runners.append(runner)
        return "ran"

    monkeypatch.setattr(host_calls, "run_confirmed_calls", run_calls)
    _, hooks, tenant_id, _ = await _run_wake(
        db_session_factory,
        workspace_id="710000024",
        reason="confirmed_call",
        approved_call=True,
        mcp=_MCP,
    )
    hook = cast("Callable[[], Awaitable[str]]", hooks[0])
    assert callable(hook), "the turn carries the hook"

    first = await hook()
    again = await hook()

    assert (first, again) == ("ran", "ran"), "a resend reuses the first result"
    assert len(runners) == 1, "the calls run once however often the send is retried"
    runner = runners[0]
    assert (runner.tenant_id, runner.platform, runner.thread_id) == (
        tenant_id,
        "discord",
        str(_THREAD_ID),
    ), "scoped to this wake's tenant and thread"
    assert runner.executing_agent_id == derive_agent_uuid(
        tenant_id=tenant_id, ma_agent_id="ag_target"
    ), "scoped to the agent the wake runs"


async def test_a_continuation_that_fails_before_its_turn_starts_leaves_the_thread_free(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    refuses = database_refuses("INSERT INTO turn_origins", after=MARK_TURN)
    with refuses as refused, pytest.raises(OperationalError):
        await _run_continuation(
            db_session_factory, workspace_id="710000180", reason="task_handoff", recorded=True
        )
    assert refused, "the origin is written after the marker"
    async with db_session_factory() as session:
        marked = await list_orphaned_turns(session, platform="discord")
    assert [row.active_turn_message_id for row in marked] == []


async def test_a_continuation_that_never_wrote_its_marker_leaves_another_turns(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    refuses = database_refuses(MARK_TURN, after="INSERT INTO turn_card_intents")
    with refuses as refused, pytest.raises(OperationalError):
        await _run_continuation(
            db_session_factory,
            workspace_id="710000181",
            reason="task_handoff",
            recorded=True,
            marked_by="the-forms-card",
        )
    assert refused == [MARK_TURN]
    async with db_session_factory() as session:
        marked = await list_orphaned_turns(session, platform="discord")
    assert [row.active_turn_message_id for row in marked] == ["the-forms-card"]
