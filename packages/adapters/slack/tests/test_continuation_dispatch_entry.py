"""Tests for `SlackApp`'s continuation-dispatch entry points.

`dispatch_continuations_in_thread` is the entry a caller OUTSIDE a turn uses
(a private-form submission, say); it takes the same per-thread `_processing`
guard a mention takes, then delegates to `_dispatch_continuations`, which the
turn tail calls directly because it already owns the guard.

`_run_continuation_turn` is exercised with `bind_session` /
`run_prepared_turn` patched at the names `app.py` imports (the precedent in
`test_continuity_copy.py`) so the assertion is about the turn controls the
follow-up runs with, not the session-preparation pipeline. Slack itself is
faked at the transport (`fake_slack_web_client`), never method-mocked.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from aioresponses import CallbackResult
from daimon.adapters.slack import app as slack_app
from daimon.adapters.slack.admin import SlackRequester
from daimon.adapters.slack.app import SlackApp
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.continuity.continuation import ContinuationRequest, record_continuation
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scope import DeploymentDefault
from daimon.core.stores import tenant_ledger
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.accounts import get_account, set_role
from daimon.core.stores.domain import ContinuationReason, Role, TaskContinuationRow
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.task_continuations import get_continuation, list_pending_continuations
from daimon.core.stores.thread_sessions import (
    list_orphaned_turns,
    mark_turn_active,
    transfer_active_turn,
)
from daimon.core.stores.turn_card_intents import list_recoverable_turn_card_intents
from daimon.core.turn.admission import AdmissionDenied
from daimon.core.turn.bookkeeping import TurnMarker
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.errors import SHELL_UNATTENDED
from daimon.core.turn.prepare import ContinuityOutcome, PreparedTurn
from daimon.core.turn.run import RunOutcome
from daimon.core.turn.state import TurnState
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.db_faults import MARK_TURN, connection_refused, database_refuses
from daimon.testing.factories import make_dm_conversation, make_tenant, make_thread_session
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import binds
from mux.errors import ProviderError
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy import text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conftest import shown_text
from .harness import register_conversations_info

_get_or_create_platform_principal = partial(
    get_or_create_platform_principal, platform="slack", external_id="U_REQUESTER"
)


_AGENT_ID = "agent_continuation_entry"
_ENV_ID = "env_continuation_entry"
_CHANNEL = "C_CONT_ENTRY"
_THREAD_ID = "9300000001.000001"


def _requester(
    *, is_admin: bool = False, team_id: str | None = "T_CONT_ENTRY", is_stranger: bool = False
) -> SlackRequester:
    """What `users.info` says about the requester; the host workspace is T_CONT_ENTRY."""
    return SlackRequester(
        is_admin=is_admin and team_id == "T_CONT_ENTRY" and not is_stranger,
        display_name=None,
        team_id=team_id,
        is_stranger=is_stranger,
        host_team_id="T_CONT_ENTRY",
    )


def _register_host_member_users_info(mock: Any) -> None:
    """Re-register users.info after a ``mock.clear()``: the requester is a host member."""
    mock.get(
        re.compile(r"https://slack\.com/api/users\.info.*"),
        payload={
            "ok": True,
            "user": {
                "id": "U_REQUESTER",
                "deleted": False,
                "is_bot": False,
                "team_id": "T_CONT_ENTRY",
            },
        },
        repeat=True,
    )


def _thread_key(team_id: str) -> tuple[str, str, str]:
    return (team_id, _CHANNEL, _THREAD_ID)


def _make_app(sessionmaker: async_sessionmaker[AsyncSession], *, tenant_id_str: str) -> SlackApp:
    settings = MagicMock()
    settings.crypto.keys = ()
    settings.slack.max_concurrent_turns_per_tenant = 3
    settings.slack.bot_display_name = "daimon"
    settings.mcp.public_url = None
    settings.mcp.app_root_url = None
    settings.defaults_root = MagicMock()
    settings.billing.markup = Decimal("1.0")

    anthropic_client = build_fake_anthropic(
        resolved_agent_env_router(
            ma_agent(id=_AGENT_ID, name="uat-agent", tenant_id=tenant_id_str),
            ma_environment(id=_ENV_ID, name="test-env", tenant_id=tenant_id_str),
        ).dispatch
    )
    deployment_default = DeploymentDefault(agent_name="uat-agent", environment_name="test-env")
    resolver_cache = new_resolver_cache()
    turn_deps = build_turn_deps(
        settings,
        anthropic_client,
        sessionmaker,
        deployment_default=deployment_default,
        resolver_cache=resolver_cache,
        billing_config=None,
    )
    runtime = SlackRuntime(
        settings=settings,
        anthropic=anthropic_client,
        sessionmaker=sessionmaker,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=resolver_cache,
        turn_deps=turn_deps,
        deployment_default=deployment_default,
    )
    return SlackApp(runtime=runtime)


async def _seed_pending_row(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    *,
    workspace_id: str,
    requested_work: str | None,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    """Seed one pending continuation; return (tenant_id, account_id, key)."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    requester = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    await db_session.commit()

    idempotency_key = uuid.uuid4()
    await record_continuation(
        db_session_factory,
        ContinuationRequest(
            tenant_id=tenant.id,
            platform="slack",
            parent_channel_id=_CHANNEL,
            thread_id=_THREAD_ID,
            requester_account_id=requester.account_id,
            requester_external_user_id="U_REQUESTER",
            target_ma_agent_id=_AGENT_ID,
            target_name="uat-agent",
            requested_work=requested_work,
            reason="task_handoff",
            idempotency_key=idempotency_key,
        ),
    )
    return tenant.id, requester.account_id, idempotency_key


async def test_dispatch_continuations_in_thread_skips_a_thread_already_processing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A thread with a turn in flight is left alone, guard and row untouched.

    The running turn reaches `_dispatch_continuations` at its own tail, so the
    row is not dropped -- and the guard this call did not take must not be
    released by it either.
    """
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY_BUSY",
        requested_work="pick up the report",
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))
    app._processing.add(_thread_key("T_CONT_ENTRY"))  # pyright: ignore[reportPrivateUsage]

    await app.dispatch_continuations_in_thread(
        web_client=fake_slack_web_client.client,
        tenant_id=tenant_id,
        channel=_CHANNEL,
        thread_id=_THREAD_ID,
        account_id=account_id,
        team_id="T_CONT_ENTRY",
    )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
        pending = await list_pending_continuations(
            session, tenant_id=tenant_id, platform="slack", thread_id=_THREAD_ID
        )
    assert row is not None, "the seeded continuation should still exist"
    assert row.status == "pending", (
        "a thread already processing must not have its continuation claimed"
    )
    assert len(pending) == 1, (
        f"the row must stay pending for the running turn's tail, got {pending}"
    )
    assert _thread_key("T_CONT_ENTRY") in app._processing, (  # pyright: ignore[reportPrivateUsage]
        "the guard belongs to the turn that took it; a skipped call must not release it"
    )


async def test_dispatch_continuations_in_thread_releases_the_guard_after_dispatch(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The guard is taken for the dispatch and released once it is done.

    A save-only continuation (`requested_work=None`) settles `skip_save_only`
    without running a turn, which is enough to prove the dispatch really ran
    inside the guard rather than being skipped by it.
    """
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY_FREE",
        requested_work=None,
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))

    await app.dispatch_continuations_in_thread(
        web_client=fake_slack_web_client.client,
        tenant_id=tenant_id,
        channel=_CHANNEL,
        thread_id=_THREAD_ID,
        account_id=account_id,
        team_id="T_CONT_ENTRY",
    )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None, "the seeded continuation should still exist"
    assert row.status == "skipped", "the dispatch must have run and settled the row"
    assert row.skip_reason == "skip_save_only", f"unexpected skip reason {row.skip_reason}"
    assert _thread_key("T_CONT_ENTRY") not in app._processing, (  # pyright: ignore[reportPrivateUsage]
        "the guard must be released once the dispatch finishes"
    )


async def test_dispatch_continuations_in_thread_releases_the_guard_when_dispatch_raises(
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A dispatch that blows up must not strand the thread's guard forever."""
    app = _make_app(db_session_factory, tenant_id_str=str(uuid.uuid4()))

    with (
        patch(
            "daimon.adapters.slack.app.dispatch_pending_continuations",
            new_callable=AsyncMock,
            side_effect=RuntimeError("boom"),
        ),
        pytest.raises(RuntimeError),
    ):
        await app.dispatch_continuations_in_thread(
            web_client=fake_slack_web_client.client,
            tenant_id=uuid.uuid4(),
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            account_id=uuid.uuid4(),
            team_id="T_CONT_ENTRY",
        )

    assert _thread_key("T_CONT_ENTRY") not in app._processing, (  # pyright: ignore[reportPrivateUsage]
        "a raising dispatch must still release the guard"
    )


def _make_continuation_row(
    *, tenant_id: uuid.UUID, account_id: uuid.UUID, reason: ContinuationReason
) -> TaskContinuationRow:
    now = datetime.now(UTC)
    return TaskContinuationRow(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        platform="slack",
        thread_id=_THREAD_ID,
        parent_channel_id=_CHANNEL,
        requester_account_id=account_id,
        requester_external_user_id="U_REQUESTER",
        target_ma_agent_id=_AGENT_ID,
        target_name="uat-agent",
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


def _prepared_turn(*, account_id: uuid.UUID) -> PreparedTurn:
    async def _record_noop(*, event: Any) -> None:
        return None

    from daimon.core.turn.admission import Admission

    return PreparedTurn(
        admission=MagicMock(spec=Admission),
        ma_session_id="sess_continuation_entry",
        mapping_id=None,
        watermark=None,
        reused=True,
        session_account_id=account_id,
        _record=_record_noop,
        continuity=ContinuityOutcome(state="continued", transfer_kind="none"),
    )


async def _run_continuation_and_capture_controls(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    *,
    workspace_id: str,
    reason: ContinuationReason,
    attended: bool = True,
    admin_status: bool | None = False,
    prior_role: Role | None = None,
    excluded_identity: bool = False,
) -> str:
    """Run one continuation turn and return the `user_message` it ran with.

    `admin_status` is what Slack's `users.info` lookup reports for the
    requester (`None` = the lookup failed); `prior_role` pre-stamps the
    requester's account as an earlier turn would have.
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    requester = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    if prior_role is not None:
        await set_role(db_session, requester.account_id, prior_role)
    await db_session.commit()

    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    app.runtime.settings.agent_identity.enabled = True
    app.runtime.settings.agent_identity.excluded_slack_team_ids = (
        ["T_CONT_ENTRY"] if excluded_identity else []
    )
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=requester.account_id, reason=reason
    )

    row = row.model_copy(update={"attended": attended})

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=None if admin_status is None else _requester(is_admin=admin_status),
        ),
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock) as run_turn,
        patch(
            "daimon.adapters.slack.app.resolve_agent_identity",
            wraps=slack_app.resolve_agent_identity,
        ) as resolve_identity,
    ):
        resolve_agent.return_value = _AGENT_ID
        resolve_env.return_value = _ENV_ID
        bind.side_effect = binds(_prepared_turn(account_id=requester.account_id))
        run_turn.return_value = RunOutcome(
            state=TurnState(),
            ma_session_id="sess_continuation_entry",
            mapping_id=None,
            recovered=False,
        )

        async def check_origin(*args, **kwargs):
            from daimon.core.stores.turn_origins import get_active_origin
            from daimon.core.turn_origin import current_origin_id

            origin_id = current_origin_id.get()
            assert origin_id is not None
            async with db_session_factory() as session:
                origin = await get_active_origin(
                    session,
                    origin_id=origin_id,
                    tenant_id=tenant.id,
                    account_id=row.requester_account_id,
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
            assert (
                origin.direct_mention_message_id,
                origin.lease_holder,
                origin.door_release_revision,
            ) == (None, None, None), (
                "a continuation has no gateway evidence or lease holder for a read"
            )
            return run_turn.return_value

        run_turn.side_effect = check_origin
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "finish the migration",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            team_id="T_CONT_ENTRY",
        )

    assert resolve_identity.await_args.kwargs["enabled"] == (not excluded_identity)

    assert run_turn.await_args is not None, "the follow-up turn should have run"
    assert run_turn.await_args.kwargs["attended"] is (row.attended and row.reason != "timer")
    # The answer is kept with the question the work was queued under, never the seed.
    assert run_turn.await_args.kwargs["continues"] == row
    assert run_turn.await_args.kwargs.get("request_text") is None
    user_message = run_turn.await_args.kwargs["user_message"]
    assert isinstance(user_message, str), "user_message should be the rendered controls + seed"
    return user_message


async def test_excluded_workspace_continuation_disables_identity(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ENTRY_EXCLUDED",
        reason="task_handoff",
        excluded_identity=True,
    )


@pytest.mark.parametrize("reason", ["task_handoff", "private_input_applied"])
async def test_continuation_names_the_workspace_bot_account_as_the_custom_responder(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    reason: ContinuationReason,
) -> None:
    """A continuation can be the process's first turn for a workspace.

    With no mention gate before it, the bot account is resolved through
    auth.test, and the custom agent (`uat-agent`, shown in Slack as
    `@daimon`) is still the one its `<@U…>` mention addresses.
    """
    message = await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id=f"T_CONT_ENTRY_ACCOUNT_{reason}",
        reason=reason,
    )

    responder = json.loads(message.splitlines()[1])["responder"]
    assert responder == {
        "name": "uat-agent",
        "ma_agent_id": _AGENT_ID,
        "handle": "@daimon",
        "platform_user_id": "U_BOT",
        "mention": "<@U_BOT>",
    }, "the continuation's controls must tie the bot account's mention to this responder"
    assert any(
        url.path == "/api/auth.test" for _method, url in fake_slack_web_client.mock.requests
    ), "a cold cache must ask Slack for this workspace's bot user"


async def test_continuation_runs_without_the_account_when_auth_test_fails(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The account is context, not a precondition.

    A raising continuation is settled as failed and never retried, so a
    failed lookup must not cost the requester their handoff.
    """
    fake_slack_web_client.mock.clear()
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage",
        payload={"ok": True, "ts": "9300000020.000001", "channel": _CHANNEL},
        repeat=True,
    )
    fake_slack_web_client.mock.post(
        "https://slack.com/api/auth.test", payload={"ok": False, "error": "ratelimited"}
    )

    message = await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ENTRY_ACCOUNT_FAILED",
        reason="task_handoff",
    )

    responder = json.loads(message.splitlines()[1])["responder"]
    assert "platform_user_id" not in responder and "mention" not in responder, (
        "a failed auth.test must render no account rather than fail the continuation"
    )
    assert responder["handle"] == "@daimon", "the rest of the responder is unchanged"


async def test_continuation_turn_omits_handoff_notice_for_private_input(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """`private_input_applied` re-runs the SAME agent, so there is no handoff.

    A `task_handoff` row still gets the notice -- the suppression is keyed on
    the row's `reason`, not on the dispatch path.
    """
    private_controls = await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ENTRY_PRIVATE",
        reason="private_input_applied",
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
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ENTRY_HANDOFF",
        reason="task_handoff",
    )
    assert '"handoff"' in handoff_controls, (
        f"a task handoff must still carry the one-time notice, got {handoff_controls}"
    )


async def _requester_role(db_session_factory: async_sessionmaker[AsyncSession]) -> list[Role]:
    from sqlalchemy import text

    async with db_session_factory() as session:
        ids = (
            await session.execute(
                text("SELECT account_id FROM platform_principals WHERE external_id = 'U_REQUESTER'")
            )
        ).scalars()
        roles: list[Role] = []
        for account_id in ids:
            account = await get_account(session, account_id)
            assert account is not None
            roles.append(account.role)
    return roles


async def test_continuation_turn_runs_as_admin_when_requester_is_a_workspace_admin(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The continuation used to hardcode USER, so an admin's setup run lost its
    admin tools on the turn that applied their private-form answer."""
    controls = await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ROLE_ADMIN",
        reason="private_input_applied",
        admin_status=True,
    )
    assert '"current_role": "admin"' in controls, (
        f"an admin requester's continuation must carry the admin role, got {controls}"
    )
    assert await _requester_role(db_session_factory) == [Role.ADMIN], (
        "the live-role gate the resumed turn's MCP calls read must say admin"
    )


async def test_continuation_turn_never_runs_as_admin_for_a_non_admin_requester(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A non-admin's form never produces an admin continuation -- even when
    the requester's account was admin on an earlier turn."""
    controls = await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_ROLE_USER",
        reason="private_input_applied",
        admin_status=False,
        prior_role=Role.ADMIN,
    )
    assert '"current_role": "user"' in controls, f"continuation must run as user, got {controls}"
    assert await _requester_role(db_session_factory) == [Role.USER], (
        "a stale admin stamp must not survive into the continuation"
    )


@pytest.mark.parametrize("reason", ["timer", "task_handoff"])
async def test_continuation_whose_requester_lookup_failed_is_denied_and_runs_nothing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    reason: ContinuationReason,
) -> None:
    """A failed users.info proves nothing about the requester, so the follow-up is denied.

    It raises `AdmissionDenied`, which core dispatch settles as
    `admission_denied:<reason>` without a retry. No account is admitted, no role
    written, no session bound.
    """
    tenant = await make_tenant(db_session, platform="slack", workspace_id=f"T_CONT_DENIED_{reason}")
    principal = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    await set_role(db_session, principal.account_id, Role.USER)
    await db_session.commit()
    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=principal.account_id, reason=reason
    )

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch("daimon.adapters.slack.app.admit", new_callable=AsyncMock) as admit,
        patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock) as run_turn,
        pytest.raises(AdmissionDenied) as denied,
    ):
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "finish the migration",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            team_id="T_CONT_ENTRY",
        )

    assert denied.value.reason == "invoker_not_allowed"
    admit.assert_not_awaited()
    bind.assert_not_awaited()
    run_turn.assert_not_awaited()
    assert await _requester_role(db_session_factory) == [Role.USER], "no role may be written"


@pytest.mark.parametrize(
    ("requester", "org", "home"),
    [
        pytest.param(
            _requester(is_admin=True, team_id="T_OTHER"),
            RequesterOrg.OTHER,
            "T_OTHER",
            id="external-workspace-admin",
        ),
        pytest.param(
            _requester(is_admin=True, is_stranger=True), RequesterOrg.UNKNOWN, None, id="stranger"
        ),
        pytest.param(
            _requester(is_admin=True, team_id=None), RequesterOrg.UNKNOWN, None, id="no-team-id"
        ),
        pytest.param(_requester(), RequesterOrg.HOST, None, id="host-member"),
    ],
)
async def test_continuation_runs_with_the_requesters_organisation_from_users_info(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    requester: SlackRequester,
    org: RequesterOrg,
    home: str | None,
) -> None:
    """An external requester's queued follow-up is admitted as another organisation
    (held, never an admin) instead of being denied; a host member keeps running as one."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_CONT_ENTRY")
    principal = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    await db_session.commit()
    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    register_conversations_info(fake_slack_web_client.mock, is_ext_shared=True)
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=principal.account_id, reason="timer"
    )

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=requester,
        ),
        patch(
            "daimon.adapters.slack.app.admit",
            new_callable=AsyncMock,
            side_effect=AdmissionDenied(reason="allowance_exhausted"),
        ) as admit,
        pytest.raises(AdmissionDenied),
    ):
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "finish the migration",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            team_id="T_CONT_ENTRY",
        )

    kwargs = admit.await_args.kwargs  # pyright: ignore[reportOptionalMemberAccess]
    assert kwargs["requester_org"] is org
    assert kwargs["requester_home_id"] == home
    assert kwargs["role"] is (
        Role.ADMIN if org is RequesterOrg.HOST and requester.is_admin else Role.USER
    )
    assert kwargs["channel_shared"] is True


@pytest.mark.parametrize(
    ("protect", "posts"),
    [(False, 1), (True, 0)],
    ids=["thread", "protected-during-the-bind"],
)
async def test_a_follow_up_the_ai_service_refuses_is_told_once_and_settled(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    protect: bool,
    posts: int,
) -> None:
    """A follow-up binds before it has a card, so its notice is a post in the thread. The bind
    can be slow, so a channel protected meanwhile hears nothing."""
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY",
        requested_work="pick up the report",
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))

    async def _busy(*_args: Any, **_kwargs: Any) -> None:
        if protect:
            async with db_session_factory.begin() as session:
                await set_access_policy(
                    session,
                    tenant_id=tenant_id,
                    policy=TenantAccessPolicy(protected_channel_ids=(_CHANNEL,)),
                )
        raise ProviderError("overloaded", retryable=True)

    with (
        patch("daimon.adapters.slack.app.resolve_requester", AsyncMock(return_value=_requester())),
        patch("daimon.core.turn.admission.resolve_agent", AsyncMock(return_value=_AGENT_ID)),
        patch("daimon.core.turn.admission.resolve_environment", AsyncMock(return_value=_ENV_ID)),
        patch("daimon.core.spend_gate.is_over_balance", AsyncMock(return_value=False)),
        patch("daimon.adapters.slack.app.bind_session", _busy),
    ):
        await app.dispatch_continuations_in_thread(
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            account_id=account_id,
            team_id="T_CONT_ENTRY",
        )

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert (row.status, row.skip_reason) == ("skipped", "dispatch_failed")
    notices = [
        request.kwargs["json"]
        for (_, url), requests in fake_slack_web_client.mock.requests.items()
        if url.path == "/api/chat.postMessage"
        for request in requests
    ]
    assert len(notices) == posts
    for notice in notices:
        assert notice["channel"] == _CHANNEL
        assert notice.get("thread_ts") == _THREAD_ID
        assert shown_text(notice).startswith(
            "Daimon's AI service is busy.\n\nTry again in a minute."
        )


async def test_a_failed_requester_lookup_settles_the_queued_follow_up_as_admission_denied(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """End to end through core dispatch: the row is settled, not retried."""
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY",
        requested_work="pick up the report",
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=None,
        ),
        patch("daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock) as run_turn,
    ):
        await app.dispatch_continuations_in_thread(
            web_client=fake_slack_web_client.client,
            tenant_id=tenant_id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            account_id=account_id,
            team_id="T_CONT_ENTRY",
        )

    run_turn.assert_not_awaited()
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None
    assert row.skip_reason == "admission_denied:invoker_not_allowed", (
        f"the follow-up must settle as denied, got {row.status} / {row.skip_reason}"
    )


async def _run_continuation_with_card_intent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    *,
    workspace_id: str,
    run_action: Any,
    recorded: bool = False,
    marked_by: str | None = None,
) -> tuple[SlackApp, uuid.UUID | None, BaseException | None]:
    """`recorded` binds the turn to a stored session record, which it marks; another turn's
    message `marked_by` already does."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    requester = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    record = (
        await make_thread_session(db_session, tenant=tenant, platform="slack", thread_id=_THREAD_ID)
        if recorded
        else None
    )
    if record is not None and marked_by is not None:
        await mark_turn_active(
            db_session, id=record.id, active_turn_message_id=marked_by, now=datetime.now(UTC)
        )
    await db_session.commit()
    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=requester.account_id, reason="task_handoff"
    )

    error: BaseException | None = None
    with (
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock) as run_turn,
    ):
        resolve_agent.return_value = _AGENT_ID
        resolve_env.return_value = _ENV_ID
        prepared = _prepared_turn(account_id=requester.account_id)
        bind.side_effect = binds(replace(prepared, mapping_id=record and record.id))
        run_turn.side_effect = run_action
        try:
            await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
                row,
                "finish the migration",
                web_client=fake_slack_web_client.client,
                tenant_id=tenant.id,
                channel=_CHANNEL,
                thread_id=_THREAD_ID,
                team_id="T_CONT_ENTRY",
            )
        except BaseException as caught:
            error = caught
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert len(intents) <= 1
    return app, intents[0].id if intents else None, error


async def test_continuation_commits_intent_before_post_and_records_response_id(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    message_ts = "9300000010.000001"

    async def verify_committed_intent(_url: Any, **kwargs: Any) -> CallbackResult:
        async with db_session_factory() as session:
            intents = await list_recoverable_turn_card_intents(session, platform="slack")
        assert len(intents) == 1 and intents[0].status == "prepared"
        payload = kwargs["json"]
        cancel_keys = [
            block["accessory"]["value"] for block in payload["blocks"] if "accessory" in block
        ]
        assert cancel_keys == [intents[0].id.hex]
        return CallbackResult(payload={"ok": True, "ts": message_ts, "channel": _CHANNEL})

    fake_slack_web_client.mock.clear()
    _register_host_member_users_info(fake_slack_web_client.mock)
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage", callback=verify_committed_intent
    )
    fake_slack_web_client.mock.post(
        "https://slack.com/api/auth.test", payload={"ok": True, "user_id": "U_BOT"}
    )

    async def complete_turn(*_args: Any, **_kwargs: Any) -> RunOutcome:
        return RunOutcome(
            state=TurnState(),
            ma_session_id="sess_continuation_entry",
            mapping_id=None,
            recovered=False,
        )

    _, intent_id, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_COMMIT",
        run_action=complete_turn,
    )
    assert error is None
    assert intent_id is not None
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert len(intents) == 1 and intents[0].id == intent_id
    assert intents[0].status == "posted" and intents[0].message_id == message_ts


async def test_continuation_retains_prepared_intent_when_slack_accepts_then_loses_response(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    accepted: list[dict[str, Any]] = []

    async def accept_then_drop(_url: Any, **kwargs: Any) -> Any:
        accepted.append(kwargs["json"])
        raise TimeoutError("accepted post response was lost")

    fake_slack_web_client.mock.clear()
    _register_host_member_users_info(fake_slack_web_client.mock)
    fake_slack_web_client.mock.post(
        "https://slack.com/api/auth.test", payload={"ok": True, "user_id": "U_BOT"}
    )
    fake_slack_web_client.mock.post(
        "https://slack.com/api/chat.postMessage", callback=accept_then_drop
    )

    async def unused_turn(*_args: Any, **_kwargs: Any) -> RunOutcome:
        pytest.fail("turn work must not run without a persisted Slack message ID")

    _, intent_id, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_AMBIGUOUS",
        run_action=unused_turn,
    )
    assert isinstance(error, TimeoutError)
    assert intent_id is not None
    assert len(accepted) == 1
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert len(intents) == 1 and intents[0].id == intent_id
    assert intents[0].status == "prepared" and intents[0].message_id is None


async def test_continuation_preterminal_failure_keeps_posted_intent_recoverable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    async def fail_before_terminal(*_args: Any, **_kwargs: Any) -> RunOutcome:
        raise RuntimeError("turn failed before terminal render")

    _, intent_id, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_LIVE_FAILURE",
        run_action=fail_before_terminal,
    )
    assert isinstance(error, RuntimeError)
    assert intent_id is not None
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert len(intents) == 1 and intents[0].id == intent_id
    assert intents[0].status == "posted" and intents[0].message_id is not None


@pytest.mark.parametrize(
    ("denied", "words"),
    [
        (
            AdmissionDenied(reason="backend_unsupported", detail=SHELL_UNATTENDED),
            "This agent's model can't start a reply by itself.  Ask for it here,",
        ),
        (AdmissionDenied(reason="writers_none"), "Something went wrong on our side."),
    ],
    ids=["timer_on_openai", "any_other_refusal"],
)
async def test_queued_work_refused_after_its_card_ends_that_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    denied: AdmissionDenied,
    words: str,
) -> None:
    """A turn refused once its card is up replaces "Working on it…" with the error, in the
    same message, and still raises so the work is settled."""

    async def refuse(*_args: Any, **_kwargs: Any) -> RunOutcome:
        raise denied

    _, intent_id, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_REFUSED",
        run_action=refuse,
    )
    assert error is denied
    sent = [
        (url.path, request.kwargs["json"])
        for (_, url), requests in fake_slack_web_client.mock.requests.items()
        if url.path in ("/api/chat.postMessage", "/api/chat.update")
        for request in requests
    ]
    assert [path for path, _ in sent] == ["/api/chat.postMessage", "/api/chat.update"], sent
    assert shown_text(sent[-1][1]).startswith(words)
    assert intent_id is None, "a card that shows its ending is not swept at the next start"


async def test_continuation_terminal_render_then_raise_retires_intent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    async def terminal_then_raise(*_args: Any, **kwargs: Any) -> RunOutcome:
        lifecycle = kwargs["lifecycle"]
        await lifecycle.on_terminal_failure(TurnState(), RuntimeError("terminal failure"))
        raise RuntimeError("raised after terminal render")

    _, _, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_TERMINAL",
        run_action=terminal_then_raise,
    )
    assert isinstance(error, RuntimeError)
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert intents == []


async def test_continuation_recovery_lifecycle_terminal_render_retires_intent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    async def recover_then_finish(*_args: Any, **kwargs: Any) -> RunOutcome:
        assert kwargs["lifecycle"].status_ts == "1000000000.000001"
        recovery_lifecycle = kwargs["recovery_lifecycle"](asyncio.Event())
        await recovery_lifecycle.on_terminal_failure(
            TurnState(), RuntimeError("recovered turn failed")
        )
        return RunOutcome(
            state=TurnState(),
            ma_session_id="sess_continuation_entry",
            mapping_id=None,
            recovered=True,
        )

    _, _, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_CARD_RECOVERY_TERMINAL",
        run_action=recover_then_finish,
    )
    assert error is None
    async with db_session_factory() as session:
        intents = await list_recoverable_turn_card_intents(session, platform="slack")
    assert intents == []


async def test_dispatch_skipped_while_processing_runs_when_the_turn_releases_the_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A form submitted after the running turn's own tail dispatch is not stranded.

    The mention turn owns `_processing`; the submission's dispatch arrives
    once that turn has already passed its tail dispatch, so it is skipped.
    When `_orchestrate` releases the thread, the skipped dispatch must run
    (formal/thread_queue `FormDuringTail`), not wait for the next message.
    """
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY_TAIL",
        requested_work=None,
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))
    web_client = fake_slack_web_client.client

    async def _turn_whose_tail_already_ran(*_args: Any, **_kwargs: Any) -> None:
        # The form submission lands here: past the tail, before the release.
        await app.dispatch_continuations_in_thread(
            web_client=web_client,
            tenant_id=tenant_id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            account_id=account_id,
            team_id="T_CONT_ENTRY_TAIL",
        )

    with (
        patch.object(app, "_run_thread_turn", side_effect=_turn_whose_tail_already_ran),
    ):
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            {"ts": _THREAD_ID, "user": "U_REQUESTER", "text": "hi"},
            team_id="T_CONT_ENTRY_TAIL",
            channel=_CHANNEL,
            event_ts=_THREAD_ID,
            web_client=web_client,
            tenant_id=tenant_id,
        )
    for task in list(app._bg_tasks):  # pyright: ignore[reportPrivateUsage]
        await task

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None, "the seeded continuation should still exist"
    assert row.status == "skipped" and row.skip_reason == "skip_save_only", (
        f"the skipped dispatch must run once the thread is released, got {row.status}"
    )
    assert _thread_key("T_CONT_ENTRY_TAIL") not in app._processing, (  # pyright: ignore[reportPrivateUsage]
        "the re-run dispatch must release the guard it took"
    )


async def test_no_redispatch_while_draining(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Shutdown drain starts no new work: the row stays pending for the next turn."""
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY_DRAIN",
        requested_work=None,
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))
    app._processing.add(_thread_key("T_CONT_ENTRY"))  # pyright: ignore[reportPrivateUsage]
    await app.dispatch_continuations_in_thread(
        web_client=fake_slack_web_client.client,
        tenant_id=tenant_id,
        channel=_CHANNEL,
        thread_id=_THREAD_ID,
        account_id=account_id,
        team_id="T_CONT_ENTRY",
    )
    app.draining = True
    app._release_thread(_thread_key("T_CONT_ENTRY"))  # pyright: ignore[reportPrivateUsage]
    assert not app._bg_tasks, "a draining adapter must not spawn the dispatch"  # pyright: ignore[reportPrivateUsage]
    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status == "pending"


async def test_mention_queued_during_a_continuation_dispatch_gets_its_own_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A mention that lands while a form's continuation turn holds the thread is drained.

    The dispatch holds `_processing`, so the mention queues behind it with ⌛
    exactly as it would behind a mention turn. When the dispatch ends, the
    queued mention must get its own turn instead of waiting for the next
    mention in the thread (formal/thread_queue `NoStrandedMention`).
    """
    tenant_id, account_id, key = await _seed_pending_row(
        db_session,
        db_session_factory,
        workspace_id="T_CONT_ENTRY_MENTION",
        requested_work="pick up the report",
    )
    app = _make_app(db_session_factory, tenant_id_str=str(tenant_id))
    web_client = fake_slack_web_client.client
    mention = {
        "ts": "9300000001.000099",
        "thread_ts": _THREAD_ID,
        "user": "U_OTHER",
        "text": "and the chart too?",
    }

    async def _continuation_turn_while_a_mention_arrives(*_args: Any, **_kwargs: Any) -> None:
        await app._orchestrate(  # pyright: ignore[reportPrivateUsage]
            mention,
            team_id="T_CONT_ENTRY_MENTION",
            channel=_CHANNEL,
            event_ts=mention["ts"],
            web_client=web_client,
            tenant_id=tenant_id,
        )
        assert app._pending.get(_thread_key("T_CONT_ENTRY_MENTION")) == [mention], (  # pyright: ignore[reportPrivateUsage]
            "a mention during the dispatch must queue behind it, not run beside it"
        )

    thread_turn = AsyncMock()
    with (
        patch.object(
            app,
            "_run_continuation_turn",
            side_effect=_continuation_turn_while_a_mention_arrives,
        ),
        patch.object(app, "_run_thread_turn", thread_turn),
    ):
        await app.dispatch_continuations_in_thread(
            web_client=web_client,
            tenant_id=tenant_id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            account_id=account_id,
            team_id="T_CONT_ENTRY_MENTION",
        )
        for task in list(app._bg_tasks):  # pyright: ignore[reportPrivateUsage]
            await task

    async with db_session_factory() as session:
        row = await get_continuation(session, idempotency_key=key)
    assert row is not None and row.status != "pending", "the continuation itself must run"
    hourglass = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "POST" and url.path == "/api/reactions.add"
        for req in reqs
    ]
    assert hourglass, "the queued mention should carry the ⌛ reaction"
    assert thread_turn.await_count == 1, (
        f"the queued mention must get its own turn once the dispatch ends, "
        f"got {thread_turn.await_count} turns"
    )
    call = thread_turn.await_args
    assert call is not None
    assert call.args[0] is mention
    assert call.kwargs["content_override"] == "and the chart too?"
    assert call.kwargs["team_id"] == "T_CONT_ENTRY_MENTION"
    assert _thread_key("T_CONT_ENTRY_MENTION") not in app._pending  # pyright: ignore[reportPrivateUsage]
    assert _thread_key("T_CONT_ENTRY_MENTION") not in app._processing  # pyright: ignore[reportPrivateUsage]


async def test_a_timer_set_with_another_agent_is_refused_before_bind(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The thread now resolves to `_AGENT_ID`; the timer was set with a different agent.

    `_run_continuation_turn` must refuse after admission and before binding or
    running anything. bind_session and run_prepared_turn are spies around the
    real functions, not replacements.
    """
    from daimon.adapters.slack import app as app_module
    from daimon.core.continuity.continuation import ResponderChanged

    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_TIMER_REROUTED")
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    requester = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    await db_session.commit()
    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=requester.account_id, reason="timer"
    ).model_copy(update={"target_ma_agent_id": "agent_set_the_timer", "target_name": "old-agent"})

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_requester(),
        ),
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch.object(app_module, "bind_session", side_effect=app_module.bind_session) as bind,
        patch.object(
            app_module, "run_prepared_turn", side_effect=app_module.run_prepared_turn
        ) as run_turn,
        pytest.raises(ResponderChanged) as refused,
    ):
        resolve_agent.return_value = _AGENT_ID
        resolve_env.return_value = _ENV_ID
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "check the build",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            team_id="T_CONT_ENTRY",
        )

    bind.assert_not_called()
    run_turn.assert_not_called()
    assert "set with old-agent" in refused.value.message
    assert "uat-agent answers here now" in refused.value.message


class _StopAtAdmit(Exception):
    pass


@pytest.mark.parametrize(
    ("thread_id", "is_dm"),
    [(_THREAD_ID, False), ("dm:3f1c0a52-0000-4000-8000-000000000000", True)],
    ids=["channel-thread", "dm-scope"],
)
async def test_continuation_admits_a_dm_scope_as_a_dm(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    thread_id: str,
    is_dm: bool,
) -> None:
    """A continuation owed to a private DM conversation must be admitted as a DM:
    outside every pin and under the DM memory rule."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id=f"T_DM_{is_dm}")
    requester = await _get_or_create_platform_principal(db_session, tenant_id=tenant.id)
    if is_dm:
        await make_dm_conversation(
            db_session, tenant=tenant, account_id=requester.account_id, scope_id=thread_id
        )
    await db_session.commit()
    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=requester.account_id, reason="task_handoff"
    ).model_copy(update={"thread_id": thread_id})

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_requester(),
        ),
        patch(
            "daimon.adapters.slack.app.admit", new_callable=AsyncMock, side_effect=_StopAtAdmit
        ) as admit,
        pytest.raises(_StopAtAdmit),
    ):
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "finish the migration",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=thread_id,
            team_id="T_CONT_ENTRY",
        )

    assert admit.await_args is not None
    assert admit.await_args.kwargs["is_dm"] is is_dm


async def test_continuation_turn_admin_cards_read_no_agent_source(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A continuation turn builds its admin cards once, and they read no agent source."""
    from daimon.core import confirmation
    from daimon.core.config import TurnSettings

    workspace_id = "T_CONT_ADMISSION"
    tenant = await make_tenant(db_session, platform="slack", workspace_id=workspace_id)
    await tenant_ledger.insert_entry(
        db_session,
        tenant_id=tenant.id,
        delta_usd=Decimal("100.00"),
        reason="trial",
        idempotency_key=f"trial:{tenant.id}",
    )
    requester = await _get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, external_id="U_CONT_ADMISSION"
    )
    await db_session.commit()

    app = _make_app(db_session_factory, tenant_id_str=str(tenant.id))
    app.runtime.settings.turn = TurnSettings(channel_backends=True)
    row = _make_continuation_row(
        tenant_id=tenant.id, account_id=requester.account_id, reason="task_handoff"
    )

    services: list[Any] = []
    real_callbacks = confirmation.backend_switch_callbacks

    def spy_callbacks(service: Any, **kwargs: Any) -> Any:
        services.append(service)
        return real_callbacks(service, **kwargs)

    monkeypatch.setattr(confirmation, "backend_switch_callbacks", spy_callbacks)

    with (
        patch(
            "daimon.adapters.slack.app.resolve_requester",
            new_callable=AsyncMock,
            return_value=_requester(),
        ),
        patch("daimon.core.turn.admission.resolve_agent", new_callable=AsyncMock) as resolve_agent,
        patch(
            "daimon.core.turn.admission.resolve_environment", new_callable=AsyncMock
        ) as resolve_env,
        patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind,
        patch("daimon.adapters.slack.app.run_prepared_turn", new_callable=AsyncMock) as run_turn,
    ):
        resolve_agent.return_value = _AGENT_ID
        resolve_env.return_value = _ENV_ID
        bind.side_effect = binds(_prepared_turn(account_id=requester.account_id))
        run_turn.return_value = RunOutcome(
            state=TurnState(),
            ma_session_id="sess_continuation_entry",
            mapping_id=None,
            recovered=False,
        )
        await app._run_continuation_turn(  # pyright: ignore[reportPrivateUsage]
            row,
            "finish the migration",
            web_client=fake_slack_web_client.client,
            tenant_id=tenant.id,
            channel=_CHANNEL,
            thread_id=_THREAD_ID,
            team_id=workspace_id,
        )

    (service,) = services
    read_only = service._read_only  # pyright: ignore[reportPrivateUsage]
    assert read_only, "an allowlist or pin card changes no agent"
    assert service._capture_source is None, "and reads no agent source"  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("attended", [False, True])
async def test_handoff_retains_initiation_at_dispatch(
    db_session, db_session_factory, fake_slack_web_client, attended
):
    await _run_continuation_and_capture_controls(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_ATTENDANCE",
        reason="task_handoff",
        attended=attended,
    )


async def test_job_completion_fails_closed_before_preparation(
    db_session, db_session_factory, fake_slack_web_client
):
    from daimon.core.turn.errors import AdmissionDenied

    with patch("daimon.adapters.slack.app.bind_session", new_callable=AsyncMock) as bind:
        with pytest.raises(AdmissionDenied):
            await _run_continuation_and_capture_controls(
                db_session,
                db_session_factory,
                fake_slack_web_client,
                workspace_id="T_JOB_DENIED",
                reason="job_finished",
                attended=False,
            )
        bind.assert_not_awaited()


async def _marked(factory: async_sessionmaker[AsyncSession]) -> list[tuple[str, str | None]]:
    async with factory() as session:
        rows = await list_orphaned_turns(session, platform="slack")
    return [(row.ma_session_id, row.active_turn_message_id) for row in rows]


async def test_a_continuation_that_fails_before_its_turn_starts_leaves_the_thread_free(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    async def unused_turn(*_args: Any, **_kwargs: Any) -> RunOutcome:
        pytest.fail("the turn has no origin to run under")

    with database_refuses("INSERT INTO turn_origins", after=MARK_TURN) as refused:
        _, _, error = await _run_continuation_with_card_intent(
            db_session,
            db_session_factory,
            fake_slack_web_client,
            workspace_id="T_CONT_ORIGIN_REFUSED",
            run_action=unused_turn,
            recorded=True,
        )
    assert isinstance(error, OperationalError)
    assert refused, "the origin is written after the marker"
    assert await _marked(db_session_factory) == []


async def test_a_continuation_that_moved_to_a_new_session_leaves_the_thread_free(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    running: list[str] = []

    async def recover_then_finish(_deps: Any, prepared: PreparedTurn, **kwargs: Any) -> RunOutcome:
        async with db_session_factory.begin() as session:
            fresh = await make_thread_session(
                session, platform="slack", thread_id="moved", ma_session_id="sess_fresh"
            )
            assert prepared.mapping_id is not None
            marker: TurnMarker = kwargs["marker"]
            assert marker.message_id == kwargs["lifecycle"].status_ts
            marker.records.add(fresh.id)
            await transfer_active_turn(
                session,
                from_id=prepared.mapping_id,
                to_id=fresh.id,
                expected_message_id=marker.message_id,
            )
        running.extend(session_id for session_id, _ in await _marked(db_session_factory))
        return RunOutcome(
            state=TurnState(), ma_session_id="sess_fresh", mapping_id=fresh.id, recovered=True
        )

    _, _, error = await _run_continuation_with_card_intent(
        db_session,
        db_session_factory,
        fake_slack_web_client,
        workspace_id="T_CONT_MOVED",
        run_action=recover_then_finish,
        recorded=True,
    )
    assert error is None
    assert running == ["sess_fresh"]
    assert await _marked(db_session_factory) == []


async def test_a_continuation_that_never_wrote_its_marker_leaves_another_turns(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    async def unused_turn(*_args: Any, **_kwargs: Any) -> RunOutcome:
        pytest.fail("the turn never marked its record")

    with database_refuses(MARK_TURN, after="INSERT INTO turn_card_intents") as refused:
        _, _, error = await _run_continuation_with_card_intent(
            db_session,
            db_session_factory,
            fake_slack_web_client,
            workspace_id="T_CONT_MARK_REFUSED",
            run_action=unused_turn,
            recorded=True,
            marked_by="the-other-card",
        )
    assert isinstance(error, OperationalError)
    assert refused == [MARK_TURN]
    assert [message for _, message in await _marked(db_session_factory)] == ["the-other-card"]


async def test_a_continuation_whose_card_cannot_be_retired_still_leaves_the_thread_free(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The connection for the card's row is refused once the turn has shown its ending."""

    refused: list[list[str]] = []

    async def end_then_fail(*_args: Any, **kwargs: Any) -> RunOutcome:
        await kwargs["lifecycle"].on_terminal_failure(TurnState(), RuntimeError("ended"))
        refused.append(faults.enter_context(connection_refused(after="DELETE FROM turn_origins")))
        raise RuntimeError("raised after terminal render")

    with contextlib.ExitStack() as faults:
        _, intent_id, error = await _run_continuation_with_card_intent(
            db_session,
            db_session_factory,
            fake_slack_web_client,
            workspace_id="T_CONT_RETIRE_REFUSED",
            run_action=end_then_fail,
            recorded=True,
        )
    assert isinstance(error, ConnectionRefusedError)
    assert refused == [["connection"]] and intent_id is not None, "the card was not retired"
    assert await _marked(db_session_factory) == []
