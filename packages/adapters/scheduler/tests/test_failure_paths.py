"""Scheduler failure boundaries preserve completed replies and record failures."""

import json
import unittest.mock
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx
import pytest
from anthropic import APIConnectionError, AsyncAnthropic
from daimon.adapters.scheduler.main import _build_fire  # pyright: ignore[reportPrivateUsage]
from daimon.core.direct_messages import DmRoutineReply
from daimon.core.ma_resolver import new_resolver_cache
from daimon.core.scheduler import run_one_tick
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import create_routine, get_routine, update_routine
from daimon.core.turn.notices import MODEL_BLOCKED_ERROR, model_blocked_copy
from daimon.testing.factories import make_ledger_entry, make_tenant
from daimon.testing.turn_fakes import data_retention_refusal
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_main import _make_test_settings  # pyright: ignore[reportPrivateUsage]


@pytest.mark.usefixtures("fire_error_write_budget")
@pytest.mark.parametrize(
    "case",
    [
        "channel_files_error",
        "dm_files_error",
        "heal_then_fail",
        "heal_edit_then_fail",
        "pause_timeout",
        "heal_refused",
        "dm_fail",
        "dm_blocked_model",
        "dm_busy",
    ],
)
async def test_routine_failure_paths_preserve_the_finished_reply_or_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    from daimon.core.config import DirectMessagePolicy
    from daimon.core.direct_messages import DirectMessageAccessRevoked
    from daimon.core.errors import TurnError
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.routine_delivery import DeliveryOutcome, poll_deliveries_once
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.stores.routines import pause_routine, reword_blocked_by
    from sqlalchemy import text
    from structlog.testing import capture_logs

    now = datetime.now(UTC)
    private = case.startswith("dm_")
    tenant = await make_tenant(db_session, platform="discord", workspace_id="424242")
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="123",
        agent_id="old_agent",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="summary",
        next_fire_at=now - timedelta(seconds=1),
        destination_kind="dm" if private else "channel",
        destination_id="123" if private else "456",
        source_provenance_known=True,
    )
    if private:
        await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()
    settings = _make_test_settings(monkeypatch).model_copy(
        update={"direct_message_policies": {tenant.id: DirectMessagePolicy(mode="members")}}
    )

    async def member(*args: Any) -> Membership:
        return Membership(is_member=True)

    async def turn(**kwargs: Any) -> str:
        if case == "pause_timeout":
            kwargs["on_session"]("ses_paused")
            async with db_session_factory.begin() as session:
                paused = await pause_routine(session, row.id, tenant_id=row.tenant_id)
                assert paused is not None and not paused.enabled
            raise TimeoutError("controlled dispatch timeout")
        if case == "heal_edit_then_fail":
            async with db_session_factory.begin() as session:
                await update_routine(
                    session,
                    row.id,
                    tenant_id=row.tenant_id,
                    trigger_message="new configuration",
                    edited_by="123",
                )
        if case in ("heal_then_fail", "heal_edit_then_fail"):
            raise TurnError(kind="upstream", message="provider failed")
        kwargs["on_session"]("ses_completed")
        return "Finished reply"

    async def dm_turn(*args: Any, **kwargs: Any) -> DmRoutineReply:
        if case == "dm_busy":
            raise DirectMessageAccessRevoked("owner_busy", message="Owner is busy")
        if case == "dm_fail":
            raise TurnError(kind="upstream", message="private provider error")
        if case == "dm_blocked_model":
            raise TurnError(kind="upstream", cause=data_retention_refusal())
        return DmRoutineReply(
            text="Finished reply", session_id="ses_completed", producing_agent_id="old_agent"
        )

    async with AsyncAnthropic(api_key="offline") as client:
        fire = await _build_fire(
            client=client,
            sm=db_session_factory,
            settings=settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            membership_resolver=CachedMembershipResolver(member),
        )
        with (
            capture_logs() as logs,
            unittest.mock.patch("daimon.core.fire.failure.report_ops_event") as report,
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_agent",
                return_value="healed_agent" if case.startswith("heal_") else "old_agent",
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_environment", return_value="env"
            ),
            unittest.mock.patch("daimon.adapters.scheduler.main.run_turn", side_effect=turn),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.run_dm_routine", side_effect=dm_turn
            ),
            unittest.mock.patch(
                "daimon.core.routine_files.poll_output_files",
                side_effect=APIConnectionError(
                    request=httpx.Request("GET", "https://api.anthropic.com/v1/files")
                ),
            ) as listing,
        ):
            if case == "heal_refused":
                monkeypatch.setattr(
                    "daimon.adapters.scheduler.main.update_routine_agent_id",
                    unittest.mock.AsyncMock(return_value=False),
                )
            await run_one_tick(
                now=now,
                sm=db_session_factory,
                fire=fire,
                max_age=timedelta(minutes=15),
                max_concurrent_fires=1,
                dispatch_timeout_s=10,
                wait_for_completion=True,
            )
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=row.tenant_id)
    assert saved is not None
    if case.endswith("files_error"):
        listing.assert_awaited_once()
        assert saved.last_error is None
        assert saved.last_result_tail == "Finished reply"
        assert saved.delivery_status == "pending"
        posted: list[str | None] = []

        async def post(claimed: RoutineRow) -> DeliveryOutcome:
            posted.append(claimed.delivery_payload)
            return DeliveryOutcome(status="delivered")

        await poll_deliveries_once(
            db_session_factory, platform="discord", post=post, now=datetime.now(UTC)
        )
        assert posted == ["Finished reply\n\nI couldn't check whether this run made files."]
    elif case == "heal_refused":
        assert saved.agent_id == "old_agent"
        assert saved.last_error == "routine_changed"
        assert saved.last_finished_at is not None
        assert saved.last_finished_claim_at == saved.last_fired_at
    elif case in ("heal_edit_then_fail", "pause_timeout"):
        assert saved.last_finished_at is not None
        assert saved.last_finished_claim_at == saved.last_fired_at == now
        assert saved.last_error is None
        assert saved.delivery_status is None
        assert saved.delivery_payload is None
        assert reword_blocked_by(saved) is None
        if case == "heal_edit_then_fail":
            assert saved.trigger_message == "new configuration"
            assert saved.agent_id == "healed_agent"
            assert saved.enabled
        else:
            assert saved.trigger_message == "summary"
            assert not saved.enabled
            assert saved.next_fire_at is None
        async with db_session_factory() as session:
            grants = await session.scalar(
                text(
                    "SELECT count(*) FROM lead_intake_executions "
                    "WHERE tenant_id=:tenant AND routine_id=:routine"
                ),
                {"tenant": row.tenant_id, "routine": row.id},
            )
        assert grants == 0
        failures = [
            entry
            for entry in logs
            if entry["event"] == "routine.fire_failed" and entry.get("routine_id") == str(row.id)
        ]
        expected = "ceiling" if case == "pause_timeout" else "upstream"
        assert [entry["reason"] for entry in failures] == [expected]
        issues = [
            call.args[1]
            for call in report.call_args_list
            if call.args[1].code == "routine.fire_failed" and call.args[1].routine_id == row.id
        ]
        assert [issue.reason for issue in issues] == [
            "ceiling" if case == "pause_timeout" else "TurnError"
        ]
    elif case == "heal_then_fail":
        assert saved.agent_id == "healed_agent"
        assert saved.last_error == "TurnError: upstream: provider failed"
        assert saved.delivery_status == "pending"
        assert saved.delivery_note == "failure_notice"
    else:
        assert saved.last_error == {
            "dm_busy": "owner_busy",
            "dm_blocked_model": MODEL_BLOCKED_ERROR,
        }.get(case, "execution_failed"), "a fixed code, never the raw error"
        blocked = model_blocked_copy(saved.last_error)
        assert (blocked is not None) == (case == "dm_blocked_model"), "and its owner is told why"
        assert saved.delivery_status is None
        assert saved.delivery_payload is None


@pytest.mark.parametrize(
    ("owner_roles", "standing"), [(("9002",), "outsider"), (("9001",), "host")]
)
async def test_a_dm_routine_fire_passes_the_owners_current_standing(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    owner_roles: tuple[str, ...],
    standing: str,
) -> None:
    """An owner who lost the internal role starts no private turn from a routine."""
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.config import DirectMessagePolicy
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.access_policy import set_access_policy
    from daimon.core.stores.direct_messages import set_dm_enabled

    async def mode_on(*_a: object, **_k: object) -> str:
        return "on"

    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", mode_on)
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session, platform="discord", workspace_id="424243")
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="123",
        agent_id="old_agent",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="summary",
        next_fire_at=now - timedelta(seconds=1),
        destination_kind="dm",
        destination_id="123",
        source_provenance_known=True,
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await db_session.commit()
    settings = _make_test_settings(monkeypatch).model_copy(
        update={"direct_message_policies": {tenant.id: DirectMessagePolicy(mode="members")}}
    )

    async def member(*args: Any, **kwargs: Any) -> Membership:
        return Membership(is_member=True, role_ids=owner_roles)

    seen: list[str] = []

    async def dm_turn(*args: Any, **kwargs: Any) -> DmRoutineReply:
        seen.append(kwargs["requester_org"].value)
        return DmRoutineReply(text="ok", session_id="ses", producing_agent_id="old_agent")

    async with AsyncAnthropic(api_key="offline") as client:
        fire = await _build_fire(
            client=client,
            sm=db_session_factory,
            settings=settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            membership_resolver=CachedMembershipResolver(member),
        )
        with (
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_agent", return_value="old_agent"
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_environment", return_value="env"
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.run_dm_routine", side_effect=dm_turn
            ),
            unittest.mock.patch("daimon.core.routine_files.poll_output_files", return_value=[]),
        ):
            await run_one_tick(
                now=now,
                sm=db_session_factory,
                fire=fire,
                max_age=timedelta(minutes=15),
                max_concurrent_fires=1,
                dispatch_timeout_s=10,
                wait_for_completion=True,
            )
    assert seen == [standing]


@pytest.mark.parametrize(
    "case", ["live", "bearer_only", "no_servers", "no_execution", "other_routine"]
)
async def test_a_dm_routine_fire_binds_its_live_execution_and_opens_the_owners_dm(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    """With a signed server, inside this routine's own execution, the fire passes the relay
    (routine, owner, execution, revision) and an opener that only opens the DM. A deployment
    with only a bearer server, or with no server at all, opens nothing."""
    import uuid

    from daimon.core.config import (
        DirectMessagePolicy,
        DiscordSettings,
        McpIdentitySettings,
        SignedIdentityServer,
    )
    from daimon.core.discord_membership import open_discord_dm
    from daimon.core.lead_intake_execution import current_intake_execution
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.stores.lead_intake import routine_execution
    from pydantic import SecretStr

    tenant = await make_tenant(db_session, platform="discord", workspace_id="424244")
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    row = await create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="123",
        agent_id="old_agent",
        agent_name="daimon",
        cron_expr="* * * * *",
        timezone_="UTC",
        trigger_message="summary",
        next_fire_at=datetime.now(UTC),
        destination_kind="dm",
        destination_id="123",
        source_provenance_known=True,
    )
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()
    url = "https://old-records.example/mcp"
    server = (
        SignedIdentityServer(
            name="old-records", url=url, auth="bearer",
            workspaces=frozenset({"discord:424244"}), agents=("daimon",),
        )
        if case == "bearer_only"
        else SignedIdentityServer(
            name="old-records", url=url, issuer="daimon", audience="https://old-records.example"
        )
    )  # fmt: skip
    settings = _make_test_settings(monkeypatch).model_copy(
        update={
            "direct_message_policies": {tenant.id: DirectMessagePolicy(mode="members")},
            "discord": DiscordSettings(bot_token=SecretStr("bot-token")),
            "mcp_identity": McpIdentitySettings(servers=[] if case == "no_servers" else [server]),
        }
    )
    requests: list[httpx.Request] = []

    def discord(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"id": "777"})

    async def offline_open(token: str, user_id: str) -> str:
        return await open_discord_dm(token, user_id, transport=httpx.MockTransport(discord))

    monkeypatch.setattr("daimon.adapters.scheduler.main.open_discord_dm", offline_open)

    async def member(*args: Any, **kwargs: Any) -> Membership:
        return Membership(is_member=True)

    seen: list[dict[str, Any]] = []

    async def dm_turn(*args: Any, **kwargs: Any) -> DmRoutineReply:
        live = current_intake_execution.get()
        opened = await kwargs["open_dm"]() if kwargs["open_dm"] is not None else None
        seen.append({**kwargs, "live": live, "opened": opened})
        return DmRoutineReply(text="ok", session_id="ses", producing_agent_id="old_agent")

    async with AsyncAnthropic(api_key="offline") as client:
        fire = await _build_fire(
            client=client,
            sm=db_session_factory,
            settings=settings,
            deployment_default=DeploymentDefault(),
            resolver_cache=new_resolver_cache(),
            membership_resolver=CachedMembershipResolver(member),
        )
        with (
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_agent", return_value="old_agent"
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.resolve_environment", return_value="env"
            ),
            unittest.mock.patch(
                "daimon.adapters.scheduler.main.run_dm_routine", side_effect=dm_turn
            ),
            unittest.mock.patch("daimon.core.routine_files.poll_output_files", return_value={}),
        ):
            if case == "no_execution":
                await fire(row)
            elif case == "other_routine":
                token = current_intake_execution.set((uuid.uuid4(), uuid.uuid4()))
                try:
                    await fire(row)
                finally:
                    current_intake_execution.reset(token)
            else:
                async with routine_execution(
                    db_session_factory, tenant.id, row.id, lifetime_s=60, started_private=False
                ):
                    await fire(row)
    (call,) = seen
    if case != "live":
        assert call["relay"] is None and call["open_dm"] is None
        assert requests == [], "no DM is opened"
        return
    assert call["live"] is not None and call["live"][0] == row.id
    relay = call["relay"]
    assert (relay.routine_id, relay.owner, relay.execution, relay.revision, relay.channel) == (
        row.id,
        "123",
        call["live"][1],
        row.updated_at.isoformat(),
        None,
    ), "this routine, its owner, the live execution, the revision now; the DM not yet opened"
    assert call["opened"] == "777"
    (opened,) = requests
    assert (opened.method, opened.url.path) == ("POST", "/api/v10/users/@me/channels")
    assert json.loads(opened.content) == {"recipient_id": "123"}
    assert opened.headers["Authorization"] == "Bot bot-token", "the bot opens; nothing is sent"
