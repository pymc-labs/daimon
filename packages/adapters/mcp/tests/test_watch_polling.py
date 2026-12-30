"""Owner authorization, executor gating and management never trust poll results."""

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import discord
import httpx
import pytest
from anthropic import InternalServerError
from daimon.adapters.mcp.tools._for_now import ToolFailedForNow
from daimon.adapters.mcp.tools.watches import manage_watch_impl, rotate_watch_impl
from daimon.adapters.mcp.watch_polling import authorize_source, run_poll
from daimon.adapters.mcp.watch_polling import poll_read_place as real_poll_read_place
from daimon.core.authz import Place
from daimon.core.bot_access import BotAccessUnavailable
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.membership import Membership
from daimon.core.stores import watches
from daimon.core.stores.accounts import get_account
from daimon.core.stores.domain import Role
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_sessions import create_thread_session
from daimon.core.web_identity import place_of, thread_key
from daimon.testing import ma_agent
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    make_web_person,
)
from daimon.testing.watch_fixtures import install_poll_ports
from fastmcp.exceptions import ToolError
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from mux.testing.drivers.anthropic.ma_models import ma_session, ma_session_agent
from sqlalchemy import text

from .harness import auth_identity

pytestmark = pytest.mark.fresh_schema


def _forbidden(code: int) -> discord.Forbidden:
    return discord.Forbidden(
        SimpleNamespace(status=403, reason="denied"), {"code": code, "message": "denied"}
    )


@pytest.fixture
async def runtime_watch(db_session_factory, monkeypatch):
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    now = datetime.now(UTC)
    async with db_session_factory.begin() as db:
        await install_poll_ports(db)
        await watches.set_watch_control(db, scope="global", enabled=True)
        tenant = await make_tenant(db)
        principal = await get_or_create_platform_principal(
            db, tenant_id=tenant.id, platform="discord", external_id="123"
        )
        await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id="4242",
            channel_id="4241",
            account_id=principal.account_id,
            ma_session_id="session-bound",
            ma_agent_id="agent-bound",
        )
        binding = ContinuationRequest(
            tenant_id=tenant.id,
            platform="discord",
            parent_channel_id="4241",
            thread_id="4242",
            requester_account_id=principal.account_id,
            requester_external_user_id="123",
            target_ma_agent_id="agent-bound",
            target_name="analyst",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )
        watch = await watches.register_poll_watch(
            db,
            binding,
            instructions="Report changes.",
            tool="read_thread",
            arguments={"thread_id": "4343"},
            projection=".rows",
            rule="change",
            interval=60,
            expires_at=now + timedelta(days=1),
            now=now,
        )
    resolver = SimpleNamespace(resolve=AsyncMock(return_value=Membership(is_member=True)))
    runtime = SimpleNamespace(
        session_factory=db_session_factory,
        client=object(),
        membership_resolver=resolver,
        settings=SimpleNamespace(
            mcp=SimpleNamespace(public_url="https://os.example/mcp"), direct_message_policies={}
        ),
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.watch_polling.retrieve_agent",
        AsyncMock(
            return_value=ma_agent(
                id="agent-bound",
                name="analyst",
                mcp_servers=[
                    {"type": "url", "name": "daimon-mcp", "url": "https://os.example/mcp"}
                ],
                tools=[
                    {
                        "type": "mcp_toolset",
                        "mcp_server_name": "daimon-mcp",
                        "configs": [],
                        "default_config": {
                            "enabled": True,
                            "permission_policy": {"type": "always_allow"},
                        },
                    }
                ],
            )
        ),
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.watch_polling.poll_read_place",
        AsyncMock(
            side_effect=lambda runtime, auth, resource_id, **kwargs: Place(
                channel_id=resource_id, parent_channel_id="4241"
            )
        ),
    )
    monkeypatch.setattr(
        "daimon.adapters.mcp.tools._session_gate.retrieve_session",
        AsyncMock(
            return_value=ma_session(
                agent=ma_session_agent(
                    id="agent-bound",
                    tools=[
                        {
                            "type": "mcp_toolset",
                            "mcp_server_name": "daimon-mcp",
                            "default_config": {
                                "enabled": True,
                                "permission_policy": {"type": "always_allow"},
                            },
                            "configs": [
                                {
                                    "name": name,
                                    "enabled": True,
                                    "permission_policy": {"type": "always_ask"},
                                }
                                for name in ("create_watch", "resume_watch", "rotate_watch_key")
                            ],
                        }
                    ],
                )
            )
        ),
    )
    auth = auth_identity(
        watch.owner_account_id,
        watch.tenant_id,
        role=Role.USER,
        platform="discord",
        platform_user_id="123",
        external_id=tenant.external_id,
    )
    return runtime, watch, auth


@pytest.fixture
async def attended_owner(runtime_watch):
    from dataclasses import replace

    from daimon.core.turn_origin import turn_origin

    runtime, watch, auth = runtime_watch
    auth = replace(auth, chat_session_id="attended-session")
    async with turn_origin(
        runtime.session_factory,
        tenant_id=watch.tenant_id,
        account_id=watch.owner_account_id,
        platform="discord",
        parent_channel_id=watch.parent_channel_id,
        thread_id=watch.thread_id,
        responder_ma_agent_id=watch.agent_id,
        responder_name=watch.agent_name,
        role=Role.USER,
        chat_session_id=auth.chat_session_id,
        attended=True,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        yield runtime, watch, auth, str(origin.id)


async def lease(runtime, watch):
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET next_check_at=now()-interval '1 second' WHERE id=:id"),
            {"id": watch.id},
        )
        return (await watches.claim_poll_watches(db))[0]["lease"]


async def test_a_poll_whose_feature_cannot_be_read_keeps_the_watch_and_frees_the_lease(
    runtime_watch, monkeypatch
):
    from unittest.mock import AsyncMock as _AsyncMock

    from daimon.core.features import snapshot

    runtime, watch, _ = runtime_watch
    token = await lease(runtime, watch)
    monkeypatch.setattr(snapshot, "place_values", _AsyncMock(side_effect=RuntimeError("down")))
    assert not await run_poll(runtime, watch.id, token), "nothing was read"
    monkeypatch.undo()
    async with runtime.session_factory() as db:
        kept = await watches.get_watch(db, watch.id)
    assert kept is not None and kept.status == "active", "an unread feature is not a stop"
    assert kept.lease_owner is None, "the lease is freed so the next claim retries"


async def test_an_off_watch_gives_up_its_place_in_the_claim_queue(runtime_watch):
    """Four Off watches re-claimed every cycle would starve every other watch's polls."""
    from daimon.core.stores.domain import FeatureTarget
    from daimon.core.stores.feature_values import set_feature_value

    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await set_feature_value(
            db,
            tenant_id=watch.tenant_id,
            target=FeatureTarget("workspace"),
            key="watches",
            value="off",
            set_by=None,
            surface="chat",
        )
    token = await lease(runtime, watch)
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, token)
        source.assert_not_called()
    async with runtime.session_factory() as db:
        kept = await watches.get_watch(db, watch.id)
        assert kept is not None and kept.status == "active", "Off is not a stop"
        assert kept.lease_owner is None, "the lease is freed"
        assert kept.next_check_at > datetime.now(UTC) + timedelta(minutes=5), (
            "an Off watch waits behind the due ones instead of being claimed again at once"
        )
        assert await watches.claim_poll_watches(db) == [], "it is not due again this cycle"


async def test_polls_recheck_live_owner_before_every_read_and_cancel_revoked_wakes(runtime_watch):
    runtime, watch, _ = runtime_watch
    source = AsyncMock(
        return_value=SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "1"}]}
        )
    )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.return_value = SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "2"}]}
        )
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        runtime.membership_resolver.resolve.return_value = Membership(is_member=False)
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    assert source.await_count == 2
    assert all(
        call.kwargs["require_fresh"] for call in runtime.membership_resolver.resolve.await_args_list
    )
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.status == "paused"
        evidence = await watches.list_evidence(db, watch.id)
        assert len(evidence) == 1
        assert (
            await get_continuation(db, idempotency_key=evidence[0].wake_key)
        ).status == "cancelled"


async def test_watch_backs_off_when_membership_resolver_cannot_check(runtime_watch):
    runtime, watch, _ = runtime_watch
    runtime.membership_resolver.resolve.return_value = Membership()
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current is not None and current.status == "active"
        assert current.lease_owner is None
        assert current.consecutive_errors == 1
        assert current.backoff_until == current.next_check_at
        assert await watches.list_evidence(db, watch.id) == []


async def test_revocation_during_source_read_discards_result(runtime_watch):
    runtime, watch, _ = runtime_watch

    async def revoked_read(*args, **kwargs):
        runtime.membership_resolver.resolve.return_value = Membership(is_member=False)
        return SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "untrusted result"}]}
        )

    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", revoked_read):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.baseline == {} and current.status == "paused"
        assert await watches.list_evidence(db, watch.id) == []


async def test_producer_setting_off_never_calls_source(runtime_watch, monkeypatch):
    runtime, watch, _ = runtime_watch
    token = await lease(runtime, watch)
    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "false")
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, token)
        source.assert_not_called()


@pytest.mark.parametrize("action", ["show", "pause", "resume", "delete"])
async def test_management_refuses_nonowner_and_cross_tenant(runtime_watch, action):
    runtime, watch, auth = runtime_watch
    from dataclasses import replace

    for forged in (replace(auth, account_id=uuid.uuid4()), replace(auth, tenant_id=uuid.uuid4())):
        with pytest.raises(ToolError, match="not found"):
            await manage_watch_impl(runtime, forged, watch_id=str(watch.id), action=action)


async def test_owner_can_pause_show_resume_and_delete(attended_owner):
    runtime, watch, auth, origin = attended_owner
    assert (
        await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action="pause")
    ).status == "paused"
    assert (
        await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action="show")
    ).status == "paused"
    assert (
        await manage_watch_impl(
            runtime, auth, watch_id=str(watch.id), action="resume", origin_context_id=origin
        )
    ).status == "active"
    assert (
        await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action="delete")
    ).status == "deleted"


async def test_page_key_is_delivered_privately_once_never_in_mcp_result(attended_owner):
    runtime, watch, auth, origin = attended_owner
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET source='page_event' WHERE id=:id"), {"id": watch.id}
        )
    deliver = AsyncMock()
    with patch("daimon.adapters.mcp.tools.watches.private_key_delivery", deliver):
        response = await rotate_watch_impl(
            runtime, auth, watch_id=str(watch.id), origin_context_id=origin
        )
    deliver.assert_awaited_once()
    key = deliver.await_args.kwargs["key"]
    assert len(key) >= 32 and key not in response.model_dump_json()
    shown = await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action="show")
    assert key not in shown.model_dump_json()
    async with runtime.session_factory() as db:
        values = (
            (
                await db.execute(
                    text("SELECT digest FROM watch_capabilities WHERE watch_id=:id"),
                    {"id": watch.id},
                )
            )
            .scalars()
            .all()
        )
        assert key not in str(values) and len(values) == 1


async def test_failed_private_key_delivery_pauses_watch(attended_owner):
    runtime, watch, auth, origin = attended_owner
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET source='page_event' WHERE id=:id"), {"id": watch.id}
        )
    with (
        patch(
            "daimon.adapters.mcp.tools.watches.private_key_delivery",
            AsyncMock(side_effect=RuntimeError),
        ),
        pytest.raises(ToolError, match="watch paused"),
    ):
        await rotate_watch_impl(runtime, auth, watch_id=str(watch.id), origin_context_id=origin)
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).status == "paused"


async def test_revoked_exact_destination_stops_poll_before_source(runtime_watch):
    runtime, watch, _ = runtime_watch
    with (
        patch(
            "daimon.adapters.mcp.watch_polling.poll_read_place",
            AsyncMock(side_effect=ToolError("missing thread access")),
        ),
        patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source,
    ):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).status == "paused"


@pytest.mark.parametrize("past_threshold", [False, True])
async def test_unavailable_membership_uses_watch_failure_backoff(runtime_watch, past_threshold):
    runtime, watch, _ = runtime_watch
    if past_threshold:
        async with runtime.session_factory.begin() as db:
            await db.execute(
                text(
                    "UPDATE watches SET consecutive_errors = :errors, "
                    "source_state = source_state || jsonb_build_object('failing_since', "
                    "CAST(:since AS text)) WHERE id = :id"
                ),
                {
                    "errors": watches.FAIL_AFTER_ERRORS - 1,
                    "since": (datetime.now(UTC) - timedelta(days=2)).isoformat(),
                    "id": watch.id,
                },
            )
    with (
        patch(
            "daimon.adapters.mcp.watch_polling.poll_read_place",
            AsyncMock(side_effect=ToolFailedForNow("Daimon couldn't check your membership.")),
        ),
        patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source,
    ):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current is not None
        assert current.lease_owner is None
        if past_threshold:
            assert current.status == "paused"
            assert current.source_state["reason"] == "failed"
        else:
            assert current.status == "active"
            assert current.consecutive_errors == 1
            assert current.backoff_until == current.next_check_at
            assert current.backoff_until > datetime.now(UTC)


async def test_a_destination_the_bot_cannot_reach_defers_the_poll_without_pausing(runtime_watch):
    runtime, watch, _ = runtime_watch
    with (
        patch(
            "daimon.adapters.mcp.watch_polling.poll_read_place",
            AsyncMock(side_effect=BotAccessUnavailable),
        ),
        patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source,
    ):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        kept = await watches.get_watch(db, watch.id)
    assert kept.status != "paused", "waiting for the bot is not a revocation"


@pytest.mark.parametrize(
    ("wait", "error", "raises"),
    [
        (True, _forbidden(50001), BotAccessUnavailable),
        (False, _forbidden(50001), discord.Forbidden),
        (True, _forbidden(20001), discord.Forbidden),
        (True, ToolError("channel not found"), ToolError),
    ],
    ids=["waits", "feature_off", "other_403", "not_found"],
)
async def test_only_missing_access_on_the_source_waits(runtime_watch, wait, error, raises):
    runtime, _, auth = runtime_watch

    @asynccontextmanager
    async def client(_token):
        yield object()

    with (
        patch("daimon.adapters.mcp.watch_polling.rest_client", client),
        patch("daimon.adapters.mcp.watch_polling._require_bot_token", lambda _r: "t"),
        patch(
            "daimon.adapters.mcp.watch_polling._resolve_member",
            AsyncMock(return_value=(None, None)),
        ),
        patch("daimon.adapters.mcp.watch_polling._resolve_channel", AsyncMock(side_effect=error)),
        patch("daimon.adapters.mcp.watch_polling.bot_access_wait_on", AsyncMock(return_value=wait)),
        pytest.raises(raises),
    ):
        await real_poll_read_place(runtime, auth, "4242")


async def test_owner_registration_binds_attended_origin_and_refuses_unattended(runtime_watch):
    from dataclasses import replace

    from daimon.adapters.mcp.tools.watches import create_watch_impl
    from daimon.core.turn_origin import turn_origin

    runtime, watch, auth = runtime_watch
    auth = replace(auth, chat_session_id="test-control-session")
    for attended in (True, False):
        async with turn_origin(
            runtime.session_factory,
            tenant_id=watch.tenant_id,
            account_id=watch.owner_account_id,
            platform="discord",
            parent_channel_id=watch.parent_channel_id,
            thread_id=watch.thread_id,
            responder_ma_agent_id=watch.agent_id,
            responder_name=watch.agent_name,
            role=Role.USER,
            chat_session_id=auth.chat_session_id,
            attended=attended,
            sender_foreign=False,
            shared_channel=False,
        ) as origin:
            if attended:
                created = await create_watch_impl(
                    runtime,
                    auth,
                    origin_context_id=str(origin.id),
                    instructions="Report a change.",
                    source="poll",
                    tool="read_thread",
                    arguments={"thread_id": "4343"},
                )
                assert created.thread_id == watch.thread_id and created.agent_id == watch.agent_id
            else:
                with pytest.raises(ToolError, match="attended"):
                    await create_watch_impl(
                        runtime,
                        auth,
                        origin_context_id=str(origin.id),
                        instructions="Report a change.",
                        source="poll",
                    )


@pytest.mark.parametrize("rule_kind", ["ask", "deny"])
async def test_live_agent_tool_rule_stops_polling(runtime_watch, rule_kind):
    from daimon.core.authz import Subject
    from daimon.core.stores.agent_tool_rules import set_rule

    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await set_rule(
            db,
            tenant_id=watch.tenant_id,
            agent_id=watch.agent_id,
            agent_name=watch.agent_name,
            tool_key="daimon-mcp/read_thread",
            server_url="https://os.example/mcp",
            rule=rule_kind,
            set_by="admin",
            actor=Subject(is_admin=True),
        )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()


@pytest.mark.parametrize("restriction", ["runs_in", "invoker_roles"])
async def test_current_agent_policy_denial_prevents_source_read(runtime_watch, restriction: str):
    from daimon.core.access_policy import AgentRule, TenantAccessPolicy
    from daimon.core.stores.access_policy import set_access_policy

    runtime, watch, _ = runtime_watch
    # The owner is an admin without the required role: an admin does not qualify.
    runtime.membership_resolver.resolve.return_value = Membership(
        is_member=True,
        role_ids=("999",),
        is_admin=True,
    )
    rule = (
        AgentRule(runs_in=()) if restriction == "runs_in" else AgentRule(invoker_role_ids=("123",))
    )
    async with runtime.session_factory.begin() as db:
        await set_access_policy(
            db,
            tenant_id=watch.tenant_id,
            policy=TenantAccessPolicy(agent_rules={"analyst": rule}),
        )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()


@pytest.mark.parametrize("platform", ["discord", "web"])
async def test_archived_agent_pauses_watch_before_source_read(
    db_session_factory, monkeypatch, platform: str
):
    from daimon.adapters.mcp.watch_polling import PollAccessRevoked
    from daimon.core.continuity.watch_notices import poll_watch_notices

    monkeypatch.setenv("DAIMON_WATCHES__ENABLED", "true")
    now = datetime.now(UTC)
    async with db_session_factory.begin() as db:
        await install_poll_ports(db)
        await watches.set_watch_control(db, scope="global", enabled=True)
        tenant = await make_tenant(db)
        if platform == "web":
            account = await make_account(db, tenant=tenant)
            person = await make_web_person(db, tenant=tenant, account=account)
            await make_platform_principal(
                db, platform="web", external_id=str(person.id), tenant=tenant, account=account
            )
            channel_id, thread_id = place_of(person.id), thread_key(uuid.uuid4())
            owner_external_id = str(person.id)
            tool, arguments = "artifact_db_query", {"slug": "votes", "collection": "ballots"}
        else:
            principal = await get_or_create_platform_principal(
                db, tenant_id=tenant.id, platform="discord", external_id="123"
            )
            account = await get_account(db, principal.account_id)
            assert account is not None
            channel_id, thread_id = "4241", "4242"
            owner_external_id = "123"
            tool, arguments = "read_thread", {"thread_id": "4343"}
        await create_thread_session(
            db,
            tenant_id=tenant.id,
            platform=platform,
            thread_id=thread_id,
            channel_id=channel_id,
            account_id=account.id,
            ma_session_id="session-bound",
            ma_agent_id="agent-bound",
        )
        binding = ContinuationRequest(
            tenant_id=tenant.id,
            platform=platform,
            parent_channel_id=channel_id,
            thread_id=thread_id,
            requester_account_id=account.id,
            requester_external_user_id=owner_external_id,
            target_ma_agent_id="agent-bound",
            target_name="analyst",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        )
        watch = await watches.register_poll_watch(
            db,
            binding,
            instructions="Report changes.",
            tool=tool,
            arguments=arguments,
            projection=".rows",
            rule="change",
            interval=60,
            expires_at=now + timedelta(days=1),
            now=now,
        )
    state = FakeMAState()
    state.agents["agent-bound"] = ma_agent(
        id="agent-bound",
        name="analyst",
        tenant_id=tenant.id,
        archived_at=now,
    ).model_dump(mode="json")
    provider = make_fake_ma_handler(state)
    requests: list[tuple[str, str]] = []

    def observed_provider(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return provider(request)

    runtime = SimpleNamespace(
        session_factory=db_session_factory,
        client=build_fake_anthropic(observed_provider),
        membership_resolver=SimpleNamespace(
            resolve=AsyncMock(return_value=Membership(is_member=True))
        ),
        settings=SimpleNamespace(mcp=SimpleNamespace(public_url="https://os.example/mcp")),
    )
    with pytest.raises(PollAccessRevoked, match="Agent archived"):
        await authorize_source(runtime, watch)
    assert ("GET", "/v1/agents/agent-bound") in requests
    assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with db_session_factory() as db:
        paused = await watches.get_watch(db, watch.id)
        assert paused.status == "paused"
        assert paused.source_state["reason"] == "agent_archived"
    assert requests.count(("GET", "/v1/agents/agent-bound")) == 2
    messages: list[str] = []

    async def deliver(_watch, _workspace, message, *, attempt):
        messages.append(message)
        return True

    await poll_watch_notices(db_session_factory, deliver=deliver, platform=platform)
    assert len(messages) == 1
    assert "its agent was archived. Make a new watch with another agent." in messages[0]
    assert "owner access was revoked" not in messages[0]

    def unavailable_provider(request: httpx.Request) -> httpx.Response:
        requests.append((request.method, request.url.path))
        return httpx.Response(
            500, json={"type": "error", "error": {"type": "api_error", "message": "down"}}
        )

    runtime.client = build_fake_anthropic(unavailable_provider).with_options(max_retries=0)
    with pytest.raises(InternalServerError):
        await authorize_source(runtime, watch)


@pytest.mark.parametrize("history_allowed", [True, False])
async def test_poll_requires_owners_native_history_permission(
    runtime_watch, monkeypatch, history_allowed
):
    from contextlib import asynccontextmanager
    from unittest.mock import MagicMock

    import discord

    runtime, _, auth = runtime_watch
    # Capture the real implementation, replacing only the fixture's high-level stub.
    from daimon.adapters.mcp import watch_polling as module

    real_place = real_poll_read_place
    channel = MagicMock(spec=discord.TextChannel)
    channel.id, channel.category_id = 4242, None
    channel.permissions_for.return_value = SimpleNamespace(
        view_channel=True, read_message_history=history_allowed
    )
    member = SimpleNamespace(guild_permissions=SimpleNamespace(administrator=False))

    @asynccontextmanager
    async def client(_):
        yield object()

    monkeypatch.setattr(module, "rest_client", client)
    monkeypatch.setattr(module, "_require_bot_token", lambda _: "fake")
    monkeypatch.setattr(module, "_resolve_member", AsyncMock(return_value=(object(), member)))
    monkeypatch.setattr(module, "_resolve_channel", AsyncMock(return_value=channel))
    monkeypatch.setattr(module, "_require_guild_channel", lambda raw, _: raw)
    if history_allowed:
        assert (await real_place(runtime, auth, "4242")).channel_id == "4242"
    else:
        with pytest.raises(module.PollAccessRevoked, match="history"):
            await real_place(runtime, auth, "4242")


async def test_invalid_initial_rule_shape_backs_off_without_poisoning_baseline(runtime_watch):
    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET rule=CAST(:rule AS jsonb) WHERE id=:id"),
            {"id": watch.id, "rule": '{"projection":".rows","kind":"added"}'},
        )
    source = AsyncMock(return_value=SimpleNamespace(model_dump=lambda **_: {"rows": None}))
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory() as db:
        row = await watches.get_watch(db, watch.id)
        assert row.baseline == {} and row.consecutive_errors == 1


async def test_owner_account_tenant_change_stops_poll_before_read(runtime_watch):
    runtime, watch, _ = runtime_watch
    token = await lease(runtime, watch)
    async with runtime.session_factory.begin() as db:
        other = await make_tenant(db)
        await db.execute(
            text("UPDATE accounts SET tenant_id=:tenant WHERE id=:owner"),
            {"tenant": other.id, "owner": watch.owner_account_id},
        )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, token)
        source.assert_not_called()
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).status == "paused"


@pytest.mark.parametrize("action", ["resume", "rotate"])
async def test_unattended_origin_cannot_reactivate_or_rotate_watch(runtime_watch, action):
    from dataclasses import replace

    from daimon.core.turn_origin import turn_origin

    runtime, watch, auth = runtime_watch
    await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action="pause")
    auth = replace(auth, chat_session_id="unattended-session")
    async with turn_origin(
        runtime.session_factory,
        tenant_id=watch.tenant_id,
        account_id=watch.owner_account_id,
        platform="discord",
        parent_channel_id=watch.parent_channel_id,
        thread_id=watch.thread_id,
        responder_ma_agent_id=watch.agent_id,
        responder_name=watch.agent_name,
        role=Role.USER,
        chat_session_id=auth.chat_session_id,
        attended=False,
        sender_foreign=False,
        shared_channel=False,
    ) as origin:
        with pytest.raises(ToolError, match="attended"):
            if action == "resume":
                await manage_watch_impl(
                    runtime,
                    auth,
                    watch_id=str(watch.id),
                    action=action,
                    origin_context_id=str(origin.id),
                )
            else:
                await rotate_watch_impl(
                    runtime, auth, watch_id=str(watch.id), origin_context_id=str(origin.id)
                )
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).status == "paused"


@pytest.mark.parametrize("action", ["resume", "rotate"])
async def test_admin_cannot_override_another_owner_pause_or_key(runtime_watch, action):
    from dataclasses import replace

    runtime, watch, auth = runtime_watch
    auth = replace(auth, account_id=uuid.uuid4(), role=Role.ADMIN)
    with (
        patch("daimon.adapters.mcp.tools.watches.fresh_admin", AsyncMock(return_value=True)),
        pytest.raises(ToolError, match="not found"),
    ):
        if action == "resume":
            await manage_watch_impl(runtime, auth, watch_id=str(watch.id), action=action)
        else:
            await rotate_watch_impl(runtime, auth, watch_id=str(watch.id))


@pytest.mark.parametrize("arguments", [None, {"thread_id": "4242"}])
async def test_default_and_self_source_poll_registration_refused(attended_owner, arguments):
    from daimon.adapters.mcp.tools.watches import create_watch_impl

    runtime, watch, auth, origin = attended_owner
    with pytest.raises(ToolError, match="source"):
        await create_watch_impl(
            runtime,
            auth,
            origin_context_id=origin,
            source="poll",
            instructions="report",
            arguments=arguments,
        )


async def test_legacy_self_source_cannot_read_or_wake_from_own_report(runtime_watch):
    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text(
                "UPDATE watches SET source_state=jsonb_set(source_state,'{arguments,thread_id}','\"4242\"') WHERE id=:id"
            ),
            {"id": watch.id},
        )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        assert await watches.list_evidence(db, watch.id) == []
        assert (await watches.get_watch(db, watch.id)).status == "paused"


@pytest.mark.parametrize("race", ["gate", "lease", "expiry"])
async def test_scheduling_race_does_not_mark_owner_access_revoked(runtime_watch, race):
    runtime, watch, _ = runtime_watch
    token = await lease(runtime, watch)
    async with runtime.session_factory.begin() as db:
        if race == "gate":
            await db.execute(
                text("INSERT INTO watch_controls(scope,enabled) VALUES(:scope,false)"),
                {"scope": f"tenant:{watch.tenant_id}"},
            )
        elif race == "lease":
            await db.execute(
                text("UPDATE watches SET lease_expires_at=now()-interval '1 second' WHERE id=:id"),
                {"id": watch.id},
            )
        else:
            await db.execute(
                text("UPDATE watches SET expires_at=now()-interval '1 second' WHERE id=:id"),
                {"id": watch.id},
            )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, token)
        source.assert_not_called()
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.source_state.get("reason") != "access_revoked"
        assert current.status == "active" and current.lease_owner is None
        assert current.consecutive_errors == 0


@pytest.mark.parametrize("mode", ["missing", "disabled", "ask", "foreign"])
async def test_poll_honors_agents_own_live_os_toolset(runtime_watch, mode):
    runtime, watch, _ = runtime_watch
    tool = {
        "type": "mcp_toolset",
        "mcp_server_name": "daimon-mcp",
        "configs": [
            {
                "name": "read_thread",
                "enabled": mode != "disabled",
                "permission_policy": {"type": "always_ask" if mode == "ask" else "always_allow"},
            }
        ],
        "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
    }
    agent = ma_agent(
        id="agent-bound",
        name="analyst",
        tools=[] if mode == "missing" else [tool],
        mcp_servers=[
            {
                "type": "url",
                "name": "daimon-mcp",
                "url": "https://evil.example/mcp"
                if mode == "foreign"
                else "https://os.example/mcp",
            }
        ],
    )
    with (
        patch("daimon.adapters.mcp.watch_polling.retrieve_agent", AsyncMock(return_value=agent)),
        patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source,
    ):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).status == "paused"


async def test_daily_cap_keeps_normal_poll_interval_and_clears_errors(runtime_watch):
    runtime, watch, _ = runtime_watch
    source = AsyncMock(
        return_value=SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "first"}]}
        )
    )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.return_value = SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "second"}]}
        )
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        async with runtime.session_factory.begin() as db:
            await db.execute(
                text(
                    "UPDATE watches SET max_turns_per_day=1, consecutive_errors=3,"
                    " source_state=source_state || jsonb_build_object('failing_since', CAST(:since AS text))"
                    " WHERE id=:id"
                ),
                {"id": watch.id, "since": datetime.now(UTC).isoformat()},
            )
            await db.execute(text("UPDATE task_continuations SET status='delivered'"))
        source.return_value = SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "third"}]}
        )
        before = datetime.now(UTC)
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        after = datetime.now(UTC)
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.status == "active"
        # The capped poll read its source, so the earlier errors no longer count.
        assert current.consecutive_errors == 0
        assert current.source_state.get("failing_since") is None
        assert current.backoff_until is None
        assert (
            before + timedelta(seconds=60) <= current.next_check_at <= after + timedelta(seconds=60)
        )
        assert current.lease_owner is None and current.lease_expires_at is None
        assert len(await watches.list_evidence(db, watch.id)) == 1


async def test_daily_cap_tells_the_owner_once(runtime_watch):
    from daimon.core.continuity.watch_notices import poll_watch_notices

    runtime, watch, _ = runtime_watch
    source = AsyncMock()

    async def poll(content):
        source.return_value = SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": content}]}
        )
        return await run_poll(runtime, watch.id, await lease(runtime, watch))

    deliver = AsyncMock(return_value=True)
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await poll("first")
        assert await poll("second")
        async with runtime.session_factory.begin() as db:
            await db.execute(
                text("UPDATE watches SET max_turns_per_day=1 WHERE id=:id"), {"id": watch.id}
            )
            await db.execute(text("UPDATE task_continuations SET status='delivered'"))
        assert not await poll("third")
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
        assert not await poll("fourth")
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
    deliver.assert_awaited_once()
    _, _, message = deliver.await_args.args
    assert watch.instructions in message and "daily limit" in message
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.status == "active" and current.consecutive_errors == 0


@pytest.mark.parametrize(
    ("refusal", "kind"),
    [
        ("watch daily cap", "watch"),
        ("owner daily cap", "owner"),
        ("watch event rate", None),
        ("owner event rate", None),
        ("evidence quota", None),
    ],
)
async def test_only_daily_caps_tell_the_owner_and_say_which(runtime_watch, refusal, kind):
    from daimon.core.continuity.watch_notices import poll_watch_notices

    runtime, watch, _ = runtime_watch
    source = AsyncMock(
        return_value=SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "first"}]}
        )
    )

    async def refused(db, *_args, **_kwargs):
        # The real driver error, as the firing SQL raises it.
        await db.execute(
            text(f"DO $$ BEGIN RAISE EXCEPTION '{refusal}' USING ERRCODE='54000'; END $$")
        )

    deliver = AsyncMock(return_value=True)
    with (
        patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source),
        patch("daimon.adapters.mcp.watch_polling.finish_poll", refused),
    ):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
    assert current.status == "active" and current.backoff_until is None
    assert current.source_state.get("daily_cap_kind") == kind
    if kind is None:
        deliver.assert_not_awaited()
        return
    deliver.assert_awaited_once()
    recipient, _, message = deliver.await_args.args
    assert recipient.owner_external_id == watch.owner_external_id
    assert watch.instructions in message
    assert ("across all of them" in message) is (kind == "owner")


def test_daily_cap_messages_match_the_firing_sql():
    from pathlib import Path

    import daimon.core
    from daimon.adapters.mcp.watch_polling import DAILY_CAPS

    versions = Path(daimon.core.__file__).parents[2] / "alembic" / "versions"
    sql = (versions / "0143_watch_polling.py").read_text()
    for message in DAILY_CAPS:
        assert f"RAISE EXCEPTION '{message}' USING ERRCODE='54000'" in sql


@pytest.mark.parametrize(
    "transition",
    [
        "access_revoked",
        "cap_reached",
        "expired",
        "Watch paused: owner can no longer view the reporting channel.",
    ],
)
async def test_lifecycle_change_sends_one_owner_notice(runtime_watch, transition):
    from daimon.core.continuity.watch_notices import poll_watch_notices

    runtime, watch, _ = runtime_watch
    if transition == "cap_reached":
        source = AsyncMock()
        with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
            for content in ("first", "second"):
                source.return_value = SimpleNamespace(
                    model_dump=lambda content=content, **_: {
                        "rows": [{"role": "user", "content": content}]
                    }
                )
                assert await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory.begin() as db:
        if transition == "access_revoked":
            token = await lease(runtime, watch)
            await watches.poll_failed(db, watch.id, token, revoked=True, now=datetime.now(UTC))
            await watches.pause_watch(db, watch.id, reason="access_revoked")
        elif transition == "cap_reached":
            await db.execute(
                text("UPDATE watches SET max_fires=2, fire_count=2 WHERE id=:id"), {"id": watch.id}
            )
        elif transition == "expired":
            await db.execute(
                text("UPDATE watches SET expires_at=now()-interval '1 second' WHERE id=:id"),
                {"id": watch.id},
            )
        else:
            await watches.pause_watch(db, watch.id, reason=transition)
    deliver = AsyncMock(return_value=True)
    if transition == "expired":
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
        deliver.assert_not_awaited()
        async with runtime.session_factory.begin() as db:
            assert (await watches.get_watch(db, watch.id)).status == "active"
            await watches.claim_poll_watches(db)
    async with runtime.session_factory() as db:
        before = await watches.get_watch(db, watch.id)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    deliver.assert_awaited_once()
    recipient, workspace, message = deliver.await_args.args
    assert recipient.id == watch.id and recipient.owner_external_id == watch.owner_external_id
    assert workspace and watch.instructions in message
    if transition == "cap_reached":
        assert "firing limit: fired 2 times" in message
    elif transition == "access_revoked":
        assert "paused: owner access was revoked" in message
    elif transition.startswith("Watch paused:"):
        assert f"paused: {transition.removeprefix('Watch paused: ')}" in message
    else:
        assert "expired" in message
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert (current.status, current.revision, current.fire_count) == (
            before.status,
            before.revision,
            before.fire_count,
        )
        if transition == "cap_reached":
            assert current.status == "active"
            assert current.source_state["notice_state"] == "cap_reached"
            evidence = (await watches.list_evidence(db, watch.id))[0]
            assert (
                await get_continuation(db, idempotency_key=evidence.wake_key)
            ).status == "pending"

    if transition == "access_revoked":
        async with runtime.session_factory.begin() as db:
            # Key rotation can change revision without changing the paused state.
            await db.execute(
                text("UPDATE watches SET revision=revision+1 WHERE id=:id"), {"id": watch.id}
            )
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
        deliver.assert_awaited_once()
        async with runtime.session_factory.begin() as db:
            await watches.resume_watch(db, watch.id, now=datetime.now(UTC))
            await watches.pause_watch(db, watch.id, reason="access_revoked")
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
        await poll_watch_notices(runtime.session_factory, deliver=deliver)
        assert deliver.await_count == 2


@pytest.mark.parametrize("reason", ["owner_paused", "key_delivery_failed"])
async def test_owner_and_key_delivery_pauses_send_no_lifecycle_notice(runtime_watch, reason):
    from daimon.core.continuity.watch_notices import poll_watch_notices

    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await watches.pause_watch(db, watch.id, reason=reason)
    deliver = AsyncMock(return_value=True)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    deliver.assert_not_awaited()


async def _seed_watch(db, tenant_id, external_id, *, thread_id="5252", channel_id="5251"):
    principal = await get_or_create_platform_principal(
        db, tenant_id=tenant_id, platform="discord", external_id=external_id
    )
    await create_thread_session(
        db,
        tenant_id=tenant_id,
        platform="discord",
        thread_id=thread_id,
        channel_id=channel_id,
        account_id=principal.account_id,
        ma_session_id=f"session-{external_id}",
        ma_agent_id="agent-bound",
    )
    now = datetime.now(UTC)
    return await watches.register_poll_watch(
        db,
        ContinuationRequest(
            tenant_id=tenant_id,
            platform="discord",
            parent_channel_id=channel_id,
            thread_id=thread_id,
            requester_account_id=principal.account_id,
            requester_external_user_id=external_id,
            target_ma_agent_id="agent-bound",
            target_name="analyst",
            requested_work=None,
            reason="watch_fired",
            idempotency_key=uuid.uuid4(),
        ),
        instructions=f"secret instructions of {external_id}",
        tool="read_channel",
        arguments={"channel_id": "616161616161616161"},
        projection=".rows",
        rule="change",
        interval=60,
        expires_at=now + timedelta(days=2),
        now=now,
    )


async def test_admin_lists_every_watch_in_own_tenant_only(runtime_watch):
    from dataclasses import replace

    from daimon.adapters.mcp.tools.watches import list_watches_impl
    from daimon.core.stores.platform_names import KnownName, upsert_user_names

    runtime, watch, auth = runtime_watch
    async with runtime.session_factory.begin() as db:
        other = await _seed_watch(db, watch.tenant_id, "456")
        await upsert_user_names(
            db, tenant_id=watch.tenant_id, platform="discord", names={"456": KnownName("Ada")}
        )
        elsewhere = await make_tenant(db)
        foreign = await _seed_watch(db, elsewhere.id, "123")
    source = AsyncMock(
        return_value=SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "1"}]}
        )
    )
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.return_value = SimpleNamespace(
            model_dump=lambda **_: {"rows": [{"role": "user", "content": "2"}]}
        )
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory.begin() as db:
        await watches.pause_watch(db, other.id)

    admin = replace(auth, account_id=uuid.uuid4(), role=Role.ADMIN)
    with patch("daimon.adapters.mcp.tools.watches.fresh_admin", AsyncMock(return_value=True)):
        listed = await list_watches_impl(runtime, admin, scope="all")
    by_id = {entry.watch_id: entry for entry in listed}
    assert set(by_id) == {watch.id, other.id}
    assert foreign.id not in by_id
    assert by_id[other.id].owner == "Ada" and by_id[other.id].owner_id == "456"
    assert by_id[other.id].status == "paused" and by_id[other.id].reason == "owner_paused"
    assert by_id[other.id].source == "poll" and by_id[other.id].source_tool == "read_channel"
    assert by_id[other.id].destination == "discord thread"
    assert by_id[other.id].fires_today == 0 and by_id[other.id].last_fired_at is None
    assert by_id[watch.id].owner == "another member"
    assert by_id[watch.id].fires_today == 1 and by_id[watch.id].last_fired_at is not None
    dumped = str([entry.model_dump() for entry in listed])
    assert "secret instructions" not in dumped and "Report changes." not in dumped
    assert "'content'" not in dumped and "616161616161616161" not in dumped

    mine = await list_watches_impl(runtime, auth)
    assert [entry.watch_id for entry in mine] == [watch.id]
    assert mine[0].owner == "you"


async def test_non_admin_cannot_list_every_watch(runtime_watch):
    from daimon.adapters.mcp.tools.watches import list_watches_impl

    runtime, _, auth = runtime_watch
    with (
        patch("daimon.adapters.mcp.tools.watches.fresh_admin", AsyncMock(return_value=False)),
        pytest.raises(ToolError, match="Ask an admin"),
    ):
        await list_watches_impl(runtime, auth, scope="all")


def _rows(*rows):
    return SimpleNamespace(model_dump=lambda **_: {"rows": list(rows)})


async def test_default_registry_keyed_added_reports_new_human_rows_once(runtime_watch):
    import json

    runtime, watch, _ = runtime_watch
    async with runtime.session_factory.begin() as db:
        await db.execute(
            text("UPDATE watches SET rule=CAST(:rule AS jsonb) WHERE id=:id"),
            {
                "id": watch.id,
                "rule": json.dumps(
                    {
                        "projection": ".",
                        "kind": "added",
                        "key": ".rows[].id",
                        "evidence": [".content"],
                    }
                ),
            },
        )
    old = {"role": "user", "id": "1", "content": "before"}
    new = [{"role": "user", "id": str(n), "content": f"new {n}"} for n in (2, 3, 4)]
    bot = {"role": "assistant", "id": "5", "content": "my own report"}
    source = AsyncMock(return_value=_rows(old))
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.return_value = _rows(old, *new, bot)
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        evidence = await watches.list_evidence(db, watch.id)
    assert len(evidence) == 1
    assert json.loads(evidence[0].payload) == {
        "items": [{".content": f"new {n}"} for n in (2, 3, 4)],
        "omitted": 0,
    }
    # Only key fingerprints are kept, never row content.
    assert "new 2" not in json.dumps(current.baseline)
    assert len(current.baseline["value"]["projection"]["keys"]) == 4


async def test_registry_removal_during_read_pauses_and_tells_owner(runtime_watch, monkeypatch):
    import json

    from daimon.core.continuity.watch_notices import poll_watch_notices

    runtime, watch, _ = runtime_watch

    async def delisted_read(*args, **kwargs):
        monkeypatch.setenv(
            "DAIMON_WATCHES__POLLABLE_TOOLS",
            json.dumps(
                [
                    {
                        "server": "daimon-mcp",
                        "tool": "read_channel",
                        "credential": "none",
                        "returns_chat": True,
                    }
                ]
            ),
        )
        return _rows({"role": "user", "content": "untrusted result"})

    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", delisted_read):
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
        assert current.status == "paused"
        assert current.source_state["reason"] == "tool_unlisted"
        assert current.baseline == {} and current.consecutive_errors == 0
        assert await watches.list_evidence(db, watch.id) == []
    deliver = AsyncMock(return_value=True)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    await poll_watch_notices(runtime.session_factory, deliver=deliver)
    deliver.assert_awaited_once()
    _, _, message = deliver.await_args.args
    assert watch.instructions in message and "can no longer check that tool" in message


async def test_unlisted_tool_never_reads_and_cannot_be_resumed(attended_owner, monkeypatch):
    runtime, watch, auth, origin = attended_owner
    monkeypatch.setenv("DAIMON_WATCHES__POLLABLE_TOOLS", "[]")
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", AsyncMock()) as source:
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.assert_not_called()
    with pytest.raises(ToolError, match="list of tools"):
        await manage_watch_impl(
            runtime, auth, watch_id=str(watch.id), action="resume", origin_context_id=origin
        )
    async with runtime.session_factory() as db:
        assert (await watches.get_watch(db, watch.id)).source_state["reason"] == "tool_unlisted"


async def test_unlisted_tool_and_short_interval_refused_at_create(attended_owner, monkeypatch):
    import json

    from daimon.adapters.mcp.tools.watches import create_watch_impl

    runtime, watch, auth, origin = attended_owner
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps(
            [
                {
                    "server": "daimon-mcp",
                    "tool": "read_channel",
                    "credential": "none",
                    "returns_chat": True,
                    "max_interval_floor_s": 600,
                }
            ]
        ),
    )
    with pytest.raises(ToolError, match="list of tools"):
        await create_watch_impl(
            runtime,
            auth,
            origin_context_id=origin,
            instructions="report",
            source="poll",
            tool="read_thread",
            arguments={"thread_id": "4343"},
        )
    with pytest.raises(ToolError, match="600 seconds"):
        await create_watch_impl(
            runtime,
            auth,
            origin_context_id=origin,
            instructions="report",
            source="poll",
            tool="read_channel",
            arguments={"channel_id": "4343"},
            interval=300,
        )
    async with runtime.session_factory() as db:
        assert [
            row.id
            for row in await watches.list_owned_watches(
                db, tenant_id=auth.tenant_id, account_id=auth.account_id
            )
        ] == [watch.id]


async def test_frozen_sql_enforces_the_kept_bounds_exactly(runtime_watch):
    """0156: baseline <= 65536 and payload <= 16384 bytes, accepted at the limit."""
    import json

    from sqlalchemy.exc import DBAPIError

    runtime, watch, _ = runtime_watch

    async def accept(value_chars: int, payload: str | None):
        token = await lease(runtime, watch)
        try:
            async with runtime.session_factory.begin() as db:
                return await db.scalar(
                    text(
                        "SELECT accept_watch_poll_result(:id,:lease,CAST(:value AS jsonb),:payload)"
                    ),
                    {
                        "id": watch.id,
                        "lease": token,
                        # jsonb renders a string as its characters plus two quotes.
                        "value": json.dumps("x" * (value_chars - 2)),
                        "payload": payload,
                    },
                )
        except DBAPIError:
            async with runtime.session_factory.begin() as db:
                await watches.release_poll_lease(db, watch.id, token)
            raise

    with pytest.raises(DBAPIError, match="poll evidence bounds"):
        await accept(65537, None)
    assert await accept(65536, None) is None
    with pytest.raises(DBAPIError, match="poll evidence bounds"):
        await accept(10, "p" * 16385)
    assert await accept(10, "p" * 16384) is not None


async def test_raised_floor_slows_existing_watches_without_pausing(runtime_watch, monkeypatch):
    import json

    runtime, watch, _ = runtime_watch
    monkeypatch.setenv(
        "DAIMON_WATCHES__POLLABLE_TOOLS",
        json.dumps(
            [
                {
                    "server": "daimon-mcp",
                    "tool": "read_thread",
                    "credential": "none",
                    "returns_chat": True,
                    "max_interval_floor_s": 600,
                }
            ]
        ),
    )
    source = AsyncMock(return_value=_rows({"role": "user", "content": "1"}))
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        before = datetime.now(UTC)
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.side_effect = RuntimeError("source down")
        assert not await run_poll(runtime, watch.id, await lease(runtime, watch))
    async with runtime.session_factory() as db:
        current = await watches.get_watch(db, watch.id)
    # Approved at 60 s, now held to the operator's 600 s floor, and still running.
    assert current.status == "active"
    assert current.source_state["interval"] == 60
    assert current.next_check_at >= before + timedelta(seconds=600)


async def test_quote_heavy_full_firing_still_seeds_newest_events(runtime_watch):
    import json

    from daimon.core.continuity.watch_projection import payload as evidence_payload

    runtime, watch, _ = runtime_watch
    source = AsyncMock(return_value=_rows({"role": "user", "content": "1"}))
    with patch("daimon.adapters.mcp.watch_polling._read_thread_impl", source):
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
        source.return_value = _rows({"role": "user", "content": "2"})
        assert await run_poll(runtime, watch.id, await lease(runtime, watch))
    # Twenty maximal payloads made of quotes escape again inside the seed.
    text_payload = evidence_payload({"content": '"' * 40000}, items=False)
    assert len(text_payload) <= 16384
    events = [{"event_id": f"event-{n}", "text": text_payload} for n in range(20)]
    assert len(json.dumps(events).encode()) > watches.SEED_BYTES
    async with runtime.session_factory.begin() as db:
        [evidence] = await watches.list_evidence(db, watch.id)
        await db.execute(
            text("UPDATE watch_firings SET events=CAST(:events AS jsonb) WHERE wake_key=:key"),
            {"events": json.dumps(events), "key": evidence.wake_key},
        )
        wake = await get_continuation(db, idempotency_key=evidence.wake_key)
        seed = await watches.watch_seed(db, wake, now=datetime.now(UTC))
    assert seed is not None
    assert "event-19" in seed and "event-0" not in seed
    assert len(seed.encode()) < 2 * watches.SEED_BYTES


async def test_dm_watch_reports_to_its_owner_and_polls_without_a_thread_session(attended_owner):
    from daimon.adapters.mcp.tools.watches import create_watch_impl
    from daimon.core.stores.direct_messages import set_dm_enabled
    from daimon.core.stores.thread_sessions import get_live_thread_session, mark_dead

    runtime, watch, auth, origin = attended_owner
    async with runtime.session_factory.begin() as db:
        await set_dm_enabled(db, tenant_id=watch.tenant_id, enabled=True)
    created = await create_watch_impl(
        runtime,
        auth,
        origin_context_id=origin,
        instructions="Report a change.",
        source="poll",
        tool="read_thread",
        arguments={"thread_id": "4343"},
        delivery="dm",
    )
    assert created.delivery == "dm"
    async with runtime.session_factory.begin() as db:
        row = await watches.get_watch(db, created.watch_id)
        assert row is not None and row.session_id is None
        assert row.owner_external_id == auth.platform_user_id
        live = await get_live_thread_session(
            db,
            tenant_id=row.tenant_id,
            platform="discord",
            thread_id=row.thread_id,
            account_id=row.owner_account_id,
        )
        assert live is not None
        # Each DM fire starts its own session, so the thread's ending never revokes it.
        await mark_dead(db, id=live.id)
    async with runtime.session_factory.begin() as db:
        leases = {item["watch_id"]: item["lease"] for item in await watches.claim_poll_watches(db)}
    async with runtime.session_factory() as db:
        leased = await watches.leased_poll(
            db, created.watch_id, leases[str(created.watch_id)], now=datetime.now(UTC)
        )
    assert leased is not None and leased.delivery == "dm"


async def test_dm_delivery_refused_when_daimon_cannot_dm_the_owner(attended_owner):
    from daimon.adapters.mcp.tools.watches import create_watch_impl
    from daimon.core.stores.direct_messages import set_dm_enabled

    runtime, watch, auth, origin = attended_owner
    async with runtime.session_factory.begin() as db:
        await set_dm_enabled(db, tenant_id=watch.tenant_id, enabled=False)
    with pytest.raises(ToolError, match="cannot DM you"):
        await create_watch_impl(
            runtime,
            auth,
            origin_context_id=origin,
            instructions="Report a change.",
            source="poll",
            tool="read_thread",
            arguments={"thread_id": "4343"},
            delivery="dm",
        )
    async with runtime.session_factory() as db:
        owned = await watches.list_owned_watches(
            db, tenant_id=watch.tenant_id, account_id=watch.owner_account_id
        )
    assert [item.id for item in owned] == [watch.id]
