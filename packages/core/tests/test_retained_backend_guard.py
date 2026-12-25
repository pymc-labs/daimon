"""Retained providers drive real participation gates, classifier and guard scopes."""

from contextlib import nullcontext
from decimal import Decimal
from functools import partial
from typing import Literal, cast
from unittest.mock import AsyncMock
from uuid import uuid4

import httpx
import pytest
from daimon.core import channel_backend
from daimon.core.anthropic_guard import (
    anthropic_disabled,
    guard_selfhosted_channel,
    settle_selfhosted_guard,
)
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.config import ThreadParticipationSettings
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.participation_gates import ParticipationGates
from daimon.core.scope import DeploymentDefault
from daimon.core.scope_cascade import CascadeMode
from daimon.core.stores import agent_backends, mux_state
from daimon.core.thread_participation import (
    ClassifierMessage,
)
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
)
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.testing.isolated_sdk import build_async_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("retained", ["selfhosted", "anthropic", "new"])
@pytest.mark.parametrize("shared", [False, True])
async def test_participation_uses_retained_backend_before_history_and_classifier(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    platform: Literal["discord", "slack", "teams"],
    retained: str,
    shared: bool,
) -> None:
    tenant = await make_tenant(db_session, platform=platform)
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform=platform, external_id="caller", tenant=tenant, account=account
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal(100))
    channel = channel_ref(tenant.id, platform, "channel")
    local = BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")
    if shared:
        await set_channel_backend(db_session, channel, BackendConfig(thread_mode="shared"))
    original = await set_channel_backend(
        db_session,
        channel,
        local
        if retained == "selfhosted"
        else BackendConfig(thread_mode="shared" if shared else "per_caller"),
    )
    if retained != "new":
        await mux_state.put_binding(
            db_session,
            ProviderBinding(
                id="retained",
                thread=ThreadRef(channel=channel, thread_id="thread"),
                provider=original.backend,
                profile=original.profile,
                native_refs={},
                generation=1,
                config_revision=original.local,
                legacy_account_id=None if shared and retained == "anthropic" else str(account.id),
            ),
            expected_generation=0,
        )
    await set_channel_backend(
        db_session, channel, BackendConfig() if retained == "selfhosted" else local
    )
    await db_session.commit()
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(
            200,
            json={
                "id": "msg_classifier",
                "type": "message",
                "role": "assistant",
                "model": "claude-haiku-4-5-20251001",
                "content": [
                    {"type": "text", "text": '{"decision":"respond","reason":"addressed"}'}
                ],
                "stop_reason": "end_turn",
                "stop_sequence": None,
                "usage": {"input_tokens": 100, "output_tokens": 10},
            },
        )

    client = build_async_anthropic(
        transport=httpx.MockTransport(handle), api_key="test", base_url="https://api.anthropic.com"
    )
    recent = AsyncMock(return_value=[ClassifierMessage("person", "private history", False)])
    gates = ParticipationGates(
        platform=platform,
        settings=ThreadParticipationSettings(mode=CascadeMode.ON),
        sessionmaker=db_session_factory,
        anthropic=client,
        bot_display_name="Daimon",
        markup=Decimal(1),
    )
    try:
        async with guard_selfhosted_channel(
            db_session_factory,
            tenant_id=tenant.id,
            platform=platform,
            channel_id="channel",
            thread_id="thread",
            caller_id="caller",
        ) as disabled:
            assert disabled == (retained != "anthropic")
            assert anthropic_disabled() == disabled
            result = await gates.should_respond(
                tenant_id=tenant.id,
                channel_id="channel",
                thread_id="thread",
                caller_id="caller",
                candidates=[ClassifierMessage("person", "organic message", False)],
                recent=recent,
                resolved=ResolvedFeature("participation", "on", "thread"),
            )
        assert result == (retained == "anthropic")
        assert len(requests) == (1 if retained == "anthropic" else 0)
        assert recent.await_count == len(requests)
        if requests:
            assert b"private history" in requests[0].content
    finally:
        await client.close()
    assert not anthropic_disabled()


async def test_an_agent_on_a_self_hosted_model_is_guarded_before_its_first_reply(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """In a channel nobody pinned, a new thread of an agent whose own model is
    self-hosted is judged without Anthropic: the guard reads the answering agent."""
    tenant = await make_tenant(db_session, platform="slack")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="slack", external_id="caller", tenant=tenant, account=account
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal(100))
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_x"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="analyst",
        preview_digest="d",
    )
    await db_session.commit()
    default = DeploymentDefault(agent_name="analyst", environment_name="env")
    requests: list[httpx.Request] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(500)

    client = build_async_anthropic(
        transport=httpx.MockTransport(handle), api_key="test", base_url="https://api.anthropic.com"
    )
    gates = ParticipationGates(
        platform="slack",
        settings=ThreadParticipationSettings(mode=CascadeMode.ON),
        sessionmaker=db_session_factory,
        anthropic=client,
        bot_display_name="Daimon",
        markup=Decimal(1),
        deployment_default=default,
    )
    try:
        async with guard_selfhosted_channel(
            db_session_factory,
            tenant_id=tenant.id,
            platform="slack",
            channel_id="channel",
            thread_id="thread",
            caller_id="caller",
            default=default,
        ) as disabled:
            assert disabled, "the agent's own self-hosted model decides, not the empty thread"
        await gates.should_respond(
            tenant_id=tenant.id,
            channel_id="channel",
            thread_id="thread",
            caller_id="caller",
            candidates=[ClassifierMessage("person", "organic message", False)],
            recent=AsyncMock(return_value=[]),
            resolved=ResolvedFeature("participation", "on", "thread"),
        )
        assert requests == [], "the classifier never reaches Anthropic"
    finally:
        await client.close()


@pytest.mark.parametrize("predicted", ["selfhosted", "anthropic"])
async def test_the_admitted_turn_settles_the_guard_opened_for_its_channel(
    monkeypatch: pytest.MonkeyPatch, predicted: str
) -> None:
    monkeypatch.setattr(
        channel_backend, "effective_thread_backend", AsyncMock(return_value=predicted)
    )
    sessions = cast(async_sessionmaker[AsyncSession], lambda: nullcontext())
    opened = partial(
        guard_selfhosted_channel,
        sessions,
        tenant_id=uuid4(),
        platform="slack",
        channel_id="channel",
        thread_id="thread",
        caller_id=None,
    )
    async with opened() as disabled:
        assert disabled == (predicted == "selfhosted")
        settle_selfhosted_guard("dm", "openai" if disabled else "selfhosted")
        assert anthropic_disabled() == disabled, "another channel's turn"
        settle_selfhosted_guard("channel", "openai" if disabled else "selfhosted")
        assert anthropic_disabled() != disabled
    async with opened(force=True):
        settle_selfhosted_guard("channel", "openai")
        assert anthropic_disabled(), "a turn sealed off from Claude stays so"
    assert not anthropic_disabled()
