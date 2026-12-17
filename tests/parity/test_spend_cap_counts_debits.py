"""Executable record: a spend cap counts a request of every backend at what it was debited.

Spend caps and summaries read `daimon.core.stores.usage_events`. A Claude, GPT or Gemini
request counts at its price in the tables; a self-hosted request at the cost it settled
at, from the tariff admitted with its turn. Each case records one request through its
backend's own recorder and compares a person's cap read with the ledger debit (no markup).
A new backend fails here until it has a case.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import pytest
from daimon.core.pricing import MODEL_PRICING, provider_prices
from daimon.core.selfhosted_usage import (
    SelfhostedTariff,
    admit_selfhosted_usage,
    record_selfhosted_usage,
)
from daimon.core.stores import mux_state, tenant_ledger, usage_events
from daimon.core.usage_recording import record_provider_usage, record_turn_usage
from daimon.testing.factories import make_tenant
from mux.contracts.ids import ChannelRef, ResourceRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.contracts.usage import UsageObservation
from mux.profiles import PROFILES
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_NOW = datetime.now(UTC)
type _Sessions = async_sessionmaker[AsyncSession]


def _usage(tenant: uuid.UUID, provider: str, model: str, **changes: object) -> UsageObservation:
    return UsageObservation.model_validate(
        {
            "id": "request-1",
            "revision": 1,
            "session": ResourceRef(
                id="session",
                kind="session",
                provider=provider,
                account_scope_id="account",
                tenant_id=str(tenant),
            ),  # fmt: skip
            "model": {"provider": provider, "id": model},
            "turn_id": "turn",
            "grain": "model_request",
            "basis": "increment",
            "input_tokens": 120_000,
            "input_cached_tokens": 20_000,
            "input_cache_write_tokens": 1_000,
            "output_tokens": 9_000,
            "completeness": "measured",
            "observed_at": datetime.now(UTC),
            **changes,
        }
    )


async def _bind(sessions: _Sessions, tenant: uuid.UUID, provider: str, profile: str) -> None:
    channel = ChannelRef(tenant_id=str(tenant), platform="slack", channel_id="channel")
    await mux_state.PostgresStateStore(sessions).put_binding(
        ProviderBinding(
            id="binding",
            thread=ThreadRef(channel=channel, thread_id="thread"),
            provider=provider,
            profile=profile,
            native_refs={"session": "session"},
            generation=1,
            config_revision=1,
        ),  # fmt: skip
        expected_generation=0,
    )


async def _anthropic(sessions: _Sessions, tenant: uuid.UUID) -> None:
    model = "claude-sonnet-5-5"
    await record_turn_usage(
        sessionmaker=sessions, tenant_id=tenant, platform_user_id="user",
        observation=_usage(tenant, "anthropic", model), pricing=MODEL_PRICING.get(model),
    )  # fmt: skip


def _native(profile: str, model: str) -> Callable[[_Sessions, uuid.UUID], Awaitable[None]]:
    async def record(sessions: _Sessions, tenant: uuid.UUID) -> None:
        provider = PROFILES[profile].provider
        await _bind(sessions, tenant, provider, profile)
        usage = _usage(
            tenant, provider, model, grain="turn", basis="cumulative", input_cache_write_tokens=0
        )
        assert await record_provider_usage(
            sessionmaker=sessions, binding_id="binding", observation=usage, tenant_id=tenant,
            platform_user_id="user", provider_price=provider_prices(profile)[(provider, model)],
            infrastructure_usd=Decimal(0), billing_grain="turn",
        )  # fmt: skip

    return record


async def _selfhosted(sessions: _Sessions, tenant: uuid.UUID) -> None:
    model = "gateway/vendor/model"
    await _bind(sessions, tenant, "selfhosted", "selfhosted.loop")
    tariff = SelfhostedTariff(
        model_id=model, name="Model", source="reported", as_of=date(2026, 1, 1),
        input=Decimal(2), output=Decimal(10), cache_read=Decimal("0.5"),
        cache_write=Decimal("2.5"), request=Decimal("0.001"), infrastructure_usd=Decimal("0.002"),
    )  # fmt: skip
    await admit_selfhosted_usage(
        sessionmaker=sessions, tenant_id=tenant, binding_id="binding",
        session_ref=_usage(tenant, "selfhosted", model).session, admission_key="turn",
        tariff=tariff,
    )  # fmt: skip
    usage = _usage(tenant, "selfhosted", model, reported_cost_usd=Decimal("0.2"))
    for _ in range(2):  # a replayed record is no second request
        await record_selfhosted_usage(
            sessionmaker=sessions, binding_id="binding", observation=usage, tenant_id=tenant,
            platform_user_id="user", infrastructure_usd=None, admission_key="turn",
        )  # fmt: skip


_RECORDERS: dict[str, Callable[[_Sessions, uuid.UUID], Awaitable[None]]] = {
    "anthropic": _anthropic,
    "openai": _native("openai.persistent_workspace", "gpt-6-luna"),
    "gemini": _native("gemini.inline_reuse", "gemini-3.5-flash-lite"),
    "selfhosted": _selfhosted,
}


@pytest.mark.parametrize("provider", sorted({profile.provider for profile in PROFILES.values()}))
async def test_a_cap_counts_a_request_at_its_debit_on_every_backend(
    provider: str, db_engine, db_clean
) -> None:
    sessions = async_sessionmaker(db_engine, expire_on_commit=False)
    tenant = uuid.uuid4()
    async with sessions.begin() as db:
        await make_tenant(db, id=tenant)
    await _RECORDERS[provider](sessions, tenant)
    async with sessions() as db:
        debit = -await tenant_ledger.get_balance(db, tenant_id=tenant)
        counted = await usage_events.cost_for_user_in_tenant_since(
            db, tenant_id=tenant, platform_user_id="user", since=_NOW - timedelta(days=1)
        )
    assert debit > 0, "the case must spend"
    assert counted == pytest.approx(float(debit), abs=1e-6), f"{provider} cap misses its debit"
