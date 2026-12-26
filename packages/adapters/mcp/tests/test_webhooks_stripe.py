"""Tests for the Stripe webhook handler — BILL-03 + TOPUP-02."""

from __future__ import annotations

import asyncio
import contextlib
import json
import time
import uuid
from decimal import Decimal
from typing import Any

import httpx
import pytest
import stripe
from daimon.adapters.mcp import webhooks
from daimon.adapters.mcp.server import create_mcp_app
from daimon.core.billing import BillingConfig
from daimon.core.config import (
    AnthropicSettings,
    DatabaseSettings,
    McpSettings,
    OpsSettings,
    Settings,
)
from daimon.core.stores import payment_events, pending_clawbacks, tenant_ledger
from daimon.testing.factories import make_tenant
from fastmcp.server.auth.providers.jwt import StaticTokenVerifier
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.applications import Starlette

_WEBHOOK_SECRET = "whsec_test"


def _make_signed_header(payload: str, secret: str, ts: int | None = None) -> str:
    ts = ts or int(time.time())
    signed = f"{ts}.{payload}"
    # WebhookSignature is a public class on the stripe namespace;
    # _compute_signature is the documented test-helper escape per RESEARCH
    # §"Test forge pattern".
    sig = stripe.WebhookSignature._compute_signature(signed, secret)  # pyright: ignore[reportPrivateUsage, reportUnknownMemberType, reportUnknownVariableType]
    scheme = stripe.WebhookSignature.EXPECTED_SCHEME  # pyright: ignore[reportUnknownMemberType, reportUnknownVariableType]
    return f"t={ts},{scheme}={sig}"


def _build_billing_config() -> BillingConfig:
    return BillingConfig(
        secret_key=SecretStr("sk_test"),
        webhook_secret=SecretStr(_WEBHOOK_SECRET),
        prices={10: "price_10", 25: "price_25", 50: "price_50", 100: "price_100"},
        success_url="http://test/success",
        cancel_url="http://test/cancel",
    )


def _build_app(
    sessionmaker: async_sessionmaker[AsyncSession],
    *,
    alert_webhook_url: SecretStr | None = None,
) -> Starlette:
    return create_mcp_app(
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@h/d")),
            anthropic=AnthropicSettings(api_key=SecretStr("sk-test")),
            mcp=McpSettings(jwt_secret=SecretStr("a" * 32), public_url=HttpUrl("https://x/mcp")),
            ops=OpsSettings(alert_webhook_url=alert_webhook_url),
        ),
        sessionmaker=sessionmaker,
        auth=StaticTokenVerifier(tokens={}),
        billing_config=_build_billing_config(),
    )


def _checkout_session_completed_payload(
    event_id: str = "evt_1",
    tenant_id: str | None = None,
    amount_total: int = 1000,  # Stripe minor units (cents); default $10.00
    metadata_amount_usd: str = "10",  # kept for callers that pass it, ignored by handler
    event_type: str = "checkout.session.completed",
    payment_status: str | None = "paid",
) -> dict[str, Any]:
    metadata: dict[str, str] = {}
    if tenant_id is not None:
        metadata["tenant_id"] = tenant_id
    session: dict[str, Any] = {
        "payment_intent": f"pi_{event_id}",
        "amount_total": amount_total,
        "metadata": metadata,
    }
    if payment_status is not None:
        session["payment_status"] = payment_status
    return {"id": event_id, "type": event_type, "data": {"object": session}}


def _charge_refunded_payload(
    event_id: str,
    payment_intent: str,
    amount_refunded: int = 1000,  # Stripe minor units; default full refund of $10.00
    amount: int = 1000,  # total charge amount in minor units
) -> dict[str, Any]:
    return {
        "id": event_id,
        "type": "charge.refunded",
        "data": {
            "object": {
                "payment_intent": payment_intent,
                "amount_refunded": amount_refunded,
                "amount": amount,
            },
        },
    }


def _charge_dispute_payload(
    event_id: str,
    payment_intent: str,
    amount: int = 1000,  # disputed amount in minor units; default $10.00
) -> dict[str, Any]:
    return {
        "id": event_id,
        "type": "charge.dispute.created",
        "data": {
            "object": {
                "payment_intent": payment_intent,
                "amount": amount,
            },
        },
    }


async def _post_signed(
    app: Starlette,
    payload_dict: dict[str, Any],
    secret: str = _WEBHOOK_SECRET,
) -> httpx.Response:
    payload = json.dumps(payload_dict)
    header = _make_signed_header(payload, secret=secret)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        return await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )


# ---------------------------------------------------------------------------
# Existing signature + routing tests
# ---------------------------------------------------------------------------


async def test_invalid_signature_returns_400(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    app = _build_app(sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.post(
            "/webhooks/stripe",
            content=json.dumps(_checkout_session_completed_payload()),
            headers={"stripe-signature": "t=1,v1=bogus"},
        )
    assert r.status_code == 400, "bad signature must return 400"


async def test_valid_signature_writes_dedup_row_returns_200(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Completed event with a valid tenant_id writes dedup row + claims credit."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    payload = json.dumps(_checkout_session_completed_payload("evt_valid", tenant_id=str(tenant)))
    header = _make_signed_header(payload, secret=_WEBHOOK_SECRET)

    app = _build_app(sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )
    assert r.status_code == 200, "valid signature + checkout.session.completed -> 200"

    async with sessionmaker() as s:
        row = await payment_events.get(s, "evt_valid")
    assert row is not None, "dedup row should have been written"
    assert row.amount_usd == Decimal("10"), "dedup row should record amount_usd from amount_total"
    assert row.credited_at is not None, "try_claim_credit should have stamped credited_at"


async def test_replay_is_idempotent_returns_200_no_new_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    payload = json.dumps(_checkout_session_completed_payload("evt_replay", tenant_id=str(tenant)))
    header = _make_signed_header(payload, secret=_WEBHOOK_SECRET)

    app = _build_app(sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r1 = await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )
        r2 = await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )
    assert r1.status_code == 200, "first delivery returns 200"
    assert r2.status_code == 200, "replay returns 200"

    async with sessionmaker() as s:
        row = await payment_events.get(s, "evt_replay")
    assert row is not None, "replay must not create a second row"


async def test_distinct_completion_events_for_one_payment_credit_once(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    first = _checkout_session_completed_payload("evt_completion_one", tenant_id=str(tenant))
    second = _checkout_session_completed_payload("evt_completion_two", tenant_id=str(tenant))
    second["data"]["object"]["payment_intent"] = first["data"]["object"]["payment_intent"]

    assert (await _post_signed(app, first)).status_code == 200
    assert (await _post_signed(app, second)).status_code == 200

    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
        entries = await tenant_ledger.list_for_tenant(session, tenant_id=tenant)
    assert balance == Decimal("10")
    assert len([row for row in entries if row.reason == "topup"]) == 1


@pytest.mark.parametrize("mismatch", ["tenant", "amount"])
async def test_conflicting_completion_event_rolls_back_claim_and_credit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    mismatch: str,
) -> None:
    original_tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    other_tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    first = _checkout_session_completed_payload(
        "evt_conflict_original", tenant_id=str(original_tenant)
    )
    conflicting = _checkout_session_completed_payload(
        "evt_conflict_duplicate",
        tenant_id=str(other_tenant if mismatch == "tenant" else original_tenant),
        amount_total=1200 if mismatch == "amount" else 1000,
    )
    payment_intent = first["data"]["object"]["payment_intent"]
    conflicting["data"]["object"]["payment_intent"] = payment_intent

    assert (await _post_signed(app, first)).status_code == 200
    response = await _post_signed(app, conflicting)
    assert response.status_code == 500

    async with committing_sessionmaker() as session:
        duplicate_event = await payment_events.get(session, "evt_conflict_duplicate")
        original_balance = await tenant_ledger.get_balance(session, tenant_id=original_tenant)
        other_balance = await tenant_ledger.get_balance(session, tenant_id=other_tenant)
        entries = await tenant_ledger.list_for_tenant(session, tenant_id=original_tenant)
    assert duplicate_event is None, "conflict must roll back the dedup row and credit claim"
    assert original_balance == Decimal("10")
    assert other_balance == Decimal("0"), "conflict must not credit another tenant"
    assert len([row for row in entries if row.reason == "topup"]) == 1


async def test_concurrent_completion_events_for_one_payment_credit_once(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    first = _checkout_session_completed_payload("evt_parallel_one", tenant_id=str(tenant))
    second = _checkout_session_completed_payload("evt_parallel_two", tenant_id=str(tenant))
    second["data"]["object"]["payment_intent"] = first["data"]["object"]["payment_intent"]

    responses = await asyncio.gather(_post_signed(app, first), _post_signed(app, second))
    assert all(response.status_code == 200 for response in responses)

    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
    assert balance == Decimal("10")


async def test_distinct_completion_event_reuses_legacy_credit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    payment_intent = "pi_legacy_payment"
    async with committing_sessionmaker() as session, session.begin():
        await payment_events.upsert_for_dedup(
            session,
            event_id="evt_legacy_original",
            amount_usd=Decimal("10"),
            source="stripe",
            tenant_id=tenant,
        )
        await payment_events.try_claim_credit(session, "evt_legacy_original")
        await tenant_ledger.insert_entry(
            session,
            tenant_id=tenant,
            delta_usd=Decimal("10"),
            reason="topup",
            idempotency_key="topup:evt_legacy_original",
            payment_event_id="evt_legacy_original",
            payment_intent=payment_intent,
        )
    duplicate = _checkout_session_completed_payload("evt_legacy_duplicate", tenant_id=str(tenant))
    duplicate["data"]["object"]["payment_intent"] = payment_intent

    assert (await _post_signed(_build_app(committing_sessionmaker), duplicate)).status_code == 200
    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
    assert balance == Decimal("10")


async def test_unhandled_event_type_returns_200_noop(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    payload_obj: dict[str, Any] = {
        "id": "evt_other",
        "type": "customer.created",
        "data": {"object": {}},
    }
    payload = json.dumps(payload_obj)
    header = _make_signed_header(payload, secret=_WEBHOOK_SECRET)

    app = _build_app(sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )
    assert r.status_code == 200, "non-checkout events must ack with 200"

    async with sessionmaker() as s:
        row = await payment_events.get(s, "evt_other")
        assert row is None, "non-checkout events write no DB row"


async def _deliver(
    sessionmaker: async_sessionmaker[AsyncSession], payloads: list[dict[str, Any]]
) -> list[int]:
    app = _build_app(sessionmaker)
    codes: list[int] = []
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as ac:
        for payload in payloads:
            body = json.dumps(payload)
            header = _make_signed_header(body, secret=_WEBHOOK_SECRET)
            response = await ac.post(
                "/webhooks/stripe", content=body, headers={"stripe-signature": header}
            )
            codes.append(response.status_code)
    return codes


async def _credits(sessionmaker: async_sessionmaker[AsyncSession], intent: str) -> int:
    async with sessionmaker() as s:
        return int(
            await s.scalar(
                text("SELECT count(*) FROM tenant_ledger WHERE payment_intent = :pi"),
                {"pi": intent},
            )
            or 0
        )


@pytest.mark.parametrize("status", ["unpaid", "no_payment_required", None])
async def test_a_completed_checkout_that_is_not_paid_is_not_credited(
    status: str | None, committing_sessionmaker: async_sessionmaker[AsyncSession]
) -> None:
    """A delayed payment method completes the session before the money arrives."""
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    event = _checkout_session_completed_payload(
        "evt_delayed", tenant_id=str(tenant), payment_status=status
    )

    assert await _deliver(committing_sessionmaker, [event]) == [200], "acknowledged, no retry"

    assert await _credits(committing_sessionmaker, "pi_evt_delayed") == 0
    async with committing_sessionmaker() as s:
        assert await payment_events.get(s, "evt_delayed") is None, "nothing claimed"


async def test_a_delayed_payment_is_credited_once_by_the_event_sent_when_it_succeeds(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    completed = _checkout_session_completed_payload(
        "evt_ach_done", tenant_id=str(tenant), payment_status="unpaid"
    )
    succeeded = _checkout_session_completed_payload(
        "evt_ach_paid",
        tenant_id=str(tenant),
        event_type="checkout.session.async_payment_succeeded",
    )
    succeeded["data"]["object"]["payment_intent"] = "pi_evt_ach_done"

    assert await _deliver(committing_sessionmaker, [completed]) == [200]
    assert await _credits(committing_sessionmaker, "pi_evt_ach_done") == 0, "no money yet"

    assert await _deliver(committing_sessionmaker, [succeeded, succeeded]) == [200, 200]
    assert await _credits(committing_sessionmaker, "pi_evt_ach_done") == 1, "once, on success"


async def test_a_paid_completion_and_the_later_async_success_credit_once(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    completed = _checkout_session_completed_payload("evt_both_a", tenant_id=str(tenant))
    succeeded = _checkout_session_completed_payload(
        "evt_both_b",
        tenant_id=str(tenant),
        event_type="checkout.session.async_payment_succeeded",
    )
    succeeded["data"]["object"]["payment_intent"] = "pi_evt_both_a"

    await _deliver(committing_sessionmaker, [completed, succeeded])

    assert await _credits(committing_sessionmaker, "pi_evt_both_a") == 1


async def test_a_failed_delayed_payment_is_never_credited(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    completed = _checkout_session_completed_payload(
        "evt_ach_fail", tenant_id=str(tenant), payment_status="unpaid"
    )
    failed = _checkout_session_completed_payload(
        "evt_ach_failed",
        tenant_id=str(tenant),
        event_type="checkout.session.async_payment_failed",
        payment_status="unpaid",
    )
    failed["data"]["object"]["payment_intent"] = "pi_evt_ach_fail"

    assert await _deliver(committing_sessionmaker, [completed, failed]) == [200, 200]

    assert await _credits(committing_sessionmaker, "pi_evt_ach_fail") == 0
    async with committing_sessionmaker() as s:
        assert await payment_events.get(s, "evt_ach_failed") is None


async def test_an_async_success_event_that_is_not_paid_is_not_credited(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    odd = _checkout_session_completed_payload(
        "evt_odd",
        tenant_id=str(tenant),
        event_type="checkout.session.async_payment_succeeded",
        payment_status="unpaid",
    )

    await _deliver(committing_sessionmaker, [odd])

    assert await _credits(committing_sessionmaker, "pi_evt_odd") == 0


async def test_missing_metadata_returns_200_logs_warn(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    payload_obj: dict[str, Any] = {
        "id": "evt_no_meta",
        "type": "checkout.session.completed",
        "data": {"object": {"payment_status": "paid", "metadata": {}}},  # missing all keys
    }
    payload = json.dumps(payload_obj)
    header = _make_signed_header(payload, secret=_WEBHOOK_SECRET)

    app = _build_app(sessionmaker)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
        r = await ac.post(
            "/webhooks/stripe",
            content=payload,
            headers={"stripe-signature": header},
        )
    assert r.status_code == 200, "missing metadata must NOT trigger Stripe retry — 200 ack"

    async with sessionmaker() as s:
        row = await payment_events.get(s, "evt_no_meta")
        assert row is None, "no row when metadata missing"


# ---------------------------------------------------------------------------
# Credit tests (TOPUP-02)
# ---------------------------------------------------------------------------


async def test_credit_completed_event_writes_ledger_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Test 1: checkout.session.completed credits one +amount ledger row (reason=topup)."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    r = await _post_signed(
        _build_app(sessionmaker),
        _checkout_session_completed_payload("evt_credit_1", tenant_id=str(tenant)),
    )
    assert r.status_code == 200, "completed event must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)
    assert balance == Decimal("10"), "ledger balance must equal the credited amount"


async def test_credit_replay_no_double_credit(
    sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Test 2: replaying the same event_id yields exactly one ledger row."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    alerts: list[tuple[str, str]] = []

    def record_alert(url: SecretStr | None, *, key: str, message: str) -> None:
        assert url is not None
        alerts.append((key, message))

    monkeypatch.setattr(webhooks, "alert_ops", record_alert)
    app = _build_app(sessionmaker, alert_webhook_url=SecretStr("https://discord.com/webhook"))
    payload_dict = _checkout_session_completed_payload("evt_replay_credit", tenant_id=str(tenant))

    await _post_signed(app, payload_dict)
    await _post_signed(app, payload_dict)  # replay

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)
    assert balance == Decimal("10"), (
        "replay must not double-credit; balance must equal one topup amount"
    )
    assert alerts == [
        ("stripe_topup:pi_evt_replay_credit", f"Stripe top-up: $10.00 to tenant {tenant}")
    ]


async def test_credit_missing_tenant_id_returns_200_noop(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Test 3: completed event with no metadata.tenant_id -> 200 no-op, no ledger row."""
    app = _build_app(sessionmaker)
    r = await _post_signed(
        app,
        _checkout_session_completed_payload("evt_no_tenant"),  # no tenant_id in metadata
    )
    assert r.status_code == 200, "missing tenant_id must return 200 no-op"

    async with sessionmaker() as s:
        pe = await payment_events.get(s, "evt_no_tenant")
    assert pe is None, "no payment_events row must be written when tenant_id missing"


async def test_credit_invalid_tenant_id_returns_200_noop(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Test 4: non-UUID metadata.tenant_id -> 200 no-op, no ledger row."""
    payload_obj = {
        "id": "evt_bad_tenant",
        "type": "checkout.session.completed",
        "data": {
            "object": {
                "amount_total": 1000,
                "payment_status": "paid",
                "metadata": {
                    "tenant_id": "not-a-valid-uuid",
                },
            },
        },
    }
    app = _build_app(sessionmaker)
    r = await _post_signed(app, payload_obj)
    assert r.status_code == 200, "invalid tenant_id must return 200 no-op"

    async with sessionmaker() as s:
        pe = await payment_events.get(s, "evt_bad_tenant")
    assert pe is None, "no payment_events row must be written when tenant_id is invalid"


# ---------------------------------------------------------------------------
# Clawback tests
# ---------------------------------------------------------------------------


async def test_clawback_charge_refunded_writes_negative_ledger_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Test 5: charge.refunded -> negative ledger row (reason=charge.refunded), idempotent."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    # Seed a credit first so get_by_payment_intent can resolve it.
    credit_payload = _checkout_session_completed_payload("evt_original_5", tenant_id=str(tenant))
    await _post_signed(app, credit_payload)

    # Now send the refund event referencing the same payment_intent.
    r = await _post_signed(
        app,
        _charge_refunded_payload("evt_refund_5", payment_intent="pi_evt_original_5"),
    )
    assert r.status_code == 200, "charge.refunded must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)
    assert balance == Decimal("0"), "after credit + clawback of equal amount, balance must be zero"


async def test_clawback_charge_dispute_writes_negative_ledger_row(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Test 6: charge.dispute.created -> negative ledger row, idempotent."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    credit_payload = _checkout_session_completed_payload("evt_original_6", tenant_id=str(tenant))
    await _post_signed(app, credit_payload)

    r = await _post_signed(
        app,
        _charge_dispute_payload("evt_dispute_6", payment_intent="pi_evt_original_6"),
    )
    assert r.status_code == 200, "charge.dispute.created must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)
    assert balance == Decimal("0"), (
        "after credit + dispute clawback of equal amount, balance must be zero"
    )


async def test_refund_before_completion_is_applied_when_credit_arrives(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """A valid refund delivered before Checkout completion must be retained."""
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    payment_intent = "pi_refund_before_completion"

    refund = await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_refund_before_completion_4",
            payment_intent=payment_intent,
            amount_refunded=400,
        ),
    )
    assert refund.status_code == 200
    later_refund = await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_refund_before_completion_7",
            payment_intent=payment_intent,
            amount_refunded=700,
        ),
    )
    assert later_refund.status_code == 200

    async with committing_sessionmaker() as session:
        pending = await pending_clawbacks.list_for_payment_intent(
            session, payment_intent=payment_intent
        )
    assert {row.target_amount_usd for row in pending} == {Decimal("4"), Decimal("7")}

    completion = _checkout_session_completed_payload(
        "evt_completion_after_refund", tenant_id=str(tenant), amount_total=1000
    )
    completion["data"]["object"]["payment_intent"] = payment_intent
    credited = await _post_signed(app, completion)
    assert credited.status_code == 200

    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
        pending = await pending_clawbacks.list_for_payment_intent(
            session, payment_intent=payment_intent
        )
    assert balance == Decimal("3"), "cumulative early refunds must leave $3 of the $10 topup"
    assert pending == []


async def test_absent_credit_clawback_and_completion_concurrent_delivery(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Concurrent arrival of a completion and early refund retains the clawback."""
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    payment_intent = "pi_absent_credit_race"
    original_lock = pending_clawbacks.lock_payment_intent
    both_arrived = asyncio.Event()
    arrived = 0

    async def synchronize_before_lock(session: AsyncSession, *, payment_intent: str) -> None:
        nonlocal arrived
        arrived += 1
        if arrived == 2:
            both_arrived.set()
        await asyncio.wait_for(both_arrived.wait(), timeout=5)
        await original_lock(session, payment_intent=payment_intent)

    monkeypatch.setattr(pending_clawbacks, "lock_payment_intent", synchronize_before_lock)
    completion = _checkout_session_completed_payload(
        "evt_completion_racing_refund", tenant_id=str(tenant), amount_total=1000
    )
    completion["data"]["object"]["payment_intent"] = payment_intent
    refund = _charge_refunded_payload(
        "evt_refund_racing_completion", payment_intent=payment_intent, amount_refunded=400
    )

    completed, refunded = await asyncio.gather(
        _post_signed(app, completion), _post_signed(app, refund)
    )
    assert completed.status_code == refunded.status_code == 200
    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
        pending = await pending_clawbacks.list_for_payment_intent(
            session, payment_intent=payment_intent
        )
    assert balance == Decimal("6")
    assert pending == []


async def test_pending_drain_failure_rolls_back_credit_and_keeps_event(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed completion transaction preserves pending event for safe retry."""
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    payment_intent = "pi_pending_drain_rollback"
    await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_pending_drain_rollback", payment_intent=payment_intent, amount_refunded=400
        ),
    )
    completion = _checkout_session_completed_payload(
        "evt_completion_pending_drain_rollback", tenant_id=str(tenant), amount_total=1000
    )
    completion["data"]["object"]["payment_intent"] = payment_intent
    original_drain = webhooks._drain_pending_clawbacks

    async def fail_after_drain(*args: Any, **kwargs: Any) -> None:
        await original_drain(*args, **kwargs)
        raise RuntimeError("injected failure after pending clawback drain")

    monkeypatch.setattr(webhooks, "_drain_pending_clawbacks", fail_after_drain)
    with pytest.raises(RuntimeError, match="injected failure"):
        await _post_signed(app, completion)

    async with committing_sessionmaker() as session:
        balance_after_rollback = await tenant_ledger.get_balance(session, tenant_id=tenant)
        pending_after_rollback = await pending_clawbacks.list_for_payment_intent(
            session, payment_intent=payment_intent
        )
    assert balance_after_rollback == Decimal("0")
    assert len(pending_after_rollback) == 1

    monkeypatch.setattr(webhooks, "_drain_pending_clawbacks", original_drain)
    retried = await _post_signed(app, completion)
    assert retried.status_code == 200
    async with committing_sessionmaker() as session:
        balance_after_retry = await tenant_ledger.get_balance(session, tenant_id=tenant)
        pending_after_retry = await pending_clawbacks.list_for_payment_intent(
            session, payment_intent=payment_intent
        )
    assert balance_after_retry == Decimal("6")
    assert pending_after_retry == []


async def test_clawback_idempotent_no_double_clawback(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """Replaying a clawback event must not write a second negative row."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    credit_payload = _checkout_session_completed_payload("evt_original_8", tenant_id=str(tenant))
    await _post_signed(app, credit_payload)

    refund = _charge_refunded_payload("evt_refund_8", payment_intent="pi_evt_original_8")
    await _post_signed(app, refund)
    await _post_signed(app, refund)  # replay

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)
    assert balance == Decimal("0"), (
        "replayed clawback must be idempotent; balance must be zero (not negative)"
    )


# ---------------------------------------------------------------------------
# CR-01: double-clawback across refund + dispute for the same payment_intent
# ---------------------------------------------------------------------------


async def test_cr01_clawback_idempotent_across_refund_and_dispute(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """CR-01 (BLOCKER): refund + dispute on the same payment_intent must produce
    exactly ONE negative ledger row — not two. Before the fix this writes two rows
    because the CAS key is the inbound event_id, which differs between event types.
    """
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    # Seed a $10 credit.
    await _post_signed(
        app,
        _checkout_session_completed_payload("evt_cr01_orig", tenant_id=str(tenant)),
    )

    # Deliver a refund event for that payment_intent.
    r1 = await _post_signed(
        app,
        _charge_refunded_payload("evt_cr01_refund", payment_intent="pi_evt_cr01_orig"),
    )
    assert r1.status_code == 200, "charge.refunded must return 200"

    # Deliver a dispute event for the SAME payment_intent (different event id).
    r2 = await _post_signed(
        app,
        _charge_dispute_payload("evt_cr01_dispute", payment_intent="pi_evt_cr01_orig"),
    )
    assert r2.status_code == 200, "charge.dispute.created must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)

    # $10 credit - exactly one $10 clawback = $0. If bug present: $10 - $20 = -$10.
    assert balance == Decimal("0"), (
        f"refund + dispute on same payment_intent must produce exactly one reversal; "
        f"balance={balance} (expected 0)"
    )


async def test_concurrent_clawbacks_cannot_exceed_original_credit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Distinct callbacks reading the same total must serialize their debits."""
    tenant = await _seed_tenant_via_sessionmaker(committing_sessionmaker)
    app = _build_app(committing_sessionmaker)
    payment_intent = "pi_evt_concurrent_original"
    credit = _checkout_session_completed_payload("evt_concurrent_original", tenant_id=str(tenant))
    assert (await _post_signed(app, credit)).status_code == 200

    original_get_total = tenant_ledger.get_clawed_back_total
    both_read = asyncio.Event()
    read_count = 0

    async def synchronized_get_total(session: AsyncSession, *, payment_intent: str) -> Decimal:
        nonlocal read_count
        total = await original_get_total(session, payment_intent=payment_intent)
        read_count += 1
        if read_count == 2:
            both_read.set()
        # Hold the first callback briefly to expose a stale concurrent read.
        # With a row lock, the second callback waits before reaching this read.
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(both_read.wait(), timeout=1)
        return total

    monkeypatch.setattr(tenant_ledger, "get_clawed_back_total", synchronized_get_total)
    refund = _charge_refunded_payload("evt_concurrent_refund", payment_intent)
    dispute = _charge_dispute_payload("evt_concurrent_dispute", payment_intent)
    responses = await asyncio.gather(_post_signed(app, refund), _post_signed(app, dispute))
    assert all(response.status_code == 200 for response in responses)

    async with committing_sessionmaker() as session:
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant)
        clawed_back = await original_get_total(session, payment_intent=payment_intent)
    assert balance == Decimal("0")
    assert clawed_back == Decimal("10")


# ---------------------------------------------------------------------------
# WR-01: a second distinct partial refund (growing cumulative amount_refunded)
# on the same payment_intent must not be dropped
# ---------------------------------------------------------------------------


async def test_wr01_second_partial_refund_not_dropped(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """WR-01: two distinct charge.refunded events for one payment_intent with a
    growing cumulative amount_refunded ($4 then $7 total) on a $10 credit must
    leave balance $3 (10 - 7). Before the fix the second partial refund hit
    ON CONFLICT DO NOTHING on the payment_intent-only key and was silently dropped.
    """
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    # Seed a $10 credit; payment_intent becomes "pi_evt_wr01_orig".
    await _post_signed(
        app,
        _checkout_session_completed_payload(
            "evt_wr01_orig",
            tenant_id=str(tenant),
            amount_total=1000,
            metadata_amount_usd="10",
        ),
    )

    # Refund #1: $4 cumulative refunded so far.
    r1 = await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_wr01_refund1",
            payment_intent="pi_evt_wr01_orig",
            amount_refunded=400,  # $4.00
            amount=1000,
        ),
    )
    assert r1.status_code == 200, "first partial refund must return 200"

    # Refund #2: distinct event_id, $7 cumulative refunded.
    r2 = await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_wr01_refund2",
            payment_intent="pi_evt_wr01_orig",
            amount_refunded=700,  # $7.00 cumulative
            amount=1000,
        ),
    )
    assert r2.status_code == 200, "second partial refund must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)

    # $10 credit - $7 cumulative refund = $3. Second partial refund must not be dropped.
    assert balance == Decimal("3"), (
        f"two growing partial refunds ($4 then $7) on a $10 credit must leave $3; "
        f"the second partial refund must not be dropped; balance={balance}"
    )


# ---------------------------------------------------------------------------
# CR-02: credit must use Stripe-authoritative amount_total, not metadata
# ---------------------------------------------------------------------------


async def test_cr02_credit_uses_amount_total_not_metadata(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """CR-02 (BLOCKER): when metadata amount_usd differs from amount_total, the
    ledger credit must reflect amount_total (Stripe-authoritative), not metadata.
    Before the fix, an attacker can inflate their credit by sending a low amount_usd
    after paying a different amount via Stripe.
    """
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    # amount_total = 2500 cents = $25.00; metadata claims only $10 (or vice versa).
    r = await _post_signed(
        _build_app(sessionmaker),
        _checkout_session_completed_payload(
            "evt_cr02",
            tenant_id=str(tenant),
            amount_total=2500,  # Stripe-authoritative: $25.00
            metadata_amount_usd="10",  # self-supplied lie: claims $10
        ),
    )
    assert r.status_code == 200, "completed event must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)

    assert balance == Decimal("25.00"), (
        f"credit must use Stripe-authoritative amount_total ($25.00), "
        f"not metadata amount_usd ($10); balance={balance}"
    )


# ---------------------------------------------------------------------------
# CR-03: partial refund claws back only the refunded amount, not the full credit
# ---------------------------------------------------------------------------


async def test_cr03_partial_refund_claws_back_only_refunded_amount(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """CR-03 (BLOCKER): a $5 partial refund on a $100 credit must debit exactly $5,
    not the full $100. Before the fix, the handler reverses credit.delta_usd regardless
    of the actual amount_refunded on the charge event.
    """
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    # Seed a $100 credit (amount_total=10000 cents).
    await _post_signed(
        app,
        _checkout_session_completed_payload(
            "evt_cr03_orig",
            tenant_id=str(tenant),
            amount_total=10000,  # $100.00
            metadata_amount_usd="100",
        ),
    )

    # Partial refund: $5 refunded out of $100 total.
    r = await _post_signed(
        app,
        _charge_refunded_payload(
            "evt_cr03_refund",
            payment_intent="pi_evt_cr03_orig",
            amount_refunded=500,  # $5.00
            amount=10000,  # $100.00 total charge
        ),
    )
    assert r.status_code == 200, "partial refund event must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)

    # $100 credit - $5 clawback = $95.
    assert balance == Decimal("95.00"), (
        f"partial $5 refund on $100 credit must leave $95 balance; balance={balance}"
    )


async def test_cr03_dispute_claws_back_dispute_amount(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """CR-03 (BLOCKER): dispute amount drives the clawback, not the full credit amount."""
    tenant = await _seed_tenant_via_sessionmaker(sessionmaker)
    app = _build_app(sessionmaker)

    # Seed a $100 credit.
    await _post_signed(
        app,
        _checkout_session_completed_payload(
            "evt_cr03_disp_orig",
            tenant_id=str(tenant),
            amount_total=10000,
            metadata_amount_usd="100",
        ),
    )

    # Dispute for only $25.
    r = await _post_signed(
        app,
        _charge_dispute_payload(
            "evt_cr03_dispute",
            payment_intent="pi_evt_cr03_disp_orig",
            amount=2500,  # $25.00 disputed
        ),
    )
    assert r.status_code == 200, "dispute event must return 200"

    async with sessionmaker() as s:
        balance = await tenant_ledger.get_balance(s, tenant_id=tenant)

    # $100 - $25 = $75.
    assert balance == Decimal("75.00"), (
        f"$25 dispute on $100 credit must leave $75 balance; balance={balance}"
    )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _seed_tenant_via_sessionmaker(
    sessionmaker: async_sessionmaker[AsyncSession],
) -> uuid.UUID:
    """Seed a Tenant row and return its id.

    Uses a direct session (not the shared db_session) so the tenant is visible
    to the webhook handler's own session (same ephemeral schema, same engine).
    """
    async with sessionmaker() as s, s.begin():
        tenant = await make_tenant(s)
    return tenant.id
