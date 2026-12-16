"""Per-tenant balance gate + debit math.

Admission: prepaid balance > 0; operator-funded balances only alert.
Composed with the other spend checks by `daimon.core.spend_gate`. The balance gate is INDEPENDENT of
Stripe config: a trial-credit-only guild with no
STRIPE_* env must still turn. Gate on tenant_id presence + the ledger.

Per `guideline:architecture`: exceptions propagate (fail-closed admission).
"""

from __future__ import annotations

import uuid
from decimal import Decimal

import structlog
from daimon.core.stores import tenant_ledger, tenants
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def debit_amount(cost: float | None, *, markup: Decimal) -> Decimal:
    """Convert a float cost to Decimal and apply markup.

    Pitfall 6: cost_of returns float|None. Convert with Decimal(str(...)) before
    multiplying to avoid float drift. None cost -> Decimal("0").
    Returns Decimal quantized to 6 decimal places (sub-cent turn debits).
    """
    cost_decimal = Decimal(str(cost)) if cost is not None else Decimal("0")
    return (cost_decimal * markup).quantize(Decimal("0.000001"))


async def is_over_balance(
    *,
    sessionmaker: async_sessionmaker[AsyncSession] | None = None,
    tenant_id: uuid.UUID | None,
    session: AsyncSession | None = None,
) -> bool:
    """True iff a prepaid tenant balance is depleted (<= 0).

    tenant_id=None -> False (DM exemption — mirrors the cap DM exemption).
    Stripe-independent: no Stripe env required for this check.
    Exceptions propagate (fail-closed admission).
    """
    if tenant_id is None:
        return False  # DMs have no tenant — mirror the cap DM exemption
    if session is None:
        if sessionmaker is None:
            raise ValueError("is_over_balance needs a session or a sessionmaker")
        async with sessionmaker() as opened:
            tenant = await tenants.get_tenant(opened, tenant_id)
            balance = await tenant_ledger.get_balance(opened, tenant_id=tenant_id)
    else:
        tenant = await tenants.get_tenant(session, tenant_id)
        balance = await tenant_ledger.get_balance(session, tenant_id=tenant_id)
    depleted = balance <= Decimal("0")
    if tenant is not None and tenant.funding_mode == "operator_funded":
        from daimon.core.evals.eval_tenant import EVAL_TENANT_ID  # it imports the stores

        # The eval tenant's spend is billed to workspaces as it lands: its dips are no alarm.
        if depleted and tenant_id != EVAL_TENANT_ID:
            structlog.get_logger(__name__).warning(
                "billing.operator_funded_balance_alert",
                tenant_id=str(tenant_id),
                balance_usd=str(balance),
            )
        return False
    return depleted
