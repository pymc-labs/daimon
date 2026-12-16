"""Eval spend reaches the run's workspace. An item's turns, simulator calls and sandbox time
are recorded in the eval tenant, on the item's channel (`item_channel`). `bill_item` copies
them to the workspace under the person who started the run, the way a workflow step bills
the person its run is for. Offsets net the eval tenant to zero, so the ledger counts each
amount once."""

from __future__ import annotations

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Final

import structlog
from daimon.core.evals.access import Subject
from daimon.core.evals.eval_tenant import EVAL_TENANT_ID, item_channel, item_of_channel
from daimon.core.evals.format import JsonObject
from daimon.core.spend_gate import AFTER_QUEUE_CHECKS, SpendRequest, spend_gate
from daimon.core.stores import eval_runs, tenant_ledger, usage_events
from daimon.core.stores import evals as store
from pydantic import BaseModel, ConfigDict
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()

BILLED_TO: Final = "daimon.billed_to"
"""Who a run's spend is billed to (`Payer`, in the run's `ext`)."""
EVAL_REBILLED: Final = "eval_rebilled"
SANDBOX_DEBIT: Final = "eval_sandbox_debit"
EVAL_UNBILLED: Final = "eval_unbilled"
_COPY: Final = "eval:"
_OFFSET: Final = "eval-offset:"
_UNBILLED: Final = "eval-unbilled:"


class Payer(BaseModel):
    """The person a run bills; `platform_user_id` None is the operator, who bills no one."""

    model_config = ConfigDict(frozen=True)

    platform_user_id: str | None
    platform: str


def payer_of(actor: Subject) -> Payer:
    return Payer(platform_user_id=None if actor.operator else actor.key, platform=actor.platform)


def run_payer(run: JsonObject) -> Payer | None:
    ext = run.get("ext")
    found = ext.get(BILLED_TO) if isinstance(ext, dict) else None
    return Payer.model_validate(found) if isinstance(found, dict) else None


async def is_funded(
    session: AsyncSession, *, tenant_id: uuid.UUID, payer: Payer, markup: Decimal, now: datetime
) -> bool:
    """Whether the workspace has credits left and the payer allowance left, as a long job
    is checked before each step."""
    request = SpendRequest(
        tenant_id=tenant_id, platform_user_id=payer.platform_user_id, platform=payer.platform,
        channel_id=None, agent_id=None,
    )  # fmt: skip
    block = await spend_gate(
        session, request=request, markup=markup, now=now, checks=AFTER_QUEUE_CHECKS
    )
    return block is None


async def debit_sandbox(
    session: AsyncSession, *, item_id: uuid.UUID, attempt: int, usd: float
) -> None:
    """Debit the item's sandbox time so far (`usd`, billed) on its channel, less what this
    attempt has debited already: each heartbeat adds the time since the last one. The item's
    row lock orders a heartbeat and the settle, so neither debit is lost."""
    channel, prefix = item_channel(item_id), f"eval-sandbox:{item_id}:{attempt}:"
    await eval_runs.lock_item(session, item_id=item_id)
    done = await tenant_ledger.list_channel_entries(
        session, tenant_id=EVAL_TENANT_ID, channel_id=channel, key_prefix=prefix
    )
    due = Decimal(str(usd)).quantize(Decimal("0.000001")) + sum(r.delta_usd for r in done)
    if due > 0:
        await tenant_ledger.insert_entry(
            session, tenant_id=EVAL_TENANT_ID, delta_usd=-due, reason=SANDBOX_DEBIT,
            idempotency_key=f"{prefix}{len(done)}", channel_id=channel,
        )  # fmt: skip


async def bill_item(sessions: async_sessionmaker[AsyncSession], item_id: uuid.UUID) -> None:
    """Copy what the item has spent so far to its workspace, in one transaction. Idempotent,
    and safe while it still spends: only what has no offset yet is copied."""
    async with sessions.begin() as session:
        item = await eval_runs.get_item(session, item_id=item_id)
        run = item and await store.run_by_id(session, item.run_id)
        if item is None or run is None:
            # Its run or workspace is gone: the eval tenant absorbs the spend, once.
            await tenant_ledger.settle_channel(
                session, tenant_id=EVAL_TENANT_ID, channel_id=item_channel(item_id),
                reason=EVAL_UNBILLED, key_prefix=f"{_UNBILLED}{item_id}:",
            )  # fmt: skip
            log.warning("eval_billing.unbilled", item_id=str(item_id))
            return
        payer = run_payer(run.document)
        await tenant_ledger.copy_channel_entries(
            session, tenant_id=EVAL_TENANT_ID, channel_id=item_channel(item_id),
            to_tenant_id=item.tenant_id, copy_prefix=_COPY, offset_prefix=_OFFSET,
            offset_reason=EVAL_REBILLED,
        )  # fmt: skip
        await usage_events.copy_channel_events(
            session, tenant_id=EVAL_TENANT_ID, channel_id=item_channel(item_id),
            to_tenant_id=item.tenant_id,
            platform_user_id=payer and payer.platform_user_id, prefix=_COPY,
        )  # fmt: skip


async def bill_unsettled(sessions: async_sessionmaker[AsyncSession]) -> None:
    """Bill every item whose channel the eval tenant still holds money on: spend recorded
    after its item settled, or by a worker that was lost."""
    async with sessions() as session:
        channels = await tenant_ledger.unsettled_channels(session, tenant_id=EVAL_TENANT_ID)
    for channel in channels:
        if (item_id := item_of_channel(channel)) is None:
            continue
        try:
            await bill_item(sessions, item_id)
        except Exception as exc:  # one channel failing leaves the others billed
            log.error("eval_billing.bill_failed", channel=channel, error=type(exc).__name__)
