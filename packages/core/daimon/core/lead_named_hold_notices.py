"""Send only a mailbox link to the people captured with a named held mail."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Final
from uuid import UUID

import structlog
from cryptography.fernet import MultiFernet
from daimon.core.github_credentials import decrypt_token
from daimon.core.stores import lead_named_holds as data
from daimon.core.stores.direct_messages import dm_enabled
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()
POLL_INTERVAL_S: Final = 60.0
type Send = Callable[
    [UUID, str, str, str, str, Callable[[], bool]], Awaitable[tuple[data.Outcome, str | None]]
]
type Clock = Callable[[], datetime]


def poll_interval(retry_seconds: int) -> float:
    """A configured short retry cannot be hidden behind the normal poll cadence."""
    return min(POLL_INTERVAL_S, float(retry_seconds))


async def poll_named_holds_once(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: Send,
    *,
    clock: Clock = lambda: datetime.now(UTC),
    retry_after: timedelta = timedelta(minutes=1),
    should_stop: Callable[[], bool] = lambda: False,
) -> int:
    sent = 0
    dm_allowed: dict[UUID, bool] = {}
    for tenant, digest, person in await data.due(sessions, clock()):
        if should_stop():
            break
        try:
            if tenant not in dm_allowed:
                async with sessions() as session:
                    dm_allowed[tenant] = await dm_enabled(session, tenant_id=tenant)
            if not dm_allowed[tenant]:
                continue
            item = await data.claim(sessions, tenant, digest, person, clock(), retry_after)
            if item is None:
                continue
            if should_stop():
                await data.settle(
                    sessions,
                    item,
                    data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING],
                    None,
                    clock(),
                )
                break
            try:
                link_data = json.loads(decrypt_token(fernet, item.sealed_link))
                url = (
                    f"https://mail.google.com/mail/u/{link_data['mailbox']}"
                    f"/#all/{link_data['message_id']}"
                )
                # Erasure takes this same row lock. Keep it through the bounded
                # Discord call, as the existing request-expiry sender does.
                async with asyncio.timeout(30), sessions() as session, session.begin():
                    row = await data.lock_for_send(session, item, clock())
                    if row is None:
                        continue

                    def permitted(
                        locked: data.LeadNamedHold = row, recipient: str = person
                    ) -> bool:
                        delivery = locked.deliveries.get(recipient, {})
                        return not should_stop() and data.may_send(
                            locked, recipient, clock(), int(delivery.get("attempts", 0))
                        )

                    if not permitted():
                        state, reason = (
                            data.OUTCOME_BY_CONDITION[data.Condition.NO_LONGER_ELIGIBLE],
                            None,
                        )
                    else:
                        try:
                            state, reason = await send(
                                item.tenant_id, item.guild_id, person, url, item.nonce, permitted
                            )
                        except Exception as exc:
                            log.warning(
                                "lead_named_hold.delivery_error", err_type=type(exc).__name__
                            )
                            state, reason = (
                                data.OUTCOME_BY_CONDITION[data.Condition.TEMPORARY_FAILURE],
                                None,
                            )
                    data.settle_locked(row, item, state, reason, clock())
            except Exception as exc:
                log.warning("lead_named_hold.delivery_error", err_type=type(exc).__name__)
                # A timed-out transaction rolls back; its durable claim is
                # recovered after STALE, within the platform's nonce window.
                continue
            sent += state == data.Outcome.SENT
        except Exception as exc:
            log.warning("lead_named_hold.poll_item_failed", err_type=type(exc).__name__)
    return sent


async def run_named_hold_poller(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: Send,
    *,
    should_stop: Callable[[], bool],
    interval_s: float = POLL_INTERVAL_S,
    retry_after: timedelta = timedelta(minutes=1),
    clock: Clock = lambda: datetime.now(UTC),
) -> None:
    while not should_stop():
        try:
            await poll_named_holds_once(
                sessions,
                fernet,
                send,
                clock=clock,
                retry_after=retry_after,
                should_stop=should_stop,
            )
        except Exception as exc:
            log.warning("lead_named_hold.poll_failed", err_type=type(exc).__name__)
        if should_stop():
            break
        await asyncio.sleep(interval_s)
