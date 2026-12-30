"""Send only a mailbox link to the people captured with a named held mail."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Final, cast
from uuid import UUID

import structlog
from cryptography.fernet import MultiFernet
from daimon.core.erasure import PURGE_LOCK_TIMEOUT
from daimon.core.github_credentials import decrypt_token
from daimon.core.stores import lead_named_holds as data
from daimon.core.stores.direct_messages import dm_enabled
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()
POLL_INTERVAL_S: Final = 60.0
type Attempt = Callable[[str, str, Callable[[], bool]], Awaitable[tuple[data.Outcome, str | None]]]
type Prepare = Callable[[UUID, str, str], Awaitable[Attempt | tuple[data.Outcome, str | None]]]
type Clock = Callable[[], datetime]

# The erasure transaction waits at most PURGE_LOCK_TIMEOUT for this row. Keep
# our entire lock window below it, including transaction commit.
SEND_LOCK_BUDGET_S: Final = int(PURGE_LOCK_TIMEOUT.removesuffix("s")) / 2


def poll_interval(retry_seconds: int) -> float:
    """A configured short retry cannot be hidden behind the normal poll cadence."""
    return min(POLL_INTERVAL_S, float(retry_seconds))


async def poll_named_holds_once(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: Prepare,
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
            attempt_started = False
            try:
                link_data = json.loads(decrypt_token(fernet, item.sealed_link))
                url = (
                    f"https://mail.google.com/mail/u/{link_data['mailbox']}"
                    f"/#all/{link_data['message_id']}"
                )
                # Channel creation sends no link and may wait on the platform.
                # Erasure is free to commit while this preparation is paused.
                prepared = await send(item.tenant_id, item.guild_id, person)
                if isinstance(prepared, tuple):
                    state, reason = cast(tuple[data.Outcome, str | None], prepared)
                    await data.settle(sessions, item, state, reason, clock())
                    sent += state == data.Outcome.SENT
                    continue
                if should_stop():
                    await data.settle(sessions, item, data.Outcome.GIVE_BACK, None, clock())
                    break
                loop = asyncio.get_running_loop()
                async with asyncio.timeout_at(loop.time() + SEND_LOCK_BUDGET_S):
                    async with sessions() as session, session.begin():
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
                            remaining = (row.expires_at - clock()).total_seconds()
                            async with asyncio.timeout_at(
                                min(
                                    loop.time() + max(0, remaining),
                                    loop.time() + SEND_LOCK_BUDGET_S,
                                )
                            ):
                                attempt_started = True
                                state, reason = await prepared(url, item.nonce, permitted)
                        data.settle_locked(row, item, state, reason, clock())
            except asyncio.CancelledError:
                if not attempt_started:
                    # Shield the cleanup from this cancellation so a healthy
                    # worker can claim immediately without spending an attempt.
                    await asyncio.shield(
                        asyncio.create_task(
                            data.settle(sessions, item, data.Outcome.GIVE_BACK, None, clock())
                        )
                    )
                # An outbound request may already have left; stale recovery
                # retries it with the same nonce.
                raise
            except TimeoutError:
                # Only shutdown cancellation gives back a claim. A transport
                # timeout, including during channel opening, spends this retry.
                await data.settle(
                    sessions,
                    item,
                    data.OUTCOME_BY_CONDITION[data.Condition.UNCONFIRMED_TIMEOUT],
                    "Private message delivery could not be confirmed" if attempt_started else None,
                    clock(),
                )
                continue
            except Exception as exc:
                log.warning("lead_named_hold.delivery_error", err_type=type(exc).__name__)
                await data.settle(sessions, item, data.Outcome.RETRY, None, clock())
                continue
            sent += state == data.Outcome.SENT
        except Exception as exc:
            log.warning("lead_named_hold.poll_item_failed", err_type=type(exc).__name__)
    return sent


async def run_named_hold_poller(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: Prepare,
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
