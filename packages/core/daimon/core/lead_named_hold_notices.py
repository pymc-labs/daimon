"""Send only a mailbox link to the people captured with a named held mail."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import Final, cast
from uuid import UUID

import structlog
from cryptography.fernet import MultiFernet
from daimon.core.github_credentials import decrypt_token
from daimon.core.stores import lead_named_holds as data
from daimon.core.stores.direct_messages import dm_enabled
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

log = structlog.get_logger()
POLL_INTERVAL_S: Final = 60.0
type Attempt = Callable[[str, str, Callable[[], bool]], Awaitable[tuple[data.Outcome, str | None]]]
type Prepare = Callable[[UUID, str, str], Awaitable[Attempt | tuple[data.Outcome, str | None]]]
type Clock = Callable[[], datetime]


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
    for tenant, digest, person in await data.due(sessions, clock()):
        if should_stop():
            break
        try:
            async with sessions() as session:
                if not await dm_enabled(session, tenant_id=tenant):
                    continue
            item = await data.claim(sessions, tenant, digest, person, clock(), retry_after)
            if item is None:
                continue
            state = data.Outcome.RETRY
            reason: str | None = None
            entered = False
            try:
                if should_stop():
                    state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
                else:
                    link_data = json.loads(decrypt_token(fernet, item.sealed_link))
                    url = (
                        f"https://mail.google.com/mail/u/{link_data['mailbox']}"
                        f"/#all/{link_data['message_id']}"
                    )
                    # Opening a channel sends no card. Erasure may finish here.
                    prepared = await send(item.tenant_id, item.guild_id, person)
                    if isinstance(prepared, tuple):
                        state, reason = cast(tuple[data.Outcome, str | None], prepared)
                        if should_stop():
                            state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
                            reason = None
                    elif should_stop():
                        state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
                    elif not await data.ready_for_send(sessions, item, clock()):
                        state = data.OUTCOME_BY_CONDITION[data.Condition.NO_LONGER_ELIGIBLE]
                    elif should_stop():
                        state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
                    elif not await data.mark_send_prepared(sessions, item, clock()):
                        state = data.OUTCOME_BY_CONDITION[data.Condition.NO_LONGER_ELIGIBLE]
                    elif should_stop():
                        state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
                    elif not await data.enter_send(sessions, item, clock()):
                        state = data.OUTCOME_BY_CONDITION[data.Condition.NO_LONGER_ELIGIBLE]
                    else:
                        entered = True
                        # The row and workspace were read without a lock just
                        # before this one call. A concurrent erasure may finish
                        # after the read; settlement will not restore its row.
                        state, reason = await prepared(url, item.nonce, lambda: not should_stop())
            except Exception as exc:
                log.warning("lead_named_hold.delivery_error", err_type=type(exc).__name__)
                if should_stop() and not entered:
                    state = data.OUTCOME_BY_CONDITION[data.Condition.WORKER_STOPPING]
            await data.settle(sessions, item, state, reason, clock())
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
    stop_event: asyncio.Event,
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
        with suppress(TimeoutError):
            # Only the idle wait has a deadline. An in-flight send and its
            # settlement keep running until their claim owner finishes.
            await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
        if stop_event.is_set():
            break
