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
type Send = Callable[[UUID, str, str, str, str], Awaitable[tuple[str, str | None]]]
type Clock = Callable[[], datetime]


async def poll_named_holds_once(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    send: Send,
    *,
    clock: Clock = lambda: datetime.now(UTC),
    retry_after: timedelta = timedelta(minutes=1),
) -> int:
    sent = 0
    dm_allowed: dict[UUID, bool] = {}
    for tenant, digest, person in await data.due(sessions, clock()):
        try:
            if tenant not in dm_allowed:
                async with sessions() as session:
                    dm_allowed[tenant] = await dm_enabled(session, tenant_id=tenant)
            if not dm_allowed[tenant]:
                continue
            item = await data.claim(sessions, tenant, digest, person, clock(), retry_after)
            if item is None:
                continue
            try:
                link_data = json.loads(decrypt_token(fernet, item.sealed_link))
                url = (
                    f"https://mail.google.com/mail/u/{link_data['mailbox']}"
                    f"/#all/{link_data['message_id']}"
                )
                async with asyncio.timeout(30):
                    state, reason = await send(
                        item.tenant_id, item.guild_id, person, url, item.nonce
                    )
            except Exception as exc:
                log.warning("lead_named_hold.delivery_error", err_type=type(exc).__name__)
                state, reason = "retry", None
            await data.settle(sessions, item, state, reason, clock())
            sent += state == "sent"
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
                sessions, fernet, send, clock=clock, retry_after=retry_after
            )
        except Exception as exc:
            log.warning("lead_named_hold.poll_failed", err_type=type(exc).__name__)
        await asyncio.sleep(interval_s)
