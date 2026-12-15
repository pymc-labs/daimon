"""Drain the ephemeral Files-API TTL queue.

Files-API objects are uploaded as the transport for an agent's assembled
`.env`; the durable copy lives in the `agent_files` DB row. Once mounted, the
uploaded object is disposable. `enqueue_pending_file_delete` records each
upload with a `delete_after`; this sweeper deletes the due objects and clears
their rows.

Shell-only: lists due rows, calls `beta.files.delete` per object, then drops
the row after a successful delete. A 404 (object already gone — e.g. MA's own
server-side TTL beat us to it) is treated as success and the row is still
removed. Any other `anthropic.APIError` propagates per the architecture
error-propagation guideline; the row is left in place for the next sweep.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import functools
from secrets import token_hex

import anthropic
import structlog
from anthropic import AsyncAnthropic
from daimon.core.legacy_workspace import with_legacy_fallback
from daimon.core.mux_backend import managed_agents, platform_scope, resource_ref
from daimon.core.mux_compat import legacy_call
from daimon.core.stores.pending_file_deletes import (
    delete_pending_file_delete,
    list_due_pending_file_deletes,
)
from mux.drivers.anthropic import AnthropicManagedAgents
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

_log = structlog.get_logger(__name__)


async def sweep_pending_file_deletes(
    anthropic_client: AsyncAnthropic,
    session_factory: async_sessionmaker[AsyncSession],
    *,
    now: dt.datetime,
    legacy_anthropic: AsyncAnthropic | None = None,
) -> list[str]:
    """Delete due Files-API objects and clear their queue rows.

    Returns the file_ids successfully swept (deleted-or-already-gone). A
    non-404 `anthropic.APIError` propagates; the failing row stays queued so
    the next sweep retries it. A file the current key cannot find is deleted
    with `legacy_anthropic`, the previous Anthropic workspace's client, when set.
    """
    async with session_factory() as session:
        due = await list_due_pending_file_deletes(session, now=now)

    # The queue has no tenant partition: this existing cleanup spans every
    # tenant's disposable Files API uploads, never session creation/turn I/O.
    scope = platform_scope("Files API TTL cleanup spans all queued tenant uploads")
    backend = managed_agents(anthropic_client, scope=scope)
    legacy_backend = (
        managed_agents(legacy_anthropic, scope=scope) if legacy_anthropic is not None else None
    )

    async def delete(files: AnthropicManagedAgents, file_id: str) -> None:
        await legacy_call(
            files.artifacts.delete(
                scope, resource_ref(files, "file", file_id, scope=scope), key=token_hex(16)
            )
        )

    swept: list[str] = []
    for row in due:
        # A 404 from both workspaces (object already gone — e.g. MA's
        # server-side TTL beat us) is treated as success; we still drop the
        # row. Other APIError propagates.
        with contextlib.suppress(anthropic.NotFoundError):
            await with_legacy_fallback(
                backend, legacy_backend, functools.partial(delete, file_id=row.file_id)
            )
        async with session_factory() as session, session.begin():
            await delete_pending_file_delete(session, file_id=row.file_id)
        swept.append(row.file_id)
        _log.info("pending_file_sweeper.deleted", file_id=row.file_id)

    return swept
