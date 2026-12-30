"""End the provider sessions of a turn's copies and temporary helpers once the turn is over.

Their conversations end with the turn (`helper_thread_key`), so nothing continues their
sessions. Each is ended the way a replaced thread session is: archived on Claude, deleted with
its keys file on OpenAI (`retire_session`). Claude refuses to archive a session that still runs,
so that one is interrupted first and archived at a later try. OpenAI may report a turn's usage
late, and only from the session, so it goes once that usage is final. Gemini and the self-hosted
harness have no session to end: both refuse to archive and to delete one.

It runs after the turn, in this process, and tries again while it fails. A session left open
when the process ends, or whose usage never came, costs only storage.
"""

from __future__ import annotations

import uuid
from datetime import datetime

import anthropic
from daimon.core.ma import interrupt_orphaned_session
from daimon.core.session_ports_compat import (
    archive_session_record,
    retrieve_session_record,
    session_scope,
)
from daimon.core.stores.access_policy import lock_access_policy
from daimon.core.stores.mux_state import PostgresStateStore, usage_is_final
from daimon.core.stores.thread_session_lineage import mark_retired
from daimon.core.stores.thread_sessions import get_live_thread_session
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.openai_late_usage import DELAYS_S, LateUsage
from daimon.core.turn.prepare import PreparedTurn, admitted_session_scope
from daimon.core.turn.replace_binding import retire_session
from daimon.core.turn.runtimes import hosted_backend
from mux.contracts.ids import ThreadRef
from mux.profiles import MANAGED_AGENTS, PERSISTENT_WORKSPACE
from mux.state.lease import Slot

#: The process's sessions to end, each tried at once, then again as late usage is.
HELPER_SESSIONS = LateUsage(name="helper_session", delays_s=(0.0, *DELAYS_S))


def end_later(
    deps: TurnDeps, prepared: PreparedTurn, *, tenant_id: uuid.UUID, platform: str, thread_key: str
) -> None:
    """End the session a helper's conversation is on, in the background; never waits."""

    async def end(_: datetime) -> bool:
        return await _end(
            deps, prepared, tenant_id=tenant_id, platform=platform, thread_key=thread_key
        )

    HELPER_SESSIONS.defer(thread_key, end)


async def _end(
    deps: TurnDeps, prepared: PreparedTurn, *, tenant_id: uuid.UUID, platform: str, thread_key: str
) -> bool:
    """True once there is nothing left to end. The conversation's session is looked up, as a
    replaced one is not the one `prepared` names."""
    admission = prepared.admission
    revision = admission.backend_revision
    if revision is None or revision.profile == MANAGED_AGENTS.profile_id:
        async with deps.sessionmaker() as session:
            row = await get_live_thread_session(
                session,
                tenant_id=tenant_id,
                platform=platform,
                thread_id=thread_key,
                account_id=prepared.session_account_id,
            )
        # A turn that ran out of time leaves its session without a live row.
        ended = prepared.ma_session_id if row is None else row.ma_session_id
        scope = session_scope(
            tenant_id=tenant_id,
            account_id=prepared.session_account_id,
            call_site="helper_sessions",
        )
        try:
            await archive_session_record(deps.anthropic, ended, scope=scope)
        except anthropic.NotFoundError:
            pass
        except anthropic.APIStatusError:
            # Claude keeps a session whose Stop never arrived, and bills its work nobody waits for.
            record = await retrieve_session_record(deps.anthropic, ended, scope=scope)
            if record.status == "running":
                await interrupt_orphaned_session(deps.anthropic, session_id=ended, scope=scope)
            raise
        if row is None:
            return True
        async with deps.sessionmaker.begin() as session:
            await lock_access_policy(session, tenant_id=tenant_id)
            await mark_retired(session, id=row.id)
        return True
    if revision.backend != PERSISTENT_WORKSPACE.provider:
        return True
    hosted = hosted_backend(revision.profile)
    assert hosted is not None and hosted.reader is not None, "OpenAI reads its sessions"
    assert prepared.runtime is not None, "a hosted turn keeps its runtime"
    scope = admitted_session_scope(
        admission,
        tenant_id=tenant_id,
        session_id=prepared.ma_session_id,
        prepared=prepared._scope,  # pyright: ignore[reportPrivateUsage]
    )
    store = deps.state_store or PostgresStateStore(deps.sessionmaker)
    binding = await store.get_binding(
        Slot(
            thread=ThreadRef(channel=revision.channel, thread_id=thread_key),
            account_id=None if admission.shared_owner is not None else scope.account_id,
        )
    )
    if binding is None:
        return True
    async with deps.sessionmaker() as session:
        if not await usage_is_final(session, binding_id=binding.id):
            return False
    old = hosted.reader(prepared.runtime, revision, scope, binding, store)
    await retire_session(
        scope, old.backend, old.ref, binding.native_refs, key=f"helper-end:{binding.id}"
    )
    return True
