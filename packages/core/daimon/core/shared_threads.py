"""Opt-in shared threads: one provider session per thread, whoever writes in it.

A thread is shared only when its channel's backend configuration says
`thread_mode="shared"` and `DAIMON_TURN__CHANNEL_BACKENDS` is on (otherwise
admission carries no revision at all), it is new (nobody has a session in it
yet), and it is not a setup conversation or a DM. Everything else keeps
today's per-caller session; a channel that never shared decides it without
a read.

A shared thread's session row belongs to a synthetic owner derived from the
thread itself, never a person's account and never the sentinel the removed
legacy shared mode used, so no caller's private history (nor that legacy
mode's) can ever be selected for it. Its binding lives in the state store's
shared slot (`mux.state.lease.Slot` with no account), pinned to the
configuration revision it was bound under: a later configuration change
applies to new threads, while this one stays on its revision, and is refused
visibly if that revision can no longer run.

A shared workspace must not act as any one caller, so it is created with no
caller credentials (no personal vault, MCP identity or GitHub user grant)
and only agent-owned ones, so the agent must run in app mode. Every MCP
server somebody connected through their own OAuth sign-in is left off it.
Charges stay with each caller, as the turn recorder writes them by the
writer's platform user.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime

from daimon.core._models import (
    JournalSession,
    ProviderBindingSlot,
    ThreadSession,
)
from daimon.core._models import (
    ProviderBinding as StoredProviderBinding,
)
from daimon.core.channel_backend import BackendUnsupported, check_backend
from daimon.core.stores import mux_state
from mux.contracts.config import ConfigRevision
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import BindingConflict
from mux.profiles import MANAGED_AGENTS
from mux.state.lease import Slot
from mux.state.store import check_binding_successor
from sqlalchemy import String, and_, func, select, union
from sqlalchemy.ext.asyncio import AsyncSession

SHARED_OWNER_NAMESPACE = uuid.UUID("6f1c2f1e-7d0a-4b8e-9a51-3c9a2d5e8b41")
"""Namespace of shared-thread owners. Distinct from `uuid.NAMESPACE_URL`, which
the removed legacy shared mode used, so the two can never collide."""


@dataclass(frozen=True)
class SharedThread:
    """A thread whose turns share one session: its slot, owner and revision."""

    slot: Slot
    owner: uuid.UUID
    revision: ConfigRevision
    binding: ProviderBinding | None


def shared_slot(tenant_id: uuid.UUID, platform: str, channel_id: str, thread_id: str) -> Slot:
    channel = ChannelRef(tenant_id=str(tenant_id), platform=platform, channel_id=channel_id)
    return Slot(thread=ThreadRef(channel=channel, thread_id=thread_id))


def shared_owner(slot: Slot) -> uuid.UUID:
    """The session-row owner of a shared thread: a pure function of the thread."""
    channel = slot.thread.channel
    # JSON keeps the key injective: Teams ids contain ':' themselves.
    key = json.dumps(
        [channel.tenant_id, channel.platform, channel.channel_id, slot.thread.thread_id]
    )
    return uuid.uuid5(SHARED_OWNER_NAMESPACE, key)


async def bound_shared_owners(
    session: AsyncSession, *, tenant_id: uuid.UUID | None = None
) -> set[str]:
    """The owners of every shared thread that still has a binding slot."""
    keys = await mux_state.shared_thread_keys(session, tenant_id=tenant_id)
    return {str(shared_owner(shared_slot(*key))) for key in keys}


async def count_recent_shared_threads(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    since: datetime,
) -> int:
    """Count one recent shared conversation per platform, channel, and thread.

    Claude chat has thread rows. Other providers keep the current binding slot
    and journal, whose binding names the answering agent.
    """
    owners = await bound_shared_owners(session, tenant_id=tenant_id)
    claude = select(
        ThreadSession.platform.label("platform"),
        ThreadSession.channel_id.label("channel_id"),
        ThreadSession.thread_id.label("thread_id"),
    ).where(
        ThreadSession.tenant_id == tenant_id,
        ThreadSession.ma_agent_id == agent_id,
        ThreadSession.last_turn_at >= since,
        (ThreadSession.account_id.is_(None) | ThreadSession.account_id.cast(String).in_(owners)),
    )
    slot = ProviderBindingSlot
    binding = StoredProviderBinding
    provider = (
        select(
            slot.platform.label("platform"),
            slot.channel_id.label("channel_id"),
            slot.thread_id.label("thread_id"),
        )
        .join(
            binding,
            and_(binding.binding_id == slot.binding_id, binding.generation == slot.generation),
        )
        .join(JournalSession, JournalSession.binding_id == slot.binding_id)
        .where(
            slot.tenant_id == tenant_id,
            slot.account_id.is_(None),
            binding.provider != MANAGED_AGENTS.provider,
            binding.binding["native_refs"]["released"].astext.is_distinct_from("1"),
            JournalSession.session_id == binding.binding["native_refs"]["session"].astext,
            func.coalesce(
                binding.binding["native_refs"]["agent"].astext,
                binding.binding["native_refs"]["answers"].astext,
            )
            == agent_id,
            JournalSession.last_appended_at >= since,
        )
    )
    all_threads = union(claude, provider).subquery()
    return int(await session.scalar(select(func.count()).select_from(all_threads)) or 0)


def may_have_shared_binding(revision: ConfigRevision | None, *, ever_shared: bool) -> bool:
    """Whether a thread under `revision` can be shared, so its binding must be read.

    No revision (unconfigured, or the flag off) and a channel never configured
    to share read nothing. A channel shared before may have threads bound
    shared under an earlier revision, which stay shared.
    """
    if revision is None:
        return False
    return revision.thread_mode == "shared" or ever_shared


async def resolve_shared_thread(
    session: AsyncSession,
    revision: ConfigRevision | None,
    *,
    ever_shared: bool,
    tenant_id: uuid.UUID,
    platform: str,
    channel_id: str,
    thread_id: str,
    agent_id: uuid.UUID | None = None,
) -> SharedThread | None:
    """The thread's shared binding, or None when the thread runs per caller.

    A thread already bound shared keeps the revision it was bound under, unless
    that revision was made for another agent than `agent_id` (the thread was
    handed over): the new agent runs per caller under its own revision. One
    not yet bound is shared only if the channel's current revision says so
    and it is a new thread: one where someone already has a session (of any
    status) stays per caller, so configuring a channel to share never moves
    an existing conversation.
    Raises `BackendUnsupported` if the revision the thread runs under cannot
    run here.
    """
    if not may_have_shared_binding(revision, ever_shared=ever_shared):
        return None
    assert revision is not None
    slot = shared_slot(tenant_id, platform, channel_id, thread_id)
    owner = shared_owner(slot)
    binding = await mux_state.get_binding(session, slot)
    if binding is None:
        if revision.thread_mode != "shared":
            return None
        if await mux_state.thread_has_caller_sessions(
            session,
            tenant_id=tenant_id,
            platform=platform,
            thread_id=thread_id,
            except_account=owner,
        ):
            return None
        # The backend must share in this release, like a pinned revision below:
        # a host that runs per caller only is refused here, before dispatch,
        # never handed a shared owner it would have to reject itself.
        check_backend(revision)
        return SharedThread(slot=slot, owner=owner, revision=revision, binding=None)
    pinned = await mux_state.get_config_revision(
        session, slot.thread.channel, binding.config_revision
    )
    if pinned is None:
        raise BackendUnsupported(f"revision {binding.config_revision} of the thread is missing")
    if agent_id is not None:
        made_for = await mux_state.config_agent_id(
            session, slot.thread.channel, binding.config_revision
        )
        if made_for is not None and made_for != agent_id:
            return None
    check_backend(pinned)
    return SharedThread(slot=slot, owner=owner, revision=pinned, binding=binding)


async def record_shared_binding(
    session: AsyncSession, shared: SharedThread, *, ma_session_id: str
) -> ProviderBinding:
    """Bind the thread's shared slot to `ma_session_id`; a new generation if it changed.

    Idempotent: two first turns racing on a new thread prepare the same
    session (they share the owner's preparation lock), so the loser of the
    binding write finds that session bound and returns it. A conflict over a
    different session is a real one and raises `BindingConflict`.
    """
    current = await mux_state.get_binding(session, shared.slot)
    if current is not None and current.native_refs.get("session") == ma_session_id:
        return current
    binding = ProviderBinding(
        id=str(shared.owner),
        thread=shared.slot.thread,
        # The provider and profile of the revision the thread is pinned to.
        provider=shared.revision.backend,
        profile=shared.revision.profile,
        native_refs={"session": ma_session_id},
        generation=(current.generation if current else 0) + 1,
        config_revision=shared.revision.local,
        legacy_account_id=None,
    )
    expected = current.generation if current else 0
    check_binding_successor(current, binding, expected_generation=expected)
    try:
        return await mux_state.put_binding(session, binding, expected_generation=expected)
    except BindingConflict:
        winner = await mux_state.get_binding(session, shared.slot)
        if winner is not None and winner.native_refs.get("session") == ma_session_id:
            return winner
        raise
