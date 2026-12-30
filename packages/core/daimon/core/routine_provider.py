"""The provider an unattended turn at a place runs on (a routine fire, an agent step), read
from local facts only."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING

from daimon.core.channel_backend import (
    agent_native_choice,
    channel_ref,
    current_backend,
    kept_thread_backend,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.routine_delivery import delivery_target
from daimon.core.rule_views import routine_destination_channel
from daimon.core.stores import mux_state
from daimon.core.stores.domain import AgentBackendRevision
from daimon.core.stores.turn_origins import read_execution_origin
from mux.contracts.config import DEFAULT_BACKEND, ConfigRevision
from mux.contracts.ids import Provider
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.fire.subject import RoutineFacts, Subject
    from daimon.core.mcp_auth import SessionCredential


def routine_uses_dm_fire(row: RoutineFacts) -> bool:
    """The scheduler's DM/private branch, which ignores its budget channel's pin."""
    return row.destination_kind == "dm" or row.private


@dataclass(frozen=True)
class PlaceResolution:
    provider: Provider
    revision: ConfigRevision | AgentBackendRevision | None


async def _agent_resolution(session: AsyncSession, row: RoutineFacts) -> PlaceResolution:
    provider, revision = await agent_native_choice(
        session, tenant_id=row.tenant_id, agent_id=row.agent_id, agent_name=row.agent_name
    )
    return PlaceResolution(provider or DEFAULT_BACKEND, revision)


async def routine_fire_provider(
    session: AsyncSession,
    row: RoutineFacts,
    *,
    platform: str,
    home: str | None = None,
) -> Provider:
    """Resolve the actual fire path's provider, including a fresh DM scope."""
    if routine_uses_dm_fire(row):
        return (await _agent_resolution(session, row)).provider
    return await place_provider(session, row, platform=platform, home=home)


async def routine_fire_resolution(
    session: AsyncSession, row: RoutineFacts, *, platform: str, home: str | None = None
) -> PlaceResolution:
    """The provider fire uses and the saved revision when its route exposes one."""
    if routine_uses_dm_fire(row):
        return await _agent_resolution(session, row)
    return await place_resolution(session, row, platform=platform, home=home)


async def place_provider(
    session: AsyncSession, row: RoutineFacts, *, platform: str, home: str | None = None
) -> Provider:
    return (await place_resolution(session, row, platform=platform, home=home)).provider


async def place_resolution(
    session: AsyncSession, row: RoutineFacts, *, platform: str, home: str | None = None
) -> PlaceResolution:
    """The place's thread's retained provider, else its channel's, else its agent's.

    A routine's place is its destination, else its channel; an agent step's its `at`, else
    `home`, its workflow's home channel. Read where
    admission admits the fire (`provider_routine.admit_provider_routine`): the
    destination's channel, else the one it was made in. A thread that kept Claude stays on
    it. The scheduler routes the fire by it and a sandbox opt-in pins it, so a change of
    provider needs a new opt-in.
    """
    channel = routine_destination_channel(row) or row.channel_id or home
    thread_id = routine_thread_id(row, platform=platform)
    if channel is None:
        provider = None
    elif thread_id is not None and (
        kept := await kept_thread_backend(
            session,
            tenant_id=row.tenant_id,
            platform=platform,
            channel_id=channel,
            thread_id=thread_id,
            caller_id=row.created_by_user_id,
            # A revision the thread kept for another agent is not this routine's, as in admission.
            agent_id=derive_agent_uuid(tenant_id=row.tenant_id, ma_agent_id=row.agent_id)
            if row.agent_id
            else None,
        )
    ):
        return PlaceResolution(kept, None)
    else:
        place = channel_ref(row.tenant_id, platform, channel)
        pinned = await current_backend(session, place)
        # A cleared pin configures nothing, as admission reads it.
        cleared = pinned is not None and (
            await mux_state.config_origin(session, place, pinned.local) == "channel_clear"
        )
        if pinned is not None and not cleared:
            return PlaceResolution(pinned.backend, pinned)
        provider = None
    if provider is None:
        return await _agent_resolution(session, row)
    return PlaceResolution(provider, None)


async def live_turn_ends(
    session: AsyncSession, credential: SessionCredential, subject: Subject, *, scope_id: str
) -> datetime | None:
    """When the turn on OpenAI or Gemini behind an unattended run's credential ends. None
    unless it is that run's own live turn, in its own scope (`scope_id`) with read-only
    memory, and the run still belongs on that provider."""
    origin = await read_execution_origin(
        session,
        tenant_id=credential.tenant_id,
        account_id=credential.account_id,
        grant=credential.grant,
        lock="none",
    )
    if (
        isinstance(origin, str)
        or origin.attended
        or origin.helper_of is not None
        or origin.memory_read_only is not True
        or origin.thread_id != scope_id
    ):
        return None
    facts = replace(
        subject, agent_id=origin.responder_ma_agent_id, agent_name=origin.responder_name
    )
    provider = await place_provider(
        session, facts, platform=origin.platform, home=subject.home_channel_id
    )
    return origin.expires_at if provider == credential.provider else None


def routine_thread_id(row: RoutineFacts, *, platform: str) -> str | None:
    """A thread destination's own thread id (Slack's thread ts), else None."""
    if row.destination_kind != "thread":
        return None
    target = delivery_target(row, platform=platform)
    return target.thread_ts if platform == "slack" and target is not None else row.destination_id
