"""Who a relayed call comes from: the records a session's relay credential is bound to.

The identity relay (`daimon.adapters.mcp.identity_relay`) authenticates a session's relay
credential and signs who is calling. These readers say which turn, routine run or wake the
credential's binding (`mcp_identity.RelayBinding`) names now. Each opens its own database
sessions and only reads. Expiries are judged at the `now` the caller passes, except a
routine fire's, which `stores.lead_intake.execution_is_active` judges at the current time
once it has read the fire.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from datetime import datetime

from daimon.core.access_policy import CHANNEL_SCOPE_PREFIX, DM_SCOPE_PREFIX
from daimon.core.errors import WatchFeatureUnreadable
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import (
    DM_ROUTINE_DESTINATION,
    RelayBinding,
    matching_turn,
    routine_destination_key,
)
from daimon.core.signed_room import SignedRoom, routine_room
from daimon.core.stores import watches
from daimon.core.stores.domain import (
    ContinuationReason,
    RoutineRow,
    TaskContinuationRow,
    TurnOriginRow,
)
from daimon.core.stores.lead_intake import execution_is_active
from daimon.core.stores.routines import get_routine
from daimon.core.stores.task_continuations import get_running_wake_row
from daimon.core.stores.thread_sessions import get_thread_session_by_id
from daimon.core.stores.turn_origins import get_session_origin, list_active_origins
from daimon.core.turn_origin import origin_place
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@dataclass(frozen=True)
class SessionTurn:
    #: The person's turn the calling session runs now, or None.
    origin: TurnOriginRow | None = None
    #: Whether it was found through the credential's own grant.
    granted: bool = False
    #: Whether the session's row, or with a grant the turn holding it, is not written yet.
    pending: bool = False


async def session_turn(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_id: uuid.UUID,
    platform: str,
    now: datetime,
) -> SessionTurn:
    """The person's turn the calling session is running now, if any.

    The binding names the session's `thread_sessions` row. With the session's
    execution grant, the turn is the one holding it now (`bind_origin_session`),
    so each call names the turn that made it, beside a queued turn or after the
    row was replaced. Without one (a session with no grant) a turn counts only
    while that row is the caller's live session and runs one turn in its thread.

    It is pending while that row is missing, or with a grant while no turn holds it:
    the session was made for a turn that is not written yet, or has let it go.
    """
    if binding.session_key is None:
        return SessionTurn()
    async with sessionmaker() as session:
        row = await get_thread_session_by_id(session, id=binding.session_key)
        if row is None:
            return SessionTurn(pending=True)
        if (row.tenant_id, row.account_id, row.platform) != (tenant_id, account_id, platform):
            return SessionTurn()
        if binding.grant is not None:
            held = await get_session_origin(
                session,
                tenant_id=tenant_id,
                account_id=account_id,
                platform=platform,
                chat_session_id=binding.grant,
                now=now,
            )
            if held is None:
                return SessionTurn(pending=True)
            origins = [held]
        elif row.status != "live":
            return SessionTurn()
        else:
            origins = await list_active_origins(
                session, tenant_id=tenant_id, account_id=account_id, platform=platform, now=now
            )
    turn = matching_turn(origins, tenant_id=tenant_id, agent_id=agent_id, thread_id=row.thread_id)
    return SessionTurn(turn, granted=turn is not None and binding.grant is not None)


def is_live_person_turn(origin: TurnOriginRow, *, now: datetime) -> bool:
    """Whether `origin` is a person's own turn still running: started by their message,
    not a helper's, and not expired. It proves the turn runs, not how old its message is."""
    return (
        origin.human_invocation is True
        and bool(origin.platform_message_id)
        and origin.helper_of is None
        and origin.expires_at > now
    )


async def thread_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> tuple[ContinuationReason, str, SignedRoom] | None:
    """The reason, thread and room kind of the queued continuation `origin` runs, or None.

    A wake's turn takes its claim's owner as its origin id (`turn_origin.wake_turn`), so
    the row is found from the turn alone: claimed by that owner, started and inside its
    lease, for this workspace, platform, requester and agent. Its origin and signed channel
    must be one thread under the row's parent: the row's own thread, or for a watch report
    the new thread its firing made (`stores.watches.watch_runs` rechecks the watch). A turn
    in the channel itself, a DM or channel scope and a helper find none. The room is judged
    as a routine posting there judges it (`routine_room`), never as the turn's own. Reads only.
    """
    thread = origin.thread_id
    if (
        origin.helper_of is not None
        or origin_place(origin) == "dm"
        or thread.startswith((DM_SCOPE_PREFIX, CHANNEL_SCOPE_PREFIX))
        or origin.platform_channel_id != thread
        or thread == origin.parent_channel_id
    ):
        return None
    async with sessionmaker() as session:
        row = await _running_wake(
            session, origin, tenant_id=tenant_id, account_id=account_id, person=person,
            platform=platform, now=now,
        )  # fmt: skip
        if row is None or row.parent_channel_id != origin.parent_channel_id:
            return None
        if row.thread_id != thread and not (
            row.reason == "watch_report"
            and (firing := await watches.get_firing(session, row.idempotency_key)) is not None
            and firing.delivery_thread_id == thread
            and await _watch_still_runs(session, row.model_copy(update={"thread_id": thread}), now)
        ):
            return None
    destination = {
        "place_type": "thread",
        "channel_id": thread,
        "parent_channel_id": row.parent_channel_id,
    }
    found = await routine_room(
        sessionmaker, tenant_id=tenant_id, platform=platform, destination=destination,
        person=person, now=now,
    )  # fmt: skip
    return None if found is None else (row.reason, found[0], found[1])


async def _running_wake(
    session: AsyncSession,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> TaskContinuationRow | None:
    """The wake row `origin`'s turn runs, in any thread, for this requester and agent."""
    row = await get_running_wake_row(
        session, tenant_id=tenant_id, platform=platform, thread_id=None,
        owner=origin.id.hex, now=now,
    )  # fmt: skip
    if (
        row is None
        or not row.requester_account_id == origin.account_id == account_id
        or row.requester_external_user_id != person
        or row.target_ma_agent_id != origin.responder_ma_agent_id
    ):
        return None
    return row


async def _watch_still_runs(session: AsyncSession, row: TaskContinuationRow, now: datetime) -> bool:
    """Whether the watch behind a report still runs it in the place `row` names. A watch
    whose feature cannot be read does not."""
    try:
        return await watches.watch_runs(session, row, now=now) is not None
    except WatchFeatureUnreadable:
        return False


async def is_dm_wake(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    person: str,
    platform: str,
    now: datetime,
) -> bool:
    """Whether `origin` is a watch report's live turn in its owner's fresh DM scope.

    The credential binds only its session, grant and the owner's DM, opened by the report
    before its turn. The turn holds that grant, is no person's and no helper's, and took
    its claim's owner as its id; that claim is a `watch_report` still running under its
    lease for this owner and agent, its watch still reports to the owner's DM
    (`stores.watches.watch_runs`), and the firing recorded this session as the one it runs on.
    """
    if (
        binding.dm_channel is None
        or binding.routine_id is not None
        or binding.session_key is None
        or origin.helper_of is not None
        or origin.human_invocation is not False
        or origin.attended
        or origin.platform != "discord"
        or not origin.thread_id.startswith(DM_SCOPE_PREFIX)
        or origin.parent_channel_id != origin.thread_id
        or origin.platform_channel_id is not None
        or origin.platform_message_id is not None
        or origin.expires_at <= now
    ):
        return False
    async with sessionmaker() as session:
        row = await _running_wake(
            session, origin, tenant_id=tenant_id, account_id=account_id, person=person,
            platform=platform, now=now,
        )  # fmt: skip
        if row is None or row.reason != "watch_report":
            return False
        firing = await watches.get_firing(session, row.idempotency_key)
        watch = None if firing is None else await watches.get_watch(session, firing.watch_id)
        mapping = await get_thread_session_by_id(session, id=binding.session_key)
        return (
            firing is not None
            and watch is not None
            and watch.delivery == "dm"
            and watch.owner_external_id == person
            and mapping is not None
            and firing.delivery_session_id == mapping.ma_session_id
            and await _watch_still_runs(session, row, now)
        )


async def routine_run(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    live: bool = False,
) -> RoutineRow | None:
    """The routine a scheduled run's credential names, or None.

    Only a routine of this tenant that runs this agent (by id) and is still owned by
    the user the run started for counts; a routine since deleted, handed to someone
    else or aimed at another agent names nobody. With `live`, also only while the fire
    the credential was minted in still runs (`routine_execution`): a finished, timed-out
    or cancelled run, or a credential that names no fire, names nobody.
    """
    if binding.routine_id is None or (live and binding.execution is None):
        return None
    async with sessionmaker() as session:
        row = await get_routine(session, binding.routine_id, tenant_id=tenant_id)
        if (
            row is None
            or not row.created_by_user_id
            or row.created_by_user_id != binding.owner
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) != agent_id
        ):
            return None
        if live:
            assert binding.execution is not None
            if not await execution_is_active(
                session, tenant_id, binding.routine_id, binding.execution
            ):
                return None
    return row


async def dm_routine_run(
    sessionmaker: async_sessionmaker[AsyncSession],
    binding: RelayBinding,
    origin: TurnOriginRow,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    person: str,
    now: datetime,
) -> RoutineRow | None:
    """The routine whose live fire posting to its owner's DM a call comes from, or None.

    `origin` is the turn holding the credential's own grant. It must be that routine's
    unattended turn in a fresh `dm:` scope: no person's message, not a helper's, not a
    watch's or timer's (they never reach the owner). The owner is the signed-in person,
    the credential's and the routine's, which still posts to that person's DM, runs this
    agent, is enabled and unedited since the fire began; and the fire is still running
    (`routine_execution`). Checked on every call, so a pause or an edit stops the next.
    """
    if (
        binding.execution is None
        or binding.revision is None
        or binding.dm_channel is None
        or binding.routine_id is None
        or binding.destination != DM_ROUTINE_DESTINATION
        or binding.owner != person
        or origin.helper_of is not None
        or origin.human_invocation is not False
        or origin.attended
        or not origin.own_dm_reach
        or origin.platform != "discord"
        or not origin.thread_id.startswith(DM_SCOPE_PREFIX)
        or origin.parent_channel_id != origin.thread_id
        or origin.platform_channel_id is not None
        or origin.platform_message_id is not None
        or origin.expires_at <= now
    ):
        return None
    async with sessionmaker() as session:
        row = await get_routine(session, binding.routine_id, tenant_id=tenant_id)
        if (
            row is None
            or not row.enabled
            or row.destination_kind != "dm"
            or not row.created_by_user_id == row.destination_id == person
            or routine_destination_key(row) != DM_ROUTINE_DESTINATION
            or derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id) != agent_id
            or row.updated_at != datetime.fromisoformat(binding.revision)
            or not await execution_is_active(
                session, tenant_id, binding.routine_id, binding.execution
            )
        ):
            return None
        return row
