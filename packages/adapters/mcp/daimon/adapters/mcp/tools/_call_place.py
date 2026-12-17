"""The one place a tool asks where its call is and for whom (`daimon.core.call_place`).

Built only from what Daimon signed or wrote: the caller's credential and the turn record
of the session that calls. A tool's arguments never name its place. What cannot be proven
is `CallPlace.unknown`, which opens nothing.
"""

from __future__ import annotations

from datetime import UTC, datetime

from daimon.adapters.mcp.auth.resolver import AuthIdentity, token_channel_id
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._channel_policy import get_session_turn_origin
from daimon.core.call_place import CallPlace, of_bound_key, of_personal, of_routine, of_turn
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.routine_approval import revision_now
from daimon.core.stores.domain import TurnOriginRow
from daimon.core.stores.identity import find_platform_principal
from daimon.core.stores.lead_intake import fire_revision
from daimon.core.stores.routines import get_routine
from daimon.core.stores.tenants import get_tenant
from daimon.core.stores.turn_origins import get_session_origin


async def call_place(runtime: McpRuntime, auth: AuthIdentity) -> CallPlace:
    """Where this call is and whom it is for, or `unknown`."""
    held = auth.hold.channel_id if auth.hold is not None else None
    unknown = CallPlace.unknown(auth.tenant_id, auth.platform or "", held=held)
    if auth.routine_id is not None:
        return await _routine_place(runtime, auth, unknown)
    origin = await get_session_turn_origin(runtime, auth) or await _web_origin(runtime, auth)
    if origin is not None:
        return of_turn(
            origin,
            person=auth.requester_account_id or origin.account_id,
            asker_user_id=None if origin.platform == "web" else auth.platform_user_id,
            held=held,
        )
    bound = token_channel_id(auth)
    if bound is not None and auth.token_kind == "agent" and not auth.is_chat_execution:
        return of_bound_key(
            auth.tenant_id, platform=auth.platform or "", person=auth.account_id, room=bound,
            held=held,
        )  # fmt: skip
    if _personal(auth):
        return of_personal(auth.tenant_id, person=auth.account_id)
    # Any other credential (a turn or run whose record is gone, an older chat or watch
    # credential with no session, a Slack turn's, an operator's) proves no place.
    return unknown


def _personal(auth: AuthIdentity) -> bool:
    """The credential is one person's own, and nobody else reads what it gets: a registered
    personal CLI key with no execution binding (`AuthIdentity.is_personal_user`), or the
    hub's own sign-in with the person's platform login. Never by elimination."""
    hub = auth.signed_in_person and auth.hold is None and not auth.client
    return auth.is_personal_user or hub


async def _routine_place(runtime: McpRuntime, auth: AuthIdentity, unknown: CallPlace) -> CallPlace:
    """A routine's fire, for the owner and destination it started with while it is live.
    An edit since it began (another owner, room, prompt or agent) places it nowhere."""
    assert auth.routine_id is not None
    if auth.execution_id is None:
        return unknown
    async with runtime.session_factory() as session:
        started = await fire_revision(
            session, auth.tenant_id, auth.routine_id, auth.execution_id, now=datetime.now(UTC)
        )
        row = await get_routine(session, auth.routine_id, tenant_id=auth.tenant_id)
        if started is None or row is None or await revision_now(session, row) != started:
            return unknown
        platform = auth.platform
        if platform is None:
            tenant = await get_tenant(session, auth.tenant_id)
            platform = tenant.platform if tenant is not None else None
        if platform is None:
            return unknown
        owner = (
            await find_platform_principal(
                session,
                tenant_id=auth.tenant_id,
                platform=platform,
                external_id=row.created_by_user_id,
            )
            if row.created_by_user_id
            else None
        )
    return of_routine(
        row, platform=platform, owner=owner.account_id if owner else None, held=unknown.held
    )


async def _web_origin(runtime: McpRuntime, auth: AuthIdentity) -> TurnOriginRow | None:
    """A web app turn: its record says `web`, the credential its person's chat app."""
    if auth.chat_agent_id is None or auth.chat_session_id is None:
        return None
    async with runtime.session_factory() as session:
        origin = await get_session_origin(
            session,
            tenant_id=auth.tenant_id,
            account_id=auth.requester_account_id or auth.account_id,
            platform="web",
            chat_session_id=auth.chat_session_id,
            now=datetime.now(UTC),
        )
    if origin is None or auth.chat_agent_id != derive_agent_uuid(
        tenant_id=origin.tenant_id, ma_agent_id=origin.responder_ma_agent_id
    ):
        return None
    if auth.hold is not None and not auth.hold.contains(
        origin.thread_id or origin.parent_channel_id, origin.parent_channel_id
    ):
        return None
    return origin


__all__ = ["call_place"]
