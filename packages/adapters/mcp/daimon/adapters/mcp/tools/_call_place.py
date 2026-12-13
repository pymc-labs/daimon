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
from daimon.core.call_place import CallPlace, of_bound_key, of_personal, of_turn
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.space_reads import PlaceFor, Switch, routine_fire
from daimon.core.stores.domain import TurnOriginRow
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


def place_for(runtime: McpRuntime, auth: AuthIdentity) -> PlaceFor:
    """This call's place for a read by place (`daimon.core.space_reads`), worked out only
    when the workspace reads by place."""

    async def place() -> CallPlace:
        return await call_place(runtime, auth)

    return place


def switch_for(runtime: McpRuntime, auth: AuthIdentity) -> Switch:
    """The workspace's `spaces` switch for this request: the one the identity middleware
    read for it and set on its identity (`AuthIdentity.spaces`), so the backstop, the host
    call gate, session checks and every tool of one request read one value. An identity
    built outside a request (no middleware ran) reads its own, once, with the server's
    settings."""
    if auth.spaces is not None:
        return auth.spaces
    return Switch.read(
        runtime.session_factory,
        runtime.settings,
        tenant_id=auth.tenant_id,
        platform=auth.platform or None,
    )


def _personal(auth: AuthIdentity) -> bool:
    """The credential is one person's own, and nobody else reads what it gets: a registered
    personal CLI key with no execution binding (`AuthIdentity.is_personal_user`), or the
    hub's own sign-in with the person's platform login. Never by elimination."""
    hub = auth.signed_in_person and auth.hold is None and not auth.client
    return auth.is_personal_user or hub


async def _routine_place(runtime: McpRuntime, auth: AuthIdentity, unknown: CallPlace) -> CallPlace:
    """A routine's fire (`space_reads.routine_fire`), for the run that signed this call."""
    assert auth.routine_id is not None
    if auth.execution_id is None:
        return unknown
    async with runtime.session_factory() as session:
        return await routine_fire(
            session,
            tenant_id=auth.tenant_id,
            routine_id=auth.routine_id,
            execution_id=auth.execution_id,
            platform=auth.platform,
            held=unknown.held,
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


__all__ = ["call_place", "place_for", "switch_for"]
