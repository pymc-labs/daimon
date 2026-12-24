"""The line an agent's list of connections ends with while its session holds company data."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final

from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.core.door_comparison import installed_door_registration
from daimon.core.door_registration import eligible_door_registrations
from daimon.core.door_selection import door_declaration
from daimon.core.stores.domain import HostedReceiverOriginRow
from daimon.core.stores.thread_sessions import get_live_thread_session, thread_id_for_chat_grant
from daimon.core.stores.turn_origins import get_session_origin

AGENT_NOTE: Final = "Company data: use its own tools, already in this conversation."


async def agent_note(runtime: McpRuntime, auth: AuthIdentity) -> str | None:
    """`AGENT_NOTE` while the session that calls holds a receiver the operator still has: a
    Claude session by what it was created with, a hosted one by what its turn was given."""
    settings, grant = runtime.settings, auth.chat_session_id
    if grant is None or not (registrations := eligible_door_registrations(settings)):
        return None
    async with runtime.session_factory() as db:
        thread_id = await thread_id_for_chat_grant(
            db, tenant_id=auth.tenant_id, account_id=auth.account_id, grant=grant
        )
        if thread_id is not None:
            live = await get_live_thread_session(
                db,
                tenant_id=auth.tenant_id,
                platform="discord",
                thread_id=thread_id,
                account_id=auth.account_id,
            )
            held = None if live is None else live.effective_config
            if held is None or held.chat_session_id != grant:
                return None
            for registration in registrations:
                declared = door_declaration(settings, registration)
                if declared is None or held.agent_name not in declared.agents:
                    continue  # The operator took the agent off it, so its calls are refused.
                if installed_door_registration(settings, held, registration) is not None:
                    return AGENT_NOTE
            return None
        origin = await get_session_origin(
            db,
            tenant_id=auth.tenant_id,
            account_id=auth.requester_account_id or auth.account_id,
            platform=None,
            chat_session_id=grant,
            now=datetime.now(UTC),
            include_hosted_receivers=True,
        )
    if not isinstance(origin, HostedReceiverOriginRow):
        return None
    names = {r.name for r in registrations}
    return AGENT_NOTE if names.intersection(origin.hosted_receivers or ()) else None


__all__ = ["AGENT_NOTE", "agent_note"]
