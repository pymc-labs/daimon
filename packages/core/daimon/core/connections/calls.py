"""The record of a call to a connection: who, which connection and tool, and what became of it."""

from __future__ import annotations

from typing import Final, Literal

from daimon.core.connections.decide import Reason
from daimon.core.connections.model import Person
from daimon.core.stores.security_audit import append_event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

OPERATION: Final = "connection_call"
_TOOL_NAME_LIMIT: Final = 64

CallReason = Reason | Literal["failed"]
"""`ran`, a refusal code, or `failed`: the gate let it through and the server did not answer."""


async def record(
    sessions: async_sessionmaker[AsyncSession],
    person: Person,
    *,
    connection_key: str,
    tool: str | None,
    reason: CallReason,
) -> None:
    """Append one call to the security audit, in a transaction of its own. Never takes the
    call's arguments or result. `tool` is None for a read of skills or knowledge. A database
    failure is raised: the caller decides what an unrecorded call means."""
    outcome = "allowed" if reason == "ran" else "error" if reason == "failed" else "denied"
    async with sessions.begin() as session:
        await append_event(
            session,
            tenant_id=person.tenant_id,
            account_id=person.account_id,
            agent_id=None,
            platform=person.platform,
            platform_user_id=person.platform_user_id,
            tool_name=connection_key
            if tool is None
            else f"{connection_key}/{tool[:_TOOL_NAME_LIMIT]}",
            operation=OPERATION,
            outcome=outcome,
            reason=reason,
        )


__all__ = ["OPERATION", "CallReason", "record"]
