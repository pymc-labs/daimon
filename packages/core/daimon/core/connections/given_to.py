"""The connections given to an agent: the one place outside the store that reads who has what."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import NamedTuple

from daimon.core.connections.model import tool_permission
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow, ConnectionToolRow
from sqlalchemy.ext.asyncio import AsyncSession


class GivenConnection(NamedTuple):
    """A connection given to an agent, which calls it `name`. `tools` says for each tool known
    by name whether it is on."""

    name: str
    connection: ConnectionRow
    tools: dict[str, bool]


def _on(conn: ConnectionRow, rows: Sequence[ConnectionToolRow]) -> dict[str, bool]:
    """The tools an admin let through, as `decide_call` finds them: none turned off, and a
    change only where the connection takes changes."""
    off = {row.name for row in rows if row.state == "off"}
    return {
        row.name: True
        for row in rows
        if row.state == "approved"
        and row.kind is not None
        and row.name not in off
        and tool_permission(conn.changes, row.kind) != "disabled"
    }


async def given_to(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str
) -> list[GivenConnection]:
    """The connections given to an agent, paused ones too: the gate refuses those, in words."""
    found: list[GivenConnection] = []
    for conn, held in await store.agent_connections(
        session, tenant_id=tenant_id, agent_id=agent_id
    ):
        rows = await store.list_tools(session, tenant_id=tenant_id, connection_id=conn.id)
        found.append(GivenConnection(held.name, conn, _on(conn, rows)))
    return found
