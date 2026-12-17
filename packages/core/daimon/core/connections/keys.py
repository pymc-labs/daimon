"""The key a connection shares: one key for everyone who uses it, kept sealed.

It is set by the person who added the connection or an admin, stored encrypted, never returned
or logged, and copied to the agents that hold the connection.
"""

from __future__ import annotations

import uuid

from daimon.core.connections import agents
from daimon.core.connections.model import NOT_YOURS, Actor, Deps, Done, Outcome, Refused, manages
from daimon.core.github_credentials import encrypt_token
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow

NO_SHARED_KEY = "This connection does not use a shared key. Ask an admin if it should."


def key_refusal(actor: Actor, conn: ConnectionRow) -> Refused | None:
    """Why the asker may not set this connection's key, asked before a form is posted."""
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    return Refused(NO_SHARED_KEY) if conn.sign_in != "key" else None


async def set_key(deps: Deps, actor: Actor, connection_id: uuid.UUID, value: str) -> Outcome:
    """Save the connection's shared key, then copy it to its agents."""
    async with deps.sessions.begin() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
        if conn is None:
            return Refused(agents.GONE)
        if (refusal := key_refusal(actor, conn)) is not None:
            return refusal
        if not value.strip():
            return Refused("Enter the key, then save again.")
        await store.set_key(
            session,
            tenant_id=conn.tenant_id,
            connection_id=conn.id,
            ciphertext=encrypt_token(deps.fernet, value.strip()),
        )
    unsynced = await agents.sync(deps, conn.tenant_id, conn.id)
    return Done("The key is saved.", unsynced=unsynced)
