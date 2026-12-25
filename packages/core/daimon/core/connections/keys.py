"""The key a connection shares: one key for everyone who uses it, kept sealed.

It is set by the person who added the connection or an admin, stored encrypted, never returned
or logged. A key is tried at the server before it is kept (`check`), in chat and on the web
alike, and one the server refuses is never saved.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

import structlog
from daimon.core.connections import look, review
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import (
    GONE,
    KEYS_OFF,
    NOT_YOURS,
    Actor,
    Deps,
    Done,
    Outcome,
    Refused,
    manages,
)
from daimon.core.connections.review import Listed
from daimon.core.connections.upstream import UpstreamDeps
from daimon.core.constants import MAX_SECRET_VALUE_BYTES
from daimon.core.github_credentials import encrypt_token
from daimon.core.mcp_tool_call import McpCallError
from daimon.core.stores import connections as store
from daimon.core.stores.connections import ConnectionRow
from sqlalchemy.ext.asyncio import AsyncSession

log = structlog.get_logger(__name__)

NO_SHARED_KEY = "This connection does not use a shared key. Ask an admin if it should."


@dataclass(frozen=True, slots=True)
class Keyed:
    """A key the server took, as it is kept, and what the server lists for it."""

    value: str
    listed: tuple[Listed, ...]


def key_refusal(deps: Deps, actor: Actor, conn: ConnectionRow) -> Refused | None:
    """Why the asker may not set this connection's key, asked before a form is posted."""
    if not manages(actor, conn):
        return Refused(NOT_YOURS)
    if conn.sign_in != "key":
        return Refused(NO_SHARED_KEY)
    return Refused(KEYS_OFF) if deps.fernet is None else None


async def check(deps: UpstreamDeps, name: str, url: str, value: str) -> Keyed | Refused:
    """Try `value` at the server called `name`. A key that is empty, too long or refused is a
    refusal the person reads; a server that is down or slow holds nothing up, and its tools are
    read later."""
    key = value.strip()
    if not key:
        return Refused("The key cannot be empty. Try again.")
    if len(key.encode()) > MAX_SECRET_VALUE_BYTES:
        return Refused(f"That key is too long. The most is {MAX_SECRET_VALUE_BYTES} bytes.")
    try:
        return Keyed(key, await look.listing(deps, url, key))
    except McpCallError as err:
        if err.kind == "refused" and err.status in (401, 403):
            return Refused(f"{name} did not accept this key. Check it and try again.")
        log.info("connections.key.not_listed", failure=err.kind)
        return Keyed(key, ())


async def keep(
    session: AsyncSession, deps: UpstreamDeps, conn: ConnectionRow, keyed: Keyed
) -> None:
    """Keep a key `check` let through, sealed, in the caller's transaction."""
    assert deps.fernet is not None, "refused before, where there are no keys"
    await store.set_key(
        session,
        tenant_id=conn.tenant_id,
        connection_id=conn.id,
        ciphertext=encrypt_token(deps.fernet, keyed.value),
    )


async def set_key(deps: CallDeps, actor: Actor, connection_id: uuid.UUID, value: str) -> Outcome:
    """Check and save the connection's shared key, and note what the server lists with it."""
    async with deps.upstream.sessions() as session:
        conn = await store.get_connection(
            session, tenant_id=actor.person.tenant_id, connection_id=connection_id
        )
    if conn is None:
        return Refused(GONE)
    if (refusal := key_refusal(deps.changes, actor, conn)) is not None:
        return refusal
    keyed = await check(deps.upstream, conn.name, conn.url, value)
    if isinstance(keyed, Refused):
        return keyed
    async with deps.upstream.sessions.begin() as session:
        await keep(session, deps.upstream, conn, keyed)
        await review.note_listing(session, conn, keyed.listed)
    return Done("The key is saved.")
