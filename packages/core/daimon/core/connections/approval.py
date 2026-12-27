"""A person's yes to a connection somebody else added: the one place that writes and ends it.

One yes, for every agent, room, task and coding tool, until they stop it (`connection_approvals`).
Whether it is needed is `model.needs_yes`; every reach carries the answer. It is written only on
the person's own press or act, and only for what they reach.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Final

from daimon.core.connections.access import Sessions, reachable
from daimon.core.connections.model import GONE, Done, Outcome, Person, Refused
from daimon.core.stores import connection_approvals
from daimon.core.stores.connector_tokens import has_token

ALLOWED: Final = "You can use {name} now, in every chat, task and coding tool of yours."
STOPPED: Final = "{name} is stopped. Nothing uses it for you until you allow it again."
YOU_ADDED: Final = "You added {name}, so it needs no yes. To stop it, pause or remove it."
SIGNED_IN: Final = "Your sign-in is your yes to {name}. To stop it, sign out of it."
FOR_EVERYONE: Final = "An admin lets everyone use {name} without a question. Ask an admin."
NOT_ALLOWED: Final = "You have not allowed {name}, so nothing uses it for you."


async def approve(
    sessions: Sessions, person: Person, connection_id: uuid.UUID, *, now: datetime
) -> Outcome:
    """The person presses "Use it", or acts to the same effect. Again changes nothing."""
    mine = await reachable(sessions, person, now=now)
    reach = next((r for r in mine if r.connection.id == connection_id), None)
    if reach is None:
        return Refused(GONE)
    if reach.needs_yes:
        async with sessions.begin() as session:
            await connection_approvals.approve(
                session,
                tenant_id=person.tenant_id,
                account_id=person.account_id,
                connection_id=connection_id,
            )
    return Done(ALLOWED.format(name=reach.connection.name), reach.connection)


async def stop(
    sessions: Sessions, person: Person, connection_id: uuid.UUID, *, now: datetime
) -> Outcome:
    """The person takes their yes back: the next use asks again. Where no yes of theirs is what
    lets it in, the answer says what stops it."""
    mine = await reachable(sessions, person, now=now)
    conn = next((r.connection for r in mine if r.connection.id == connection_id), None)
    if conn is None:
        return Refused(GONE)
    if conn.added_by == person.account_id:
        return Refused(YOU_ADDED.format(name=conn.name))
    async with sessions.begin() as session:
        ended = await connection_approvals.stop(
            session, account_id=person.account_id, connection_id=conn.id
        )
        signed_in = await has_token(session, agent_id=conn.id, account_id=person.account_id)
    if conn.preapproved:
        return Refused(FOR_EVERYONE.format(name=conn.name))
    if signed_in:
        return Refused(SIGNED_IN.format(name=conn.name))
    return (
        Done(STOPPED.format(name=conn.name), conn)
        if ended
        else Refused(NOT_ALLOWED.format(name=conn.name))
    )


__all__ = ["approve", "stop"]
