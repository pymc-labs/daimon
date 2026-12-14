"""A person's copied history, as account erasure counts and removes it.

The copied chat, meetings, posts and Drive files live in their own schema, written by the
history copier, keyed by who wrote them where. Erasure reads the person's chat accounts
and accounts elsewhere before it removes any (`erasure.Subject`), and calls these two
whatever the `history_search` switch says: a copy made while the switch was Report only is
still the person's.

A database with no store, or a store without its message table, holds nothing to erase;
one with the table but not these functions is behind this release, and both calls raise
(`HistoryStoreBehind`) rather than skip what it holds.

Per workspace the person has a chat account in, and their account's own workspace (where a
command line or an AI app searches as them with no chat account), the store's own functions
do the work (`history.erase_preview`, `history.erase_person`): they record the person's
outside ids (`discord::<id>`, `email::<address>`) as erased in that workspace, as salted
digests, so no later copy brings them back; remove the messages the person wrote; cut their
mentions from others' messages; and unlink their account from the workspace's search
receipts. In each copied meeting whose participant list ties them by an outside id (an email
address), the lines they spoke go and their name is cut from the rest, or, where the meeting
does not show which lines are theirs, the whole meeting goes; either is recorded for that
meeting so no later copy brings it back. A person tied to no participant entry is not found
in meetings. In the copied Drive files, their address is taken out of who each file is
shared with, and their address and name out of who last changed it; neither comes back on a
later copy.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from typing import Final

from daimon.core._models import Account
from daimon.core.stores.external_ids import EMAIL
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

TABLES: Final[tuple[str, ...]] = ()
"""The modelled tables these cover, for the privacy guard (`test_privacy`)."""

ChatUser = tuple[uuid.UUID, str, str]
"""(workspace, chat app, user id) of one of the person's chat accounts."""


SCHEMA: Final = "history"


class HistoryStoreBehind(RuntimeError):
    """The database holds copied history but not the function that counts or erases it: it
    is behind this release. Raised, never skipped, so an account erasure rolls back whole
    instead of leaving the person's copied history in place."""

    def __init__(self, function: str) -> None:
        super().__init__(
            f"the history store has copied messages but no {function} function: the database"
            " is behind this release; run the database migrations (`alembic upgrade head`)"
            " and try again"
        )


async def _store_holds_history(session: AsyncSession, schema: str, function: str) -> bool:
    """Whether the store holds copied messages to count or erase. No store, or one without
    its message table, holds nothing; a message table without `function` is a database
    behind this release (`HistoryStoreBehind`)."""
    table, routine = (
        await session.execute(
            text(
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class c"
                " JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace"
                " WHERE n.nspname = :s AND c.relname = 'messages' AND c.relkind = 'r'),"
                " EXISTS (SELECT 1 FROM pg_catalog.pg_proc p"
                " JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace"
                " WHERE n.nspname = :s AND p.proname = :f)"
            ),
            {"s": schema, "f": function},
        )
    ).one()
    if table and not routine:
        raise HistoryStoreBehind(f"{schema}.{function}")
    return bool(table)


def person_keys(
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
    homes: Sequence[uuid.UUID] = (),
) -> dict[uuid.UUID, tuple[str, ...]]:
    """Per workspace the person has a chat account in, or an account in (`homes`), the
    outside ids erased there: their Discord user ids there, and their email addresses
    (lower case) in each."""
    emails = {f"email::{value.strip().lower()}" for kind, value in external if kind == EMAIL}
    keys: dict[uuid.UUID, set[str]] = {home: set(emails) for home in homes}
    for tenant_id, platform, user_id in chat_users:
        found = keys.setdefault(tenant_id, set(emails))
        if platform == "discord":
            found.add(f"discord::{user_id}")
    return {tenant_id: tuple(sorted(k)) for tenant_id, k in keys.items()}


async def _workspaces(
    session: AsyncSession,
    account_id: uuid.UUID,
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
) -> dict[uuid.UUID, tuple[str, ...]]:
    """`person_keys` over the person's chat accounts and their account's own workspace."""
    home = await session.scalar(select(Account.tenant_id).where(Account.id == account_id))
    return person_keys(chat_users, external, () if home is None else (home,))


async def count_person(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
    schema: str | None = None,
) -> int:
    """How many copied items erasure would remove or change for the person: by their chat
    accounts and their accounts elsewhere (kind, value), all read before any went."""
    schema = schema or SCHEMA
    by_workspace = await _workspaces(session, account_id, chat_users, external)
    if not by_workspace or not await _store_holds_history(session, schema, "erase_preview"):
        return 0
    total = 0
    for tenant_id, keys in by_workspace.items():
        total += (
            await session.execute(
                text(f"SELECT {schema}.erase_preview(CAST(:t AS uuid), CAST(:k AS text[]))"),
                {"t": tenant_id, "k": list(keys)},
            )
        ).scalar_one()
    return total


async def erase_person(
    session: AsyncSession,
    *,
    account_id: uuid.UUID,
    chat_users: Sequence[ChatUser],
    external: Sequence[tuple[str, str]],
    schema: str | None = None,
) -> int:
    """Remove the person's copied items, and keep any copy from bringing them back; how
    many went or changed. Holds each workspace's erasure lock to the end of the session's
    transaction, so the copier's writes land wholly before or after it."""
    schema = schema or SCHEMA
    by_workspace = await _workspaces(session, account_id, chat_users, external)
    if not by_workspace or not await _store_holds_history(session, schema, "erase_person"):
        return 0
    total = 0
    for tenant_id, keys in by_workspace.items():
        total += (
            await session.execute(
                text(
                    f"SELECT {schema}.erase_person(CAST(:t AS uuid), CAST(:k AS text[]),"
                    " CAST(:a AS uuid))"
                ),
                {"t": tenant_id, "k": list(keys), "a": account_id},
            )
        ).scalar_one()
    return total


async def note_meeting_delivery(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    delivery_id: str,
    meeting_id: str,
    collection: str | None,
    held: frozenset[str],
    schema: str | None = None,
) -> bool:
    """Record that the meeting recorder said meeting `meeting_id` changed, in its delivery
    `delivery_id`, for the copy worker to look at the meeting again. `collection` is the one
    the delivery names, or None to use the one the meeting is stored in; nothing is recorded
    unless that collection is one of `held` (those the workspace's Spaces hold). False when
    nothing was recorded: a replay, a collection not held, or a full queue of unread
    deliveries. The caller commits."""
    schema = schema or SCHEMA
    return bool(
        (
            await session.execute(
                text(
                    f"SELECT {schema}.note_meeting(CAST(:t AS uuid), :d, :m, :c,"
                    " CAST(:held AS text[]))"
                ),
                {
                    "t": tenant_id,
                    "d": delivery_id,
                    "m": meeting_id,
                    "c": collection,
                    "held": sorted(held),
                },
            )
        ).scalar_one()
    )


async def note_withheld(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    room: str,
    asker: str,
    schema: str | None = None,
) -> None:
    """Note that a read in `room` (`<chat app>:<room or thread id>`) left something out for
    `asker` (a person key erasure knows, `discord::<user id>`). Says nothing of what. It
    also deletes the workspace's notes older than an hour: the hour bounds the offer, not
    storage, so an abandoned note stays until the next note of its workspace, or until it
    is taken, also after `history_search` is turned off. The caller commits."""
    schema = schema or SCHEMA
    await session.execute(
        text(f"SELECT {schema}.note_withheld(CAST(:t AS uuid), :r, :a)"),
        {"t": tenant_id, "r": room, "a": asker},
    )


async def take_withheld(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    room: str,
    asker: str,
    schema: str | None = None,
) -> bool:
    """Whether a read in `room` left something out for `asker` within the hour; that note
    is deleted either way, and no other. The caller commits."""
    schema = schema or SCHEMA
    return bool(
        (
            await session.execute(
                text(f"SELECT {schema}.take_withheld(CAST(:t AS uuid), :r, :a)"),
                {"t": tenant_id, "r": room, "a": asker},
            )
        ).scalar_one()
    )
