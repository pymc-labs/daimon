"""Store for web_sessions: browser sign-ins, keyed by the SHA-256 of the cookie token.

A session ends at `expires_at`, fixed when it is created: visits never extend it.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any, Literal, cast

from daimon.core._models import WebPerson, WebSession, WebSessionPerson
from daimon.core.stores import read_persisted_columns
from daimon.core.stores.domain import WebLoginSessionPersonRow, WebPersonRow, WebSessionRow
from sqlalchemy import CursorResult, delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession


async def create_session(
    session: AsyncSession,
    *,
    token_sha256: bytes,
    provider: str,
    issuer: str,
    subject: str,
    people: Sequence[WebPersonRow],
    ttl: timedelta,
    now: datetime,
    login_id: uuid.UUID | None = None,
) -> WebSessionRow:
    """Start a session on the first active of `people`; it may switch among all of them.

    A suspended person is refused on every request, so a session that started on one
    would lock the browser out of the workspaces where the person is active.
    """
    if not people:
        raise ValueError("a session needs at least one person")
    current = next((p for p in people if p.status == "active"), people[0])
    orm = WebSession(
        token_sha256=token_sha256,
        provider=provider,
        issuer=issuer,
        subject=subject,
        current_person_id=current.id,
        tenant_id=current.tenant_id,
        created_at=now,
        last_seen_at=now,
        expires_at=now + ttl,
        roles_checked_at=now,
        login_id=login_id,
    )
    session.add(orm)
    await session.flush()
    session.add_all(
        WebSessionPerson(session_id=orm.id, tenant_id=p.tenant_id, person_id=p.id) for p in people
    )
    await session.flush()
    return WebSessionRow.model_validate(orm)


async def get_live_session(
    session: AsyncSession, *, token_sha256: bytes, now: datetime
) -> WebSessionRow | None:
    orm = (
        await session.execute(
            select(WebSession).where(
                WebSession.token_sha256 == token_sha256, WebSession.expires_at > now
            )
        )
    ).scalar_one_or_none()
    return None if orm is None else WebSessionRow.model_validate(orm)


async def get_live_session_with_person(
    session: AsyncSession, *, token_sha256: bytes, now: datetime
) -> tuple[WebSessionRow, WebPersonRow] | None:
    """A live session and the person it is working as, in one read."""
    row = (
        await session.execute(
            select(WebSession, WebPerson)
            .join(
                WebPerson,
                (WebPerson.id == WebSession.current_person_id)
                & (WebPerson.tenant_id == WebSession.tenant_id),
            )
            .where(WebSession.token_sha256 == token_sha256, WebSession.expires_at > now)
        )
    ).one_or_none()
    if row is None:
        return None
    return WebSessionRow.model_validate(row[0]), WebPersonRow.model_validate(row[1])


async def lock_current_person(
    session: AsyncSession,
    *,
    web_session: WebSessionRow,
    person: WebPersonRow,
    ttl: timedelta,
) -> Literal["session", "suspended"] | None:
    session_read = (
        select(
            WebSession.provider,
            WebSession.issuer,
            WebSession.subject,
            WebSession.created_at,
            WebSession.expires_at,
        )
        .where(
            WebSession.id == web_session.id,
            WebSession.tenant_id == person.tenant_id,
            WebSession.current_person_id == person.id,
        )
        .with_for_update(read=True)
    )
    live = (await read_persisted_columns(session, session_read, reject_new=True)).one_or_none()
    if live is None or live[:4] != (
        web_session.provider,
        web_session.issuer,
        web_session.subject,
        web_session.created_at,
    ):
        return "session"

    person_read = (
        select(WebPerson.status)
        .where(
            WebPerson.id == person.id,
            WebPerson.tenant_id == person.tenant_id,
            WebPerson.account_id == person.account_id,
        )
        .with_for_update(read=True)
    )
    status = (
        await read_persisted_columns(session, person_read, reject_new=True)
    ).scalar_one_or_none()
    if status is None:
        return "session"
    if status == "suspended":
        return "suspended"
    checked_at = (await session.execute(select(func.clock_timestamp()))).scalar_one()
    if checked_at >= min(live[4], web_session.created_at + ttl):
        return "session"
    return None


async def list_session_people(session: AsyncSession, *, session_id: uuid.UUID) -> list[uuid.UUID]:
    rows = await session.execute(
        select(WebSessionPerson.person_id).where(WebSessionPerson.session_id == session_id)
    )
    return list(rows.scalars())


async def add_people(
    session: AsyncSession, *, session_id: uuid.UUID, people: Sequence[WebPersonRow]
) -> list[WebPersonRow]:
    """Let the session reach more people, never a second one in a workspace it already
    reaches: the one there stays. Returns those added."""
    held = set(
        await session.scalars(
            select(WebSessionPerson.tenant_id).where(WebSessionPerson.session_id == session_id)
        )
    )
    added: list[WebPersonRow] = []
    for person in people:
        if person.tenant_id in held:
            continue
        held.add(person.tenant_id)
        added.append(person)
    session.add_all(
        WebSessionPerson(session_id=session_id, tenant_id=p.tenant_id, person_id=p.id)
        for p in added
    )
    await session.flush()
    return added


async def remove_people(
    session: AsyncSession, *, session_id: uuid.UUID, person_ids: Sequence[uuid.UUID]
) -> None:
    """Stop the session reaching these people; it does not change who is current."""
    await session.execute(
        delete(WebSessionPerson).where(
            WebSessionPerson.session_id == session_id, WebSessionPerson.person_id.in_(person_ids)
        )
    )


async def switch_person(
    session: AsyncSession, *, session_id: uuid.UUID, tenant_id: uuid.UUID
) -> WebSessionRow | None:
    """Make the session's person in `tenant_id` current; None when it has none there."""
    person_id = (
        await session.execute(
            select(WebSessionPerson.person_id).where(
                WebSessionPerson.session_id == session_id, WebSessionPerson.tenant_id == tenant_id
            )
        )
    ).scalar_one_or_none()
    if person_id is None:
        return None
    orm = (
        await session.execute(
            update(WebSession)
            .where(WebSession.id == session_id)
            .values(current_person_id=person_id, tenant_id=tenant_id)
            .returning(WebSession)
        )
    ).scalar_one_or_none()
    return None if orm is None else WebSessionRow.model_validate(orm)


async def delete_signed_in_with(session: AsyncSession, *, provider: str, subject: str) -> int:
    """End every session that signed in with the account, wherever it is open."""
    result = await session.execute(
        delete(WebSession).where(WebSession.provider == provider, WebSession.subject == subject)
    )
    return cast(CursorResult[Any], result).rowcount


async def delete_by_ids(session: AsyncSession, *, session_ids: Sequence[uuid.UUID]) -> None:
    await session.execute(delete(WebSession).where(WebSession.id.in_(session_ids)))


async def list_login_people(
    session: AsyncSession, *, login_id: uuid.UUID
) -> list[WebLoginSessionPersonRow]:
    """Every person every session of the login reaches, with the person each is working as."""
    rows = await session.execute(
        select(WebSession.id, WebSession.current_person_id, WebSessionPerson.person_id)
        .join(WebSessionPerson, WebSessionPerson.session_id == WebSession.id)
        .where(WebSession.login_id == login_id)
    )
    return [
        WebLoginSessionPersonRow(session_id=sid, current_person_id=cur, person_id=pid)
        for sid, cur, pid in rows.tuples()
    ]


async def touch(session: AsyncSession, *, session_id: uuid.UUID, now: datetime) -> None:
    """Record a visit. The expiry is fixed at sign-in and never moves."""
    await session.execute(
        update(WebSession).where(WebSession.id == session_id).values(last_seen_at=now)
    )


async def mark_checked(session: AsyncSession, *, session_id: uuid.UUID, now: datetime) -> None:
    """Record that the sign-in was re-checked against the database at `now`."""
    await session.execute(
        update(WebSession).where(WebSession.id == session_id).values(roles_checked_at=now)
    )


async def delete_session(session: AsyncSession, *, token_sha256: bytes) -> int:
    result = await session.execute(
        delete(WebSession).where(WebSession.token_sha256 == token_sha256)
    )
    return cast(CursorResult[Any], result).rowcount


async def delete_for_person(session: AsyncSession, *, person_id: uuid.UUID) -> int:
    """End every sign-in that reaches the person."""
    reaching = select(WebSessionPerson.session_id).where(WebSessionPerson.person_id == person_id)
    result = await session.execute(delete(WebSession).where(WebSession.id.in_(reaching)))
    return cast(CursorResult[Any], result).rowcount


async def delete_expired(session: AsyncSession, *, now: datetime) -> int:
    result = await session.execute(delete(WebSession).where(WebSession.expires_at <= now))
    return cast(CursorResult[Any], result).rowcount
