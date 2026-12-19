"""Protect browser identity while issuing or managing personal company-data keys."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Literal
from uuid import UUID

from daimon.core.mcp_auth import (
    IssuedPersonalKey,
    PersonalKeyUnavailable,
    mint_personal_read_key,
    personal_key_configuration,
)
from daimon.core.stores.domain import (
    PersonalKeyOwner,
    PersonalKeyOwnerFailure,
    WebPersonRow,
    WebSessionRow,
)
from daimon.core.stores.identity import (
    lock_personal_key_owner,
    lock_platform_principal,
    personal_key_owner,
)
from daimon.core.stores.mux_erasure import fence_writers
from daimon.core.stores.thread_sessions import lock_execution_tenant
from daimon.core.stores.web_sessions import lock_current_person
from mux.errors import ScopeViolation
from sqlalchemy.exc import NoResultFound
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.config import Settings


PersonalKeyRefusalReason = Literal["session", "suspended", "link", "membership", "unavailable"]


class PersonalKeyRefused(Exception):
    reason: PersonalKeyRefusalReason

    def __init__(self, reason: PersonalKeyRefusalReason) -> None:
        self.reason = reason
        super().__init__(reason)


async def _lock_tenant(session: AsyncSession, tenant_id: UUID) -> None:
    try:
        with session.no_autoflush:
            await lock_execution_tenant(session, tenant_id=tenant_id)
    except NoResultFound as error:
        raise PersonalKeyRefused("session") from error


def _owner_refusal(reason: PersonalKeyOwnerFailure) -> PersonalKeyRefused:
    return PersonalKeyRefused("session" if reason == "missing_tenant" else reason)


async def issue_personal_key(
    session: AsyncSession,
    *,
    settings: Settings,
    web_session: WebSessionRow,
    person: WebPersonRow,
    session_ttl: timedelta,
) -> IssuedPersonalKey:
    try:
        await fence_writers(session, str(person.account_id))
    except ScopeViolation as error:
        raise PersonalKeyRefused("session") from error

    owner = await personal_key_owner(
        session, tenant_id=person.tenant_id, account_id=person.account_id
    )
    pinned = owner if isinstance(owner, PersonalKeyOwner) and owner.person_id == person.id else None
    if pinned is not None:
        try:
            await fence_writers(session, principal_ids=(str(pinned.principal_id),))
        except ScopeViolation as error:
            raise PersonalKeyRefused("session") from error

    await _lock_tenant(session, person.tenant_id)
    principal_failure: PersonalKeyOwnerFailure | None = None
    if pinned is not None:
        with session.no_autoflush:
            principal = await lock_platform_principal(session, principal_id=pinned.principal_id)
        if principal is None or (
            principal.id,
            principal.tenant_id,
            principal.account_id,
            principal.platform,
            principal.external_id,
        ) != (
            pinned.principal_id,
            pinned.tenant_id,
            pinned.account_id,
            pinned.platform,
            pinned.platform_user_id,
        ):
            principal_failure = "link"
        elif principal.foreign_home_id is not None:
            principal_failure = "membership"

    browser_failure = await lock_current_person(
        session, web_session=web_session, person=person, ttl=session_ttl
    )
    if browser_failure is not None:
        raise PersonalKeyRefused(browser_failure)
    if not isinstance(owner, PersonalKeyOwner):
        raise _owner_refusal(owner)
    if pinned is None:
        raise PersonalKeyRefused("session")
    if principal_failure is not None:
        raise _owner_refusal(principal_failure)

    protected = await lock_personal_key_owner(session, expected=owner)
    if not isinstance(protected, PersonalKeyOwner):
        raise _owner_refusal(protected)
    if protected != owner:
        raise PersonalKeyRefused("link")
    try:
        personal_key_configuration(settings)
        return await mint_personal_read_key(session, settings=settings, owner=protected)
    except PersonalKeyUnavailable as error:
        raise PersonalKeyRefused("unavailable") from error


async def protect_personal_key_management(
    session: AsyncSession,
    *,
    web_session: WebSessionRow,
    person: WebPersonRow,
    session_ttl: timedelta,
) -> None:
    try:
        await fence_writers(session, str(person.account_id))
    except ScopeViolation as error:
        raise PersonalKeyRefused("session") from error

    await _lock_tenant(session, person.tenant_id)
    browser_failure = await lock_current_person(
        session, web_session=web_session, person=person, ttl=session_ttl
    )
    if browser_failure is not None:
        raise PersonalKeyRefused(browser_failure)
