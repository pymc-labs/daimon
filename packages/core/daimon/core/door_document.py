"""What every signed read's audience document says of its asker and of an attached Space.

A room's read and a person's own coding tool are told the same things, so both are made here.
"""

from __future__ import annotations

from uuid import UUID

from daimon.core.stores.external_ids import PersonalEmailUnreadable, personal_email
from daimon_door import Person, Space, strict_json
from sqlalchemy.ext.asyncio import AsyncSession


async def document_person(
    session: AsyncSession, *, tenant_id: UUID, account_id: UUID, platform_user_id: str
) -> Person:
    """The verified person, with the company address Daimon's import tied to them, if any.

    Raises `PersonalEmailUnreadable` when what is stored contradicts itself."""
    email = await personal_email(
        session, tenant_id=tenant_id, account_id=account_id, platform_user_id=platform_user_id
    )
    if email is None:
        return Person(str(account_id))
    try:
        return Person(str(account_id), email, "imported")
    except ValueError:
        raise PersonalEmailUnreadable from None


def member_space(name: str, settings_json: str) -> Space:
    """A Space the asker is a member of, with its settings for the document's one receiver."""
    settings = strict_json(settings_json)
    if type(settings) is not dict:
        raise ValueError("server settings must be an object")
    return Space(name, "member", settings)
