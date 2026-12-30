"""The `company_emails` Daimon action: the work emails the team has linked, by chat user.

Which ties count is `stores.external_ids.company_emails`'s, the rule `personal_email` reads
by. Who may run it is `admin_steps`'s: the person the run acts as, an admin now.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Final

from daimon.core.admin_steps import NOT_ADMIN, UNCHECKED, may_run_admin_step
from daimon.core.config import Settings
from daimon.core.stores import external_ids
from daimon.core.workflows.action_step import ToolFailed
from daimon.core.workflows.runs import StepWork
from pydantic import JsonValue
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = ["NOBODY_LINKED", "company_email_handlers"]

NOBODY_LINKED: Final = (
    "No work emails are linked to anyone on this team, so there is nothing to list. "
    "Nothing was changed."
)


def company_email_handlers(
    sessions: async_sessionmaker[AsyncSession], settings: Settings
) -> dict[str, Callable[[StepWork], Awaitable[JsonValue]]]:
    """The `company_emails` Daimon action, by action name."""

    async def company_emails(work: StepWork) -> JsonValue:
        account = work.run.run_as_account_id
        answer = (
            "refused"
            if account is None
            else await may_run_admin_step(
                sessions, settings, tenant_id=work.run.tenant_id, account_id=account
            )
        )
        if answer == "refused":
            raise ToolFailed(NOT_ADMIN, sent=False)
        if answer == "unknown":
            raise ToolFailed(UNCHECKED, sent=False, transient=True)
        async with sessions() as session:
            people = await external_ids.company_emails(session, tenant_id=work.run.tenant_id)
        if not people:
            raise ToolFailed(NOBODY_LINKED, sent=False)
        return {"people": dict(people)}

    return {"company_emails": company_emails}
