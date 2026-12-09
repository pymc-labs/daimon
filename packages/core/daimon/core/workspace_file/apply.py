"""Apply a file: plan it again, check the confirmed digest, and write one revision."""

from __future__ import annotations

from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.workspace_file.model import Plan, Refused
from daimon.core.workspace_file.plan import plan_file
from sqlalchemy.ext.asyncio import AsyncSession


async def apply_file(
    session: AsyncSession, text: str, *, confirm: str | None, applied_by: str
) -> Plan | Refused:
    """Make the file the workspace's next revision, in the caller's transaction.

    The file is planned again here. A plan with any gain needs `confirm` to be its digest; a
    plan with only losses applies without one. A `confirm` that is not the digest refuses: a
    name now meaning someone else, or a head that moved, makes another digest. The parent
    must be the head, and a second apply racing on the same head is refused. Nothing is
    written unless the plan is returned.
    """
    plan = await plan_file(session, text)
    if isinstance(plan, Refused):
        return plan
    if confirm is not None and confirm != plan.digest:
        return Refused(
            (
                f"The file plans to digest {plan.digest} now, not {confirm}: something it "
                "names has changed. Read the plan again, then confirm its digest.",
            ),
            plan,
        )
    if confirm is None and plan.gains:
        return Refused(
            (f"The plan gives access, so it needs its digest {plan.digest} confirmed.",), plan
        )
    new = revisions.NewRevision(
        tenant_id=plan.tenant_id,
        revision=plan.revision,
        parent=plan.parent,
        body=plan.body,
        groups=plan.groups,
        readers=plan.readers,
        people={p.written: p.account_id for p in plan.people},
        digest=plan.digest,
        applied_by=applied_by,
    )
    written = await revisions.add_revision(session, new)
    if not written:
        return Refused(
            (
                f"Another apply made revision {plan.revision} of {plan.workspace.key()} "
                "first: plan the file again.",
            )
        )
    return plan
