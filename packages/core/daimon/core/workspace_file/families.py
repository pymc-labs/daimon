"""Which add-on families a workspace has turned on: one rule for every caller.

A family is on in a workspace when the applied file's head names it in `tool_families` and
the operator bound the connection that line names to that family (`daimon addons bind`). A
line with no binding, or whose connection is bound to another family, leaves the family off:
two workspaces that name one connection never read through each other's settings.
"""

from __future__ import annotations

from dataclasses import dataclass

from daimon.core.audience import FamilyBinding
from daimon.core.ids import TenantId
from daimon.core.stores import workspace_file_revisions as revisions
from daimon.core.stores.addon_bindings import OperatorBinding, list_bindings
from daimon.core.workspace_file.lines import FamilyLine
from pydantic import TypeAdapter
from sqlalchemy.ext.asyncio import AsyncSession

_FAMILIES: TypeAdapter[tuple[FamilyLine, ...]] = TypeAdapter(tuple[FamilyLine, ...])


@dataclass(frozen=True, slots=True)
class FamilyOn:
    """One family on in a workspace: where its line sends it, and the operator's binding."""

    where: FamilyBinding
    binding: OperatorBinding


async def families_on(session: AsyncSession, tenant_id: TenantId) -> dict[str, FamilyOn]:
    """The families on in workspace ``tenant_id``, by key; none before its first apply."""
    head = await revisions.head(session, tenant_id=tenant_id)
    if head is None:
        return {}
    lines = _FAMILIES.validate_python(head.body.get("tool_families") or [])
    bound = {binding.connection: binding for binding in await list_bindings(session, tenant_id)}
    return {
        line.key: FamilyOn(FamilyBinding(line.connection, line.namespace), binding)
        for line in lines
        if (binding := bound.get(line.connection)) is not None and binding.family == line.key
    }
