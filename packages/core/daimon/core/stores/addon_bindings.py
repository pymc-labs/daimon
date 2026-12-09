"""The operator's bindings of add-on families: which family reads through a workspace's
connection, and with which settings.

The product, never the add-on, picks a family's binding: the connection comes from the
workspace's file, and its settings from the row here for that workspace and connection. Two
workspaces that name the same connection hold two rows, or none, so they never share a
dataset by a name. A row's settings are the values the family's `settings` model read when it
was bound (`binding_settings`, then `settings_row`), and they are checked again with that
model before an adapter is built. They are never a secret. Main's login alone reads and
writes the table.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

from daimon.core._models import AddonBinding
from daimon.core.errors import DaimonError
from daimon.core.extend import BaseModel, FamilyDecl
from daimon.core.ids import TenantId
from pydantic import JsonValue, TypeAdapter, ValidationError
from pydantic_core import ErrorDetails
from sqlalchemy import delete, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

_SETTINGS: TypeAdapter[dict[str, JsonValue]] = TypeAdapter(dict[str, JsonValue])


@dataclass(frozen=True, slots=True)
class OperatorBinding:
    """One workspace's connection, bound to the family that reads through it."""

    tenant_id: TenantId
    connection: str
    family: str
    """The family's key."""
    settings: Mapping[str, JsonValue]
    """The values the family's model read from what the operator set, as JSON."""


class BindingRefused(DaimonError):
    """Settings the family's model refuses; the message names each field, never a value."""


def binding_settings(family: FamilyDecl, settings: Mapping[str, JsonValue]) -> BaseModel | None:
    """The family's settings for one binding, validated with its `settings` model.

    A family that declares no settings takes none, and a name its model does not declare is
    refused whatever the model does with extra input. Raises `BindingRefused` with every
    problem the model found, by field, without the values.
    """
    if family.settings is None:
        if settings:
            raise BindingRefused(f"{family.key} takes no settings: {', '.join(sorted(settings))}")
        return None
    unknown = sorted(set(settings) - setting_names(family))
    if unknown:
        raise BindingRefused(f"{family.key} has no setting {', '.join(unknown)}")
    try:
        return family.settings.model_validate(dict(settings))
    except ValidationError as error:
        raise BindingRefused(field_problems(error, family.settings, "settings")) from None


#: What a refusal says for a kind of problem Pydantic reports, in Daimon's words. A kind not
#: listed says `_NOT_ACCEPTED`.
_SAYS: Final[Mapping[str, str]] = {
    "missing": "is required",
    "extra_forbidden": "is not one it takes",
    "literal_error": "is not one of the allowed values",
    "enum": "is not one of the allowed values",
    "string_too_short": "is too short",
    "too_short": "is too short",
    "string_too_long": "is too long",
    "too_long": "is too long",
    "greater_than": "is too small",
    "greater_than_equal": "is too small",
    "less_than": "is too large",
    "less_than_equal": "is too large",
}
_WRONG_KIND = "has the wrong kind of value"
_NOT_ACCEPTED = "is not accepted"


def field_problems(error: ValidationError, model: type[BaseModel], whole: str) -> str:
    """What an add-on's ``model`` refused, in Daimon's words: each field it declares by name
    and the kind of problem, never the model's message or the value, which a model's own
    check may put in its message. A problem with no declared field is named ``whole``."""
    declared = model.model_fields
    problems = (
        f"{_field(detail['loc'], declared, whole)}: {_says(detail)}"
        for detail in error.errors(include_input=False, include_url=False)
    )
    return "; ".join(dict.fromkeys(problems))


def _field(where: tuple[int | str, ...], declared: Mapping[str, object], whole: str) -> str:
    first = where[0] if where else None
    return first if isinstance(first, str) and first in declared else whole


def _says(detail: ErrorDetails) -> str:
    kind = detail["type"]
    if kind in _SAYS:
        return _SAYS[kind]
    return _WRONG_KIND if kind.endswith(("_type", "_parsing")) else _NOT_ACCEPTED


def setting_names(family: FamilyDecl) -> frozenset[str]:
    """The names an operator may set on the family's binding: its flat model's fields."""
    if family.settings is None:
        return frozenset()
    return frozenset(family.settings.model_fields)


def settings_row(settings: BaseModel | None) -> dict[str, JsonValue]:
    """What a binding stores: the values the model read, as JSON (`model_dump(mode="json")`).

    A settings model is flat with no aliases (`check_family`), so `binding_settings` reads
    the row back to the same model.
    """
    if settings is None:
        return {}
    dumped: Mapping[str, object] = settings.model_dump(mode="json")
    return _SETTINGS.validate_python(dumped)


async def get_binding(
    session: AsyncSession, tenant_id: TenantId, connection: str
) -> OperatorBinding | None:
    """The workspace's binding of the connection, or None."""
    row = await session.get(AddonBinding, (tenant_id, connection))
    return None if row is None else _binding(row)


async def list_bindings(session: AsyncSession, tenant_id: TenantId) -> list[OperatorBinding]:
    """The workspace's bindings, by connection."""
    rows = await session.scalars(
        select(AddonBinding)
        .where(AddonBinding.tenant_id == tenant_id)
        .order_by(AddonBinding.connection)
    )
    return [_binding(row) for row in rows]


async def set_binding(session: AsyncSession, binding: OperatorBinding, *, set_by: str) -> None:
    """Bind the connection in the workspace, replacing the binding it had."""
    statement = insert(AddonBinding).values(
        tenant_id=binding.tenant_id,
        connection=binding.connection,
        family=binding.family,
        settings=dict(binding.settings),
        set_by=set_by,
    )
    await session.execute(
        statement.on_conflict_do_update(
            index_elements=[AddonBinding.tenant_id, AddonBinding.connection],
            set_={
                "family": statement.excluded.family,
                "settings": statement.excluded.settings,
                "set_by": statement.excluded.set_by,
                "set_at": statement.excluded.set_at,
            },
        )
    )


async def remove_binding(session: AsyncSession, tenant_id: TenantId, connection: str) -> bool:
    """Remove the workspace's binding of the connection; False when it had none."""
    result = await session.execute(
        delete(AddonBinding)
        .where(AddonBinding.tenant_id == tenant_id, AddonBinding.connection == connection)
        .returning(AddonBinding.connection)
    )
    return result.first() is not None


def _binding(row: AddonBinding) -> OperatorBinding:
    return OperatorBinding(
        tenant_id=TenantId(row.tenant_id),
        connection=row.connection,
        family=row.family,
        settings=_SETTINGS.validate_python(row.settings),
    )
