"""The operator's add-on bindings: one per workspace and connection, settings checked by the
family's own model."""

from dataclasses import replace

import daimon_addon_notes as notes
import pytest
from daimon.core.extend import FamilyDecl
from daimon.core.ids import TenantId
from daimon.core.stores.addon_bindings import (
    BindingRefused,
    OperatorBinding,
    binding_settings,
    get_binding,
    list_bindings,
    remove_binding,
    set_binding,
    settings_row,
)
from daimon.core.stores.tenants import find_tenant
from daimon.testing.factories import make_tenant
from pydantic import BaseModel, ConfigDict, HttpUrl, field_validator
from sqlalchemy.ext.asyncio import AsyncSession

DEMO = {"endpoint": "notes://demo"}


async def test_a_binding_is_read_back_replaced_listed_and_removed(db_session: AsyncSession) -> None:
    tenant = TenantId((await make_tenant(db_session, workspace_id="100")).id)
    assert await get_binding(db_session, tenant, "notes-demo") is None

    first = OperatorBinding(tenant, "notes-demo", "notes", DEMO)
    await set_binding(db_session, first, set_by="ops")
    assert await get_binding(db_session, tenant, "notes-demo") == first

    moved = replace(first, settings={"endpoint": "notes://demo-2", "delay_seconds": "0.5"})
    await set_binding(db_session, moved, set_by="ops")
    other = OperatorBinding(tenant, "another", "notes", DEMO)
    await set_binding(db_session, other, set_by="ops")
    assert await list_bindings(db_session, tenant) == [other, moved]

    assert await remove_binding(db_session, tenant, "notes-demo") is True
    assert await remove_binding(db_session, tenant, "notes-demo") is False
    assert await list_bindings(db_session, tenant) == [other]


class TrackerSettings(BaseModel):
    base_url: HttpUrl
    timeout: float = 5


@pytest.mark.parametrize(
    ("family", "typed"),
    [
        (notes.FAMILY, {"endpoint": "notes://demo", "delay_seconds": "1"}),
        (
            replace(notes.FAMILY, settings=TrackerSettings),
            {"base_url": "https://tracker.example/api", "timeout": "2.5"},
        ),
    ],
    ids=["notes", "web-address"],
)
async def test_settings_survive_being_stored_and_read_back(
    db_session: AsyncSession, family: FamilyDecl, typed: dict[str, str]
) -> None:
    """Validate, store, read back, validate again: the same settings each time."""
    tenant = TenantId((await make_tenant(db_session, workspace_id="100")).id)
    validated = binding_settings(family, typed)
    row = OperatorBinding(tenant, "conn", family.key, settings_row(validated))
    await set_binding(db_session, row, set_by="ops")
    db_session.expunge_all()

    read = await get_binding(db_session, tenant, "conn")

    assert read is not None and read.settings == row.settings
    assert binding_settings(family, read.settings) == validated


async def test_a_workspace_is_found_by_its_chat_app_id(db_session: AsyncSession) -> None:
    made = await make_tenant(db_session, platform="slack", workspace_id="T100")
    found = await find_tenant(db_session, "slack", "T100")
    assert found is not None and found.id == made.id
    assert await find_tenant(db_session, "discord", "T100") is None


class Vetted(BaseModel):
    """A model whose own check puts the value in its message."""

    endpoint: str

    @field_validator("endpoint")
    @classmethod
    def _known(cls, value: str) -> str:
        raise ValueError(f"no endpoint {value} here")


@pytest.mark.parametrize(
    ("model", "given", "problem"),
    [
        (notes.NotesSettings, {}, "endpoint: is required"),
        (
            notes.NotesSettings,
            {**DEMO, "delay_seconds": "soon"},
            "delay_seconds: has the wrong kind of value",
        ),
        (Vetted, {"endpoint": "notes://soon"}, "endpoint: is not accepted"),
    ],
    ids=["missing", "wrong kind", "the model's own check"],
)
def test_settings_the_familys_model_refuses_are_refused_in_daimons_words(
    model: type[BaseModel], given: dict[str, str], problem: str
) -> None:
    """The refusal names the field and says what is wrong in Daimon's words; it never
    forwards the model's message, which may carry the value."""
    with pytest.raises(BindingRefused) as refused:
        binding_settings(replace(notes.FAMILY, settings=model), given)
    assert str(refused.value) == problem


def test_a_family_with_no_settings_takes_none() -> None:
    bare = replace(notes.FAMILY, settings=None)
    assert binding_settings(bare, {}) is None
    assert settings_row(None) == {}
    with pytest.raises(BindingRefused, match="notes takes no settings: endpoint"):
        binding_settings(bare, DEMO)


class Loose(BaseModel):
    model_config = ConfigDict(extra="allow")

    endpoint: str


class Ignoring(BaseModel):
    model_config = ConfigDict(extra="ignore")

    endpoint: str


@pytest.mark.parametrize(
    "model",
    [notes.NotesSettings, Loose, Ignoring],
    ids=["extra-forbid", "extra-allow", "extra-ignore"],
)
def test_a_setting_the_model_does_not_declare_is_refused_whatever_it_allows(
    model: type[BaseModel],
) -> None:
    family = replace(notes.FAMILY, settings=model)
    with pytest.raises(BindingRefused) as refused:
        binding_settings(family, {**DEMO, "colour": "red"})
    assert str(refused.value) == "notes has no setting colour"


def test_the_family_model_reads_the_settings_and_its_values_are_what_is_stored() -> None:
    model = binding_settings(notes.FAMILY, {"endpoint": " notes://demo", "delay_seconds": "1"})
    assert model == notes.NotesSettings(endpoint=" notes://demo", delay_seconds=1.0)
    assert settings_row(model) == {"endpoint": " notes://demo", "delay_seconds": 1.0}
