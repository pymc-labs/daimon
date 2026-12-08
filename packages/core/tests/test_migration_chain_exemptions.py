"""The migration chain test's exemption for older heads, on hand-built schemas (no database)."""

from __future__ import annotations

from sqlalchemy import (
    Column,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    Table,
    Text,
    UniqueConstraint,
)

from .test_migration_chain import Schema, SchemaObject, exempt_objects, is_added, schema_object

OLDER: Schema = {
    "routines": {"column": {"id", "tenant_id"}, "index": {"ix_routines_tenant_id"}},
    "watches": {"column": {"id", "routine_id"}},
}


def _tables() -> tuple[Table, Table]:
    metadata = MetaData()
    routines = Table(
        "routines",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("tenant_id", Integer),
    )
    watches = Table(
        "watches",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("routine_id", Integer, ForeignKey("routines.id")),
        Column("tenant_id", Integer),
        Column("name", Text),
        UniqueConstraint("routine_id", "name"),
    )
    return routines, watches


def _unique(table: Table) -> UniqueConstraint:
    [unique] = [c for c in table.constraints if isinstance(c, UniqueConstraint)]
    return unique


def test_an_added_column_is_exempt_and_an_unrelated_difference_is_not() -> None:
    at_head: Schema = {
        "routines": {"column": {"id", "tenant_id", "name"}},
        "watches": {"column": {"id", "routine_id"}},
    }

    exempt = exempt_objects(at_head, OLDER)

    assert exempt == {SchemaObject("column", "routines", "name")}
    # The older head's index is gone at HEAD: a drop, which the exemption does not cover.
    assert SchemaObject("index", "routines", "ix_routines_tenant_id") not in exempt


def test_a_new_table_and_new_keys_are_exempt() -> None:
    at_head: Schema = {
        **OLDER,
        "watches": {
            "column": {"id", "routine_id"},
            "foreign_key_constraint": {"(routine_id) -> routines(id)"},
        },
        "workflows": {"column": {"id"}, "unique_constraint": {"(id)"}},
    }

    assert exempt_objects(at_head, OLDER) == {
        SchemaObject("foreign_key_constraint", "watches", "(routine_id) -> routines(id)"),
        SchemaObject("column", "workflows", "id"),
        SchemaObject("unique_constraint", "workflows", "(id)"),
    }


def test_the_same_schema_exempts_nothing() -> None:
    assert exempt_objects(OLDER, OLDER) == frozenset()


def test_orm_objects_are_named_as_the_reflected_schema_names_them() -> None:
    routines, watches = _tables()
    index = Index("ix_watches_name", watches.c.name)
    [foreign_key] = watches.foreign_key_constraints

    assert schema_object(watches.c.name) == SchemaObject("column", "watches", "name")
    assert schema_object(index) == SchemaObject("index", "watches", "ix_watches_name")
    assert schema_object(_unique(watches)) == SchemaObject(
        "unique_constraint", "watches", "(name, routine_id)"
    )
    assert schema_object(foreign_key) == SchemaObject(
        "foreign_key_constraint", "watches", "(routine_id) -> routines(id)"
    )
    assert schema_object(routines) is None


def test_a_unique_constraint_is_named_by_its_columns_in_any_order() -> None:
    _, watches = _tables()
    reordered = Table(
        "watches",
        MetaData(),
        Column("routine_id", Integer),
        Column("name", Text),
        UniqueConstraint("name", "routine_id"),
    )

    assert schema_object(_unique(watches)) == schema_object(_unique(reordered))


def test_a_foreign_key_keeps_each_column_paired_with_its_target() -> None:
    _, watches = _tables()
    paired = ForeignKeyConstraint(
        ["routine_id", "tenant_id"], ["routines.id", "routines.tenant_id"]
    )
    crossed = ForeignKeyConstraint(
        ["routine_id", "tenant_id"], ["routines.tenant_id", "routines.id"]
    )
    watches.append_constraint(paired)
    watches.append_constraint(crossed)

    assert schema_object(paired) == SchemaObject(
        "foreign_key_constraint", "watches", "(routine_id, tenant_id) -> routines(id, tenant_id)"
    )
    assert schema_object(crossed) != schema_object(paired)


def test_only_an_addition_is_exempt_not_an_alteration() -> None:
    _, watches = _tables()
    unique = _unique(watches)
    added = frozenset({SchemaObject("unique_constraint", "watches", "(name, routine_id)")})

    assert is_added(added, unique, reflected=False, compare_to=None)
    # alembic's callback for a same-named constraint whose columns changed passes the old one.
    assert not is_added(added, unique, reflected=False, compare_to=UniqueConstraint("name"))
    assert not is_added(added, unique, reflected=True, compare_to=None)
