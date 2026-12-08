"""The migration chain test's exemption for older heads, on hand-built schemas (no database)."""

from __future__ import annotations

from sqlalchemy import Column, ForeignKey, Index, Integer, MetaData, Table, Text, UniqueConstraint

from .test_migration_chain import Schema, SchemaObject, exempt_objects, schema_object

OLDER: Schema = {
    "routines": {"column": {"id", "tenant_id"}, "index": {"ix_routines_tenant_id"}},
    "watches": {"column": {"id", "routine_id"}},
}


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
    metadata = MetaData()
    routines = Table("routines", metadata, Column("id", Integer, primary_key=True))
    watches = Table(
        "watches",
        metadata,
        Column("id", Integer, primary_key=True),
        Column("routine_id", Integer, ForeignKey("routines.id")),
        Column("name", Text),
        UniqueConstraint("routine_id", "name"),
    )
    index = Index("ix_watches_name", watches.c.name)
    [unique] = [c for c in watches.constraints if isinstance(c, UniqueConstraint)]
    [foreign_key] = watches.foreign_key_constraints

    assert schema_object(watches.c.name) == SchemaObject("column", "watches", "name")
    assert schema_object(index) == SchemaObject("index", "watches", "ix_watches_name")
    assert schema_object(unique) == SchemaObject(
        "unique_constraint", "watches", "(routine_id, name)"
    )
    assert schema_object(foreign_key) == SchemaObject(
        "foreign_key_constraint", "watches", "(routine_id) -> routines(id)"
    )
    assert schema_object(routines) is None
