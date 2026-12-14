"""The history store's notes of what a room's answer left out for its asker.

When a history read in a room leaves out something the asker could read in their own place
(`daimon.core.history_search`, `Found.held_back`), the tool notes it here
(`note_withheld`), and the chat app, once the turn is over, takes the note
(`take_withheld`) to offer the asker a way to get it privately
(`daimon.core.private_answer`). A note says only where and for whom: never what was left
out or how much.

- `withheld` keeps one row per room and asker: the room as `<chat app>:<room or thread
  id>`, the asker as the person key erasure knows (`discord::<user id>`), and when.
- `note_withheld` records or refreshes a note and deletes every note of the workspace older
  than an hour. `take_withheld` deletes the note and says whether one was there, at most an
  hour old: one note gives one offer. The hour bounds the offer, not storage: an abandoned
  note stays until the next note of its workspace or until it is taken, also after the
  history search is turned off. Erasure deletes a person's notes.
- Both are called as Daimon's own login, as `note_meeting` is.
- Erasure removes the person's notes: `_erase_person` is replaced in place, as the owner,
  with the Drive copy migration's body and one more step. The downgrade drops the notes and
  puts that body back.

Revision ID: 0273_history_withheld
Revises: 0272_history_drive_read

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0273_history_withheld"
down_revision: str | None = "0272_history_drive_read"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"


def _drive_copy() -> ModuleType:
    """The Drive copy migration: its roles, settle and owner step, and the erasure body this
    one changes and puts back."""
    (path,) = Path(__file__).parent.glob("*_history_drive_copy.py")
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_DRIVE = _drive_copy()


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` and `{tenants}` are filled in with plain `str.replace`.
_TABLES = (
    """
    CREATE TABLE {schema}.withheld (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      room text NOT NULL,
      asker text NOT NULL,
      noted_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, room, asker))
    """,
    "ALTER TABLE {schema}.withheld ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE {schema}.withheld FORCE ROW LEVEL SECURITY",
    "CREATE POLICY by_tenant ON {schema}.withheld USING"
    " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)",
)

_FUNCTIONS = (
    # A read in room `p_room` left something out for `p_asker`: note it now, and forget
    # the workspace's notes older than an hour.
    """
    CREATE FUNCTION {schema}.note_withheld(p_tenant uuid, p_room text, p_asker text)
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_prev text := current_setting('daimon.tenant_id', true);
    BEGIN
      IF p_tenant IS NULL OR coalesce(p_room, '') = '' OR coalesce(p_asker, '') = '' THEN
        RAISE EXCEPTION 'note_withheld: a workspace, a room and an asker are required';
      END IF;
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      DELETE FROM {schema}.withheld
       WHERE tenant_id = p_tenant AND noted_at < now() - interval '1 hour';
      INSERT INTO {schema}.withheld AS w (tenant_id, room, asker)
      VALUES (p_tenant, p_room, p_asker)
      ON CONFLICT (tenant_id, room, asker) DO UPDATE SET noted_at = now();
      PERFORM {schema}._restore_tenant(v_prev);
    END $$
    """,
    # Whether a read in room `p_room` left something out for `p_asker` within the hour; the
    # note goes either way.
    """
    CREATE FUNCTION {schema}.take_withheld(p_tenant uuid, p_room text, p_asker text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_prev text := current_setting('daimon.tenant_id', true);
      v_at timestamptz;
    BEGIN
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      DELETE FROM {schema}.withheld
       WHERE tenant_id = p_tenant AND room = p_room AND asker = p_asker
      RETURNING noted_at INTO v_at;
      PERFORM {schema}._restore_tenant(v_prev);
      RETURN v_at IS NOT NULL AND v_at >= now() - interval '1 hour';
    END $$
    """,
)

_ERASE_STEP = (
    "      DELETE FROM {schema}.withheld\n"
    "       WHERE tenant_id = p_tenant AND asker = ANY (coalesce(p_keys, '{}'));\n"
)
"""Erasure of the person's notes; a note is no copied item, so it is not counted."""

_BEFORE = "      PERFORM {schema}._empty_parts(p_tenant, v_parts, v_stamp);\n"

_CALLED = (
    "{schema}.note_withheld(uuid,text,text)",
    "{schema}.take_withheld(uuid,text,text)",
)

_DROPS = (
    *(f"FUNCTION {routine}" for routine in reversed(_CALLED)),
    "TABLE {schema}.withheld",
)


def _erase_person(*, changed: bool, schema: str) -> str:
    """`_erase_person` as the Drive copy migration made it, or with the notes' step."""
    body: str = _DRIVE._bodies(changed=True, schema=schema)[0]  # pyright: ignore[reportPrivateUsage]
    if changed:
        before = _BEFORE.replace("{schema}", schema)
        assert body.count(before) == 1, "_erase_person: the parts step is not in the body once"
        body = body.replace(before, _ERASE_STEP.replace("{schema}", schema) + before)
    return body


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """Every statement that adds the notes to the store in `schema`, beside the workspaces
    table `tenants`, in order; the changed erasure is apart (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', 'daimon')"
        for routine in _CALLED
    ]
    return [
        sql.replace("{schema}", schema).replace("{tenants}", tenants)
        for sql in (*_TABLES, *_FUNCTIONS, *callers)
    ]


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Add the notes beside the current schema's `tenants`, make erasure reach them, then
    settle the store."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign key locks `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    _DRIVE.as_table_owner(schema, _erase_person(changed=True, schema=schema))
    return _DRIVE.settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop the notes and their functions; put the erasure back."""
    for routine in _CALLED:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    _DRIVE.as_table_owner(
        schema,
        _erase_person(changed=False, schema=schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )
    _DRIVE.settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
