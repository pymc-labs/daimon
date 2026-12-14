"""A person's own recordings, in no collection: kept for the people they are for.

The copy worker also copies the meetings in no collection that its own sign-in to the
recorder lists (a person's own recordings). Such a meeting is kept under the unit of no
collection, `meetings:`: no Space can hold a collection with no id, so no place's read of
the collections it reaches (`_shown`) ever finds it, and it never shows in a room.

- `meeting_viewers` keeps who a recording is for: its uploader (`uploader`) and the people
  the recorder says it is shared with (`email::<address>`), never its participants. A row
  goes with its meeting (`_drop_items`, which every removal of a meeting runs), with its
  workspace, and with an erasure of that person.
- `put_meeting` gains an overload that takes the uploader (`p_uploader`) and the people it
  is shared with (`p_shared`), and accepts the collection `''` exactly when an uploader is
  named: it stores them in place of what was stored, leaving out each erased shared person,
  and an unchanged copy with changed people is written again. A recording whose uploader
  was erased is kept out whole, now and on every later copy (`meeting_erasures`).
- `drop_personal` removes every recording of no collection, for a workspace whose copy of
  them stops.
- `_mine` (in place, same arguments) says a recording of no collection is one of the
  person's own only when they are among its `meeting_viewers`; a meeting of a collection
  keeps the rule it had (among its `meeting_people`). So it shows only in that person's own
  place, after the live check opened it at the recorder as them, and never to a
  participant who is neither its uploader nor shared with.
- `_erase_person` (in place, same arguments) first removes each recording the person
  uploaded whole (text, parts and their embeddings), keeps it out of every later copy, and
  counts it once, before the erasure of a meeting's participants, which then finds nothing
  of it; and it takes the person off every other recording's `meeting_viewers`, which keeps
  it for the rest. `erase_preview` (in place) counts each of those recordings once and
  leaves them out of its count for participants, so it gives what the erasure does.
  `_drop_items` (in place, same arguments) removes a removed meeting's people.

`_mine`, `_erase_person`, `erase_preview` and `_drop_items` are replaced in place, as the
owner, with the bodies of the personal meetings, withheld notes, Drive copy and meetings
migrations plus the changes here; the previous release never stores a recording of no
collection, so it reads as it did. The downgrade removes the copied recordings of no
collection first, then puts those bodies back and drops what this added.

Revision ID: 0275_history_personal_recordings
Revises: 0274_history_personal_meetings

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Final, NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0275_history_personal_recordings"
down_revision: str | None = "0274_history_personal_meetings"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"
PERSONAL = "meetings:"
"""The unit of a recording in no collection."""


def _module(pattern: str) -> ModuleType:
    (path,) = Path(__file__).parent.glob(pattern)
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_MEETINGS = _module("*_history_meetings.py")
_READ = _module("*_history_drive_read.py")
_WITHHELD = _module("*_history_withheld.py")
_OWN = _module("*_history_personal_meetings.py")
_DRIVE = _module("*_history_drive_copy.py")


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
    CREATE TABLE {schema}.meeting_viewers (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      item_id uuid NOT NULL,
      person text NOT NULL,
      uploader boolean NOT NULL DEFAULT false,
      PRIMARY KEY (tenant_id, item_id, person))
    """,
    "CREATE INDEX meeting_viewers_person ON {schema}.meeting_viewers (tenant_id, person)",
    "ALTER TABLE {schema}.meeting_viewers ENABLE ROW LEVEL SECURITY",
    "ALTER TABLE {schema}.meeting_viewers FORCE ROW LEVEL SECURITY",
    "CREATE POLICY by_tenant ON {schema}.meeting_viewers USING"
    " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)",
)

_FUNCTIONS = (
    # Every recording of no collection, and what the listing under way saw of them: the
    # workspace's copy of them stops. How many went.
    """
    CREATE FUNCTION {schema}.drop_personal(p_tenant uuid)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      v_count := {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.unit = 'meetings:'));
      DELETE FROM {schema}.listing_seen
       WHERE tenant_id = p_tenant AND origin = 'meetings' AND unit = 'meetings:';
      RETURN v_count;
    END $$
    """,
)

# Whether meeting `p_item` is one of the person's own here: a person's own place, with every
# person it is shown for among the people it is for. A recording of no collection is for
# its uploader and those it is shared with (`meeting_viewers`), a collection's meeting for
# the people it lists (`meeting_people`).
_MINE = """
    CREATE OR REPLACE FUNCTION {schema}._mine(p_tenant uuid, p_item uuid, p_people text[],
                                              p_own boolean)
      RETURNS boolean LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT coalesce(p_own, false) AND cardinality(coalesce(p_people, '{}')) > 0
         AND EXISTS (SELECT 1 FROM {schema}.items i
                      WHERE i.tenant_id = p_tenant AND i.id = p_item
                        AND i.origin = 'meetings' AND i.state = 'shown')
         AND NOT EXISTS (
           SELECT 1 FROM unnest(p_people) x(who), {schema}.items i
            WHERE i.tenant_id = p_tenant AND i.id = p_item
              AND CASE WHEN i.unit = 'meetings:'
                       THEN NOT EXISTS (SELECT 1 FROM {schema}.meeting_viewers v
                                         WHERE v.tenant_id = p_tenant AND v.item_id = p_item
                                           AND v.person = x.who)
                       ELSE NOT EXISTS (SELECT 1 FROM {schema}.meeting_people m
                                         WHERE m.tenant_id = p_tenant AND m.item_id = p_item
                                           AND m.person = x.who) END)
    $$
"""

_LINES = (
    "      INSERT INTO {schema}.meeting_lines (tenant_id, item_id, ord, part_id, speaker, text)"
)

_PUT_CHANGES: tuple[tuple[str, str], ...] = (
    (
        "      p_stamp bigint)\n",
        "      p_stamp bigint, p_uploader text, p_shared text[])\n",
    ),
    (
        "      v_people text[];\n",
        "      v_people text[];\n      v_viewers text[];\n",
    ),
    (
        "      IF p_id IS NULL OR coalesce(p_collection, '') = '' OR p_at IS NULL"
        " OR p_stamp IS NULL THEN\n"
        "        RAISE EXCEPTION 'put_meeting: a meeting, a collection, a time and a stamp are"
        " required';\n"
        "      END IF;\n",
        "      IF p_id IS NULL OR p_collection IS NULL OR p_at IS NULL OR p_stamp IS NULL THEN\n"
        "        RAISE EXCEPTION 'put_meeting: a meeting, a collection, a time and a stamp are"
        " required';\n"
        "      END IF;\n"
        "      IF (p_collection = '') <> (coalesce(p_uploader, '') <> '')\n"
        "         OR (p_collection <> '' AND cardinality(coalesce(p_shared, '{}')) > 0) THEN\n"
        "        RAISE EXCEPTION 'put_meeting: a recording in no collection, and only one, names"
        " the people it is for';\n"
        "      END IF;\n"
        "      IF p_collection = '' AND {schema}._erased(p_tenant, p_uploader) THEN\n"
        "        PERFORM {schema}._note_erased(p_tenant, p_id, p_uploader, '', false);\n"
        "        PERFORM {schema}._drop_items(p_tenant, ARRAY(\n"
        "          SELECT i.id FROM {schema}.items i\n"
        "           WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.ext_id = p_id));\n"
        "        RETURN false;\n"
        "      END IF;\n",
    ),
    (
        "      INSERT INTO {schema}.meeting_reads AS m (tenant_id, meeting)",
        "      SELECT coalesce(array_agg(DISTINCT x ORDER BY x), '{}') INTO v_viewers\n"
        "        FROM unnest(ARRAY[p_uploader] || coalesce(p_shared, '{}')) x\n"
        "       WHERE x <> '' AND (x = p_uploader OR NOT {schema}._erased(p_tenant, x));\n"
        "      INSERT INTO {schema}.meeting_reads AS m (tenant_id, meeting)",
    ),
    (
        "                        WHERE x.k = ANY (v_people) ORDER BY x.k) THEN\n"
        "          RETURN false;\n",
        "                        WHERE x.k = ANY (v_people) ORDER BY x.k)\n"
        "           AND coalesce(p_uploader, '') = coalesce((\n"
        "                 SELECT v.person FROM {schema}.meeting_viewers v\n"
        "                  WHERE v.tenant_id = p_tenant AND v.item_id = v_item\n"
        "                    AND v.uploader), '')\n"
        "           AND v_viewers = ARRAY(SELECT v.person FROM {schema}.meeting_viewers v\n"
        "                                  WHERE v.tenant_id = p_tenant AND v.item_id = v_item\n"
        "                                  ORDER BY v.person) THEN\n"
        "          RETURN false;\n",
    ),
    (
        _LINES,
        "      DELETE FROM {schema}.meeting_viewers"
        " WHERE tenant_id = p_tenant AND item_id = v_item;\n"
        "      INSERT INTO {schema}.meeting_viewers (tenant_id, item_id, person, uploader)\n"
        "      SELECT p_tenant, v_item, x, x = p_uploader FROM unnest(v_viewers) x;\n" + _LINES,
    ),
)
"""`put_meeting`'s body as the meetings migration made it, each change made once: (as it was,
as it is). The result is a new overload; the old one stays for the release before this."""

_ERASE_STEP = (
    "      FOR r IN SELECT v.item_id, v.person, i.ext_id FROM {schema}.meeting_viewers v\n"
    "                 JOIN {schema}.items i ON i.tenant_id = v.tenant_id AND i.id = v.item_id\n"
    "                WHERE v.tenant_id = p_tenant AND v.uploader\n"
    "                  AND v.person = ANY (coalesce(p_keys, '{}')) LOOP\n"
    "        PERFORM {schema}._note_erased(p_tenant, r.ext_id, r.person, '', false);\n"
    "        v_count := v_count + {schema}._drop_items(p_tenant, ARRAY[r.item_id]);\n"
    "      END LOOP;\n"
    "      DELETE FROM {schema}.meeting_viewers\n"
    "       WHERE tenant_id = p_tenant AND person = ANY (coalesce(p_keys, '{}'));\n"
)
"""Erasure in the recordings in no collection, before the participants' step: each the
person uploaded goes whole, is kept out of every later copy and counts once (its
participants go with it, so the participants' step finds nothing of it); on any other they
are taken off its people (no copied text of theirs, so not counted), and it stays for the
rest."""

_ERASE_BEFORE = "      FOR r IN SELECT mp.item_id, mp.person, mp.name, i.ext_id\n"

_PREVIEW_STEP = (
    "      v_count := v_count + (SELECT count(*) FROM {schema}.meeting_viewers v\n"
    "                             WHERE v.tenant_id = p_tenant AND v.uploader\n"
    "                               AND v.person = ANY (coalesce(p_keys, '{}')));\n"
)
"""The preview of `_ERASE_STEP`: each recording the person uploaded."""

_PREVIEW_PEOPLE: Final = (
    "         WHERE mp.tenant_id = p_tenant AND mp.person = ANY (coalesce(p_keys, '{}'))), 0);\n",
    "         WHERE mp.tenant_id = p_tenant AND mp.person = ANY (coalesce(p_keys, '{}'))\n"
    "           AND NOT EXISTS (SELECT 1 FROM {schema}.meeting_viewers v\n"
    "                            WHERE v.tenant_id = p_tenant AND v.item_id = mp.item_id\n"
    "                              AND v.uploader\n"
    "                              AND v.person = ANY (coalesce(p_keys, '{}')))), 0);\n",
)
"""The preview's count for a meeting's participants, as it was, and leaving out each
recording the person uploaded (counted whole by `_PREVIEW_STEP`)."""

_PREVIEW_BEFORE = "      PERFORM {schema}._restore_tenant(v_prev);\n"

_PEOPLE_STEP = (
    "      DELETE FROM {schema}.meeting_people"
    " WHERE tenant_id = p_tenant AND item_id = ANY (p_items);\n"
)
_DROP_STEP = (
    _PEOPLE_STEP,
    _PEOPLE_STEP + "      DELETE FROM {schema}.meeting_viewers"
    " WHERE tenant_id = p_tenant AND item_id = ANY (p_items);\n",
)
"""`_drop_items`'s step for the people a meeting lists, as it was, and with the people a
recording is for after it."""

_WRITES = (
    "{schema}.put_meeting(uuid,text,text,text,timestamptz,text[],text[],text[],text[],"
    "integer[],bigint,text,text[])",
    "{schema}.drop_personal(uuid)",
)

_DROPS = (
    *(f"FUNCTION {routine}" for routine in reversed(_WRITES)),
    "TABLE {schema}.meeting_viewers",
)

_COPIED = ("items", "meeting_lines", "meeting_people", "meeting_reads")
"""The forced tables the downgrade removes the recordings of no collection from."""


def _put_meeting(schema: str) -> str:
    """The new `put_meeting` overload: the meetings migration's body with `_PUT_CHANGES`."""
    (body,) = (sql for sql in _MEETINGS._FUNCTIONS if "FUNCTION {schema}.put_meeting(" in sql)  # pyright: ignore[reportPrivateUsage]
    for was, now in _PUT_CHANGES:
        assert body.count(was) == 1, f"put_meeting: {was!r} is not in the body once"
        body = body.replace(was, now)
    return body.replace("{schema}", schema)


def _mine(*, changed: bool, schema: str) -> str:
    """`_mine` as the personal meetings migration made it, or for recordings of no
    collection too; each to replace the function in place."""
    if changed:
        return _MINE.replace("{schema}", schema)
    (body,) = (sql for sql in _OWN._FUNCTIONS if "FUNCTION {schema}._mine(" in sql)  # pyright: ignore[reportPrivateUsage]
    return body.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1).replace(
        "{schema}", schema
    )


def _erase_person(*, changed: bool, schema: str) -> str:
    """`_erase_person` as the withheld notes migration made it, or with the viewers' step
    before the participants' step."""
    body: str = _WITHHELD._erase_person(changed=True, schema=schema)  # pyright: ignore[reportPrivateUsage]
    if changed:
        assert body.count(_ERASE_BEFORE) == 1, "_erase_person: no one participants' step"
        body = body.replace(_ERASE_BEFORE, _ERASE_STEP.replace("{schema}", schema) + _ERASE_BEFORE)
    return body


def _erase_preview(*, changed: bool, schema: str) -> str:
    """`erase_preview` as the Drive copy migration made it, or counting each recording the
    person uploaded once, and not again among the meetings they took part in."""
    body: str = _DRIVE._bodies(changed=True, schema=schema)[1]  # pyright: ignore[reportPrivateUsage]
    if changed:
        before = _PREVIEW_BEFORE.replace("{schema}", schema)
        assert body.count(before) == 1, "erase_preview: the last step is not in the body once"
        body = body.replace(before, _PREVIEW_STEP.replace("{schema}", schema) + before)
        was, now = _PREVIEW_PEOPLE
        assert body.count(was) == 1, "erase_preview: the participants' count is not in it once"
        body = body.replace(was, now.replace("{schema}", schema))
    return body


def _drop_items(*, changed: bool, schema: str) -> str:
    """`_drop_items` as the meetings migration made it, or removing the people a recording is
    for too; to replace the function in place."""
    (body,) = (sql for sql in _MEETINGS._FUNCTIONS if "FUNCTION {schema}._drop_items(" in sql)  # pyright: ignore[reportPrivateUsage]
    if changed:
        was, now = _DROP_STEP
        assert body.count(was) == 1, "_drop_items: the people step is not in the body once"
        body = body.replace(was, now)
    return body.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1).replace(
        "{schema}", schema
    )


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """The new table, functions and their callers, in order; the changed functions are
    apart (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', 'sync_writer')"
        for routine in _WRITES
    ]
    made = [
        sql.replace("{schema}", schema).replace("{tenants}", tenants)
        for sql in (*_TABLES, *_FUNCTIONS)
    ]
    return [*made, _put_meeting(schema), *(sql.replace("{schema}", schema) for sql in callers)]


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Add the recordings of no collection beside the current schema's `tenants`, make the
    reads and erasure reach them, then settle the store."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign key locks `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    _READ.as_table_owner(
        schema,
        _drop_items(changed=True, schema=schema),
        _mine(changed=True, schema=schema),
        _erase_person(changed=True, schema=schema),
        _erase_preview(changed=True, schema=schema),
    )
    return _READ.settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Remove every copied recording of no collection, put the reads and erasure back, and
    drop what this added."""
    for routine in _WRITES:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    personal = (
        f"SELECT i.id FROM {schema}.items i WHERE i.origin = 'meetings' AND i.unit = '{PERSONAL}'"
    )
    # Every workspace's rows: the owner reads its forced tables only with row security
    # lifted, for this transaction's deletes alone.
    _READ.as_table_owner(
        schema,
        *(f"ALTER TABLE {schema}.{t} NO FORCE ROW LEVEL SECURITY" for t in _COPIED),
        f"DELETE FROM {schema}.parts WHERE origin = 'meetings' AND unit = '{PERSONAL}'",
        f"DELETE FROM {schema}.meeting_lines WHERE item_id IN ({personal})",
        f"DELETE FROM {schema}.meeting_people WHERE item_id IN ({personal})",
        f"DELETE FROM {schema}.meeting_reads r USING {schema}.items i"
        f" WHERE r.tenant_id = i.tenant_id AND r.meeting = i.ext_id"
        f" AND i.origin = 'meetings' AND i.unit = '{PERSONAL}'",
        f"DELETE FROM {schema}.items WHERE origin = 'meetings' AND unit = '{PERSONAL}'",
        f"DELETE FROM {schema}.listing_seen WHERE origin = 'meetings' AND unit = '{PERSONAL}'",
        *(f"ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY" for t in _COPIED),
        _mine(changed=False, schema=schema),
        _erase_person(changed=False, schema=schema),
        _erase_preview(changed=False, schema=schema),
        _drop_items(changed=False, schema=schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )
    _READ.settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
