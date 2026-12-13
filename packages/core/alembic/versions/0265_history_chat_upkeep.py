"""The history store's upkeep of copied chat, and erasure of a person from it.

For the `history_sync` worker (`sync_writer`), each behind the store's guard:

- `put_seen` removes the stored messages of a room, in a range of ids the worker has just
  read again whole, that Discord no longer returned. Their search windows are emptied and
  hidden at once, until rebuilt. A removal read from an absence is undone by the message
  itself: when Discord returns it again, `put_message` stores it as new (an erased person's
  message is still refused).
- `drop_room` removes a thread that is gone: its messages and their windows.
- `mark_unit` hides a room's copy without removing it, on the first sign that the room is
  gone or that the bot can no longer read it: `gone_at` or `no_access_since` is set, and a
  reader returns nothing of a room with either mark. `clear_marks` lifts both once the room
  reads again.
- `drop_unit` removes a room's whole copy, with its threads, once that sign is confirmed: for
  a room that is gone (marked, so nothing is copied to it again), one the bot can no longer
  read (marked until it is copied again whole), or one the access policy now leaves out
  (forgotten, so it is copied again whole if let back in).

For Daimon's own login, as account erasure:

- `erase_preview` counts the copied messages a person wrote or is named in.
- `erase_person` records each of the person's outside ids as erased (the digest of the
  workspace's salt and the id, as `_erased` reads it), removes the messages they wrote,
  cuts their mentions from others', empties and hides every search window that held any of
  it, and unlinks their account from the workspace's search receipts. It holds the
  workspace's erasure lock exclusively, so it lands wholly before or after any write; every
  later write refuses the erased ids, so no copy brings them back.

Contract by the repository's rule (it registers the functions in `callers` and settles the
store). It also adds one index on `messages`, built as the table's owner (the store's owner
role once settled, which the migrating login may only SET ROLE to). The build is a plain one,
which holds writes to the table while it runs: no deployment runs the copy worker yet, so the
table is empty and the build is immediate.

Revision ID: 0265_history_chat_upkeep
Revises: 0264_history_chat_copy

downgrade: safe
schema: contract
"""

from __future__ import annotations

import logging
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0265_history_chat_upkeep"
down_revision: str | None = "0264_history_chat_copy"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` is filled in by `statements` with plain `str.replace`, so SQL's own braces stay.
# A room's messages in id order (Discord's ids grow with time), for the ranges the worker
# reads again. Built and dropped as the table's owner (`as_table_owner`).
_INDEX = "CREATE INDEX messages_room_id ON {schema}.messages (tenant_id, room, (id::numeric))"

_FUNCTIONS = (
    # Empty and hide the windows `p_parts`, and ask for their rebuild.
    """
    CREATE FUNCTION {schema}._empty_parts(p_tenant uuid, p_parts uuid[], p_stamp bigint)
      RETURNS void LANGUAGE sql SET search_path = pg_catalog AS $$
      UPDATE {schema}.parts SET text = '', embedding = NULL, hidden = true,
                                need = greatest(need, p_stamp)
       WHERE tenant_id = p_tenant AND id = ANY(p_parts)
    $$
    """,
    # The stored messages of room `p_room` with an id in (`p_after`, `p_through`] (no upper
    # end when NULL) that the worker's whole read of that range did not return: removed, so
    # the message itself brings its row back if Discord returns it again.
    """
    CREATE FUNCTION {schema}.put_seen(p_tenant uuid, p_room text, p_after text,
                                      p_through text, p_seen text[], p_stamp bigint)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_parts uuid[]; v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'discord');
      IF p_room IS NULL OR p_after IS NULL OR p_stamp IS NULL THEN
        RAISE EXCEPTION 'put_seen: a room, a start and a stamp are required';
      END IF;
      WITH gone AS (
        DELETE FROM {schema}.messages m
         WHERE m.tenant_id = p_tenant AND m.room = p_room
           AND m.id::numeric > p_after::numeric
           AND (p_through IS NULL OR m.id::numeric <= p_through::numeric)
           AND NOT (m.id = ANY(coalesce(p_seen, '{}')))
        RETURNING m.part_id)
      SELECT coalesce(array_agg(part_id), '{}'), count(*) INTO v_parts, v_count FROM gone;
      PERFORM {schema}._empty_parts(p_tenant, v_parts, p_stamp);
      RETURN v_count;
    END $$
    """,
    # A thread that is gone: its messages and their windows (a window holds one room).
    """
    CREATE FUNCTION {schema}.drop_room(p_tenant uuid, p_room text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'discord');
      DELETE FROM {schema}.parts p WHERE p.tenant_id = p_tenant AND p.id IN (
        SELECT m.part_id FROM {schema}.messages m
         WHERE m.tenant_id = p_tenant AND m.room = p_room);
      DELETE FROM {schema}.messages WHERE tenant_id = p_tenant AND room = p_room;
      GET DIAGNOSTICS v_count = ROW_COUNT;
      RETURN v_count;
    END $$
    """,
    # Whether a room-level change names an origin and a known reason; raises otherwise.
    """
    CREATE FUNCTION {schema}._unit_change(p_origin text, p_unit text, p_why text,
                                          p_reasons text[]) RETURNS void
      LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    BEGIN
      IF p_origin IS NULL OR p_unit IS NULL THEN
        RAISE EXCEPTION 'a source and a room are required';
      END IF;
      IF p_why IS NULL OR NOT (p_why = ANY(p_reasons)) THEN
        RAISE EXCEPTION 'unknown reason %', coalesce(p_why, 'NULL');
      END IF;
    END $$
    """,
    # Hide a room's copy, keeping it: `gone` sets `gone_at` (no new rows land), `no_access`
    # sets `no_access_since`. Either mark keeps every reader from returning the room. Whether
    # the room was readable until now.
    """
    CREATE FUNCTION {schema}.mark_unit(p_tenant uuid, p_origin text, p_unit text, p_why text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_was boolean;
    BEGIN
      PERFORM {schema}._unit_change(p_origin, p_unit, p_why, ARRAY['gone', 'no_access']);
      PERFORM {schema}._guard(p_tenant, p_origin);
      SELECT u.gone_at IS NULL AND u.no_access_since IS NULL INTO v_was
        FROM {schema}.passes u
       WHERE u.tenant_id = p_tenant AND u.origin = p_origin AND u.unit = p_unit;
      INSERT INTO {schema}.passes AS u (tenant_id, origin, unit, gone_at, no_access_since)
      VALUES (p_tenant, p_origin, p_unit, CASE WHEN p_why = 'gone' THEN now() END,
              CASE WHEN p_why = 'no_access' THEN now() END)
      ON CONFLICT (tenant_id, origin, unit) DO UPDATE
         SET gone_at = coalesce(u.gone_at, excluded.gone_at),
             no_access_since = coalesce(u.no_access_since, excluded.no_access_since),
             complete_at = NULL;
      RETURN coalesce(v_was, true);
    END $$
    """,
    # A room's whole copy, and why: `gone` (marked; nothing is copied to it again),
    # `no_access` (marked until `clear_marks`) or `left_out` (forgotten).
    """
    CREATE FUNCTION {schema}.drop_unit(p_tenant uuid, p_origin text, p_unit text, p_why text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._unit_change(p_origin, p_unit, p_why,
                                    ARRAY['gone', 'no_access', 'left_out']);
      PERFORM {schema}._guard(p_tenant, p_origin);
      DELETE FROM {schema}.parts WHERE tenant_id = p_tenant AND origin = p_origin
                                   AND unit = p_unit;
      DELETE FROM {schema}.messages WHERE tenant_id = p_tenant AND unit = p_unit;
      GET DIAGNOSTICS v_count = ROW_COUNT;
      IF p_why = 'left_out' THEN
        DELETE FROM {schema}.passes WHERE tenant_id = p_tenant AND origin = p_origin
                                      AND unit = p_unit;
        RETURN v_count;
      END IF;
      INSERT INTO {schema}.passes AS u (tenant_id, origin, unit, gone_at, no_access_since,
                                        rows_erased_at)
      VALUES (p_tenant, p_origin, p_unit, CASE WHEN p_why = 'gone' THEN now() END,
              CASE WHEN p_why = 'no_access' THEN now() END, now())
      ON CONFLICT (tenant_id, origin, unit) DO UPDATE
         SET gone_at = coalesce(u.gone_at, excluded.gone_at),
             no_access_since = coalesce(u.no_access_since, excluded.no_access_since),
             rows_erased_at = CASE WHEN v_count > 0 THEN now() ELSE u.rows_erased_at END,
             cursor = NULL, complete_at = NULL, first_copy_done = false;
      RETURN v_count;
    END $$
    """,
    # The room reads again: after a mark alone, its kept copy shows again; after a removal,
    # once it was copied again to its end. Whether a mark was lifted.
    """
    CREATE FUNCTION {schema}.clear_marks(p_tenant uuid, p_origin text, p_unit text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._unit_change(p_origin, p_unit, 'any', ARRAY['any']);
      PERFORM {schema}._guard(p_tenant, p_origin);
      UPDATE {schema}.passes SET no_access_since = NULL, gone_at = NULL
       WHERE tenant_id = p_tenant AND origin = p_origin AND unit = p_unit
         AND (no_access_since IS NOT NULL OR gone_at IS NOT NULL);
      RETURN FOUND;
    END $$
    """,
    # The person's Discord ids among outside ids `p_keys` (`discord::<id>`).
    """
    CREATE FUNCTION {schema}._discord_ids(p_keys text[]) RETURNS text[]
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT coalesce(array_agg(substr(k, 10)), '{}') FROM unnest(p_keys) k
       WHERE k LIKE 'discord::%'
    $$
    """,
    # Whether message `m` was written by, or names, one of `p_ids`.
    """
    CREATE FUNCTION {schema}._names_any(p_author text, p_mentions text[], p_text text,
                                        p_ids text[]) RETURNS boolean
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT p_author = ANY(p_ids) OR p_mentions && p_ids
          OR EXISTS (SELECT 1 FROM unnest(p_ids) i
                      WHERE strpos(p_text, '<@' || i || '>') > 0
                         OR strpos(p_text, '<@!' || i || '>') > 0)
    $$
    """,
    # The workspace setting the store's row rules read, set back to the caller's own after
    # one of Daimon's calls (a function's SET clause for it needs a superuser to create).
    """
    CREATE FUNCTION {schema}._restore_tenant(p_prev text) RETURNS void
      LANGUAGE sql SET search_path = pg_catalog AS $$
      SELECT set_config('daimon.tenant_id', coalesce(p_prev, ''), true)
    $$
    """,
    # How many copied messages in the workspace erasure would remove or change for the
    # outside ids `p_keys`. The caller's workspace setting is left as it was.
    """
    CREATE FUNCTION {schema}.erase_preview(p_tenant uuid, p_keys text[])
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_ids text[] := {schema}._discord_ids(p_keys);
      v_prev text := current_setting('daimon.tenant_id', true);
      v_count integer;
    BEGIN
      IF cardinality(v_ids) = 0 THEN
        RETURN 0;
      END IF;
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      SELECT count(*) INTO v_count FROM {schema}.messages m
       WHERE m.tenant_id = p_tenant AND NOT m.deleted
         AND {schema}._names_any(m.author, m.mentions, m.text, v_ids);
      PERFORM {schema}._restore_tenant(v_prev);
      RETURN v_count;
    END $$
    """,
    # Erase the person from the workspace's copy; how many messages went or changed. A
    # workspace the store does not know (none of its rows can exist) records nothing. Run
    # through `erase_person`, which leaves the caller's workspace setting as it was.
    """
    CREATE FUNCTION {schema}._erase_person(p_tenant uuid, p_keys text[], p_account uuid)
      RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    DECLARE
      v_ids text[] := {schema}._discord_ids(p_keys);
      v_stamp bigint;
      v_parts uuid[] := '{}';
      v_count integer := 0;
      v_n integer;
      i text;
    BEGIN
      PERFORM pg_advisory_xact_lock({schema}.lock_key(p_tenant, '*erasure*'));
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      BEGIN
        INSERT INTO {schema}.erased_salts (tenant_id, salt)
        VALUES (p_tenant, uuid_send(gen_random_uuid()) || uuid_send(gen_random_uuid()))
        ON CONFLICT (tenant_id) DO NOTHING;
      EXCEPTION WHEN foreign_key_violation THEN
        RETURN 0;
      END;
      INSERT INTO {schema}.erased (tenant_id, digest)
      SELECT p_tenant, sha256(s.salt || convert_to(k, 'UTF8'))
        FROM {schema}.erased_salts s, unnest(coalesce(p_keys, '{}')) k
       WHERE s.tenant_id = p_tenant
      ON CONFLICT DO NOTHING;
      IF p_account IS NOT NULL THEN
        UPDATE {schema}.receipts SET account_id = NULL
         WHERE tenant_id = p_tenant AND account_id = p_account;
      END IF;
      IF cardinality(v_ids) = 0 THEN
        RETURN 0;
      END IF;
      v_stamp := nextval('{schema}.stamps');
      WITH gone AS (
        DELETE FROM {schema}.messages m WHERE m.tenant_id = p_tenant AND m.author = ANY(v_ids)
        RETURNING m.part_id)
      SELECT coalesce(array_agg(part_id), '{}'), count(*) INTO v_parts, v_count FROM gone;
      FOREACH i IN ARRAY v_ids LOOP
        WITH cut AS (
          UPDATE {schema}.messages m
             SET text = replace(replace(m.text, '<@' || i || '>', '@former member'),
                                '<@!' || i || '>', '@former member'),
                 mentions = array_remove(m.mentions, i), stamp = greatest(m.stamp, v_stamp)
           WHERE m.tenant_id = p_tenant
             AND {schema}._names_any('', m.mentions, m.text, ARRAY[i])
          RETURNING m.part_id)
        SELECT v_parts || coalesce(array_agg(part_id), '{}'), count(*) INTO v_parts, v_n
          FROM cut;
        v_count := v_count + v_n;
      END LOOP;
      PERFORM {schema}._empty_parts(p_tenant, v_parts, v_stamp);
      RETURN v_count;
    END $$
    """,
    """
    CREATE FUNCTION {schema}.erase_person(p_tenant uuid, p_keys text[], p_account uuid)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_prev text := current_setting('daimon.tenant_id', true);
      v_count integer := {schema}._erase_person(p_tenant, p_keys, p_account);
    BEGIN
      PERFORM {schema}._restore_tenant(v_prev);
      RETURN v_count;
    END $$
    """,
)

_CALLERS = (
    ("{schema}.put_seen(uuid,text,text,text,text[],bigint)", "sync_writer"),
    ("{schema}.drop_room(uuid,text)", "sync_writer"),
    ("{schema}.mark_unit(uuid,text,text,text)", "sync_writer"),
    ("{schema}.drop_unit(uuid,text,text,text)", "sync_writer"),
    ("{schema}.clear_marks(uuid,text,text)", "sync_writer"),
    ("{schema}.erase_preview(uuid,text[])", "daimon"),
    ("{schema}.erase_person(uuid,text[],uuid)", "daimon"),
)

_DROPS = (
    "FUNCTION {schema}.erase_person(uuid,text[],uuid)",
    "FUNCTION {schema}._erase_person(uuid,text[],uuid)",
    "FUNCTION {schema}.erase_preview(uuid,text[])",
    "FUNCTION {schema}._restore_tenant(text)",
    "FUNCTION {schema}._names_any(text,text[],text,text[])",
    "FUNCTION {schema}._discord_ids(text[])",
    "FUNCTION {schema}.clear_marks(uuid,text,text)",
    "FUNCTION {schema}.drop_unit(uuid,text,text,text)",
    "FUNCTION {schema}.mark_unit(uuid,text,text,text)",
    "FUNCTION {schema}._unit_change(text,text,text,text[])",
    "FUNCTION {schema}.drop_room(uuid,text)",
    "FUNCTION {schema}.put_seen(uuid,text,text,text,text[],bigint)",
    "FUNCTION {schema}._empty_parts(uuid,uuid[],bigint)",
)


def statements(schema: str = SCHEMA) -> list[str]:
    """Every statement that adds the upkeep and erasure to the store in `schema`, in order."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [sql.replace("{schema}", schema) for sql in (*_FUNCTIONS, *callers)]


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the new functions to the store's roles that exist; logs what is missing."""
    missing: list[str] = list(
        op.get_bind()
        .execute(
            sa.text(f"SELECT {schema}.settle(:definer, :sync_writer, :reader, :replayer)"),
            roles._asdict(),
        )
        .scalar_one()
    )
    for line in missing:
        _log.warning("history store: %s; run SELECT %s.settle(); once it is ready", line, schema)
    return missing


def as_table_owner(schema: str, *sqls: str) -> None:
    """Run `sqls` as the owner of `messages`, as building or dropping its index (and
    dropping the functions settled onto the same role) needs. Once settled that is the
    store's owner role, which a restricted migrating login holds with SET but not INHERIT,
    so it acts as the owner only after SET ROLE; its own role is set back after, for the
    rest of the migration's transaction."""
    owner, me, role = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT pg_get_userbyid(c.relowner), current_user, current_setting('role')"
                " FROM pg_class c WHERE c.oid = CAST(:t AS regclass)"
            ),
            {"t": f"{schema}.messages"},
        )
        .one()
    )
    if owner == me:
        for sql in sqls:
            op.execute(sql)
        return
    op.execute(f"SET LOCAL ROLE {_quoted(owner)}")
    for sql in sqls:
        op.execute(sql)
    op.execute("SET LOCAL ROLE NONE" if role == "none" else f"SET LOCAL ROLE {_quoted(role)}")


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    as_table_owner(schema, _INDEX.replace("{schema}", schema))
    for sql in statements(schema):
        op.execute(sql)
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA) -> None:
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    as_table_owner(
        schema,
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
        f"DROP INDEX {schema}.messages_room_id",
    )


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
