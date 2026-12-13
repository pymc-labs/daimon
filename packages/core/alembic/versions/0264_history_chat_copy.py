"""The history store's writes for copied chat: messages, their search windows, cursors, passes.

The `history_sync` worker copies a Discord server's rooms into the store with these, as the
`sync_writer` login, each behind the store's guard (its protocol, the source's lock held
exclusively, the erasure fence):

- `put_message` stores one message, forward only: a deletion sticks, an edit lands only if
  newer. A private thread's message, an erased author's message and a message to a room
  marked gone are refused; an erased person's mention is cut from the text. Each change
  marks its search window (`parts`) as needing a rebuild, and one that removes text hides
  the window at once.
- `dirty_parts`, `part_inputs` and `put_part` rebuild those windows. A rebuild lands only
  if built from the latest change and if no person its text names was erased meanwhile.
- `cursors` and `put_cursor` keep where each room's copy reached; `end_pass` records a
  room's pass and whether it read the room to its end.
- `_erased` says whether an outside id was erased from the workspace: the digest of the
  workspace's salt and the id is in `erased`.

Contract by the repository's rule (it registers the functions in `callers` and settles the
store); it adds functions only, which the release still running never calls.

Revision ID: 0264_history_chat_copy
Revises: 0263_named_space_pins_stay

downgrade: safe
schema: contract
"""

from __future__ import annotations

import logging
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0264_history_chat_copy"
down_revision: str | None = "0263_named_space_pins_stay"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as `0263_named_space_pins_stay` names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` is filled in by `statements` with plain `str.replace`, so SQL's own braces stay.
_FUNCTIONS = (
    # Whether an outside id (`discord::<id>`, `email::<address>`, `name::<name>`) was erased
    # from the workspace. Run by the store's own functions, as their owner.
    """
    CREATE FUNCTION {schema}._erased(p_tenant uuid, p_key text) RETURNS boolean
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT EXISTS (
        SELECT 1 FROM {schema}.erased e JOIN {schema}.erased_salts s USING (tenant_id)
         WHERE e.tenant_id = p_tenant AND e.digest = sha256(s.salt || convert_to(p_key, 'UTF8')))
    $$
    """,
    # One chat message. `p_unit` is the room whose readers decide who may read it (a public
    # thread's parent), `p_room` where it was said, `p_part` its search window.
    """
    CREATE FUNCTION {schema}.put_message(
      p_tenant uuid, p_id text, p_unit text, p_room text, p_thread text, p_sent timestamptz,
      p_author text, p_bot boolean, p_mentions text[], p_text text, p_edited timestamptz,
      p_deleted boolean, p_stamp bigint, p_part uuid, p_title text, p_attachments text[],
      p_thread_type smallint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_old {schema}.messages;
      v_text text := coalesce(p_text, '');
      v_mentions text[] := '{}';
      v_files text[] := coalesce(p_attachments, '{}');
      m text;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'discord');
      -- Only a public thread (Discord's kinds 10 and 11) is stored: a private thread's
      -- readers are its members, whom no stored rule follows.
      IF p_thread IS NOT NULL AND coalesce(p_thread_type, 0) NOT IN (10, 11) THEN
        RETURN false;
      END IF;
      IF {schema}._erased(p_tenant, 'discord::' || p_author) THEN
        RETURN false;
      END IF;
      -- A room marked gone takes no new rows; a deletion still lands.
      IF NOT p_deleted AND EXISTS (
          SELECT 1 FROM {schema}.passes u WHERE u.tenant_id = p_tenant AND u.origin = 'discord'
             AND u.unit = p_unit AND u.gone_at IS NOT NULL) THEN
        RETURN false;
      END IF;
      FOREACH m IN ARRAY ARRAY(
          SELECT DISTINCT x FROM unnest(coalesce(p_mentions, '{}') || ARRAY(
            SELECT (regexp_matches(v_text, '<@!?([0-9]+)>', 'g'))[1])) x) LOOP
        IF {schema}._erased(p_tenant, 'discord::' || m) THEN
          v_text := replace(replace(v_text, '<@' || m || '>', '@former member'),
                            '<@!' || m || '>', '@former member');
        ELSE
          v_mentions := v_mentions || m;
        END IF;
      END LOOP;
      IF p_deleted THEN
        v_text := '';
        v_mentions := '{}';
        v_files := '{}';
      END IF;
      SELECT * INTO v_old FROM {schema}.messages
       WHERE tenant_id = p_tenant AND id = p_id FOR UPDATE;
      IF FOUND THEN
        -- Seen again unchanged: nothing to rebuild.
        IF v_old.deleted = p_deleted AND v_old.text = v_text AND v_old.attachments = v_files
           AND v_old.edited_at IS NOT DISTINCT FROM p_edited THEN
          RETURN false;
        END IF;
        IF v_old.deleted OR NOT (p_deleted OR (coalesce(p_edited, '-infinity'), p_stamp) >
                                              (coalesce(v_old.edited_at, '-infinity'), v_old.stamp))
        THEN
          RETURN false;
        END IF;
        UPDATE {schema}.messages
           SET deleted = p_deleted, text = v_text, mentions = v_mentions, edited_at = p_edited,
               stamp = p_stamp, attachments = v_files
         WHERE tenant_id = p_tenant AND id = p_id;
        UPDATE {schema}.parts
           SET need = greatest(need, p_stamp),
               hidden = hidden OR p_deleted OR v_old.text IS DISTINCT FROM v_text
                        OR v_old.attachments IS DISTINCT FROM v_files
         WHERE tenant_id = p_tenant AND id = v_old.part_id;
        RETURN true;
      END IF;
      INSERT INTO {schema}.messages (tenant_id, id, unit, room, thread, sent_at, author,
                                     author_is_bot, mentions, text, edited_at, deleted, stamp,
                                     part_id, attachments, thread_type)
      VALUES (p_tenant, p_id, p_unit, p_room, p_thread, p_sent, p_author, coalesce(p_bot, false),
              v_mentions, v_text, p_edited, p_deleted, p_stamp, p_part, v_files,
              CASE WHEN p_thread IS NOT NULL THEN p_thread_type END);
      INSERT INTO {schema}.parts AS t (tenant_id, id, origin, unit, read_key, at, title, need)
      VALUES (p_tenant, p_part, 'discord', p_unit, p_unit, p_sent, coalesce(p_title, ''), p_stamp)
      ON CONFLICT (tenant_id, id) DO UPDATE
         SET need = greatest(t.need, excluded.need), at = least(t.at, excluded.at);
      RETURN true;
    END $$
    """,
    # What a window is built from, in one statement: the stamp of its latest change, its
    # messages' text and file names, oldest first, and the people they name (authors and
    # mentions, as outside ids), which `put_part` checks again.
    """
    CREATE FUNCTION {schema}.part_inputs(p_tenant uuid, p_origin text, p_part uuid)
      RETURNS TABLE (need bigint, body text, mentions text[])
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      RETURN QUERY
        SELECT p.need,
               coalesce((SELECT string_agg(
                                  concat_ws(' ', nullif(m.text, ''),
                                            nullif(array_to_string(m.attachments, ' '), '')),
                                  E'\n' ORDER BY m.sent_at, m.id)
                           FROM {schema}.messages m
                          WHERE m.tenant_id = p_tenant AND m.part_id = p.id AND NOT m.deleted),
                        ''),
               coalesce((SELECT array_agg(DISTINCT 'discord::' || x)
                           FROM {schema}.messages m, unnest(m.mentions || m.author) x
                          WHERE m.tenant_id = p_tenant AND m.part_id = p.id AND NOT m.deleted),
                        '{}')
          FROM {schema}.parts p
         WHERE p.tenant_id = p_tenant AND p.id = p_part AND p.origin = p_origin;
    END $$
    """,
    # Windows changed since they were last built, oldest change first.
    """
    CREATE FUNCTION {schema}.dirty_parts(p_tenant uuid, p_origin text, p_limit integer)
      RETURNS TABLE (id uuid) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      RETURN QUERY SELECT p.id FROM {schema}.parts p
                    WHERE p.tenant_id = p_tenant AND p.origin = p_origin AND p.need > p.version
                    ORDER BY p.need LIMIT p_limit;
    END $$
    """,
    # The one window write. Lands only when built from the latest change or later
    # (`p_version >= need`), forward only (equal only to fill in a missing vector for the same
    # text), and when no outside id the text names (`p_keys`) is erased at this write.
    """
    CREATE FUNCTION {schema}.put_part(p_tenant uuid, p_origin text, p_part uuid, p_text text,
                                      p_embedding real[], p_version bigint, p_keys text[])
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v {schema}.parts;
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      SELECT * INTO v FROM {schema}.parts
       WHERE tenant_id = p_tenant AND id = p_part AND origin = p_origin FOR UPDATE;
      IF NOT FOUND OR p_version < v.need THEN
        RETURN false;
      END IF;
      IF p_version < v.version
         OR (p_version = v.version AND (v.embedding IS NOT NULL OR p_text <> v.text)) THEN
        RETURN false;
      END IF;
      IF EXISTS (SELECT 1 FROM unnest(coalesce(p_keys, '{}')) k
                  WHERE {schema}._erased(p_tenant, k)) THEN
        RETURN false;
      END IF;
      UPDATE {schema}.parts
         SET text = p_text, embedding = p_embedding, version = p_version, hidden = false
       WHERE tenant_id = p_tenant AND id = p_part;
      RETURN true;
    END $$
    """,
    # Where each unit's copy reached (a source's own token), by unit.
    """
    CREATE FUNCTION {schema}.cursors(p_tenant uuid, p_origin text)
      RETURNS TABLE (unit_key text, token text)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      RETURN QUERY SELECT u.unit, u.cursor FROM {schema}.passes u
                    WHERE u.tenant_id = p_tenant AND u.origin = p_origin
                      AND u.cursor IS NOT NULL;
    END $$
    """,
    # A unit's cursor, replaced only by a newer stamp.
    """
    CREATE FUNCTION {schema}.put_cursor(p_tenant uuid, p_origin text, p_unit text, p_token text,
                                        p_stamp bigint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      INSERT INTO {schema}.passes AS u (tenant_id, origin, unit, cursor, cursor_stamp)
      VALUES (p_tenant, p_origin, p_unit, p_token, p_stamp)
      ON CONFLICT (tenant_id, origin, unit) DO UPDATE
         SET cursor = excluded.cursor, cursor_stamp = excluded.cursor_stamp
       WHERE excluded.cursor_stamp > u.cursor_stamp;
      RETURN FOUND;
    END $$
    """,
    # A unit's pass ended. `p_complete`: it read the unit to its end, so its copy is as of
    # `p_started`; the longest such pass is kept per unit and per source.
    """
    CREATE FUNCTION {schema}.end_pass(p_tenant uuid, p_origin text, p_unit text, p_pass bigint,
                                      p_complete boolean, p_started timestamptz, p_note text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_took interval := greatest(now() - p_started, interval '0');
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      INSERT INTO {schema}.passes AS u (tenant_id, origin, unit, first_copy_done, pass,
                                        complete_at, note, worst_pass)
      VALUES (p_tenant, p_origin, p_unit, p_complete, p_pass,
              CASE WHEN p_complete THEN least(p_started, now()) END, p_note,
              CASE WHEN p_complete THEN v_took END)
      ON CONFLICT (tenant_id, origin, unit) DO UPDATE
         SET pass = excluded.pass,
             first_copy_done = u.first_copy_done OR excluded.first_copy_done,
             complete_at = coalesce(excluded.complete_at, u.complete_at),
             note = excluded.note,
             worst_pass = greatest(u.worst_pass, excluded.worst_pass)
       WHERE excluded.pass > u.pass;
      IF NOT FOUND THEN
        RETURN false;
      END IF;
      IF p_complete THEN
        UPDATE {schema}.origins SET worst_pass = v_took
         WHERE origin = p_origin AND (worst_pass IS NULL OR worst_pass < v_took);
      END IF;
      RETURN true;
    END $$
    """,
)

_CALLERS = tuple(
    (routine, "sync_writer")
    for routine in (
        "{schema}.put_message(uuid,text,text,text,text,timestamptz,text,boolean,text[],text,"
        "timestamptz,boolean,bigint,uuid,text,text[],smallint)",
        "{schema}.part_inputs(uuid,text,uuid)",
        "{schema}.dirty_parts(uuid,text,integer)",
        "{schema}.put_part(uuid,text,uuid,text,real[],bigint,text[])",
        "{schema}.cursors(uuid,text)",
        "{schema}.put_cursor(uuid,text,text,text,bigint)",
        "{schema}.end_pass(uuid,text,text,bigint,boolean,timestamptz,text)",
    )
)

_DROPS = (
    "{schema}.end_pass(uuid,text,text,bigint,boolean,timestamptz,text)",
    "{schema}.put_cursor(uuid,text,text,text,bigint)",
    "{schema}.cursors(uuid,text)",
    "{schema}.put_part(uuid,text,uuid,text,real[],bigint,text[])",
    "{schema}.dirty_parts(uuid,text,integer)",
    "{schema}.part_inputs(uuid,text,uuid)",
    "{schema}.put_message(uuid,text,text,text,text,timestamptz,text,boolean,text[],text,"
    "timestamptz,boolean,bigint,uuid,text,text[],smallint)",
    "{schema}._erased(uuid,text)",
)


def statements(schema: str = SCHEMA) -> list[str]:
    """Every statement that adds the chat writes to the store in `schema`, in order."""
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


def install(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    for sql in statements(schema):
        op.execute(sql)
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA) -> None:
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    for routine in _DROPS:
        op.execute(f"DROP FUNCTION {routine.replace('{schema}', schema)}")


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
