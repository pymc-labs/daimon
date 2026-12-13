"""The history store's copy of the meeting recorder's collections, searched as chat is.

The `history_sync` worker copies each meeting of a recorder collection that a Space holds:
its notes and transcript lines (`meeting_lines`, by speaker), and the people the recorder
lists for it (`meeting_people`, by `email::<address>` and name). A meeting is an `items` row
whose unit is its collection (`meetings:<collection>`), cut into parts of whole lines; the
parts are rebuilt from the lines by the same `put_part` as chat windows (`part_inputs`
reads either), embedded by the same meaning path, and found by the same search and release:
`_arm` and `release` take the collections a place reaches (`p_meetings`) beside its rooms,
and one freshness rule (`_shown`) decides both. A personal recording is never copied.

- Writes, as `sync_writer`, behind the store's guard: `put_meeting` (whole, forward by its
  stamp; an edit hides the meeting's parts until rebuilt; an unchanged copy writes nothing
  but when it was read), `drop_meeting`, `put_listed` and `sweep_listed` (what a whole
  listing of the recorder did not show is removed), `stored_meetings`, `meeting_units`,
  `put_collections`, `meeting_changes` and `changes_read`. `drop_unit` also removes a
  collection's meetings.
- The recorder's signed webhook, as Daimon's login: `note_meeting` records which meeting
  changed, once per delivery id, only for a collection a Space holds, and only while the
  workspace has fewer than 1,000 unread deliveries; an unread one expires after 7 days. The
  worker marks read exactly the deliveries it took before reading.
- Erasure, for a person tied to a meeting's participant entry by an outside id
  (`email::<address>`): each such meeting gets a lasting record (`meeting_erasures`: the
  meeting and keyed digests of the id and the name, never the plain values) that every
  later copy applies first, whatever that copy's participant list says. Where the meeting
  shows which lines are theirs (one participant with that plain name and one speaker label
  equal to it), those lines go and the name is cut from the rest and from the title
  (`_former`); otherwise the whole meeting is removed and kept out. The same rule as a chat
  author's messages and mentions, with erasure winning over the other attendees' record.

The functions this replaces keep their signatures and bodies' rules: the old `_arm`,
`search`, `release` and `status` call the new ones with no collections, so the release
before this one runs unchanged on it. The downgrade drops the meetings copy and puts their
first bodies back.

Revision ID: 0268_history_meetings
Revises: 0267_history_meaning_reads

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import importlib.util
import logging
from pathlib import Path
from types import ModuleType
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0268_history_meetings"
down_revision: str | None = "0267_history_meaning_reads"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"
DIMENSIONS = 384
ARM_DEPTH = 100
FUSION_K = 60

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles, as the history store's first migration names them."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` and `{tenants}` are filled in by `statements` with plain `str.replace`.
_TABLES = (
    # A copied meeting's lines in order, each in the part it is searched in.
    """
    CREATE TABLE {schema}.meeting_lines (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      item_id uuid NOT NULL,
      ord integer NOT NULL,
      part_id uuid NOT NULL,
      speaker text NOT NULL DEFAULT '',
      text text NOT NULL DEFAULT '',
      PRIMARY KEY (tenant_id, item_id, ord))
    """,
    "CREATE INDEX meeting_lines_part ON {schema}.meeting_lines (tenant_id, part_id)",
    # The people the recorder lists for a meeting, for erasure: by outside id and name.
    """
    CREATE TABLE {schema}.meeting_people (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      item_id uuid NOT NULL,
      person text NOT NULL,
      name text NOT NULL DEFAULT '',
      PRIMARY KEY (tenant_id, item_id, person))
    """,
    "CREATE INDEX meeting_people_person ON {schema}.meeting_people (tenant_id, person)",
    # The recorder's webhook deliveries: which meeting changed, once per delivery id.
    """
    CREATE TABLE {schema}.meeting_deliveries (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      delivery text NOT NULL,
      meeting text NOT NULL,
      received_at timestamptz NOT NULL DEFAULT now(),
      read_at timestamptz,
      PRIMARY KEY (tenant_id, delivery))
    """,
    "CREATE INDEX meeting_deliveries_unread ON {schema}.meeting_deliveries"
    " (tenant_id, received_at) WHERE read_at IS NULL",
    # An erased person in a meeting: keyed digests of their outside id and of their name as
    # the meeting's lines show it (none when the whole meeting is kept out).
    """
    CREATE TABLE {schema}.meeting_erasures (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      meeting text NOT NULL,
      person bytea NOT NULL,
      name bytea,
      whole boolean NOT NULL DEFAULT false,
      PRIMARY KEY (tenant_id, meeting, person))
    """,
    # When each stored meeting was last read from the recorder, for the periodic re-read.
    """
    CREATE TABLE {schema}.meeting_reads (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      meeting text NOT NULL,
      read_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, meeting))
    """,
    *(
        sql.replace("{t}", table)
        for table in (
            "meeting_lines",
            "meeting_people",
            "meeting_deliveries",
            "meeting_erasures",
            "meeting_reads",
        )
        for sql in (
            "ALTER TABLE {schema}.{t} ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY",
            "CREATE POLICY by_tenant ON {schema}.{t} USING"
            " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)",
        )
    ),
)

# The functions replaced in place (CREATE OR REPLACE, as the owner), each with the migration
# whose body the downgrade puts back.
_SHOWN = """
    CREATE FUNCTION {schema}._shown(p_tenant uuid, p_rooms text[]) RETURNS TABLE (unit text)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT u.unit FROM {schema}.passes u JOIN {schema}.origins o ON o.origin = u.origin
       WHERE u.tenant_id = p_tenant AND u.unit = ANY (coalesce(p_rooms, '{}'))
         AND u.origin = split_part(u.unit, ':', 1)
         AND u.no_access_since IS NULL AND u.gone_at IS NULL
         AND u.complete_at >= statement_timestamp() - o.max_age
    $$
"""
"""The units of `p_rooms` (rooms, or collections as `meetings:<id>`) whose copy may show
now: neither mark set, and a complete pass within the source's bound."""

_OLD_ARM = """
    CREATE FUNCTION {schema}._arm(p_tenant uuid, p_rooms text[], p_threads text[], p_query text,
                                  p_vector real[], p_room text, p_author text,
                                  p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (id uuid, score real, at timestamptz)
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT a.id, a.score, a.at
        FROM {schema}._arm(p_tenant, p_rooms, p_threads, p_query, p_vector, p_room, p_author,
                           p_since, p_until, p_limit, NULL::text[]) a
    $$
"""

_OLD_SEARCH = """
    CREATE FUNCTION {schema}.search(p_tenant uuid, p_rooms text[], p_threads text[],
                                    p_query text, p_vector real[], p_room text, p_author text,
                                    p_since timestamptz, p_until timestamptz, p_limit integer)
      RETURNS TABLE (part_id uuid, rank integer)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      RETURN QUERY SELECT * FROM {schema}.search(p_tenant, p_rooms, p_threads, p_query,
                                                 p_vector, p_room, p_author, p_since,
                                                 p_until, p_limit, NULL::text[]);
    END $$
"""

_OLD_RELEASE = """
    CREATE FUNCTION {schema}.release(p_tenant uuid, p_account uuid, p_place text, p_tool text,
                                     p_parts uuid[], p_rooms text[], p_threads text[],
                                     p_query text, p_within interval, p_checked text[],
                                     p_stamps bigint[], p_denied text[], p_after text,
                                     p_through text, p_ids text[])
      RETURNS TABLE (part_id uuid, id text, unit text, room text, thread text,
                     sent_at timestamptz, author text, author_is_bot boolean, text text,
                     edited_at timestamptz, attachments text[], matched boolean)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      RETURN QUERY
        SELECT r.part_id, r.id, r.unit, r.room, r.thread, r.sent_at, r.author,
               r.author_is_bot, r.text, r.edited_at, r.attachments, r.matched
          FROM {schema}.release(p_tenant, p_account, p_place, p_tool, p_parts, p_rooms,
                                p_threads, p_query, p_within, p_checked, p_stamps, p_denied,
                                p_after, p_through, p_ids, NULL::text[]) r;
    END $$
"""

_OLD_STATUS = """
    CREATE FUNCTION {schema}.status(p_tenant uuid, p_rooms text[])
      RETURNS TABLE (unit text, state text, copied_at timestamptz, first_id text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      RETURN QUERY SELECT s.unit, s.state, s.copied_at, s.first_id
                     FROM {schema}.status(p_tenant, p_rooms, NULL::text[]) s;
    END $$
"""

# What a part is built from, for either origin: its latest change's stamp, its text, and
# the outside ids its text may name, which `put_part` checks again. A chat window's, as the
# chat copy made it; a meeting part's lines as "speaker: text", and the meeting's people.
_PART_INPUTS = """
    CREATE FUNCTION {schema}.part_inputs(p_tenant uuid, p_origin text, p_part uuid)
      RETURNS TABLE (need bigint, body text, mentions text[])
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, p_origin);
      IF p_origin = 'meetings' THEN
        RETURN QUERY
          SELECT p.need,
                 coalesce((SELECT string_agg(concat_ws(': ', nullif(l.speaker, ''), l.text),
                                             E'\\n' ORDER BY l.ord)
                             FROM {schema}.meeting_lines l
                            WHERE l.tenant_id = p_tenant AND l.part_id = p.id), ''),
                 coalesce((SELECT array_agg(mp.person ORDER BY mp.person)
                             FROM {schema}.meeting_people mp
                            WHERE mp.tenant_id = p_tenant AND mp.item_id = p.item_id), '{}')
            FROM {schema}.parts p
           WHERE p.tenant_id = p_tenant AND p.id = p_part AND p.origin = p_origin;
        RETURN;
      END IF;
      RETURN QUERY
        SELECT p.need,
               coalesce((SELECT string_agg(
                                  concat_ws(' ', nullif(m.text, ''),
                                            nullif(array_to_string(m.attachments, ' '), '')),
                                  E'\\n' ORDER BY m.sent_at, m.id)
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
"""

# A unit's whole copy, and why, as the chat upkeep made it, and a collection's meetings.
_DROP_UNIT = """
    CREATE FUNCTION {schema}.drop_unit(p_tenant uuid, p_origin text, p_unit text, p_why text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer; v_items integer;
    BEGIN
      PERFORM {schema}._unit_change(p_origin, p_unit, p_why,
                                    ARRAY['gone', 'no_access', 'left_out']);
      PERFORM {schema}._guard(p_tenant, p_origin);
      DELETE FROM {schema}.parts WHERE tenant_id = p_tenant AND origin = p_origin
                                   AND unit = p_unit;
      DELETE FROM {schema}.messages WHERE tenant_id = p_tenant AND unit = p_unit;
      GET DIAGNOSTICS v_count = ROW_COUNT;
      v_items := {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = p_origin AND i.unit = p_unit));
      v_count := v_count + v_items;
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
"""

# Erase the person from the workspace's copy: as the chat upkeep made it, and in each
# meeting that lists them, recorded for every later copy: the lines they spoke go and their
# name is cut from the rest and from the title, or, where their lines cannot be told
# apart, the whole meeting goes. How many messages, lines and whole meetings went or changed.
_ERASE_PERSON = """
    CREATE FUNCTION {schema}._erase_person(p_tenant uuid, p_keys text[], p_account uuid)
      RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    DECLARE
      v_ids text[] := {schema}._discord_ids(p_keys);
      v_stamp bigint;
      v_parts uuid[] := '{}';
      v_count integer := 0;
      v_n integer;
      v_lines boolean;
      i text;
      r record;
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
      v_stamp := nextval('{schema}.stamps');
      IF cardinality(v_ids) > 0 THEN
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
      END IF;
      FOR r IN SELECT mp.item_id, mp.person, mp.name, i.ext_id
                 FROM {schema}.meeting_people mp
                 JOIN {schema}.items i ON i.tenant_id = mp.tenant_id AND i.id = mp.item_id
                WHERE mp.tenant_id = p_tenant AND mp.person = ANY (coalesce(p_keys, '{}')) LOOP
        v_lines := {schema}._by_lines(r.name,
          ARRAY(SELECT x.name FROM {schema}.meeting_people x
                 WHERE x.tenant_id = p_tenant AND x.item_id = r.item_id),
          ARRAY(SELECT l.speaker FROM {schema}.meeting_lines l
                 WHERE l.tenant_id = p_tenant AND l.item_id = r.item_id));
        PERFORM {schema}._note_erased(p_tenant, r.ext_id, r.person, r.name, v_lines);
        IF NOT v_lines THEN
          v_count := v_count + {schema}._drop_items(p_tenant, ARRAY[r.item_id]);
          CONTINUE;
        END IF;
        DELETE FROM {schema}.meeting_lines l
         WHERE l.tenant_id = p_tenant AND l.item_id = r.item_id
           AND {schema}._spoke(l.speaker, r.name);
        GET DIAGNOSTICS v_n = ROW_COUNT;
        v_count := v_count + v_n;
        UPDATE {schema}.meeting_lines l SET text = {schema}._former(l.text, r.name)
         WHERE l.tenant_id = p_tenant AND l.item_id = r.item_id
           AND l.text IS DISTINCT FROM {schema}._former(l.text, r.name);
        UPDATE {schema}.items SET title = {schema}._former(title, r.name),
                                  stamp = greatest(stamp, v_stamp)
         WHERE tenant_id = p_tenant AND id = r.item_id;
        UPDATE {schema}.parts SET title = {schema}._former(title, r.name)
         WHERE tenant_id = p_tenant AND item_id = r.item_id;
        v_parts := v_parts || ARRAY(SELECT p.id FROM {schema}.parts p
                                     WHERE p.tenant_id = p_tenant AND p.item_id = r.item_id);
      END LOOP;
      DELETE FROM {schema}.meeting_people
       WHERE tenant_id = p_tenant AND person = ANY (coalesce(p_keys, '{}'));
      UPDATE {schema}.items
         SET named = ARRAY(SELECT x FROM unnest(named) x WHERE x <> ALL (p_keys))
       WHERE tenant_id = p_tenant AND named && coalesce(p_keys, '{}');
      PERFORM {schema}._empty_parts(p_tenant, v_parts, v_stamp);
      RETURN v_count;
    END $$
"""

# How many copied messages erasure would remove or change for `p_keys`, and in meetings
# what would go: each spoken line, or each whole meeting whose lines cannot be told apart.
_ERASE_PREVIEW = """
    CREATE FUNCTION {schema}.erase_preview(p_tenant uuid, p_keys text[])
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_ids text[] := {schema}._discord_ids(p_keys);
      v_prev text := current_setting('daimon.tenant_id', true);
      v_count integer := 0;
    BEGIN
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      IF cardinality(v_ids) > 0 THEN
        SELECT count(*) INTO v_count FROM {schema}.messages m
         WHERE m.tenant_id = p_tenant AND NOT m.deleted
           AND {schema}._names_any(m.author, m.mentions, m.text, v_ids);
      END IF;
      v_count := v_count + coalesce((
        SELECT sum(CASE WHEN {schema}._by_lines(mp.name,
                               ARRAY(SELECT x.name FROM {schema}.meeting_people x
                                      WHERE x.tenant_id = p_tenant AND x.item_id = mp.item_id),
                               ARRAY(SELECT l.speaker FROM {schema}.meeting_lines l
                                      WHERE l.tenant_id = p_tenant AND l.item_id = mp.item_id))
                        THEN (SELECT count(*) FROM {schema}.meeting_lines l
                               WHERE l.tenant_id = p_tenant AND l.item_id = mp.item_id
                                 AND {schema}._spoke(l.speaker, mp.name))
                        ELSE 1 END)
          FROM {schema}.meeting_people mp
         WHERE mp.tenant_id = p_tenant AND mp.person = ANY (coalesce(p_keys, '{}'))), 0);
      PERFORM {schema}._restore_tenant(v_prev);
      RETURN v_count;
    END $$
"""

_REPLACED = (
    (_SHOWN, "*_history_search.py", "{schema}._shown(", ""),
    (_OLD_ARM, "*_history_meaning_reads.py", "{schema}._arm(", ""),
    (_OLD_SEARCH, "*_history_meaning_reads.py", "{schema}.search(", "p_vector real[], p_room"),
    (_OLD_RELEASE, "*_history_meaning_reads.py", "{schema}.release(", "p_ids text[])"),
    (_OLD_STATUS, "*_history_meaning_reads.py", "{schema}.status(", ""),
    (_PART_INPUTS, "*_history_chat_copy.py", "{schema}.part_inputs(", ""),
    (_DROP_UNIT, "*_history_chat_upkeep.py", "{schema}.drop_unit(", ""),
    (_ERASE_PERSON, "*_history_chat_upkeep.py", "{schema}._erase_person(", ""),
    (_ERASE_PREVIEW, "*_history_chat_upkeep.py", "{schema}.erase_preview(", ""),
)
"""Each function this replaces in place, the migration whose body the downgrade puts back,
and the head (and, of two with one name, a part of the signature) that finds that body
among the migration's functions."""

_FUNCTIONS = (
    # Whether a transcript line's speaker is `p_name`, in any case.
    """
    CREATE FUNCTION {schema}._spoke(p_speaker text, p_name text) RETURNS boolean
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT coalesce(btrim(p_name), '') <> ''
             AND lower(btrim(coalesce(p_speaker, ''))) = lower(btrim(p_name))
    $$
    """,
    # `p_text` with the name `p_name`, as a whole word in any case, cut to "former member".
    r"""
    CREATE FUNCTION {schema}._former(p_text text, p_name text) RETURNS text
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT CASE WHEN coalesce(btrim(p_name), '') = '' THEN p_text
             ELSE regexp_replace(p_text, '\m' || regexp_replace(btrim(p_name),
                                 '([^[:alnum:][:space:]])', '\\\1', 'g') || '\M',
                                 'former member', 'gi') END
    $$
    """,
    # The workspace's keyed digest of `p_text`, with the salt its erased ids are kept under.
    """
    CREATE FUNCTION {schema}._digest(p_tenant uuid, p_text text) RETURNS bytea
      LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT sha256(s.salt || convert_to(p_text, 'UTF8')) FROM {schema}.erased_salts s
       WHERE s.tenant_id = p_tenant
    $$
    """,
    # Whether an erased person's lines can be told apart in a meeting: their name is plain
    # (Latin letters, with single spaces, hyphens or apostrophes between), at most one
    # participant (`p_names`) has it, and exactly one speaker label (`p_speakers`) equals it.
    # Anything else (two people of one name, no label or two labels, other scripts, a name
    # ending in a stop) removes the whole meeting instead.
    """
    CREATE FUNCTION {schema}._by_lines(p_name text, p_names text[], p_speakers text[])
      RETURNS boolean LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS $$
      SELECT coalesce(btrim(p_name), '') ~ '^[A-Za-z]+([ ''-][A-Za-z]+)*$'
             AND (SELECT count(*) FROM unnest(coalesce(p_names, '{}')) n
                   WHERE lower(btrim(n)) = lower(btrim(p_name))) <= 1
             AND (SELECT count(DISTINCT x) FROM unnest(coalesce(p_speakers, '{}')) x
                   WHERE lower(btrim(x)) = lower(btrim(p_name))) = 1
    $$
    """,
    # Record that the person with outside id `p_person` is erased from meeting `p_meeting`:
    # by their lines under the name `p_name`, or (`p_lines` false) the whole meeting. A
    # meeting once kept out whole stays out.
    """
    CREATE FUNCTION {schema}._note_erased(p_tenant uuid, p_meeting text, p_person text,
                                          p_name text, p_lines boolean)
      RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    BEGIN
      INSERT INTO {schema}.meeting_erasures AS e (tenant_id, meeting, person, name, whole)
      VALUES (p_tenant, p_meeting, {schema}._digest(p_tenant, p_person),
              CASE WHEN p_lines THEN {schema}._digest(p_tenant, lower(btrim(p_name))) END,
              NOT p_lines)
      ON CONFLICT (tenant_id, meeting, person) DO UPDATE
         SET whole = e.whole OR excluded.whole,
             name = CASE WHEN e.whole OR excluded.whole THEN NULL
                         ELSE coalesce(e.name, excluded.name) END;
    END $$
    """,
    # The meetings `p_items` and their lines, people, parts and read times; how many went.
    """
    CREATE FUNCTION {schema}._drop_items(p_tenant uuid, p_items uuid[]) RETURNS integer
      LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      DELETE FROM {schema}.meeting_reads r USING {schema}.items i
       WHERE r.tenant_id = p_tenant AND i.tenant_id = p_tenant AND i.id = ANY (p_items)
         AND i.origin = 'meetings' AND r.meeting = i.ext_id;
      DELETE FROM {schema}.parts WHERE tenant_id = p_tenant AND item_id = ANY (p_items);
      DELETE FROM {schema}.meeting_lines WHERE tenant_id = p_tenant AND item_id = ANY (p_items);
      DELETE FROM {schema}.meeting_people WHERE tenant_id = p_tenant AND item_id = ANY (p_items);
      DELETE FROM {schema}.items WHERE tenant_id = p_tenant AND id = ANY (p_items);
      GET DIAGNOSTICS v_count = ROW_COUNT;
      RETURN v_count;
    END $$
    """,
    # One meeting of collection `p_collection`, whole: its people (`p_keys`, `p_names`), its
    # lines (`p_speakers`, `p_lines`) and which part each line is in (`p_parts`, from 0).
    # Forward only by `p_stamp`. Unchanged, it writes only when it was read; changed (or
    # moved to another collection), its parts are emptied and hidden until rebuilt. Each
    # erased person it lists is recorded for it first; then every erasure recorded for it
    # is applied, whatever this copy lists: their lines are left out and their name cut, or,
    # where this copy does not show which lines are theirs, the meeting is removed and not
    # stored. Whether anything was written.
    """
    CREATE FUNCTION {schema}.put_meeting(
      p_tenant uuid, p_id text, p_collection text, p_title text, p_at timestamptz,
      p_keys text[], p_names text[], p_speakers text[], p_lines text[], p_parts integer[],
      p_stamp bigint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_unit text := 'meetings:' || p_collection;
      v_keys text[] := coalesce(p_keys, '{}');
      v_names text[] := coalesce(p_names, '{}');
      v_said text[] := coalesce(p_speakers, '{}');
      v_gone text[] := '{}';
      v_title text := coalesce(p_title, '');
      v_speakers text[];
      v_lines text[];
      v_parts integer[];
      v_people text[];
      v_known text[];
      v_old {schema}.items;
      v_item uuid;
      n text;
      r record;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      IF p_id IS NULL OR coalesce(p_collection, '') = '' OR p_at IS NULL OR p_stamp IS NULL THEN
        RAISE EXCEPTION 'put_meeting: a meeting, a collection, a time and a stamp are required';
      END IF;
      IF cardinality(v_keys) <> cardinality(v_names)
         OR cardinality(v_said) <> cardinality(coalesce(p_lines, '{}'))
         OR cardinality(coalesce(p_parts, '{}')) <> cardinality(coalesce(p_lines, '{}')) THEN
        RAISE EXCEPTION 'put_meeting: each person needs a name, and each line a speaker and part';
      END IF;
      FOR r IN SELECT DISTINCT ON (x.k) x.k, x.nm FROM unnest(v_keys, v_names) x(k, nm)
                WHERE {schema}._erased(p_tenant, x.k) ORDER BY x.k LOOP
        PERFORM {schema}._note_erased(p_tenant, p_id, r.k, r.nm,
                                      {schema}._by_lines(r.nm, v_names, v_said));
      END LOOP;
      FOR r IN SELECT e.name, e.whole FROM {schema}.meeting_erasures e
                WHERE e.tenant_id = p_tenant AND e.meeting = p_id LOOP
        n := NULL;
        IF NOT r.whole THEN
          SELECT lower(btrim(x)) INTO n FROM unnest(v_names || v_said) x
           WHERE {schema}._digest(p_tenant, lower(btrim(x))) = r.name LIMIT 1;
        END IF;
        IF n IS NULL OR NOT {schema}._by_lines(n, v_names, v_said) THEN
          UPDATE {schema}.meeting_erasures SET whole = true, name = NULL
           WHERE tenant_id = p_tenant AND meeting = p_id;
          PERFORM {schema}._drop_items(p_tenant, ARRAY(
            SELECT i.id FROM {schema}.items i
             WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.ext_id = p_id));
          RETURN false;
        END IF;
        v_gone := v_gone || n;
      END LOOP;
      SELECT coalesce(array_agg(coalesce(x.s, '') ORDER BY x.o), '{}'),
             coalesce(array_agg(coalesce(x.l, '') ORDER BY x.o), '{}'),
             coalesce(array_agg(x.pt ORDER BY x.o), '{}')
        INTO v_speakers, v_lines, v_parts
        FROM unnest(v_said, coalesce(p_lines, '{}'), coalesce(p_parts, '{}'))
               WITH ORDINALITY AS x(s, l, pt, o)
       WHERE lower(btrim(coalesce(x.s, ''))) <> ALL (v_gone);
      FOREACH n IN ARRAY v_gone LOOP
        v_title := {schema}._former(v_title, n);
        v_lines := ARRAY(SELECT {schema}._former(l, n) FROM unnest(v_lines) WITH ORDINALITY x(l, o)
                          ORDER BY o);
      END LOOP;
      SELECT coalesce(array_agg(DISTINCT x.k ORDER BY x.k), '{}') INTO v_people
        FROM unnest(v_keys) x(k) WHERE NOT {schema}._erased(p_tenant, x.k);
      INSERT INTO {schema}.meeting_reads AS m (tenant_id, meeting) VALUES (p_tenant, p_id)
      ON CONFLICT (tenant_id, meeting) DO UPDATE SET read_at = now();
      SELECT * INTO v_old FROM {schema}.items
       WHERE tenant_id = p_tenant AND origin = 'meetings' AND ext_id = p_id FOR UPDATE;
      IF FOUND THEN
        IF p_stamp <= v_old.stamp THEN
          RETURN false;
        END IF;
        v_item := v_old.id;
        SELECT coalesce(array_agg(l.speaker || E'\\x1f' || l.text || E'\\x1f' || l.part_id::text
                                  ORDER BY l.ord), '{}')
          INTO v_known FROM {schema}.meeting_lines l
         WHERE l.tenant_id = p_tenant AND l.item_id = v_item;
        IF v_old.unit = v_unit AND v_old.title = v_title AND v_old.at = p_at
           AND v_old.state = 'shown' AND v_old.named = v_people
           AND v_known = ARRAY(SELECT x.s || E'\\x1f' || x.l || E'\\x1f'
                                      || md5(v_item::text || ':' || x.pt)::uuid::text
                                 FROM unnest(v_speakers, v_lines, v_parts)
                                      WITH ORDINALITY x(s, l, pt, o) ORDER BY x.o)
           AND (SELECT coalesce(array_agg(mp.person || E'\\x1f' || mp.name ORDER BY mp.person),
                                '{}')
                  FROM {schema}.meeting_people mp
                 WHERE mp.tenant_id = p_tenant AND mp.item_id = v_item)
               = ARRAY(SELECT DISTINCT ON (x.k) x.k || E'\\x1f' || coalesce(x.nm, '')
                         FROM unnest(v_keys, v_names) x(k, nm)
                        WHERE x.k = ANY (v_people) ORDER BY x.k) THEN
          RETURN false;
        END IF;
        UPDATE {schema}.items
           SET unit = v_unit, read_key = v_unit, at = p_at, title = v_title, named = v_people,
               state = 'shown', stamp = p_stamp
         WHERE tenant_id = p_tenant AND id = v_item;
        DELETE FROM {schema}.meeting_lines WHERE tenant_id = p_tenant AND item_id = v_item;
        DELETE FROM {schema}.meeting_people WHERE tenant_id = p_tenant AND item_id = v_item;
        DELETE FROM {schema}.parts
         WHERE tenant_id = p_tenant AND item_id = v_item AND ord <> ALL (v_parts || 0);
        PERFORM {schema}._empty_parts(p_tenant, ARRAY(
          SELECT p.id FROM {schema}.parts p WHERE p.tenant_id = p_tenant AND p.item_id = v_item),
          p_stamp);
      ELSE
        v_item := gen_random_uuid();
        INSERT INTO {schema}.items (tenant_id, id, origin, ext_id, unit, read_key, at, title,
                                    named, stamp)
        VALUES (p_tenant, v_item, 'meetings', p_id, v_unit, v_unit, p_at, v_title, v_people,
                p_stamp);
      END IF;
      INSERT INTO {schema}.meeting_people (tenant_id, item_id, person, name)
      SELECT DISTINCT ON (x.k) p_tenant, v_item, x.k, coalesce(x.nm, '')
        FROM unnest(v_keys, v_names) x(k, nm) WHERE x.k = ANY (v_people) ORDER BY x.k;
      INSERT INTO {schema}.meeting_lines (tenant_id, item_id, ord, part_id, speaker, text)
      SELECT p_tenant, v_item, x.o, md5(v_item::text || ':' || x.pt)::uuid, x.s, x.l
        FROM unnest(v_speakers, v_lines, v_parts) WITH ORDINALITY x(s, l, pt, o);
      INSERT INTO {schema}.parts AS t (tenant_id, id, origin, unit, read_key, item_id, ord, at,
                                       title, need)
      SELECT p_tenant, md5(v_item::text || ':' || pt)::uuid, 'meetings', v_unit, v_unit, v_item,
             pt, p_at, v_title, p_stamp
        FROM (SELECT DISTINCT pt FROM unnest(v_parts || 0) pt) x
      ON CONFLICT (tenant_id, id) DO UPDATE
         SET unit = excluded.unit, read_key = excluded.read_key, at = excluded.at,
             title = excluded.title, need = greatest(t.need, excluded.need);
      RETURN true;
    END $$
    """,
    # A meeting deleted or withdrawn at the recorder, or moved out of every collection a
    # Space holds: removed whole. Whether it was stored.
    """
    CREATE FUNCTION {schema}.drop_meeting(p_tenant uuid, p_id text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      RETURN {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.ext_id = p_id)) > 0;
    END $$
    """,
    # Of the meetings `p_ids`, the stored ones with the collection each is stored in and
    # when it was last read, and those kept out whole by an erasure (no collection, `erased`).
    """
    CREATE FUNCTION {schema}.stored_meetings(p_tenant uuid, p_ids text[])
      RETURNS TABLE (id text, collection text, read_at timestamptz, erased boolean)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      RETURN QUERY
        SELECT i.ext_id, substr(i.unit, 10), r.read_at, false FROM {schema}.items i
          LEFT JOIN {schema}.meeting_reads r
            ON r.tenant_id = p_tenant AND r.meeting = i.ext_id
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings'
           AND i.ext_id = ANY (coalesce(p_ids, '{}'))
        UNION ALL
        SELECT DISTINCT e.meeting, NULL::text, NULL::timestamptz, true
          FROM {schema}.meeting_erasures e
         WHERE e.tenant_id = p_tenant AND e.whole AND e.meeting = ANY (coalesce(p_ids, '{}'));
    END $$
    """,
    # The collections the store keeps any copy of (a pass, or a meeting), by unit.
    """
    CREATE FUNCTION {schema}.meeting_units(p_tenant uuid) RETURNS TABLE (unit text)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      RETURN QUERY
        SELECT u.unit FROM {schema}.passes u
         WHERE u.tenant_id = p_tenant AND u.origin = 'meetings' AND u.unit <> 'meetings:'
        UNION
        SELECT i.unit FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings';
    END $$
    """,
    # Meetings a whole listing under way showed in a collection's unit, kept across passes.
    """
    CREATE FUNCTION {schema}.put_listed(p_tenant uuid, p_unit text, p_ids text[])
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      INSERT INTO {schema}.passes (tenant_id, origin, unit) VALUES (p_tenant, 'meetings', p_unit)
      ON CONFLICT DO NOTHING;
      INSERT INTO {schema}.listing_seen (tenant_id, origin, unit, ext_id)
      SELECT p_tenant, 'meetings', p_unit, x FROM unnest(coalesce(p_ids, '{}')) x
      ON CONFLICT DO NOTHING;
    END $$
    """,
    # The whole listing ended: the stored meetings of the unit it did not show are removed;
    # how many. The next listing starts with nothing seen.
    """
    CREATE FUNCTION {schema}.sweep_listed(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      v_count := {schema}._drop_items(p_tenant, ARRAY(
        SELECT i.id FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.unit = p_unit
           AND NOT EXISTS (SELECT 1 FROM {schema}.listing_seen s
                            WHERE s.tenant_id = p_tenant AND s.origin = 'meetings'
                              AND s.unit = p_unit AND s.ext_id = i.ext_id)));
      DELETE FROM {schema}.listing_seen
       WHERE tenant_id = p_tenant AND origin = 'meetings' AND unit = p_unit;
      RETURN v_count;
    END $$
    """,
    # The recorder's collections as its last listing showed them.
    """
    CREATE FUNCTION {schema}.put_collections(p_tenant uuid, p_ids text[], p_names text[])
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      DELETE FROM {schema}.recorder_collections
       WHERE tenant_id = p_tenant AND collection <> ALL (coalesce(p_ids, '{}'));
      INSERT INTO {schema}.recorder_collections AS c (tenant_id, collection, name)
      SELECT DISTINCT ON (x.i) p_tenant, x.i, coalesce(x.n, '')
        FROM unnest(coalesce(p_ids, '{}'), coalesce(p_names, '{}')) x(i, n) ORDER BY x.i
      ON CONFLICT (tenant_id, collection) DO UPDATE SET name = excluded.name;
    END $$
    """,
    # The recorder said meeting `p_meeting` changed, in delivery `p_delivery`, in collection
    # `p_collection` (or, when the delivery names none, the one it is stored in). Recorded
    # once, only for a collection of `p_held` (those the workspace's Spaces hold), and only
    # while fewer than 1,000 deliveries wait: one beyond is dropped, never one that waits
    # (the listing finds its meeting). Admission is one at a time per workspace, under a
    # transaction lock, so the cap holds under concurrent deliveries. Whether it was
    # recorded. For Daimon's own login (the webhook).
    """
    CREATE FUNCTION {schema}.note_meeting(p_tenant uuid, p_delivery text, p_meeting text,
                                          p_collection text, p_held text[])
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_prev text := current_setting('daimon.tenant_id', true);
      v_collection text := nullif(p_collection, '');
      v_new boolean := false;
    BEGIN
      IF p_tenant IS NULL OR coalesce(p_delivery, '') = '' OR coalesce(p_meeting, '') = '' THEN
        RAISE EXCEPTION 'note_meeting: a workspace, a delivery and a meeting are required';
      END IF;
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
      PERFORM pg_advisory_xact_lock({schema}.lock_key(p_tenant, '*deliveries*'));
      IF v_collection IS NULL THEN
        SELECT substr(i.unit, 10) INTO v_collection FROM {schema}.items i
         WHERE i.tenant_id = p_tenant AND i.origin = 'meetings' AND i.ext_id = p_meeting;
      END IF;
      DELETE FROM {schema}.meeting_deliveries
       WHERE tenant_id = p_tenant
         AND (read_at < now() - interval '1 day'
              OR (read_at IS NULL AND received_at < now() - interval '7 days'));
      IF v_collection IS NOT NULL AND v_collection = ANY (coalesce(p_held, '{}'))
         AND (SELECT count(*) FROM {schema}.meeting_deliveries
               WHERE tenant_id = p_tenant AND read_at IS NULL) < 1000 THEN
        INSERT INTO {schema}.meeting_deliveries (tenant_id, delivery, meeting)
        VALUES (p_tenant, p_delivery, p_meeting) ON CONFLICT DO NOTHING;
        v_new := FOUND;
      END IF;
      PERFORM {schema}._restore_tenant(v_prev);
      RETURN v_new;
    END $$
    """,
    # Unread deliveries, oldest first: each delivery, its meeting and when it came. Every
    # meetings pass calls it, so it also forgets the deliveries that are done with: one read
    # a day ago, and one unread for 7 days, whether or not any other delivery comes.
    """
    CREATE FUNCTION {schema}.meeting_changes(p_tenant uuid, p_limit integer)
      RETURNS TABLE (delivery text, meeting text, received_at timestamptz)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      DELETE FROM {schema}.meeting_deliveries x
       WHERE x.tenant_id = p_tenant
         AND (x.read_at < now() - interval '1 day'
              OR (x.read_at IS NULL AND x.received_at < now() - interval '7 days'));
      RETURN QUERY SELECT d.delivery, d.meeting, d.received_at
                     FROM {schema}.meeting_deliveries d
                    WHERE d.tenant_id = p_tenant AND d.read_at IS NULL
                    ORDER BY d.received_at, d.delivery LIMIT p_limit;
    END $$
    """,
    # The deliveries `p_deliveries` were dealt with: only those, never one that came after
    # the worker took them. A delivery read a day ago is forgotten (its signature's time
    # window closed long before, so a replay is refused anyway), and one unread for 7 days.
    """
    CREATE FUNCTION {schema}.changes_read(p_tenant uuid, p_deliveries text[])
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'meetings');
      UPDATE {schema}.meeting_deliveries SET read_at = now()
       WHERE tenant_id = p_tenant AND delivery = ANY (coalesce(p_deliveries, '{}'))
         AND read_at IS NULL;
      DELETE FROM {schema}.meeting_deliveries
       WHERE tenant_id = p_tenant
         AND (read_at < now() - interval '1 day'
              OR (read_at IS NULL AND received_at < now() - interval '7 days'));
    END $$
    """,
    # The windows a place may see that match a query, as the meaning search made it, and
    # the parts of the meetings of the collections `p_meetings` (units) whose copy shows,
    # when the search names no room or author. `v_may` is the one rule for both ways.
    """
    CREATE FUNCTION {schema}._arm(p_tenant uuid, p_rooms text[], p_threads text[], p_query text,
                                  p_vector real[], p_room text, p_author text,
                                  p_since timestamptz, p_until timestamptz, p_limit integer,
                                  p_meetings text[])
      RETURNS TABLE (id uuid, score real, at timestamptz)
      LANGUAGE plpgsql STABLE SET search_path = pg_catalog AS $$
    DECLARE
      v_may constant text := $may$
        p.tenant_id = $1 AND NOT p.hidden
        AND ($8 IS NULL OR p.at >= $8) AND ($9 IS NULL OR p.at < $9)
        AND ((p.origin = 'discord'
              AND p.read_key IN (SELECT s.unit FROM {schema}._shown($1, $2) s)
              AND ($6 IS NULL OR p.read_key = $6)
              AND EXISTS (SELECT 1 FROM {schema}.messages m
                           WHERE m.tenant_id = $1 AND m.part_id = p.id AND NOT m.deleted
                             AND NOT {schema}._shut(m.thread, $3)
                             AND ($7 IS NULL OR m.author = $7)))
          OR (p.origin = 'meetings' AND $6 IS NULL AND $7 IS NULL
              AND p.read_key IN (SELECT s.unit FROM {schema}._shown($1, $11) s)
              AND EXISTS (SELECT 1 FROM {schema}.items i
                           WHERE i.tenant_id = $1 AND i.id = p.item_id
                             AND i.state = 'shown')))
      $may$;
      v_vector name;
    BEGIN
      IF p_vector IS NULL THEN
        RETURN QUERY EXECUTE
          'SELECT p.id, ts_rank(p.tsv, q.tsq), p.at FROM {schema}.parts p,'
          ' (SELECT {schema}._any_word(''english'', $4) AS tsq) q'
          ' WHERE q.tsq IS NOT NULL AND p.tsv @@ q.tsq AND ' || v_may ||
          ' ORDER BY 2 DESC, p.at DESC, p.id LIMIT $10'
          USING p_tenant, p_rooms, p_threads, p_query, p_vector, p_room, p_author, p_since,
                p_until, p_limit, p_meetings;
        RETURN;
      END IF;
      SELECT n.nspname INTO v_vector FROM pg_extension e
        JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector';
      IF v_vector IS NULL THEN
        RETURN;
      END IF;
      BEGIN
        PERFORM set_config('hnsw.ef_search', '{depth}', true);
      EXCEPTION WHEN OTHERS THEN NULL;
      END;
      BEGIN
        PERFORM set_config('hnsw.iterative_scan', 'relaxed_order', true);
      EXCEPTION WHEN OTHERS THEN NULL;
      END;
      RETURN QUERY EXECUTE format(
        'SELECT x.id, x.score, x.at FROM (SELECT p.id, p.at, (1 - (p.embedding::%1$I.vector(%2$s)'
        ' OPERATOR(%1$I.<=>) $5::%1$I.vector(%2$s)))::real AS score FROM {schema}.parts p'
        ' WHERE p.embedding IS NOT NULL AND %3$s ORDER BY p.embedding::%1$I.vector(%2$s)'
        ' OPERATOR(%1$I.<=>) $5::%1$I.vector(%2$s) LIMIT $10) x'
        ' ORDER BY x.score DESC, x.id', v_vector, {dimensions}, v_may)
        USING p_tenant, p_rooms, p_threads, p_query, p_vector, p_room, p_author, p_since,
              p_until, p_limit, p_meetings;
    END $$
    """,
    """
    CREATE FUNCTION {schema}.search(p_tenant uuid, p_rooms text[], p_threads text[],
                                    p_query text, p_vector real[], p_room text, p_author text,
                                    p_since timestamptz, p_until timestamptz, p_limit integer,
                                    p_meetings text[])
      RETURNS TABLE (part_id uuid, rank integer)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      IF p_vector IS NOT NULL AND coalesce(array_length(p_vector, 1), 0) <> {dimensions} THEN
        RAISE EXCEPTION 'search: a query vector has {dimensions} numbers';
      END IF;
      RETURN QUERY
        WITH ranks AS (
          SELECT w.id, row_number() OVER (ORDER BY w.score DESC, w.at DESC, w.id) AS r
            FROM {schema}._arm(p_tenant, p_rooms, p_threads, p_query, NULL, p_room, p_author,
                               p_since, p_until, {depth}, p_meetings) w
          UNION ALL
          SELECT n.id, row_number() OVER (ORDER BY n.score DESC, n.id)
            FROM {schema}._arm(p_tenant, p_rooms, p_threads, NULL, p_vector, p_room, p_author,
                               p_since, p_until, {depth}, p_meetings) n
           WHERE p_vector IS NOT NULL)
        SELECT f.id, (row_number() OVER (ORDER BY f.score DESC, f.best, f.id))::integer
          FROM (SELECT r.id, sum(1.0 / ({k} + r.r)) AS score, min(r.r) AS best
                  FROM ranks r GROUP BY r.id) f
         ORDER BY 2 LIMIT least(greatest(coalesce(p_limit, 10), 1), 50);
    END $$
    """,
    # How the copy stands of each of the rooms `p_rooms` (as the meaning search's status
    # said) and of the collections `p_meetings` (units), with a collection's name. A
    # collection whose last pass found the recorder's sign-in refused is `sign_in`.
    """
    CREATE FUNCTION {schema}.status(p_tenant uuid, p_rooms text[], p_meetings text[])
      RETURNS TABLE (unit text, state text, copied_at timestamptz, first_id text, name text)
      LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    DECLARE v_units text[] := coalesce(p_rooms, '{}') || coalesce(p_meetings, '{}');
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      RETURN QUERY
        SELECT r.unit,
               CASE WHEN u.unit IS NULL THEN 'not_copied'
                    WHEN u.gone_at IS NOT NULL THEN 'gone'
                    WHEN u.no_access_since IS NOT NULL THEN 'unreadable'
                    WHEN r.unit LIKE 'meetings:%' AND u.note = 'sign_in' THEN 'sign_in'
                    WHEN r.unit IN (SELECT s.unit FROM {schema}._shown(p_tenant, v_units) s)
                      THEN 'shown'
                    WHEN NOT u.first_copy_done THEN 'copying'
                    ELSE 'stale' END,
               u.complete_at,
               CASE WHEN r.unit LIKE 'discord:%' THEN
                 (SELECT m.id FROM {schema}.messages m
                   WHERE m.tenant_id = p_tenant AND m.room = r.unit AND NOT m.deleted
                   ORDER BY m.id::numeric LIMIT 1) END,
               (SELECT c.name FROM {schema}.recorder_collections c
                 WHERE c.tenant_id = p_tenant AND 'meetings:' || c.collection = r.unit)
          FROM (SELECT DISTINCT x AS unit FROM unnest(v_units) x) r
          LEFT JOIN {schema}.passes u
            ON u.tenant_id = p_tenant AND u.origin = split_part(r.unit, ':', 1)
           AND u.unit = r.unit
         ORDER BY r.unit;
    END $$
    """,
    # The one release, as the meaning search made it, and the meeting parts of the
    # collections `p_meetings` (units): each with its source and title. A meeting part is
    # released only while its collection's copy shows; it comes in a search or an opened
    # part, never in a reading of messages (`p_ids`).
    """
    CREATE FUNCTION {schema}.release(p_tenant uuid, p_account uuid, p_place text, p_tool text,
                                     p_parts uuid[], p_rooms text[], p_threads text[],
                                     p_query text, p_within interval, p_checked text[],
                                     p_stamps bigint[], p_denied text[], p_after text,
                                     p_through text, p_ids text[], p_meetings text[])
      RETURNS TABLE (part_id uuid, id text, unit text, room text, thread text,
                     sent_at timestamptz, author text, author_is_bot boolean, text text,
                     edited_at timestamptz, attachments text[], matched boolean,
                     origin text, title text)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    DECLARE v_receipt uuid := gen_random_uuid(); v_units text[];
    BEGIN
      PERFORM {schema}._scoped(p_tenant);
      IF p_place IS NULL OR p_tool IS NULL OR p_within IS NULL THEN
        RAISE EXCEPTION 'release: a place, a tool and a bound are required';
      END IF;
      PERFORM pg_advisory_xact_lock_shared({schema}.lock_key(p_tenant, '*erasure*'));
      v_units := ARRAY(
        SELECT u.unit FROM {schema}.passes u JOIN {schema}.origins o ON o.origin = u.origin
         WHERE u.tenant_id = p_tenant AND u.origin = split_part(u.unit, ':', 1)
           AND u.unit = ANY (coalesce(p_rooms, '{}') || coalesce(p_meetings, '{}'))
           AND u.unit <> ALL (coalesce(p_denied, '{}'))
           AND u.no_access_since IS NULL AND u.gone_at IS NULL
           AND u.complete_at >= statement_timestamp() - o.max_age
         ORDER BY u.unit
           FOR SHARE OF u NOWAIT);
      RETURN QUERY
      WITH cand AS (
        SELECT x.pid, x.ord::integer AS ord
          FROM unnest(coalesce(p_parts, '{}')) WITH ORDINALITY AS x(pid, ord)),
      ok AS MATERIALIZED (
        SELECT c.ord, p.id AS pid, p.origin, p.unit, p.at, p.title, p.text, p.tsv, p.item_id
          FROM cand c JOIN {schema}.parts p ON p.tenant_id = p_tenant AND p.id = c.pid
         WHERE NOT p.hidden AND p.read_key = ANY (v_units)
           AND (p.origin = 'discord'
                OR (p.origin = 'meetings' AND p.read_key = ANY (coalesce(p_meetings, '{}'))))
           FOR SHARE OF p NOWAIT),
      meet AS MATERIALIZED (
        SELECT ok.ord, ok.pid, i.ext_id, ok.unit, ok.at, ok.title, ok.text, ok.tsv
          FROM ok JOIN {schema}.items i ON i.tenant_id = p_tenant AND i.id = ok.item_id
         WHERE ok.origin = 'meetings' AND p_ids IS NULL AND i.state = 'shown'
           FOR SHARE OF i NOWAIT),
      confirmed AS (
        SELECT c.id, c.stamp FROM unnest(coalesce(p_checked, '{}'),
                                         coalesce(p_stamps, '{}')) AS c(id, stamp)),
      msgs AS MATERIALIZED (
        SELECT ok.ord, m.part_id, m.id, m.unit, m.room, m.thread, m.sent_at, m.author,
               m.author_is_bot, m.text, m.edited_at, m.attachments, m.tsv
          FROM ok JOIN {schema}.messages m ON m.tenant_id = p_tenant AND m.part_id = ok.pid
         WHERE ok.origin = 'discord'
           AND NOT m.deleted AND NOT {schema}._shut(m.thread, p_threads)
           AND m.room <> ALL (coalesce(p_denied, '{}'))
           AND (p_after IS NULL OR m.id::numeric > p_after::numeric)
           AND (p_through IS NULL OR m.id::numeric <= p_through::numeric)
           AND (p_ids IS NULL OR m.id = ANY (p_ids))
           AND NOT {schema}._erased(p_tenant, 'discord::' || m.author)
           AND ({schema}._seen(p_tenant, m.room, m.id, p_within)
                OR (m.id, m.stamp) IN (SELECT c.id, c.stamp FROM confirmed c))
           FOR SHARE OF m NOWAIT),
      r AS (
        INSERT INTO {schema}.receipts (id, tenant_id, account_id, place, tool, outcome)
        VALUES (v_receipt, p_tenant, p_account, p_place, p_tool,
                CASE WHEN EXISTS (SELECT 1 FROM msgs) OR EXISTS (SELECT 1 FROM meet)
                     THEN 'released' ELSE 'nothing' END)
        RETURNING id),
      ri AS (
        INSERT INTO {schema}.receipt_items (receipt_id, tenant_id, ord, part_id, why)
        SELECT (SELECT r.id FROM r), p_tenant, row_number() OVER (ORDER BY g.ord), g.part_id,
               'source'
          FROM (SELECT DISTINCT msgs.ord, msgs.part_id FROM msgs
                UNION SELECT meet.ord, meet.pid FROM meet) g
        RETURNING 1)
      SELECT x.part_id, x.id, x.unit, x.room, x.thread, x.sent_at, x.author, x.author_is_bot,
             x.text, x.edited_at, x.attachments, x.matched, x.origin, x.title
        FROM (SELECT msgs.ord, msgs.part_id, msgs.id, msgs.unit, msgs.room, msgs.thread,
                     msgs.sent_at, msgs.author, msgs.author_is_bot, msgs.text, msgs.edited_at,
                     msgs.attachments,
                     coalesce(msgs.tsv @@ {schema}._any_word('simple', p_query), false)
                       AS matched,
                     'discord'::text AS origin, NULL::text AS title
                FROM msgs
              UNION ALL
              SELECT meet.ord, meet.pid, meet.ext_id, meet.unit, meet.unit, NULL, meet.at, '',
                     false, meet.text, NULL, '{}'::text[],
                     coalesce(meet.tsv @@ {schema}._any_word('english', p_query), false),
                     'meetings', meet.title
                FROM meet) x
       WHERE (SELECT count(*) FROM ri) >= 0 AND EXISTS (SELECT 1 FROM r)
       ORDER BY x.ord, x.sent_at, CASE WHEN x.origin = 'discord' THEN x.id::numeric END, x.id;
    END $$
    """,
)

_READS = (
    "{schema}.search(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,integer,"
    "text[])",
    "{schema}.status(uuid,text[],text[])",
    "{schema}.release(uuid,uuid,text,text,uuid[],text[],text[],text,interval,text[],bigint[],"
    "text[],text,text,text[],text[])",
)

_WRITES = (
    "{schema}.put_meeting(uuid,text,text,text,timestamptz,text[],text[],text[],text[],"
    "integer[],bigint)",
    "{schema}.drop_meeting(uuid,text)",
    "{schema}.stored_meetings(uuid,text[])",
    "{schema}.meeting_units(uuid)",
    "{schema}.put_listed(uuid,text,text[])",
    "{schema}.sweep_listed(uuid,text)",
    "{schema}.put_collections(uuid,text[],text[])",
    "{schema}.meeting_changes(uuid,integer)",
    "{schema}.changes_read(uuid,text[])",
)

_CALLERS = (
    *((routine, "reader") for routine in _READS),
    *((routine, "sync_writer") for routine in _WRITES),
    ("{schema}.note_meeting(uuid,text,text,text,text[])", "daimon"),
)

_DROPS = (
    "FUNCTION {schema}.note_meeting(uuid,text,text,text,text[])",
    *(f"FUNCTION {routine}" for routine in reversed(_WRITES)),
    *(f"FUNCTION {routine}" for routine in reversed(_READS)),
    "FUNCTION {schema}._arm(uuid,text[],text[],text,real[],text,text,timestamptz,timestamptz,"
    "integer,text[])",
    "FUNCTION {schema}._drop_items(uuid,uuid[])",
    "FUNCTION {schema}._note_erased(uuid,text,text,text,boolean)",
    "FUNCTION {schema}._by_lines(text,text[],text[])",
    "FUNCTION {schema}._digest(uuid,text)",
    "FUNCTION {schema}._former(text,text)",
    "FUNCTION {schema}._spoke(text,text)",
    "TABLE {schema}.meeting_reads",
    "TABLE {schema}.meeting_erasures",
    "TABLE {schema}.meeting_deliveries",
    "TABLE {schema}.meeting_people",
    "TABLE {schema}.meeting_lines",
)


def _module(pattern: str) -> ModuleType:
    """An earlier store migration, whose functions this one replaces or puts back."""
    (path,) = Path(__file__).parent.glob(pattern)
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _filled(sql: str, schema: str, tenants: str = "") -> str:
    for key, value in {
        "{schema}": schema,
        "{tenants}": tenants,
        "{dimensions}": str(DIMENSIONS),
        "{depth}": str(ARM_DEPTH),
        "{k}": str(FUSION_K),
    }.items():
        sql = sql.replace(key, value)
    return sql


def _replacing(sql: str, schema: str) -> str:
    return _filled(sql, schema).replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1)


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """Every statement that adds the meetings copy to the store in `schema`, in order,
    beside the workspaces table `tenants`; the replaced functions are apart (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [_filled(sql, schema, tenants) for sql in (*_TABLES, *_FUNCTIONS, *callers)]


def first_bodies(schema: str = SCHEMA) -> list[str]:
    """The replaced functions as the earlier migrations made them, for the downgrade."""
    out: list[str] = []
    for _, pattern, head, signature in _REPLACED:
        functions = _module(pattern)._FUNCTIONS  # pyright: ignore[reportPrivateUsage]
        (body,) = (
            sql
            for sql in functions
            if f"FUNCTION {head}" in sql and signature in sql.split("RETURNS", 1)[0]
        )
        out.append(_replacing(body, schema))
    return out


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the new tables and functions to the store's roles that exist; logs what is
    missing."""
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
    """Run `sqls` as the owner of the store's tables, as replacing or dropping what was
    settled onto the owner role needs (the restricted migrating login holds it with SET,
    not INHERIT); its own role is set back after."""
    owner, me, role = (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT pg_get_userbyid(c.relowner), current_user, current_setting('role')"
                " FROM pg_class c WHERE c.oid = CAST(:t AS regclass)"
            ),
            {"t": f"{schema}.parts"},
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
    """Add the meetings tables and functions beside the current schema's `tenants`, make the
    replaced functions read them, then settle the store."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign keys lock `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    as_table_owner(schema, *(_replacing(sql, schema) for sql, _, _, _ in _REPLACED))
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop the meetings copy and what this added; put the replaced functions back."""
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    # Every workspace's rows: the owner reads its forced tables only with row security
    # lifted, for this transaction's deletes alone.
    forced = ("items", "passes")
    as_table_owner(
        schema,
        *(f"ALTER TABLE {schema}.{t} NO FORCE ROW LEVEL SECURITY" for t in forced),
        f"DELETE FROM {schema}.parts WHERE origin = 'meetings'",
        f"DELETE FROM {schema}.items WHERE origin = 'meetings'",
        f"DELETE FROM {schema}.listing_seen WHERE origin = 'meetings'",
        f"DELETE FROM {schema}.passes WHERE origin = 'meetings'",
        f"DELETE FROM {schema}.recorder_collections",
        *(f"ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY" for t in forced),
        *first_bodies(schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )
    settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
