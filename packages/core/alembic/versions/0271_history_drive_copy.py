"""The history store's copy of the Drive folders the workspace's Spaces hold.

The `history_sync` worker copies the files under each Drive folder a Space names: each
file's name, its text where Drive exports it, who it is shared with, and who last changed
it. A file is one `items` row of origin `drive`, whatever folders reach it, with read key
`gfile:<id>` (its unit too), marked `live`: before a person sees it, it is opened in Drive as
them. Its text is in parts of about 1,000 characters, embedded by the same meaning path.

- `drive_files` keeps what the last listing said of each file (its name, type, when and by
  whom it was last changed, Drive's version, whether it is in the trash) and when its
  sharing and text were last read. `drive_roots` keeps which named folders reach it, so a
  place's read can ask for the files under the folders its Spaces hold.
- Its grants (`keys`, `grants`) are replaced whole on each read: `everyone` for a share
  with the workspace's all-members group, its own domain or anyone (with discovery on),
  and `identity` with `email::<address>` for each person of the workspace's own domains.
- Writes, as `sync_writer`, behind the store's guard: `put_drive_listed` (a listing page:
  the files' facts, their folder, and at once the name and the trash of a stored file),
  `drive_due` (files whose sharing or text is due a read), `put_drive_file` (sharing and
  text, whole, forward by stamp), `drive_tried`, `hold_drive_file` (Drive no longer opens
  it: hidden and kept), `sweep_drive` (a whole listing of a folder ended: what it did not
  show leaves the folder, and a file no folder reaches is removed), `drop_drive_root` (a
  folder no Space names), `drive_units` and `drive_kept`.
- Erasure reaches the copy: the person's `identity` grants go, and "last changed by"
  forgets their address and name. Neither comes back on a later read.

`_erase_person` and `erase_preview` are replaced in place, as the owner: each body is the
meetings migration's with the changes in `_CHANGES`. The downgrade drops the Drive copy
and puts those bodies back.

Revision ID: 0271_history_drive_copy
Revises: 0270_history_company_posts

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

revision: str = "0271_history_drive_copy"
down_revision: str | None = "0270_history_company_posts"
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

# `{schema}` and `{tenants}` are filled in with plain `str.replace`.
_TABLES = (
    # What the last listing said of each file, and when its sharing and text were read.
    # `version` is Drive's; `read_version` the version whose text is stored. `modified_by`
    # is the person key (`email::<address>`) of who last changed it. `tried_at`: its last
    # read failed then, so other files go first for an hour. `held_at`: Drive answered that
    # it no longer exists or is not the reader's; a listing that shows it again clears it.
    """
    CREATE TABLE {schema}.drive_files (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      ext_id text NOT NULL,
      name text NOT NULL,
      mime text NOT NULL,
      modified_at timestamptz NOT NULL,
      version bigint NOT NULL,
      size bigint,
      trashed boolean NOT NULL DEFAULT false,
      modified_by text,
      modified_by_name text,
      read_version bigint,
      read_at timestamptz,
      tried_at timestamptz,
      held_at timestamptz,
      PRIMARY KEY (tenant_id, ext_id))
    """,
    # Which named folder (`root`, a Drive folder id) reaches each file, at any depth.
    """
    CREATE TABLE {schema}.drive_roots (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      ext_id text NOT NULL,
      root text NOT NULL,
      PRIMARY KEY (tenant_id, ext_id, root),
      FOREIGN KEY (tenant_id, ext_id) REFERENCES {schema}.drive_files ON DELETE CASCADE)
    """,
    "CREATE INDEX drive_roots_root ON {schema}.drive_roots (tenant_id, root)",
    *(
        sql.replace("{t}", table)
        for table in ("drive_files", "drive_roots")
        for sql in (
            "ALTER TABLE {schema}.{t} ENABLE ROW LEVEL SECURITY",
            "ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY",
            "CREATE POLICY by_tenant ON {schema}.{t} USING"
            " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)",
        )
    ),
)

_FUNCTIONS = (
    # A listing page's files, each checked whole; "last changed by" left out for a person
    # erased in the workspace.
    """
    CREATE FUNCTION {schema}._drive_rows(p_tenant uuid, p_files jsonb)
      RETURNS TABLE (id text, name text, mime text, modified timestamptz, version bigint,
                     size bigint, trashed boolean, by text, by_name text)
      LANGUAGE plpgsql STABLE SET search_path = pg_catalog AS $$
    BEGIN
      IF jsonb_typeof(coalesce(p_files, 'null'::jsonb)) IS DISTINCT FROM 'array' THEN
        RAISE EXCEPTION 'a list of files is required';
      END IF;
      IF EXISTS (SELECT 1 FROM jsonb_to_recordset(p_files) AS x(id text, name text, mime text,
                                                              modified timestamptz,
                                                              version bigint, trashed boolean)
                  WHERE coalesce(x.id, '') = '' OR x.name IS NULL OR x.mime IS NULL
                     OR x.modified IS NULL OR x.version IS NULL OR x.trashed IS NULL) THEN
        RAISE EXCEPTION 'each file needs an id, a name, a type, a time, a version and a trash';
      END IF;
      RETURN QUERY
        SELECT x.id, x.name, x.mime, x.modified, x.version, x.size, x.trashed,
               CASE WHEN x.by LIKE 'email::_%' AND NOT {schema}._erased(p_tenant, x.by)
                    THEN x.by END,
               CASE WHEN x.by LIKE 'email::_%' AND NOT {schema}._erased(p_tenant, x.by)
                    THEN x.by_name END
          FROM jsonb_to_recordset(p_files) AS x(id text, name text, mime text,
                                                modified timestamptz, version bigint,
                                                size bigint, trashed boolean, by text,
                                                by_name text);
    END $$
    """,
    # Who a stored file names: its people's grants and who last changed it.
    """
    CREATE FUNCTION {schema}._drive_named(p_tenant uuid, p_id text, p_by text)
      RETURNS text[] LANGUAGE sql STABLE SET search_path = pg_catalog AS $$
      SELECT ARRAY(SELECT DISTINCT k FROM (
               SELECT g.who AS k FROM {schema}.grants g
                WHERE g.tenant_id = p_tenant AND g.read_key = 'gfile:' || p_id
                  AND g.kind = 'identity'
               UNION ALL SELECT p_by WHERE p_by IS NOT NULL) s ORDER BY k)
    $$
    """,
    # Remove files whole: their parts, item, grants and facts. How many files went.
    """
    CREATE FUNCTION {schema}._drop_drive(p_tenant uuid, p_ids text[]) RETURNS integer
      LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    DECLARE
      v_keys text[] := ARRAY(SELECT 'gfile:' || x FROM unnest(coalesce(p_ids, '{}')) x);
      v_count integer;
    BEGIN
      DELETE FROM {schema}.parts p USING {schema}.items i
       WHERE p.tenant_id = p_tenant AND i.tenant_id = p_tenant AND i.origin = 'drive'
         AND i.ext_id = ANY (coalesce(p_ids, '{}')) AND p.item_id = i.id;
      DELETE FROM {schema}.items
       WHERE tenant_id = p_tenant AND origin = 'drive' AND ext_id = ANY (coalesce(p_ids, '{}'));
      DELETE FROM {schema}.grants WHERE tenant_id = p_tenant AND read_key = ANY (v_keys);
      DELETE FROM {schema}.keys WHERE tenant_id = p_tenant AND read_key = ANY (v_keys);
      DELETE FROM {schema}.drive_files
       WHERE tenant_id = p_tenant AND ext_id = ANY (coalesce(p_ids, '{}'));
      GET DIAGNOSTICS v_count = ROW_COUNT;
      RETURN v_count;
    END $$
    """,
    # One page of a whole listing of the named folder `p_unit` (`drive:<folder>`): each
    # file's facts, that the folder reaches it, and that this listing saw it; `p_fresh` on
    # its first page forgets what an earlier listing that never ended saw. A stored file
    # takes its new name at once, is hidden at once when in the trash and shown again when
    # not, and a file Drive would not open is shown again. How many stored files changed.
    """
    CREATE FUNCTION {schema}.put_drive_listed(p_tenant uuid, p_unit text, p_files jsonb,
                                              p_fresh boolean)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_root text := substr(p_unit, 7);
      v_ids text[];
      v_stamp bigint;
      v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      IF coalesce(p_unit, '') NOT LIKE 'drive:_%' OR p_fresh IS NULL THEN
        RAISE EXCEPTION 'put_drive_listed: a folder is required';
      END IF;
      v_ids := ARRAY(SELECT x.id FROM {schema}._drive_rows(p_tenant, p_files) x);
      INSERT INTO {schema}.passes (tenant_id, origin, unit) VALUES (p_tenant, 'drive', p_unit)
      ON CONFLICT DO NOTHING;
      IF p_fresh THEN
        DELETE FROM {schema}.listing_seen
         WHERE tenant_id = p_tenant AND origin = 'drive' AND unit = p_unit;
      END IF;
      INSERT INTO {schema}.drive_files AS f (tenant_id, ext_id, name, mime, modified_at, version,
                                             size, trashed, modified_by, modified_by_name)
      SELECT p_tenant, x.id, x.name, x.mime, x.modified, x.version, x.size, x.trashed, x.by,
             x.by_name
        FROM {schema}._drive_rows(p_tenant, p_files) x
      ON CONFLICT (tenant_id, ext_id) DO UPDATE
         SET name = excluded.name, mime = excluded.mime, modified_at = excluded.modified_at,
             version = excluded.version, size = excluded.size, trashed = excluded.trashed,
             modified_by = excluded.modified_by, modified_by_name = excluded.modified_by_name,
             held_at = NULL
       WHERE (f.name, f.mime, f.modified_at, f.version, f.size, f.trashed, f.modified_by,
              f.modified_by_name, f.held_at)
             IS DISTINCT FROM (excluded.name, excluded.mime, excluded.modified_at,
                               excluded.version, excluded.size, excluded.trashed,
                               excluded.modified_by, excluded.modified_by_name,
                               NULL::timestamptz);
      INSERT INTO {schema}.drive_roots (tenant_id, ext_id, root)
      SELECT p_tenant, x, v_root FROM unnest(v_ids) x ON CONFLICT DO NOTHING;
      INSERT INTO {schema}.listing_seen (tenant_id, origin, unit, ext_id)
      SELECT p_tenant, 'drive', p_unit, x FROM unnest(v_ids) x ON CONFLICT DO NOTHING;
      v_stamp := nextval('{schema}.stamps');
      WITH now_is AS (
        SELECT i.id, f.name, f.modified_at,
               CASE WHEN f.trashed THEN 'held' ELSE 'shown' END AS state,
               {schema}._drive_named(p_tenant, f.ext_id, f.modified_by) AS named
          FROM {schema}.items i JOIN {schema}.drive_files f
            ON f.tenant_id = i.tenant_id AND f.ext_id = i.ext_id
         WHERE i.tenant_id = p_tenant AND i.origin = 'drive' AND i.ext_id = ANY (v_ids)),
      changed AS (
        UPDATE {schema}.items i
           SET title = n.name, at = n.modified_at, state = n.state, named = n.named,
               stamp = greatest(i.stamp, v_stamp)
          FROM now_is n
         WHERE i.tenant_id = p_tenant AND i.id = n.id
           AND (i.title, i.at, i.state, i.named)
               IS DISTINCT FROM (n.name, n.modified_at, n.state, n.named)
        RETURNING i.id, i.title, i.at, i.state),
      hid AS (
        UPDATE {schema}.parts p
           SET at = c.at, hidden = c.state <> 'shown', title = c.title,
               embedding = CASE WHEN p.title = c.title THEN p.embedding END,
               version = CASE WHEN p.title = c.title THEN p.version ELSE v_stamp END,
               need = CASE WHEN p.title = c.title THEN p.need ELSE v_stamp END
          FROM changed c
         WHERE p.tenant_id = p_tenant AND p.item_id = c.id
        RETURNING 1)
      SELECT count(*) INTO v_count FROM changed;
      RETURN v_count;
    END $$
    """,
    # Files whose sharing or text is due a read, at most `p_limit`: never read, changed
    # since (`text_due`: their text too), or read longer ago than their age allows: an hour
    # for a file changed this week, a day up to 90 days, else a week. A file in the trash,
    # one Drive would not open, and one whose last read failed within the hour wait.
    """
    CREATE FUNCTION {schema}.drive_due(p_tenant uuid, p_limit integer)
      RETURNS TABLE (ext_id text, mime text, version bigint, size bigint, text_due boolean)
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    #variable_conflict use_column
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      RETURN QUERY
        SELECT f.ext_id, f.mime, f.version, f.size, f.read_version IS DISTINCT FROM f.version
          FROM {schema}.drive_files f
         WHERE f.tenant_id = p_tenant AND NOT f.trashed AND f.held_at IS NULL
           AND (f.tried_at IS NULL OR f.tried_at < now() - interval '1 hour')
           AND (f.read_at IS NULL OR f.read_version IS DISTINCT FROM f.version
                OR f.read_at < now() - CASE
                     WHEN f.modified_at > now() - interval '7 days' THEN interval '1 hour'
                     WHEN f.modified_at > now() - interval '90 days' THEN interval '1 day'
                     ELSE interval '7 days' END)
         ORDER BY f.read_at NULLS FIRST, f.modified_at DESC, f.ext_id
         LIMIT greatest(coalesce(p_limit, 0), 0);
    END $$
    """,
    # One file's sharing, whole, and its text when `p_texts` is given (one string per part;
    # NULL keeps the stored text), as read at Drive version `p_version`. Forward only by
    # `p_stamp`. A person erased in the workspace is never granted. A file the listings no
    # longer reach, or that Drive would not open, is not written. Whether it was.
    """
    CREATE FUNCTION {schema}.put_drive_file(p_tenant uuid, p_id text, p_version bigint,
                                            p_everyone boolean, p_people text[],
                                            p_texts text[], p_stamp bigint)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE
      v_key text := 'gfile:' || p_id;
      v_file {schema}.drive_files;
      v_old {schema}.items;
      v_item uuid;
      v_people text[];
      v_state text;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      IF coalesce(p_id, '') = '' OR p_version IS NULL OR p_everyone IS NULL OR p_stamp IS NULL
         OR cardinality(p_texts) = 0 THEN
        RAISE EXCEPTION 'put_drive_file: a file, a version, a stamp and its grants are required';
      END IF;
      SELECT * INTO v_file FROM {schema}.drive_files
       WHERE tenant_id = p_tenant AND ext_id = p_id FOR UPDATE;
      IF NOT FOUND OR v_file.held_at IS NOT NULL THEN
        RETURN false;
      END IF;
      v_people := ARRAY(SELECT DISTINCT k FROM unnest(coalesce(p_people, '{}')) k
                         WHERE k LIKE 'email::_%' AND NOT {schema}._erased(p_tenant, k)
                         ORDER BY k);
      v_state := CASE WHEN v_file.trashed THEN 'held' ELSE 'shown' END;
      SELECT * INTO v_old FROM {schema}.items
       WHERE tenant_id = p_tenant AND origin = 'drive' AND ext_id = p_id FOR UPDATE;
      IF FOUND THEN
        IF p_stamp <= v_old.stamp THEN
          RETURN false;
        END IF;
        v_item := v_old.id;
        UPDATE {schema}.items
           SET title = v_file.name, at = v_file.modified_at, state = v_state, stamp = p_stamp,
               live = true
         WHERE tenant_id = p_tenant AND id = v_item;
      ELSIF p_texts IS NULL THEN
        RAISE EXCEPTION 'put_drive_file: a file is first stored with its text';
      ELSE
        v_item := gen_random_uuid();
        INSERT INTO {schema}.items (tenant_id, id, origin, ext_id, unit, read_key, at, title,
                                    state, stamp, live)
        VALUES (p_tenant, v_item, 'drive', p_id, v_key, v_key, v_file.modified_at,
                v_file.name, v_state, p_stamp, true);
      END IF;
      INSERT INTO {schema}.keys AS k (tenant_id, read_key, origin, stamp, checked_at)
      VALUES (p_tenant, v_key, 'drive', p_stamp, now())
      ON CONFLICT (tenant_id, read_key) DO UPDATE
         SET stamp = excluded.stamp, checked_at = excluded.checked_at
       WHERE excluded.stamp > k.stamp;
      DELETE FROM {schema}.grants WHERE tenant_id = p_tenant AND read_key = v_key;
      INSERT INTO {schema}.grants (tenant_id, read_key, kind, who)
      SELECT p_tenant, v_key, 'everyone', '' WHERE p_everyone
      UNION ALL SELECT p_tenant, v_key, 'identity', k FROM unnest(v_people) k;
      UPDATE {schema}.items SET named = {schema}._drive_named(p_tenant, p_id, v_file.modified_by)
       WHERE tenant_id = p_tenant AND id = v_item;
      IF p_texts IS NOT NULL THEN
        DELETE FROM {schema}.parts
         WHERE tenant_id = p_tenant AND item_id = v_item AND ord >= cardinality(p_texts);
        INSERT INTO {schema}.parts AS t (tenant_id, id, origin, unit, read_key, item_id, ord, at,
                                         title, text, version, need, hidden)
        SELECT p_tenant, md5(v_item::text || ':' || (u.n - 1)::text)::uuid, 'drive', v_key,
               v_key, v_item, u.n - 1, v_file.modified_at, v_file.name, coalesce(u.x, ''),
               p_stamp, p_stamp, v_state <> 'shown'
          FROM unnest(p_texts) WITH ORDINALITY AS u(x, n)
        ON CONFLICT (tenant_id, id) DO UPDATE
           SET at = excluded.at, hidden = excluded.hidden, title = excluded.title,
               text = excluded.text,
               embedding = CASE WHEN t.text = excluded.text AND t.title = excluded.title
                                THEN t.embedding END,
               version = CASE WHEN t.text = excluded.text AND t.title = excluded.title
                              THEN t.version ELSE excluded.version END,
               need = CASE WHEN t.text = excluded.text AND t.title = excluded.title
                           THEN t.need ELSE excluded.need END;
      ELSE
        UPDATE {schema}.parts p
           SET at = v_file.modified_at, hidden = v_state <> 'shown', title = v_file.name,
               embedding = CASE WHEN p.title = v_file.name THEN p.embedding END,
               version = CASE WHEN p.title = v_file.name THEN p.version ELSE p_stamp END,
               need = CASE WHEN p.title = v_file.name THEN p.need ELSE p_stamp END
         WHERE p.tenant_id = p_tenant AND p.item_id = v_item;
      END IF;
      UPDATE {schema}.drive_files
         SET read_at = now(), tried_at = NULL,
             read_version = CASE WHEN p_texts IS NULL THEN read_version ELSE p_version END
       WHERE tenant_id = p_tenant AND ext_id = p_id;
      RETURN true;
    END $$
    """,
    # A read of the file failed: other files go first for an hour.
    """
    CREATE FUNCTION {schema}.drive_tried(p_tenant uuid, p_id text)
      RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      UPDATE {schema}.drive_files SET tried_at = now()
       WHERE tenant_id = p_tenant AND ext_id = p_id;
    END $$
    """,
    # Drive answered that the file does not exist or is not the reader's, and then answered
    # the reader: the file is hidden and kept, until a listing shows it again or no longer
    # reaches it. Whether it was shown until now.
    """
    CREATE FUNCTION {schema}.hold_drive_file(p_tenant uuid, p_id text)
      RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      UPDATE {schema}.drive_files SET held_at = now()
       WHERE tenant_id = p_tenant AND ext_id = p_id AND held_at IS NULL;
      IF NOT FOUND THEN
        RETURN false;
      END IF;
      UPDATE {schema}.items SET state = 'held', stamp = greatest(stamp, nextval('{schema}.stamps'))
       WHERE tenant_id = p_tenant AND origin = 'drive' AND ext_id = p_id;
      UPDATE {schema}.parts p SET hidden = true FROM {schema}.items i
       WHERE p.tenant_id = p_tenant AND i.tenant_id = p_tenant AND i.origin = 'drive'
         AND i.ext_id = p_id AND p.item_id = i.id;
      RETURN true;
    END $$
    """,
    # A whole listing of the named folder ended: the files it did not show leave the
    # folder, and each file no named folder reaches is removed; how many were. The next
    # listing starts with nothing seen.
    """
    CREATE FUNCTION {schema}.sweep_drive(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      IF coalesce(p_unit, '') NOT LIKE 'drive:_%' THEN
        RAISE EXCEPTION 'sweep_drive: a folder is required';
      END IF;
      DELETE FROM {schema}.drive_roots r
       WHERE r.tenant_id = p_tenant AND r.root = substr(p_unit, 7)
         AND NOT EXISTS (SELECT 1 FROM {schema}.listing_seen s
                          WHERE s.tenant_id = p_tenant AND s.origin = 'drive'
                            AND s.unit = p_unit AND s.ext_id = r.ext_id);
      v_count := {schema}._drop_drive(p_tenant, ARRAY(
        SELECT f.ext_id FROM {schema}.drive_files f
         WHERE f.tenant_id = p_tenant
           AND NOT EXISTS (SELECT 1 FROM {schema}.drive_roots r
                            WHERE r.tenant_id = p_tenant AND r.ext_id = f.ext_id)));
      DELETE FROM {schema}.listing_seen
       WHERE tenant_id = p_tenant AND origin = 'drive' AND unit = p_unit;
      RETURN v_count;
    END $$
    """,
    # A named folder no Space holds now: it reaches nothing, each file no other named folder
    # reaches is removed, and its state is forgotten. How many files were removed.
    """
    CREATE FUNCTION {schema}.drop_drive_root(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    DECLARE v_count integer;
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      IF coalesce(p_unit, '') NOT LIKE 'drive:_%' THEN
        RAISE EXCEPTION 'drop_drive_root: a folder is required';
      END IF;
      DELETE FROM {schema}.drive_roots WHERE tenant_id = p_tenant AND root = substr(p_unit, 7);
      v_count := {schema}._drop_drive(p_tenant, ARRAY(
        SELECT f.ext_id FROM {schema}.drive_files f
         WHERE f.tenant_id = p_tenant
           AND NOT EXISTS (SELECT 1 FROM {schema}.drive_roots r
                            WHERE r.tenant_id = p_tenant AND r.ext_id = f.ext_id)));
      DELETE FROM {schema}.listing_seen
       WHERE tenant_id = p_tenant AND origin = 'drive' AND unit = p_unit;
      DELETE FROM {schema}.passes
       WHERE tenant_id = p_tenant AND origin = 'drive' AND unit = p_unit;
      RETURN v_count;
    END $$
    """,
    # Every named folder the copy holds anything of: files it reaches, or its state.
    """
    CREATE FUNCTION {schema}.drive_units(p_tenant uuid)
      RETURNS SETOF text LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      RETURN QUERY
        SELECT 'drive:' || r.root FROM {schema}.drive_roots r WHERE r.tenant_id = p_tenant
        UNION
        SELECT u.unit FROM {schema}.passes u
         WHERE u.tenant_id = p_tenant AND u.origin = 'drive' AND u.unit LIKE 'drive:_%';
    END $$
    """,
    # How many files the named folder reaches.
    """
    CREATE FUNCTION {schema}.drive_kept(p_tenant uuid, p_unit text)
      RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
    BEGIN
      PERFORM {schema}._guard(p_tenant, 'drive');
      RETURN (SELECT count(*) FROM {schema}.drive_roots r
               WHERE r.tenant_id = p_tenant AND r.root = substr(p_unit, 7));
    END $$
    """,
)

# The copied Drive files that name any of `p_keys`, by a grant or as "last changed by".
_NAMING = """
        SELECT count(*) FROM {schema}.drive_files f
         WHERE f.tenant_id = p_tenant
           AND (f.modified_by = ANY (coalesce(p_keys, '{}'))
                OR EXISTS (SELECT 1 FROM {schema}.grants g
                            WHERE g.tenant_id = p_tenant AND g.read_key = 'gfile:' || f.ext_id
                              AND g.kind = 'identity' AND g.who = ANY (coalesce(p_keys, '{}'))))"""

_CHANGES: tuple[tuple[str, str], ...] = (
    (
        "_ERASE_PERSON",
        "      PERFORM {schema}._empty_parts(p_tenant, v_parts, v_stamp);\n",
    ),
    (
        "_ERASE_PREVIEW",
        "      PERFORM {schema}._restore_tenant(v_prev);\n",
    ),
)
"""Each erasure function replaced in place, by the name of its body in the meetings
migration, and the line of that body the Drive step goes before."""

_ERASE_DRIVE = (
    f"      v_count := v_count + ({_NAMING});\n"
    "      DELETE FROM {schema}.grants\n"
    "       WHERE tenant_id = p_tenant AND kind = 'identity' AND read_key LIKE 'gfile:%'\n"
    "         AND who = ANY (coalesce(p_keys, '{}'));\n"
    "      UPDATE {schema}.drive_files SET modified_by = NULL, modified_by_name = NULL\n"
    "       WHERE tenant_id = p_tenant AND modified_by = ANY (coalesce(p_keys, '{}'));\n"
)
"""Erasure in the Drive copy: each file naming the person counts once; their grants go
and "last changed by" forgets them. `named` is cut by the meetings body already."""

_PREVIEW_DRIVE = f"      v_count := v_count + ({_NAMING});\n"

_WRITES = (
    "{schema}.put_drive_listed(uuid,text,jsonb,boolean)",
    "{schema}.drive_due(uuid,integer)",
    "{schema}.put_drive_file(uuid,text,bigint,boolean,text[],text[],bigint)",
    "{schema}.drive_tried(uuid,text)",
    "{schema}.hold_drive_file(uuid,text)",
    "{schema}.sweep_drive(uuid,text)",
    "{schema}.drop_drive_root(uuid,text)",
    "{schema}.drive_units(uuid)",
    "{schema}.drive_kept(uuid,text)",
)

_CALLERS = tuple((routine, "sync_writer") for routine in _WRITES)

_DROPS = (
    *(f"FUNCTION {routine}" for routine in reversed(_WRITES)),
    "FUNCTION {schema}._drop_drive(uuid,text[])",
    "FUNCTION {schema}._drive_named(uuid,text,text)",
    "FUNCTION {schema}._drive_rows(uuid,jsonb)",
    "TABLE {schema}.drive_roots",
    "TABLE {schema}.drive_files",
)


def _meetings() -> ModuleType:
    """The meetings migration, whose erasure this one changes and puts back."""
    (path,) = Path(__file__).parent.glob("*_history_meetings.py")
    spec = importlib.util.spec_from_file_location(f"history_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _bodies(*, changed: bool, schema: str) -> list[str]:
    """The two erasure functions as the meetings migration made them, or with the Drive step;
    each to replace the function in place."""
    meetings = _meetings()
    out: list[str] = []
    for name, before in _CHANGES:
        body: str = getattr(meetings, name)
        if changed:
            assert body.count(before) == 1, f"{name}: {before!r} is not in the body once"
            step = _ERASE_DRIVE if name == "_ERASE_PERSON" else _PREVIEW_DRIVE
            body = body.replace(before, step + before)
        filled = meetings._filled(body, schema)  # pyright: ignore[reportPrivateUsage]
        out.append(filled.replace("CREATE FUNCTION", "CREATE OR REPLACE FUNCTION", 1))
    return out


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """Every statement that adds the Drive copy to the store in `schema`, beside the
    workspaces table `tenants`, in order; the changed erasure is apart (`install`)."""
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    return [
        sql.replace("{schema}", schema).replace("{tenants}", tenants)
        for sql in (*_TABLES, *_FUNCTIONS, *callers)
    ]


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
    """Add the Drive copy beside the current schema's `tenants`, make erasure reach it, then
    settle the store."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign keys lock `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    as_table_owner(schema, *_bodies(changed=True, schema=schema))
    return settle(schema, roles)


def uninstall(schema: str = SCHEMA, roles: Roles = ROLES) -> None:
    """Drop the Drive copy and its writes; put the erasure back."""
    for routine, _ in _CALLERS:
        op.execute(
            f"DELETE FROM {schema}.callers WHERE routine = '{routine.replace('{schema}', schema)}'"
        )
    # Every workspace's rows: the owner reads its forced tables only with row security
    # lifted, for this transaction's deletes alone.
    forced = ("items", "keys", "grants", "passes")
    as_table_owner(
        schema,
        *(f"ALTER TABLE {schema}.{t} NO FORCE ROW LEVEL SECURITY" for t in forced),
        f"DELETE FROM {schema}.parts WHERE origin = 'drive'",
        f"DELETE FROM {schema}.items WHERE origin = 'drive'",
        f"DELETE FROM {schema}.grants WHERE read_key LIKE 'gfile:%'",
        f"DELETE FROM {schema}.keys WHERE origin = 'drive'",
        f"DELETE FROM {schema}.listing_seen WHERE origin = 'drive'",
        f"DELETE FROM {schema}.passes WHERE origin = 'drive'",
        *(f"ALTER TABLE {schema}.{t} FORCE ROW LEVEL SECURITY" for t in forced),
        *_bodies(changed=False, schema=schema),
        *(f"DROP {target.replace('{schema}', schema)}" for target in _DROPS),
    )
    settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    uninstall()
