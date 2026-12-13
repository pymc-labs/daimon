"""The history store: Daimon's own copy of a workspace's chat, meetings, posts and Drive files.

The copy lives in its own `history` schema, apart from Daimon's tables. One worker
(`history_sync`) writes it and the history tools read it, each through functions only:

- `origins` (each source and how fresh its copy must be), `passes` (each copied unit, such
  as a room, a meetings listing or a drive, and the state of its last pass), `messages`
  (chat), `items` and their `keys` and `grants` (documents and who may read them), `parts`
  (the searched pieces, with a word index and room for a 384-number meaning vector),
  `receipts` (what a search released, and why), `erased` (salted digests of the ids of
  people erased from a workspace) and the Drive and recorder listings.
- Every write proves it holds its source's lock exclusively, so one writer runs per
  source, and waits for any erasure under way.
- `settle()` hands the store to its database roles once they exist: `definer` owns every
  table and function, `sync_writer`, `reader` and `replayer` may run only their own
  functions. A database without those roles keeps the store owned by the login that ran
  this, which is how a self-hosted install and CI run it; running
  `SELECT history.settle();` as that login after the roles are made applies the rest.
  It refuses a role with more power than it needs. A login's time limits that the login
  running it may not set (it holds no ADMIN on that role) are reported, with the statement
  for an admin of the role to run, and never stop the migration.
- With pgvector available the meaning index is built too; without it, search by words
  still works and a later `settle()` builds the index.

Contract by the repository's rule (a new schema, an extension and role grants are not on
its list of plain additions); it touches no existing table but for the foreign keys to
`tenants`, and the release still running never reads the new schema.

Revision ID: 0260_history_store
Revises: 0259_routine_approvals_backups

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import logging
from typing import NamedTuple

import sqlalchemy as sa
from alembic import op

revision: str = "0260_history_store"
down_revision: str | None = "0259_routine_approvals_backups"
branch_labels: str | None = None
depends_on: str | None = None

SCHEMA = "history"
DIMENSIONS = 384

_log = logging.getLogger("alembic.runtime.migration")


class Roles(NamedTuple):
    """The store's database roles. The infrastructure makes them with these names."""

    definer: str = "definer"
    sync_writer: str = "sync_writer"
    reader: str = "reader"
    replayer: str = "replayer"


ROLES = Roles()

# `{schema}` is the store's schema and `{tenants}` the workspaces table, filled in by
# `statements`; plain `str.replace`, so SQL's own braces (`'{}'`) stay as they are.
_TABLES = (
    # One row per source. A unit whose last complete pass started longer ago than its
    # source's `max_age` shows nothing, so a stopped worker cannot keep showing what the
    # source has since deleted. `worst_pass` is the longest complete pass seen: a bound is
    # kept at twice that, so a slow but healthy pass never blanks a source.
    """
    CREATE TABLE {schema}.origins (
      origin text PRIMARY KEY,
      kind text NOT NULL CHECK (kind IN ('chat', 'doc')),
      max_age interval NOT NULL CHECK (max_age > interval '0'),
      worst_pass interval)
    """,
    """
    INSERT INTO {schema}.origins (origin, kind, max_age) VALUES
      ('discord', 'chat', interval '2 hours'),
      ('meetings', 'doc', interval '3 hours 30 minutes'),
      ('posts', 'doc', interval '1 day'),
      ('drive', 'doc', interval '3 hours')
    """,
    # One row per copied unit: a Discord room, the meetings listing, the posts page, a shared
    # drive, a person's own Drive (by account id, never an email). Readable: both marks NULL.
    # Unverifiable: `no_access_since` set (hidden, kept, read again whole before shown).
    # Gone: `gone_at` set (hidden; its rows erased later). `complete_at` is when the last
    # complete pass started. A Drive unit's whole listing can span passes: `listing` is the
    # next page, `listing_start` the change feed's start, `listing_failed_at` its last
    # failed page; `skipped` names the items a pass passed over or read in part, with why.
    """
    CREATE TABLE {schema}.passes (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      origin text NOT NULL REFERENCES {schema}.origins,
      unit text NOT NULL,
      no_access_since timestamptz,
      gone_at timestamptz,
      state_stamp bigint NOT NULL DEFAULT 0,
      pass bigint NOT NULL DEFAULT 0,
      complete_at timestamptz,
      listed_at timestamptz,
      first_copy_done boolean NOT NULL DEFAULT false,
      cursor text,
      cursor_stamp bigint NOT NULL DEFAULT 0,
      note text,
      rows_erased_at timestamptz,
      worst_pass interval,
      skipped jsonb NOT NULL DEFAULT '{}',
      listing text,
      listing_since timestamptz,
      listing_start text,
      listing_failed_at timestamptz,
      PRIMARY KEY (tenant_id, origin, unit))
    """,
    # The files a whole listing under way has seen, so the sweep at its end finds the stored
    # ones it did not see, across any number of passes and restarts.
    """
    CREATE TABLE {schema}.listing_seen (
      tenant_id uuid NOT NULL,
      origin text NOT NULL,
      unit text NOT NULL,
      ext_id text NOT NULL,
      PRIMARY KEY (tenant_id, origin, unit, ext_id),
      FOREIGN KEY (tenant_id, origin, unit) REFERENCES {schema}.passes ON DELETE CASCADE)
    """,
    # A message's words are its text and its file names, in one index: the parser keeps a
    # file name whole, so the name is also split at its punctuation.
    """
    CREATE FUNCTION {schema}.message_words(p_text text, p_files text[]) RETURNS tsvector
      LANGUAGE sql IMMUTABLE PARALLEL SAFE SET search_path = pg_catalog AS $$
      SELECT to_tsvector('simple'::regconfig, p_text || ' '
                         || coalesce(array_to_string(p_files, ' '), '') || ' '
                         || regexp_replace(coalesce(array_to_string(p_files, ' '), ''),
                                           '[\\W_]+', ' ', 'g'))
    $$
    """,
    # Chat. `unit` is the room whose readers decide who may read it (a public thread's
    # parent), `room` where it was said, `part_id` the window it is searched in. Only a
    # public thread's kind is kept (`thread_type`); a private thread is never stored.
    """
    CREATE TABLE {schema}.messages (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      id text NOT NULL,
      unit text NOT NULL,
      room text NOT NULL,
      thread text,
      sent_at timestamptz NOT NULL,
      author text NOT NULL,
      author_is_bot boolean NOT NULL DEFAULT false,
      mentions text[] NOT NULL DEFAULT '{}',
      text text NOT NULL DEFAULT '',
      edited_at timestamptz,
      deleted boolean NOT NULL DEFAULT false,
      stamp bigint NOT NULL,
      part_id uuid NOT NULL,
      attachments text[] NOT NULL DEFAULT '{}',
      thread_type smallint,
      tsv tsvector GENERATED ALWAYS AS ({schema}.message_words(text, attachments)) STORED,
      PRIMARY KEY (tenant_id, id))
    """,
    "CREATE INDEX messages_part ON {schema}.messages (tenant_id, part_id)",
    "CREATE INDEX messages_author ON {schema}.messages (tenant_id, author)",
    "CREATE INDEX messages_room_time ON {schema}.messages (tenant_id, unit, sent_at, id)",
    "CREATE INDEX messages_words ON {schema}.messages USING gin (tsv)",
    # Documents: meetings, posts and Drive files. `named` holds the person keys
    # (`email::<address>`) of an owner, uploader or share. `live`: shown only after a live
    # check as the asker (Drive).
    """
    CREATE TABLE {schema}.items (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      id uuid NOT NULL,
      origin text NOT NULL REFERENCES {schema}.origins,
      ext_id text NOT NULL,
      unit text NOT NULL,
      read_key text NOT NULL,
      at timestamptz NOT NULL,
      title text NOT NULL,
      named text[] NOT NULL DEFAULT '{}',
      state text NOT NULL DEFAULT 'shown' CHECK (state IN ('shown', 'held', 'deleted')),
      stamp bigint NOT NULL,
      live boolean NOT NULL DEFAULT false,
      PRIMARY KEY (tenant_id, id),
      UNIQUE (tenant_id, origin, ext_id))
    """,
    "CREATE INDEX items_unit ON {schema}.items (tenant_id, origin, unit)",
    # Who may read a key: `everyone` (every member), `public` (anyone) or `identity` (one
    # person, by an outside key such as `email::<address>`). A key's grants are replaced
    # whole, only by a newer stamp of the key's own source.
    """
    CREATE TABLE {schema}.keys (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      read_key text NOT NULL,
      origin text NOT NULL,
      stamp bigint NOT NULL,
      checked_at timestamptz NOT NULL,
      PRIMARY KEY (tenant_id, read_key))
    """,
    """
    CREATE TABLE {schema}.grants (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      read_key text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('everyone', 'public', 'identity')),
      who text NOT NULL DEFAULT '',
      checked_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, read_key, kind, who))
    """,
    "CREATE INDEX grants_who ON {schema}.grants (tenant_id, kind, who)",
    # The searched unit: a chat window (a room's messages in a two-hour bucket) or a slice of
    # a document. `version` is the stamp of the inputs it was built from, `need` the stamp
    # of the latest change to them: a rewrite lands only if built from `need` or later and
    # newer than `version`. `hidden`: text left its inputs (a deletion, an edit, an
    # erasure) and the part has not been rebuilt since, so nobody finds it until it is.
    # Words: stock `english`, any word, ranked. Meaning: a cosine index over the vector,
    # built only where pgvector is installed (`settle`).
    """
    CREATE TABLE {schema}.parts (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      id uuid NOT NULL,
      origin text NOT NULL REFERENCES {schema}.origins,
      unit text NOT NULL,
      read_key text NOT NULL,
      item_id uuid,
      ord integer NOT NULL DEFAULT 0,
      at timestamptz NOT NULL,
      title text NOT NULL DEFAULT '',
      text text NOT NULL DEFAULT '',
      tsv tsvector GENERATED ALWAYS AS
        (to_tsvector('english'::regconfig, title || ' ' || text)) STORED,
      embedding real[] CHECK (embedding IS NULL OR array_length(embedding, 1) = {dimensions}),
      version bigint NOT NULL DEFAULT 0,
      need bigint NOT NULL DEFAULT 0,
      hidden boolean NOT NULL DEFAULT false,
      PRIMARY KEY (tenant_id, id))
    """,
    "ALTER TABLE {schema}.parts ALTER COLUMN embedding SET STORAGE PLAIN",
    "CREATE INDEX parts_key ON {schema}.parts (tenant_id, origin, read_key, at)",
    """
    CREATE INDEX parts_item ON {schema}.parts (tenant_id, item_id) WHERE item_id IS NOT NULL
    """,
    "CREATE INDEX parts_words ON {schema}.parts USING gin (tsv)",
    """
    CREATE INDEX parts_dirty ON {schema}.parts (tenant_id, origin)
      WHERE need > version OR (embedding IS NULL AND text <> '')
    """,
    # Drive's folder tree as the worker read it (ids only), so a folder's share change
    # reaches the files under it: Drive reports the change on the folder alone.
    """
    CREATE TABLE {schema}.drive_tree (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      ext_id text NOT NULL,
      parents text[] NOT NULL DEFAULT '{}',
      folder boolean NOT NULL DEFAULT false,
      PRIMARY KEY (tenant_id, ext_id))
    """,
    "CREATE INDEX drive_tree_parents ON {schema}.drive_tree USING gin (parents)",
    # The meeting recorder's collections as of the worker's last pass. They open nothing by
    # themselves: an admin is asked about each one no Space names.
    """
    CREATE TABLE {schema}.recorder_collections (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      collection text NOT NULL,
      name text NOT NULL,
      PRIMARY KEY (tenant_id, collection))
    """,
    # What each search released, and why: `tool` for a person's agent, `replay` for an
    # operator's replay. Erasure unlinks the account and keeps the record.
    """
    CREATE TABLE {schema}.receipts (
      id uuid PRIMARY KEY,
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      account_id uuid,
      place text NOT NULL,
      tool text NOT NULL,
      door text NOT NULL DEFAULT 'tool' CHECK (door IN ('tool', 'replay')),
      outcome text NOT NULL CHECK (outcome IN ('released', 'nothing', 'refused')),
      reason text,
      created_at timestamptz NOT NULL DEFAULT clock_timestamp())
    """,
    """
    CREATE TABLE {schema}.receipt_items (
      receipt_id uuid NOT NULL REFERENCES {schema}.receipts (id) ON DELETE CASCADE,
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      ord integer NOT NULL,
      part_id uuid NOT NULL,
      why text NOT NULL,
      PRIMARY KEY (receipt_id, ord))
    """,
    # The people erased from a workspace, so nothing copies them back: one row per outside
    # id (`discord::<id>`, `email::<address>`, `name::<display name>`), as a digest of a
    # random per-workspace salt and the id, never the id itself. Nobody can list who was
    # erased; someone holding a candidate id can confirm it, which is all the writes need.
    # Kept while the workspace exists, since old history could bring an id back any time.
    """
    CREATE TABLE {schema}.erased_salts (
      tenant_id uuid PRIMARY KEY REFERENCES {tenants} (id) ON DELETE CASCADE,
      salt bytea NOT NULL)
    """,
    """
    CREATE TABLE {schema}.erased (
      tenant_id uuid NOT NULL REFERENCES {tenants} (id) ON DELETE CASCADE,
      digest bytea NOT NULL,
      erased_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (tenant_id, digest))
    """,
    # The writer's protocol: a worker built for another version is refused every write.
    "CREATE TABLE {schema}.protocol (version integer NOT NULL)",
    "INSERT INTO {schema}.protocol (version) VALUES (1)",
    "CREATE SEQUENCE {schema}.stamps",
    # Which login runs which function, read by `settle`: a routine's signature and one of
    # `sync_writer`, `reader`, `replayer` or `daimon` (the login that runs Daimon and owns
    # the schema). Each change that adds a function adds its rows here.
    """
    CREATE TABLE {schema}.callers (
      routine text NOT NULL,
      login text NOT NULL CHECK (login IN ('sync_writer', 'reader', 'replayer', 'daimon')),
      PRIMARY KEY (routine, login))
    """,
)

# Row security by workspace. The functions name the workspace in every statement and set
# `daimon.tenant_id` first; `parts` and `messages` are not forced for their owner because a
# forced rule stops the word index (`tsv @@ query` is not leakproof).
_SECURED = ("passes", "messages", "items", "keys", "grants", "parts", "receipts", "receipt_items")
_NOT_FORCED = ("parts", "messages")

_FUNCTIONS = (
    # The advisory lock a source's worker holds while it writes that source.
    """
    CREATE FUNCTION {schema}.lock_key(p_tenant uuid, p_origin text) RETURNS bigint
      LANGUAGE sql IMMUTABLE SET search_path = pg_catalog AS
    $$ SELECT hashtextextended(p_tenant::text || '|' || p_origin, 0) $$
    """,
    """
    CREATE FUNCTION {schema}.next_stamp() RETURNS bigint
      LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog AS
    $$ SELECT nextval('{schema}.stamps') $$
    """,
    # Every write first runs this: the writer speaks the store's protocol, this session holds
    # the source's lock exclusively (a shared hold would let two writers in), and the
    # workspace's erasure lock is held shared until the write's
    # transaction ends. An erasure takes it exclusive, so it comes wholly before a write (the
    # write sees the person erased) or wholly after it (the erasure sees the rows).
    """
    CREATE FUNCTION {schema}._guard(p_tenant uuid, p_origin text) RETURNS void
      LANGUAGE plpgsql SET search_path = pg_catalog AS $$
    DECLARE k bigint := {schema}.lock_key(p_tenant, p_origin);
    BEGIN
      IF current_setting('daimon.history_sync_protocol', true) IS DISTINCT FROM
         (SELECT version::text FROM {schema}.protocol) THEN
        RAISE EXCEPTION USING ERRCODE = 'insufficient_privilege',
          MESSAGE = 'the writer''s protocol is not the history store''s';
      END IF;
      IF NOT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND granted
                       AND mode = 'ExclusiveLock'
                       AND pid = pg_backend_pid() AND classid = ((k >> 32) & 4294967295)::oid
                       AND objid = (k & 4294967295)::oid AND objsubid = 1) THEN
        RAISE EXCEPTION USING ERRCODE = 'lock_not_available',
          MESSAGE = format('this session does not hold the history lock of %s', p_origin);
      END IF;
      PERFORM pg_advisory_xact_lock_shared({schema}.lock_key(p_tenant, '*erasure*'));
      PERFORM set_config('daimon.tenant_id', p_tenant::text, true);
    END $$
    """,
)

_CALLERS = (
    ("{schema}.lock_key(uuid,text)", "sync_writer"),
    ("{schema}.next_stamp()", "sync_writer"),
)

# The one step that hands the store to its roles. Run at the end of this migration and of
# each later one that adds a function, and by an operator once the roles exist. Not
# SECURITY DEFINER and with no SET clause, so it may switch to `definer` (SET ROLE) to act
# as the owner; catalog names are qualified instead.
_SETTLE = """
CREATE FUNCTION {schema}.settle(p_definer name DEFAULT 'definer',
                                p_sync_writer name DEFAULT 'sync_writer',
                                p_reader name DEFAULT 'reader',
                                p_replayer name DEFAULT 'replayer')
  RETURNS text[] LANGUAGE plpgsql AS $settle$
DECLARE
  v_schema name := '{schema}';
  v_ns oid := (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = '{schema}');
  v_self oid := '{schema}.settle(name,name,name,name)'::pg_catalog.regprocedure;
  v_daimon name := (SELECT pg_catalog.pg_get_userbyid(nspowner) FROM pg_catalog.pg_namespace
                     WHERE nspname = '{schema}');
  v_role text := pg_catalog.current_setting('role');
  v_definer oid := (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = p_definer);
  v_owner name;
  v_vector name;
  v_missing text[] := '{}';
  v_callers text[][];
  v_login name;
  v_grantor name;
  v_statement text;
  r record;
BEGIN
  -- 1. Refuse a role with more power than it needs: the logins log in, the owner does not,
  --    none inherits or belongs to another role, and each login has a hard connection limit.
  FOR r IN SELECT ro.oid, ro.rolname, ro.rolname = p_definer AS is_owner, ro.rolsuper,
                  ro.rolcreatedb, ro.rolcreaterole, ro.rolreplication, ro.rolbypassrls,
                  ro.rolinherit, ro.rolcanlogin, ro.rolconnlimit
             FROM pg_catalog.pg_roles ro
            WHERE ro.rolname = ANY (ARRAY[p_definer, p_sync_writer, p_reader, p_replayer]) LOOP
    IF r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
       OR r.rolinherit OR r.rolcanlogin = r.is_owner
       OR (NOT r.is_owner AND r.rolconnlimit < 0)
       OR EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid) THEN
      RAISE EXCEPTION 'the history store role "%" has more power than it needs', r.rolname
        USING HINT = 'Each must be NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION '
                     'NOBYPASSRLS NOINHERIT and a member of no role; the owner NOLOGIN, '
                     'each login LOGIN with a CONNECTION LIMIT. Fix it and run this again.';
    END IF;
  END LOOP;

  -- 2. pgvector, for the meaning index, where the server offers it and this login may add it.
  SELECT n.nspname INTO v_vector FROM pg_catalog.pg_extension e
    JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'vector';
  IF v_vector IS NULL
     AND EXISTS (SELECT 1 FROM pg_catalog.pg_available_extensions WHERE name = 'vector') THEN
    BEGIN
      CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;
      v_vector := 'public';
    EXCEPTION WHEN insufficient_privilege THEN
      v_vector := NULL;
    END;
  END IF;

  -- 3. Nobody runs a store function unless named in `callers` below.
  FOR r IN SELECT p.oid::pg_catalog.regprocedure AS routine FROM pg_catalog.pg_proc p
            WHERE p.pronamespace = v_ns
              AND (p.proacl IS NULL OR EXISTS (
                     SELECT 1 FROM pg_catalog.aclexplode(p.proacl) a
                      WHERE a.grantee = 0 AND a.privilege_type = 'EXECUTE')) LOOP
    EXECUTE pg_catalog.format('REVOKE EXECUTE ON ROUTINE %s FROM PUBLIC', r.routine);
  END LOOP;

  -- 4. The owner: every table, sequence and function but `callers` and this one. The schema
  --    stays the login's: handing a schema over needs the new owner to hold CREATE on the
  --    database, which `definer` does not.
  IF v_definer IS NULL THEN
    v_missing := v_missing || pg_catalog.format(
      'no role "%s": the store stays owned by "%s"', p_definer, v_daimon);
    v_owner := v_daimon;
  ELSIF NOT pg_catalog.pg_has_role(current_user, v_definer, 'SET') THEN
    RAISE EXCEPTION 'cannot hand the history store to "%": "%" may not SET ROLE to it',
      p_definer, current_user
      USING HINT = pg_catalog.format('GRANT %I TO %I WITH SET TRUE, INHERIT FALSE',
                                     p_definer, current_user);
  ELSE
    v_owner := p_definer;
    EXECUTE pg_catalog.format('GRANT USAGE, CREATE ON SCHEMA %I TO %I', v_schema, p_definer);
    FOR r IN SELECT c.oid::pg_catalog.regclass AS rel, c.relkind FROM pg_catalog.pg_class c
              WHERE c.relnamespace = v_ns AND c.relkind IN ('r', 'p', 'S')
                AND c.relowner <> v_definer AND c.relname <> 'callers'
                AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_depend d
                                 WHERE d.objid = c.oid AND d.deptype IN ('a', 'i')
                                   AND c.relkind = 'S') LOOP
      EXECUTE pg_catalog.format('ALTER %s %s OWNER TO %I',
        CASE r.relkind WHEN 'S' THEN 'SEQUENCE' ELSE 'TABLE' END, r.rel, p_definer);
    END LOOP;
    FOR r IN SELECT p.oid::pg_catalog.regprocedure AS routine FROM pg_catalog.pg_proc p
              WHERE p.pronamespace = v_ns AND p.proowner <> v_definer AND p.oid <> v_self LOOP
      EXECUTE pg_catalog.format('ALTER ROUTINE %s OWNER TO %I', r.routine, p_definer);
    END LOOP;
  END IF;

  -- 5. Each login: the schema, and limits on how long it may wait or hold a transaction
  --    open. A limit already set, for this database or all, is left alone. Setting one needs
  --    ADMIN on the login, which the login running this may lack (another login made the
  --    roles): then it is reported with the statement for an admin of the role, never raised.
  FOREACH v_login IN ARRAY ARRAY[p_sync_writer, p_reader, p_replayer] LOOP
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = v_login) THEN
      v_missing := v_missing || pg_catalog.format('no role "%s"', v_login);
      CONTINUE;
    END IF;
    EXECUTE pg_catalog.format('GRANT USAGE ON SCHEMA %I TO %I', v_schema, v_login);
    FOR r IN SELECT s.name, s.value FROM (VALUES
               ('idle_in_transaction_session_timeout', '10s', true),
               ('lock_timeout', '5s', true),
               ('statement_timeout', CASE WHEN v_login = p_reader THEN '30s' ELSE '120s' END,
                v_login <> p_sync_writer),
               ('plan_cache_mode', 'force_custom_plan', v_login <> p_sync_writer))
               AS s(name, value, wanted)
              WHERE s.wanted LOOP
      CONTINUE WHEN EXISTS (
        SELECT 1 FROM pg_catalog.pg_db_role_setting d
         WHERE d.setrole = (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = v_login)
           AND d.setdatabase IN (0, (SELECT oid FROM pg_catalog.pg_database
                                      WHERE datname = pg_catalog.current_database()))
           AND r.name || '=' || r.value = ANY (d.setconfig));
      v_statement := pg_catalog.format('ALTER ROLE %I IN DATABASE %I SET %s = %L', v_login,
                                       pg_catalog.current_database(), r.name, r.value);
      BEGIN
        EXECUTE v_statement;
      EXCEPTION WHEN insufficient_privilege THEN
        v_missing := v_missing || pg_catalog.format(
          'role "%s": "%s" may not set its %s; an admin of the role should run: %s',
          v_login, current_user, r.name, v_statement);
      END;
    END LOOP;
  END LOOP;

  -- 6. Each login's own functions, granted by each function's owner: the login running this
  --    for what it still owns, the owner role for what it was handed. `callers` is read
  --    first, as the owner role cannot read it.
  v_callers := ARRAY(SELECT ARRAY[c.routine, c.login] FROM {schema}.callers c
                      WHERE pg_catalog.to_regprocedure(c.routine) IS NOT NULL);
  FOREACH v_grantor IN ARRAY ARRAY[current_user, v_owner] LOOP
    IF v_grantor <> current_user THEN
      PERFORM pg_catalog.set_config('role', v_grantor, true);
    END IF;
    FOR i IN 1 .. coalesce(pg_catalog.array_length(v_callers, 1), 0) LOOP
      v_login := CASE v_callers[i][2] WHEN 'sync_writer' THEN p_sync_writer
                                      WHEN 'reader' THEN p_reader
                                      WHEN 'replayer' THEN p_replayer
                                      ELSE v_daimon END;
      IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = v_login)
         AND (SELECT pg_catalog.pg_get_userbyid(p.proowner) FROM pg_catalog.pg_proc p
               WHERE p.oid = pg_catalog.to_regprocedure(v_callers[i][1])) = v_grantor THEN
        EXECUTE pg_catalog.format('GRANT EXECUTE ON ROUTINE %s TO %I',
                                  pg_catalog.to_regprocedure(v_callers[i][1]), v_login);
      END IF;
    END LOOP;
  END LOOP;

  -- 7. The meaning index, built by the owner of `parts` (the role set just above).
  IF v_vector IS NULL THEN
    v_missing := v_missing || 'no pgvector: search by meaning is off'::text;
  ELSIF pg_catalog.to_regclass(pg_catalog.format('%I.parts_near', v_schema)) IS NULL THEN
    EXECUTE pg_catalog.format(
      'CREATE INDEX parts_near ON %I.parts USING hnsw '
      '((embedding::%I.vector(%s)) %I.vector_cosine_ops)',
      v_schema, v_vector, {dimensions}, v_vector);
  END IF;
  PERFORM pg_catalog.set_config('role', v_role, true);
  RETURN v_missing;
END $settle$
"""


def statements(schema: str = SCHEMA, tenants: str = "public.tenants") -> list[str]:
    """Every statement that builds the store, in order, for `schema` and the workspaces
    table `tenants` (a test builds a store of its own beside its own tables)."""
    secured = [f"ALTER TABLE {{schema}}.{t} ENABLE ROW LEVEL SECURITY" for t in _SECURED]
    forced = [
        f"ALTER TABLE {{schema}}.{t} FORCE ROW LEVEL SECURITY"
        for t in _SECURED
        if t not in _NOT_FORCED
    ]
    policies = [
        f"CREATE POLICY by_tenant ON {{schema}}.{t} USING"
        " (tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid)"
        for t in _SECURED
    ]
    callers = [
        f"INSERT INTO {{schema}}.callers (routine, login) VALUES ('{routine}', '{login}')"
        for routine, login in _CALLERS
    ]
    template = [
        "CREATE SCHEMA {schema}",
        *_TABLES,
        *secured,
        *forced,
        *policies,
        *_FUNCTIONS,
        *callers,
        _SETTLE,
    ]
    return [
        sql.replace("{schema}", schema)
        .replace("{tenants}", tenants)
        .replace("{dimensions}", str(DIMENSIONS))
        for sql in template
    ]


def settle(schema: str = SCHEMA, roles: Roles = ROLES) -> list[str]:
    """Hand the store to whichever of its roles exist; logs and returns what is missing."""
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
    """Build the store beside the current schema's `tenants`, then settle it."""
    bind = op.get_bind()
    tenants = bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )
    # The foreign keys lock `tenants` briefly: wait at most 5 s for it.
    op.execute("SET LOCAL lock_timeout = '5s'")
    for sql in statements(schema, f"{tenants}.tenants"):
        op.execute(sql)
    return settle(schema, roles)


def upgrade() -> None:
    install()


def downgrade() -> None:
    # Every copied message and document goes; the pgvector extension and the roles'
    # per-database settings stay, as other databases on the server may use them.
    op.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
