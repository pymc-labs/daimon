"""data_scrub: a day's revision, who a day names, and the scrub gate and tombstones.

A scrub removes a person's name and account from the copied days (`daimon.data.sources.scrub`).
This migration gives it what it finds and guards:

- `data.records.revision`: the day's incarnation, a number drawn from `data.content_rev_seq`,
  one sequence for the whole store, by every insert, rewrite and scrub of a day, so a day
  deleted and made again never carries a number it had before (its chunks' ids repeat).
  `records_scope_revision` makes it a key, the target of the foreign keys below.
- `data.records.people_rev`: the revision for which the day's `data.record_people` rows were
  built, set by the day's own write also when it names nobody. A day with words whose
  `people_rev` is not its `revision` was stored before the lookup existed: a scrub cannot
  find it by key, so it refuses until the source is copied again.
- `records_words_named`: a trigger that refuses a write of a day's words (an insert with
  words, or any change of `body`) unless it takes a new revision and its `people_rev` is
  that revision. This release's writes do; the previous release's copy worker writes words
  without either, outside the gate, and could put a scrubbed name back where no scrub finds
  it, so its write fails loudly instead. Its chunks are written in the same transaction as
  the day's row and go back with it.
- `data.record_people`: who a day names, by key and role (author or mention), bound to the
  day's revision by a deferred foreign key, so a revision cannot move unless its rows move
  with it in the same transaction.
- `data.scrub_state`: the gate, one row per workspace. A writer of a day that names people
  holds it FOR SHARE from before it renders to its commit; a scrub takes it FOR UPDATE. Its
  `generation` only goes up.
- `data.tombstones`: each scrubbed person's key, with the generation that wrote it, kept for
  good: never changed, never deleted.
- `chunk_embeddings_revision_fk`: a vector belongs to its day's revision, so a vector worked
  out from a day's earlier words is refused once the day was rewritten or scrubbed. Nothing
  writes that table before this release, so the key is added valid over no rows.

The two kept tables refuse a direct DELETE (and an UPDATE but a lower-level re-key of their
workspace) by a trigger; their workspace's deletion reaches them through the foreign key's own
trigger, one level down, and passes. Each new table has row security on and forced with the
write group's rule for the workspace the transaction names, and refuses TRUNCATE. The write
group may insert and read all three, move the generation, and delete `record_people` rows; the
readers get nothing.

`data.records_v` gains `revision` as its last column and `data.chunk_search_v` returns the
day's revision in place of the null it carried, so a search hit says which revision of the
day it matched. Both are replaced in place as their owner, the view owner: their grants stay.

Adding `revision` with a default drawn from a sequence rewrites `data.records`. It is a
contract change: the previous release's copy worker can no longer write a day's words, and
the unique key on `data.records` and the foreign key on `data.chunk_embeddings`, a table this
file does not create, are not additions the expand list holds. Refusing that worker is safe
here because the copy runs only with Demo chat on, which is off by default, and no real
server has been copied yet: stop the previous release's copy worker before this upgrade, and
any that still runs stops at its first write. Its other writes (a title set by hand, a
mark, a purge) are unchanged.

The downgrade drops what this adds, with every tombstone and who-appears row, and puts the
two views back as `data_store` and `data_search_barrier` made them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

import sqlalchemy as sa
from alembic import context, op

revision: str = "0270_data_scrub"
down_revision: str | None = "0269_data_embeddings"
branch_labels: str | None = None
depends_on: str | None = None

#: The tables this migration creates, in the order they are made.
TABLES = ("scrub_state", "tombstones", "record_people")
#: What the write group may do to each, beyond reading it.
WRITES = {
    "scrub_state": "INSERT, UPDATE",
    "tombstones": "INSERT",
    "record_people": "INSERT, DELETE",
}
#: What a TRUNCATE's refusal says to do instead.
INSTEAD = {
    "scrub_state": "its rows go only with their workspace",
    "tombstones": "its rows go only with their workspace",
    "record_people": "delete its rows",
}

_WORKSPACE_KEY = (
    "tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE"
)
#: A day's revision as a foreign key names it: its rows move with it or the commit fails.
_DAY_REVISION = (
    "FOREIGN KEY (record_id, tenant_id, source_id, revision) "
    "REFERENCES data.records (id, tenant_id, source_id, revision) "
    "ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED"
)

_REVISION: tuple[str, ...] = (
    "CREATE SEQUENCE data.content_rev_seq",
    "ALTER TABLE data.records "
    "ADD COLUMN revision bigint NOT NULL DEFAULT nextval('data.content_rev_seq'), "
    "ADD COLUMN people_rev bigint",
    "ALTER TABLE data.records ADD CONSTRAINT records_scope_revision "
    "UNIQUE (id, tenant_id, source_id, revision)",
    # A day with no words names nobody and has no chunks (its words are its chunks), so an
    # insert of one passes either way.
    """CREATE FUNCTION data.day_words_named() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF (TG_OP = 'UPDATE' AND NEW.revision = OLD.revision)
     OR (NEW.body <> '[]'::jsonb AND NEW.people_rev IS DISTINCT FROM NEW.revision) THEN
    RAISE EXCEPTION 'a day''s words are written only under a new revision with who the day '
      'names: stop the copy worker of the previous release';
  END IF;
  RETURN NEW;
END $$""",
    "REVOKE ALL ON FUNCTION data.day_words_named() FROM PUBLIC",
    """CREATE TRIGGER records_words_named BEFORE INSERT OR UPDATE OF body ON data.records
  FOR EACH ROW EXECUTE FUNCTION data.day_words_named()""",
)

_TABLES: tuple[str, ...] = (
    f"""CREATE TABLE data.scrub_state (
  {_WORKSPACE_KEY} PRIMARY KEY,
  generation bigint NOT NULL DEFAULT 0)""",
    f"""CREATE TABLE data.tombstones (
  {_WORKSPACE_KEY},
  person_key text NOT NULL,
  generation bigint NOT NULL,
  PRIMARY KEY (tenant_id, person_key))""",
    f"""CREATE TABLE data.record_people (
  record_id uuid NOT NULL,
  {_WORKSPACE_KEY},
  source_id uuid NOT NULL,
  revision bigint NOT NULL,
  person_key text NOT NULL,
  role text NOT NULL CHECK (role IN ('author', 'mention')),
  n integer NOT NULL CHECK (n >= 1),
  PRIMARY KEY (record_id, person_key, role),
  {_DAY_REVISION})""",
    "CREATE INDEX record_people_person ON data.record_people (tenant_id, person_key)",
    # A workspace's deletion, or the change of its id, reaches these rows through the foreign
    # key's own trigger, so this one runs one level down (`pg_trigger_depth() > 1`); a direct
    # statement runs it at the first level and is refused. Nobody but a table's owner or a
    # superuser can add a trigger that would act one level down.
    """CREATE FUNCTION data.scrub_generation_up() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    IF pg_trigger_depth() > 1 THEN RETURN OLD; END IF;
    RAISE EXCEPTION 'data.scrub_state keeps its row while its workspace does';
  END IF;
  IF NEW.generation < OLD.generation THEN
    RAISE EXCEPTION 'data.scrub_state.generation only goes up';
  END IF;
  RETURN NEW;
END $$""",
    """CREATE FUNCTION data.tombstone_stays() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  IF pg_trigger_depth() > 1 AND TG_OP = 'DELETE' THEN RETURN OLD; END IF;
  IF pg_trigger_depth() > 1 AND (NEW.person_key, NEW.generation)
     IS NOT DISTINCT FROM (OLD.person_key, OLD.generation) THEN
    RETURN NEW;
  END IF;
  RAISE EXCEPTION 'a tombstone never changes and never goes while its workspace stays';
END $$""",
    # A trigger runs its function whatever the caller's rights: nobody else needs them.
    "REVOKE ALL ON FUNCTION data.scrub_generation_up() FROM PUBLIC",
    "REVOKE ALL ON FUNCTION data.tombstone_stays() FROM PUBLIC",
    """CREATE TRIGGER scrub_state_up BEFORE UPDATE OR DELETE ON data.scrub_state
  FOR EACH ROW EXECUTE FUNCTION data.scrub_generation_up()""",
    """CREATE TRIGGER tombstones_stay BEFORE UPDATE OR DELETE ON data.tombstones
  FOR EACH ROW EXECUTE FUNCTION data.tombstone_stays()""",
)

#: The vectors' table (`data_embeddings`) holds each vector's day and revision; the key binds
#: them to a revision the day still has. The index serves the key's checks on a day's delete
#: and rewrite.
_BOUND_KEY = (
    "CREATE INDEX chunk_embeddings_day ON data.chunk_embeddings (record_id)",
    f"ALTER TABLE data.chunk_embeddings ADD CONSTRAINT chunk_embeddings_revision_fk "
    f"{_DAY_REVISION}",
)

#: The two views as this migration leaves them: `revision` last on `records_v`, and the day's
#: revision on each search row.
_RECORDS_V = """CREATE OR REPLACE VIEW data.records_v WITH (security_barrier) AS
  SELECT id, source_id, kind, occurred_at, coalesce(title_override, title) AS title, payload,
         acl, revision
    FROM data.records"""
_CHUNK_SEARCH_V = """CREATE OR REPLACE VIEW data.chunk_search_v WITH (security_barrier) AS
  SELECT c.id AS chunk_id, c.record_id, c.ord, c.text, c.tsv, c.word_handling, r.title,
         c.occurred_at, r.revision
    FROM data.chunks c JOIN data.records_v r ON r.id = c.record_id"""
#: The two views as `data_store` and `data_search_barrier` made them, which the downgrade
#: puts back.
_RECORDS_V_BEFORE = """CREATE VIEW data.records_v WITH (security_barrier) AS
  SELECT id, source_id, kind, occurred_at, coalesce(title_override, title) AS title, payload,
         acl
    FROM data.records"""
_CHUNK_SEARCH_V_BEFORE = """CREATE VIEW data.chunk_search_v WITH (security_barrier) AS
  SELECT c.id AS chunk_id, c.record_id, c.ord, c.text, c.tsv, c.word_handling, r.title,
         c.occurred_at, CAST(NULL AS bigint) AS revision
    FROM data.chunks c JOIN data.records_v r ON r.id = c.record_id"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _tables(p: str) -> None:
    write = f"{p}daimon_data_write"
    for statement in (*_REVISION, *_TABLES):
        op.execute(statement)
    op.execute(f"GRANT USAGE ON SEQUENCE data.content_rev_seq TO {write}")
    for table in TABLES:
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, {WRITES[table]} ON data.{table} TO {write}")
        op.execute(
            f"CREATE POLICY tenant_write ON data.{table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON data.{table} "
            f"FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('{INSTEAD[table]}')"
        )


def _as_view_owner(p: str, statements: tuple[str, ...]) -> None:
    """Run ``statements`` as the views' owner: replacing a view needs its owner, and its grants
    stay with it. The store's migration lends the login that role with SET; where that grant
    was taken back by hand, the login lends it to itself again for these statements alone, by
    the ADMIN it holds on the group it made. The owner holds CREATE on the schema only while
    they run."""
    view_owner = f"{p}daimon_data_view_owner"
    has_set = sa.text("SELECT pg_has_role(current_user, :r, 'SET')")
    lent = not op.get_bind().execute(has_set, {"r": view_owner}).scalar()
    if lent:
        op.execute(
            f"GRANT {view_owner} TO CURRENT_USER WITH INHERIT FALSE, SET TRUE "
            "GRANTED BY CURRENT_USER"
        )
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"SET LOCAL ROLE {view_owner}")
    for statement in statements:
        op.execute(statement)
    op.execute("RESET ROLE")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")
    if lent:
        op.execute(f"REVOKE {view_owner} FROM CURRENT_USER GRANTED BY CURRENT_USER")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _tables(p)
    for statement in _BOUND_KEY:
        op.execute(statement)
    _as_view_owner(p, (_RECORDS_V, _CHUNK_SEARCH_V))


def downgrade() -> None:
    """Drops every tombstone, who-appears row and gate row with their tables, and each day's
    revision; puts the two views back as they were, with their grants and their owner."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    op.execute("ALTER TABLE data.chunk_embeddings DROP CONSTRAINT chunk_embeddings_revision_fk")
    op.execute("DROP INDEX data.chunk_embeddings_day")
    # The login owns the schema, so it may drop the views; the owner makes them again.
    op.execute("DROP VIEW data.chunk_search_v")
    op.execute("DROP VIEW data.records_v")
    restore = f"GRANT SELECT ON data.records_v, data.chunk_search_v TO {p}daimon_data_read"
    _as_view_owner(p, (_RECORDS_V_BEFORE, _CHUNK_SEARCH_V_BEFORE, restore))
    for table in reversed(TABLES):
        op.execute(f"DROP TABLE data.{table}")
    op.execute("DROP FUNCTION data.tombstone_stays()")
    op.execute("DROP FUNCTION data.scrub_generation_up()")
    op.execute("DROP TRIGGER records_words_named ON data.records")
    op.execute("DROP FUNCTION data.day_words_named()")
    op.execute("ALTER TABLE data.records DROP CONSTRAINT records_scope_revision")
    op.execute("ALTER TABLE data.records DROP COLUMN people_rev, DROP COLUMN revision")
    op.execute("DROP SEQUENCE data.content_rev_seq")
