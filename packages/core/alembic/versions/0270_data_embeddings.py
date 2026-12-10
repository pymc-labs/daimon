"""data_embeddings: one vector per chunk and embedding specification, and the pin of which.

A specification is named by its id alone (`daimon.data.embedding.EmbeddingSpec`).
`data.embedding_specs` keeps each id a workspace has used with its canonical text, so status
can name the model and revision in words. `data.embedding_pin` holds, per workspace, the
specification search reads (`active`), the one new vectors are made for while they are
filled beside it (`building`), and the one whose vectors are still to be removed after a
switch (`previous`). `data.chunk_embeddings` keeps one row per chunk and specification, with
the chunk's day, source and revision; the vector itself, `vec`, is pgvector's `vector` of no
fixed width, added by the migrate step (`daimon.data.store.search_setup`) where pgvector is
installed, never by this migration. `data.embedding_counts` keeps counts per hour and
`data.embedding_progress` the times a stalled embedder is measured from: numbers and times
only, never text.

Every table carries its workspace and is deleted with it; a vector also goes with its chunk.
Each has row security on and forced with the write group's rule for the workspace the
transaction names, and refuses TRUNCATE. The write group may delete only what the embedding
loop removes: old vectors, old counts and the progress of old specifications.

The read role reads one thing: its workspace's active specification, through
`data.embedding_pin_v`, owned by the view owner, which may read the pin and the vectors of the
read context's workspace only (`embedding_read`). `data.embedding_due()` lists, across
workspaces, each one with a live source and its pin's ids, for the embedding loop: it is
SECURITY DEFINER, owned by the store's definer group, and only the write group may run it.

It is a contract change only because handing the view and the function to their groups lends
those groups CREATE on schema `data` and takes it back; everything else only adds new objects,
and the previous release uses none of them.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: destructive
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0270_data_embeddings"
down_revision: str | None = "0269_worker_beats"
branch_labels: str | None = None
depends_on: str | None = None

#: The tables this migration creates, in the order they are made.
TABLES = (
    "embedding_specs",
    "embedding_pin",
    "chunk_embeddings",
    "embedding_counts",
    "embedding_progress",
)
#: The tables whose rows the embedding loop deletes.
DELETED_BY_WRITER = ("chunk_embeddings", "embedding_counts", "embedding_progress")
#: The tables the view owner reads, for the read context's workspace only.
VIEW_OWNER_READS = ("embedding_pin", "chunk_embeddings")
DUE = "data.embedding_due()"

_WORKSPACE_KEY = (
    "tenant_id uuid NOT NULL REFERENCES tenants (id) ON UPDATE CASCADE ON DELETE CASCADE"
)
_SPEC = "REFERENCES data.embedding_specs (tenant_id, id) ON UPDATE CASCADE ON DELETE"

_TABLES: tuple[str, ...] = (
    f"""CREATE TABLE data.embedding_specs (
  {_WORKSPACE_KEY},
  id text NOT NULL,
  body jsonb NOT NULL,
  PRIMARY KEY (tenant_id, id))""",
    # A pin cannot be without its active specification; a building or previous one that is
    # deleted is no longer built or removed.
    f"""CREATE TABLE data.embedding_pin (
  {_WORKSPACE_KEY} PRIMARY KEY,
  active text NOT NULL,
  building text,
  previous text,
  FOREIGN KEY (tenant_id, active) {_SPEC} CASCADE,
  FOREIGN KEY (tenant_id, building) {_SPEC} SET NULL (building),
  FOREIGN KEY (tenant_id, previous) {_SPEC} SET NULL (previous))""",
    f"""CREATE TABLE data.chunk_embeddings (
  chunk_id uuid NOT NULL REFERENCES data.chunks (id) ON DELETE CASCADE,
  spec text NOT NULL,
  {_WORKSPACE_KEY},
  record_id uuid NOT NULL,
  source_id uuid NOT NULL,
  revision bigint NOT NULL,
  stored_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (chunk_id, spec))""",
    "CREATE INDEX chunk_embeddings_spec ON data.chunk_embeddings (tenant_id, spec)",
    f"""CREATE TABLE data.embedding_counts (
  {_WORKSPACE_KEY},
  spec text NOT NULL,
  hour timestamptz NOT NULL,
  stored bigint NOT NULL DEFAULT 0,
  gen bigint NOT NULL DEFAULT 0,
  moved bigint NOT NULL DEFAULT 0,
  changed bigint NOT NULL DEFAULT 0,
  gone bigint NOT NULL DEFAULT 0,
  failed bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (tenant_id, spec, hour))""",
    f"""CREATE TABLE data.embedding_progress (
  {_WORKSPACE_KEY},
  spec text NOT NULL,
  backlog_since timestamptz,
  last_stored_at timestamptz,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, spec))""",
)

_PIN_VIEW = """CREATE VIEW data.embedding_pin_v WITH (security_barrier) AS
  SELECT tenant_id, active FROM data.embedding_pin
   WHERE tenant_id = (SELECT data.ctx_workspace())"""

# Ids only, across workspaces: each workspace with a live source, and its pin where it has
# one. The loop then works in each one's own transaction.
_DUE = f"""CREATE FUNCTION {DUE}
  RETURNS TABLE (tenant_id uuid, active text, building text)
  LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
  SELECT w.tenant_id, p.active, p.building
    FROM (SELECT DISTINCT s.tenant_id FROM data.sources s
           WHERE s.publication IN ('started', 'published') AND s.status = 'active') w
    LEFT JOIN data.embedding_pin p ON p.tenant_id = w.tenant_id
   ORDER BY w.tenant_id
$$"""

_WORKSPACE = "tenant_id = NULLIF(current_setting('daimon.tenant_id', true), '')::uuid"
_READ_WORKSPACE = "tenant_id = (SELECT data.ctx_workspace())"


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def _tables(p: str) -> None:
    write, view_owner = f"{p}daimon_data_write", f"{p}daimon_data_view_owner"
    definer = f"{p}daimon_data_definer"
    for statement in _TABLES:
        op.execute(statement)
    for table in TABLES:
        op.execute(f"ALTER TABLE data.{table} ENABLE ROW LEVEL SECURITY")
        op.execute(f"ALTER TABLE data.{table} FORCE ROW LEVEL SECURITY")
        op.execute(f"GRANT SELECT, INSERT, UPDATE ON data.{table} TO {write}")
        op.execute(
            f"CREATE POLICY tenant_write ON data.{table} FOR ALL TO {write} "
            f"USING ({_WORKSPACE}) WITH CHECK ({_WORKSPACE})"
        )
        op.execute(
            f"CREATE TRIGGER {table}_truncate BEFORE TRUNCATE ON data.{table} "
            "FOR EACH STATEMENT EXECUTE FUNCTION data.refuse_truncate('delete its rows')"
        )
    for table in DELETED_BY_WRITER:
        op.execute(f"GRANT DELETE ON data.{table} TO {write}")
    for table in VIEW_OWNER_READS:
        op.execute(f"GRANT SELECT ON data.{table} TO {view_owner}")
        op.execute(
            f"CREATE POLICY embedding_read ON data.{table} FOR SELECT TO {view_owner} "
            f"USING ({_READ_WORKSPACE})"
        )
    op.execute(f"GRANT SELECT ON data.embedding_pin TO {definer}")
    op.execute(
        f"CREATE POLICY definer_read ON data.embedding_pin FOR SELECT TO {definer} USING (true)"
    )


def _pin_view(p: str) -> None:
    read, view_owner = f"{p}daimon_data_read", f"{p}daimon_data_view_owner"
    op.execute(_PIN_VIEW)
    # Granted while the login owns it: the login holds the view owner without INHERIT, so a
    # grant after the hand-over would change nothing. The view owner keeps it.
    op.execute(f"GRANT SELECT ON data.embedding_pin_v TO {read}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {view_owner}")
    op.execute(f"ALTER VIEW data.embedding_pin_v OWNER TO {view_owner}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {view_owner}")


def _due(p: str) -> None:
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    op.execute(_DUE)
    op.execute(f"REVOKE ALL ON FUNCTION {DUE} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {DUE} TO {write}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    op.execute(f"ALTER FUNCTION {DUE} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    _tables(p)
    _pin_view(p)
    _due(p)


def downgrade() -> None:
    """Drops the view, the function and the tables with their rows: every specification,
    pin, vector (its column goes with its table), count and progress time."""
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP VIEW data.embedding_pin_v")
    op.execute(f"DROP FUNCTION {DUE}")
    for table in reversed(TABLES):
        op.execute(f"DROP TABLE data.{table}")
