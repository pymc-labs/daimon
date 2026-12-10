"""data_lifecycle: a source can be retired, resumed and purged.

`data.sources.publication` gains `purging` and `purged`: a purge writes `purging` before it
deletes the first stored day and `purged` when the last is gone, and nothing leaves either.
`retired` exists already. `data.sources.lifecycle_gen` is the source's lifecycle number:
retire, resume and the start of a purge each raise it, and an operator confirms a purge with
the number they were shown. A trigger refuses to lower it.

It is a contract change because the publication's check is replaced; the previous release
never writes the two new values, and the column has a default.

The downgrade drops the trigger, its function and the column, and puts the old check back,
which fails while any source is `purging` or `purged`: the previous release has no word for
them.

downgrade: destructive
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0263_data_lifecycle"
down_revision: str | None = "0262_room_readiness"
branch_labels: str | None = None
depends_on: str | None = None

#: Every value of `data.sources.publication` from this migration on.
PUBLICATIONS = "('started', 'shadow', 'published', 'retired', 'purging', 'purged')"
_BEFORE = "('started', 'shadow', 'published', 'retired')"

_GEN_UP = (
    """CREATE FUNCTION data.lifecycle_generation_up() RETURNS trigger LANGUAGE plpgsql
  SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RAISE EXCEPTION USING MESSAGE = format('data.sources.lifecycle_gen never goes back: a purge '
    'confirmed with %s would match again', NEW.lifecycle_gen);
END $$""",
    "REVOKE ALL ON FUNCTION data.lifecycle_generation_up() FROM PUBLIC",
    """CREATE TRIGGER sources_gen_up BEFORE UPDATE ON data.sources
  FOR EACH ROW WHEN (NEW.lifecycle_gen < OLD.lifecycle_gen)
  EXECUTE FUNCTION data.lifecycle_generation_up()""",
)


def _check(values: str) -> None:
    op.execute("ALTER TABLE data.sources DROP CONSTRAINT sources_publication_check")
    op.execute(
        "ALTER TABLE data.sources ADD CONSTRAINT sources_publication_check "
        f"CHECK (publication IN {values})"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    _check(PUBLICATIONS)
    op.execute("ALTER TABLE data.sources ADD COLUMN lifecycle_gen bigint NOT NULL DEFAULT 0")
    for statement in _GEN_UP:
        op.execute(statement)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP FUNCTION data.lifecycle_generation_up() CASCADE")
    op.execute("ALTER TABLE data.sources DROP COLUMN lifecycle_gen")
    _check(_BEFORE)
