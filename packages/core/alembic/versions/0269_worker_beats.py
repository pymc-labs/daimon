"""worker_beats: each copy worker process reports that it is alive and how much it has done.

`data.worker_beats` holds one row per worker process, named as the worker names itself. The
process's heartbeat writes it every half minute: `beat_at` is the latest report, `units` the
units of work its loop has committed since it started, `progress_at` the last report at which
that count went up, `failed_steps` the loop's steps that raised in a row, and `release` the
build it runs. `daimon sources status` reads the freshest rows to say whether a worker is
running, stuck or failing; every process start adds a row, so the index on `beat_at` lets it
read the recent ones and the latest without the whole history. The rows name no workspace
and hold nothing of one, so the table has no row rules; the store's write group may read, add
and update them.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0269_worker_beats"
down_revision: str | None = "0268_data_search_barrier"
branch_labels: str | None = None
depends_on: str | None = None


def _write_group() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return f"{prefix}daimon_data_write"


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    write = _write_group()
    op.execute(
        """CREATE TABLE data.worker_beats (
  worker text PRIMARY KEY,
  started_at timestamptz NOT NULL DEFAULT now(),
  beat_at timestamptz NOT NULL DEFAULT now(),
  units bigint NOT NULL DEFAULT 0,
  failed_steps integer NOT NULL DEFAULT 0,
  progress_at timestamptz NOT NULL DEFAULT now(),
  release text
)"""
    )
    op.execute("CREATE INDEX worker_beats_beat_at ON data.worker_beats (beat_at)")
    op.execute(f"GRANT SELECT, INSERT, UPDATE ON data.worker_beats TO {write}")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE data.worker_beats")
