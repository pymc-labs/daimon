"""fair_order: the copy's order of work keeps its place in the rows.

The kinds of work under the marks (`copy`, `new`, `daily`) take turns in the order they were
last served (`source_work.served`, the one served longest ago first). The transaction that
writes a unit's outcome also moves its kind to the back and the kind's cursor past the item:
`copy_item`, `new_room`, the re-check's own `rewalk_room` and `rewalk_day`, and the slow
sweep's `sweep_room` and `sweep_day`. `mark_run` counts mark units in a row.

Every pass works the list that existed when it began: rows carry `born`, a number of
`data.change_seq` (`copy_positions`, `parent_listings`, `pending_threads`), and a pass keeps
the number it began at (`copy_born`, `rewalk_born`, `sweep_born`); the pass for new messages
numbers its rooms instead (`source_work.new_pass`, `copy_positions.new_pass`).
`copy_positions.listed_head` is the newest message the last inventory listed for the room. A
parent's listing is read in slices (`list_before` with `list_started`, both set or both
empty). The slow sweep reads days older than the re-check's window, up to `sweep_upto`, fixed
when its pass began; `sweep_tick` counts the re-check's day units since its last unit, and
`sweep_due_at` says when it may take one while no recent work is due. `day_marks.refusals`
counts how often Discord refused a mark's read; from the second refusal it waits one minute,
doubling to fifteen. `continue_wait` says a continuation is Discord's or the budget's wait,
which a fresh mark does not cut short.

Every column is nullable or has a default, and the previous release reads none of them. It
is declared a contract change because the checks and the numbered defaults are more than the
migration lint counts as additions. The downgrade drops the columns: the order's places are
lost and a later copy replays them.

downgrade: destructive
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0266_fair_order"
down_revision: str | None = "0265_day_placement"
branch_labels: str | None = None
depends_on: str | None = None

_COLUMNS = (
    "ALTER TABLE data.source_work "
    "ADD COLUMN served text[] NOT NULL DEFAULT '{copy,new,daily}' "
    "CONSTRAINT source_work_served_check "
    "CHECK (served @> ARRAY['copy', 'new', 'daily'] AND cardinality(served) = 3), "
    "ADD COLUMN mark_run smallint NOT NULL DEFAULT 0, "
    "ADD COLUMN copy_item text, ADD COLUMN copy_born bigint NOT NULL DEFAULT 0, "
    "ADD COLUMN new_room text, ADD COLUMN new_pass bigint NOT NULL DEFAULT 0, "
    "ADD COLUMN rewalk_born bigint, "
    "ADD COLUMN sweep_room text, ADD COLUMN sweep_day date, ADD COLUMN sweep_upto date, "
    "ADD COLUMN sweep_due_at timestamptz, ADD COLUMN sweep_born bigint, "
    "ADD COLUMN sweep_tick smallint NOT NULL DEFAULT 0, "
    "ADD COLUMN continue_wait boolean NOT NULL DEFAULT false",
    "ALTER TABLE data.copy_positions ADD COLUMN listed_head text, ADD COLUMN new_pass bigint, "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq')",
    "ALTER TABLE data.parent_listings ADD COLUMN list_before timestamptz, "
    "ADD COLUMN list_started timestamptz, "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq'), "
    "ADD CONSTRAINT parent_listings_slice_check "
    "CHECK ((list_before IS NULL) = (list_started IS NULL))",
    "ALTER TABLE data.pending_threads "
    "ADD COLUMN born bigint NOT NULL DEFAULT nextval('data.change_seq')",
    "ALTER TABLE data.day_marks ADD COLUMN refusals smallint NOT NULL DEFAULT 0",
)

_DROPS = (
    "ALTER TABLE data.day_marks DROP COLUMN refusals",
    "ALTER TABLE data.pending_threads DROP COLUMN born",
    "ALTER TABLE data.parent_listings DROP CONSTRAINT parent_listings_slice_check, "
    "DROP COLUMN list_before, DROP COLUMN list_started, DROP COLUMN born",
    "ALTER TABLE data.copy_positions DROP COLUMN listed_head, DROP COLUMN new_pass, "
    "DROP COLUMN born",
    "ALTER TABLE data.source_work DROP COLUMN served, DROP COLUMN mark_run, "
    "DROP COLUMN copy_item, DROP COLUMN copy_born, DROP COLUMN new_room, DROP COLUMN new_pass, "
    "DROP COLUMN rewalk_born, DROP COLUMN sweep_room, DROP COLUMN sweep_day, "
    "DROP COLUMN sweep_upto, DROP COLUMN sweep_due_at, DROP COLUMN sweep_born, "
    "DROP COLUMN sweep_tick, DROP COLUMN continue_wait",
)

def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for statement in _COLUMNS:
        op.execute(statement)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    for statement in _DROPS:
        op.execute(statement)
