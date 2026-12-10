"""search_jit_off: the two data searches run without JIT.

`data.search_text(text, integer)`, and `data.search_vectors(text, integer)` where the migrate
step added it, run with `jit = off`, set on the function beside its search path. The planner
overestimates the chunks joined to their records through the reading policies (about 21.5
million rows estimated for 18 thousand chunks), so at a few thousand days the search by meaning
is priced past `jit_above_cost` and every call pays to compile the query. Each function's
comment says so; the migrate step sets the same where it makes the search by meaning
(`daimon.data.store.search_setup`).

It is a contract change because it alters two functions the previous release runs; what they
return is unchanged, and that release's migrate step would put back the search by meaning
without the setting.

The downgrade resets the setting and drops the comment on each function that exists.

downgrade: safe
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0264_search_jit_off"
down_revision: str | None = "0263_data_lifecycle"
branch_labels: str | None = None
depends_on: str | None = None

#: Why the setting is there, on each function, so nobody takes it off as noise.
WHY = (
    "jit = off: the planner overestimates the chunks joined to their records through the "
    "reading policies, so a few thousand days price this search past jit_above_cost and every "
    "call would pay to compile it."
)


def _on_meaning(statements: str) -> str:
    """``statements`` run only where the search by meaning exists: the migrate step adds it
    where pgvector is installed."""
    return (
        "DO $meaning$ BEGIN "
        "IF to_regprocedure('data.search_vectors(text, integer)') IS NOT NULL THEN "
        f"{statements} END IF; END $meaning$"
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER FUNCTION data.search_text(text, integer) SET jit = off")
    op.execute(f"COMMENT ON FUNCTION data.search_text(text, integer) IS '{WHY}'")
    op.execute(
        _on_meaning(
            "ALTER FUNCTION data.search_vectors(text, integer) SET jit = off; "
            f"COMMENT ON FUNCTION data.search_vectors(text, integer) IS '{WHY}';"
        )
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("ALTER FUNCTION data.search_text(text, integer) RESET jit")
    op.execute("COMMENT ON FUNCTION data.search_text(text, integer) IS NULL")
    op.execute(
        _on_meaning(
            "ALTER FUNCTION data.search_vectors(text, integer) RESET jit; "
            "COMMENT ON FUNCTION data.search_vectors(text, integer) IS NULL;"
        )
    )
