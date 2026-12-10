"""The triggers on main's change journal that another owner's migration puts there.

The data store's migration puts `change_journal_maker` on `public.change_journal`: a row
written for a person whose account was erased is written with `ERASED_MAKER` as its maker. Its
function is in the store's schema `data`, as the journal's own TRUNCATE refusal is, so the
trigger exists exactly where that schema does. Whoever alters the table reads this first.
"""

import re
from pathlib import Path

from daimon.core.changes import journal
from daimon.testing.migrations import load_migration
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

REPO = Path(__file__).resolve().parents[4]
VERSIONS = REPO / "packages/core/alembic/versions"
#: Each trigger on the change journal, by the migration that makes it.
TRIGGERS = {
    "change_journal_truncate": "0257_change_journal",
    "change_journal_maker": "0274_erased_accounts",
}
_ON_JOURNAL = re.compile(r"CREATE TRIGGER (\w+)\s[^;]*?\bON (?:public\.)?change_journal\b", re.S)
_THERE = (
    "SELECT t.tgname FROM pg_trigger t WHERE t.tgrelid = to_regclass('public.change_journal') "
    "AND NOT t.tgisinternal"
)


def test_every_trigger_on_the_journal_is_listed_with_the_migration_that_makes_it() -> None:
    """A new trigger on the journal fails here until it is listed; the store's, whose
    function is in the store's schema, is named in the journal's own module."""
    made = {
        name: path.stem
        for path in sorted(VERSIONS.glob("*.py"))
        for name in _ON_JOURNAL.findall(path.read_text())
    }
    assert made == TRIGGERS
    store = load_migration("erased_accounts")
    assert store.MAKER.startswith("data.")
    assert "ON public.change_journal" in store._MAKER_TRIGGER  # pyright: ignore[reportPrivateUsage]
    assert "`change_journal_maker`" in (journal.__doc__ or "")


async def test_the_journal_has_the_stores_trigger_wherever_the_stores_schema_is(
    db_session: AsyncSession,
) -> None:
    """On the database main's migrations made, the journal carries the store's trigger when the
    store's schema is there, and not otherwise."""
    schema = (await db_session.execute(text("SELECT to_regnamespace('data')"))).scalar()
    there = set((await db_session.execute(text(_THERE))).scalars())
    assert ("change_journal_maker" in there) == (schema is not None)
