"""The triggers on main's change journal that another owner's migration puts there.

The data store's migration puts `change_journal_maker` on `public.change_journal`: a row
written for a person whose account was erased is written with `ERASED_MAKER` as its maker. Its
function is in the store's schema `data`, as the journal's own TRUNCATE refusal is, so the
trigger exists exactly where that schema does. Whoever alters the table reads this first.

Main's purge clears an erased account from the read receipts as well, and the store's
`receipt_account` trigger on both receipt tables keeps it out of a receipt written after: it
takes the account's erasure lock, the purge's own key (`account_erasure_lock`), shared.
"""

import inspect
import re
from pathlib import Path

from daimon.core.changes import journal
from daimon.core.stores import privacy_session_deletes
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
#: Each trigger on the read receipts' tables, by table: one, made by `0280_receipt_accounts`.
RECEIPT_TRIGGERS = {"read_receipts": "receipt_account", "read_receipt_items": "receipt_account"}
_ON_RECEIPTS = (
    "SELECT c.relname, t.tgname FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid "
    "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'data' "
    "AND c.relname IN ('read_receipts', 'read_receipt_items') AND NOT t.tgisinternal"
)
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
    receipts = load_migration("receipt_accounts")
    assert {table: receipts.TRIGGER for table in receipts.FENCED} == RECEIPT_TRIGGERS
    # The lock's key is worked out in one place, the database's, by the purge and the receipts.
    assert "public.account_erasure_lock(who)" in receipts._HOLD  # pyright: ignore[reportPrivateUsage]
    lock = inspect.getsource(privacy_session_deletes.lock_account)
    assert "public.account_erasure_lock(" in lock and "hashtext" not in lock


async def test_the_journal_has_the_stores_trigger_wherever_the_stores_schema_is(
    db_session: AsyncSession,
) -> None:
    """On the database main's migrations made, the journal carries the store's trigger when the
    store's schema is there, and not otherwise."""
    schema = (await db_session.execute(text("SELECT to_regnamespace('data')"))).scalar()
    there = set((await db_session.execute(text(_THERE))).scalars())
    assert ("change_journal_maker" in there) == (schema is not None)
    on_receipts = dict((await db_session.execute(text(_ON_RECEIPTS))).tuples().all())
    assert on_receipts == (RECEIPT_TRIGGERS if schema is not None else {})
