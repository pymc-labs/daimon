"""receipt_accounts: a read receipt never keeps the id of an account that was erased.

Main's purge clears a person from the receipts that exist when it runs
(`daimon.core.stores.read_receipts`). A call still running then writes its receipt later, so
the receipts' fence is on the insert, ordered by the purge's own lock:

- `public.account_erasure_lock(account)`: the key of an account's erasure lock, the one place
  it is worked out. The purge takes it exclusively first, before it clears receipts and
  deletes the account, through `daimon.core.stores.privacy_session_deletes.lock_account`,
  which calls this function; so do the other holders of that lock.
- `data.hold_accounts(accounts)`: takes each account's lock shared, in the order of its id,
  the order `lock_people` takes them exclusively, until the transaction ends. The receipt
  writer holds every account of a receipt first (`daimon.data.store.receipts`), so a
  receipt's locks never cross another holder's.
- `data.receipt_account()`: before each receipt or item is inserted, holds the account it
  names (the asker's `account_id`, an item's `owner_account_id`), then, in a statement of its
  own and so with a snapshot taken after the wait, stores null for an account that is not in
  the row's own workspace (its `tenant_id`, which the row rules hold to the receipt's), as the
  purge's clearing writes. A purge that committed first is seen; one still running waits for
  the receipt's transaction and then clears what it committed. A receipt never keeps an id
  of another workspace's account, so what it stores says no more than the workspace's own
  views (`data.ws_principals`) do.

The functions are owned by the store's definer group, as `data.journal_maker` is. The definer
reads `accounts` by its id and workspace alone, a column grant: whether an account is in a
workspace, nothing else.
The triggers exist with the receipts' tables, so nowhere the store's schema is absent.

It only adds, but a trigger on tables the previous release writes is a contract change by the
check's reading: the previous release's receipts get the same fence, and it reads nothing the
trigger changes.

Role names take the optional prefix of `data_store` (`alembic -x role_prefix=<p>`).

downgrade: safe
schema: contract
"""

from __future__ import annotations

import re

from alembic import context, op

revision: str = "0280_receipt_accounts"
down_revision: str | None = "0279_read_receipts"
branch_labels: str | None = None
depends_on: str | None = None

LOCK = "public.account_erasure_lock(uuid)"
HOLD = "data.hold_accounts(uuid[])"
RECEIPT = "data.receipt_account()"
#: The receipts' tables and the column of each that names an account.
FENCED = {"read_receipts": "account_id", "read_receipt_items": "owner_account_id"}
TRIGGER = "receipt_account"

_LOCK = """CREATE FUNCTION public.account_erasure_lock(account uuid) RETURNS bigint
  LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
  SELECT hashtextextended(account::text, 0) $$"""
_HOLD = """CREATE FUNCTION data.hold_accounts(accounts uuid[]) RETURNS void
  LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE who uuid;
BEGIN
  FOR who IN SELECT DISTINCT a FROM unnest(accounts) AS a WHERE a IS NOT NULL ORDER BY a LOOP
    PERFORM pg_advisory_xact_lock_shared(public.account_erasure_lock(who));
  END LOOP;
END $$"""
#: The existence check, in the row's own workspace, is a statement after the wait: in a
#: VOLATILE function each statement takes its own snapshot, so it sees a purge that committed
#: while the lock was waited for.
_RECEIPT = """CREATE FUNCTION data.receipt_account() RETURNS trigger
  LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE who uuid;
BEGIN
  IF TG_TABLE_NAME = 'read_receipts' THEN
    who := NEW.account_id;
  ELSE
    who := NEW.owner_account_id;
  END IF;
  IF who IS NULL THEN
    RETURN NEW;
  END IF;
  PERFORM data.hold_accounts(ARRAY[who]);
  IF NOT EXISTS (
    SELECT 1 FROM public.accounts a WHERE a.id = who AND a.tenant_id = NEW.tenant_id
  ) THEN
    IF TG_TABLE_NAME = 'read_receipts' THEN
      NEW.account_id := NULL;
    ELSE
      NEW.owner_account_id := NULL;
    END IF;
  END IF;
  RETURN NEW;
END $$"""


def _prefix() -> str:
    prefix = context.get_x_argument(as_dictionary=True).get("role_prefix", "")
    if prefix and not re.fullmatch(r"[a-z][a-z0-9_]{0,24}", prefix):
        raise RuntimeError("role_prefix is lower-case letters, digits and underscores")
    return prefix


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    p = _prefix()
    write, definer = f"{p}daimon_data_write", f"{p}daimon_data_definer"
    for statement in (_LOCK, _HOLD, _RECEIPT):
        op.execute(statement)
    for table in FENCED:
        op.execute(
            f"CREATE TRIGGER {TRIGGER} BEFORE INSERT ON data.{table} "
            f"FOR EACH ROW EXECUTE FUNCTION {RECEIPT}"
        )
    for function in (LOCK, HOLD, RECEIPT):
        op.execute(f"REVOKE ALL ON FUNCTION {function} FROM PUBLIC")
    op.execute(f"GRANT EXECUTE ON FUNCTION {LOCK} TO {definer}")
    op.execute(f"GRANT SELECT (id, tenant_id) ON public.accounts TO {definer}")
    op.execute(f"GRANT CREATE ON SCHEMA data TO {definer}")
    for function in (HOLD, RECEIPT):
        op.execute(f"ALTER FUNCTION {function} OWNER TO {definer}")
    op.execute(f"REVOKE CREATE ON SCHEMA data FROM {definer}")
    op.execute(f"SET LOCAL ROLE {definer}")
    op.execute(f"GRANT EXECUTE ON FUNCTION {HOLD} TO {write}")
    op.execute("RESET ROLE")


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    definer = f"{_prefix()}daimon_data_definer"
    for table in FENCED:
        op.execute(f"DROP TRIGGER {TRIGGER} ON data.{table}")
    op.execute(f"DROP FUNCTION {RECEIPT}")
    op.execute(f"DROP FUNCTION {HOLD}")
    op.execute(f"REVOKE SELECT (id, tenant_id) ON public.accounts FROM {definer}")
    op.execute(f"DROP FUNCTION {LOCK}")
