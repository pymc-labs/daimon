"""account_identities: a person's account at an outside tool, linked by an operator.

One row says that an account of a workspace is also `<provider>:<namespace>:<subject>` at an
outside tool. The primary key gives an outside account one person per workspace; the unique
key gives a person one account per provider and namespace. The same outside account may be
linked in another workspace. A provider is lowercase letters; a namespace holds no ':'.
`proof` says how the link was made; only `admin` (an operator's command) is written yet.

The account must be of the link's workspace. A constraint trigger on this new table checks
it, because `accounts` has no unique (id, tenant_id) for a composite foreign key and the
migration lint refuses a unique index on an existing table. A link goes with its account and
its workspace. Main's login writes the table; the store's login gets no grant on it.

downgrade: destructive
schema: expand
"""

from __future__ import annotations

from alembic import op

revision: str = "0259_account_identities"
down_revision: str | None = "0258_workspace_file_revisions"
branch_labels: str | None = None
depends_on: str | None = None

_TABLE = """CREATE TABLE account_identities (
  tenant_id uuid NOT NULL,
  account_id uuid NOT NULL,
  provider text NOT NULL,
  namespace text NOT NULL DEFAULT '',
  subject text NOT NULL,
  proof text NOT NULL,
  came_from text NOT NULL DEFAULT '',
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT pk_account_identities PRIMARY KEY (tenant_id, provider, namespace, subject),
  CONSTRAINT uq_account_identities_account_provider
    UNIQUE (tenant_id, account_id, provider, namespace),
  CONSTRAINT fk_account_identities_tenants FOREIGN KEY (tenant_id)
    REFERENCES tenants (id) ON DELETE CASCADE,
  CONSTRAINT fk_account_identities_accounts FOREIGN KEY (account_id)
    REFERENCES accounts (id) ON DELETE CASCADE,
  CONSTRAINT ck_account_identities_provider CHECK (provider ~ '^[a-z]+$'),
  CONSTRAINT ck_account_identities_namespace CHECK (position(':' in namespace) = 0),
  CONSTRAINT ck_account_identities_subject CHECK (subject <> ''),
  CONSTRAINT ck_account_identities_proof CHECK (proof IN ('platform', 'admin', 'sign_in')))"""

# The same statements as `daimon.core._models.ACCOUNT_IDENTITIES_SAME_WORKSPACE`, which
# replaces the function where this creates it; a test keeps the two equal. The accounts table
# is the one beside the link's own table.
SAME_WORKSPACE = (
    """CREATE FUNCTION account_identities_same_workspace() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $guard$
DECLARE
    found_it boolean;
BEGIN
    EXECUTE format(
        'SELECT EXISTS (SELECT 1 FROM %I.accounts WHERE id = $1 AND tenant_id = $2)',
        TG_TABLE_SCHEMA
    ) INTO STRICT found_it USING NEW.account_id, NEW.tenant_id;
    IF NOT found_it THEN
        RAISE EXCEPTION 'the account is not of the link''s workspace'
            USING ERRCODE = 'check_violation', CONSTRAINT = 'account_identities_same_workspace';
    END IF;
    RETURN NULL;
END
$guard$""",
    """CREATE CONSTRAINT TRIGGER account_identities_same_workspace
AFTER INSERT OR UPDATE ON account_identities
FOR EACH ROW EXECUTE FUNCTION account_identities_same_workspace()""",
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_TABLE)
    for statement in SAME_WORKSPACE:
        op.execute(statement)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DROP TABLE account_identities")
    op.execute("DROP FUNCTION account_identities_same_workspace()")
