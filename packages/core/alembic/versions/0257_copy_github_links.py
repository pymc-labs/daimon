"""Copy every account's GitHub link into `account_external_ids`.

Each `account_github_links` row with its `github_user_links` row becomes the account's
`github` tie, in every tenant: id, login, how it was made, the chat account it was made
from, status, both generations and when. No token and no expiry: a copy the old tables no
longer update must not hold a credential. The old tables stay and stay the ones read and
written. A row already there is left as it is, so running it again changes nothing. Data
only.

downgrade: safe
schema: contract
"""

from __future__ import annotations

from alembic import op

revision: str = "0257_copy_github_links"
down_revision: str | None = "0256_identity_and_spaces_policy"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(
        """
        INSERT INTO account_external_ids (
            tenant_id, account_id, kind, value, label, how, platform, platform_user_id,
            status, token_generation, link_generation, made_at
        )
        SELECT a.tenant_id, l.account_id, 'github', u.github_user_id::text, u.login,
            l.verified_via, l.platform, l.platform_user_id, u.status, u.token_generation,
            u.link_generation, l.linked_at
        FROM account_github_links l
        JOIN github_user_links u ON u.github_user_id = l.github_user_id
        JOIN accounts a ON a.id = l.account_id
        ON CONFLICT (account_id, kind) DO NOTHING
        """
    )


def downgrade() -> None:
    # Nothing reads or writes the `github` ties yet: the old tables still hold every link.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DELETE FROM account_external_ids WHERE kind = 'github'")
