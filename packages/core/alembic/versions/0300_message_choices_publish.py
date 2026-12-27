"""Message choices: publish requests are a kind admins pick people for.

A workflow's publish request reaches the admins picked for the new kind `publish`, as the other
admin kinds do, so the check on `message_choices.kind` takes it. Nobody is picked, so a release
still running changes nothing. Downgrading drops the picks and switch-offs of the new kind.

downgrade: destructive
schema: contract
"""

from alembic import op

revision: str = "0300_message_choices_publish"
down_revision: str | None = "0299_message_choices"
branch_labels: str | None = None
depends_on: str | None = None

_BEFORE = "'share', 'review', 'ownerless', 'answers', 'routines'"
_AFTER = "'share', 'review', 'ownerless', 'publish', 'answers', 'routines'"


def _kinds(values: str) -> None:
    op.drop_constraint("ck_message_choices_kind", "message_choices", type_="check")
    op.create_check_constraint("ck_message_choices_kind", "message_choices", f"kind IN ({values})")


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    _kinds(_AFTER)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute("DELETE FROM message_choices WHERE kind = 'publish'")
    _kinds(_BEFORE)
