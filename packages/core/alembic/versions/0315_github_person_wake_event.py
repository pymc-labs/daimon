"""Record the mode of a GitHub request wake in its continuation reason.

downgrade: destructive
schema: contract
"""

import sqlalchemy as sa
from alembic import op

revision: str = "0315_github_person_wake_event"
down_revision: str | None = "0314_gemini_pending_deletes"
branch_labels: str | None = None
depends_on: str | None = None


_OLD = (
    "reason IN ('task_handoff', 'private_input_applied', 'timer', "
    "'github_access_ready', 'watch_fired', 'job_finished', 'watch_report', "
    "'confirmed_call')"
)
_NEW = (
    "reason IN ('task_handoff', 'private_input_applied', 'timer', "
    "'github_access_ready', 'github_person_continuing', 'watch_fired', "
    "'job_finished', 'watch_report', 'confirmed_call')"
)


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint("ck_task_continuations_reason", "task_continuations", type_="check")
    op.create_check_constraint("ck_task_continuations_reason", "task_continuations", _NEW)


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    if (
        op.get_bind()
        .execute(
            sa.text(
                "SELECT EXISTS (SELECT 1 FROM task_continuations "
                "WHERE reason = 'github_person_continuing')"
            )
        )
        .scalar()
    ):
        raise RuntimeError("GitHub person wake events must be delivered or removed first")
    op.drop_constraint("ck_task_continuations_reason", "task_continuations", type_="check")
    op.create_check_constraint("ck_task_continuations_reason", "task_continuations", _OLD)
