"""agent_backend_revision: a self-hosted revision no longer names an environment.

The model now comes from the tenant's self-hosted setup and catalog, so new self-hosted
revisions store no `environment`. The check keeps only the `sh_env_` shape of a value
that is set. Downgrading restores the pairing for new rows only (`NOT VALID`): rows
written since keep their null environment, which the previous release refuses to run.

downgrade: safe
schema: contract
"""

from alembic import op

revision: str = "0279_backend_no_environment"
down_revision: str | None = "0278_selfhosted_models"
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint("ck_agent_backend_environment", "agent_backend_revision", type_="check")
    op.create_check_constraint(
        "ck_agent_backend_environment",
        "agent_backend_revision",
        "environment IS NULL OR left(environment, 7) = 'sh_env_'",
    )


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.drop_constraint("ck_agent_backend_environment", "agent_backend_revision", type_="check")
    op.execute(
        "ALTER TABLE agent_backend_revision ADD CONSTRAINT ck_agent_backend_environment CHECK ("
        "(environment IS NULL) = (backend IS DISTINCT FROM 'selfhosted')"
        " AND (environment IS NULL OR left(environment, 7) = 'sh_env_')) NOT VALID"
    )
