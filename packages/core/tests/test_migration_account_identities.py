"""The account identities migration and the models agree on the check of a link's workspace."""

from daimon.core._models import ACCOUNT_IDENTITIES_SAME_WORKSPACE
from daimon.testing.migrations import load_migration

MIGRATION = load_migration("account_identities")


def test_the_models_check_is_the_migrations() -> None:
    """A schema built from the models checks a link's workspace as the migration does."""
    created = tuple(
        s.replace("CREATE OR REPLACE ", "CREATE ", 1) for s in ACCOUNT_IDENTITIES_SAME_WORKSPACE
    )
    assert created == MIGRATION.SAME_WORKSPACE
