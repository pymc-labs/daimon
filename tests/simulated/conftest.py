"""Simulated turns: the real entry points and pipeline, provider HTTP from strict fakes."""

from __future__ import annotations

import pytest
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_committing_engine as db_committing_engine
from daimon.testing.db import db_committing_pool as db_committing_pool
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.pytest_plugin import db_preflight as db_preflight
from daimon.testing.teams_claims import (
    teams_apps_register as teams_apps_register,
)


@pytest.fixture(autouse=True)
def _fresh_database(db_clean: None) -> None:  # pyright: ignore[reportUnusedFunction]
    """Every simulated install starts from an empty database: a fresh tenant."""
