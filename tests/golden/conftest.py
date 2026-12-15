"""Use the established isolated database fixtures for extra oracle scenarios."""

from pathlib import Path

import pytest
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.known_failing import KnownFailure, mark_known_failing
from daimon.testing.pytest_plugin import plain_cards as plain_cards
from mux.errors import ScopeViolation

#: Tests here that fail on main, each with its error and cause (`daimon.testing.known_failing`).
KNOWN_FAILING = {
    "live/test_bindings.py::test_all_sources_and_judge_tasks_are_covered_without_auth": (
        KnownFailure(
            raises=ValueError,
            match=r"^canonical golden changed: ",
            cause=(
                "25 of the 33 goldens were re-recorded after `live/scenarios.json` pinned "
                "their sha256; each live recipe needs review against its new golden before "
                "its hash moves"
            ),
        )
    ),
    "test_boundary_scenarios.py::test_ceiling_after_http_setup_closes_stream": KnownFailure(
        raises=ScopeViolation,
        match=r"^sess_ceiling: mux turns require the caller's authorized scope",
        cause="the ceiling turn opens no authorized mux scope",
    ),
}


def pytest_collection_modifyitems(session: pytest.Session, items: list[pytest.Item]) -> None:
    mark_known_failing(session, items, Path(__file__).parent, KNOWN_FAILING)
