"""Use the established isolated database fixtures for extra oracle scenarios."""

import re
from pathlib import Path

import pytest
from daimon.testing.db import db_clean as db_clean
from daimon.testing.db import db_engine as db_engine
from daimon.testing.db import db_schema as db_schema
from daimon.testing.db import db_session as db_session
from daimon.testing.db import db_session_factory as db_session_factory
from daimon.testing.known_failing import KnownFailure, mark_known_failing
from daimon.testing.pytest_plugin import plain_cards as plain_cards

#: The goldens re-recorded since `live/scenarios.json` pinned their sha256, and the scenario
#: whose source test was renamed since. A new drift changes the message and fails the run.
_RE_RECORDED = (
    "approval_card, approval_card_discord, billing_replay, blocked_balance, blocked_cap, "
    "cancel_mid_stream, ceiling, cold_discord, cold_slack, dead_session, dm_delivery, dm_turn, "
    "handoff_continuation, handoff_full, handoff_transcript, mcp_cancel_turn, mcp_continue_turn, "
    "mcp_degraded, mcp_start_turn, plain_discord, plain_slack, plain_turn, rate_limit, reconnect, "
    "scheduler_run, sealed_channel, tool_use, wake_continuation"
)
_DRIFT = "scenario source node changed: dead_session; canonical golden changed: " + _RE_RECORDED

#: Tests here that fail on main, each with its error and cause (`daimon.testing.known_failing`).
KNOWN_FAILING = {
    "live/test_bindings.py::test_all_sources_and_judge_tasks_are_covered_without_auth": (
        KnownFailure(
            raises=ValueError,
            match=f"^{re.escape(_DRIFT)}$",
            cause=(
                "28 of the 33 goldens were re-recorded and `dead_session`'s source test was "
                "renamed after `live/scenarios.json` pinned them; each live recipe needs review "
                "against its new golden before its pin moves"
            ),
        )
    ),
}


def pytest_collection_modifyitems(session: pytest.Session, items: list[pytest.Item]) -> None:
    mark_known_failing(session, items, Path(__file__).parent, KNOWN_FAILING)
