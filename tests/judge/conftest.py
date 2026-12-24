"""Replay the frozen Gemini fixtures inside their seven-day workspace window,
with no read backoff (tapes are deterministic)."""

import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from daimon.core.errors import TurnError
from daimon.testing.known_failing import KnownFailure, mark_known_failing

# The pinned native fixtures were recorded at this instant (their snapshots'
# `updated`). Gemini workspaces expire seven days after activity, so against
# the wall clock every replayed session read as expired from 2026-10-17.
FIXTURE_RECORDED_AT = datetime(2026, 10, 10, tzinfo=UTC)


@pytest.fixture(autouse=True)
def gemini_fixture_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    from mux.drivers.gemini import core

    start = time.monotonic()
    anchor = FIXTURE_RECORDED_AT + timedelta(hours=1)
    monkeypatch.setattr(core, "now", lambda: anchor + timedelta(seconds=time.monotonic() - start))
    # A missing tape reply never appears on a retry, and the read backoff would
    # only outlast the catalog turn clock. Fail on the first read instead.
    monkeypatch.setattr(core, "INTERACTION_READ_RETRY_DELAYS_S", ())


_NO_REPLY = KnownFailure(
    raises=TurnError,
    match=r"^connection_lost: Connection error\.$",
    cause=(
        "the replayed Anthropic turn makes a request its recording has no answer for, so the "
        "turn ends `connection_lost`"
    ),
)
_NO_TERMINAL = KnownFailure(
    raises=ValueError,
    match=r"^host callback has no authoritative native terminal",
    cause="the Gemini host callback has no authoritative native terminal for the turn",
)

#: Tests here that fail on main, each with its error and cause (`daimon.testing.known_failing`).
#: Every other test in this folder is an offline test and runs in CI; only
#: `test_manual.py` needs the `judge` marker and a subscription login.
KNOWN_FAILING = {
    "test_catalog_product_context.py::"
    "test_pinned_product_turn_executes_real_admission_preparation_and_postgres_journal"
    "[QA-NEW10-SPLIT-ANSWER-AND-CHUNK-REPLY-anthropic]": _NO_REPLY,
    "test_catalog_product_context.py::"
    "test_pinned_product_turn_executes_real_admission_preparation_and_postgres_journal"
    "[QA-NEW37-MARKDOWN-TABLE-READABLE-anthropic]": _NO_REPLY,
    **{
        "test_product_preparation_fixtures.py::"
        "test_published_fresh_recipe_executes_actual_product_turn_without_prewarming"
        f"[{case}-anthropic]": _NO_REPLY
        for case in (
            "QA-D11-FOOTER-COST-MATCHES-LEDGER",
            "QA-NEW10-SPLIT-ANSWER-AND-CHUNK-REPLY",
            "QA-NEW37-MARKDOWN-TABLE-READABLE",
            "QA-NEW8-LINK-PAGE-THREAD-TITLE",
            "QA-NEW9-NO-INTERNAL-PLUMBING",
        )
    },
    "test_catalog_optional_providers.py::test_anthropic_catalog_without_optional_host_modules": (
        KnownFailure(
            raises=AssertionError,
            match=r"openai_late_usage import(?s:.*)optional provider host absent",
            cause=(
                "`daimon.core.provider_turn_cost` imports `daimon.core.turn.openai_late_usage` "
                "unconditionally, so the Anthropic catalog no longer loads without the OpenAI "
                "host"
            ),
        )
    ),
    "test_gemini_catalog.py::test_fenced_followup_reuses_the_session_and_excludes_old_output": (
        _NO_TERMINAL
    ),
    "test_platform_catalog_surface_gemini.py::"
    "test_real_native_hosts_bind_newly_pinned_platform_followup_microcases[gemini-slack]": (
        _NO_TERMINAL
    ),
    "test_platform_catalog_surface_gemini.py::"
    "test_real_native_hosts_bind_newly_pinned_platform_followup_microcases[gemini-teams]": (
        _NO_TERMINAL
    ),
    "test_headless_output.py::"
    "test_captures_actual_headless_host_return_not_pretool_text_or_truncated_suffix": (
        KnownFailure(
            raises=AttributeError,
            match=r"daimon\.core\.headless_runner.* has no attribute 'load_turn_settings'",
            cause="patches `daimon.core.headless_runner.load_turn_settings`, which no longer exists",
        )
    ),
    "test_headless_executor.py::test_corrupt_native_records_cannot_make_completed_evidence"
    "[foreign_root]": KnownFailure(
        raises=pytest.fail.Exception,
        match=r"^DID NOT RAISE <class 'ValueError'>",
        cause="a native record under a foreign root is accepted instead of refused",
    ),
    "test_discord_catalog_surface.py::"
    "test_long_answer_binds_all_actual_chunks_and_excludes_retired_draft": KnownFailure(
        raises=AssertionError,
        match=r"^the turn card is message text",
        cause="the Discord turn card is no longer sent as message text ('Working on it')",
    ),
}


def pytest_collection_modifyitems(session: pytest.Session, items: list[pytest.Item]) -> None:
    mark_known_failing(session, items, Path(__file__).parent, KNOWN_FAILING)
