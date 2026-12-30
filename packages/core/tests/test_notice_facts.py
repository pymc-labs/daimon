from __future__ import annotations

from datetime import UTC, datetime

import pytest
from daimon.core.notice_facts import (
    brief,
    fact_lines,
    moment,
    small_line,
    thing_in,
    with_server,
)


def test_each_known_fact_is_one_line() -> None:
    assert fact_lines(("Server", "Acme"), ("Step", None), ("Cause", "Out of credit.")) == (
        "Server: Acme\nCause: Out of credit."
    )


@pytest.mark.parametrize(
    ("platform", "said"),
    [
        ("discord", "<t:1798556640:f>"),
        ("slack", "<!date^1798556640^{date_short_pretty} at {time}|2026-12-29 15:04 UTC>"),
        ("teams", "2026-12-29 15:04 UTC"),
    ],
)
def test_the_moment_is_exact_in_each_app(platform, said) -> None:
    assert moment(datetime(2026, 12, 29, 15, 4, tzinfo=UTC), platform) == said


def test_a_thing_is_named_with_its_server_or_alone() -> None:
    assert thing_in('Watch "Prices"', "Acme") == 'Watch "Prices" in Acme'
    assert thing_in('Watch "Prices"', None) == 'Watch "Prices"', "an unreadable name is left out"
    assert small_line("Morning report", "Acme") == "-# Morning report in Acme"
    assert small_line("Morning report", None) == "-# Morning report"


def test_a_notice_ends_with_its_server_when_it_is_known() -> None:
    assert with_server("Out of credit.", "Acme") == "Out of credit.\n\nServer: Acme"
    assert with_server("Out of credit.", None) == "Out of credit."


def test_a_brief_keeps_whole_words_and_marks_the_cut() -> None:
    assert brief("  check   the\nprices ") == "check the prices"
    cut = brief("watch the price of every plan on the pricing page for changes today", 30)
    assert cut.endswith("…") and len(cut) <= 30 and " " not in cut[-2:], "cut at a word"
    assert brief("") == ""
