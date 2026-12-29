from __future__ import annotations

from datetime import UTC, datetime

import pytest
from daimon.core.notice_facts import fact_lines, moment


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
