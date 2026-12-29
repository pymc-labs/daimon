"""When a private chat says again who is answering it."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.dm_reminder import reminder_due

NOW = datetime(2026, 3, 1, 12, tzinfo=UTC)
SECOND = timedelta(seconds=1)


def ago(**kwargs: float) -> datetime:
    return NOW - timedelta(**kwargs)


def burst(count: int) -> list[datetime]:
    """`count` messages, a second apart, the last one five hours ago."""
    return [ago(hours=5, seconds=back) for back in range(count)]


@pytest.mark.parametrize(
    ("previous", "shown_at", "due"),
    [
        pytest.param([ago(hours=4)], ago(hours=24), True, id="both waits exactly met"),
        pytest.param([ago(hours=4) + SECOND], ago(days=9), False, id="wrote a moment too recently"),
        pytest.param(
            [ago(hours=5)], ago(hours=24) + SECOND, False, id="shown a moment too recently"
        ),
        pytest.param(burst(20), ago(hours=6), True, id="twenty messages since the showing"),
        pytest.param(burst(19), ago(hours=6), False, id="nineteen messages since the showing"),
        pytest.param(
            [*burst(19), ago(hours=7)], ago(hours=6), False, id="one of twenty came before it"
        ),
        pytest.param([ago(hours=5)], None, True, id="never shown"),
        pytest.param([ago(hours=3)], None, False, id="never shown and still talking"),
        pytest.param([], None, False, id="nothing known"),
        pytest.param([], ago(hours=25), True, id="a day after a chat nobody wrote in"),
        pytest.param([], ago(hours=5), False, id="a first message in a chat started today"),
        pytest.param([ago(days=2), ago(hours=1)], None, False, id="the newest message counts"),
    ],
)
def test_a_reminder_needs_a_quiet_spell_and_an_old_showing(
    previous: list[datetime], shown_at: datetime | None, due: bool
) -> None:
    assert reminder_due(previous, shown_at=shown_at, now=NOW) is due
