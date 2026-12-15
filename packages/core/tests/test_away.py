"""Away status rules: date words, which status applies, and what a feed may push."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest
from daimon.core.away import (
    MAX_FEED_ENTRIES,
    AwayKind,
    AwaySpan,
    AwayStatusEntry,
    AwayWindow,
    FeedError,
    SpanProblem,
    applies,
    check_feed,
    clean_source,
    day_end,
    day_start,
    kind_at,
    parse_day,
    plan_span,
)
from pydantic import ValidationError

NOW = datetime(2026, 11, 30, 3, 0, tzinfo=UTC)
#: A Sunday, the date it already is everywhere at NOW (UTC-12).
TODAY = date(2026, 11, 29)


@pytest.mark.parametrize(
    ("word", "expected"),
    [
        ("2026-12-24", date(2026, 12, 24)),
        ("Dec 24", date(2026, 12, 24)),
        ("24 Dec", date(2026, 12, 24)),
        ("december 24th", date(2026, 12, 24)),
        ("24th dec", date(2026, 12, 24)),
        ("Sept 3", date(2027, 9, 3)),
        ("nov 29", TODAY),
        ("nov 28", date(2027, 11, 28)),
        ("feb 29", date(2028, 2, 29)),
        ("sunday", TODAY),
        ("Friday", date(2026, 12, 4)),
        ("fri", date(2026, 12, 4)),
        ("tues", date(2026, 12, 1)),
        ("today", TODAY),
        ("tomorrow", date(2026, 11, 30)),
        ("3d", date(2026, 12, 2)),
        ("2w", date(2026, 12, 13)),
        ("  2 W ", date(2026, 12, 13)),
        ("2026-02-30", None),
        ("feb 30", None),
        ("0d", None),
        ("soon", None),
        ("", None),
        ("next friday", None),
        ("12", None),
    ],
)
def test_date_words(word: str, expected: date | None) -> None:
    assert parse_day(word, today=TODAY) == expected


def test_a_duration_counts_from_the_given_base() -> None:
    assert parse_day("1w", today=TODAY, base=date(2026, 12, 4)) == date(2026, 12, 11)


def test_a_day_runs_from_the_first_zone_to_the_last() -> None:
    day = date(2026, 12, 24)
    assert day_start(day) == datetime(2026, 12, 23, 10, 0, tzinfo=UTC), "UTC+14 midnight"
    assert day_end(day) == datetime(2026, 12, 25, 11, 59, 59, tzinfo=UTC), "UTC-12, last second"


def test_the_end_of_today_is_always_ahead() -> None:
    for hour in range(24):
        now = datetime(2026, 11, 30, hour, 30, tzinfo=UTC)
        planned = plan_span("today", None, now=now)
        assert isinstance(planned, AwaySpan) and planned.ends_at > now, hour


def test_a_period_without_a_start_begins_now() -> None:
    assert plan_span("Dec 24", None, now=NOW) == AwaySpan(NOW, day_end(date(2026, 12, 24)))


def test_a_start_date_begins_with_the_day_and_durations_count_from_it() -> None:
    planned = plan_span("1w", "friday", now=NOW)
    assert planned == AwaySpan(day_start(date(2026, 12, 4)), day_end(date(2026, 12, 11)))


@pytest.mark.parametrize(
    ("until", "start", "problem"),
    [
        ("soon", None, SpanProblem.UNKNOWN_END),
        ("friday", "someday", SpanProblem.UNKNOWN_START),
        ("2026-11-01", None, SpanProblem.OVER_ALREADY),
        ("2026-12-01", "2026-12-05", SpanProblem.END_BEFORE_START),
        ("2026-12-24", "2026-12-25", SpanProblem.END_BEFORE_START),
        ("2027-12-31", None, SpanProblem.TOO_FAR),
        ("53w", None, SpanProblem.TOO_FAR),
    ],
)
def test_words_that_make_no_period(until: str, start: str | None, problem: SpanProblem) -> None:
    assert plan_span(until, start, now=NOW) is problem


def test_an_end_just_inside_a_year_is_allowed() -> None:
    assert isinstance(plan_span("52w", None, now=NOW), AwaySpan)


def _window(kind: AwayKind, *, source: str = "self", start: int = -1, end: int = 1) -> AwayWindow:
    return AwayWindow(source, kind, NOW + timedelta(days=start), NOW + timedelta(days=end))


def test_a_status_covers_its_start_and_not_its_end() -> None:
    window = _window(AwayKind.AWAY)
    assert applies(window, now=window.starts_at, back_at=None)
    assert not applies(window, now=window.ends_at, back_at=None)
    assert not applies(window, now=window.starts_at - timedelta(seconds=1), back_at=None)


def test_away_wins_over_limited_and_limited_over_nothing() -> None:
    away, limited = _window(AwayKind.AWAY, source="cal"), _window(AwayKind.LIMITED)
    assert kind_at([limited, away], now=NOW, back_at=None) is AwayKind.AWAY
    assert kind_at([limited], now=NOW, back_at=None) is AwayKind.LIMITED
    assert kind_at([_window(AwayKind.AWAY, start=1, end=2)], now=NOW, back_at=None) is None
    assert kind_at([], now=NOW, back_at=None) is None


def test_a_feed_status_that_started_by_back_at_is_ignored_and_a_later_one_applies() -> None:
    back_at = NOW - timedelta(hours=1)
    before = _window(AwayKind.AWAY, source="cal", start=-2)
    at = AwayWindow("cal", AwayKind.AWAY, back_at, NOW + timedelta(days=1))
    after = AwayWindow("cal", AwayKind.LIMITED, back_at + timedelta(seconds=1), NOW + timedelta(1))
    assert kind_at([before], now=NOW, back_at=back_at) is None
    assert kind_at([at], now=NOW, back_at=back_at) is None, "starting at back_at is ignored"
    assert kind_at([after], now=NOW, back_at=back_at) is AwayKind.LIMITED
    assert kind_at([before, after], now=NOW, back_at=back_at) is AwayKind.LIMITED


def test_back_at_never_hides_the_persons_own_status() -> None:
    own = _window(AwayKind.AWAY, source="self", start=-2)
    assert kind_at([own], now=NOW, back_at=NOW) is AwayKind.AWAY


@pytest.mark.parametrize("raw", ["Leave-Calendar", " hr.sync ", "a", "x" * 32])
def test_a_feed_name_is_cleaned(raw: str) -> None:
    assert clean_source(raw) == raw.strip().lower()


@pytest.mark.parametrize("raw", ["self", " SELF ", "", "has space", "x" * 33, "-lead", "é"])
def test_a_feed_name_is_refused(raw: str) -> None:
    with pytest.raises(FeedError):
        clean_source(raw)


def _entry(**changes: object) -> AwayStatusEntry:
    fields: dict[str, object] = {
        "platform_user_id": "42",
        "kind": "away",
        "starts_at": NOW - timedelta(days=1),
        "ends_at": NOW + timedelta(days=1),
    }
    return AwayStatusEntry.model_validate(fields | changes)


def test_an_entry_needs_zones_and_an_end_after_its_start() -> None:
    with pytest.raises(ValidationError, match="timezone"):
        _entry(starts_at=datetime(2026, 12, 1))
    with pytest.raises(ValidationError, match="must end after it starts"):
        _entry(ends_at=NOW - timedelta(days=1))
    with pytest.raises(ValidationError):
        _entry(kind="busy")
    with pytest.raises(ValidationError):
        _entry(platform_user_id="   ")
    with pytest.raises(ValidationError):
        _entry(extra="field")


def test_a_feed_drops_what_already_ended_and_counts_it() -> None:
    gone = _entry(starts_at=NOW - timedelta(days=3), ends_at=NOW - timedelta(days=2))
    over_now = _entry(starts_at=NOW - timedelta(days=3), ends_at=NOW)
    kept, dropped = check_feed([gone, _entry(), over_now], now=NOW)
    assert kept == [_entry()] and dropped == 2


def test_a_feed_has_a_size_limit() -> None:
    check_feed([_entry()] * MAX_FEED_ENTRIES, now=NOW)
    with pytest.raises(FeedError, match="at most 5000"):
        check_feed([_entry()] * (MAX_FEED_ENTRIES + 1), now=NOW)
