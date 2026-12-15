"""Away status rules: which status applies, what a date word means, what a feed may push.

Pure: no clock, no I/O. `stores.away` keeps the rows; adapters read the words and the
refusals from here.

A person is `away` or has `limited` availability for a period. The period comes from their
own `/away` (source `self`) or from a feed (any other source name). A person who says `/back`
leaves a marker (`back_at`): a feed's period that started at or before it no longer applies,
so a feed that pushes the same entry again does not bring the status back.

Daimon does not know a person's time zone. A date word means the whole of that day,
everywhere: it ends when the day has ended in the last zone (UTC-12) and starts when it has
begun in the first (UTC+14). "Today" is the date it already is in every zone (UTC-12), so a
period that ends today is never already over.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta, timezone
from enum import StrEnum
from typing import Final

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator


class AwayKind(StrEnum):
    AWAY = "away"
    LIMITED = "limited"


SELF_SOURCE: Final = "self"
"""The source of a status a person set with their own `/away`."""

MAX_AHEAD: Final = timedelta(days=365)
"""How far ahead a status may end."""

KEEP_ENDED: Final = timedelta(days=30)
"""How long a status stays stored after it ended, before a write removes it."""

MAX_FEED_ENTRIES: Final = 5000
MAX_SOURCE_LENGTH: Final = 32

_LAST_ZONE: Final = timezone(timedelta(hours=-12))
_FIRST_ZONE: Final = timezone(timedelta(hours=14))


@dataclass(frozen=True)
class AwayWindow:
    """A stored status, as the rules read it."""

    source: str
    kind: AwayKind
    starts_at: datetime
    ends_at: datetime


def applies(window: AwayWindow, *, now: datetime, back_at: datetime | None) -> bool:
    """Whether `window` covers `now` for a person who last said `/back` at `back_at`."""
    if not window.starts_at <= now < window.ends_at:
        return False
    if window.source == SELF_SOURCE or back_at is None:
        return True
    return window.starts_at > back_at


def kind_at(
    windows: Iterable[AwayWindow], *, now: datetime, back_at: datetime | None
) -> AwayKind | None:
    """The kind that holds at `now`: away wins over limited when both cover it."""
    kinds = {w.kind for w in windows if applies(w, now=now, back_at=back_at)}
    if AwayKind.AWAY in kinds:
        return AwayKind.AWAY
    return AwayKind.LIMITED if AwayKind.LIMITED in kinds else None


# ---- date words ----

_WEEKDAYS: Final = (
    "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday",
)  # fmt: skip
_MONTHS: Final = (
    "january", "february", "march", "april", "may", "june",
    "july", "august", "september", "october", "november", "december",
)  # fmt: skip
_ISO: Final = re.compile(r"(\d{4})-(\d{2})-(\d{2})")
_DURATION: Final = re.compile(r"(\d{1,3})\s*([dw])")
_MONTH_DAY: Final = re.compile(r"([a-z]+)\.?\s+(\d{1,2})(?:st|nd|rd|th)?")
_DAY_MONTH: Final = re.compile(r"(\d{1,2})(?:st|nd|rd|th)?\s+([a-z]+)\.?")
_LEAP_SEARCH_YEARS: Final = 8


def calendar_today(now: datetime) -> date:
    """The date it already is everywhere."""
    return now.astimezone(_LAST_ZONE).date()


def day_start(day: date) -> datetime:
    """The moment `day` has begun everywhere, in UTC."""
    return datetime.combine(day, time.min, tzinfo=_FIRST_ZONE).astimezone(UTC)


def day_end(day: date) -> datetime:
    """The last second of `day` in the last zone, in UTC: the day is over everywhere after it."""
    return datetime.combine(day, time(23, 59, 59), tzinfo=_LAST_ZONE).astimezone(UTC)


def _name_index(
    word: str, names: tuple[str, ...], *, extra: Mapping[str, int] | None = None
) -> int | None:
    if extra and word in extra:
        return extra[word]
    for index, name in enumerate(names):
        if word == name or (len(word) >= 3 and name.startswith(word)):
            return index
    return None


def _next_month_day(month: int, day: int, today: date) -> date | None:
    for year in range(today.year, today.year + _LEAP_SEARCH_YEARS):
        try:
            found = date(year, month, day)
        except ValueError:
            continue
        if found >= today:
            return found
    return None


def parse_day(text: str, *, today: date, base: date | None = None) -> date | None:
    """The date a word names, or None when it names none.

    Words: `YYYY-MM-DD`, `Dec 24` or `24 Dec` (the next one, today counting), a weekday
    (the next one, today counting), `today`, `tomorrow`, and `3d` or `2w` counted from `base`
    (default `today`).
    """
    word = " ".join(text.lower().split())
    if word == "today":
        return today
    if word == "tomorrow":
        return today + timedelta(days=1)
    if iso := _ISO.fullmatch(word):
        try:
            return date(int(iso[1]), int(iso[2]), int(iso[3]))
        except ValueError:
            return None
    if duration := _DURATION.fullmatch(word):
        count = int(duration[1]) * (7 if duration[2] == "w" else 1)
        return (base or today) + timedelta(days=count) if count else None
    weekday = _name_index(word, _WEEKDAYS, extra={"tues": 1, "thur": 3, "thurs": 3})
    if weekday is not None:
        return today + timedelta(days=(weekday - today.weekday()) % 7)
    month_word, day_word = None, None
    if match := _MONTH_DAY.fullmatch(word):
        month_word, day_word = match[1], match[2]
    elif match := _DAY_MONTH.fullmatch(word):
        month_word, day_word = match[2], match[1]
    if month_word is None or day_word is None:
        return None
    month = _name_index(month_word, _MONTHS, extra={"sept": 8})
    return None if month is None else _next_month_day(month + 1, int(day_word), today)


class SpanProblem(StrEnum):
    """Why `/away` words do not make a period."""

    UNKNOWN_END = "unknown_end"
    UNKNOWN_START = "unknown_start"
    OVER_ALREADY = "over_already"
    END_BEFORE_START = "end_before_start"
    TOO_FAR = "too_far"


@dataclass(frozen=True)
class AwaySpan:
    starts_at: datetime
    ends_at: datetime


def plan_span(until: str, start: str | None, *, now: datetime) -> AwaySpan | SpanProblem:
    """The period a person's `/away` words ask for.

    No start word starts it now. A start date starts it when that day has begun everywhere,
    and `until` durations count from that day. The end is the end of its day everywhere.
    """
    today = calendar_today(now)
    first_day = None
    starts_at = now.astimezone(UTC)
    if start is not None:
        first_day = parse_day(start, today=today)
        if first_day is None:
            return SpanProblem.UNKNOWN_START
        starts_at = day_start(first_day)
    last_day = parse_day(until, today=today, base=first_day)
    if last_day is None:
        return SpanProblem.UNKNOWN_END
    # Compare the days themselves: a start day begins at UTC+14 and an end day ends at UTC-12,
    # so the day before the start would still end after it starts.
    if first_day is not None and last_day < first_day:
        return SpanProblem.END_BEFORE_START
    ends_at = day_end(last_day)
    if ends_at <= now:
        return SpanProblem.OVER_ALREADY
    if ends_at <= starts_at:
        return SpanProblem.END_BEFORE_START
    if ends_at > now + MAX_AHEAD:
        return SpanProblem.TOO_FAR
    return AwaySpan(starts_at=starts_at, ends_at=ends_at)


# ---- the feed ----


class FeedError(ValueError):
    """A feed push that cannot be taken; the message says what to fix."""


class AwayStatusEntry(BaseModel):
    """One status a feed pushes: a person, their kind, and the period (with a time zone)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    platform_user_id: str = Field(min_length=1, max_length=64)
    kind: AwayKind
    starts_at: AwareDatetime
    ends_at: AwareDatetime

    @field_validator("platform_user_id")
    @classmethod
    def _trimmed(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("platform_user_id is empty")
        return value

    @model_validator(mode="after")
    def _ends_after_it_starts(self) -> AwayStatusEntry:
        if self.ends_at <= self.starts_at:
            raise ValueError(f"the status of {self.platform_user_id} must end after it starts")
        return self


_SOURCE: Final = re.compile(rf"[a-z0-9][a-z0-9._-]{{0,{MAX_SOURCE_LENGTH - 1}}}")


def clean_source(raw: str) -> str:
    """A feed's name: lower case, short, and never `self`, which belongs to people's own `/away`."""
    source = raw.strip().lower()
    if source == SELF_SOURCE:
        raise FeedError("source cannot be 'self': that name is for people's own /away.")
    if not _SOURCE.fullmatch(source):
        raise FeedError(
            f"source must be a short name of up to {MAX_SOURCE_LENGTH} letters, digits, "
            "dots, dashes or underscores, such as 'leave-calendar'."
        )
    return source


def check_feed(
    entries: Iterable[AwayStatusEntry], *, now: datetime
) -> tuple[list[AwayStatusEntry], int]:
    """The entries still worth keeping and how many already ended (dropped)."""
    pushed = list(entries)
    if len(pushed) > MAX_FEED_ENTRIES:
        raise FeedError(f"push at most {MAX_FEED_ENTRIES} statuses at once, got {len(pushed)}.")
    kept = [entry for entry in pushed if entry.ends_at > now]
    return kept, len(pushed) - len(kept)
