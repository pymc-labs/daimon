"""One shared counter for calls made as a GitHub App installation."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

import httpx
from daimon.core._models import GitHubInstallationBudget
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


async def admit(
    sessions: async_sessionmaker[AsyncSession],
    installation_id: int,
    want: int = 1,
    *,
    background: bool,
    conditional: bool,
    now: datetime | None = None,
) -> int:
    """Reserve at most `want` minute slots atomically, counting failed calls too."""
    if want < 0:
        raise ValueError("want must be nonnegative")
    instant = now or datetime.now(UTC)
    async with sessions.begin() as session:
        await session.execute(
            insert(GitHubInstallationBudget)
            .values(
                installation_id=installation_id,
                minute_start=instant,
                minute_sent=0,
                refusals=0,
            )
            .on_conflict_do_nothing(index_elements=[GitHubInstallationBudget.installation_id])
        )
        result = await session.execute(
            text("""
                WITH decision AS (
                    SELECT installation_id,
                           CASE WHEN minute_start <=
                                     CAST(:now AS timestamptz) - interval '60 seconds'
                                THEN 0 ELSE minute_sent END AS sent,
                           CASE WHEN blocked_until > :now THEN 0
                                WHEN hour_reset_at > :now AND hour_limit IS NOT NULL
                                     AND hour_remaining IS NOT NULL
                                     AND hour_remaining * 10 <= hour_limit * :floor_tenths THEN 0
                                ELSE LEAST(:want, GREATEST(0, :cap -
                                     CASE WHEN minute_start <=
                                               CAST(:now AS timestamptz) - interval '60 seconds'
                                          THEN 0 ELSE minute_sent END)) END AS granted
                    FROM github_installation_budget
                    WHERE installation_id = :installation_id
                    FOR UPDATE
                )
                UPDATE github_installation_budget AS budget
                SET minute_start = CASE WHEN budget.minute_start <=
                                            CAST(:now AS timestamptz) - interval '60 seconds'
                                        THEN :now ELSE budget.minute_start END,
                    minute_sent = decision.sent + decision.granted
                FROM decision
                WHERE budget.installation_id = decision.installation_id
                RETURNING decision.granted
            """),
            {
                "installation_id": installation_id,
                "now": instant,
                "want": want,
                "cap": 300 if background else 600,
                "floor_tenths": 2 if conditional or not background else 5,
            },
        )
        return int(result.scalar_one())


async def next_admission(
    sessions: async_sessionmaker[AsyncSession],
    installation_id: int,
    *,
    background: bool,
    conditional: bool,
    now: datetime | None = None,
) -> datetime:
    """The latest deadline currently keeping one more call out."""
    instant = now or datetime.now(UTC)
    async with sessions() as session:
        row = await session.get(GitHubInstallationBudget, installation_id)
    if row is None:
        return instant
    deadlines = [instant]
    if row.blocked_until is not None and row.blocked_until > instant:
        deadlines.append(row.blocked_until)
    if (
        row.minute_start + timedelta(seconds=60) > instant
        and row.minute_sent >= (300 if background else 600)
    ):
        deadlines.append(row.minute_start + timedelta(seconds=60))
    floor = 0.2 if conditional or not background else 0.5
    if (
        row.hour_reset_at is not None
        and row.hour_reset_at > instant
        and row.hour_limit is not None
        and row.hour_remaining is not None
        and row.hour_remaining <= row.hour_limit * floor
    ):
        deadlines.append(row.hour_reset_at)
    return max(deadlines)


def _header_int(response: httpx.Response, name: str) -> int | None:
    value = response.headers.get(name)
    try:
        return int(value) if value is not None else None
    except ValueError:
        return None


def _retry_deadline(response: httpx.Response, now: datetime, refusals: int) -> datetime:
    retry = response.headers.get("retry-after")
    if retry is not None:
        try:
            seconds = float(retry)
            if math.isfinite(seconds):
                return now + timedelta(seconds=max(0.0, seconds))
        except ValueError:
            pass
    if response.headers.get("x-ratelimit-remaining") == "0":
        reset = _header_int(response, "x-ratelimit-reset")
        if reset is not None:
            return datetime.fromtimestamp(reset, UTC)
    return now + timedelta(seconds=min(900, 60 * (2 ** min(refusals, 4))))


async def observe(
    sessions: async_sessionmaker[AsyncSession],
    installation_id: int,
    response: httpx.Response,
    *,
    limited: bool,
    now: datetime | None = None,
) -> None:
    """Keep the newest hour period, its lowest remaining count and refusal deadline."""
    instant = now or datetime.now(UTC)
    limit = _header_int(response, "x-ratelimit-limit")
    remaining = _header_int(response, "x-ratelimit-remaining")
    reset = _header_int(response, "x-ratelimit-reset")
    async with sessions.begin() as session:
        row = await session.scalar(
            select(GitHubInstallationBudget)
            .where(GitHubInstallationBudget.installation_id == installation_id)
            .with_for_update()
        )
        if row is None:
            raise LookupError("GitHub call was not admitted")
        if limit is not None and remaining is not None and reset is not None:
            reset_at = datetime.fromtimestamp(reset, UTC)
            if row.hour_reset_at is None or reset_at > row.hour_reset_at:
                row.hour_limit = limit
                row.hour_remaining = remaining
                row.hour_reset_at = reset_at
            elif reset_at == row.hour_reset_at:
                row.hour_remaining = min(
                    row.hour_remaining if row.hour_remaining is not None else remaining,
                    remaining,
                )
        if limited:
            row.refusals += 1
            row.blocked_until = _retry_deadline(response, instant, row.refusals - 1)
        else:
            row.refusals = 0
            row.blocked_until = None
