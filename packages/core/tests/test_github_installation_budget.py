"""The shared installation counter uses real rows and independent sessions."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta

import httpx
from daimon.core._models import GitHubInstallationBudget
from daimon.core.stores.github_installation_budget import admit, next_admission, observe
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 12, 28, 12, tzinfo=UTC)


async def test_two_processes_share_the_minute_limit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    db_session_factory = committing_sessionmaker
    first, second = await asyncio.gather(
        admit(db_session_factory, 4101, 250, background=True, conditional=False, now=NOW),
        admit(db_session_factory, 4101, 250, background=True, conditional=False, now=NOW),
    )
    assert first + second == 300
    assert (
        await admit(db_session_factory, 4101, 400, background=False, conditional=False, now=NOW)
        == 300
    )
    assert (
        await admit(db_session_factory, 4101, 1, background=False, conditional=False, now=NOW) == 0
    )
    assert (
        await admit(
            db_session_factory,
            4101,
            300,
            background=True,
            conditional=False,
            now=NOW + timedelta(seconds=60),
        )
        == 300
    )


async def test_two_in_flight_calls_cannot_clear_or_shorten_a_limit(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    assert await admit(sessions, 4110, background=False, conditional=False, now=NOW) == 1
    assert await admit(sessions, 4110, background=False, conditional=False, now=NOW) == 1
    await observe(
        sessions,
        4110,
        httpx.Response(429, headers={"retry-after": "120"}),
        limited=True,
        now=NOW,
    )
    await observe(sessions, 4110, httpx.Response(200), limited=False, now=NOW)
    await observe(
        sessions,
        4110,
        httpx.Response(429, headers={"retry-after": "15"}),
        limited=True,
        now=NOW,
    )
    async with sessions() as session:
        row = await session.get(GitHubInstallationBudget, 4110)
        assert row is not None
        assert row.blocked_until == NOW + timedelta(seconds=120)
        assert row.refusals == 2
        assert row.minute_sent == 2, "both admitted calls count even when one fails"
    assert (
        await admit(
            sessions, 4110, background=False, conditional=False, now=NOW + timedelta(seconds=119)
        )
        == 0
    )
    assert (
        await admit(
            sessions, 4110, background=False, conditional=False, now=NOW + timedelta(seconds=120)
        )
        == 1
    )
    await observe(
        sessions, 4110, httpx.Response(200), limited=False, now=NOW + timedelta(seconds=120)
    )
    async with sessions() as session:
        row = await session.get(GitHubInstallationBudget, 4110)
        assert row is not None and row.blocked_until is None and row.refusals == 0


async def test_zero_remaining_uses_reset_and_the_twenty_percent_floor_is_strict(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    assert await admit(sessions, 4111, background=False, conditional=False, now=NOW) == 1
    reset = int((NOW + timedelta(minutes=40)).timestamp())
    await observe(
        sessions,
        4111,
        httpx.Response(
            200,
            headers={
                "x-ratelimit-limit": "1000",
                "x-ratelimit-remaining": "200",
                "x-ratelimit-reset": str(reset),
            },
        ),
        limited=False,
        now=NOW,
    )
    assert await admit(sessions, 4111, background=False, conditional=False, now=NOW) == 0
    assert await admit(sessions, 4111, background=True, conditional=True, now=NOW) == 0
    await observe(
        sessions,
        4111,
        httpx.Response(
            429,
            headers={
                "x-ratelimit-remaining": "0",
                "x-ratelimit-reset": str(reset),
            },
        ),
        limited=True,
        now=NOW,
    )
    async with sessions() as session:
        row = await session.get(GitHubInstallationBudget, 4111)
        assert row is not None and row.blocked_until == NOW + timedelta(minutes=40)


async def test_hour_floor_and_out_of_order_observations(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    db_session_factory = committing_sessionmaker
    assert await admit(db_session_factory, 4102, background=False, conditional=False, now=NOW) == 1

    def response(remaining: int, reset: int, status: int = 200) -> httpx.Response:
        return httpx.Response(
            status,
            headers={
                "x-ratelimit-limit": "1000",
                "x-ratelimit-remaining": str(remaining),
                "x-ratelimit-reset": str(reset),
            },
        )

    reset = int((NOW + timedelta(hours=1)).timestamp())
    await observe(db_session_factory, 4102, response(500, reset), limited=False, now=NOW)
    async with db_session_factory() as session:
        row = await session.get(GitHubInstallationBudget, 4102)
        assert row is not None
        assert (row.hour_limit, row.hour_remaining, row.hour_reset_at) == (
            1000,
            500,
            NOW + timedelta(hours=1),
        )
    assert await admit(db_session_factory, 4102, background=True, conditional=False, now=NOW) == 0
    assert await admit(db_session_factory, 4102, background=True, conditional=True, now=NOW) == 1
    await observe(db_session_factory, 4102, response(501, reset, 304), limited=False, now=NOW)
    async with db_session_factory() as session:
        row = await session.get(GitHubInstallationBudget, 4102)
        assert row is not None and row.hour_remaining == 500
    await observe(db_session_factory, 4102, response(900, reset - 3600), limited=False, now=NOW)
    async with db_session_factory() as session:
        row = await session.get(GitHubInstallationBudget, 4102)
        assert row is not None and row.hour_remaining == 500
    await observe(db_session_factory, 4102, response(900, reset + 3600), limited=False, now=NOW)
    assert await admit(db_session_factory, 4102, background=True, conditional=False, now=NOW) == 1
    await observe(db_session_factory, 4102, response(0, reset + 3600), limited=False, now=NOW)
    assert await admit(db_session_factory, 4102, background=False, conditional=False, now=NOW) == 0
    assert (
        await admit(
            db_session_factory,
            4102,
            background=False,
            conditional=False,
            now=NOW + timedelta(hours=2),
        )
        == 1
    )


async def test_rate_limit_blocks_every_process_until_retry_after(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    db_session_factory = committing_sessionmaker
    assert await admit(db_session_factory, 4103, background=False, conditional=False, now=NOW) == 1
    response = httpx.Response(429, headers={"retry-after": "15"})
    await observe(db_session_factory, 4103, response, limited=True, now=NOW)
    assert await admit(db_session_factory, 4103, background=False, conditional=False, now=NOW) == 0
    assert (
        await admit(
            db_session_factory,
            4103,
            background=False,
            conditional=False,
            now=NOW + timedelta(seconds=15),
        )
        == 1
    )


async def test_refusals_without_a_deadline_double_the_wait(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    sessions = committing_sessionmaker
    assert await admit(sessions, 4104, background=False, conditional=False, now=NOW) == 1
    response = httpx.Response(429)
    await observe(sessions, 4104, response, limited=True, now=NOW)
    assert await next_admission(
        sessions, 4104, background=False, conditional=False, now=NOW
    ) == NOW + timedelta(seconds=60)
    later = NOW + timedelta(seconds=60)
    assert await admit(sessions, 4104, background=False, conditional=False, now=later) == 1
    await observe(sessions, 4104, response, limited=True, now=later)
    assert (
        await next_admission(sessions, 4104, background=True, conditional=False, now=later) is None
    ), "a background pass skips a block longer than one minute"
    async with sessions() as session:
        row = await session.get(GitHubInstallationBudget, 4104)
        assert row is not None and row.blocked_until == later + timedelta(seconds=120)
    await observe(sessions, 4104, httpx.Response(200), limited=False, now=later)
    assert await admit(sessions, 4104, background=False, conditional=False, now=later) == 0
    assert (
        await admit(
            sessions,
            4104,
            background=False,
            conditional=False,
            now=later + timedelta(seconds=120),
        )
        == 1
    )
