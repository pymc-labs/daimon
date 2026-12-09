"""The Discord bot's rate budget in the database, taken as the store's login.

Every call passes `now`, so no test waits out a bucket, a cooldown or the refusal window; the
take answers on that clock exactly what its Python model (`take_model`) answers.
"""

from __future__ import annotations

import asyncio
import heapq
import math
import random
import secrets
from collections import Counter
from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.ids import BotId
from daimon.core.limits.discord_budget import (
    GRANTED,
    REFUSAL_LIMIT,
    REFUSAL_WAIT,
    REFUSAL_WINDOW,
    SHARES,
    Bucket,
    BudgetKeyRefused,
    DrawClass,
    Wait,
    bot_id,
    cool,
    refused,
    route_key,
    take,
    take_model,
)
from daimon.testing.data_template import superuser
from daimon.testing.data_world import DataDb
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine

T0 = datetime(2026, 1, 5, 12, 0, tzinfo=UTC)
#: Shaped like a bot token, made up: never a key.
TOKEN = "MTIzNDU2Nzg5MDEyMzQ1Njc4.GmAdEu.made-up-not-a-real-token-abcdefghijklm"


def _bot() -> BotId:
    return bot_id(str(10**17 + secrets.randbelow(9 * 10**17)))


_MANY = (
    "SELECT x.i, t.wait, t.why FROM unnest(CAST(:bots AS text[]), CAST(:draws AS text[]), "
    "CAST(:rates AS float8[]), CAST(:bursts AS float8[]), CAST(:nows AS timestamptz[])) "
    "WITH ORDINALITY AS x(b, d, r, u, n, i), "
    "LATERAL public.discord_budget_take(x.b, x.d, NULL, x.r, x.u, :limit, x.n) AS t ORDER BY x.i"
)


async def test_the_take_answers_exactly_what_its_model_answers(app: AsyncEngine) -> None:
    """1,000 sequences of takes by both classes, each on its own bot and clock, with steps
    forward of up to ten seconds and a few back: wait for wait, as `take_model` says."""
    rng = random.Random(20261209)
    bots = [_bot() for _ in range(1000)]
    clocks = dict.fromkeys(bots, T0)
    buckets: dict[tuple[BotId, DrawClass], Bucket | None] = {}
    answers: Counter[str] = Counter()
    for _ in range(12):
        draws: list[DrawClass] = []
        expected: list[tuple[float, str]] = []
        for bot in bots:
            draw: DrawClass = rng.choice(("sync", "backfill"))
            step = rng.choice((0, rng.randrange(1, 900_000), rng.randrange(1, 10_000_000)))
            clocks[bot] += timedelta(microseconds=-step if rng.random() < 0.05 else step)
            bucket, wait = take_model(buckets.get((bot, draw)), SHARES[draw], clocks[bot])
            buckets[(bot, draw)] = bucket
            draws.append(draw)
            expected.append((wait, "granted" if wait == 0 else "bucket"))
        async with app.begin() as conn:
            rows = await conn.execute(
                text(_MANY),
                {
                    "bots": bots,
                    "draws": draws,
                    "rates": [SHARES[d].rate for d in draws],
                    "bursts": [SHARES[d].burst for d in draws],
                    "nows": [clocks[b] for b in bots],
                    "limit": REFUSAL_LIMIT,
                },
            )
            got = [(float(r[1]), str(r[2])) for r in rows.tuples().all()]
        assert got == expected
        answers.update(why for _, why in got)
    assert answers.total() == 12_000 and answers.keys() == {"granted", "bucket"}


async def test_a_bucket_refilled_ahead_of_the_clock_waits_until_then(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """The clock went back: an empty backfill bucket refilled at T + 10 s, asked at T, waits
    the 10 s until then and the half second its token takes, in the database and in the
    model alike."""
    bot, ahead = _bot(), T0 + timedelta(seconds=10)
    assert take_model(Bucket(0.0, ahead), SHARES["backfill"], T0) == (Bucket(0.0, ahead), 10.5)
    async with owner.begin() as conn:
        _ = await conn.execute(
            text("INSERT INTO public.discord_rate_buckets VALUES (:b, 'backfill', 0, :at)"),
            {"b": bot, "at": ahead},
        )
    async with app.begin() as conn:
        assert await take(conn, bot, "backfill", now=T0) == Wait(10.5, "bucket")


async def test_a_take_rolled_back_spends_no_token(app: AsyncEngine) -> None:
    bot = _bot()
    burst = int(SHARES["sync"].burst)
    async with app.connect() as conn:
        async with conn.begin() as tx:
            for _ in range(burst):
                assert await take(conn, bot, "sync", now=T0) == GRANTED
            await tx.rollback()
        async with conn.begin():
            for _ in range(burst):
                assert await take(conn, bot, "sync", now=T0) == GRANTED
            assert await take(conn, bot, "sync", now=T0) == Wait(1 / SHARES["sync"].rate, "bucket")


async def test_takes_in_parallel_on_one_bot_never_grant_more_than_the_bucket_holds(
    app: AsyncEngine,
) -> None:
    """Ten takers on their own connections at once, each holding its transaction open a moment
    after its take: the bucket's row lock lets exactly its burst through."""
    bot, burst = _bot(), int(SHARES["sync"].burst)

    async def taker() -> object:
        async with app.begin() as conn:
            answer = await take(conn, bot, "sync", now=T0)
            await asyncio.sleep(0.01)
            return answer

    answers = await asyncio.gather(*(taker() for _ in range(10)))
    assert answers.count(GRANTED) == burst
    assert all(isinstance(a, Wait) and a.why == "bucket" for a in answers if a != GRANTED)


async def test_a_global_cooldown_stops_both_classes_and_a_route_cooldown_only_its_route(
    app: AsyncEngine,
) -> None:
    bot, other = _bot(), _bot()
    at = T0 + timedelta(seconds=10)
    room = route_key("/channels/111111111111111111/messages?limit=100")
    async with app.begin() as conn:
        await cool(conn, bot, scope="global", seconds=30, now=T0)
        await cool(conn, bot, scope="global", seconds=5, now=T0 + timedelta(seconds=1))
        for draw in ("sync", "backfill"):
            assert await take(conn, bot, draw, now=at) == Wait(20.0, "global")
        assert await take(conn, other, "sync", now=at) == GRANTED
        ends = T0 + timedelta(seconds=30)
        assert await take(conn, bot, "backfill", now=ends) == GRANTED
        await cool(conn, bot, scope=room, seconds=10, now=ends)
        later = ends + timedelta(seconds=1)
        assert await take(conn, bot, "sync", route=room, now=later) == Wait(9.0, "route")
        elsewhere = route_key("/channels/222222222222222222/messages")
        assert await take(conn, bot, "sync", route=elsewhere, now=later) == GRANTED
        assert await take(conn, bot, "sync", now=later) == GRANTED
        assert await take(conn, other, "sync", route=room, now=later) == GRANTED


def test_a_route_is_the_path_with_its_channel_and_no_other_id() -> None:
    assert route_key("/channels/123456789012345678/messages?before=9") == (
        "GET /channels/123456789012345678/messages"
    )
    assert route_key("channels/123456789012345678/messages/987654321098765432") == (
        "GET /channels/123456789012345678/messages/:id"
    )
    assert route_key("/guilds/123456789012345678/members/987654321098765432") == (
        "GET /guilds/123456789012345678/members/:id"
    )
    assert route_key("/users/@me") == "GET /users/@me"


async def test_backfill_never_draws_more_than_its_share(app: AsyncEngine) -> None:
    """Four callers that want backfill all the time, over 60 seconds of a fake clock: no
    one-second window grants more than the share's rate plus its burst."""
    bot, share, end = _bot(), SHARES["backfill"], T0 + timedelta(seconds=60)
    due = [(T0, caller) for caller in range(4)]
    granted: list[datetime] = []
    async with app.begin() as conn:
        while due:
            now, caller = heapq.heappop(due)
            answer = await take(conn, bot, "backfill", now=now)
            match answer:
                case Wait(seconds=seconds):
                    then = now + timedelta(seconds=seconds)
                case _:
                    granted.append(now)
                    then = now
            if then < end:
                heapq.heappush(due, (then, caller))
    busiest = max(
        sum(1 for g in granted if start <= g < start + timedelta(seconds=1)) for start in granted
    )
    assert busiest <= share.rate + share.burst
    assert len(granted) >= share.rate * 59, "the callers kept the bucket busy"


async def test_a_hundred_refusals_in_the_window_stop_every_take_until_they_age_out(
    app: AsyncEngine,
) -> None:
    bot, edge = _bot(), _bot()
    async with app.begin() as conn:
        for i in range(REFUSAL_LIMIT - 1):
            at = T0 + timedelta(seconds=5 * i)
            await refused(conn, bot, status=(401, 403, 429)[i % 3], now=at)
        last = T0 + timedelta(seconds=5 * (REFUSAL_LIMIT - 1))
        for status in (200, 404, 500):  # not a refusal
            await refused(conn, bot, status=status, now=last)
        assert await take(conn, bot, "sync", now=last) == GRANTED
        await refused(conn, bot, status=429, now=last)
        for draw in ("sync", "backfill"):
            assert await take(conn, bot, draw, now=last) == Wait(REFUSAL_WAIT, "refusals")
        later = last + timedelta(minutes=11)
        for draw in ("sync", "backfill"):
            assert await take(conn, bot, draw, now=later) == GRANTED
        # A minute counts while any part of it is in the window, the one Python names.
        minute = T0 + timedelta(minutes=30)
        await refused(conn, edge, status=403, now=minute + timedelta(seconds=59), count=100)
        gone = minute + timedelta(minutes=1) + REFUSAL_WINDOW
        just_in = gone - timedelta(microseconds=1)
        assert await take(conn, edge, "sync", now=just_in) == Wait(REFUSAL_WAIT, "refusals")
        assert await take(conn, edge, "sync", now=gone) == GRANTED


async def test_a_count_of_refusals_is_one_call_however_large(data_db: DataDb) -> None:
    """5,000 refused answers of one minute and status are one call of the function, one
    upsert, so a large batch costs a write the same each time it is tried."""
    bot = _bot()
    async with superuser(data_db.template.server, data_db.name) as su:
        _ = await su.execute(text("SET track_functions = 'pl'"))
        _ = await su.execute(text("BEGIN"))
        await refused(su, bot, status=403, now=T0, count=5000)
        calls = await su.scalar(
            text(
                "SELECT calls FROM pg_stat_xact_user_functions "
                "WHERE funcname = 'discord_budget_refused'"
            )
        )
        counted = await su.scalar(
            text("SELECT count FROM public.discord_rate_refusals WHERE bot_id = :b"), {"b": bot}
        )
        _ = await su.execute(text("COMMIT"))
    assert calls == 1 and counted == 5000


async def test_an_age_below_zero_or_not_finite_dates_a_count_at_now(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """A count `ago` seconds before `now` falls in that earlier minute; an age below zero,
    endless or not a number is zero, so a count is never dated after `now`."""
    at = T0 + timedelta(seconds=58)
    cases = {60.0: T0 - timedelta(minutes=1), -5.0: T0, math.nan: T0, math.inf: T0, -math.inf: T0}
    bots = {ago: _bot() for ago in cases}
    async with app.begin() as conn:
        for ago, bot in bots.items():
            await refused(conn, bot, status=403, now=at, ago=ago)
    async with owner.begin() as conn:
        rows = await conn.execute(
            text("SELECT bot_id, minute FROM public.discord_rate_refusals WHERE bot_id = ANY(:b)"),
            {"b": list(bots.values())},
        )
        minutes = dict(rows.tuples().all())
    assert {ago: minutes[bot] for ago, bot in bots.items()} == cases


async def test_a_budget_is_keyed_by_a_bot_id_never_by_a_token(
    app: AsyncEngine, owner: AsyncEngine
) -> None:
    """A token-shaped key is refused by the code and by each function, and none repeats it; a
    table refuses it too, written by main's own login."""
    for raw in (TOKEN, "1" * 14, "1" * 22, "12345678901234567a"):
        with pytest.raises(BudgetKeyRefused) as no:
            bot_id(raw)
        assert raw not in str(no.value)
    assert bot_id("1" * 15) == "1" * 15 and bot_id("1" * 21) == "1" * 21
    token = BotId(TOKEN)
    async with app.begin() as conn:
        for call in (
            take(conn, token, "sync", now=T0),
            cool(conn, token, scope="global", seconds=1, now=T0),
            refused(conn, token, status=429, now=T0),
        ):
            with pytest.raises(BudgetKeyRefused):
                await call
    for sql in (
        "SELECT * FROM public.discord_budget_take(:b, 'sync', NULL, 3, 6, 100)",
        "SELECT public.discord_budget_cool(:b, 'global', 1)",
        "SELECT public.discord_budget_refused(:b, 429)",
    ):
        for key in (TOKEN, "1" * 14):
            with pytest.raises(DBAPIError, match="keyed by the bot's user id") as refused_sql:
                async with app.begin() as conn:
                    await conn.execute(text(sql), {"b": key})
            assert TOKEN not in str(refused_sql.value.orig)
    for sql in (
        "INSERT INTO public.discord_rate_buckets VALUES (:b, 'sync', 1, now())",
        "INSERT INTO public.discord_rate_cooldowns VALUES (:b, 'global', now())",
        "INSERT INTO public.discord_rate_refusals VALUES (:b, now(), 1)",
    ):
        with pytest.raises(DBAPIError, match="check constraint"):
            async with owner.begin() as conn:
                await conn.execute(text(sql), {"b": TOKEN})
