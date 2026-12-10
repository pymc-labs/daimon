"""One rate budget per Discord bot, in Postgres, for the clients that copy a server.

The clients that copy a Discord server (the copy worker and `daimon sources start`) take
from it before every request, so together they use a small, fixed share of the bot's limit
and stop by themselves long before Discord refuses the address. The one request outside it
asks `/users/@me`, once, for the bot's own id, which keys the budget. They alone write to it: the
cooldowns their own 429 answers set (`cool`) and the refused answers they meet (`refused`).
Chat neither draws on it nor writes to it; main's REST reader and the MCP read tools keep their
own limits.

A budget is keyed by the bot's Discord user id (`BotId`), never by its token; the database
refuses any other key. Each draw class has its own bucket (`SHARES`): `backfill` for first-copy
days older than the rewalk window, `sync` for everything else, so a first copy never starves
new messages. A 429 writes a cooldown every taker honours, on the whole bot or on one route
(`route_key`). While the refused answers in `REFUSAL_WINDOW` stay at `REFUSAL_LIMIT` or more,
every take answers a wait of `REFUSAL_WAIT` (60 seconds).

The work is done by three functions in the database (`discord_budget_take`,
`discord_budget_cool`, `discord_budget_refused`; migration `discord_rate_budget`), on the
database's clock unless a test passes `now`. `take_model` is the bucket's arithmetic in
Python, the tests' oracle for the take.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Final, Literal

from daimon.core.errors import DaimonError
from daimon.core.ids import BotId
from sqlalchemy import Float, Text, literal_column, select, text
from sqlalchemy.ext.asyncio import AsyncConnection

type DrawClass = Literal["sync", "backfill"]
"""Which bucket a request takes from: `backfill` for first-copy days older than the rewalk
window, `sync` for everything else (inventory, marks, new messages, the rewalk, listings,
`daimon sources start`)."""
type WaitWhy = Literal["bucket", "global", "route", "refusals"]
"""Why a take must wait: its bucket is empty, a cooldown on the whole bot or on the request's
route, or too many refused answers lately."""


@dataclass(frozen=True, slots=True)
class Share:
    """A draw class's part of the bot's limit."""

    rate: float
    """Requests a second."""
    burst: float
    """The bucket's size."""


#: Discord allows a bot 50 requests a second; background work takes a tenth of it.
SHARES: Final[Mapping[DrawClass, Share]] = MappingProxyType(
    {"sync": Share(3.0, 6.0), "backfill": Share(2.0, 2.0)}
)
#: Discord refuses an address after 10,000 refused answers (401, 403, 429) in ten minutes;
#: background work stops at this many in `REFUSAL_WINDOW`.
REFUSAL_LIMIT: Final = 100
REFUSAL_WINDOW: Final = timedelta(minutes=10)
#: How long a take waits when the refusals reach their limit.
REFUSAL_WAIT: Final = 60.0
#: A bot's Discord user id; the migration's CHECK holds the same pattern.
BOT_ID: Final = re.compile(r"[0-9]{15,21}")
#: The parts of a path whose id is the route's own: Discord keeps a limit per channel, server
#: and webhook.
_MAJOR: Final = frozenset({"channels", "guilds", "webhooks"})
_DIGITS: Final = re.compile(r"[0-9]+")


class BudgetKeyRefused(DaimonError, ValueError):
    """A key that is not a bot's user id; the message never repeats it, since it may be a
    token."""

    code: Literal["not_a_bot_id"] = "not_a_bot_id"

    def __init__(self) -> None:
        super().__init__(
            "A Discord rate budget is keyed by the bot's user id, and this is not one."
        )


class UnknownDrawAnswer(DaimonError, ValueError):
    """The take answered a reason this code does not know: the database's function and this
    module disagree."""

    code: Literal["unknown_draw_answer"] = "unknown_draw_answer"


@dataclass(frozen=True, slots=True)
class Granted:
    """The request may go now; a token was taken."""


@dataclass(frozen=True, slots=True)
class Wait:
    """The request must not go for `seconds`; nothing was taken."""

    seconds: float
    why: WaitWhy


type Draw = Granted | Wait

GRANTED: Final = Granted()

_TAKE_CALL = (
    "public.discord_budget_take(:bot, :draw, :route, :rate, :burst, :limit, "
    "CAST(:now AS timestamptz))"
)
TAKE_SQL: Final = f"SELECT wait, why FROM {_TAKE_CALL}"
"""One take, as SQL that a caller may join with more (the copy worker reads Server history in the
same statement). Bind it with `take_params`; its row becomes a `Draw` by `parse_draw`."""
_TAKE = select(
    literal_column("wait", Float(asdecimal=False)), literal_column("why", Text)
).select_from(text(_TAKE_CALL))
_COOL = text("SELECT public.discord_budget_cool(:bot, :scope, :seconds, CAST(:now AS timestamptz))")
_REFUSED = text("SELECT public.discord_budget_refused(:bot, :status, CAST(:now AS timestamptz))")

type TakeParams = dict[str, str | float | int | datetime | None]


def bot_id(raw: str) -> BotId:
    """A bot's user id, read from Discord's answer; anything else is refused unrepeated."""
    if not BOT_ID.fullmatch(raw):
        raise BudgetKeyRefused
    return BotId(raw)


def take_params(
    bot: BotId, draw: DrawClass, *, route: str | None = None, now: datetime | None = None
) -> TakeParams:
    """The values `TAKE_SQL` binds: the bot, its class's share and the refusal limit."""
    share = SHARES[draw]
    return {
        "bot": bot_id(bot),
        "draw": draw,
        "route": route,
        "rate": share.rate,
        "burst": share.burst,
        "limit": REFUSAL_LIMIT,
        "now": now,
    }


def parse_draw(wait: float, why: str) -> Draw:
    """A take's row as a `Draw`."""
    match why:
        case "granted":
            return GRANTED
        case "bucket" | "global" | "route" | "refusals":
            return Wait(wait, why)
        case _:
            raise UnknownDrawAnswer(f"the take answered {why!r}")


async def take(
    conn: AsyncConnection,
    bot: BotId,
    draw: DrawClass,
    *,
    route: str | None = None,
    now: datetime | None = None,
) -> Draw:
    """Take one request's token for `draw`, or learn how long to wait. A take that waits
    takes nothing; in the caller's transaction, so a rollback spends nothing either."""
    params = take_params(bot, draw, route=route, now=now)
    wait, why = (await conn.execute(_TAKE, params)).tuples().one()
    return parse_draw(wait, why)


async def cool(
    conn: AsyncConnection,
    bot: BotId,
    *,
    scope: str,
    seconds: float,
    now: datetime | None = None,
) -> None:
    """A 429's cooldown: `scope` is ``"global"`` or a `route_key`. It only ever extends: a
    shorter one written after a longer one leaves the longer."""
    params = {"bot": bot_id(bot), "scope": scope, "seconds": seconds, "now": now}
    _ = await conn.execute(_COOL, params)


async def refused(
    conn: AsyncConnection,
    bot: BotId,
    *,
    status: int,
    now: datetime | None = None,
) -> None:
    """Count one answer toward `REFUSAL_LIMIT` if Discord refused it (401, 403 or 429); any
    other status counts nothing."""
    params = {"bot": bot_id(bot), "status": status, "now": now}
    _ = await conn.execute(_REFUSED, params)


def route_key(path: str) -> str:
    """The route a request's cooldown is kept on: ``GET /channels/<id>/messages`` for
    ``/channels/<id>/messages?before=1``. The first channel, server or webhook id stays, every
    other id becomes ``:id`` and the query goes. The background clients only read, so the
    method is always GET."""
    parts = path.split("?", 1)[0].strip("/").split("/")
    kept: list[str] = []
    major = False
    for i, part in enumerate(parts):
        if not _DIGITS.fullmatch(part):
            kept.append(part)
        elif not major and i > 0 and parts[i - 1] in _MAJOR:
            major = True
            kept.append(part)
        else:
            kept.append(":id")
    return "GET /" + "/".join(kept)


@dataclass(frozen=True, slots=True)
class Bucket:
    """A draw class's bucket, as the database keeps it."""

    tokens: float
    refilled_at: datetime


def take_model(bucket: Bucket | None, share: Share, now: datetime) -> tuple[Bucket, float]:
    """The bucket's arithmetic, step for step as `discord_budget_take` does it: the bucket
    after one take at `now` and the seconds to wait (0: a token was taken). A missing bucket
    starts full; a clock that goes back refills nothing until it reaches `refilled_at` again,
    so the wait counts the time until then too."""
    if bucket is None:
        bucket = Bucket(share.burst, now)
    elapsed = max(0.0, (now - bucket.refilled_at).total_seconds())
    tokens = min(share.burst, bucket.tokens + share.rate * elapsed)
    refilled_at = max(bucket.refilled_at, now)
    if tokens >= 1:
        return Bucket(tokens - 1, refilled_at), 0.0
    ahead = max(0.0, (bucket.refilled_at - now).total_seconds())
    return Bucket(tokens, refilled_at), (1 - tokens) / share.rate + ahead
