"""A made-up Discord server, served over HTTP as Discord's REST API answers: the oracle of
what Discord answers, and nothing more.

`WorldServer` is the test world's server (`daimon.testing.world.WORLD`): its roles, its rooms
with Discord's own overwrites (so Discord's rule gives the world's readers), an archived
public thread in #general, a private thread in #team, and made-up messages, one of them in
#finance with `FORBIDDEN_WORD`. The Daimon bot (`BOT`) reads every room but #staffonly; a
second bot owns the server, so no person reads everything. Its server id is the world's
unless `guild` names another; a route for any other server answers Unknown Guild, and every
server id asked is kept (`servers`). `make_app` serves it as an ASGI app at Discord's paths;
tests reach it through `httpx.ASGITransport` behind Discord's fixed address, and the booted
demo through `python -m daimon.testing.discord_standin` and the launcher (`launcher.py`).

Controls change what it answers: `answers` (a named answer in place of a route's or a
channel's: each refusal by Discord's own words, `GENERIC_403` to `UNKNOWN_CHANNEL`, and
`MALFORMED`; no refusal is a default), `global_429_until`, `global_429_next` and `route_429`
(Discord's rate limits, with `X-RateLimit-Scope`), `hide_from_bot` and `show_to_bot` (a
hidden channel, and what it answers by id; as Discord does, the server's channel list holds
only the channels the bot may view), `repeat_page` (a message page that never
advances), `unlisted` (a thread a listing leaves out), `archive_behind` (Discord's archive
clock behind the real one), `remove_role`, and the changes the copy follows (`add_message`,
`edit`, `delete_message`, `delete_channel`). `/control` exposes the ones a booted demo needs
(`app.Control`), with a hold on a channel's message requests that it can see arrive and
release. `rooms` keeps only some channels, for a narrow world.
Every request is logged with its route and status (`log`). Message ids are snowflakes of
their time; any number of archived threads may share one archive instant, as Discord pages
that listing by time.
"""

from daimon.testing.discord_standin.app import make_app
from daimon.testing.discord_standin.server import (
    BOT,
    CDN,
    FINANCE,
    FINANCE_ROLE,
    FORBIDDEN_WORD,
    GENERIC_403,
    GUILD,
    HTML_403,
    MALFORMED,
    MISSING_ACCESS,
    MISSING_PERMISSIONS,
    NO_CODE_403,
    NOT_FOUND,
    OLD_THREAD,
    OWNER_BOT,
    PRIVATE_THREAD,
    READ,
    UNKNOWN_CHANNEL,
    VIEW,
    Answer,
    Author,
    ChannelRow,
    Extra,
    MessageRow,
    ThreadRow,
    WorldServer,
    day_of_id,
    snowflake,
)

__all__ = [
    "FINANCE",
    "FINANCE_ROLE",
    "FORBIDDEN_WORD",
    "GENERIC_403",
    "HTML_403",
    "MALFORMED",
    "MISSING_ACCESS",
    "MISSING_PERMISSIONS",
    "NO_CODE_403",
    "NOT_FOUND",
    "UNKNOWN_CHANNEL",
    "Answer",
    "BOT",
    "CDN",
    "GUILD",
    "OLD_THREAD",
    "OWNER_BOT",
    "PRIVATE_THREAD",
    "READ",
    "VIEW",
    "Author",
    "ChannelRow",
    "Extra",
    "MessageRow",
    "ThreadRow",
    "WorldServer",
    "day_of_id",
    "make_app",
    "snowflake",
]
