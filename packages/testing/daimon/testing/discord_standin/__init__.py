"""A made-up Discord server, served over HTTP as Discord's REST API answers: the oracle of
what Discord answers, and nothing more.

`WorldServer` is the test world's server (`daimon.testing.world.WORLD`): its roles, its rooms
with Discord's own overwrites (so Discord's rule gives the world's readers), an archived
public thread in #general, a private thread in #team, and made-up messages. The Daimon bot
(`BOT`) reads every room but #staffonly; a second bot owns the server, so no person reads
everything. `make_app` serves it as an ASGI app at Discord's paths; tests reach it through
`httpx.ASGITransport` behind Discord's fixed address, and the booted demo through
`python -m daimon.testing.discord_standin` and the launcher (`launcher.py`).

Controls change what it answers: `fail` (10003 or 403 per channel), `global_429_until` and
`route_429` (Discord's rate limits, with `X-RateLimit-Scope`), `members_403` (the bot lacks
Server Members), `refuse_listing` and `refuse_messages` (a 403 on one route while the room
stays listed), `hide_from_bot` and `show_to_bot` (a hidden channel answers 403 by id),
`repeat_page` (a message page that never advances), `unlisted` (a thread a listing leaves
out), `archive_behind` (Discord's archive clock behind the real one). Every request is logged
with its route and status (`log`). Message ids are snowflakes of their time; any number of
archived threads may share one archive instant, as Discord pages that listing by time.
"""

from daimon.testing.discord_standin.app import make_app
from daimon.testing.discord_standin.server import (
    BOT,
    CDN,
    GUILD,
    OLD_THREAD,
    OWNER_BOT,
    PRIVATE_THREAD,
    READ,
    VIEW,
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
