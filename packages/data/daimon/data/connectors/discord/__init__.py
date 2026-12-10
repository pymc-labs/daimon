"""The Discord source: a server's rooms copied into the data store, kept current.

`DiscordClient` asks Discord, at its fixed address, through the bot's rate budget and the
run's deadline; `DiscordRun` is one run of a source in the order of work every runner keeps,
writing only through the copy's `Store`; `DiscordRunner` makes each run's, asking the bot's id
once per process. `planning_client` is the client of `daimon sources start`, which has no
source or lease yet.
"""

from daimon.data.connectors.discord.client import (
    UNKNOWN_CHANNEL,
    DiscordClient,
    Gone,
    Malformed,
    Missing,
    NoAccess,
    NonAdvancing,
    Refused,
    Sleep,
    parsed,
    planning_client,
    refusal,
    wall_sleep,
)
from daimon.data.connectors.discord.days import (
    DISCORD,
    NEUTRAL,
    day_link,
    message_line,
    person_key,
)
from daimon.data.connectors.discord.rooms import (
    KEPT_MESSAGES,
    PUBLIC_THREADS,
    TEXT_ROOMS,
    THREAD_PARENTS,
    Inventory,
    Room,
    bot_member,
    holder_of,
    member_reads,
)
from daimon.data.connectors.discord.run import (
    FIRST_DAY,
    PAGE,
    BotIds,
    DiscordRun,
    DiscordRunner,
)
from daimon.data.connectors.discord.wire import (
    Channel,
    Guild,
    Member,
    User,
    day_of,
    snowflake_at,
)

__all__ = [
    "DISCORD",
    "FIRST_DAY",
    "KEPT_MESSAGES",
    "PAGE",
    "PUBLIC_THREADS",
    "TEXT_ROOMS",
    "THREAD_PARENTS",
    "NEUTRAL",
    "UNKNOWN_CHANNEL",
    "BotIds",
    "Channel",
    "DiscordClient",
    "DiscordRun",
    "DiscordRunner",
    "Gone",
    "Guild",
    "Inventory",
    "Member",
    "Malformed",
    "Missing",
    "NoAccess",
    "NonAdvancing",
    "Refused",
    "Room",
    "User",
    "bot_member",
    "holder_of",
    "day_link",
    "day_of",
    "member_reads",
    "message_line",
    "person_key",
    "Sleep",
    "parsed",
    "planning_client",
    "refusal",
    "wall_sleep",
    "snowflake_at",
]
