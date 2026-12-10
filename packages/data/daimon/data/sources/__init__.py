"""An operator's sources: start copying a Discord server, see where it stands, publish it,
retire, resume or purge it.

`plan_source` reads the server's rooms by name through the planning client; `start_discord_
source` writes a started source and its work row (nobody reads it until it is published);
`source_reports` works out where each source stands from what it owes (`state_of`, one fixed
order) and reads its status lines; `publish_source` makes a copy readable at the copy's
boundary; `lifecycle` retires, resumes and purges a source. `words` holds every line
`daimon sources` prints, and `commands` what each command does.
"""

from daimon.data.sources import words
from daimon.data.sources.plan import (
    Channel,
    SourcePlan,
    UnknownRooms,
    demo_chat,
    plan_source,
    start_discord_source,
)
from daimon.data.sources.status import (
    HeldRoom,
    HeldWhat,
    ServerSource,
    SourceStatus,
    find_source,
    publish_source,
    source_reports,
)
from daimon.data.status import CLOSED, Closed, SourceState, state_of

__all__ = [
    "CLOSED",
    "Channel",
    "Closed",
    "HeldRoom",
    "HeldWhat",
    "ServerSource",
    "SourcePlan",
    "SourceState",
    "SourceStatus",
    "UnknownRooms",
    "demo_chat",
    "find_source",
    "plan_source",
    "publish_source",
    "source_reports",
    "start_discord_source",
    "state_of",
    "words",
]
