"""The platform directory: who can read each room now, as each chat process publishes it.

This is the narrow form a public room needs: its readers, the people of the workspace, and the
workspace itself. Every row starts with the workspace (``tenant_id``). A read built from it
carries the workspace's directory generation, which moves with every change of who reads what.
``build_audience`` makes the audience of a read from it; ``publish_discord_directory`` writes a
Discord server's whole directory under the mark of main's set it came from.
"""

from daimon.core.directory.audience import AskedFrom, build_audience
from daimon.core.directory.discord import (
    DirectMessage,
    DiscordDirectory,
    Outcome,
    claim_publication,
    discord_directory,
    publish_discord_directory,
    record_main_set,
)
from daimon.core.directory.marks import DAY_KINDS, NO_DAY, ROOM_KINDS, MarkKind
from daimon.core.directory.publish import (
    DirectoryRefused,
    DirectoryRoomReaders,
    PersonFacts,
    PlatformOrigin,
    Population,
    Reader,
    ReaderVia,
    RoomKind,
    publish_people,
    publish_room,
)
from daimon.core.directory.read import (
    Reach,
    RoomFacts,
    direct_chats,
    directory_generation,
    reach,
    reaches,
    room_facts,
    rooms_read_by,
)

__all__ = [
    "DAY_KINDS",
    "NO_DAY",
    "ROOM_KINDS",
    "AskedFrom",
    "DirectMessage",
    "DirectoryRefused",
    "DirectoryRoomReaders",
    "DiscordDirectory",
    "MarkKind",
    "Outcome",
    "PersonFacts",
    "PlatformOrigin",
    "Population",
    "Reach",
    "Reader",
    "ReaderVia",
    "RoomFacts",
    "RoomKind",
    "build_audience",
    "claim_publication",
    "direct_chats",
    "directory_generation",
    "discord_directory",
    "publish_discord_directory",
    "publish_people",
    "publish_room",
    "reach",
    "reaches",
    "record_main_set",
    "room_facts",
    "rooms_read_by",
]
