"""The platform directory: who can read each room now, as each chat process publishes it.

This is the narrow form a public room needs: its readers, the people of the workspace, and the
workspace itself. Every row starts with the workspace (``tenant_id``). A read built from it
carries the workspace's directory generation, which moves with every change of who reads what.
``build_audience`` makes the audience of a read from it.
"""

from daimon.core.directory.audience import AskedFrom, build_audience
from daimon.core.directory.publish import (
    DEFAULT_TTL,
    DirectoryRefused,
    DirectoryRoomReaders,
    Freshness,
    PersonFacts,
    PlatformOrigin,
    Population,
    Reader,
    ReaderVia,
    RoomKind,
    publish_people,
    publish_room,
    publish_workspace,
)
from daimon.core.directory.read import (
    Reach,
    RoomFacts,
    directory_generation,
    reach,
    reach_all,
    room_facts,
    rooms_read_by,
)

__all__ = [
    "DEFAULT_TTL",
    "AskedFrom",
    "DirectoryRefused",
    "DirectoryRoomReaders",
    "Freshness",
    "PersonFacts",
    "PlatformOrigin",
    "Population",
    "Reach",
    "Reader",
    "ReaderVia",
    "RoomFacts",
    "RoomKind",
    "build_audience",
    "directory_generation",
    "publish_people",
    "publish_room",
    "publish_workspace",
    "reach",
    "reach_all",
    "room_facts",
    "rooms_read_by",
]
