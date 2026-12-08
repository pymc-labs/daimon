"""The platform directory: who can read each room now, as each chat process publishes it.

This is the narrow form a public room needs: its readers, the people of the workspace, and the
workspace itself. Every row starts with the workspace (``tenant_id``). A read built from it
carries the workspace's directory generation, which moves with every change of who reads what.
"""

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
from daimon.core.directory.read import Reach, directory_generation, reach, rooms_read_by

__all__ = [
    "DEFAULT_TTL",
    "DirectoryRefused",
    "DirectoryRoomReaders",
    "Freshness",
    "PersonFacts",
    "PlatformOrigin",
    "Population",
    "Reach",
    "Reader",
    "ReaderVia",
    "RoomKind",
    "directory_generation",
    "publish_people",
    "publish_room",
    "publish_workspace",
    "reach",
    "rooms_read_by",
]
