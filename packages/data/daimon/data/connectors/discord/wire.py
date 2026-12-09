"""Discord's JSON as the copy reads it, parsed into typed rows at the client.

Only the fields the copy uses; Discord's others are ignored. Ids stay strings, as Discord
sends them; a permission set is an integer Discord sends as a string.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

from pydantic import BaseModel, ConfigDict, Field

#: Discord's epoch, in milliseconds since 1970: a snowflake's top bits count from it.
DISCORD_EPOCH_MS = 1_420_070_400_000


class Wire(BaseModel):
    model_config = ConfigDict(frozen=True)


class User(Wire):
    id: str
    username: str = ""
    global_name: str | None = None

    @property
    def name(self) -> str:
        """The name a person sees: the display name, else the user name."""
        return self.global_name or self.username or self.id


class Role(Wire):
    id: str
    permissions: int


class Guild(Wire):
    id: str
    name: str = ""
    owner_id: str = ""
    roles: tuple[Role, ...] = ()


class Member(Wire):
    """The bot's own member: Discord always sends its user and its roles."""

    user: User
    roles: tuple[str, ...]


class Overwrite(Wire):
    id: str
    type: int
    allow: int = 0
    deny: int = 0


class Channel(Wire):
    id: str
    type: int
    name: str = ""
    parent_id: str | None = None
    position: int = 0
    last_message_id: str | None = None
    permission_overwrites: tuple[Overwrite, ...] = ()


class ThreadMetadata(Wire):
    archive_timestamp: datetime | None = None


class Thread(Wire):
    id: str
    type: int
    name: str = ""
    parent_id: str | None = None
    last_message_id: str | None = None
    thread_metadata: ThreadMetadata = Field(default_factory=ThreadMetadata)


class ActiveThreads(Wire):
    threads: tuple[Thread, ...]


class ArchivedThreads(Wire):
    """A page of a parent's archived threads: both fields are required, as a page without
    them cannot say the listing is complete."""

    threads: tuple[Thread, ...]
    has_more: bool


class Attachment(Wire):
    filename: str


class Message(Wire):
    id: str
    type: int = 0
    content: str = ""
    timestamp: datetime
    author: User
    mentions: tuple[User, ...] = ()
    attachments: tuple[Attachment, ...] = ()


class RateLimited(Wire):
    retry_after: float = 1.0
    global_: bool = Field(default=False, alias="global")


class ErrorBody(Wire):
    code: int = 0


def snowflake_at(at: datetime) -> int:
    """The smallest snowflake of `at`: a page `after` it starts at that instant."""
    return max(0, (int(at.timestamp() * 1000) - DISCORD_EPOCH_MS) << 22)


def day_of(snowflake: int | str) -> date:
    """The UTC day a snowflake was made on."""
    ms = (int(snowflake) >> 22) + DISCORD_EPOCH_MS
    return datetime.fromtimestamp(ms / 1000, UTC).date()
