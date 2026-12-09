"""What the bot's room facts tell a copy of the server's directory of who reads each room.

`AudienceSync` takes an optional `DirectoryHook`. Without one it writes and reads exactly
what it did before the hook existed. With one it asks, for each server, whether the
workspace's copy counts the changes the bot folds in place (`counts`), and hands each
publish to the hook (`published`) with main's mark when it counted.

The order is the promise: the bot reads `counts` before it reads its mark, in the publishing
transaction, so a directory is published only from a mark read while counting; a change
folded in place before counting started leaves the mark as it was, and the hook asks for
another publish (`again`) instead of using the uncounted one.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.core.ids import TenantId
from daimon.core.stores.audience_facts import MainMark


@dataclass(frozen=True, slots=True)
class MainPublication:
    """A complete set the bot committed for a server, as the hook receives it."""

    tenant_id: TenantId
    snapshot: GuildSnapshot
    """The read the set came from."""
    now: datetime
    fresh_until: datetime
    stands: Callable[[], bool]
    """Whether the bot still stands behind the set."""
    mark: MainMark | None
    """Main's mark, read after `counted` in the publishing transaction; None when not
    `counted`: the bot then reads no mark, so a workspace that does not count costs no
    statement."""
    counted: bool
    """`DirectoryHook.counts` as the bot read it in the publishing transaction."""
    again: Callable[[], None]
    """Asks the bot for one more publish."""


class DirectoryHook(Protocol):
    """Called by `AudienceSync` on the gateway's event loop. No method raises or waits."""

    def counts(self, tenant_id: TenantId) -> bool:
        """Whether the bot moves the workspace's change counter (`count_change`) for each
        change it folds in place. No await and no I/O: the bot asks it under the server's
        lock, while it holds a transaction."""
        ...

    def published(self, publication: MainPublication) -> None:
        """The bot committed a complete set, fresh until `publication.fresh_until`."""
        ...
