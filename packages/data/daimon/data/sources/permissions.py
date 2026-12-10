"""The status part that says whether anybody can read a copied server for want of Discord's
room permissions: the server's internal roles are not named, so main never works them out, or
main's room facts have been unusable for longer than `UNUSABLE_LIMIT`. Either keeps every read
of the copy out, whatever else the status says, so its slot comes first.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from daimon.data.sources import words
from daimon.data.status import Context, Line, Slot
from daimon.data.store import facts_age, internal_roles_named


@dataclass(frozen=True, slots=True)
class PermissionsPart:
    """No internal roles named (`permissions.no_roles`), or room permissions unusable past
    the limit (`permissions.unusable`): each a problem only someone who runs Daimon or an
    admin fixes."""

    slot: Slot = "permissions"

    async def lines(self, at: Context) -> Sequence[Line]:
        if not await internal_roles_named(at.conn, at.tenant):
            return (Line("permissions.no_roles", "problem", words.no_internal_roles(at.guild)),)
        age, database_now = await facts_age(at.conn, at.tenant)
        now = at.now or database_now
        since = age.unusable_since(now)
        if since is None or not age.lasting(now):
            return ()
        minutes = int((now - since).total_seconds() // 60)
        return (Line("permissions.unusable", "problem", words.permissions_unusable(minutes)),)
