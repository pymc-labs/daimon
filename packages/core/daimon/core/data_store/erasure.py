"""Main's one call into the data store: an erased account's name leaves the copied history.

`purge_account` erases an account in one transaction of main's login. Inside it,
`copied_history` calls the store's function `data.erase_from_copies` once for each workspace
where the account has a Discord identity, so the request commits or rolls back with the
erasure, and the copy worker takes the name out later. The privacy preview asks the same
function, without a request, whether to tell the person. A workspace that has never
started a copy keeps nothing and is told nothing.

Core never imports the data package; this module is the only place main names an object of
the copied history (`FUNCTION`), and main's login may run that function and no other. The read
receipts are main's to keep: the same purge clears the person from them itself
(`daimon.core.stores.read_receipts`).
"""

from __future__ import annotations

import uuid
from collections import defaultdict
from collections.abc import Sequence
from typing import Final

from daimon.core.ids import person_identity
from daimon.core.stores import tenants as tenants_store
from daimon.core.stores.domain import PlatformPrincipalRow
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

#: The store's function main's login may run.
FUNCTION: Final = "data.erase_from_copies"
_CALL = text(f"SELECT {FUNCTION}(:w, :g, :p, :r)")


async def copied_history(
    session: AsyncSession, principals: Sequence[PlatformPrincipalRow], *, request: bool
) -> int:
    """How many workspaces of the account's Discord identities have ever started a copy; with
    ``request``, also a request in the caller's transaction to take each identity out of each.
    Idempotent, so a purge that is tried again asks again."""
    users: defaultdict[uuid.UUID, list[str]] = defaultdict(list)
    for principal in principals:
        if principal.platform == "discord":
            users[principal.tenant_id].append(principal.external_id)
    copied = 0
    for tenant_id in sorted(users):
        tenant = await tenants_store.get_tenant(session, tenant_id)
        if tenant is None:
            continue
        guild = tenant.external_id
        keys = sorted(person_identity("discord", guild, u).key() for u in users[tenant_id])
        args = {"w": tenant_id, "g": guild, "p": keys, "r": request}
        if (await session.execute(_CALL, args)).scalar():
            copied += 1
    return copied
