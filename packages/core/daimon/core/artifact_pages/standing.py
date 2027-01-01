"""Who a page counts as a visitor: the one rule every path asks.

A web visitor is one. So is a member who is an outsider: a Discord member with no internal
role while `audience_hold` is `on`, or someone Slack places in another workspace, whatever
that setting says. A page opens to them, and they send events, as a visitor does, though
the workspace lists them as a member.
A workspace with no such classification has only its web visitors.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection

from daimon.core.access_policy import standing_of
from daimon.core.channel_audience import audience_mode
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.stores import web_people as people_store
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.workspace_members import list_chat_standings
from sqlalchemy.ext.asyncio import AsyncSession


async def outsider_accounts(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_ids: Collection[uuid.UUID]
) -> frozenset[uuid.UUID]:
    """Of the accounts, those whose chat account is an outsider here; the same verdict as the
    web's (`team_standing`), which an admin's own rights override there. One read each of the
    chat accounts with their roles, the mode and the policy."""
    if not account_ids:
        return frozenset()
    found = await list_chat_standings(session, people={(tenant_id, a) for a in account_ids})
    outsiders = {c.account_id for c in found.values() if c.foreign_home_id is not None}
    discord = [c for c in found.values() if c.platform == "discord"]
    if not discord or await audience_mode(session, FeaturePlace(tenant_id, "discord")) != "on":
        return frozenset(outsiders)
    # No internal role configured, or none mirrored for the member: an outsider (fail closed).
    internal = (await load_access_policy(session, tenant_id=tenant_id)).internal_role_ids
    outsiders |= {c.account_id for c in discord if standing_of(c.role_ids, internal) != "internal"}
    return frozenset(outsiders)


async def visitor_accounts(
    session: AsyncSession, *, tenant_id: uuid.UUID, account_ids: Collection[uuid.UUID]
) -> frozenset[uuid.UUID]:
    """Of the accounts, those a page counts as visitors: web visitors and outsiders."""
    people = await people_store.get_people_for_accounts(
        session, tenant_id=tenant_id, account_ids=account_ids
    )
    visitors = {i for i, person in people.items() if person.kind == "visitor"}
    rest = set(account_ids) - visitors
    return frozenset(
        visitors | await outsider_accounts(session, tenant_id=tenant_id, account_ids=rest)
    )
