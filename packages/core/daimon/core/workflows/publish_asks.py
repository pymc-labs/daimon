"""A member's publish that needs grants: who it reaches, and filing it.

The admins are at most three linked on the workspace's chat platform who may decide it now
(`access.may_decide_publish`), the requester left out. Each gets the request card by private
message, so only where the workspace and the deployment allow one (`direct_messages`,
`env_admits`); without any, the request waits in the web app's inbox. `chat_cards` posts and
follows the cards, and sends a member who asked outside chat the answer the same way
(`views.requester_dm`).
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Literal

from daimon.core.config import Settings, env_admits
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.github_access_requests import AdminRecipient
from daimon.core.workflows import service, views
from daimon.core.workflows.access import may_decide_publish
from daimon.core.workflows.service import Env
from sqlalchemy.ext.asyncio import AsyncSession

#: How many admins get a request's card.
REVIEWERS = 3


async def reviewers(
    session: AsyncSession, settings: Settings, tenant_id: uuid.UUID, requester: uuid.UUID | None
) -> list[AdminRecipient]:
    """The admins who get the request card, as `(account, chat user id)`."""
    platform = await views.dm_platform(session, tenant_id)
    if platform is None:
        return []
    candidates = await publish_requests.list_admin_candidates(
        session, tenant_id=tenant_id, platform=platform, exclude=requester
    )
    policies = settings.direct_message_policies
    admins: list[AdminRecipient] = []
    for account_id, user in candidates:
        if len(admins) == REVIEWERS:
            break
        if env_admits(policies, tenant_id, user) and await may_decide_publish(
            session, tenant_id, account_id
        ):
            admins.append(AdminRecipient(account_id=account_id, platform_user_id=user))
    return admins


async def names_of(
    session: AsyncSession, tenant_id: uuid.UUID, account_ids: Sequence[uuid.UUID | None]
) -> list[str]:
    """Each person's name, in order."""
    people = await views.people_of(session, tenant_id, account_ids)
    return [views.person(people, a).name for a in account_ids]


def waiting_words(name: str, admins: list[str]) -> str:
    """What the member reads while the request waits."""
    if not admins:
        return f"{name}: waiting for an admin to approve it in the web app's inbox"
    who = admins[0] if len(admins) == 1 else ", ".join(admins[:-1]) + f" or {admins[-1]}"
    return f"{name}: waiting for {who} to approve"


@dataclass(frozen=True)
class Asked:
    """A filed request in words: who has it, and where the member sees their answer."""

    waiting: str
    told: str


async def publish_or_ask(
    env: Env,
    workflow_id: uuid.UUID,
    note: str,
    *,
    source: Literal["chat", "web"],
    origin: dict[str, str] | None = None,
) -> views.Workflow | Asked:
    """Publish as the caller; a member's draft that needs grants files a request instead
    and says who has it and where the answer shows. `origin` is the card the member
    pressed, which shows it; elsewhere a private message or the workflow does
    (`views.told_where`)."""
    draft = await service.get_draft(env, workflow_id)
    if not draft.new_grants or env.who.admin or env.who.external:
        return await service.publish(env, workflow_id, note, source=source)
    workflow = await service.request_publish(env, workflow_id, note)
    async with env.sm.begin() as session:
        request = await publish_requests.pending_request(
            session, tenant_id=env.who.tenant_id, workflow_id=workflow_id
        )
        if request is not None and origin is not None:
            await publish_requests.set_places(session, request.id, origin=origin)
        admins = await reviewers(session, env.settings, env.who.tenant_id, env.who.account_id)
        names = await names_of(session, env.who.tenant_id, [a.account_id for a in admins])
        policies = env.settings.direct_message_policies
        told = (
            views.TOLD_ON_CARD
            if origin is not None or request is None
            else await views.told_where(session, policies, request)
        )
    return Asked(waiting_words(workflow.name, names), told)
