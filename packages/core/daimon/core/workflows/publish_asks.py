"""A publish an agent asks for: who it reaches, and filing it.

The people who may decide it (`service.request_of`) get the request card by private message:
the workflow's owner and the person whose agent asked, unless they turned such messages off,
and the admins picked for it (`messages.admins_to_tell`, the kind "publish"). With nobody
reached, it waits in the web app's inbox and in Daimon's list. `chat_cards` posts and follows
the cards, and tells the person whose agent asked the answer (`views.requester_dm`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from daimon.core.config import Settings
from daimon.core.connections import messages
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflows as workflows_store
from daimon.core.workflows import service, views
from daimon.core.workflows.access import who_of
from daimon.core.workflows.service import Env
from sqlalchemy.ext.asyncio import AsyncSession


async def recipients(
    session: AsyncSession, settings: Settings, request: publish_requests.PublishRequestRow
) -> list[tuple[messages.Recipient, messages.Kind]]:
    """Who gets this request's card by private message, and the kind its "Stop these" stops."""
    tenant_id = request.tenant_id
    workflow = await workflows_store.get_workflow(
        session, tenant_id=tenant_id, workflow_id=request.workflow_id
    )
    own = (request.requested_by_account_id, workflow.owner_account_id if workflow else None)
    found: dict[uuid.UUID, tuple[messages.Recipient, messages.Kind]] = {}
    for account_id in own:
        if (
            account_id is None
            or await who_of(session, tenant_id, account_id) is None
            or await messages.left(session, tenant_id, account_id)
            or not await messages.wants(session, account_id, "routines")
        ):
            continue
        policies = settings.direct_message_policies
        user = await views.requester_dm(session, policies, tenant_id, account_id)
        if user is not None:
            found[account_id] = (messages.Recipient(account_id, user), "routines")
    admins = await messages.admins_to_tell(
        session, settings, tenant_id, "publish", raised=request.requested_at
    )
    for admin in admins:
        found.setdefault(admin.account_id, (admin, "publish"))
    return list(found.values())


def waiting_words(name: str, people: list[str]) -> str:
    """What the caller reads while the request waits."""
    if not people:
        return f"{name}: waiting for its owner or an admin to approve it in the web app's inbox"
    who = people[0] if len(people) == 1 else ", ".join(people[:-1]) + f" or {people[-1]}"
    return f"{name}: waiting for {who} to approve"


@dataclass(frozen=True)
class Asked:
    """A filed request in words: who has it, and where the answer shows."""

    waiting: str
    told: str


async def publish_or_ask(
    env: Env, workflow_id: uuid.UUID, note: str, *, source: Literal["chat", "web"]
) -> views.Workflow | Asked:
    """Publish as the caller; one that may not (`Who.external`) files a request instead and
    says who has it and where the answer shows (`views.told_where`)."""
    if not env.who.external:
        return await service.publish(env, workflow_id, note, source=source)
    workflow = await service.request_publish(env, workflow_id, note)
    async with env.sm() as session:
        request = await publish_requests.pending_request(
            session, tenant_id=env.who.tenant_id, workflow_id=workflow_id
        )
        if request is None:
            return Asked(waiting_words(workflow.name, []), views.TOLD_LATER)
        people = [r.account_id for r, _ in await recipients(session, env.settings, request)]
        names = await views.names_of(session, env.who.tenant_id, people)
        told = await views.told_where(session, env.settings.direct_message_policies, request)
    return Asked(waiting_words(workflow.name, names), told)
