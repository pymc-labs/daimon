"""A member's publish that needs grants: who it reaches, and filing it.

Admins get the request card by private message only where an admin picked them for it
(`messages.admins_to_tell`, the kind "publish"): the requester is left out, and so is anyone who
turned it off or may not be messaged. With nobody picked, the request waits in the web app's inbox
and in Daimon's list. `chat_cards` posts and follows the cards, and sends a member who asked
outside chat the answer the same way (`views.requester_dm`).
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Literal

from daimon.core.config import Settings
from daimon.core.connections import messages
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.workflows import service, views
from daimon.core.workflows.service import Env
from sqlalchemy.ext.asyncio import AsyncSession


async def recipients(
    session: AsyncSession, settings: Settings, request: publish_requests.PublishRequestRow
) -> list[messages.Recipient]:
    """The admins who get this request's card by private message."""
    return await messages.admins_to_tell(
        session,
        settings,
        request.tenant_id,
        "publish",
        raised=request.requested_at,
        leaving=request.requested_by_account_id,
    )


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
        admins = [] if request is None else await recipients(session, env.settings, request)
        names = await views.names_of(session, env.who.tenant_id, [a.account_id for a in admins])
        policies = env.settings.direct_message_policies
        told = (
            views.TOLD_ON_CARD
            if origin is not None or request is None
            else await views.told_where(session, policies, request)
        )
    return Asked(waiting_words(workflow.name, names), told)
