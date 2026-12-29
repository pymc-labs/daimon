"""Whether a member may change what an agent with a rule reaches, from where they are.

One rule for every path that adds to or edits an agent's configuration (keys,
connector tokens, MCP servers, prompt, tools, skills): a server or workspace
admin always may; other callers must act inside those channels. An agent without
a rule is unaffected. The request tools,
the direct configuration tools, the private forms' submit paths and the setup
panels' Add skill all decide it with `daimon.core.authz.authorize(CONFIGURE)`,
so the rule and its names can't drift.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import replace
from datetime import datetime

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.authz import (
    Action,
    AgentRef,
    Place,
    Subject,
    Surface,
    agent_names,
    authorize,
    build_agent_ref,
    origin_ids,
)
from daimon.core.dm_access import private_chat_over
from daimon.core.native_admins import load_stored_subject
from daimon.core.permissions import SEALED_REFUSAL, any_agent_rules
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy,
    lock_access_policy,
)
from daimon.core.stores.credential_requests import consume_credential_request
from daimon.core.stores.domain import CredentialRequestRow
from sqlalchemy.ext.asyncio import AsyncSession

PIN_WRITE_REFUSAL = (
    "This agent's rule runs it only in certain channels, so its keys, connections and "
    "configuration can only be changed from a conversation inside them, or by an "
    "admin. Nothing was changed."
)
POLICY_UNREADABLE_REFUSAL = (
    "The access settings here could not be read, so nothing was changed. "
    "Ask an admin to check them."
)


def agent_pin_names(name: str | None, metadata: Mapping[str, str]) -> tuple[str | None, ...]:
    """Every name a pin on an agent may be keyed by (`daimon.core.authz.agent_names`)."""
    return agent_names(name, metadata)


def agent_aliases(agents: Iterable[BetaManagedAgentsAgent]) -> dict[str, tuple[str | None, ...]]:
    """Every name each agent answers to, keyed by each of those names. Pure.

    For a place that records one name (a routing row, a binding, a routine),
    so a pin on the agent's other name still counts there.
    """
    aliases: dict[str, tuple[str | None, ...]] = {}
    for agent in agents:
        names = agent_pin_names(agent.name, agent.metadata)
        for name in names:
            if name:
                aliases[name] = (*aliases.get(name, ()), *names)
    return aliases


async def pin_refusal(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    load_subject: Callable[[], Awaitable[Subject]],
    load_agent: Callable[[], Awaitable[BetaManagedAgentsAgent | None]],
    place: Place,
) -> str | None:
    """Refusal copy when `CONFIGURE` on the agent from `place` breaks a pin, else None.

    The one decision behind every pin check outside the MCP tools: the private
    forms (`request_pin_refusal`) and the setup panels. The subject and the
    agent are read only when the tenant pins anything. An unreadable policy
    refuses.
    """
    try:
        policy = await load_access_policy(session, tenant_id=tenant_id)
    except AccessPolicyUnreadable:
        return POLICY_UNREADABLE_REFUSAL
    if not any_agent_rules(policy):
        return None
    agent = await load_agent()
    decision = authorize(
        policy,
        subject=await load_subject(),
        action=Action.CONFIGURE,
        surface=Surface.CONFIG,
        agent=(
            AgentRef.unresolved() if agent is None else build_agent_ref(agent.name, agent.metadata)
        ),
        place=place,
    )
    if decision:
        return None
    return SEALED_REFUSAL if decision.reason == "sealed_channel" else PIN_WRITE_REFUSAL


async def request_pin_refusal(
    session: AsyncSession,
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent | None,
    location_verified: bool = False,
) -> str | None:
    """Refusal copy when a private form may not be applied to its pinned target, else None.

    Called by every submit path just before the form is consumed, with the
    target resolved afresh by its stable id (``row.agent_id``), so a pin
    added since the card was posted, a rename, or a pin keyed by the config
    name all hold. An unreadable policy refuses. Admin is the requester's
    stored role, the signal the MCP gate reads too; so are the requester's
    A stored Slack group or Teams team counts for nothing here: the check runs
    under the policy lock, so it makes no live lookup (`load_stored_subject`).

    ``location_verified`` is for a caller that has just checked the click came from the
    channel and thread the form was posted in. Then the submitter is inside that place
    for the inside-only rule of a private channel's agent (`sealed_outside`). A web,
    link or unchecked caller leaves it False: it proves no place, so it is outside.
    """

    async def stored_subject() -> Subject:
        subject = await load_stored_subject(
            session,
            tenant_id=row.tenant_id,
            platform=row.platform,
            account_id=row.account_id,
            platform_user_id=row.requester_platform_user_id,
        )
        if not location_verified:
            return subject
        return replace(
            subject, origin_channel_ids=origin_ids(row.parent_channel_id, row.origin_thread_id)
        )

    async def target() -> BetaManagedAgentsAgent | None:
        return agent

    return await pin_refusal(
        session,
        tenant_id=row.tenant_id,
        load_subject=stored_subject,
        load_agent=target,
        place=Place.from_origin(
            parent_channel_id=row.parent_channel_id, thread_id=row.origin_thread_id
        ),
    )


class FormPinRefused(Exception):
    """A private form may not be applied to its pinned target, or its private conversation is
    over; nothing was consumed."""

    def __init__(self, refusal: str) -> None:
        super().__init__(refusal)
        self.refusal = refusal


async def consume_form_unless_pinned(
    session: AsyncSession,
    *,
    row: CredentialRequestRow,
    agent: BetaManagedAgentsAgent | None,
    now: datetime,
    location_verified: bool = False,
) -> CredentialRequestRow | None:
    """Decide the pin rule and spend the form in the caller's consume transaction.

    The tenant's policy lock (`lock_access_policy`, the operator CLI's writer
    lock, which exists even with no policy row) is taken before the policy is
    read and held until the caller's transaction ends. A policy edit committed
    first is read and refuses; one that arrives later waits for the consume to
    commit or roll back, so no pin lands between the decision and the
    single-use UPDATE. A refusal raises
    `FormPinRefused` before anything is written; the caller renders
    ``refusal`` and its transaction rolls back. So does a form whose private
    conversation is over. Otherwise this is
    `consume_credential_request`: None when the form is no longer consumable.
    """
    await lock_access_policy(session, tenant_id=row.tenant_id)
    refusal = await request_pin_refusal(
        session, row=row, agent=agent, location_verified=location_verified
    )
    if refusal is None:
        refusal = await private_chat_over(
            session,
            tenant_id=row.tenant_id,
            account_id=row.account_id,
            platform=row.platform,
            scope_id=row.origin_thread_id or "",
        )
    if refusal is not None:
        raise FormPinRefused(refusal)
    return await consume_credential_request(session, token=row.token, now=now)
