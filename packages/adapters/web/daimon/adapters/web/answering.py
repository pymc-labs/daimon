"""Who answers a web chat's next message, for its header, controls and refusals; admission
decides a message itself."""

from __future__ import annotations

from typing import Final

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.directory import AgentDirectory, chattable
from daimon.core.agent_github import agent_name_of
from daimon.core.backend_refusals import refusal_card
from daimon.core.channel_backend import AgentBackendRefused
from daimon.core.errors import UserFacingError
from daimon.core.ma_resolver import find_agent_id_cached
from daimon.core.scope import ScopeContext
from daimon.core.stores.answering import requester_fields, resolve_asking_person
from daimon.core.stores.domain import Role, WebPersonRow, WebThreadRow
from daimon.core.stores.scoped_config_read import resolve
from daimon.core.turn.deps import TurnDeps
from daimon.core.web_identity import WebPrincipal, place_of, thread_key


async def answering_id(
    deps: TurnDeps,
    agents: AgentDirectory,
    *,
    person: WebPersonRow,
    principal: WebPrincipal,
    thread: WebThreadRow,
) -> str | None:
    """The agent the chat's next message resolves to, by the rule its admission uses; None
    where that refuses the message or names no live agent."""
    place, tenant_id = place_of(person.id), person.tenant_id
    async with deps.sessionmaker() as db:
        asking = await resolve_asking_person(
            db,
            tenant_id=tenant_id,
            platform="web",
            channel_id=place,
            user_id=principal.external_id,
        )
        context = ScopeContext(
            account_id=person.account_id,
            tenant_id=tenant_id,
            platform="web",
            channel_id=place,
            thread_id=thread_key(thread.id),
            **requester_fields(asking.person),
        )
        try:
            config = await resolve(db, context=context, default=deps.deployment_default)
        except UserFacingError:
            return None
    if config.responder_ma_agent_id is not None or config.agent_name is None:
        return config.responder_ma_agent_id
    name = config.agent_name

    async def listed(client: AsyncAnthropic) -> list[BetaManagedAgentsAgent]:
        return await agents.holding(
            client,
            tenant_id,
            f"name:{name}",
            lambda a: agent_name_of(a) == name,
            records=deps.sessionmaker,
        )

    return await find_agent_id_cached(
        deps.anthropic,
        deps.resolver_cache,
        tenant_id=tenant_id,
        name=name,
        records=deps.sessionmaker,
        listed=listed,
    )


async def open_agent(
    deps: TurnDeps,
    agents: AgentDirectory,
    agent_id: str,
    *,
    person: WebPersonRow,
    principal: WebPrincipal,
) -> BetaManagedAgentsAgent | None:
    """The agent with this id, if it is live and the person may chat with it."""
    listed = await agents.holding(
        deps.anthropic,
        person.tenant_id,
        agent_id,
        lambda a: a.id == agent_id,
        records=deps.sessionmaker,
    )
    found = [agent for agent in listed if agent.id == agent_id]
    role = "admin" if principal.role is Role.ADMIN else "member"
    async with deps.sessionmaker() as db:
        allowed = await chattable(db, found, person=person, role=role, principal=principal)
    return next(iter(allowed), None)


async def agent_now(
    deps: TurnDeps,
    agents: AgentDirectory,
    *,
    person: WebPersonRow,
    principal: WebPrincipal,
    thread: WebThreadRow,
) -> BetaManagedAgentsAgent | None:
    """The agent that answers this chat now; None when it is gone or not open to the person,
    never the one that answered before."""
    agent_id = await answering_id(deps, agents, person=person, principal=principal, thread=thread)
    if agent_id is None:
        return None
    return await open_agent(deps, agents, agent_id, person=person, principal=principal)


def changed_line(seen: str | None, agent_id: str) -> str | None:
    """Why an action is refused: it was made for `seen`, the agent the person was shown, and
    `agent_id` is the one it would act on. None when they are one, or the page names none."""
    if seen is None or seen == agent_id:
        return None
    return refusal_card(AgentBackendRefused("stale_revision"))[0]


#: Why a message or a control is refused whose agent is not open to the person.
CLOSED_LINE: Final = "This agent isn't available to you."
#: The same for a page from before the release, which can't show that another agent answers.
RELOAD_LINE: Final = "This chat has another agent now. Reload the page."


def answered_by(thread: WebThreadRow, agent: BetaManagedAgentsAgent) -> WebThreadRow:
    """The chat with `agent` in place of the one that answered last."""
    return thread.model_copy(update={"agent_id": agent.id, "agent_name": agent.name})
