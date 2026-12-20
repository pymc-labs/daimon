"""Resolve setup identities without changing routing or starting a session."""

from __future__ import annotations

import uuid
from typing import Final

from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.defaults.builtin_agent import route_builtin_agent
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.defaults.metadata import (
    BUILTIN_AGENT_NAMES,
    MA_METADATA_KEY_MANAGED,
    MA_METADATA_KEY_NAME,
    MA_METADATA_KEY_TENANT,
)
from daimon.core.errors import DaimonError, UserFacingError
from daimon.core.mux_backend import resource_scope
from daimon.core.mux_compat import retrieve_agent
from mux.errors import ProviderError, ScopeViolation
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

# Copy for the surfaces that open or describe a setup conversation. It lives
# here so the Discord panel, the Slack panel and the MCP outcome cannot drift:
# an agent named on one platform and the same agent named on the other must
# read identically.
#
# "Set up", not "Manage": the button opens a chat that anyone may use, and a
# member can only add a key, make their own agent or ask an admin for the rest,
# so "Manage" read as an admin action to the people it was never for.
SETUP_ACTION_LABEL: Final = "⚙️ Set up agents"
EMPTY_ROSTER_COPY: Final = "No agent answers here yet. Use Set up agents to add one."

# Discord rejects a thread name longer than 100 characters outright, so the
# name is truncated rather than left to fail at thread creation.
_MAX_SETUP_THREAD_NAME_CHARS: Final = 100

# A setup thread opened before the built-in agent's rename keeps its responder.
_RESPONDER_NAMES = BUILTIN_AGENT_NAMES


def setup_thread_name(target_name: str | None) -> str:
    """Name the thread a setup conversation opens in.

    ``target_name`` is None before the person has chosen what to manage.
    """
    name = f"Setting up {target_name}" if target_name else "Setting up agents"
    return name[:_MAX_SETUP_THREAD_NAME_CHARS]


def setup_target_label(agent_name: str | None) -> str:
    """Name the roster action's target within both platforms' button width."""
    label = f"⚙️ Set up {agent_name}" if agent_name else SETUP_ACTION_LABEL
    return label if len(label) <= 30 else f"{label[:29]}…"


def shared_keys_sentence(agent_name: str) -> str:
    """Say who a stored key reaches: everyone who talks to the agent, not its owner.

    Keys are attached to the agent, not to the person who supplied them, and
    people reliably assume the opposite — so every surface that lists an
    agent's keys says this next to the list.
    """
    return f"Anyone who talks to {agent_name} can use these."


class BoundAgentUnavailable(UserFacingError):
    """The exact bound identity is gone or no longer belongs to the tenant."""


async def get_setup_agent(
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    """Retrieve the exact live identity; never substitute an agent with the same name."""
    backend_scope = resource_scope(tenant_id=str(tenant_id))
    try:
        agent = await retrieve_agent(anthropic, ma_agent_id, scope=backend_scope, records=records)
    except APIStatusError as error:
        if error.status_code in (400, 404):
            raise BoundAgentUnavailable(
                "That agent no longer exists. Choose another agent for setup."
            ) from error
        raise
    except ProviderError as error:
        # A Daimon-owned agent's record, missing or another tenant's.
        if error.category != "not_found":
            raise
        raise BoundAgentUnavailable(
            "That agent no longer exists. Choose another agent for setup."
        ) from error
    except ScopeViolation:
        raise BoundAgentUnavailable(
            "That agent is no longer available here. Choose another agent."
        ) from None
    if agent.archived_at is not None or agent.metadata.get(MA_METADATA_KEY_TENANT) != str(
        tenant_id
    ):
        raise BoundAgentUnavailable("That agent is no longer available here. Choose another agent.")
    return agent


async def get_setup_responder(
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> BetaManagedAgentsAgent:
    try:
        responder = await get_setup_agent(
            anthropic, tenant_id=tenant_id, ma_agent_id=ma_agent_id, records=records
        )
    except DaimonError as error:
        raise UserFacingError(
            "This setup conversation's Daimon agent is missing. "
            "Ask the operator to restore it, then open a new setup conversation."
        ) from error
    if (
        responder.metadata.get(MA_METADATA_KEY_MANAGED) != "true"
        or responder.metadata.get(MA_METADATA_KEY_NAME) not in _RESPONDER_NAMES
    ):
        raise UserFacingError(
            "This conversation's agent is no longer the built-in Daimon. "
            "Open a new setup conversation."
        )
    return responder


async def resolve_setup_agents(
    anthropic: AsyncAnthropic,
    *,
    tenant_id: uuid.UUID,
    target_ma_agent_id: str | None = None,
    records: async_sessionmaker[AsyncSession] | None = None,
) -> tuple[BetaManagedAgentsAgent, BetaManagedAgentsAgent | None]:
    responders = route_builtin_agent(
        await list_agents_by_tenant(anthropic, tenant_id=tenant_id, records=records),
        tenant_id=tenant_id,
        surface="setup_conversation",
    )
    if len(responders) != 1:
        raise UserFacingError(
            "The built-in Daimon is unavailable. Ask the operator to restore it, then retry setup."
        )
    target = None
    if target_ma_agent_id is not None:
        target = await get_setup_agent(
            anthropic, tenant_id=tenant_id, ma_agent_id=target_ma_agent_id, records=records
        )
    return responders[0], target


def build_setup_opener(
    *,
    target_display: str | None,
    bot_mention: str | None,
    is_admin: bool,
    admin_noun: str,
    conversation_noun: str = "thread",
) -> str:
    """Open the thread by saying what it is about and what this person can do.

    ``target_display`` arrives escaped, and bolded where the platform bolds it,
    from the adapter. ``admin_noun`` is the platform's own name for an admin,
    since "a workspace admin" and "someone with Manage Server" are the same
    person on different platforms. ``bot_mention`` is None where every
    message reaches the bot, as in a 1:1 chat, so there is nothing to explain.
    ``conversation_noun`` names what the setup conversation is on this platform:
    a thread on Discord and Slack, the chat itself on Teams, which has no threads
    in a 1:1 chat.
    """
    subject = (
        f"This {conversation_noun} is about {target_display}. "
        "Tell me what to change, or name another agent."
        if target_display is not None
        else "Which agent is this about? You can also ask me to make a new one."
    )
    role = (
        "You can change any agent and choose who answers in each channel. "
        "Daimon itself can't be edited; ask me to make a copy and change the copy."
        if is_admin
        else (
            "You can make your own agents and add a key to any agent. "
            "Changes to an agent other people use, or to who answers in a channel, "
            f"need {admin_noun}. Ask anyway and I'll write the request for them."
        )
    )
    if bot_mention is None:
        return f"{subject}\n\n{role}"
    return f"{subject}\n\n{role}\n\nMention {bot_mention} to reply."
