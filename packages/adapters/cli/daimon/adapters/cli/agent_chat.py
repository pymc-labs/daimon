"""`daimon sessions create`, `sessions get` and `daimon run` for an agent that is not on Claude.

Such an agent has no Managed Agents session. Its conversation is an agent chat conversation
(`chat_<id>`) of the operator's own account: a turn runs in the foreground (`run/chat.py`),
unattended, and no person is charged for it, as for a session on Claude.
"""

from __future__ import annotations

import uuid
from datetime import datetime

from daimon.adapters.cli.runtime import CliRuntime
from daimon.adapters.cli.tenant import discover_tenant
from daimon.core.agent_chat_turns import (
    AgentChats,
    handle_of,
    personless_caller,
)
from daimon.core.defaults.ma_index import find_agent_by_daimon_tag
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores import agent_backends
from daimon.core.stores import agent_chat_conversations as conversations
from daimon.core.stores.agent_chat_conversations import AgentChatConversationRow
from daimon.core.stores.identity import get_or_create_cli_principal
from daimon.core.turn.deps import build_turn_deps
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.notices import RefusalNouns, admission_refusal_lines
from mux.contracts.config import DEFAULT_BACKEND
from pydantic import BaseModel


def agent_chats(rt: CliRuntime) -> AgentChats:
    """The conversations this process runs; a CLI run bills nobody, so it needs no billing."""
    deps = build_turn_deps(
        rt.settings,
        rt.anthropic,
        rt.sessionmaker,
        deployment_default=rt.deployment_default,
        resolver_cache=rt.resolver_cache,
        billing_config=None,
    )
    return AgentChats(deps)


async def other_provider(rt: CliRuntime, *, tenant_id: uuid.UUID, agent_name: str) -> str | None:
    """The provider the tenant's agent `agent_name` runs on when it is not Claude, else None."""
    agent = await find_agent_by_daimon_tag(
        rt.anthropic, tenant_id=tenant_id, name=agent_name, records=rt.sessionmaker
    )
    if agent is None:
        return None
    async with rt.sessionmaker() as db:
        revision = await agent_backends.current(
            db, tenant_id, derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)
        )
    return None if revision is None or revision.backend == DEFAULT_BACKEND else revision.backend


def refusal(denied: AdmissionDenied) -> UserFacingError:
    if denied.detail is None and denied.cause is not None:
        nouns = RefusalNouns.for_caller(None)
        return UserFacingError(
            " ".join(
                admission_refusal_lines(
                    denied.reason, nouns, cause=denied.cause, provider=denied.provider
                )
            )
        )
    why = denied.detail or "this reply is not allowed. Ask an admin."
    return UserFacingError(f"This agent cannot run here: {why}")


async def create_conversation(
    rt: CliRuntime,
    *,
    tenant_id: uuid.UUID,
    account_id: uuid.UUID,
    agent_name: str,
    provider: str,
    environment_flag: str | None,
    configured_environment: str | None,
) -> str:
    """Open the operator's conversation with the agent and return its handle.

    A conversation takes the environment the tenant is configured with, so `--environment`
    can only name that one."""
    if environment_flag is not None and environment_flag != configured_environment:
        raise UserFacingError(
            f"{agent_name!r} runs on {provider}, where a conversation uses the configured "
            f"environment {configured_environment!r}, not {environment_flag!r}. "
            "Leave out --environment."
        )
    try:
        row = await agent_chats(rt).start(
            personless_caller(tenant_id, account_id, billing_exempt="cli-operator-run"),
            agent_name=agent_name,
            message=None,
        )
    except AdmissionDenied as denied:
        raise refusal(denied) from None
    return handle_of(row.id)


class ChatSession(BaseModel):
    """A conversation as `daimon sessions get` lists a session."""

    id: str
    status: str
    environment_id: str | None = None
    title: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def of(cls, row: AgentChatConversationRow) -> ChatSession:
        return cls(
            id=handle_of(row.id),
            status=row.status,
            title=row.title,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )


async def get_conversation(rt: CliRuntime, conversation_id: uuid.UUID) -> ChatSession:
    """The operator's own conversation; another account's reads as missing, as for `run`."""
    async with rt.sessionmaker() as db:
        tenant_id = await discover_tenant(db)
        principal = await get_or_create_cli_principal(
            db, tenant_id=tenant_id, os_user=rt.settings.cli.local_user
        )
        await db.commit()
        row = await conversations.get(db, tenant_id=tenant_id, conversation_id=conversation_id)
    if row is None or row.account_id != principal.account_id:
        raise UserFacingError(f"conversation {handle_of(conversation_id)} was not found")
    return ChatSession.of(row)
