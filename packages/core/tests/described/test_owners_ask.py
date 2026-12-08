"""The owner's ask is fixed: no agent rule of allow or ask replaces it.

Through real dispatch: chat's decider (`interactive_decider`) reads the agent's rule from
the database and decides the made-up tool of `test_one_decision`, which it is given as its
table. Eight cases on one database, each well under a second.
"""

import uuid
from typing import Literal

import pytest
import structlog
from daimon.core.authz import Subject
from daimon.core.confirmation import ConfirmationAnswer, ConfirmationPrompt
from daimon.core.stores import agent_tool_rules
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall, ToolSafetyPolicy
from daimon.core.turn.approvals import agent_rule_lookup, interactive_decider
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .test_one_decision import (
    MADE_UP,
    MADE_UP_FEATURE,
    MADE_UP_PRESENTATIONS,
    MADE_UP_TABLE,
    MADE_UP_TITLE,
)

URL = "https://daimon.example/mcp"
AGENT = "ma-owner"
CHANNEL = "channel-1"

Stored = Literal["none", "allow", "ask", "deny"]


async def _store(session: AsyncSession, tenant_id: uuid.UUID, rule: Stored) -> None:
    if rule == "none":
        return
    await agent_tool_rules.set_rule(
        session,
        tenant_id=tenant_id,
        agent_id=AGENT,
        agent_name="Researcher",
        tool_key=f"{DAIMON_SERVER_NAME}/{MADE_UP}",
        server_url=URL,
        rule=rule,
        set_by="admin",
        actor=Subject(is_admin=True),
    )


@pytest.mark.parametrize("safety", ["on", "off"])
@pytest.mark.parametrize("rule", ["none", "allow", "ask", "deny"])
async def test_an_owner_ask_is_fixed_under_every_agent_rule(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    rule: Stored,
    safety: str,
) -> None:
    """With tool safety on, none, allow and ask give the owner's ask and deny refuses. With
    it off, rules are not read, as today, so all four give the owner's ask."""
    tenant = await make_tenant(db_session, workspace_id="guild-owner")
    await _store(db_session, tenant.id, rule)
    policy = (
        ToolSafetyPolicy(enabled=True, agent_rules=True) if safety == "on" else ToolSafetyPolicy()
    )
    asked: list[ConfirmationPrompt] = []

    async def confirm(prompt: ConfirmationPrompt) -> ConfirmationAnswer:
        asked.append(prompt)
        return "denied"

    decide = interactive_decider(
        policy,
        requester_platform_user_id="person",
        confirm=confirm,
        trusted_servers=frozenset({DAIMON_SERVER_NAME}),
        confirmed_tools=frozenset({MADE_UP}),
        rules_for=agent_rule_lookup(
            db_session_factory,
            tenant_id=tenant.id,
            agent_id=AGENT,
            server_urls={DAIMON_SERVER_NAME: URL},
            also_urls={DAIMON_SERVER_NAME: URL},
            channel_id=CHANNEL,
        ),
        daimon_rules=True,
        owner_features=frozenset({MADE_UP_FEATURE}),
        table=MADE_UP_TABLE,
        presentations=MADE_UP_PRESENTATIONS,
    )
    call = ToolCall(
        tool_use_id="c",
        server_name=DAIMON_SERVER_NAME,
        tool_name=MADE_UP,
        input={"to": "outside", "confirm": "x"},
    )
    with structlog.testing.capture_logs() as logs:
        result = await decide(call)
    reasons = [entry["reason"] for entry in logs if entry["event"] == "tool_safety.decided"]

    refused = safety == "on" and rule == "deny"
    assert reasons == ["agent_rule_deny" if refused else "owner_rule_ask"]
    assert [prompt.title for prompt in asked] == ([] if refused else [MADE_UP_TITLE])
    assert not result.allow
