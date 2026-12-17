"""The call record: the connection and tool, who asked and how it ended, never the arguments."""

from __future__ import annotations

import pytest
from daimon.core.connections.calls import OPERATION, CallReason, record
from daimon.core.connections.model import Person
from daimon.core.stores.security_audit import list_events
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize(
    ("reason", "outcome", "tool", "tool_name"),
    [
        ("ran", "allowed", "search", "docs/search"),
        ("reads_only", "denied", "delete", "docs/delete"),
        ("failed", "error", "search", "docs/search"),
        ("not_shared", "denied", None, "docs"),
    ],
)
async def test_a_call_is_recorded_with_its_outcome_and_no_arguments(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    reason: CallReason,
    outcome: str,
    tool: str | None,
    tool_name: str,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
    person = Person(tenant.id, account.id, "discord", "u1")

    await record(committing_sessionmaker, person, connection_key="docs", tool=tool, reason=reason)

    async with committing_sessionmaker() as session:
        (event,) = await list_events(session, tenant_id=tenant.id)
    assert (event.operation, event.tool_name) == (OPERATION, tool_name)
    assert (event.outcome, event.reason) == (outcome, reason)
    assert (event.account_id, event.agent_id) == (account.id, None), "no agent is involved"
