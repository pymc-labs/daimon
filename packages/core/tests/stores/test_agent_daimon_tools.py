"""An agent's enabled daimon tools follow its newest version, whatever order builds finish in."""

from __future__ import annotations

import uuid
from typing import Any

from daimon.core.stores.agent_daimon_tools import (
    get_enabled_daimon_tools,
    record_enabled_daimon_tools,
)
from daimon.core.tool_safety import DAIMON_SERVER_NAME
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _toolset(*names: str, default_on: bool = False) -> list[dict[str, Any]]:
    return [
        {
            "type": "mcp_toolset",
            "mcp_server_name": DAIMON_SERVER_NAME,
            "default_config": {"enabled": default_on},
            "configs": [{"name": name, "enabled": True} for name in names],
        }
    ]


async def _tenant(db_session: AsyncSession) -> uuid.UUID:
    tenant = await make_tenant(db_session, platform="discord", workspace_id=uuid.uuid4().hex[:12])
    await db_session.commit()
    return tenant.id


async def _enabled(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> frozenset[str] | None:
    async with sessions() as session:
        return await get_enabled_daimon_tools(session, tenant_id=tenant_id, agent_id=agent_id)


async def test_a_build_from_an_older_version_leaves_the_newer_tools(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id, agent_id = await _tenant(db_session), uuid.uuid4()
    record = {"tenant_id": tenant_id, "agent_id": agent_id}

    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset("post"), agent_version=3
    )
    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset("send_message"), agent_version=2
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) == {"post"}

    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset("post", "attach"), agent_version=3
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) == {"post", "attach"}, (
        "a second build of the same version still records its tools"
    )


async def test_a_late_older_build_does_not_bring_back_a_list_the_agent_dropped(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id, agent_id = await _tenant(db_session), uuid.uuid4()
    record = {"tenant_id": tenant_id, "agent_id": agent_id}
    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset("post"), agent_version=4
    )

    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset(default_on=True), agent_version=5
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) is None

    await record_enabled_daimon_tools(
        db_session_factory, **record, tools=_toolset("post"), agent_version=4
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) is None, (
        "the rollback to a default-on toolset stays in force"
    )


async def test_a_build_without_a_version_records_as_before(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant_id, agent_id = await _tenant(db_session), uuid.uuid4()
    await record_enabled_daimon_tools(
        db_session_factory, tenant_id=tenant_id, agent_id=agent_id, tools=_toolset("post")
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) == {"post"}


async def test_a_default_on_build_with_nothing_recorded_writes_no_row(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    # No tenant row either: a build for an agent that never listed tools by name
    # touches nothing, as before versions were kept.
    tenant_id, agent_id = uuid.uuid4(), uuid.uuid4()
    await record_enabled_daimon_tools(
        db_session_factory,
        tenant_id=tenant_id,
        agent_id=agent_id,
        tools=_toolset(default_on=True),
        agent_version=7,
    )
    assert await _enabled(db_session_factory, tenant_id, agent_id) is None
