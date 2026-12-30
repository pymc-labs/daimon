"""An agent owner can read its bound Google identity."""

from __future__ import annotations

from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.stores.agent_google_binding import upsert_agent_google_binding
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .agent_support import agent_client, agent_people, sign_in_token


async def test_the_bound_google_identity_is_shown_to_the_owner_and_not_to_others(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    agents, owner, other = await agent_people(db_session)
    async with db_session_factory.begin() as db:
        await upsert_agent_google_binding(
            db,
            agent_id=derive_agent_uuid(tenant_id=owner.tenant_id, ma_agent_id="ag_w"),
            email="bot@example.com",
            scopes=["https://www.googleapis.com/auth/drive.readonly"],
        )
    token = await sign_in_token(db_session_factory, owner)
    async with agent_client(agents, owner.tenant_id, db_session_factory, token) as client:
        bound = await client.get("/api/agents/ag_w/google")
    token = await sign_in_token(db_session_factory, other)
    async with agent_client(agents, other.tenant_id, db_session_factory, token) as client:
        refused = await client.get("/api/agents/ag_w/google")
    assert bound.json() == {
        "email": "bot@example.com",
        "scopes": ["https://www.googleapis.com/auth/drive.readonly"],
    }
    assert refused.status_code == 403, "only the owner or an admin"
