"""`/api/integrations/connections/{id}/agents`: the agents the person let use a connection in all
their private chats, each with a stop. Only ever their own yes."""

from __future__ import annotations

import uuid
from typing import Annotated

from daimon.adapters.web.admin_common import listed_agents
from daimon.adapters.web.caller import WebCaller, requires
from daimon.adapters.web.connections import Held
from daimon.adapters.web.faces import avatars_of
from daimon.adapters.web.runtime import WebRuntime
from daimon.core.agent_github import agent_name_of
from daimon.core.connections.calls import DELETED_AGENT
from daimon.core.panel_audit import record_panel_write
from daimon.core.stores import connection_consents as consents
from fastapi import APIRouter, Depends, Response

User = Annotated[WebCaller, Depends(requires("connections.use"))]


def connection_agents_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/integrations/connections/{connection_id}/agents")

    @router.get("")
    async def allowed(connection_id: uuid.UUID, caller: User) -> list[Held]:  # pyright: ignore[reportUnusedFunction]
        tenant_id = caller.person.tenant_id
        async with runtime.sessionmaker() as db:
            ids = await consents.private_agents(
                db,
                tenant_id=tenant_id,
                account_id=caller.person.account_id,
                connection_id=connection_id,
            )
        if not ids:
            return []
        known = {a.id: a for a in await listed_agents(runtime, tenant_id) if a.id in ids}
        faces = await avatars_of(runtime, tenant_id, list(known.values()))
        return [
            Held(
                id=id_,
                name=agent_name_of(known[id_]) if id_ in known else DELETED_AGENT,
                avatar=faces.get(id_),
            )
            for id_ in ids
        ]

    @router.delete("/{agent_id}", status_code=204)
    async def stop(connection_id: uuid.UUID, agent_id: str, caller: User) -> Response:  # pyright: ignore[reportUnusedFunction]
        person = caller.person
        async with runtime.sessionmaker.begin() as db:
            principal = await caller.principal(db)
            key = consents.private_key(
                tenant_id=person.tenant_id, account_id=person.account_id, agent_id=agent_id
            )
            await consents.end_private(db, key, connection_id)
        await record_panel_write(
            runtime.sessionmaker,
            tenant_id=person.tenant_id,
            platform=principal.platform,
            platform_user_id=principal.external_id,
            op="connection_change",
            outcome="allowed",
            reason="stop_agent:done",
        )
        return Response(status_code=204)

    return router
