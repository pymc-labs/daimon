"""Publishing a workflow is its publisher's yes for the connections its steps name, and only
those (A4): an accepted request is the requester's, a new version asks again."""

from __future__ import annotations

import uuid
from typing import Any

from daimon.core._models import Workflow
from daimon.core.connections import standing
from daimon.core.stores import connection_consents
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores import workflows as workflows_store
from daimon.core.stores.accounts import get_account
from daimon.core.stores.tenants import get_tenant
from daimon.core.workflows import service
from daimon.core.workflows.access import Who
from daimon.testing.factories import make_account, make_platform_principal
from daimon.testing.ma_models import ma_agent
from daimon.testing.shared_connections import FakeServer, SharedConnection, share_connection, tool
from daimon.testing.workflows import NOW, World, make_world
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

AGENT = "agent_01Helper"
TOOLS = [tool("search", reads=True, q="string")]
FINISH = {"f": {"kind": "finish"}}


def _flow(*tools: str) -> dict[str, Any]:
    nodes: dict[str, Any] = {}
    for i, name in enumerate(tools):
        nodes[f"a{i}"] = {
            "kind": "action",
            "tool": name,
            "args": {"q": "x"},
            "next": f"a{i + 1}" if i + 1 < len(tools) else "f",
        }
    return nodes | FINISH


async def _scene(
    db_session: AsyncSession, *tools: str
) -> tuple[World, service.Env, dict[str, SharedConnection]]:
    world = await make_world(
        db_session, _flow(*tools), "a0", spec_fields={"defaults": {"agent": "helper"}}
    )
    await world.grant_all()
    async with world.sm.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        await make_platform_principal(
            session, platform="discord", external_id="u1", tenant=tenant,
            account=await get_account(session, world.owner),
        )  # fmt: skip
    shared = {
        name: await share_connection(
            world.sm,
            world.settings,
            tenant_id=world.tenant_id,
            server=FakeServer(TOOLS),
            name=name,
            url=f"https://{name}.example.com/mcp",
            changes="allowed",
        )  # fmt: skip
        for name in ("docs", "wiki")
    }

    async def agents() -> list[Any]:
        return [ma_agent(id=AGENT, name="helper", tenant_id=world.tenant_id)]

    env = service.Env(
        world.sm, world.settings, Who(world.tenant_id, world.owner, admin=True), NOW, agents=agents
    )
    return world, env, shared


async def _yeses(world: World) -> set[tuple[uuid.UUID, uuid.UUID | None, str]]:
    async with world.sm() as session:
        rows = await connection_consents.list_for_place(
            session, kind="workflow", place_id=str(world.workflow_id)
        )
    return {(r.account_id, r.connection_id, r.agent_id) for r in rows}


async def _set_draft(world: World, nodes: dict[str, Any], start: str) -> None:
    async with world.sm.begin() as session:
        flow = await workflows_store.get_workflow(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id
        )
        assert flow is not None
        await session.execute(
            update(Workflow)
            .where(Workflow.id == world.workflow_id)
            .values(draft_spec={**flow.draft_spec, "nodes": nodes, "start": start})
        )


async def test_publishing_is_the_yes_for_the_connections_it_names_and_no_other(
    db_session: AsyncSession,
) -> None:
    world, env, shared = await _scene(db_session, "docs/search")

    await service.publish(env, world.workflow_id, "n")

    docs = shared["docs"].conn.id
    assert await _yeses(world) == {(world.owner, docs, AGENT)}, "docs, not wiki"
    async with world.sm() as session:
        shown = await standing.uses(
            session, tenant_id=world.tenant_id, kind="workflow", place_id=str(world.workflow_id)
        )
    assert [(u.name, u.state) for u in shown] == [("Docs", "allowed")]
    async with world.sm() as session:
        others = await standing.uses(
            session, tenant_id=world.tenant_id, kind="workflow", place_id=str(world.workflow_id),
            account_id=uuid.uuid4(),
        )  # fmt: skip
    assert others == [], "another person's page shows none of it"


async def test_a_new_version_asks_again_for_what_it_names_now(db_session: AsyncSession) -> None:
    world, env, shared = await _scene(db_session, "docs/search")
    await service.publish(env, world.workflow_id, "n")

    await _set_draft(world, _flow("wiki/search"), "a0")
    await service.publish(env, world.workflow_id, "n")

    assert await _yeses(world) == {(world.owner, shared["wiki"].conn.id, AGENT)}


async def test_a_workflow_that_names_no_connection_gets_no_yes(db_session: AsyncSession) -> None:
    world, env, _ = await _scene(db_session, "docs/search")
    await _set_draft(world, FINISH, "f")

    await service.publish(env, world.workflow_id, "n")

    assert await _yeses(world) == set()


async def test_an_accepted_request_is_the_yes_of_the_person_who_asked(
    db_session: AsyncSession,
) -> None:
    world, env, shared = await _scene(db_session, "docs/search")
    async with world.sm.begin() as session:
        tenant = await get_tenant(session, world.tenant_id)
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id="u2", tenant=tenant, account=account
        )
        asker = account.id
    draft = await service.get_draft(env, world.workflow_id)
    async with world.sm.begin() as session:
        request = await publish_requests.open_request(
            session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, revision=1,
            spec=draft.spec, note="", grants=[], requested_by=asker,
        )  # fmt: skip

    await service.decide_publish_request(env, request.id, approve=True, comment=None)

    assert await _yeses(world) == {(asker, shared["docs"].conn.id, AGENT)}, (
        "the person who asked, not the admin who pressed"
    )
