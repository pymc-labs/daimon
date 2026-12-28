"""A workspace with an admin, two members and one agent, for the tests that change connections."""

from __future__ import annotations

import uuid
from dataclasses import dataclass, replace
from datetime import UTC, datetime

import pytest
from daimon.core.config import McpIdentitySettings
from daimon.core.connections import deps as connection_deps
from daimon.core.connections.calls import CallDeps
from daimon.core.connections.model import Actor, Deps, Person
from daimon.testing.crypto import make_fernet
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.ma_models import ma_agent
from daimon.testing.workflows import make_settings
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    make_fake_ma_handler,
)
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2030, 1, 1, tzinfo=UTC)
AGENT_ID = "agent_01Helper"


@dataclass
class World:
    deps: Deps
    state: FakeMAState
    tenant_id: uuid.UUID
    admin: Actor
    other_admin: Actor
    member: Actor
    other_member: Actor


@pytest.fixture
async def world(committing_sessionmaker: async_sessionmaker[AsyncSession]) -> World:
    state = FakeMAState()
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        people = [
            Person(tenant.id, (await make_account(session, tenant=tenant)).id, "discord", f"u{n}")
            for n in range(4)
        ]
    agent = ma_agent(id=AGENT_ID, name="helper", tenant_id=tenant.id)
    state.agents[agent.id] = agent.model_dump(mode="json")
    deps = Deps(
        sessions=committing_sessionmaker,
        client=build_fake_anthropic(make_fake_ma_handler(state)),
        fernet=make_fernet(),
        identity=McpIdentitySettings(),
        public_url="https://daimon.example.com/mcp",
        clock=lambda: NOW,
    )
    admin, other_admin, member, other_member = (
        Actor(person, admin=n < 2, team=True) for n, person in enumerate(people)
    )
    return World(deps, state, tenant.id, admin, other_admin, member, other_member)


def calls_of(world: World) -> CallDeps:
    """What a card press needs where a person may have to sign in first."""
    built = connection_deps.build(
        sessions=world.deps.sessions, client=world.deps.client, fernet=world.deps.fernet,
        settings=make_settings(), clock=world.deps.clock,
    )  # fmt: skip
    return replace(built, app_root_url="https://daimon.example.com")
