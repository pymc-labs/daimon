"""A self-hosted agent in shared threads, hand-overs and follow-up wakes, as OpenAI's.

A shared thread runs an agent's own copy as the thread's owner (`shares_agent_threads`)
while each asker's credential stays their own (`caller_scope`). A hand-over and a wake
read Daimon's own agents only, never Anthropic, and never another tenant's agent.
"""

from __future__ import annotations

import inspect
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import jwt
import pytest
from anthropic import AsyncAnthropic
from daimon.core.anthropic_guard import anthropic_disabled
from daimon.core.channel_backend import channel_ref, set_channel_backend
from daimon.core.continuity.continuation import ContinuationRequest
from daimon.core.continuity.dispatch import dispatch_pending_continuations
from daimon.core.continuity.wakes import enqueue_wake
from daimon.core.ma_metadata_keys import MA_METADATA_KEY_NAME, MA_METADATA_KEY_TENANT
from daimon.core.mux_backend import owner_turn_scope, resource_scope
from daimon.core.native_admins import AdminCaller
from daimon.core.scope import DeploymentDefault
from daimon.core.shared_threads import shared_owner
from daimon.core.stores import mux_state
from daimon.core.stores.domain import TaskContinuationRow
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.task_continuations import get_continuation
from daimon.core.stores.thread_agent_bindings import create_binding, get_binding
from daimon.core.thread_handoff import switch_thread_on_request
from daimon.core.turn.runtime_manifest import caller_scope
from daimon.core.turn.runtimes import shares_agent_threads
from daimon.core.turn.selfhosted_deployment import build_selfhosted_runtime
from daimon.core.turn.selfhosted_tools import mint_turn_mcp_authorization
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_models import ma_agent
from mux.contracts.config import BackendConfig
from mux.contracts.ids import ModelRef, Provider, ResourceRef, ThreadRef
from mux.contracts.resources import AgentSpec, ProviderBinding
from mux.errors import ScopeViolation
from mux.state.lease import Slot
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

SECRET = b"s" * 32


class NoAnthropic:
    def __getattribute__(self, name: str) -> object:
        raise AssertionError(f"a self-hosted thread reached Anthropic.{name}")


def test_selfhosted_runs_an_agents_own_copy_in_a_shared_thread_as_openai_does() -> None:
    assert shares_agent_threads("selfhosted.loop") is shares_agent_threads(
        "openai.persistent_workspace"
    )
    assert shares_agent_threads("selfhosted.loop")
    # The reply credential is the asker's, from the helper OpenAI's copy mints with.
    assert "scope=caller_scope(request)" in inspect.getsource(build_selfhosted_runtime)


async def test_each_asker_in_a_shared_thread_gets_only_their_own_credential(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory() as db, db.begin():
        tenant = await make_tenant(db, platform="slack")
        alice = await make_account(db, tenant=tenant)
        bob = await make_account(db, tenant=tenant)
    tenant_scope = resource_scope(tenant_id=str(tenant.id))
    agent = await _agent(db_session_factory, tenant.id, alice.id, "helper", "selfhosted")
    channel = channel_ref(tenant.id, "slack", "channel")
    owner = shared_owner(Slot(thread=ThreadRef(channel=channel, thread_id="thread")))
    owned = owner_turn_scope(tenant_scope.model_copy(update={"principal_id": "asker"}), str(owner))
    subjects: list[str] = []
    for asker in (alice.id, bob.id):
        # An agent's own copy arrives in the owner's scope (`prepare`).
        request = SimpleNamespace(scope=owned, admission=SimpleNamespace(account_id=asker))
        minted = await mint_turn_mcp_authorization(
            db_session_factory,
            scope=caller_scope(cast("object", request)),  # pyright: ignore[reportArgumentType]
            agent=agent,
            agents=SelfHostedAgents(db_session_factory),
            secret=SECRET,
            deadline_s=300,
            requester_account_id=asker,
        )
        token = minted.header.get_secret_value().removeprefix("Bearer ")
        claims = jwt.decode(token, SECRET, algorithms=["HS256"], options={"verify_aud": False})
        subjects.append(str(claims["sub"]))
    # Nobody's reply runs on another asker's identity, nor on the thread owner's.
    assert subjects == [str(alice.id), str(bob.id)]
    with pytest.raises(ScopeViolation):
        await mint_turn_mcp_authorization(
            db_session_factory,
            scope=owned,
            agent=agent,
            agents=SelfHostedAgents(db_session_factory),
            secret=SECRET,
            deadline_s=300,
        )


async def _selfhosted_thread(db: AsyncSession, *, retained: str) -> tuple[UUID, UUID]:
    """A tenant's thread kept on `retained`, answered by `original`; its tenant and caller."""
    tenant = await make_tenant(db, platform="slack")
    account = await make_account(db, tenant=tenant)
    await make_platform_principal(
        db, tenant=tenant, account=account, platform="slack", external_id="caller"
    )
    channel = channel_ref(tenant.id, "slack", "channel")
    config = (
        BackendConfig(backend="selfhosted", profile="selfhosted.loop", model="gpt-6-luna")
        if retained == "selfhosted"
        else BackendConfig()
    )
    revision = await set_channel_backend(db, channel, config)
    binding = ProviderBinding(
        id="retained",
        thread=ThreadRef(channel=channel, thread_id="thread"),
        provider=revision.backend,
        profile=revision.profile,
        native_refs={},
        generation=1,
        config_revision=revision.local,
        legacy_account_id=str(account.id),
    )
    await mux_state.put_binding(db, binding, expected_generation=0)
    await create_binding(
        db,
        tenant_id=tenant.id,
        platform="slack",
        parent_channel_id="channel",
        thread_id="thread",
        responder_ma_agent_id="sh_agent_original",
        responder_name="original",
        creator_account_id=account.id,
        kind="handoff",
    )
    return tenant.id, account.id


async def _agent(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: UUID,
    account_id: UUID,
    name: str,
    provider: Provider,
) -> ResourceRef:
    """A tenant's agent as Daimon saves one: its tenant and name in its metadata."""
    scope = resource_scope(tenant_id=str(tenant_id))
    created = await SelfHostedAgents(sessions).create(
        scope.model_copy(update={"account_id": str(account_id)}),
        AgentSpec(
            name=name,
            model=ModelRef(provider=provider, id="gpt-6-luna"),
            metadata={MA_METADATA_KEY_TENANT: str(tenant_id), MA_METADATA_KEY_NAME: name},
        ),
        key=name,
    )
    return created.ref


@pytest.mark.parametrize(
    ("retained", "destination"),
    [
        ("selfhosted", "own"),
        ("selfhosted", "foreign"),
        ("selfhosted", "anthropic"),
        ("anthropic", "own"),
        ("anthropic", "foreign"),
    ],
)
async def test_a_conversation_is_handed_over_to_and_from_a_selfhosted_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    retained: str,
    destination: str,
) -> None:
    """A Daimon agent with no Anthropic call, a Claude agent read where it lives, never
    another tenant's agent."""
    tenant_id, account_id = await _selfhosted_thread(db_session, retained=retained)
    foreign = await make_account(db_session, tenant=await make_tenant(db_session, platform="slack"))
    await db_session.commit()
    client = cast(AsyncAnthropic, NoAnthropic())
    if destination == "anthropic":
        agent_id = "agent_research"
        router = MARouter()
        router.add_agent(ma_agent(id=agent_id, name="research", model="m", tenant_id=tenant_id))
        client = build_fake_anthropic(router.dispatch)
    else:
        agent = await _agent(
            db_session_factory,
            *((tenant_id, account_id) if destination == "own" else (foreign.tenant_id, foreign.id)),
            "research",
            "selfhosted" if retained == "anthropic" else "openai",
        )
        agent_id = agent.id
    outcome = await switch_thread_on_request(
        client,
        db_session_factory,
        tenant_id=tenant_id,
        platform="slack",
        parent_channel_id="channel",
        thread_id="thread",
        ma_agent_id=agent_id,
        caller=AdminCaller(platform_user_id="caller", is_server_admin=True),
        default=DeploymentDefault(agent_name="original"),
        channel="this channel",
        now=datetime.now(UTC),
    )
    assert outcome.switched == (destination != "foreign"), outcome.text
    async with db_session_factory() as session:
        responder = await get_binding(
            session,
            tenant_id=tenant_id,
            platform="slack",
            parent_channel_id="channel",
            thread_id="thread",
        )
    assert responder is not None
    expected = agent_id if outcome.switched else "sh_agent_original"
    assert responder.responder_ma_agent_id == expected
    assert not anthropic_disabled()


@pytest.mark.parametrize("target", ["own", "foreign"])
async def test_a_follow_up_wake_reaches_a_selfhosted_conversation(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    target: str,
) -> None:
    """A Daimon agent's wake in a self-hosted thread runs without Anthropic; another
    tenant's agent is no destination."""
    tenant_id, account_id = await _selfhosted_thread(db_session, retained="selfhosted")
    foreign = await make_account(db_session, tenant=await make_tenant(db_session, platform="slack"))
    await db_session.commit()
    owner = (tenant_id, account_id) if target == "own" else (foreign.tenant_id, foreign.id)
    agent_id = (await _agent(db_session_factory, *owner, "writer", "openai")).id
    assert agent_id.startswith("dm_agent_")
    now = datetime.now(UTC)
    request = ContinuationRequest(
        tenant_id=tenant_id,
        platform="slack",
        parent_channel_id="channel",
        thread_id="thread",
        requester_account_id=account_id,
        requester_external_user_id="caller",
        target_ma_agent_id=agent_id,
        target_name="writer",
        requested_work="Check build",
        reason="timer",
        idempotency_key=uuid4(),
    )
    await enqueue_wake(db_session_factory, request, available_at=now - timedelta(seconds=1))
    seeds: list[str] = []

    async def run(_row: TaskContinuationRow, seed: str) -> None:
        assert anthropic_disabled(), "the wake runs under the self-hosted guard"
        seeds.append(seed)

    await dispatch_pending_continuations(
        db_session_factory,
        cast(AsyncAnthropic, NoAnthropic()),
        tenant_id=tenant_id,
        platform="slack",
        thread_id="thread",
        run_follow_up=run,
        post_notice=AsyncMock(),
        latest_user_message_at=AsyncMock(return_value=None),
        now=lambda: now,
    )
    async with db_session_factory() as session:
        after = await get_continuation(session, idempotency_key=request.idempotency_key)
    assert after is not None
    if target == "own":
        assert after.status == "delivered" and len(seeds) == 1 and "Check build" in seeds[0]
    else:
        assert after.status == "skipped" and after.skip_reason == "skip_target_changed"
        assert not seeds
