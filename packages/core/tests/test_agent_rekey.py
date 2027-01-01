"""Moving an agent's rows to its converted twin, and converting a Daimon record back to Claude."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import agent_convert
from daimon.core._models import (
    AgentChannelMemoryStore,
    AgentMemoryStore,
    AgentPersonalMemoryStore,
    ConnectionConsent,
    ConnectionRunAsk,
    GitHubPersonSwitch,
    SelfHostedMemoryStore,
    ThreadLease,
    WriteProof,
)
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_convert import convert_agent_to_anthropic, convert_agent_to_daimon
from daimon.core.agent_editing import AgentActor, AgentEditDeps, AgentEditError
from daimon.core.agent_ownership import record_agent_creator
from daimon.core.anthropic_guard import AnthropicUnconfigured
from daimon.core.authz import Subject, Surface
from daimon.core.backend_refusals import switch_back_to_claude
from daimon.core.channel_backend import BackendActor, load_backend_agent
from daimon.core.defaults.metadata import MA_METADATA_KEY_CONVERTED_FROM
from daimon.core.errors import UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mux_backend import resource_scope
from daimon.core.ops_events import OpsEvent, record_of
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.stores import (
    agent_owners,
    connection_consents,
    connection_run_asks,
    connections,
    ops_events,
    routines,
    thread_sessions,
    web_workspace_settings,
)
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.agent_rekey import (
    KEPT,
    REKEYED,
    agent_id_columns,
    open_agent_work,
    rekey_agent,
)
from daimon.core.stores.connection_consents import ConsentKey
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.stores.selfhosted_resources import SelfHostedAgents
from daimon.core.stores.thread_models import (
    delete_consents_for_agent,
    get_thread_model_agent,
    set_thread_model,
)
from daimon.core.thread_models import apply_thread_model
from daimon.core.turn.binding_origin import binding_origin
from daimon.core.turn.continuity_decision import ContinuityDecision
from daimon.core.turn.persistence import BindingSuperseded, TurnPersistence
from daimon.core.who_answers import Origin
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_routine,
    make_task_continuation,
    make_tenant,
    make_thread_session,
)
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import ChannelRef, Scope, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.errors import ProviderError
from mux.state.lease import Slot
from mux.state.store import previous_refs, released_successor
from mux.testing.drivers.anthropic.ma import FakeMAState, build_fake_anthropic, make_fake_ma_handler
from sqlalchemy import insert, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .factories.write_proofs import proof_values

_ADMIN = Subject(is_admin=True)


@pytest.fixture(autouse=True)
def openai_key(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in DEFAULT_KEY_ENV.values():
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv(DEFAULT_KEY_ENV["openai"], "test-key")


@asynccontextmanager
async def _no_lock(*_args: object, **_kwargs: object) -> AsyncIterator[None]:
    # Test sessions share one connection, so the lock's rollback on a simulated
    # crash would undo the committed writes a real crash leaves behind.
    yield


class _FakeMA:
    """Agent CRUD with archive and a count of creates."""

    def __init__(self) -> None:
        self.state = FakeMAState()
        self.creates = 0
        self._crud = make_fake_ma_handler(self.state)

    def seed(self, agent_id: str, name: str, tenant_id: uuid.UUID) -> None:
        agent = ma_agent(id=agent_id, name=name, tenant_id=tenant_id, system="Analyse.")
        self.state.agents[agent_id] = agent.model_dump(mode="json")

    def live(self) -> list[dict[str, object]]:
        return [a for a in self.state.agents.values() if a.get("archived_at") is None]

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET" and path == "/v1/agents":
            archived = request.url.params.get("include_archived") == "true"
            data = list(self.state.agents.values()) if archived else self.live()
            return httpx.Response(200, json={"data": data, "has_more": False})
        if request.method == "POST" and path.endswith("/archive"):
            agent = self.state.agents[path.split("/")[3]]
            agent["archived_at"] = "2026-11-10T00:00:00Z"
            return httpx.Response(200, json=agent)
        if request.method == "POST" and path == "/v1/agents":
            self.creates += 1
        return self._crud(request)

    def client(self) -> AsyncAnthropic:
        return build_fake_anthropic(self.handle)


def test_every_agent_id_column_is_moved_or_kept_on_purpose() -> None:
    """Contract: each agent-id column in the schema is re-keyed or kept with a reason."""
    columns = agent_id_columns()
    assert not REKEYED & KEPT.keys(), f"listed twice: {REKEYED & KEPT.keys()}"
    assert columns - REKEYED - KEPT.keys() == set(), "new agent-id columns need a decision"
    assert (REKEYED | KEPT.keys()) - columns == set(), "listed columns must exist"
    assert all(KEPT.values()), "every kept column says why"


async def test_conversion_moves_live_and_released_binding_responders(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session)
    store = PostgresStateStore(db_session_factory)
    channel = ChannelRef(tenant_id=str(tenant.id), platform="discord", channel_id="room")
    slots: list[Slot] = []
    for thread_id in ("live", "released"):
        thread = ThreadRef(channel=channel, thread_id=thread_id)
        slot = Slot(thread=thread, account_id="account")
        slots.append(slot)
        binding = ProviderBinding(
            id=f"binding-{thread_id}",
            thread=thread,
            provider="openai",
            profile="openai.persistent_workspace",
            native_refs={"session": f"session-{thread_id}", "answers": "agent-old"},
            generation=1,
            config_revision=1,
            legacy_account_id="account",
        )
        await store.put_binding(binding, expected_generation=0)
        if thread_id == "released":
            await store.put_binding(
                released_successor(binding), expected_generation=binding.generation
            )

    waiting_on = await store.get_binding(slots[0])
    assert waiting_on is not None
    async with db_session_factory.begin() as session:
        moved = await rekey_agent(
            session, tenant_id=tenant.id, old_id="agent-old", new_id="agent-new"
        )
    assert moved == 2
    live = await store.get_binding(slots[0])
    released = await store.get_binding(slots[1], include_released=True)
    assert live is not None and live.native_refs["answers"] == "agent-new"
    assert released is not None and released.native_refs["previous.answers"] == "agent-new"
    decision = ContinuityDecision("space", True)
    assert decision.permits(
        live,
        await binding_origin(live),
        Origin("agent-new", None),
    ), "a converted agent may continue its live binding"
    prior = released.model_copy(update={"native_refs": previous_refs(released)})
    assert decision.permits(
        prior,
        await binding_origin(prior),
        Origin("agent-new", None),
    ), "a converted agent may adopt its released binding"
    waiter = TurnPersistence(
        store,
        waiting_on,
        Scope(
            tenant_id=str(tenant.id),
            account_id="account",
            principal_id="daimon",
            authorization_id="test",
        ),
        operation_key="waiting-turn",
    )
    with pytest.raises(BindingSuperseded):
        await waiter._check_binding(queued=True)  # pyright: ignore[reportPrivateUsage]


async def test_person_access_epoch_follows_the_rekeyed_agent(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-old")
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-new")
    started = datetime.now(UTC)
    db_session.add(GitHubPersonSwitch(tenant_id=tenant.id, agent_id=old, on_since=started))
    await db_session.flush()
    await rekey_agent(db_session, tenant_id=tenant.id, old_id="agent-old", new_id="agent-new")
    assert await db_session.get(GitHubPersonSwitch, (tenant.id, old)) is None
    moved = await db_session.get(GitHubPersonSwitch, (tenant.id, new))
    assert moved is not None and moved.on_since == started


async def test_rekey_moves_only_this_agent_and_is_repeatable(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Owner, routine and thread follow the agent; another agent's rows stay put."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    mine = await make_routine(db_session, tenant=tenant, agent_id="agent_old")
    other = await make_routine(db_session, tenant=tenant, agent_id="agent_other")
    thread = await make_thread_session(db_session, tenant=tenant, ma_agent_id="agent_old")
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_old")
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="dm_x")
    hosted = uuid.UUID(int=42)
    keys = {"tenant_id": tenant.id, "agent_id": old}
    db_session.add_all(
        [
            AgentMemoryStore(memory_store_id="shared", **keys),
            AgentChannelMemoryStore(
                platform="discord", channel_id="room", memory_store_id="room", **keys
            ),
            AgentPersonalMemoryStore(account_id=account.id, memory_store_id="personal", **keys),
            SelfHostedMemoryStore(id=hosted, scope="shared", **keys),
        ]
    )
    await db_session.commit()
    await record_agent_creator(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_old"),
        account_id=account.id,
    )

    async with db_session_factory() as session, session.begin():
        moved = await rekey_agent(session, tenant_id=tenant.id, old_id="agent_old", new_id="dm_x")
    async with db_session_factory() as session, session.begin():
        again = await rekey_agent(session, tenant_id=tenant.id, old_id="agent_old", new_id="dm_x")

    assert moved >= 3, f"owner, routine and thread move: {moved}"
    assert again == 0, "a re-run moves nothing"
    async with db_session_factory() as session:
        moved_routine = await routines.get_routine(session, mine.id, tenant_id=tenant.id)
        kept_routine = await routines.get_routine(session, other.id, tenant_id=tenant.id)
        moved_thread = await thread_sessions.get_thread_session_by_id(session, id=thread.id)
        owner = await agent_owners.owner_of(
            session, tenant.id, derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="dm_x")
        )
        shared = await session.get(AgentMemoryStore, (tenant.id, new))
        room = await session.get(AgentChannelMemoryStore, (tenant.id, new, "discord", "room"))
        personal = await session.get(AgentPersonalMemoryStore, (tenant.id, new, account.id))
        store = await session.get(SelfHostedMemoryStore, hosted)
        assert shared is not None and shared.memory_store_id == "shared"
        assert room is not None and room.memory_store_id == "room"
        assert personal is not None and personal.memory_store_id == "personal"
        assert store is not None and store.agent_id == new and store.archived_at is None
        assert await session.get(AgentMemoryStore, (tenant.id, old)) is None
        assert (
            await session.get(AgentChannelMemoryStore, (tenant.id, old, "discord", "room")) is None
        )
        assert await session.get(AgentPersonalMemoryStore, (tenant.id, old, account.id)) is None
    assert moved_routine is not None and moved_routine.agent_id == "dm_x", "routine follows"
    assert kept_routine is not None and kept_routine.agent_id == "agent_other", "other stays"
    assert moved_thread is not None and moved_thread.ma_agent_id == "dm_x", "thread follows"
    assert owner == account.id, "owner follows"


async def test_a_non_memory_overlap_still_fails_the_move(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session)
    started = datetime(2026, 1, 1, tzinfo=UTC)
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-old")
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent-new")
    db_session.add_all(
        [
            GitHubPersonSwitch(tenant_id=tenant.id, agent_id=old, on_since=started),
            GitHubPersonSwitch(tenant_id=tenant.id, agent_id=new, on_since=started),
        ]
    )
    await db_session.flush()
    with pytest.raises(IntegrityError, match="github_person_switch"):
        async with db_session.begin_nested():
            await rekey_agent(
                db_session, tenant_id=tenant.id, old_id="agent-old", new_id="agent-new"
            )


async def test_what_the_move_kept_and_what_a_run_asked_follow_the_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    person = await make_account(db_session, tenant=tenant)
    docs = await connections.create_connection(
        db_session, tenant_id=tenant.id, key="docs", name="Docs",
        url="https://docs.example.com/mcp", sign_in="none", signed_server=None, added_by=None,
    )  # fmt: skip
    for agent_id in ("agent_old", "agent_other"):
        await connection_consents.allow(
            db_session, ConsentKey(tenant.id, person.id, agent_id, "discord", "c-1"), docs.id
        )
    await connection_run_asks.open_ask(
        db_session, tenant_id=tenant.id, account_id=person.id, agent_id="agent_old",
        kind="routine", place_id="routine-1", connection_id=docs.id,
    )  # fmt: skip
    await db_session.commit()

    async with db_session_factory() as session, session.begin():
        await rekey_agent(session, tenant_id=tenant.id, old_id="agent_old", new_id="dm_x")

    async with db_session_factory() as session:
        held = set(await session.scalars(select(ConnectionConsent.agent_id)))
        asked = set(await session.scalars(select(ConnectionRunAsk.agent_id)))
    assert (held, asked) == ({"dm_x", "agent_other"}, {"dm_x"})


async def test_an_agent_chat_follows_the_agent_on_what_it_started(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A conversation follows the moved agent, keeping the revision it started on, so a
    continue answers that the agent changed."""
    from daimon.core.stores import agent_chat_conversations as conversations

    account = await make_account(db_session)
    await db_session.commit()
    async with db_session_factory.begin() as session:
        row = await conversations.create(
            session,
            conversation_id=uuid.uuid4(),
            tenant_id=account.tenant_id,
            account_id=account.id,
            external_user_id="ann",
            agent_id="agent_old",
            agent_name="helper",
            platform="discord",
            channel_id="c",
            surface="agent_chat",
            personal_memory=False,
            billing_exempt=None,
            agent_revision="gemini.inline_reuse|agent_old|1|d",
            title=None,
            now=datetime.now(UTC),
        )
        await rekey_agent(session, tenant_id=account.tenant_id, old_id="agent_old", new_id="dm_x")
    async with db_session_factory() as session:
        moved = await conversations.get(
            session, tenant_id=account.tenant_id, conversation_id=row.id
        )
    assert moved is not None and moved.agent_id == "dm_x", "the new key lists it"
    assert moved.agent_revision == row.agent_revision, "what it started on"


async def test_rekey_keeps_original_signed_approval(db_session: AsyncSession) -> None:
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="requester"
    )
    table = WriteProof.__table__
    old_id = "agent_old"
    proof = proof_values(principal.tenant_id, principal.account_id, principal.id) | {
        "agent_id": derive_agent_uuid(tenant_id=principal.tenant_id, ma_agent_id=old_id),
    }
    await db_session.execute(insert(table).values(proof))
    await rekey_agent(db_session, tenant_id=principal.tenant_id, old_id=old_id, new_id="dm_new")
    assert (await db_session.execute(select(table))).mappings().one() == proof


async def test_a_resolved_issue_of_the_agent_stays_resolved_after_the_move(
    db_session_factory: async_sessionmaker[AsyncSession], db_session: AsyncSession
) -> None:
    """An issue's fingerprint hashes the agent id, so it follows the new key with its state."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    now = datetime.now(UTC)
    old = record_of(
        OpsEvent("turn.failed", tenant.id, reason="upstream", agent_id="agent_old"), at=now
    )
    other = record_of(
        OpsEvent("turn.failed", tenant.id, reason="upstream", agent_id="agent_other"), at=now
    )
    async with db_session_factory() as session, session.begin():
        await ops_events.record_ops_events(session, tenant_id=tenant.id, events=[old, other])
        await ops_events.set_issue_state(
            session,
            tenant_id=tenant.id,
            fingerprint=old.fingerprint,
            state="resolved",
            by_account_id=None,
            at=now,
        )

    async with db_session_factory() as session, session.begin():
        await rekey_agent(session, tenant_id=tenant.id, old_id="agent_old", new_id="dm_x")

    after = record_of(
        OpsEvent("turn.failed", tenant.id, reason="upstream", agent_id="dm_x"), at=now
    )
    async with db_session_factory() as session:
        groups = {
            g.fingerprint: g
            for g in await ops_events.list_issue_groups(
                session, tenant_id=tenant.id, since=datetime.min.replace(tzinfo=UTC)
            )
        }
    assert set(groups) == {after.fingerprint, other.fingerprint}, "the old key's issue moved"
    followed = groups[after.fingerprint].state
    assert followed is not None and followed.state == "resolved", "its resolved state followed"
    assert groups[other.fingerprint].state is None, "another agent's issue is untouched"


async def test_a_move_when_the_old_agent_had_thread_consents_then_drops_them(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Consents stay keyed by the archived old id, so the move drops them: none is orphaned."""
    from daimon.core._models import ThreadModelConsent

    tenant = await make_tenant(db_session)
    for ma_id in ("agent_old", "agent_other"):
        db_session.add(
            ThreadModelConsent(
                tenant_id=tenant.id,
                platform="slack",
                thread_id="t",
                agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=ma_id),
                revision={},
                digest="d",
            )
        )
    await db_session.commit()

    await agent_convert._move_rows(  # pyright: ignore[reportPrivateUsage]
        db_session_factory, tenant_id=tenant.id, name="analyst", old_id="agent_old", new_id="dm_x"
    )

    async with db_session_factory() as session:
        left = set(await session.scalars(select(ThreadModelConsent.agent_id)))
    other = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_other")
    assert left == {other}, "the old agent's consents go; another agent's stay"


async def test_a_deleted_agents_model_pick_keeps_its_owner_and_does_not_notify_another(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_old")
    key = {"tenant_id": tenant.id, "platform": "discord", "thread_id": "thread"}
    await set_thread_model(db_session, **key, model="gpt-6-luna", provider="openai", agent_id=old)
    await delete_consents_for_agent(db_session, agent_id=old)
    assert await get_thread_model_agent(db_session, **key) == old
    other = await apply_thread_model(
        db_session,
        agent=ma_agent(id="agent_other", name="other", model="claude-sonnet-5-5"),
        tenant_id=tenant.id,
        platform="discord",
        conversation_id="thread",
        anthropic_backend=True,
    )
    assert not other.fell_back and other.model_override is None


async def test_a_converted_agents_model_pick_moves_with_its_id(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    old = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_old")
    new = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_new")
    key = {"tenant_id": tenant.id, "platform": "discord", "thread_id": "thread"}
    await set_thread_model(db_session, **key, model="claude-haiku-5-5", agent_id=old)
    await rekey_agent(db_session, tenant_id=tenant.id, old_id="agent_old", new_id="agent_new")
    await delete_consents_for_agent(db_session, agent_id=old)
    assert await get_thread_model_agent(db_session, **key) == new
    applied = await apply_thread_model(
        db_session,
        agent=ma_agent(id="agent_new", name="new", model="claude-sonnet-5-5"),
        tenant_id=tenant.id,
        platform="discord",
        conversation_id="thread",
        anthropic_backend=True,
    )
    assert applied.model_override == "claude-haiku-5-5" and not applied.fell_back


async def test_conversion_moves_the_web_default_to_the_new_agent_id(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)
    record = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    async with db_session_factory.begin() as session:
        await web_workspace_settings.save_settings(
            session, tenant_id=tenant.id, default_agent=record.agent.id, now=datetime.now(UTC)
        )
    # A previous conversion attempt already created the destination at the provider.
    fake.state.agents["agent_converted"] = ma_agent(
        id="agent_converted",
        name="analyst",
        tenant_id=tenant.id,
        metadata={MA_METADATA_KEY_CONVERTED_FROM: record.agent.id},
    ).model_dump(mode="json")

    converted = await convert_agent_to_anthropic(
        fake.client(),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=_ADMIN,
        public_url=None,
    )

    assert converted.agent.id == "agent_converted"
    async with db_session_factory() as session:
        chosen = await web_workspace_settings.get_settings(session, tenant_id=tenant.id)
    assert chosen.default_agent == "agent_converted"


async def test_round_trip_keeps_name_owner_threads_routines_and_rules(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Claude to Daimon and back: one live agent under the name, with everything it had."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(agent_rules={"analyst": AgentRule(invoker_role_ids=("111",))}),
    )
    routine = await make_routine(db_session, tenant=tenant, agent_id="agent_ma1")
    thread = await make_thread_session(db_session, tenant=tenant, ma_agent_id="agent_ma1")
    await db_session.commit()
    await record_agent_creator(
        db_session_factory,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_ma1"),
        account_id=account.id,
    )
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)

    record = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    back = await convert_agent_to_anthropic(
        fake.client(),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=_ADMIN,
        public_url=None,
    )

    final = back.agent.id
    assert not final.startswith("dm_"), f"the agent is on Claude again: {final}"
    assert [a["id"] for a in fake.live()] == [final], "one live Claude agent"
    assert back.agent.name == "analyst", "the name carries"
    assert back.agent.metadata[MA_METADATA_KEY_CONVERTED_FROM] == record.agent.id, "marked"
    with pytest.raises(ProviderError):
        await SelfHostedAgents(db_session_factory).resolve(
            resource_scope(tenant_id=str(tenant.id)), "analyst"
        )
    async with db_session_factory() as session:
        moved_routine = await routines.get_routine(session, routine.id, tenant_id=tenant.id)
        moved_thread = await thread_sessions.get_thread_session_by_id(session, id=thread.id)
        owner = await agent_owners.owner_of(
            session, tenant.id, derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=final)
        )
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert moved_routine is not None and moved_routine.agent_id == final, "routine carries"
    assert moved_thread is not None and moved_thread.ma_agent_id == final, "thread carries"
    assert owner == account.id, "owner carries"
    assert "analyst" in policy.agent_rules, "the name's rule survives"


@pytest.mark.parametrize("surface", ["web", "chat app", "command line"])
async def test_switching_back_leaves_a_record_that_took_the_name_since(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], surface: str
) -> None:
    """The record that was read for the press is replaced before the conversion holds the name."""
    tenant = await make_tenant(db_session)
    account = (await make_account(db_session, tenant=tenant)).id
    await db_session.commit()
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)
    first = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    read = await load_backend_agent(
        fake.client(),
        db_session_factory,
        tenant_id=tenant.id,
        agent_name="analyst",
        actual_agent=first.agent if surface == "web" else None,
    )
    agents, scope = (
        SelfHostedAgents(db_session_factory),
        resource_scope(tenant_id=str(tenant.id), account_id=str(account)),
    )
    old = await agents.resolve(scope, "analyst")
    await agents.archive(scope, old.ref, key="replace")
    fake.seed("agent_ma2", "analyst", tenant.id)
    second = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    assert second.agent.id != first.agent.id
    made = fake.creates

    if surface == "command line":
        moved = await convert_agent_to_anthropic(
            fake.client(),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst",
            expected_record_id=None,
            subject=_ADMIN,
            public_url=None,
        )
        assert moved.agent.metadata[MA_METADATA_KEY_CONVERTED_FROM] == second.agent.id
        return
    with pytest.raises(AgentEditError) as refused:
        await switch_back_to_claude(
            db_session_factory,
            read,
            tenant_id=tenant.id,
            platform="web" if surface == "web" else "discord",
            channel_id="room",
            actor=AgentActor(
                tenant_id=tenant.id,
                account_id=account,
                subject=_ADMIN,
                surface=Surface.WEB if surface == "web" else Surface.CHANNEL,
            ),
            backend_actor=BackendActor(tenant_id=tenant.id, account_id=account, subject=_ADMIN),
            edit=AgentEditDeps(
                client=fake.client(),
                session_factory=db_session_factory,
                public_url=None,
                settings=None,
            ),
            backends=None,
        )
    assert str(refused.value) == "This changed since you looked. Try again."
    assert (await agents.resolve(scope, "analyst")).ref.id == second.agent.id, "untouched"
    assert (fake.creates, fake.live()) == (made, []), "nothing was made at Claude"


async def test_rerun_after_a_crash_makes_one_claude_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A crash after the create and before the move: the re-run adopts the marked agent."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)
    await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    real = agent_convert.rekey_agent

    async def crash(*_args: object, **_kwargs: object) -> int:
        raise RuntimeError("crash")

    monkeypatch.setattr(agent_convert, "agent_name_lock", _no_lock)
    monkeypatch.setattr(agent_convert, "rekey_agent", crash)
    with pytest.raises(RuntimeError):
        await convert_agent_to_anthropic(
            fake.client(),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst",
            subject=_ADMIN,
            public_url=None,
        )
    monkeypatch.setattr(agent_convert, "rekey_agent", real)
    await convert_agent_to_anthropic(
        fake.client(),
        db_session_factory,
        tenant_id=tenant.id,
        name="analyst",
        subject=_ADMIN,
        public_url=None,
    )

    assert fake.creates == 1, f"exactly one Claude agent is created: {fake.creates}"
    assert len(fake.live()) == 1, "one live agent under the name"


async def test_pending_wake_blocks_the_move(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A queued wake for the record refuses the conversion before any Claude call."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)
    record = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )
    await make_task_continuation(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="1",
        thread_id="2",
        requester_account_id=account.id,
        requester_external_user_id="3",
        target_ma_agent_id=record.agent.id,
        target_name="analyst",
        reason="timer",
        idempotency_key=uuid.uuid4(),
    )
    await db_session.commit()

    with pytest.raises(UserFacingError, match="still working"):
        await convert_agent_to_anthropic(
            fake.client(),
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst",
            subject=_ADMIN,
            public_url=None,
        )
    assert fake.creates == 0, "nothing is created while work is open"


@pytest.mark.parametrize("held", [False, True])
async def test_a_running_reply_blocks_the_move(db_session: AsyncSession, held: bool) -> None:
    """A held, unexpired lease on the agent's live thread is open work (B-LB1)."""
    import datetime as dt

    tenant = await make_tenant(db_session)
    thread = await make_thread_session(db_session, tenant=tenant, ma_agent_id="agent_old")
    now = dt.datetime.now(dt.UTC)
    lease = {
        "slot": {"tenant_id": str(tenant.id), "thread_id": thread.thread_id},
        "holder": "worker-1",
        "turn_id": "turn-1",
        "fence": 1,
        "acquired_at": now.isoformat(),
        "expires_at": (now + dt.timedelta(minutes=5 if held else -5)).isoformat(),
    }
    db_session.add(
        ThreadLease(
            tenant_id=tenant.id,
            platform=thread.platform,
            channel_id="c1",
            thread_id=thread.thread_id,
            last_fence=1,
            active=lease,
        )
    )
    await db_session.flush()

    open_work = await open_agent_work(db_session, tenant_id=tenant.id, agent_id="agent_old")

    assert open_work == (1 if held else 0), f"only a live lease is open work: {open_work}"


async def test_keyless_install_refuses_the_move(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """With no Anthropic key there is nowhere to move to."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    with pytest.raises(AnthropicUnconfigured):
        await convert_agent_to_anthropic(
            None,
            db_session_factory,
            tenant_id=tenant.id,
            name="analyst",
            subject=_ADMIN,
            public_url=None,
        )


async def test_rerun_to_daimon_after_a_crash_replays_the_record(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The record's create carries a receipt key, so a re-run reuses it."""
    tenant = await make_tenant(db_session)
    await db_session.commit()
    fake = _FakeMA()
    fake.seed("agent_ma1", "analyst", tenant.id)
    real = agent_convert.rekey_agent
    monkeypatch.setattr(agent_convert, "agent_name_lock", _no_lock)

    async def crash(*_args: object, **_kwargs: object) -> int:
        raise RuntimeError("crash")

    monkeypatch.setattr(agent_convert, "rekey_agent", crash)
    with pytest.raises(RuntimeError):
        await convert_agent_to_daimon(
            fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
        )
    first = await SelfHostedAgents(db_session_factory).resolve(
        resource_scope(tenant_id=str(tenant.id)), "analyst"
    )
    monkeypatch.setattr(agent_convert, "rekey_agent", real)
    converted = await convert_agent_to_daimon(
        fake.client(), db_session_factory, tenant_id=tenant.id, name="analyst", subject=_ADMIN
    )

    assert converted.agent.id == first.ref.id, "the re-run reuses the first record"
    assert fake.live() == [], "the Claude twin is archived once the move finishes"
