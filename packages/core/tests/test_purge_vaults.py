"""Deleting an account deletes the vaults Anthropic keeps for it, and nobody else's."""

from __future__ import annotations

import asyncio
import inspect
import re
import uuid

import httpx
import pytest
from anthropic import AsyncAnthropic
from daimon.core import purge
from daimon.core._models import CliPrincipal, PrivacySessionDelete
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.mcp_vault import account_vault_name
from daimon.core.purge import (
    AccountPurgeResult,
    PurgeReport,
    purge_account,
    sweep_privacy_session_deletes,
)
from daimon.core.stores import privacy_session_deletes
from daimon.core.stores.agent_memory_stores import (
    insert_personal_memory_store,
    list_personal_memory_stores_for_account,
)
from daimon.core.turn_hold import TurnHold
from daimon.testing.factories import make_account, make_cli_principal, make_tenant
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.mcp_sign_ins import SignInVaults
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    NotHandled,
    build_fake_anthropic,
    combine_handlers,
    list_response,
    ma_agent,
    make_fake_ma_handler,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

_AGENT = uuid.UUID(int=0xA1)


def _vaults(router: MARouter | None = None) -> SignInVaults:
    vaults = SignInVaults(router)
    vaults.router.add_agent_list()
    return vaults


def _refusal() -> httpx.Response:
    return httpx.Response(403, json={"type": "error"})  # synthetic: the SDK does not retry it


def _named(vaults: SignInVaults) -> set[str]:
    return {vault["display_name"] for vault in vaults.vaults.values()}


def _no_vaults(request: httpx.Request) -> httpx.Response:
    if request.url.path != "/v1/vaults":
        raise NotHandled
    return list_response([])


class World:
    def __init__(self, session: AsyncSession, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.session, self.sessions = session, sessions
        self.account_id = uuid.uuid4()

    async def open(self, *, principal: bool = True) -> None:
        tenant = await make_tenant(self.session)
        account = await make_account(self.session, tenant=tenant, id=self.account_id)
        if principal:
            await make_cli_principal(self.session, os_user="me", tenant=tenant, account=account)
        await self.session.commit()

    async def delete(
        self, client: AsyncAnthropic, legacy: AsyncAnthropic | None = None
    ) -> AccountPurgeResult:
        return await purge_account(
            sm=self.sessions,
            account_id=self.account_id,
            doors=(),
            confirmation=None,
            anthropic=client,
            legacy_anthropic=legacy,
        )

    async def older_finish(self) -> None:
        async with self.sessions.begin() as db:
            await privacy_session_deletes.finish_work(db, account_id=self.account_id)

    async def pending(self) -> dict[str, list[str]]:
        async with self.sessions() as db:
            work = await privacy_session_deletes.get_work(db, account_id=self.account_id)
        assert work is not None, "the work is queued"
        return work.pending_session_ids

    async def queued(self) -> bool:
        self.session.expire_all()
        return await self.session.get(PrivacySessionDelete, self.account_id) is not None


@pytest.fixture
async def world(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> World:
    world = World(db_session, db_session_factory)
    await world.open()
    return world


async def test_deleting_an_account_deletes_its_own_vaults_and_no_other(world: World) -> None:
    me, other = world.account_id, uuid.uuid4()
    parts = set(inspect.signature(account_vault_name).parameters) - {"account_id", "agent_id"}
    assert parts == {"chat_session_id", "slack_turn_context_id", "hold"}, "add a new part below"
    session, turn = str(uuid.uuid4()), uuid.uuid4()
    holds = {
        TurnHold(platform, "C1", client=client, relay=relay)
        for platform in ("discord", "slack", "teams", "web")
        for client in (True, False)
        for relay in (True, False)
    }
    mine = {f"daimon-mcp:{me}", f"daimon-relay:{me}:{_AGENT}"} | {
        account_vault_name(
            me, _AGENT, chat_session_id=in_session, slack_turn_context_id=in_turn, hold=hold
        )
        for in_session in (None, session)
        for in_turn in (None, turn)
        for hold in (None, *holds)
    }
    not_mine = {
        f"daimon-mcp:{other}:{_AGENT}",
        f"daimon-mcp:{other}:{me}",
        f"daimon-relay:{other}:{_AGENT}",
        f"daimon-shared:{other}:{_AGENT}",
        f"daimon-mcp:{me}0:{_AGENT}",
        f"copy of daimon-mcp:{me}",
        "github-session:1",
    }
    unsure = {
        f"daimon-shared:{me}:{_AGENT}",
        f"daimon-mcp:{me}:notes",
        f"daimon-mcp:{me}:",
        f"daimon-mcp:{me}:{_AGENT}:",
        f"daimon-mcp:{me}:{_AGENT}:notes",
        f"daimon-mcp:{me}:{_AGENT}\n",
        f"daimon-mcp:{me}:{str(_AGENT).upper()}",
        f"daimon-mcp:{me}:{{{_AGENT}}}",
        f"daimon-mcp:{me}:{_AGENT.hex}",
        f"daimon-mcp:{me}:{_AGENT}:session:1",
        f"daimon-mcp:{me}:{_AGENT}:slack-turn:1",
        f"daimon-mcp:{me}:{_AGENT}:slack-turn:{turn}:session:{session}",
        f"daimon-mcp:{me}:{_AGENT}:hold:teams:abc:member",
        account_vault_name(me, _AGENT, hold=TurnHold("slack", "C1", client=True)) + ":extra",
        f"daimon-mcp:{me}:slack-turn:{turn}",
        f"daimon-relay:{me}",
        f"daimon-relay:{me}:{_AGENT}:slack-turn:{turn}",
    }
    vaults = _vaults()
    ids = {name: vaults.add_vault({"display_name": name})["id"] for name in mine | not_mine}
    ids |= {name: vaults.add_vault({"display_name": name})["id"] for name in unsure}

    with capture_logs() as logs:
        result = await world.delete(vaults.client())

    assert _named(vaults) == not_mine | unsure
    assert not result.vaults_left
    left = {entry["vault_id"] for entry in logs if entry["event"] == "purge.vault_left"}
    assert left == {ids[name] for name in unsure}, "each one left in doubt is logged"


@pytest.mark.parametrize("refused", ["the listing", "one vault"])
async def test_a_vault_that_was_not_deleted_is_told_and_retried(world: World, refused: str) -> None:
    router = MARouter()
    if refused == "one vault":  # the first vault made; the first route that matches answers
        router.add("DELETE", "/v1/vaults/vlt_0001", lambda _r, _m: _refusal())
    vaults = _vaults(router)
    vaults.hold(world.account_id, _AGENT)
    vaults.hold(world.account_id, _AGENT, suffix=f":slack-turn:{uuid.uuid4()}")
    vaults.refusing = refused == "the listing"

    result = await world.delete(vaults.client())

    assert len(vaults.vaults) == (1 if refused == "one vault" else 2), "one failure stops no other"
    assert result.db.accounts == 1 and result.vaults_left
    assert await world.queued(), "the clean-up is kept for the next pass"
    recovered = _vaults()
    recovered.vaults, recovered.credentials = vaults.vaults, vaults.credentials
    await sweep_privacy_session_deletes(recovered.client(), world.sessions)
    assert not vaults.vaults and not vaults.credentials
    assert not await world.queued()


async def test_a_vault_that_is_already_gone_counts_as_deleted(world: World) -> None:
    listed = SignInVaults()
    listed.hold(world.account_id, _AGENT)
    router = MARouter()  # the first route that matches answers: it still lists the vault
    router.add("GET", "/v1/vaults", lambda _r, _m: list_response(list(listed.vaults.values())))
    vaults = _vaults(router)
    result = await world.delete(vaults.client())
    assert vaults.calls == 1, "it asked to delete it"
    assert not result.vaults_left


async def test_an_archived_vault_goes_too(world: World) -> None:
    """Daimon archives a vault it no longer uses; the archived record names the account."""
    vaults, archived = _vaults(), {"archived_at": "2026-12-01T00:00:00Z"}
    for name in (f"daimon-mcp:{world.account_id}", f"daimon-relay:{world.account_id}:{_AGENT}"):
        vaults.add_vault({"display_name": name} | archived)
    other = f"daimon-mcp:{uuid.uuid4()}"
    vaults.add_vault({"display_name": other} | archived)
    result = await world.delete(vaults.client())
    assert _named(vaults) == {other}
    assert not result.vaults_left


async def test_vaults_in_the_previous_anthropic_workspace_go_too(world: World) -> None:
    now, before = _vaults(), _vaults()
    now.hold(world.account_id, _AGENT)
    before.hold(world.account_id, _AGENT)
    before.refusing = True
    assert (await world.delete(now.client(), before.client())).vaults_left
    assert not now.vaults and before.vaults and await world.queued()
    before.refusing = False
    await sweep_privacy_session_deletes(
        now.client(), world.sessions, legacy_anthropic=before.client()
    )
    assert not before.vaults and not await world.queued()


async def test_the_answer_does_not_wait_for_the_conversations(world: World) -> None:
    """Listing them can take minutes, so the queue does it; the sign-ins go before the answer."""
    router, asked = MARouter(), list[str]()

    def conversations(request: httpx.Request, _: re.Match[str]) -> httpx.Response:
        asked.append(request.url.path)
        return _refusal()

    router.add("GET", "/v1/agents", conversations)
    vaults = SignInVaults(router)
    vaults.hold(world.account_id, _AGENT)

    result = await world.delete(vaults.client())

    assert not asked and not vaults.vaults
    assert result.still_deleting("Daimon") == [
        "Daimon is still deleting your conversations from Anthropic. "
        "You do not need to do anything."
    ]
    vaults.refusing = True
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert asked and await world.queued(), "a list that fails is tried again"
    assert await world.pending() == {"vaults": []}, "the vaults are gone: not listed again"


async def test_a_slow_vault_list_is_left_to_the_queue(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(purge, "VAULTS_WAIT_S", 0.1)

    async def never(_: httpx.Request) -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")

    async with asyncio.timeout(3):
        result = await world.delete(build_fake_anthropic(never))
    assert result.db.accounts == 1 and result.vaults_left and await world.queued()
    vaults = _vaults()
    vaults.hold(world.account_id, _AGENT)
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert not vaults.vaults and not await world.queued()


async def test_slow_personal_memories_are_left_to_the_queue(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(purge, "MEMORY_WAIT_S", 0.1)
    tenant = (await world.session.scalars(select(CliPrincipal.tenant_id))).one()
    async with world.sessions.begin() as db:
        await insert_personal_memory_store(
            db,
            tenant_id=tenant,
            agent_id=_AGENT,
            account_id=world.account_id,
            memory_store_id="memstore_mine",
        )
    vaults = _vaults()

    async def slow_memories(request: httpx.Request) -> httpx.Response:
        if request.url.path.startswith("/v1/memory_stores"):
            await asyncio.Event().wait()
        return vaults.router.dispatch(request)

    async with asyncio.timeout(3):
        result = await world.delete(build_fake_anthropic(slow_memories))
    assert result.memory_left and not result.vaults_left
    async with world.sessions() as db:
        left = await list_personal_memory_stores_for_account(db, account_id=world.account_id)
    assert [store_id for _, _, store_id in left] == ["memstore_mine"], "the sweep finds it"


async def test_a_sweep_lists_the_vaults_once_and_deletes_them_before_any_conversation(
    world: World,
) -> None:
    second = World(world.session, world.sessions)
    await second.open()
    vaults, calls = _vaults(), list[str]()
    for each in (world, second):
        vaults.hold(each.account_id, _AGENT)
        await each.delete(vaults.client().with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER))

    def record(request: httpx.Request) -> httpx.Response:
        calls.append(f"{request.method} {request.url.path}")
        return vaults.router.dispatch(request)

    await sweep_privacy_session_deletes(build_fake_anthropic(record), world.sessions)

    assert calls[:3] == [
        "GET /v1/vaults",
        "DELETE /v1/vaults/vlt_0001",
        "DELETE /v1/vaults/vlt_0003",
    ]
    assert "GET /v1/agents" in calls and calls.count("GET /v1/vaults") == 1
    assert not await world.queued() and not await second.queued()


async def test_an_archived_conversation_goes_too_in_both_workspaces(world: World) -> None:
    """Daimon archives a conversation that a newer one replaced."""
    tenant = (await world.session.scalars(select(CliPrincipal.tenant_id))).one()
    clients: list[AsyncAnthropic] = []
    states: list[FakeSessionsState] = []
    for agent_id in ("agent_now", "agent_before"):
        agent = ma_agent(id=agent_id, metadata={"daimon_tenant": str(tenant)})
        state = FakeSessionsState(ma=FakeMAState(agents={agent_id: agent.model_dump(mode="json")}))
        client = build_fake_anthropic(
            combine_handlers(
                _no_vaults, make_fake_sessions_handler(state), make_fake_ma_handler(state.ma)
            )
        )
        for owner in (world.account_id, uuid.uuid4()):
            for archived in (False, True):
                made = await client.beta.sessions.create(
                    agent=agent_id, environment_id="env", metadata={"daimon_account": str(owner)}
                )
                if archived:
                    await client.beta.sessions.archive(made.id)
        clients.append(client)
        states.append(state)
    now, before = clients

    await world.delete(now, before)
    await sweep_privacy_session_deletes(now, world.sessions, legacy_anthropic=before)

    for state in states:
        assert state.deleted_sessions == {
            made.id
            for made in state.sessions.values()
            if made.metadata["daimon_account"] == str(world.account_id)
        }
        assert len(state.deleted_sessions) == 2
    assert not await world.queued()


async def test_two_sweeps_at_once_do_no_harm(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as db:
        world = World(db, sessions)
        await world.open()
        vaults = _vaults()
        vaults.hold(world.account_id, _AGENT)
        client = vaults.client()
        await world.delete(client.with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER))
        with capture_logs() as logs:
            await asyncio.gather(
                *(sweep_privacy_session_deletes(client, sessions) for _ in range(2))
            )
        assert not vaults.vaults and not await world.queued()
        assert not [entry for entry in logs if entry["log_level"] in ("warning", "error")]


async def test_a_sweep_skips_an_account_that_another_one_holds(
    db_clean: None, db_committing_engine: AsyncEngine
) -> None:
    """Another sweep can list for minutes; a statement may wait for a lock for one."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as db:
        world = World(db, sessions)
        await world.open()
        client = _vaults().client()
        await world.delete(client)
        with capture_logs() as logs:
            async with sessions.begin() as other:
                await privacy_session_deletes.lock_account(other, account_id=world.account_id)
                async with asyncio.timeout(3):
                    await sweep_privacy_session_deletes(client, sessions)
            assert await world.queued(), "the one that holds it finishes it"
            await sweep_privacy_session_deletes(client, sessions)
        assert not await world.queued()
        assert not [entry for entry in logs if entry["log_level"] in ("warning", "error")]


async def test_a_version_without_vault_deletion_cannot_finish_owed_work(world: World) -> None:
    """A deploy or a rollback runs the older sweep beside this data: it finishes a row once
    its sessions are gone and `finish_work` finds nothing pending."""
    vaults = _vaults()
    vaults.hold(world.account_id, _AGENT)
    vaults.refusing = True
    await world.delete(vaults.client())
    await world.older_finish()
    assert await world.queued(), "the vaults are still owed"
    vaults.refusing = False
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert not vaults.vaults and not await world.queued()


@pytest.mark.parametrize("fault", ["refused", "unreadable"])
async def test_work_an_older_version_queued_waits_until_its_vaults_are_checked(
    world: World, fault: str
) -> None:
    async with world.sessions.begin() as db:  # as the older version queues it
        db.add(
            PrivacySessionDelete(account_id=world.account_id, tenant_ids=[], pending_session_ids={})
        )
    router = MARouter()
    if fault == "unreadable":  # synthetic: no APIError, so nothing marks the vaults as owed
        router.add("GET", "/v1/vaults", lambda _r, _m: list_response([{"id": "vlt_odd"}]))
    broken, vaults = _vaults(router), _vaults()
    broken.refusing = True
    vaults.hold(world.account_id, _AGENT)
    with capture_logs() as logs:
        await sweep_privacy_session_deletes(broken.client(), world.sessions)
    unexpected = "purge.vault_sweep_failed" in [entry["event"] for entry in logs]
    assert unexpected == (fault == "unreadable")
    # The sweep's conversations step ran, whatever happened to the vaults.
    assert await world.pending() == (
        {"conversations": []} if unexpected else {"vaults": ["owed"], "conversations": []}
    )
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert not vaults.vaults and not await world.queued()


async def test_an_account_whose_sign_ins_are_all_gone_still_loses_its_vaults(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    world = World(db_session, db_session_factory)
    await world.open(principal=False)
    vaults = _vaults()
    vaults.hold(world.account_id, _AGENT)
    client = vaults.client()
    keyless = client.with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)

    await world.delete(keyless)
    await sweep_privacy_session_deletes(keyless, world.sessions)
    assert await world.queued(), "without a key the work waits for one"
    assert vaults.calls == 0

    await sweep_privacy_session_deletes(client, world.sessions)
    assert not vaults.vaults and not await world.queued()


def test_what_is_left_is_said_in_one_line() -> None:
    left = AccountPurgeResult(
        db=PurgeReport(), vaults_left=True, memory_left=True, conversations_left=True
    )
    assert left.still_deleting("Daimon") == [
        "Daimon is still deleting your saved sign-ins, personal memories and conversations "
        "from Anthropic. You do not need to do anything."
    ]
    two = left.model_copy(update={"memory_left": False})
    assert two.still_deleting("Daimon") == [
        "Daimon is still deleting your saved sign-ins and conversations from Anthropic. "
        "You do not need to do anything."
    ]
    assert AccountPurgeResult(db=PurgeReport()).still_deleting("Daimon") == []
