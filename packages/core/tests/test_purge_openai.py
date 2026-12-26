"""Deleting an account deletes the conversations OpenAI keeps for it, until they are gone.

The conversations are saved in the account's work item in the transaction that erases the
account. The scheduler's sweep deletes them, with the vaults and the conversations at
Anthropic as separate steps that never hold each other back. Only OpenAI's network edge is
replaced; the driver, the key lookup and the database are the real ones.
"""

from __future__ import annotations

import asyncio
import re
import uuid

import httpx
import pytest
from daimon.core import purge
from daimon.core._models import PrivacySessionDelete
from daimon.core.anthropic_guard import ANTHROPIC_UNCONFIGURED_PLACEHOLDER
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.purge import (
    AccountPurgeResult,
    PurgeReport,
    purge_account,
    sweep_privacy_session_deletes,
)
from daimon.core.stores import privacy_session_deletes
from daimon.core.stores.mux_state import PostgresStateStore
from daimon.core.turn.runtime_defaults import DEFAULT_PROJECT
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from daimon.testing.ma_sessions import FakeSessionsState, make_fake_sessions_handler
from daimon.testing.mcp_sign_ins import SignInVaults
from mux.contracts.ids import ChannelRef, ThreadRef
from mux.contracts.resources import ProviderBinding
from mux.drivers.openai import deployment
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
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

_AGENT = uuid.UUID(int=0xA1)
_KEY_ENV = DEFAULT_KEY_ENV["openai"]


class OpenAI:
    """OpenAI's sessions and files, as the driver's own calls meet them."""

    def __init__(self) -> None:
        self.sessions = {"s-1", "s-2"}
        self.deletes = 0
        self.fail_deletes = 0
        self.hang_on: set[str] = set()
        self.calls: list[tuple[str, str]] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        method, path = request.method, request.url.path
        self.calls.append((method, path))
        if match := re.fullmatch(r"/v1/files/(.+)", path):
            if method == "GET":
                return httpx.Response(
                    200, json={"id": match[1], "filename": ".env", "bytes": 9, "created_at": 0}
                )
            return httpx.Response(200, json={"id": match[1], "deleted": True})
        match = re.fullmatch(r"/v1/agents/sessions/(.+)", path)
        assert match, path
        session = match[1]
        if session in self.hang_on:
            await asyncio.Event().wait()
        if session not in self.sessions:
            return httpx.Response(404, json={"error": {"message": "not found"}})
        if method == "GET":
            return httpx.Response(200, json={"id": session, "status": "idle", "vault_ids": []})
        if self.fail_deletes:
            self.fail_deletes -= 1
            return httpx.Response(500, json={"error": {"message": "down"}})
        self.deletes += 1
        self.sessions.discard(session)
        return httpx.Response(200, json={})


class World:
    def __init__(self, session: AsyncSession, sessions: async_sessionmaker[AsyncSession]) -> None:
        self.session, self.sessions = session, sessions
        self.account_id = uuid.uuid4()
        self.tenant_id = uuid.uuid4()

    async def open(self) -> None:
        tenant = await make_tenant(self.session, id=self.tenant_id)
        account = await make_account(self.session, tenant=tenant, id=self.account_id)
        await make_platform_principal(
            self.session, platform="discord", external_id="me", tenant=tenant, account=account
        )
        await self.session.commit()
        store = PostgresStateStore(self.sessions)
        channel = ChannelRef(tenant_id=str(self.tenant_id), platform="discord", channel_id="c")
        for number, session_id in enumerate(("s-1", "s-2")):
            await store.put_binding(
                ProviderBinding(
                    id=f"binding-{number}",
                    thread=ThreadRef(channel=channel, thread_id=f"thread-{number}"),
                    provider="openai",
                    profile="openai.persistent_workspace",
                    native_refs={
                        "session": session_id,
                        "account_scope": DEFAULT_PROJECT,
                        "env_file": f"file:keys-{number}",
                    },
                    generation=1,
                    config_revision=1,
                    legacy_account_id=str(self.account_id),
                ),
                expected_generation=0,
            )

    async def delete(self, client: object) -> AccountPurgeResult:
        return await purge_account(
            sm=self.sessions,
            account_id=self.account_id,
            doors=(),
            confirmation=None,
            anthropic=client,  # pyright: ignore[reportArgumentType]
        )

    async def left_at_openai(self) -> int:
        async with self.sessions() as db:
            work = await privacy_session_deletes.get_work(db, account_id=self.account_id)
        return 0 if work is None else len(work.openai_sessions)

    async def queued(self) -> bool:
        self.session.expire_all()
        return await self.session.get(PrivacySessionDelete, self.account_id) is not None


@pytest.fixture
def openai(monkeypatch: pytest.MonkeyPatch) -> OpenAI:
    upstream = OpenAI()
    monkeypatch.setenv(_KEY_ENV, "offline")
    monkeypatch.setattr(deployment, "_http_transport", lambda: httpx.MockTransport(upstream))
    return upstream


@pytest.fixture
async def world(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> World:
    world = World(db_session, db_session_factory)
    await world.open()
    return world


def _anthropic() -> SignInVaults:
    vaults = SignInVaults(MARouter())
    vaults.router.add_agent_list()
    return vaults


async def test_the_erasure_saves_the_conversations_and_never_waits_for_them(
    world: World, openai: OpenAI
) -> None:
    result = await world.delete(_anthropic().client())
    assert result.db.accounts == 1
    assert result.openai_conversations_left, "the receipt says OpenAI's copies are still going"
    assert openai.calls == [], "the person's answer does not wait for OpenAI"
    assert await world.left_at_openai() == 2, "saved in the transaction that erased the account"


async def test_a_crash_after_the_commit_loses_nothing(world: World, openai: OpenAI) -> None:
    """The request dies right after the commit: a later sweep, in a new process, deletes."""
    await world.delete(_anthropic().client())
    assert await world.left_at_openai() == 2
    await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
    assert openai.sessions == set() and openai.deletes == 2
    assert await world.left_at_openai() == 0 and not await world.queued()
    assert ("DELETE", "/v1/files/keys-0") in openai.calls, "its keys file goes too"


async def test_a_provider_that_fails_twice_and_then_works_is_tried_again(
    world: World, openai: OpenAI
) -> None:
    await world.delete(_anthropic().client())
    openai.fail_deletes = 3  # the first sweep fails both, the second fails one
    for expected in (2, 1):
        with capture_logs() as logs:
            await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
        assert await world.left_at_openai() == expected and await world.queued()
        assert "purge.provider_session_failed" in [entry["event"] for entry in logs]
    await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
    assert openai.sessions == set()
    assert await world.left_at_openai() == 0 and not await world.queued()


async def test_a_conversation_openai_no_longer_has_counts_as_gone(
    world: World, openai: OpenAI
) -> None:
    await world.delete(_anthropic().client())
    openai.sessions.clear()
    await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
    assert not await world.queued()


async def test_a_provider_that_hangs_does_not_hold_back_the_answer_or_anthropic(
    world: World, openai: OpenAI, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(purge, "PROVIDER_DELETE_WAIT_S", 0.1)
    openai.hang_on = {"s-1", "s-2"}
    vaults = _anthropic()
    vaults.hold(world.account_id, _AGENT)
    async with asyncio.timeout(5):
        result = await world.delete(vaults.client())
    assert result.db.accounts == 1 and result.vaults_left is False
    with capture_logs() as logs:
        async with asyncio.timeout(5):
            await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert "purge.provider_session_timeout" in [entry["event"] for entry in logs]
    assert not vaults.vaults, "Anthropic's part ran"
    assert await world.left_at_openai() == 2 and await world.queued()
    openai.hang_on = set()
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert not await world.queued()


async def test_anthropic_failing_does_not_hold_back_openai(world: World, openai: OpenAI) -> None:
    vaults = _anthropic()
    vaults.hold(world.account_id, _AGENT)
    vaults.refusing = True
    await world.delete(vaults.client())
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert openai.sessions == set() and await world.left_at_openai() == 0
    assert await world.queued(), "the vaults are still owed"
    vaults.refusing = False
    await sweep_privacy_session_deletes(vaults.client(), world.sessions)
    assert not await world.queued()


async def test_with_no_anthropic_key_openai_is_still_swept(world: World, openai: OpenAI) -> None:
    keyless = _anthropic().client().with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    result = await world.delete(keyless)
    assert result.openai_conversations_left and not result.conversations_left
    await sweep_privacy_session_deletes(keyless, world.sessions)
    assert openai.sessions == set() and await world.left_at_openai() == 0
    assert await world.queued(), "the sign-ins wait for an Anthropic key"


async def test_with_no_openai_key_any_more_the_work_waits_and_says_so(
    world: World, openai: OpenAI, monkeypatch: pytest.MonkeyPatch
) -> None:
    await world.delete(_anthropic().client())
    monkeypatch.delenv(_KEY_ENV)
    with capture_logs() as logs:
        await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
    assert "purge.provider_session_waiting" in [entry["event"] for entry in logs]
    assert await world.left_at_openai() == 2 and await world.queued() and openai.calls == []
    monkeypatch.setenv(_KEY_ENV, "offline")
    await sweep_privacy_session_deletes(_anthropic().client(), world.sessions)
    assert not await world.queued()


async def test_two_sweeps_at_once_delete_each_conversation_once(
    db_clean: None, db_committing_engine: AsyncEngine, openai: OpenAI
) -> None:
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions() as db:
        world = World(db, sessions)
        await world.open()
        await world.delete(_anthropic().client())
        with capture_logs() as logs:
            await asyncio.gather(
                *(sweep_privacy_session_deletes(_anthropic().client(), sessions) for _ in range(2))
            )
        assert openai.deletes == 2, "the one that finds it held leaves it to the other"
        assert not await world.queued()
        assert not [entry for entry in logs if entry["log_level"] in ("warning", "error")]


def test_what_is_left_at_openai_is_said_on_its_own_line() -> None:
    only = AccountPurgeResult(db=PurgeReport(), openai_conversations_left=True)
    assert only.still_deleting("Daimon") == [
        "Daimon is still deleting your conversations from OpenAI. You do not need to do anything."
    ]
    both = only.model_copy(update={"conversations_left": True})
    assert both.still_deleting("Daimon") == [
        "Daimon is still deleting your conversations from Anthropic. "
        "You do not need to do anything.",
        *only.still_deleting("Daimon"),
    ]


class Anthropic:
    """The account's one conversation at Anthropic, found only by listing the agents."""

    def __init__(self, tenant_id: uuid.UUID, account_id: uuid.UUID) -> None:
        agent = ma_agent(id="agent_a", metadata={"daimon_tenant": str(tenant_id)})
        self.state = FakeSessionsState(
            ma=FakeMAState(agents={"agent_a": agent.model_dump(mode="json")})
        )
        self.account_id = account_id
        self.listings = 0
        self.refusing = False
        self.created: str | None = None
        self.handler = combine_handlers(
            self._no_vaults,
            make_fake_sessions_handler(self.state),
            make_fake_ma_handler(self.state.ma),
        )
        self.client = build_fake_anthropic(self._answer)

    @staticmethod
    def _no_vaults(request: httpx.Request) -> httpx.Response:
        if request.url.path != "/v1/vaults":
            raise NotHandled
        return list_response([])

    def _answer(self, request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/v1/agents":
            self.listings += 1
            if self.refusing:
                return httpx.Response(403, json={"type": "error"})
        return self.handler(request)

    async def converse(self) -> None:
        made = await self.client.beta.sessions.create(
            agent="agent_a",
            environment_id="env",
            metadata={"daimon_account": str(self.account_id)},
        )
        self.created = made.id

    @property
    def deleted(self) -> bool:
        return self.created is not None and self.created in self.state.deleted_sessions


async def _converse(world: World) -> Anthropic:
    anthropic = Anthropic(world.tenant_id, world.account_id)
    await anthropic.converse()
    return anthropic


async def test_the_vaults_gone_in_the_request_one_sweep_deletes_both_providers(
    world: World, openai: OpenAI
) -> None:
    anthropic = await _converse(world)
    result = await world.delete(anthropic.client)
    assert not result.vaults_left and not anthropic.deleted, "only the sweep lists conversations"
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert openai.sessions == set() and anthropic.deleted
    assert not await world.queued()


async def test_a_waiting_openai_conversation_does_not_list_anthropic_again(
    world: World, openai: OpenAI, monkeypatch: pytest.MonkeyPatch
) -> None:
    anthropic = await _converse(world)
    await world.delete(anthropic.client)
    monkeypatch.delenv(_KEY_ENV)
    for _ in range(3):
        await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert anthropic.deleted and anthropic.listings == 1, "listed once, then done"
    assert await world.queued() and await world.left_at_openai() == 2
    monkeypatch.setenv(_KEY_ENV, "offline")
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert not await world.queued() and anthropic.listings == 1


async def test_anthropic_failing_while_openai_finishes_keeps_the_row(
    world: World, openai: OpenAI
) -> None:
    anthropic = await _converse(world)
    await world.delete(anthropic.client)
    anthropic.refusing = True
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert openai.sessions == set() and not anthropic.deleted
    assert await world.queued(), "its conversations are still to be found"
    anthropic.refusing = False
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert anthropic.deleted and not await world.queued()


async def test_with_no_anthropic_key_the_row_waits_and_loses_nothing_when_a_key_comes(
    world: World, openai: OpenAI
) -> None:
    anthropic = await _converse(world)
    keyless = anthropic.client.with_options(api_key=ANTHROPIC_UNCONFIGURED_PLACEHOLDER)
    await world.delete(keyless)
    await sweep_privacy_session_deletes(keyless, world.sessions)
    assert openai.sessions == set() and await world.left_at_openai() == 0
    assert await world.queued(), "what Anthropic holds is unknown without a key: the row waits"
    assert not anthropic.deleted
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert anthropic.deleted and not await world.queued()


async def test_work_the_previous_release_queued_still_finishes(world: World) -> None:
    """The previous release wrote no mark for the conversations, only the vaults' one."""
    anthropic = await _converse(world)
    async with world.sessions.begin() as db:
        db.add(
            PrivacySessionDelete(
                account_id=world.account_id,
                tenant_ids=[str(world.tenant_id)],
                pending_session_ids={"vaults": []},
            )
        )
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert anthropic.deleted and not await world.queued()


async def _previous_release_finishes(world: World) -> None:
    """The previous release's `finish_work`: vaults checked and no key holds anything."""
    async with world.sessions.begin() as db:
        row = await db.get(PrivacySessionDelete, world.account_id)
        assert row is not None
        pending = row.pending_session_ids
        if pending.get("vaults") == [] and not any(pending.values()):
            await db.execute(
                text("DELETE FROM privacy_session_deletes WHERE account_id = :a"),
                {"a": world.account_id},
            )


async def test_the_previous_release_never_holds_a_row_for_ever_on_the_mark(
    world: World, openai: OpenAI
) -> None:
    """The mark is an empty list, which the previous release reads as nothing left. A row
    with OpenAI work is kept by it, which loses nothing and waits for this release."""
    anthropic = await _converse(world)
    await world.delete(anthropic.client)
    openai.fail_deletes = 99
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    await _previous_release_finishes(world)
    assert await world.queued() and await world.left_at_openai() == 2
    openai.fail_deletes = 0
    await sweep_privacy_session_deletes(anthropic.client, world.sessions)
    assert not await world.queued()
