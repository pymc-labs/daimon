"""Self-helpers: a `[self]` roster runs as parallel copies on a provider without multiagent."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.core import helpers
from daimon.core.helper_spend import BUDGET_SPENT
from daimon.core.helpers import (
    _Desk,  # pyright: ignore[reportPrivateUsage]
    asks_copies,
    copies_as_workers,
    helper_message,
)
from daimon.core.self_helpers import (
    TURN_BUDGET_USD,
    is_self_helper_thread,
    is_self_roster,
    translates_self_roster,
)
from daimon.core.stores import helper_asks
from daimon.core.stores.domain import (
    BackendAgent,
    HelperAskRow,
    Role,
    TurnOriginRow,
    helper_thread_key,
)
from daimon.core.stores.thread_models import get_thread_choices, set_thread_model
from daimon.core.stores.turn_origins import create_origin
from daimon.core.turn.admission import Admission, AdmitRequest
from daimon.core.turn.runtime_manifest import (
    classify_source_obligations,
    preview_source_drops,
    source_translations,
)
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.turn_fakes import deps_for
from mux.contracts.extensions import ExtensionConfig
from mux.contracts.ids import ModelRef, Provider
from mux.errors import UnsupportedCapability
from pydantic import JsonValue
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .turn.source_projection_support import captured_source

NOW = datetime(2026, 11, 2, tzinfo=UTC)
LEAD = "agent_lead"


def test_a_roster_of_only_the_agent_is_a_self_roster() -> None:
    assert is_self_roster([{"type": "self"}], LEAD)
    assert is_self_roster([{"type": "agent", "id": LEAD}], LEAD)
    assert is_self_roster([LEAD], LEAD)
    assert is_self_roster([SimpleNamespace(type="agent", id=LEAD)], LEAD)
    assert not is_self_roster([{"type": "agent", "id": "agent_other"}], LEAD)
    assert not is_self_roster([{"type": "self"}, {"type": "self"}], LEAD)


def test_only_providers_without_multiagent_translate() -> None:
    assert not translates_self_roster("anthropic.managed_agents")
    assert translates_self_roster("openai.persistent_workspace") and translates_self_roster(
        "gemini.inline_reuse"
    )


def test_each_copy_has_its_own_conversation() -> None:
    turns = uuid.uuid4(), uuid.uuid4()
    keys = {
        helper_thread_key("1.2", lane, turn=turn) for lane in ("self~1", "self~2") for turn in turns
    }
    assert len(keys) == 4 and all(map(is_self_helper_thread, keys))
    assert helper_thread_key("1.2", LEAD) not in keys


def _admission(profile: str | None, agents: list[object]) -> Admission:
    revision = None if profile is None else SimpleNamespace(profile=profile)
    agent = SimpleNamespace(id=LEAD, multiagent=SimpleNamespace(agents=agents))
    return cast(Admission, SimpleNamespace(backend_revision=revision, agent=agent))


def test_copies_replace_a_native_self_roster_only_off_managed_agents() -> None:
    assert asks_copies(_admission("openai.persistent_workspace", [{"type": "self"}]))
    assert asks_copies(_admission("gemini.inline_reuse", [{"type": "agent", "id": LEAD}]))
    assert not asks_copies(_admission("anthropic.managed_agents", [{"type": "self"}])), (
        "runs natively"
    )
    assert not asks_copies(_admission(None, [{"type": "self"}])), "Managed Agents runs it"
    assert not asks_copies(
        _admission("openai.persistent_workspace", [{"type": "agent", "id": "agent_b"}])
    )


def test_a_self_hosted_agents_copies_are_its_harness_workers() -> None:
    copies = _admission("selfhosted.loop", [{"type": "self"}])
    assert copies_as_workers(copies) and not asks_copies(copies)
    assert not copies_as_workers(_admission("openai.persistent_workspace", [{"type": "self"}]))
    assert not copies_as_workers(_admission("selfhosted.loop", [{"type": "agent", "id": "b"}]))
    revision = SimpleNamespace(profile="selfhosted.loop")
    agent = SimpleNamespace(id=LEAD, multiagent=None)
    off = cast(Admission, SimpleNamespace(backend_revision=revision, agent=agent))
    assert not copies_as_workers(off), "off unless the agent's settings turn them on"


def test_a_copy_is_told_it_shares_no_files() -> None:
    ask = HelperAskRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        origin_id=uuid.uuid4(),
        helper_agent_id=LEAD,
        helper_name="Your copy",
        message="check the second half",
        status="running",
        reply=None,
        created_at=NOW,
        finished_at=None,
    )
    copy = helper_message("lead", ask, "https://daimon.example", copy=True)
    assert "You are a copy of lead" in copy and "files move only by link" in copy
    temporary = helper_message("lead", ask, "https://daimon.example")
    assert "copy of" not in temporary
    assert "need something from lead to go on, end your reply with the question" in temporary
    assert "end your reply" not in copy, "an ask of the previous release's is not asked again"


def test_a_copys_turn_uses_its_own_key() -> None:
    key = helper_thread_key("1.2", "self~2", turn=uuid.uuid4())
    origin = TurnOriginRow(
        id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        account_id=uuid.uuid4(),
        platform="slack",
        parent_channel_id="C1",
        thread_id="1.2",
        responder_ma_agent_id=LEAD,
        responder_name="lead",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=NOW,
        expires_at=NOW + timedelta(minutes=10),
        helper_of=uuid.uuid4(),
        helper_key=key,
    )
    assert origin.session_thread_id == key


def _self_roster_source(own: str | None = None) -> BackendAgent:
    source = captured_source()
    assert source.source is not None and source.effective_spec is not None
    agents: list[JsonValue] = [{"type": "agent", "id": own or source.source.ref.id}]
    roster = ExtensionConfig(
        namespace="anthropic.multiagent",
        version=1,
        value={"type": "coordinator", "agents": agents},
    )
    spec = source.effective_spec.model_copy(
        update={"tools": (), "skills": (), "mcp_servers": (), "extensions": (roster,)}
    )
    return source.model_copy(
        update={
            "effective_spec": spec,
            "asks_before_publishing": False,
            "required_capabilities": ("multiagent",),
        }
    )


@pytest.mark.parametrize(
    "provider,model", [("openai", "gpt-6-luna"), ("gemini", "gemini-3.8-flash")]
)
def test_a_switch_records_the_self_roster_as_translated_never_a_loss(
    provider: Provider, model: str
) -> None:
    from daimon.core.channel_backend import compatibility_preview
    from daimon.core.stores.domain import TenantBackendPolicy

    source = _self_roster_source()
    target = preview_source_drops(source, ModelRef(provider=provider, id=model))
    assert "source_definition" not in target.declared_drops
    assert classify_source_obligations(source, target, environment=None) == frozenset()

    preview = compatibility_preview(
        source, provider, TenantBackendPolicy(tenant_id=source.tenant_id, revision="policy")
    )
    assert preview.translated_capabilities == ("multiagent",)
    assert "multiagent" not in preview.unsupported_capabilities
    assert "multiagent" not in preview.declared_drops


def test_only_a_self_roster_off_managed_agents_is_translated() -> None:
    source = _self_roster_source()
    assert source_translations(source, "anthropic.managed_agents") == (), "runs natively"
    other = _self_roster_source("someone-else")
    assert source_translations(other, "openai.persistent_workspace") == ()
    with pytest.raises(UnsupportedCapability) as refused:
        preview_source_drops(other, ModelRef(provider="openai", id="gpt-6-luna"))
    assert "source_definition" in refused.value.missing, "another agent's roster stays a loss"


async def _desk_origin(sm: async_sessionmaker[AsyncSession]) -> TurnOriginRow:
    async with sm.begin() as session:
        tenant = await make_tenant(session)
        account = await make_account(session, tenant=tenant)
        now = datetime.now(UTC)
        return await create_origin(
            session,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="slack",
            parent_channel_id="C1",
            thread_id="1.2",
            responder_ma_agent_id=LEAD,
            responder_name="lead",
            configuration_target_ma_agent_id=None,
            configuration_target_name=None,
            role=Role.USER,
            sender_foreign=False,
            shared_channel=False,
            expires_at=now + timedelta(minutes=10),
            now=now,
        )


async def _ask_self(sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, text: str) -> None:
    async with sm.begin() as session:
        await helper_asks.create_ask(
            session,
            tenant_id=origin.tenant_id,
            origin_id=origin.id,
            helper_agent_id=LEAD,
            helper_name="Your copy",
            message=text,
            now=datetime.now(UTC),
            lane_kind="self",
        )


def _desk(sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, runner: Any) -> _Desk:
    return _Desk(
        deps=deps_for(sm=sm),
        request=cast(
            AdmitRequest,
            SimpleNamespace(
                tenant_id=uuid.uuid4(), platform="slack", channel_id="C1", external_user_id="U1"
            ),
        ),
        origin=origin,
        asker_name="lead",
        deadline=datetime.now(UTC) + timedelta(minutes=5),
        confirm_write=None,
        provider_action=None,
        self_id=LEAD,
        runner=runner,
    )


async def _settled(
    sm: async_sessionmaker[AsyncSession], origin: TurnOriginRow, count: int
) -> list[HelperAskRow]:
    async with asyncio.timeout(10):
        while True:
            async with sm() as session:
                asks = await helper_asks.list_asks(
                    session, tenant_id=origin.tenant_id, origin_id=origin.id
                )
            done = [ask for ask in asks if ask.status not in ("queued", "running")]
            if len(done) == count:
                return sorted(done, key=lambda ask: ask.created_at)
            await asyncio.sleep(0.02)


@pytest.fixture
def fast_poll(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(helpers, "POLL_S", 0.02)
    monkeypatch.setattr(helpers, "IDLE_POLL_S", 0.02)


@pytest.mark.usefixtures("fast_poll")
async def test_the_spend_ceiling_stops_further_copies(db_committing_engine: AsyncEngine) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _desk_origin(sm)
    await _ask_self(sm, origin, "first")
    calls: list[str] = []

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        calls.append(ask.message)
        desk.count(ask.conversation, ask.id, TURN_BUDGET_USD + 1, ended=True)
        return "done", "ok"

    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        await _settled(sm, origin, 1)
        await _ask_self(sm, origin, "second")
        first, second = await _settled(sm, origin, 2)
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()

    assert calls == ["first"], "an over-limit copy stops the next one"
    assert first.status == "done"
    assert (second.status, second.reply) == ("failed", BUDGET_SPENT), "the refusal says why"


async def test_one_model_that_cannot_be_forgotten_keeps_no_other_and_ends_nothing(
    db_committing_engine: AsyncEngine,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _desk_origin(sm)
    desk = _desk(sm, origin, None)
    cast(Any, desk.request).tenant_id = origin.tenant_id
    lanes = ["1.2~helper~new~1", "1.2~helper~new~2"]
    where: dict[str, Any] = {"tenant_id": origin.tenant_id, "platform": "slack"}
    async with sm.begin() as db:
        for lane in lanes:
            await set_thread_model(db, **where, thread_id=lane, model="m", provider="openai")
    desk.picked.update(dict.fromkeys(lanes, True))
    tried: list[str] = []

    def fail_first(_c: Any, _cur: Any, statement: str, *_: Any) -> None:
        if statement.startswith("DELETE FROM thread_model_settings"):
            tried.append(statement)
            if len(tried) == 1:
                raise OSError("the connection was lost")

    event.listen(db_committing_engine.sync_engine, "before_cursor_execute", fail_first)
    try:
        await desk.stop()
    finally:
        event.remove(db_committing_engine.sync_engine, "before_cursor_execute", fail_first)

    async with sm() as db:
        left = await get_thread_choices(db, **where, thread_ids=lanes)
    assert len(tried) == 2 and len(left) == 1


@pytest.mark.usefixtures("fast_poll")
async def test_a_copy_over_the_budget_stops_the_copies_still_running(
    db_committing_engine: AsyncEngine,
) -> None:
    """Parallel copies cannot jointly run past the budget: the rest stop once it is spent."""
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _desk_origin(sm)
    await _ask_self(sm, origin, "cheap")
    await _ask_self(sm, origin, "dear")
    await _ask_self(sm, origin, "slow")
    started = asyncio.Event()

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        if ask.message == "cheap":
            desk.count(ask.conversation, ask.id, Decimal(1), ended=True)
            return "done", "ok"
        if ask.message == "dear":
            await asyncio.wait_for(started.wait(), timeout=5)
            desk.count(ask.conversation, ask.id, TURN_BUDGET_USD, ended=True)
            assert not cancel.is_set(), "the one that ended keeps its reply"
            return "done", "ok"
        started.set()
        await asyncio.wait_for(cancel.wait(), timeout=5)
        return "stopped", "stopped"

    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        finished = await _settled(sm, origin, 3)
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()

    statuses = {ask.message: ask.status for ask in finished}
    assert statuses == {"cheap": "done", "dear": "done", "slow": "stopped"}, statuses
    assert {ask.message: ask.reply for ask in finished}["slow"] == BUDGET_SPENT, "it says why"


async def test_a_desk_polls_fast_only_while_an_ask_runs(
    db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    origin = await _desk_origin(sm)
    monkeypatch.setattr(helpers, "POLL_S", 0.011)
    monkeypatch.setattr(helpers, "IDLE_POLL_S", 0.033)
    real_sleep, pauses = asyncio.sleep, list[float]()

    async def sleep(delay: float, *args: Any) -> None:
        if delay in (0.011, 0.033):
            pauses.append(delay)
            delay = 0.001
        await real_sleep(delay, *args)

    monkeypatch.setattr(asyncio, "sleep", sleep)

    async def runner(ask: HelperAskRow, cancel: asyncio.Event, lane: str | None):
        return "done", "ok"

    desk = _desk(sm, origin, runner)
    serving = asyncio.create_task(desk.serve())
    try:
        while len(pauses) < 2:
            await real_sleep(0.005)
        await _ask_self(sm, origin, "go")
        await _settled(sm, origin, 1)
        seen = len(pauses)
        while len(pauses) < seen + 2:
            await real_sleep(0.005)
    finally:
        serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)
        await desk.stop()
    fast = pauses.index(0.011)
    assert set(pauses[:fast]) == {0.033} and fast >= 2, "an idle turn reads every few seconds"
    assert pauses[-1] == 0.033, "and goes back to that once no ask runs"
