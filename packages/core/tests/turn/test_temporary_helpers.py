"""What a temporary helper may be given, which model it runs on, and what helpers may spend.

What each provider is sent for one is `tests/parity/test_temporary_helpers.py`.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.authz import Subject
from daimon.core.channel_backend import BackendActor
from daimon.core.channel_settings import ChannelActor, set_provider_pin
from daimon.core.config import McpSettings
from daimon.core.features.registry import BUILTIN_TOOLS
from daimon.core.helper_spend import (
    BUDGET_SPENT,
    UNREPORTED_USD,
    HelperBudget,
    HelperPrice,
    helper_price,
)
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.pricing import MODEL_PRICING, provider_prices
from daimon.core.scope import HelperTarget
from daimon.core.self_helpers import TURN_BUDGET_USD
from daimon.core.stores.domain import FeatureTarget, HelperSetup, TenantRow
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.thread_models import get_thread_choice, set_thread_model
from daimon.core.temporary_helpers import (
    COORDINATOR_REFUSED,
    MODEL_REFUSED,
    HelperMaker,
    HelperRefused,
    helper_maker,
    offered_tools,
    tools_refusal,
)
from daimon.core.thread_model_switch import (
    HELPER_CHANNEL_PINNED,
    HELPER_NOT_ON_CLAUDE,
    HelperModel,
    ThreadPick,
    clear_helper_model,
    pick_helper_model,
)
from daimon.core.turn.admission import Admission, HelperCall, admit_helper
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.shown_model import shown_model
from daimon.core.turn.state import TextBlock, TurnState
from daimon.core.usage_totals import ProviderUsageTotals, UsageTotals
from daimon.testing.builders import admit_chat, plain_turn_deps
from daimon.testing.factories import (
    make_account,
    make_ledger_entry,
    make_tenant,
    make_tenant_config,
)
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.usage import UsageObservation
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from pydantic import HttpUrl
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ..test_agent_mcp_credentials import _record_sign_in
from ..test_channel_settings import _offer
from ..test_provider_usage import observation
from .test_declared_drop_service import owned as owned
from .test_declared_drop_service import switching as switching

NOW = datetime(2026, 12, 1, 12, tzinfo=UTC)
LANE = "thread~new~1"
LUNA = "openai:gpt-6-luna"
DOCS, WIKI = "https://docs.example/mcp", "https://wiki.example/mcp"
DAIMON = "https://daimon.example/mcp"
Sessions = async_sessionmaker[AsyncSession]


def _toolset(server: str | None = None, *, off: tuple[str, ...] = ()) -> dict[str, Any]:
    allow = {"type": "always_allow"}
    return {
        "type": "agent_toolset_20260401" if server is None else "mcp_toolset",
        "default_config": {"enabled": True, "permission_policy": allow},
        "configs": [{"name": name, "enabled": False, "permission_policy": allow} for name in off],
        **({} if server is None else {"mcp_server_name": server}),
    }


def _servers(urls: Mapping[str, str]) -> list[dict[str, str]]:
    return [{"name": name, "type": "url", "url": url} for name, url in urls.items()]


async def _asking(
    db: AsyncSession, sessions: Sessions, defaults: Path, **agent: Any
) -> tuple[TurnDeps, TenantRow, Admission]:
    """A person's turn of an agent with the servers "docs" and "wiki", Daimon's, and web search
    but not web pages; someone else alone is signed in to "wiki"."""
    tenant = await make_tenant(db)
    await make_tenant_config(db, tenant=tenant, agent_name="daimon", environment_name="default")
    await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal(10))
    urls = {"daimon-mcp": DAIMON, "docs": DOCS, "wiki": WIKI}
    fields: dict[str, Any] = {
        "mcp_servers": _servers(urls),
        "tools": [_toolset(off=("web_fetch",)), *map(_toolset, urls)],
        "created_at": NOW - timedelta(days=1),
    }
    plain = ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id, **fields)
    served = BetaManagedAgentsAgent.model_validate(plain.model_dump(mode="json") | agent)
    await _record_sign_in(
        db,
        tenant_id=tenant.id,
        account_id=(await make_account(db, tenant=tenant)).id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=served.id),
        requester="someone-else",
        server_name="wiki",
        server_url=WIKI,
    )
    environment = ma_environment(name="default", tenant_id=tenant.id)
    deps = plain_turn_deps(
        build_fake_anthropic(resolved_agent_env_router(served, environment).dispatch),
        sessions,
        defaults_root=defaults,
        mcp=McpSettings(public_url=HttpUrl(DAIMON)),
    )
    return deps, tenant, await admit_chat(deps, tenant, thread_id="thread", now=NOW)


async def _helper(deps: TurnDeps, asking: Admission, **call: Any) -> Admission:
    target = HelperTarget(ma_agent_id=asking.agent.id, name="helper")
    helper = HelperCall(target=target, thread_key=LANE, asked_by=asking.agent.id, **call)
    assert asking.request is not None
    return await admit_helper(deps, asking.request, helper, now=NOW)


async def test_a_helper_may_be_given_only_what_the_agent_and_the_person_can_use(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """The offer, the refusal that names what is lacking, and admission say the same."""
    deps, _, asking = await _asking(db_session, db_session_factory, tmp_path)

    offered = await offered_tools(deps, asking)
    assert offered == ("web_search", "daimon-mcp", "docs"), offered
    assert await tools_refusal(deps, asking, ["docs", "web_search"]) is None
    for name, why in {
        "web_fetch": "the agent has it turned off",
        "wiki": "the person isn't signed in to it",
        "mail": "the agent has no such server",
    }.items():
        refused = await tools_refusal(deps, asking, ["docs", name])
        assert refused is not None and refused.startswith(f"it can't have {name} here."), why
        with pytest.raises(HelperRefused, match=name):
            await _helper(deps, asking, setup=HelperSetup(model=None, tools=("docs", name)))

    given = (await _helper(deps, asking, setup=HelperSetup(model=None, tools=("docs",)))).toolset
    assert given.servers == {"docs"}
    assert not (given.daimon_tools or given.connections or given.env_file or given.repositories)
    assert given.builtins == {"web_search": False, "web_fetch": False}


async def test_a_named_model_that_was_not_kept_refuses_instead_of_running_another(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    deps, tenant, asking = await _asking(db_session, db_session_factory, tmp_path)
    setup = HelperSetup(model="anthropic:claude-haiku-5-5", tools=())
    with pytest.raises(HelperRefused, match=MODEL_REFUSED[:30]):
        await _helper(deps, asking, setup=setup)
    async with db_session_factory.begin() as db:
        await set_thread_model(
            db,
            tenant_id=tenant.id,
            platform="discord",
            thread_id=LANE,
            model="claude-haiku-5-5",
        )
    helper = await _helper(deps, asking, setup=setup)
    assert shown_model(helper).id == "claude-haiku-5-5"


async def test_an_agent_that_leads_others_on_claude_lends_itself_to_no_temporary_helper(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    """Deliberate gap: a Claude session can replace an agent's prompt, skills, servers and
    tools, but not the agents it leads, so nothing could hold them to the limits."""
    team = {"type": "coordinator", "agents": [{"type": "agent", "id": "ag_2", "version": 1}]}
    deps, _, asking = await _asking(db_session, db_session_factory, tmp_path, multiagent=team)
    with pytest.raises(HelperRefused, match=COORDINATOR_REFUSED[:30]):
        await _helper(deps, asking, setup=HelperSetup(model=None, tools=()))
    assert (await _helper(deps, asking)).limits is None, "a copy still runs as it is"


async def test_an_agent_made_during_the_turn_gets_no_more_than_its_maker_has(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    deps, _, made = await _asking(db_session, db_session_factory, tmp_path)
    since = made.agent.created_at
    maker = HelperMaker(
        since=since,
        server_urls=frozenset({DOCS + "/"}),
        builtins=frozenset({"read"}),
        daimon_tools=False,
    )
    helper = await _helper(deps, made, maker=maker)
    toolset = helper.toolset
    assert toolset.servers == {"docs"}, "a server is its maker's by address"
    assert not (toolset.daimon_tools or toolset.env_file or toolset.repositories)
    assert toolset.builtins == dict.fromkeys({*BUILTIN_TOOLS} - {"read"}, False)
    assert helper.limits is not None and not helper.limits.bare, "it keeps its own prompt"

    ours = replace(maker, since=since + timedelta(seconds=3))
    assert (await _helper(deps, made, maker=ours)).limits, "its provider's clock may be behind"
    earlier = replace(maker, since=since + timedelta(seconds=10))
    assert (await _helper(deps, made, maker=earlier)).limits is None, "one from the message before"

    has = await helper_maker(deps, made, since=since)
    assert has.server_urls == {DAIMON, DOCS}, "what the person can't use is not passed on"
    assert has.daimon_tools and has.builtins == {*BUILTIN_TOOLS} - {"web_fetch"}


async def test_a_helpers_model_is_kept_for_it_alone_or_refused_in_plain_words(switching) -> None:
    service, agent, actor, sessions, _, _ = switching
    pick = ThreadPick(service, sessions, None, agent, actor, "ag_1", "discord", "person")
    where = {"tenant_id": agent.tenant_id, "platform": "discord"}

    async def named(model: str, who: ThreadPick = pick, channel: str = "free") -> HelperModel | str:
        return await pick_helper_model(who, model, channel_id=channel, thread_key=LANE, admin=False)

    kept = await named(LUNA)
    assert isinstance(kept, HelperModel) and kept.value == LUNA, kept
    async with sessions() as db:
        assert (await get_thread_choice(db, **where, thread_id=LANE)) is not None
        assert await get_thread_choice(db, **where, thread_id="thread") is None, "not the asker's"
    await clear_helper_model(sessions, **where, thread_key=LANE)
    async with sessions() as db:
        assert await get_thread_choice(db, **where, thread_id=LANE) is None, "gone with its turn"

    async with sessions.begin() as db:
        await set_feature_value(
            db,
            tenant_id=agent.tenant_id,
            target=FeatureTarget("agent", agent_id="ag_1"),
            key="thread_providers",
            value="off",
            set_by=None,
            surface="chat",
        )
    stranger = replace(pick, actor=BackendActor(agent.tenant_id, uuid.uuid4(), Subject()))
    record = replace(pick, ma_agent_id="dm_agent_1")
    await set_provider_pin(
        sessions,
        ChannelActor(agent.tenant_id, actor.account_id, Subject(is_admin=True), "web"),
        platform="discord",
        channel_id="pinned",
        value=LUNA,
        offer=_offer(agent.tenant_id, "openai"),
        expected_local=None,
    )
    refused = {
        "no such model": await named("no-such-model"),
        "another provider": await named(LUNA, stranger),
        "pinned channel": await named(LUNA, channel="pinned"),
        "database record": await named("anthropic:claude-haiku-5-5", record),
    }
    assert all(isinstance(why, str) for why in refused.values()), refused
    assert refused["pinned channel"] == HELPER_CHANNEL_PINNED
    assert refused["database record"] == HELPER_NOT_ON_CLAUDE
    async with sessions() as db:
        assert await get_thread_choice(db, **where, thread_id=LANE) is None, "nothing was kept"


async def test_a_running_helper_is_priced_from_what_it_used(
    db_session: AsyncSession, db_session_factory: Sessions, tmp_path: Path
) -> None:
    deps, _, asking = await _asking(db_session, db_session_factory, tmp_path)
    price = await helper_price(deps, asking, now=NOW)
    assert price is not None and price.rates == MODEL_PRICING[asking.agent.model.id]
    million = TurnState(usage_totals=UsageTotals(input_tokens=1_000_000))
    assert price.cost(million, ended=True) == Decimal(str(price.rates.input))
    unpriced = asking.agent.model.model_copy(update={"id": "claude-unknown"})
    unknown = replace(asking, agent=asking.agent.model_copy(update={"model": unpriced}))
    assert await helper_price(deps, unknown, now=NOW) is None, "refused before it starts"

    rates = provider_prices("openai.persistent_workspace")["openai", "gpt-6-luna"]
    other = HelperPrice("openai", rates)

    def used(*readings: UsageObservation, **state: Any) -> TurnState:
        totals = ProviderUsageTotals()
        for each in readings:
            totals = totals.add_observation(each)
        return TurnState(usage_totals=totals, **state)

    known = observation(observed_at=NOW)
    counted = other.cost(used(known), ended=False)
    assert 0 < counted == other.cost(used(known), ended=True)
    lost = observation(
        observed_at=NOW, id="lost", completeness="unknown", input_tokens=None, output_tokens=None
    )
    assert other.cost(used(known, lost), ended=False) == counted, "it may still be reported"
    assert other.cost(used(known, lost), ended=True) == counted + UNREPORTED_USD
    said: list[Any] = [TextBlock(kind="text", text="Half an answer")]
    for each in (price, other):
        assert each.cost(TurnState(content=said), ended=False) == 0
        assert each.cost(TurnState(content=said), ended=True) == UNREPORTED_USD, "never free"
        assert each.cost(TurnState(), ended=True) == 0, "a provider that was down cost nothing"


def test_helpers_share_one_budget_and_a_cost_never_shrinks() -> None:
    budget, half = HelperBudget(), TURN_BUDGET_USD / 2
    budget.note("copy", half)
    budget.note("copy", half + 1)
    assert budget.refusal() is None, "a run's newer cost replaces its older one"
    budget.note("temporary", half)
    assert budget.refusal() == BUDGET_SPENT, "a copy and a temporary helper add up"

    budget.note("copy", half - 1)
    assert budget.refusal() == BUDGET_SPENT, "a later reading that knows less"
