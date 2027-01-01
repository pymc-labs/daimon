"""Unit tests for daimon.core.turn.admission.admit -- the D-01 stage-one
chokepoint: identity -> config cascade -> missing-config bail -> MA
resolve+retrieve -> balance gate -> cap gate.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import partial
from pathlib import Path
from typing import Any, Literal
from unittest.mock import AsyncMock

import pytest
from anthropic.types.beta import BetaManagedAgentsAgent, BetaManagedAgentsCustomSkill
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.billing import BillingConfig
from daimon.core.capability_tools import CAPABILITY_TOOLS
from daimon.core.channel_budget_notice import BudgetNotice, drain_budget_notices
from daimon.core.config import AnthropicSettings, DatabaseSettings, McpSettings, Settings
from daimon.core.direct_messages import start_dm
from daimon.core.features.registry import DEFAULT
from daimon.core.features.service import set_workspace_feature
from daimon.core.features.snapshot import CACHE
from daimon.core.features.tool_gate import SESSION_KEPT_TOOLS
from daimon.core.ma_resolver import MAResolverMissError, ResolverCache, new_resolver_cache
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.scope import ChannelScopeRef
from daimon.core.stores import connection_moves, connections, external_ids
from daimon.core.stores.access_policy import AccessPolicyUnreadable
from daimon.core.stores.accounts import set_role
from daimon.core.stores.domain import FeatureTarget, FundingMode, HostRule, Role, TenantRow
from daimon.core.stores.external_ids import EMAIL, IMPORTED, ExternalId
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.tenants import set_funding_mode
from daimon.core.stores.thread_agent_bindings import upsert_responder_binding
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    MissingTurnConfigError,
    admit,
)
from daimon.core.turn.ceiling import TURN_CEILING_S, turn_deadline
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.builders import admit_chat, plain_turn_deps
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.shared_helpers import settings as make_settings
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    MARouter,
    build_fake_anthropic,
    list_response,
    make_fake_ma_handler,
    skill_response,
)
from pydantic import HttpUrl, PostgresDsn, SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from daimon.testing.factories import (  # isort: skip
    make_account,
    make_channel_budget,
    make_ledger_entry,
    make_platform_principal,
    make_tenant,
    make_tenant_config,
    make_monthly_limit,
)
from daimon.testing.access_policy import seed_access_policy

_tenant_config = partial(make_tenant_config, agent_name="daimon", environment_name="default")


_NOW = datetime(2026, 7, 28, tzinfo=UTC)
_MONTH = timedelta(days=40)


def _archived_agent_router(*, tenant_id: uuid.UUID, dead_agent: BetaManagedAgentsAgent) -> MARouter:
    """Router with a live environment plus a retrieve-only archived agent.

    Deliberately has no agent LIST route: the resolver's TTL-cache hit
    returns the dead agent's id without ever calling the tag lookup,
    mirroring the real staleness -- an id cached while the agent was live,
    archived since.
    """
    env = ma_environment(id="env_1", name="default", tenant_id=tenant_id)
    router = MARouter()
    router.add_agent(dead_agent)
    router.add_environment_list(env)
    router.add_environment(env)
    return router


def _billing_config() -> BillingConfig:
    return BillingConfig(
        secret_key=SecretStr("sk_test"),
        webhook_secret=SecretStr("whsec_test"),
        prices={10: "price_10", 25: "price_25", 50: "price_50", 100: "price_100"},
        success_url="https://example.com/billing/success",
        cancel_url="https://example.com/billing/cancel",
    )


def _deps(
    *,
    sessionmaker: async_sessionmaker[AsyncSession],
    defaults_root: Path,
    router: MARouter,
    billing_config: BillingConfig | None = None,
    resolver_cache: ResolverCache | None = None,
    native_member_admin: bool | None = None,
) -> TurnDeps:
    return plain_turn_deps(
        build_fake_anthropic(router.dispatch),
        sessionmaker,
        membership_resolver=CachedMembershipResolver(
            AsyncMock(return_value=Membership(is_member=True, is_admin=native_member_admin))
        )
        if native_member_admin is not None
        else None,
        resolver_cache=resolver_cache if resolver_cache is not None else new_resolver_cache(),
        defaults_root=defaults_root,
        billing_config=billing_config,
    )


async def test_admission_names_a_pinned_channels_backend_before_it_refuses(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A turn refused at admission still says which backend its channel is pinned to, so
    its failure log and alerts split by provider instead of reading `unknown`."""
    from daimon.core.channel_backend import channel_ref, set_channel_backend
    from daimon.core.turn.outcomes import TurnObservation, current_outcome
    from mux.contracts.config import BackendConfig

    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await set_channel_backend(
        db_session,
        channel_ref(tenant.id, tenant.platform, "chan-1"),
        BackendConfig(backend="gemini", profile="gemini.inline_reuse", model="gemini-3.8-flash"),
    )
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router),
        channel_backends=True,
    )
    observation = TurnObservation(db_session_factory, tenant.id, tenant.platform, "chan-1")
    token = current_outcome.set(observation)
    try:
        with pytest.raises(AdmissionDenied) as refused:
            await admit(
                deps,
                event_role_ids=None,
                origin="chat",
                tenant_id=tenant.id,
                requester_org=RequesterOrg.HOST,
                platform=tenant.platform,
                external_user_id="user-1",
                channel_id="chan-1",
                now=_NOW,
            )
    finally:
        current_outcome.reset(token)
    assert refused.value.reason == "backend_unsupported", "the pinned provider is not set up here"
    assert observation.backend == "gemini/gemini.inline_reuse", (
        "the backend should be named before any admission refusal"
    )


async def test_a_turn_no_person_pays_for_skips_only_the_spend_gate(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """An over-balance tenant still admits an exempt turn, and its helpers inherit it."""
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="agent_chat",
        attended=False,
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform=tenant.platform,
        external_user_id="user-1",
        channel_id="chan-1",
        now=_NOW,
        billing_exempt="mcp-internal-caller",
    )
    assert admission.billing_exempt == "mcp-internal-caller", "the exemption is admitted"
    assert admission.request is not None, "admit keeps what it was called with"
    assert admission.request.billing_exempt == "mcp-internal-caller", "a helper inherits it"


async def test_a_claude_turn_keeps_its_anthropic_environment_after_selfhosted_init(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """`daimon selfhosted init` names its environment record after the default one: a turn
    answered on Claude still runs in the Anthropic environment of that name."""
    from daimon.core.stores.selfhosted_resources import SelfHostedEnvironments

    from ..stores.test_selfhosted_resources import environment_spec, scope

    tenant = await make_tenant(db_session)
    operator = await make_account(db_session, tenant=tenant)
    await _tenant_config(db_session, tenant=tenant)
    await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode="operator_funded")
    await db_session.commit()
    await SelfHostedEnvironments(db_session_factory).create(
        scope(str(tenant.id), str(operator.id)), environment_spec("default"), key="init"
    )
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform=tenant.platform,
        external_user_id="user-1",
        channel_id="chan-1",
        now=_NOW,
    )
    assert (admission.agent.id, admission.environment.id) == ("ag_1", "env_1")


async def test_a_caller_with_no_person_runs_under_its_own_account_and_records_none(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="agent_chat",
        attended=False,
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="cli",
        external_user_id="operator",
        channel_id="chan-1",
        now=_NOW,
        billing_exempt="mcp-internal-caller",
        personless_account_id=account.id,
    )
    assert admission.account_id == account.id, "the turn runs under the caller's own account"
    assert admission.request is not None, "admit keeps what it was called with"
    assert admission.request.personless_account_id == account.id, "a helper runs under it too"
    async with db_session_factory() as s:
        made = await s.scalar(
            text("SELECT count(*) FROM platform_principals WHERE tenant_id = :t"), {"t": tenant.id}
        )
    assert made == 0, "no person record is made for a caller with no person"


@pytest.mark.parametrize(
    ("channel_id", "budgeted"), [("ch:conversation", None), ("chan-1", "chan-1")]
)
async def test_an_agent_chat_outside_a_channel_counts_toward_no_channel_budget(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    channel_id: str,
    budgeted: str | None,
) -> None:
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="agent_chat",
        attended=False,
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform=tenant.platform,
        external_user_id="user-1",
        channel_id=channel_id,
        now=_NOW,
        billing_exempt="mcp-internal-caller",
    )
    assert admission.budget_channel_id == budgeted, "the key's channel, else none as on Claude"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_admit_over_balance_tenant_raises_admission_denied_balance_depleted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
) -> None:
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await db_session.commit()
    # No ledger entry seeded -> balance is 0 -> over-balance.

    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, platform=platform, now=_NOW)

    assert exc_info.value.reason == "balance_depleted", (
        "an over-balance tenant must raise AdmissionDenied(reason='balance_depleted')"
    )
    # It never had credit: the refusal says so rather than that it "ran out".
    assert exc_info.value.cause == "no_credit_yet"

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    async with db_session_factory() as session:
        outcomes = await list_for_tenant(session, tenant.id)
    assert len(outcomes) == 1
    assert outcomes[0].reason == "admission_balance_depleted"
    assert outcomes[0].platform == platform
    assert outcomes[0].agent_id == "ag_1"
    assert outcomes[0].account_id is not None


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
@pytest.mark.parametrize("funding_mode", ["prepaid", "operator_funded"])
async def test_admit_over_limit_user_raises_admission_denied_cap_exceeded(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
    funding_mode: FundingMode,
) -> None:
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    if funding_mode == "prepaid":
        await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    else:
        await set_funding_mode(db_session, tenant_id=tenant.id, funding_mode=funding_mode)
    await make_monthly_limit(db_session, tenant=tenant, amount=Decimal("0"), now=_NOW - _MONTH)
    await db_session.commit()

    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
        billing_config=_billing_config(),
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, platform=platform, now=_NOW)

    assert exc_info.value.reason == "cap_exceeded", (
        "a user past their monthly limit must raise AdmissionDenied(reason='cap_exceeded')"
    )

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    async with db_session_factory() as session:
        outcomes = await list_for_tenant(session, tenant.id)
    assert len(outcomes) == 1
    assert outcomes[0].reason == "admission_cap_exceeded"
    assert outcomes[0].platform == platform
    assert outcomes[0].agent_id == "ag_1"
    assert outcomes[0].account_id is not None


async def _funded_tenant_with_spent_channel(session: AsyncSession) -> TenantRow:
    tenant = await make_tenant(session)
    await _tenant_config(session, tenant=tenant)
    await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
    await make_ledger_entry(
        session, tenant=tenant, delta_usd=Decimal("-1"), channel_id="chan-1", occurred_at=_NOW
    )
    return tenant


def _router_for(tenant: TenantRow) -> MARouter:
    return resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )


@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_admit_refuses_a_turn_in_a_channel_over_its_budget(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
) -> None:
    tenant = await _funded_tenant_with_spent_channel(db_session)
    await make_channel_budget(db_session, tenant=tenant, platform=platform, limit_usd=Decimal("1"))
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_router_for(tenant)
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, platform=platform, thread_id="thread-1", now=_NOW)
    assert exc_info.value.reason == "channel_budget_exceeded"

    from daimon.core.stores.turn_outcomes import list_for_tenant
    from daimon.core.turn.outcomes import drain_outcomes

    await drain_outcomes()
    async with db_session_factory() as session:
        outcomes = await list_for_tenant(session, tenant.id)
    assert [o.reason for o in outcomes] == ["admission_channel_budget_exceeded"], (
        "a budget refusal is recorded as its own outcome"
    )


async def test_a_budget_refusal_sends_the_notice_unless_the_tenant_opted_out(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _funded_tenant_with_spent_channel(db_session)
    await make_channel_budget(db_session, tenant=tenant, limit_usd=Decimal("1"))
    admin = await make_platform_principal(
        db_session, platform="discord", external_id="u-admin", tenant=tenant
    )
    await set_role(db_session, admin.account_id, Role.ADMIN)
    await db_session.commit()
    sent: list[BudgetNotice] = []
    release = asyncio.Event()

    async def notifier(notice: BudgetNotice) -> int:
        await release.wait()
        sent.append(notice)
        return 1

    base = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_router_for(tenant)
    )
    args = {
        "tenant_id": tenant.id,
        "platform": "discord",
        "external_user_id": "user-1",
        "event_role_ids": None,
        "requester_org": RequesterOrg.HOST,
    }
    await set_workspace_feature(
        db_session,
        None,
        tenant_id=tenant.id,
        platform="discord",
        key="budget_notices",
        value="off",
        account_id=None,
        surface="cli",
    )
    await db_session.commit()
    opted_out = replace(base, budget_notifier=notifier)
    with pytest.raises(AdmissionDenied):
        await admit(opted_out, origin="chat", **args, channel_id="chan-1", now=_NOW)
    release.set()
    await drain_budget_notices()
    assert sent == [], "an opted-out tenant gets no notice"

    await set_workspace_feature(
        db_session,
        None,
        tenant_id=tenant.id,
        platform="discord",
        key="budget_notices",
        value=DEFAULT,
        account_id=None,
        surface="cli",
    )
    await db_session.commit()
    release.clear()
    with pytest.raises(AdmissionDenied) as exc_info:
        await admit(
            replace(base, budget_notifier=notifier),
            origin="chat",
            **args,
            channel_id="chan-1",
            now=_NOW,
        )
    assert exc_info.value.reason == "channel_budget_exceeded", "the notice leaves the refusal as is"
    assert sent == [], "the refusal returns while the notice is still being sent"
    release.set()
    await drain_budget_notices()
    assert [(n.channel_id, n.recipient_ids) for n in sent] == [("chan-1", ("u-admin",))]


async def test_admit_attributes_the_channel_and_a_dm_to_its_source(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _funded_tenant_with_spent_channel(db_session)
    await db_session.commit()
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_router_for(tenant),
    )
    args = {
        "tenant_id": tenant.id,
        "platform": "discord",
        "external_user_id": "user-1",
        "event_role_ids": None,
        "requester_org": RequesterOrg.HOST,
    }

    unbudgeted = await admit(deps, origin="chat", **args, channel_id="chan-1", now=_NOW)
    assert unbudgeted.budget_channel_id == "chan-1", "no budget row admits, and still attributes"

    await make_channel_budget(db_session, tenant=tenant, limit_usd=Decimal("0"))
    await db_session.commit()
    dm = await admit(
        deps,
        origin="chat",
        **args,
        channel_id="dm-chan",
        is_dm=True,
        verified_membership=True,
        now=_NOW,
    )
    assert dm.budget_channel_id is None, "a DM with no source channel is unattributed"
    moved = await admit(
        deps,
        origin="chat",
        **args,
        channel_id="dm-chan",
        is_dm=True,
        verified_membership=True,
        dm_source_channel_id="chan-2",
        now=_NOW,
    )
    assert moved.budget_channel_id == "chan-2", "a moved DM counts toward the channel it came from"
    assert moved.origin_channel_id == "dm-chan", "the seal still sees the DM, not its source"
    with pytest.raises(AdmissionDenied) as exc_info:
        await admit(
            deps,
            origin="chat",
            **args,
            channel_id="dm-chan",
            is_dm=True,
            verified_membership=True,
            dm_source_channel_id="chan-1",
            now=_NOW,
        )
    assert exc_info.value.reason == "channel_budget_exceeded", "and is gated by its budget"


async def test_admit_gate_order_channel_budget_wins_over_allowance(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _funded_tenant_with_spent_channel(db_session)
    await make_monthly_limit(db_session, tenant=tenant, amount=Decimal("0"), now=_NOW - _MONTH)
    await make_channel_budget(db_session, tenant=tenant, limit_usd=Decimal("0"))
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_router_for(tenant),
        billing_config=_billing_config(),
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)
    assert exc_info.value.reason == "channel_budget_exceeded"


async def test_admit_missing_agent_only_raises_missing_turn_config_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await make_tenant_config(db_session, tenant=tenant, agent_name=None, environment_name="default")
    await db_session.commit()

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=MARouter(),
    )

    with pytest.raises(MissingTurnConfigError) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)

    assert exc_info.value.missing == ("agent",), (
        "channel with only agent unresolved must report missing == ('agent',)"
    )


async def test_admit_missing_agent_and_environment_raises_missing_turn_config_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await db_session.commit()  # no tenant config row at all -> both unresolved

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=MARouter(),
    )

    with pytest.raises(MissingTurnConfigError) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)

    assert exc_info.value.missing == ("agent", "environment"), (
        "channel with both unresolved must report missing == ('agent', 'environment')"
    )


async def test_admit_unresolvable_tag_propagates_ma_resolver_miss_error(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A configured tag with no live MA resource and an empty defaults tree
    (apply_callable is a no-op) must raise MAResolverMissError unwrapped."""
    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="ghost-agent", environment_name="ghost-env"
    )
    await db_session.commit()

    router = MARouter()
    router.add("GET", r"/v1/agents", lambda req, _m: list_response([]))
    router.add("GET", r"/v1/environments", lambda req, _m: list_response([]))

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,  # empty tree: apply_callable is a real no-op
        router=router,
    )

    with pytest.raises(MAResolverMissError) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)

    assert exc_info.value.kind == "agent", (
        "agent is resolved before environment; the miss must surface for 'agent' first"
    )


async def test_admit_happy_path_returns_admission_with_retrieved_agent_and_account(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()

    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
    )

    admission = await admit_chat(deps, tenant, now=_NOW)

    assert isinstance(admission, Admission), "admit() must return an Admission on the happy path"
    assert admission.agent.name == "daimon", "agent.name must come from a real agents.retrieve"
    assert admission.agent.model.id == "claude-sonnet-4-6", (
        "agent.model.id must come from a real agents.retrieve"
    )
    async with db_session_factory() as s:
        from daimon.core.stores.identity import get_or_create_platform_principal

        principal = await get_or_create_platform_principal(
            s, tenant_id=tenant.id, platform="discord", external_id="user-1"
        )
    assert admission.account_id == principal.account_id, (
        "account_id must match the principal resolved for this (platform, external_id)"
    )


@pytest.mark.parametrize(
    ("platform", "move_fails"),
    [
        ("discord", False),
        ("slack", False),
        ("teams", False),
        pytest.param("discord", True, marks=pytest.mark.fresh_schema),
    ],
)
async def test_a_first_message_is_answered_and_takes_the_links_held_for_its_sender(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
    move_fails: bool,
) -> None:
    """A failed move leaves the link held and the turn admitted."""
    tenant = await _seed_admittable_tenant(db_session, policy=None, platform=platform)
    tie = ExternalId(EMAIL, "held@example.com", IMPORTED, None, platform, "user-1")
    await external_ids.add_if_free(db_session, tenant_id=tenant.id, account_id=None, tie=tie)
    if move_fails:
        await db_session.execute(
            text("ALTER TABLE account_external_ids ADD CONSTRAINT refuse CHECK (kind <> 'email')")
        )
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    with capture_logs() as logs:
        admission = await admit_chat(deps, tenant, platform=platform, now=_NOW)

    async with db_session_factory() as session:
        email = await external_ids.get(session, account_id=admission.account_id, kind=EMAIL)
        held = await external_ids.held(
            session, tenant_id=tenant.id, platform=platform, platform_user_id="user-1"
        )
    assert (None if email is None else email.value, [t.value for t in held]) == (
        (None, ["held@example.com"]) if move_fails else ("held@example.com", [])
    )
    said = [line for line in logs if line["event"] == "identity.held_links_not_moved"]
    assert len(said) == int(move_fails)
    assert "held@example.com" not in str(logs), "the log names no email"


async def test_a_turn_begins_on_the_agent_without_its_outside_server(
    committing_sessionmaker: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """A server someone still put in the definition is the agent's connection by its next turn."""
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        await _tenant_config(session, tenant=tenant)
        await make_ledger_entry(session, tenant=tenant, delta_usd=Decimal("10"))
    state = FakeMAState()
    agent = ma_agent(
        id="ag_1",
        name="daimon",
        tenant_id=tenant.id,
        mcp_servers=[{"type": "url", "name": "docs", "url": "https://docs.example.com/mcp"}],
    )
    state.agents["ag_1"] = agent.model_dump(mode="json")
    environment = ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    router, fake = MARouter(), make_fake_ma_handler(state)
    router.add_environment_list(environment)
    router.add_environment(environment)
    for method in ("GET", "POST"):
        router.add(method, r"/v1/agents.*", lambda request, _: fake(request))
    deps = plain_turn_deps(
        build_fake_anthropic(router.dispatch),
        committing_sessionmaker,
        resolver_cache=new_resolver_cache(),
        defaults_root=tmp_path,
    )
    mcp = McpSettings(public_url=HttpUrl("https://daimon.example.com/mcp"))
    deps = replace(deps, settings=make_settings().model_copy(update={"mcp": mcp}))

    admission = await admit_chat(deps, tenant, now=_NOW)

    assert admission.agent.mcp_servers == [], "the turn no longer mounts it"
    async with committing_sessionmaker() as session:
        [row] = await connection_moves.list_moves(session, tenant_id=tenant.id, agent_id="ag_1")
        [conn] = await connections.list_connections(session, tenant_id=tenant.id)
    assert (row.name, row.connection_id) == ("docs", conn.id)
    assert conn.url == "https://docs.example.com/mcp"


async def test_admission_limits_follow_their_settings(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Defaults stay 45 minutes and 5 messages; workspace settings change them.

    A retained authority deadline still caps the longer time limit.
    """
    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)

    async def admitted() -> Admission:
        admission = await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="user-1",
            channel_id="chan-1",
            now=_NOW,
        )
        assert isinstance(admission, Admission), "the turn is admitted"
        return admission

    first = await admitted()
    assert first.answer_message_cap == 5, "an answer may post 5 messages by default"
    assert first.turn_ceiling_s == TURN_CEILING_S == 45 * 60.0, "the default stays 45 minutes"
    await set_workspace_feature(
        db_session,
        None,
        tenant_id=tenant.id,
        platform="discord",
        key="turn_time_limit",
        value="30",
        account_id=None,
        surface="cli",
    )
    await db_session.commit()
    await set_workspace_feature(
        db_session,
        None,
        tenant_id=tenant.id,
        platform="discord",
        key="answer_messages",
        value="10",
        account_id=None,
        surface="cli",
    )
    await db_session.commit()
    later = await admitted()
    assert later.answer_message_cap == 10, "a workspace setting raises the answer message cap"
    shortened = later.turn_ceiling_s
    assert shortened == 30 * 60.0, "a workspace setting of 30 minutes shortens the turn"
    capped = turn_deadline(
        now=_NOW, ceiling_s=shortened, authority_deadline=_NOW + timedelta(minutes=10)
    )
    assert capped == _NOW + timedelta(minutes=10), "retained authority still caps the limit"


async def test_unattended_turns_read_their_own_time_limit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A wake or routine follows `unattended_time_limit`, a person's message `turn_time_limit`."""
    tenant = await make_tenant(db_session)
    await make_tenant_config(
        db_session, tenant=tenant, agent_name="daimon", environment_name="default"
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)

    async def ceiling(origin: str, attended: bool | None = None) -> float:
        admission = await admit(
            deps,
            event_role_ids=None,
            origin=origin,
            attended=attended,
            tenant_id=tenant.id,
            requester_org=RequesterOrg.HOST,
            platform="discord",
            external_user_id="user-1",
            channel_id="chan-1",
            now=_NOW,
        )
        assert isinstance(admission, Admission), "the turn is admitted"
        return admission.turn_ceiling_s

    for origin in ("chat", "routine", "watch_fired"):
        assert await ceiling(origin) == TURN_CEILING_S, f"{origin} keeps 45 minutes by default"
    for minutes, key in (("20", "unattended_time_limit"), ("30", "turn_time_limit")):
        await set_workspace_feature(
            db_session,
            None,
            tenant_id=tenant.id,
            platform="discord",
            key=key,
            value=minutes,
            account_id=None,
            surface="cli",
        )
        await db_session.commit()
    assert await ceiling("chat") == 30 * 60.0, "a person's message follows the answer time limit"
    assert await ceiling("handoff") == 30 * 60.0, "a hand-over is a person's message"
    assert await ceiling("routine") == 20 * 60.0, "a routine follows the unattended run limit"
    for origin in ("timer", "watch_fired", "watch_report", "job_finished"):
        assert await ceiling(origin, attended=False) == 20 * 60.0, f"a {origin} wake follows it"
    for origin in ("confirmed_call", "private_input_applied", "github_access_ready"):
        assert await ceiling(origin, attended=True) == 30 * 60.0, (
            f"{origin} resumes for a person who is waiting: the answer time limit"
        )
    assert await ceiling("chat", attended=False) == 20 * 60.0, "an unattended chat turn follows it"


async def test_admit_reads_the_daimon_tools_the_agent_has_ask_or_deny_rules_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.authz import Subject
    from daimon.core.stores import agent_tool_rules
    from daimon.core.tool_safety import ToolSafetyPolicy

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    for key, rule in (
        ("daimon-mcp/hubspot_update_objects", "ask"),
        ("daimon-mcp/get_session", "allow"),
        ("linear/create_issue", "deny"),
    ):
        await agent_tool_rules.set_rule(
            db_session,
            tenant_id=tenant.id,
            agent_id="ag_1",
            agent_name="daimon",
            tool_key=key,
            server_url="https://mcp.example/mcp",
            rule=rule,  # type: ignore[arg-type]
            set_by="admin",
            actor=Subject(is_admin=True),
        )
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    admitted: dict[str, frozenset[str]] = {}
    for label, policy in (
        ("rules on", ToolSafetyPolicy(enabled=True, agent_rules=True)),
        ("rules off", ToolSafetyPolicy(enabled=True)),
        ("safety off", ToolSafetyPolicy()),
    ):
        admission = await admit_chat(replace(deps, tool_safety=policy), tenant, now=_NOW)
        admitted[label] = admission.daimon_rule_tools
    assert admitted == {
        "rules on": frozenset({"hubspot_update_objects"}),
        "rules off": frozenset(),
        "safety off": frozenset(),
    }


async def test_admission_reads_agent_rules_only_when_tool_safety_and_rules_are_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Flags off cost no rule query, at admit or at reauthorize; on costs one each."""
    from daimon.core.authz import Subject
    from daimon.core.stores import agent_tool_rules
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.admission import reauthorize
    from sqlalchemy import event

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    statements: list[str] = []

    def count(conn, cursor, statement, parameters, context, executemany):  # type: ignore[no-untyped-def]
        if "agent_tool_rules" in statement:
            statements.append(statement)

    engine = db_session.bind.engine.sync_engine  # type: ignore[union-attr]
    event.listen(engine, "before_cursor_execute", count)
    try:

        async def admit_with(policy: ToolSafetyPolicy) -> tuple[TurnDeps, Admission]:
            scoped = replace(deps, tool_safety=policy)
            return scoped, await admit_chat(scoped, tenant, now=_NOW)

        for policy in (ToolSafetyPolicy(), ToolSafetyPolicy(enabled=True)):
            scoped, admission = await admit_with(policy)
            await reauthorize(scoped, admission)
            assert statements == [], f"{policy}: no rule may be read"
        on = ToolSafetyPolicy(enabled=True, agent_rules=True)
        scoped, admission = await admit_with(on)
        assert len(statements) == 1 and admission.daimon_rule_tools == frozenset()
        same = await reauthorize(scoped, admission)
        assert len(statements) == 2 and same is admission, "unchanged rules return the admission"

        # A rule set after admission reaches the next reauthorize (nested runs, retries).
        async with db_session_factory() as other, other.begin():
            await agent_tool_rules.set_rule(
                other,
                tenant_id=tenant.id,
                agent_id="ag_1",
                agent_name="daimon",
                tool_key="daimon-mcp/hubspot_update_objects",
                channel_id="chan-1",
                server_url="https://mcp.example/mcp",
                rule="deny",
                set_by="admin",
                actor=Subject(is_admin=True),
            )
        fresh = await reauthorize(scoped, admission)
        assert fresh.daimon_rule_tools == frozenset({"hubspot_update_objects"})
        assert admission.daimon_rule_tools == frozenset(), "the old admission is not mutated"
    finally:
        event.remove(engine, "before_cursor_execute", count)


async def test_a_tenant_whose_credit_ran_out_is_refused_without_the_no_credit_yet_cause(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.stores import tenant_ledger

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    # Signup credit, then spent: the balance is 0 but it had credit.
    for delta, reason in ((Decimal("1"), "trial"), (Decimal("-1"), "usage")):
        await tenant_ledger.insert_entry(
            db_session,
            tenant_id=tenant.id,
            delta_usd=delta,
            reason=reason,
            idempotency_key=f"{reason}:{tenant.id}",
        )
    await db_session.commit()
    async with db_session_factory() as session:
        assert await tenant_ledger.ever_credited(session, tenant_id=tenant.id)
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)
    assert (exc_info.value.reason, exc_info.value.cause) == ("balance_depleted", None)


async def test_admit_gate_order_config_bail_wins_over_over_balance(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A tenant that is both over-balance AND mis-configured must see the
    config error -- config bail runs before the balance gate."""
    tenant = await make_tenant(db_session)
    # No tenant config row at all -> both agent/environment unresolved.
    # No ledger entry -> also over-balance.
    await db_session.commit()

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=MARouter(),
    )

    with pytest.raises(MissingTurnConfigError):
        await admit_chat(deps, tenant, now=_NOW)


async def test_admit_raises_resolver_miss_when_the_resolved_agent_is_archived(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A resolved agent id that was live when cached but has since been
    archived out of band must raise MAResolverMissError -- the resolver's own
    liveness step never runs on this path (admission always passes
    cached_id=None), so a TTL-cache hit can hand back a dead id unchecked."""
    tenant = await make_tenant(db_session)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-1"),
        tenant_id=tenant.id,
        agent_name="doomed-agent",
        environment_name="default",
    )
    await db_session.commit()

    dead_agent = ma_agent(
        id="ag_dead",
        name="doomed-agent",
        tenant_id=tenant.id,
        archived_at=datetime(2026, 7, 30, tzinfo=UTC),
    )
    router = _archived_agent_router(tenant_id=tenant.id, dead_agent=dead_agent)
    cache = new_resolver_cache()
    cache[(tenant.id, "agent", "doomed-agent")] = "ag_dead"

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
        resolver_cache=cache,
    )

    with pytest.raises(MAResolverMissError) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)

    assert exc_info.value.kind == "agent", (
        "an archived agent must raise the agent-kind resolver miss"
    )
    assert exc_info.value.daimon_tag == "doomed-agent", (
        "the raised error must name the scoped agent tag the channel resolved to"
    )
    assert (tenant.id, "agent", "doomed-agent") not in cache


async def test_admit_keeps_references_to_a_converted_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A convert archives the Managed Agents copy; the channel's name now means the record."""
    from daimon.core.turn import selfhosted_records

    async def converted(*_args: object) -> bool:
        return True

    monkeypatch.setattr(selfhosted_records, "names_a_record", converted)
    tenant = await make_tenant(db_session)
    scope = ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-1")
    await set_fields(
        db_session, scope=scope, tenant_id=tenant.id, agent_name="moved", environment_name="default"
    )
    await db_session.commit()
    dead = ma_agent(
        id="ag_dead",
        name="moved",
        tenant_id=tenant.id,
        archived_at=datetime(2026, 7, 30, tzinfo=UTC),
    )
    cache = new_resolver_cache()
    cache[(tenant.id, "agent", "moved")] = "ag_dead"
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_archived_agent_router(tenant_id=tenant.id, dead_agent=dead),
        resolver_cache=cache,
    )

    with pytest.raises(MAResolverMissError):
        await admit_chat(deps, tenant, now=_NOW)

    async with db_session_factory() as s:
        assert await get_scope(s, scope=scope) is not None, "the channel still names it"


async def test_admit_invalidates_archived_environment_cache(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await make_tenant(db_session)
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-1"),
        tenant_id=tenant.id,
        agent_name="daimon",
        environment_name="archived-env",
    )
    await db_session.commit()
    agent = ma_agent(id="ag_live", name="daimon", tenant_id=tenant.id)
    environment = ma_environment(
        id="env_dead",
        name="archived-env",
        tenant_id=tenant.id,
        archived_at="2026-07-30T00:00:00Z",
    )
    router = MARouter()
    router.add_agent(agent)
    router.add_environment(environment)
    cache = new_resolver_cache()
    cache[(tenant.id, "agent", "daimon")] = agent.id
    cache[(tenant.id, "environment", "archived-env")] = environment.id
    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
        resolver_cache=cache,
    )

    with pytest.raises(MAResolverMissError) as exc_info:
        await admit_chat(deps, tenant, now=_NOW)

    assert exc_info.value.kind == "environment"
    assert (tenant.id, "environment", "archived-env") not in cache


async def test_admit_clears_the_scope_row_that_named_an_archived_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The self-heal clears every channel-scope row in the tenant naming the
    archived agent -- not just the channel that triggered this turn -- while
    leaving a row naming a different agent untouched."""
    tenant = await make_tenant(db_session)
    # The channel this turn resolves through: agent_name + environment_name.
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-1"),
        tenant_id=tenant.id,
        agent_name="doomed-agent",
        environment_name="default",
    )
    # A second channel naming the same dead agent with no other field set --
    # clearing agent_name leaves nothing, so the row must auto-delete.
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-2"),
        tenant_id=tenant.id,
        agent_name="doomed-agent",
    )
    # A third channel naming a different agent -- must survive the clear.
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-3"),
        tenant_id=tenant.id,
        agent_name="other-agent",
    )
    await db_session.commit()

    dead_agent = ma_agent(
        id="ag_dead",
        name="doomed-agent",
        tenant_id=tenant.id,
        archived_at=datetime(2026, 7, 30, tzinfo=UTC),
    )
    router = _archived_agent_router(tenant_id=tenant.id, dead_agent=dead_agent)
    cache = new_resolver_cache()
    cache[(tenant.id, "agent", "doomed-agent")] = "ag_dead"

    deps = _deps(
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=router,
        resolver_cache=cache,
    )

    with pytest.raises(MAResolverMissError):
        await admit_chat(deps, tenant, now=_NOW)

    async with db_session_factory() as s:
        chan1 = await get_scope(s, scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-1"))
        chan2 = await get_scope(s, scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-2"))
        chan3 = await get_scope(s, scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="chan-3"))

    assert chan1 is not None and chan1.agent_name is None, (
        "the triggering channel's agent_name must be cleared; environment_name "
        "survives so the row itself is not deleted"
    )
    assert chan2 is None, (
        "a second channel naming the same dead agent with agent_name as its "
        "only field must be deleted outright once that field is cleared"
    )
    assert chan3 is not None and chan3.agent_name == "other-agent", (
        "a channel naming a different agent must be untouched by the tenant-wide clear"
    )


@pytest.mark.parametrize("role", ["admin", "user"])
async def test_role_is_persisted_even_when_configuration_blocks_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    role: str,
) -> None:
    from daimon.core.stores.accounts import get_account, set_role
    from daimon.core.stores.domain import Role
    from daimon.core.stores.identity import get_or_create_platform_principal

    tenant = await make_tenant(db_session, platform="slack")
    principal = await get_or_create_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U_CURRENT"
    )
    await set_role(db_session, principal.account_id, Role.USER if role == "admin" else Role.ADMIN)
    await db_session.commit()
    with pytest.raises(MissingTurnConfigError):
        await admit_chat(
            _deps(sessionmaker=db_session_factory, router=MARouter(), defaults_root=tmp_path),
            tenant,
            platform="slack",
            external_user_id="U_CURRENT",
            channel_id="C_CHANNEL",
            thread_id="100.01",
            role=Role(role),
            now=_NOW,
        )
    db_session.expire_all()
    account = await get_account(db_session, principal.account_id)
    assert account is not None and account.role == Role(role), (
        "successful role refresh precedes all turn gates"
    )


async def test_setup_admission_uses_bound_identity_and_leaves_missing_target_unchanged(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant, agent_name="specialist")
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="C_PARENT",
        thread_id="SETUP",
        responder_ma_agent_id="ag_exact",
        responder_name="daimon",
        configuration_target_ma_agent_id="ag_deleted",
        configuration_target_name="specialist",
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    responder = ma_agent(
        id="ag_exact",
        name="daimon",
        tenant_id=tenant.id,
        metadata={"daimon_managed": "true"},
        created_at=_NOW,
    )
    environment = ma_environment(
        id="env_science", name="default", tenant_id=tenant.id, created_at=_NOW.isoformat()
    )
    router = MARouter()
    router.add_agent(responder)
    router.add_environment_list(environment)
    router.add_environment(environment)
    admission = await admit_chat(
        _deps(sessionmaker=db_session_factory, router=router, defaults_root=tmp_path),
        tenant,
        external_user_id="MEMBER",
        channel_id="C_PARENT",
        thread_id="SETUP",
        now=_NOW,
    )
    assert admission.agent.id == "ag_exact", "setup never resolves the parent specialist"
    assert admission.config.answer_source == "thread"
    assert admission.config.configuration_target_ma_agent_id == "ag_deleted", (
        "missing target remains identifiable"
    )
    assert admission.environment.id == "env_science", "environment retains its existing resolution"


@pytest.mark.parametrize("kind", ["handoff", "owner"])
async def test_old_handoff_binding_uses_the_room_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    kind: Literal["handoff", "owner"],
) -> None:
    """An old room handoff binding cannot override the current answer rule."""
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="C_PARENT",
        thread_id="HANDED_OVER",
        responder_ma_agent_id="ag_stats",
        responder_name="stats-bot",
        kind=kind,
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    stats = ma_agent(id="ag_stats", name="stats-bot", tenant_id=tenant.id)
    env = ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent(stats)
    daimon = ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id)
    router.add_agent(daimon)
    router.add_agent_list(stats, daimon)
    router.add_environment_list(env)
    router.add_environment(env)

    admission = await admit_chat(
        _deps(sessionmaker=db_session_factory, router=router, defaults_root=tmp_path),
        tenant,
        external_user_id="MEMBER",
        channel_id="C_PARENT",
        thread_id="HANDED_OVER",
        now=_NOW,
    )

    assert admission.agent.id == "ag_1"
    assert admission.config.thread_binding_kind is None
    assert admission.config.agent_name == "daimon"


async def test_old_foreign_handoff_binding_cannot_change_the_room_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A foreign agent named by an old handoff binding is never selected."""
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="C_PARENT",
        thread_id="HANDED_OVER",
        responder_ma_agent_id="ag_foreign",
        responder_name="stats-bot",
        kind="handoff",
    )
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    foreign = ma_agent(id="ag_foreign", name="stats-bot", tenant_id=uuid.uuid4())
    env = ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    router = MARouter()
    router.add_agent(foreign)
    daimon = ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id)
    router.add_agent(daimon)
    router.add_agent_list(foreign, daimon)
    router.add_environment_list(env)
    router.add_environment(env)

    admission = await admit_chat(
        _deps(sessionmaker=db_session_factory, router=router, defaults_root=tmp_path),
        tenant,
        external_user_id="MEMBER",
        channel_id="C_PARENT",
        thread_id="HANDED_OVER",
        now=_NOW,
    )
    assert admission.agent.id == "ag_1"
    assert admission.config.thread_binding_kind is None


async def _seed_admittable_tenant(
    db_session: AsyncSession,
    *,
    policy: TenantAccessPolicy | None,
    platform: str = "discord",
    agent_name: str = "daimon",
) -> TenantRow:
    tenant = await make_tenant(db_session, platform=platform)  # type: ignore[arg-type]
    await _tenant_config(db_session, tenant=tenant, agent_name=agent_name)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    if policy is not None:
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()
    return tenant


def _admittable_router(tenant: TenantRow) -> MARouter:
    return resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )


async def test_a_turn_of_an_agent_held_to_hosts_never_starts_on_another_provider(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Wherever the turn's provider came from: here the agent's own choice is not read at all."""
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.stores import agent_backends

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1"),
        local=1,
        backend="selfhosted",
        digest="d",
        previous_local=None,
        agent_name="daimon",
        preview_digest="p",
        model="gateway/a",
        hosts=HostRule(no_retention=True),
    )
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    with pytest.raises(AdmissionDenied) as refused:
        await admit_chat(deps, tenant, now=_NOW)
    assert (refused.value.reason, refused.value.cause) == ("backend_unsupported", "host_rule")


async def test_a_channel_deployment_is_refused_where_a_channel_switched_a_tool_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A channel's own Gemini or OpenAI deployment is fixed, so a turn there is refused
    rather than run with a tool the channel turned off. An agent's own copy leaves the
    tool out of the reply instead (`runtime_manifest`), as Claude does."""
    from daimon.core.features.model_input import TOOL_KEYS
    from daimon.core.features.snapshot import FeaturePlace
    from daimon.core.turn.admission import place_features, require_tool_limits_hold

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="user-1",
        channel_id="chan-1",
        now=_NOW,
    )

    async def on_gemini() -> Admission:
        CACHE.clear()
        place = FeaturePlace.of(
            tenant.id, "discord", "chan-1", agent_id=admission.agent.id, backend="gemini"
        )
        features = await place_features(deps, place, admission.agent, keys=TOOL_KEYS)
        return replace(admission, features=features)

    await require_tool_limits_hold(deps, await on_gemini())
    await set_feature_value(
        db_session,
        tenant_id=tenant.id,
        target=FeatureTarget("channel", channel_id="chan-1"),
        key="tool.bash",
        value="off",
        set_by=None,
        surface="cli",
    )
    await db_session.commit()
    with pytest.raises(AdmissionDenied) as refused:
        await require_tool_limits_hold(deps, await on_gemini())
    assert (refused.value.reason, refused.value.cause) == ("backend_unsupported", "tool_limits"), (
        "a channel's switched-off tool should refuse the native turn by name"
    )
    own_copy = replace(await on_gemini(), backend_revision_origin="agent")
    await require_tool_limits_hold(deps, own_copy)


async def test_admit_without_the_mcp_servers_setup_keeps_its_tools_until_turned_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A deployment where only the MCP server carries the notebook, report and cloud computer
    settings: the worker admitting the turn leaves that setup to the MCP server and keeps the
    tools, while an Off, locked or not, still hides them."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    worker = Settings.model_validate(
        {
            "database": DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://u:p@localhost/d")),
            "anthropic": AnthropicSettings(api_key=SecretStr("test")),
        }
    )
    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        settings=worker,
    )

    async def hidden() -> frozenset[str]:
        CACHE.clear()
        admission = await admit_chat(deps, tenant, now=_NOW)
        return admission.toolset.hidden_daimon_tools

    async def put(target: FeatureTarget, key: str, value: str, *, locked: bool = False) -> None:
        await set_feature_value(
            db_session,
            tenant_id=tenant.id,
            target=target,
            key=key,
            value=value,
            locked=locked,
            set_by=None,
            surface="cli",
        )
        await db_session.commit()

    tools = {
        key: CAPABILITY_TOOLS[key] - SESSION_KEPT_TOOLS
        for key in ("notebooks", "report_publish", "compute")
    }
    # Cloud computers are Off until a server admin turns them on, as here.
    await put(FeatureTarget("workspace"), "compute", "on")
    kept = await hidden()
    for key, gated in tools.items():
        assert gated and not gated & kept, f"{key} tools hidden: {gated & kept}"
    await put(FeatureTarget("workspace"), "notebooks", "off")
    await put(FeatureTarget("channel", channel_id="chan-1"), "compute", "off", locked=True)
    off = await hidden()
    assert tools["notebooks"] <= off, "a workspace Off hides the notebook tools"
    assert tools["compute"] <= off, "a channel Off, locked, hides the compute tools"
    assert not tools["report_publish"] & off, "report tools stay without an Off"


@pytest.mark.parametrize(("read_on", "expected"), [(False, False), (True, True)])
async def test_admit_turns_channel_skills_off_when_the_agents_own_config_has_read_off(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    read_on: bool,
    expected: bool,
) -> None:
    """`channel_skills` needs the read tool, and the agent's own tool config decides it."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    tools: Any = [
        {
            "type": "agent_toolset_20260401",
            "default_config": {"enabled": True, "permission_policy": {"type": "always_allow"}},
            "configs": [
                {
                    "name": "read",
                    "enabled": read_on,
                    "permission_policy": {"type": "always_allow"},
                }
            ],
        }
    ]
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id, tools=tools),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)

    admission = await admit_chat(deps, tenant, now=_NOW)

    assert admission.features is not None
    assert admission.features.on("channel_skills") is expected
    skill = BetaManagedAgentsCustomSkill(type="custom", skill_id="channel-skill", version="1")
    assert admission.identity.extra_skills([skill], ()) == ((skill,) if expected else ())


@pytest.mark.parametrize("is_dm", [False, True], ids=["channel", "dm"])
@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_admit_adds_the_default_agents_office_skills_on_teams_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
    is_dm: bool,
) -> None:
    """A Teams turn of the seeded agent runs with docx, pptx and xlsx; others run as before.

    They come from `defaults/agents/default.yaml`'s `platforms: [teams]` entries
    and ride the session's skills override, so a Slack or Discord turn adds
    nothing and its agent, skills and session match a deployment without them.
    """
    from daimon.core.defaults.loader import load_platform_skills
    from daimon.core.defaults.metadata import MA_METADATA_KEY_MANAGED

    tenant = await _seed_admittable_tenant(db_session, policy=None, agent_name="default")
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1",
            name="default",
            tenant_id=tenant.id,
            metadata={MA_METADATA_KEY_MANAGED: "true"},
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(
            native_member_admin=False,
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=router,
        ),
        platform_skills=load_platform_skills(Path(__file__).resolve().parents[4] / "defaults"),
    )

    admission = await admit_chat(
        deps, tenant, platform=platform, is_dm=is_dm, verified_membership=True, now=_NOW
    )

    expected = [("anthropic", n) for n in ("docx", "pptx", "xlsx")] if platform == "teams" else []
    assert [(s.type, s.skill_id) for s in admission.channel_skills] == expected, (
        "only a Teams turn adds the Office skills, in a channel and in a DM alike"
    )
    assert admission.platform_skill_ids == {n for _, n in expected}, (
        "the platform's are marked, so a refused one can be left out at create"
    )
    assert admission.agent.skills == [], "the agent itself is never changed"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_admit_adds_the_default_agents_microsoft_365_skill_on_teams_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
) -> None:
    """A Teams turn of the seeded agent runs with the tenant's `microsoft-365` upload.

    It is `platforms: [teams]` in `defaults/agents/default.yaml`, so it is found
    by its seeded title and added after the Office built-ins, while a Slack or
    Discord turn of the same agent adds no skill at all.
    """
    from daimon.core.defaults.loader import load_platform_skills
    from daimon.core.defaults.metadata import (
        MA_METADATA_KEY_MANAGED,
        tenant_scoped_display_title,
    )

    tenant = await _seed_admittable_tenant(db_session, policy=None, agent_name="default")
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1",
            name="default",
            tenant_id=tenant.id,
            metadata={MA_METADATA_KEY_MANAGED: "true"},
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    title = tenant_scoped_display_title(tenant_id=tenant.id, name="microsoft-365")
    router.add(
        "GET",
        r"/v1/skills",
        lambda request, match: list_response([skill_response("skill_m365", title)]),
    )
    deps = replace(
        _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router),
        platform_skills=load_platform_skills(Path(__file__).resolve().parents[4] / "defaults"),
    )

    admission = await admit_chat(deps, tenant, platform=platform, is_dm=False, now=_NOW)

    teams = platform == "teams"
    assert [(s.type, s.skill_id) for s in admission.channel_skills if s.type == "custom"] == (
        [("custom", "skill_m365")] if teams else []
    ), "only a Teams turn adds the seeded microsoft-365 upload"
    assert ("skill_m365" in admission.platform_skill_ids) is teams, (
        "it is marked as the platform's, so a refused one can be left out at create"
    )
    assert admission.agent.skills == [], "the agent itself never carries it"


@pytest.mark.parametrize(
    ("profile", "kept"),
    [
        (None, True),
        ("anthropic.managed_agents", True),
        ("openai.persistent_workspace", True),
        ("gemini.inline_reuse", True),
        ("selfhosted.loop", False),
    ],
)
def test_a_backend_that_reaches_the_loader_gets_a_platforms_skills(
    profile: str | None, kept: bool
) -> None:
    """Self-hosted adds its own (`selfhosted_deployment`), so its turn adds none here."""
    from daimon.core.turn.admission import carries_platform_skills

    assert carries_platform_skills(profile) == kept, profile


async def test_admit_refuses_an_invoker_outside_the_allowlist_before_any_ma_call(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(invoker_user_ids=("staff-1",))
    )
    # An empty router fails any MA call, so a refusal here proves none was made.
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=MARouter())

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, external_user_id="guest-1", now=_NOW, role=Role.USER)

    assert exc_info.value.reason == "invoker_not_allowed"


@pytest.mark.parametrize(
    ("policy", "external_user_id", "role"),
    [
        (None, "anyone", Role.USER),
        (TenantAccessPolicy(invoker_user_ids=("staff-1",)), "staff-1", Role.USER),
        (TenantAccessPolicy(invoker_user_ids=("staff-1",)), "owner-1", Role.ADMIN),
    ],
    ids=["no-policy-is-open", "allowlisted-user", "admin-not-listed"],
)
async def test_admit_admits_whoever_the_policy_allows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy | None,
    external_user_id: str,
    role: Role,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    admission = await admit_chat(
        deps, tenant, external_user_id=external_user_id, now=_NOW, role=role
    )

    assert isinstance(admission, Admission)


async def test_admit_treats_a_missing_live_role_as_non_admin_even_for_a_stored_admin(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A stored admin role may be stale (the user was demoted since), so only a
    live role the adapter passes can exempt a caller from the allowlist."""
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(invoker_user_ids=("staff-1",))
    )
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    # An earlier mention recorded the user as admin.
    await admit_chat(deps, tenant, external_user_id="ex-admin", now=_NOW, role=Role.ADMIN)

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, external_user_id="ex-admin", now=_NOW)

    assert exc_info.value.reason == "invoker_not_allowed", "no live role must mean non-admin"


async def test_admit_gate_order_invoker_refusal_wins_over_missing_config_and_balance(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A refused invoker must not learn the tenant is mis-configured or out of credit."""
    tenant = await make_tenant(db_session)
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(invoker_user_ids=("staff-1",))
    )
    await db_session.commit()
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=MARouter())

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps, tenant, platform="slack", external_user_id="guest-1", channel_id="C1", now=_NOW
        )

    assert exc_info.value.reason == "invoker_not_allowed"


@pytest.mark.parametrize("stored", ['{"bogus": true}', "null"], ids=["bad-object", "json-null"])
async def test_admit_refuses_when_the_stored_policy_is_unreadable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    stored: str,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await db_session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, CAST(:p AS jsonb))"
        ),
        {"t": tenant.id, "p": stored},
    )
    await db_session.commit()
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=MARouter())

    with pytest.raises(AccessPolicyUnreadable):
        await admit_chat(deps, tenant, external_user_id="anyone", now=_NOW, role=Role.ADMIN)


@pytest.mark.parametrize(
    ("policy", "channel_id", "thread_id", "is_dm", "expected"),
    [
        (None, "chan-1", None, False, False),
        (TenantAccessPolicy(sealed_channel_ids=("vault",)), "vault", None, False, True),
        (TenantAccessPolicy(sealed_channel_ids=("vault",)), "vault", "thr-1", False, True),
        (TenantAccessPolicy(sealed_channel_ids=("vault",)), "chan-1", "thr-1", False, False),
        (TenantAccessPolicy(), "dm-1", None, True, True),
        (TenantAccessPolicy(), "chan-1", None, False, False),
        (None, "dm-1", None, True, False),
        (
            TenantAccessPolicy(sealed_channel_ids=("C1:1700000000.000100",)),
            "C1",
            "1700000000.000100",
            False,
            True,
        ),
        (
            TenantAccessPolicy(sealed_channel_ids=("C1:1700000000.000100",)),
            "C1",
            "1700000000.000999",
            False,
            False,
        ),
    ],
    ids=[
        "open",
        "sealed-channel",
        "thread-under-sealed",
        "unsealed",
        "dm-read-only",
        "dm-flag-not-a-dm",
        "dm-default",
        "slack-thread-sealed-on-its-own",
        "slack-other-thread",
    ],
)
async def test_admit_marks_memory_read_only_for_sealed_channels_and_policy_dms(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy | None,
    channel_id: str,
    thread_id: str | None,
    is_dm: bool,
    expected: bool,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    if is_dm and expected:
        # The only DM case expected read-only is the one with the workspace feature on.
        await set_workspace_feature(
            db_session,
            None,
            tenant_id=tenant.id,
            platform="discord",
            key="dm_memory_read_only",
            value="on",
            account_id=None,
            surface="cli",
        )
        await db_session.commit()
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )

    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        channel_id=channel_id,
        thread_id=thread_id,
        now=_NOW,
        role=Role.USER,
        is_dm=is_dm,
        verified_membership=True,
    )

    assert admission.memory_read_only is expected, "memory_read_only must follow the policy"
    assert (admission.origin_channel_id, admission.origin_thread_id) == (channel_id, thread_id)
    # The seal stamp names every id that seals the turn, and follows the
    # channel seal only.
    expected_seals = (
        frozenset()
        if not expected or is_dm
        else frozenset(
            c
            for c in (channel_id, thread_id, f"{channel_id}:{thread_id}")
            if policy is not None and c in policy.channel_rules
        )
    )
    assert admission.origin_seal_ids == expected_seals


@pytest.mark.parametrize(
    ("sealed", "thread_id", "expected"),
    [
        (("vault", "thr-1"), "thr-1", {"vault", "thr-1"}),
        (("C1", "C1:1700000000.000100"), "1700000000.000100", {"C1", "C1:1700000000.000100"}),
    ],
    ids=["discord-parent-and-thread", "slack-parent-and-thread"],
)
async def test_admit_records_every_seal_on_a_thread_sealed_twice(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    sealed: tuple[str, ...],
    thread_id: str,
    expected: set[str],
) -> None:
    """Unsealing the parent later must not drop the thread's own seal."""
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(sealed_channel_ids=sealed)
    )
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        channel_id=sealed[0],
        thread_id=thread_id,
        now=_NOW,
        role=Role.USER,
    )

    assert admission.origin_seal_ids == frozenset(expected)


_ISOLATED = TenantAccessPolicy(
    channel_rules={"chan-1": ChannelRule(readers="own", writers="own")},
    agent_rules={"own": AgentRule(runs_in=("chan-1",))},
)


@pytest.mark.parametrize(
    ("policy", "thread_id", "read_only"),
    [
        (None, None, False),
        (_ISOLATED, None, False),
        (_ISOLATED, "thr-1", False),
        (
            _ISOLATED.model_copy(
                update={"channel_rules": {"chan-1": ChannelRule(readers="inside")}}
            ),
            None,
            True,
        ),
    ],
    ids=["open", "isolated-channel", "thread-under-isolated", "sealed-only"],
)
async def test_admit_leaves_an_isolated_channels_own_agent_memory_writable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy | None,
    thread_id: str | None,
    read_only: bool,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    await _answer_in(db_session, tenant, "chan-1", "own")
    router = resolved_agent_env_router(
        ma_agent(id="ag_own", name="own", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)

    admission = await admit_chat(
        deps, tenant, external_user_id="anyone", thread_id=thread_id, now=_NOW, role=Role.USER
    )

    assert admission.memory_read_only is read_only, "a seal alone makes memory read-only"


async def _answer_in(db_session: AsyncSession, tenant: TenantRow, channel: str, agent: str) -> None:
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id=channel),
        tenant_id=tenant.id,
        agent_name=agent,
        mode="agent",
    )
    await db_session.commit()


async def test_admit_refuses_an_agent_that_is_not_the_isolated_channels_own(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """With no agent of its own, the channel falls through to the workspace default,
    which answers elsewhere too: refused, not answered across the line."""
    tenant = await _seed_admittable_tenant(db_session, policy=_ISOLATED)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(deps, tenant, external_user_id="anyone", now=_NOW, role=Role.USER)

    assert exc_info.value.reason == "own_agents_only"


_TEAMS_ROOM = "19:room@thread.tacv2"
_TEAMS_ISOLATED = TenantAccessPolicy(
    sealed_channel_ids=(_TEAMS_ROOM,),
    isolated_channel_ids=(_TEAMS_ROOM,),
    agent_channel_pins={"own": (_TEAMS_ROOM,)},
)


async def test_admit_holds_an_isolated_teams_channel_to_its_own_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A Teams thread counts as its channel; its agent answers in no 1:1 chat."""
    tenant = await _seed_admittable_tenant(db_session, policy=_TEAMS_ISOLATED)
    await _answer_in(db_session, tenant, _TEAMS_ROOM, "own")
    await _answer_in(db_session, tenant, "a:chat-1", "own")
    router = resolved_agent_env_router(
        ma_agent(id="ag_own", name="own", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    args = {
        "tenant_id": tenant.id,
        "platform": "teams",
        "external_user_id": "anyone",
        "event_role_ids": None,
        "requester_org": RequesterOrg.HOST,
    }

    admission = await admit(
        deps,
        origin="chat",
        **args,
        channel_id=_TEAMS_ROOM,
        thread_id=f"{_TEAMS_ROOM};messageid=1700000000000",
        now=_NOW,
        role=Role.USER,
    )
    assert not admission.memory_read_only, "its own agent writes memory in the channel's threads"
    with pytest.raises(AdmissionDenied) as exc_info:
        await admit(
            deps,
            origin="chat",
            **args,
            channel_id="a:chat-1",
            thread_id="a:chat-1",
            now=_NOW,
            role=Role.USER,
            is_dm=True,
            verified_membership=True,
        )
    assert exc_info.value.reason == "runs_elsewhere", "the isolated agent never answers a 1:1 chat"


async def test_admit_refuses_an_outside_agent_in_an_isolated_teams_thread(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=_TEAMS_ISOLATED)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps,
            tenant,
            platform="teams",
            external_user_id="anyone",
            channel_id=_TEAMS_ROOM,
            thread_id=f"{_TEAMS_ROOM};messageid=1700000000000",
            now=_NOW,
            role=Role.USER,
        )

    assert exc_info.value.reason == "own_agents_only", "the workspace default stays outside"


async def test_old_handoff_cannot_override_an_isolated_rooms_answer(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant = await _seed_admittable_tenant(db_session, policy=_ISOLATED)
    await _answer_in(db_session, tenant, "chan-1", "own")
    await _answer_in(db_session, tenant, "chan-2", "stats-bot")
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="chan-1",
        thread_id="HANDED_OVER",
        responder_ma_agent_id="ag_stats",
        responder_name="stats-bot",
        kind="handoff",
    )
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_own", name="own", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )

    admission = await admit_chat(
        _deps(sessionmaker=db_session_factory, router=router, defaults_root=tmp_path),
        tenant,
        external_user_id="MEMBER",
        channel_id="chan-1",
        thread_id="HANDED_OVER",
        now=_NOW,
    )
    assert admission.agent.id == "ag_own"
    assert admission.config.thread_binding_kind is None


async def test_admit_answers_a_setup_thread_under_an_isolated_channel_read_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """Setup stays possible inside an isolated channel, but the built-in agent
    that runs it writes no memory there."""
    from daimon.core.stores.thread_agent_bindings import create_binding

    tenant = await _seed_admittable_tenant(db_session, policy=_ISOLATED)
    await _answer_in(db_session, tenant, "chan-1", "own")
    await create_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="chan-1",
        thread_id="SETUP",
        responder_ma_agent_id="ag_1",
        responder_name="daimon",
        configuration_target_ma_agent_id="ag_own",
        configuration_target_name="own",
    )
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1", name="daimon", tenant_id=tenant.id, metadata={"daimon_managed": "true"}
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )

    admission = await admit_chat(
        _deps(sessionmaker=db_session_factory, router=router, defaults_root=tmp_path),
        tenant,
        external_user_id="MEMBER",
        thread_id="SETUP",
        now=_NOW,
    )

    assert admission.agent.id == "ag_1", "the setup conversation keeps its responder"
    assert admission.person is None, "no stored role record cannot invent a requester"
    assert admission.memory_read_only, "setup inside an isolated channel writes no memory"


@pytest.mark.parametrize(
    ("policy", "channel_id", "thread_id", "category_id", "role"),
    [
        (TenantAccessPolicy(protected_channel_ids=("client",)), "client", None, None, Role.USER),
        (TenantAccessPolicy(protected_channel_ids=("client",)), "client", "thr-1", None, Role.USER),
        (TenantAccessPolicy(protected_category_ids=("cat-1",)), "chan-1", None, "cat-1", Role.USER),
        (TenantAccessPolicy(protected_channel_ids=("client",)), "client", None, None, Role.ADMIN),
    ],
    ids=["protected-channel", "thread-under-protected", "protected-category", "admin"],
)
async def test_admit_refuses_a_turn_whose_reply_would_land_in_a_protected_channel(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy,
    channel_id: str,
    thread_id: str | None,
    category_id: str | None,
    role: Role,
) -> None:
    """SYS-048: the reply is an agent write too. Refused before the cascade, so
    the empty router proves no MA call, and before any thread or post exists."""
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=MARouter())

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps,
            tenant,
            external_user_id="anyone",
            channel_id=channel_id,
            thread_id=thread_id,
            now=_NOW,
            role=role,
            category_id=category_id,
        )

    assert exc_info.value.reason == "writers_none"


async def test_admit_still_admits_outside_the_protected_channels(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(
        db_session,
        policy=TenantAccessPolicy(
            protected_channel_ids=("client",), protected_category_ids=("cat-1",)
        ),
    )
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        thread_id="thr-1",
        now=_NOW,
        role=Role.USER,
        category_id="cat-2",
    )

    assert isinstance(admission, Admission), "an unprotected channel must still be answered"


async def test_admit_protection_wins_over_the_invoker_refusal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The invoker refusal comes with a notice; in a protected channel the turn
    must be refused as protected so the adapters post nothing at all."""
    tenant = await _seed_admittable_tenant(
        db_session,
        policy=TenantAccessPolicy(invoker_user_ids=("staff",), protected_channel_ids=("client",)),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=MARouter())

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps, tenant, external_user_id="guest", channel_id="client", now=_NOW, role=Role.USER
        )

    assert exc_info.value.reason == "writers_none"


@pytest.mark.parametrize(
    ("policy", "refused"),
    [
        (TenantAccessPolicy(protected_category_ids=("cat-1",)), True),
        (TenantAccessPolicy(protected_channel_ids=("elsewhere",)), False),
    ],
    ids=["categories-configured-fails-closed", "no-category-policy-admits"],
)
async def test_admit_with_an_unresolved_category(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy,
    refused: bool,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    call = admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        thread_id="thr-1",
        now=_NOW,
        role=Role.USER,
        category_unresolved=True,
    )

    if refused:
        with pytest.raises(AdmissionDenied) as exc_info:
            await call
        assert exc_info.value.reason == "writers_none"
    else:
        assert isinstance(await call, Admission), "no category policy: nothing to check"


_PIN_DAIMON = TenantAccessPolicy(agent_channel_pins={"daimon": ("rx-chan",)})


async def test_hub_admin_can_admit_a_pinned_gemini_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.agent_chat_turns import ChatCaller, _admit_as
    from daimon.core.authz import Surface
    from daimon.core.ma_identity import derive_agent_uuid
    from daimon.core.provider_keys import DEFAULT_KEY_ENV
    from daimon.core.stores import agent_backends
    from daimon.core.turn import admission as admission_module

    tenant = await _seed_admittable_tenant(
        db_session,
        policy=_PIN_DAIMON,
    )
    await agent_backends.put_revision(
        db_session,
        tenant_id=tenant.id,
        agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="ag_1"),
        local=1,
        backend="gemini",
        model="gemini-3.8-flash",
        profile="gemini.inline_reuse",
        digest="d" * 64,
        previous_local=None,
        agent_name="daimon",
        preview_digest="p" * 64,
    )
    await db_session.commit()
    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        channel_backends=True,
        agent_backends=True,
    )
    monkeypatch.setenv(DEFAULT_KEY_ENV["gemini"], "test-key")
    # Provider preparation is outside this admission test.
    monkeypatch.setattr(admission_module, "counterpart_pin", AsyncMock(return_value=None))
    caller = ChatCaller(
        tenant_id=tenant.id,
        platform=tenant.platform,
        external_user_id="admin",
        surface=Surface.HUB,
        role=Role.ADMIN,
    )
    admission = await _admit_as(deps, caller, "daimon", agent_id=None, channel_id="hub", now=_NOW)
    assert admission.backend_revision is not None
    assert admission.backend_revision.backend == "gemini"


async def test_admin_in_an_agent_chat_can_ask_a_helper(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.agent_chat_turns import ChatCaller, _admit_as
    from daimon.core.helpers import person_asked
    from daimon.core.scope import HelperTarget
    from daimon.core.turn.admission import HelperCall, admit_helper

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    router = _admittable_router(tenant)
    router.add_agent(ma_agent(id="ag_2", name="helper", tenant_id=tenant.id))
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    caller = ChatCaller(
        tenant_id=tenant.id,
        platform=tenant.platform,
        external_user_id="admin",
        role=Role.ADMIN,
        signed_in_person=True,
    )
    parent = await _admit_as(
        deps, caller, "daimon", agent_id=None, channel_id="agent-chat", now=_NOW
    )
    assert parent.request is not None
    request = replace(parent.request, signed_in_person=caller.signed_in_person)
    assert person_asked(replace(parent, request=request))
    call = HelperCall(
        target=HelperTarget(ma_agent_id="ag_2", name="helper"),
        thread_key="helper",
        asked_by=parent.agent.id,
    )
    helper = await admit_helper(deps, request, call, now=_NOW)
    assert helper.agent.id == "ag_2"
    assert parent.person is None and helper.person is None, (
        "a helper keeps its bound answer without inventing role evidence"
    )
    assert helper.grant is not None
    assert helper.grant.subject.is_admin and not helper.grant.helper_here


@pytest.mark.parametrize(
    ("channel_id", "thread_id", "is_dm", "role"),
    [
        ("general", None, False, Role.USER),
        ("general", "thr-1", False, Role.USER),
        ("general", None, False, Role.ADMIN),
        ("rx-chan", "dm-scope", True, Role.USER),
    ],
    ids=["other-channel", "thread-under-other", "admin", "dm"],
)
async def test_admit_refuses_a_pinned_agent_outside_its_channels(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    channel_id: str,
    thread_id: str | None,
    is_dm: bool,
    role: Role,
) -> None:
    """The pin holds in every channel and thread, admins included, and for a member's DM."""
    tenant = await _seed_admittable_tenant(db_session, policy=_PIN_DAIMON)
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps,
            tenant,
            external_user_id="anyone",
            channel_id=channel_id,
            thread_id=thread_id,
            now=_NOW,
            role=role,
            is_dm=is_dm,
            verified_membership=True,
        )

    assert exc_info.value.reason == "runs_elsewhere"


@pytest.mark.parametrize(
    ("policy", "channel_id", "thread_id"),
    [
        (_PIN_DAIMON, "rx-chan", None),
        (_PIN_DAIMON, "rx-chan", "thr-1"),
        (TenantAccessPolicy(agent_channel_pins={"daimon-rx": ("rx-chan",)}), "general", None),
    ],
    ids=["pinned-channel", "thread-under-pinned", "other-agent-pinned"],
)
async def test_admit_admits_a_pinned_agent_in_its_channels_and_leaves_others_alone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy,
    channel_id: str,
    thread_id: str | None,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        channel_id=channel_id,
        thread_id=thread_id,
        now=_NOW,
        role=Role.USER,
    )

    assert isinstance(admission, Admission)


@pytest.mark.parametrize(
    ("policy", "channel_id", "thread_id", "is_dm", "expected"),
    [
        (TenantAccessPolicy(sealed_channel_ids=("C1",)), "C1", None, True, True),
        (TenantAccessPolicy(sealed_channel_ids=("C1",)), "C1", "T1", True, True),
        (
            TenantAccessPolicy(sealed_channel_ids=("C1:1700000000.000100",)),
            "C1",
            "1700000000.000100",
            True,
            True,
        ),
        (TenantAccessPolicy(sealed_channel_ids=("C1",)), "C2", None, True, False),
    ],
    ids=["sealed", "thread-under-sealed", "slack-thread-sealed", "unsealed"],
)
async def test_admit_flags_a_sealed_source_apart_from_dm_memory_policy(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    policy: TenantAccessPolicy,
    channel_id: str,
    thread_id: str | None,
    is_dm: bool,
    expected: bool,
) -> None:
    """/dm-me needs to know the source itself is sealed, not only that memory is read-only."""
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )

    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="anyone",
        channel_id=channel_id,
        thread_id=thread_id,
        now=_NOW,
        role=Role.USER,
        is_dm=is_dm,
        verified_membership=True,
    )

    assert admission.source_sealed is expected


async def test_start_dm_refuses_a_sealed_source_admission() -> None:
    """Backstop for any /dm-me caller: no DM row is written for a sealed source."""
    from unittest.mock import MagicMock

    from daimon.core.direct_messages import SEALED_SOURCE_MESSAGE
    from daimon.core.errors import DaimonError
    from daimon.core.turn.admission import Admission

    admission = Admission(
        account_id=uuid.uuid4(),
        agent=MagicMock(),
        environment=MagicMock(),
        config=MagicMock(),
        source_sealed=True,
    )
    deps = deps_for(None, MagicMock())
    with pytest.raises(DaimonError, match="Only conversations inside this channel can read it"):
        await start_dm(
            deps,
            admission,
            tenant_id=uuid.uuid4(),
            platform="discord",
            workspace_id="1",
            route_key="2",
            channel_id="2",
            external_user_id="3",
            source_url="https://example.invalid",
            source_channel_id="source",
            source_thread_id=None,
            context=[],
        )
    deps.sessionmaker.assert_not_called()
    assert "Only conversations inside" in SEALED_SOURCE_MESSAGE


async def test_admit_refuses_a_handed_off_thread_whose_binding_names_the_agent_differently(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The binding recorded the agent under an older name; the pin is on the name
    the agent carries now. The metadata name must still catch it."""
    tenant = await _seed_admittable_tenant(db_session, policy=_PIN_DAIMON)
    await upsert_responder_binding(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        parent_channel_id="general",
        thread_id="thr-handed",
        responder_ma_agent_id="ag_1",
        responder_name="renamed-bot",
        created_by_account_id=None,
        now=_NOW,
    )
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps,
            tenant,
            external_user_id="anyone",
            channel_id="general",
            thread_id="thr-handed",
            now=_NOW,
            role=Role.USER,
        )

    assert exc_info.value.reason == "runs_elsewhere"


async def test_admit_refuses_an_agent_pinned_by_its_display_name(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The CLI and the write guard accept a pin on the MA display name; admission
    must honour the same name."""
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(agent_channel_pins={"Daimon Display": ("rx",)})
    )
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1",
            name="Daimon Display",
            tenant_id=tenant.id,
            metadata={"daimon_name": "daimon"},
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)

    with pytest.raises(AdmissionDenied) as exc_info:
        await admit_chat(
            deps, tenant, external_user_id="anyone", channel_id="general", now=_NOW, role=Role.USER
        )
    assert exc_info.value.reason == "runs_elsewhere"


@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_admit_exempts_an_admin_from_a_pin_in_a_dm_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
) -> None:
    """Admins are trusted: a DM reaches only them, so the pin doesn't apply there.

    On Teams the adapter passes ADMIN for an owner of the admin team
    in a personal chat, so the same rule covers them.
    """
    tenant = await _seed_admittable_tenant(db_session, policy=_PIN_DAIMON, platform=platform)
    deps = _deps(
        native_member_admin=True,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )

    admission = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform=platform,  # pyright: ignore[reportArgumentType]
        external_user_id="anyone",
        channel_id="general",
        thread_id="dm-scope",
        now=_NOW,
        role=Role.ADMIN,
        is_dm=True,
        verified_membership=True,
    )

    assert isinstance(admission, Admission)
    # Every DM-admitted session is stamped private (Teams personal chats too),
    # so no admin reads it from the hub.
    assert admission.private_dm_id == "dm-scope"


async def test_an_admins_dm_never_runs_an_isolated_channels_own_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """chan-1's own agent answers only in chan-1: an admin's DM is refused before any charge."""
    policy = _ISOLATED.model_copy(
        update={"agent_rules": {"daimon": AgentRule(runs_in=("chan-1",))}}
    )
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps = _deps(
        native_member_admin=True,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )
    with pytest.raises(AdmissionDenied):
        await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant.id,
            platform="discord",
            external_user_id="boss",
            channel_id="dm-1",
            is_dm=True,
            verified_membership=True,
            role=Role.ADMIN,
            requester_org=RequesterOrg.HOST,
            now=_NOW,
        )


async def _admit_as(
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    tenant: TenantRow,
    *,
    channel_id: str = "chan-1",
    thread_id: str | None = None,
    is_dm: bool = False,
    role: Role = Role.USER,
) -> Admission:
    router = resolved_agent_env_router(
        ma_agent(id="ag_own", name="own", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router)
    return await admit_chat(
        deps,
        tenant,
        platform="teams",
        external_user_id="guest-1",
        channel_id=channel_id,
        thread_id=thread_id,
        now=_NOW,
        role=role,
        is_dm=is_dm,
        verified_membership=True,
    )


async def _stored_role(db_session: AsyncSession, admission: Admission) -> str:
    row = await db_session.execute(
        text("SELECT role FROM accounts WHERE id = :id"), {"id": admission.account_id}
    )
    return row.scalar_one()


async def test_a_caller_in_an_isolated_channel_may_be_an_admin(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=_ISOLATED)
    await _answer_in(db_session, tenant, "chan-1", "own")
    admission = await _admit_as(db_session_factory, tmp_path, tenant, role=Role.ADMIN)
    assert admission.grant.subject.is_admin, (
        "no one is held to a user's grant by where they are from"
    )
    assert await _stored_role(db_session, admission) == Role.ADMIN.value


@pytest.mark.parametrize("is_dm", [False, True])
async def test_approval_gate_is_tenant_scoped_and_refreshed_at_reauthorization(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    is_dm: bool,
) -> None:
    from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
    from daimon.core.approval_gate import ApprovalGate
    from daimon.core.tool_safety import ToolSafetyPolicy
    from daimon.core.turn.admission import reauthorize, refresh_approval_gate
    from daimon.testing.access_policy import seed_access_policy

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    other = await make_tenant(db_session)
    await seed_access_policy(
        db_session,
        tenant_id=other.id,
        policy=TenantAccessPolicy(approvals="off", approvals_set_by="foreign-admin"),
    )
    await db_session.commit()
    router = resolved_agent_env_router(
        ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=router,
            native_member_admin=False,
        ),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    admission = await admit_chat(deps, tenant, is_dm=is_dm, verified_membership=True, now=_NOW)
    assert admission.approval_gate == (
        ApprovalGate("inherit", "server", None, tenant.id) if not is_dm else None
    )
    async with db_session_factory.begin() as session:
        await seed_access_policy(
            session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy(
                approvals="off",
                approvals_set_by="server-admin",
                channel_rules={}
                if is_dm
                else {"chan-1": ChannelRule(approvals="on", approvals_set_by="channel-admin")},
            ),
        )
    fresh = await reauthorize(deps, admission)
    assert fresh.approval_gate == (
        ApprovalGate("on", "channel:chan-1", "channel-admin", tenant.id) if not is_dm else None
    )
    assert admission.approval_gate == (
        ApprovalGate("inherit", "server", None, tenant.id) if not is_dm else None
    )

    assert fresh.grant is not None
    unbound = replace(fresh, grant=replace(fresh.grant, platform=None))
    assert await refresh_approval_gate(deps, unbound) is None

    if is_dm:
        from daimon.core.tool_safety import ToolCall
        from daimon.core.turn.approvals import chat_tool_confirmation
        from daimon.core.turn.posture import PolicyApproval

        assert await refresh_approval_gate(deps, fresh) is None
        posture = chat_tool_confirmation(
            deps.tool_safety,
            requester_platform_user_id="user-1",
            confirm=None,
            approval_gate_for=lambda: refresh_approval_gate(deps, fresh),
            server_urls={"third": "https://third.example/mcp"},
        )
        assert isinstance(posture, PolicyApproval)
        assert not (
            await posture.decide(
                ToolCall(tool_use_id="dm-write", server_name="third", tool_name="create_issue")
            )
        ).allow


@pytest.mark.parametrize("follows", [False, True], ids=["off", "on"])
async def test_a_dm_follows_approvals_only_with_dm_approvals_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    follows: bool,
) -> None:
    """`dm_approvals` on: a DM reads the workspace's Allow writes, as a channel does, so a
    third-party write runs without a card. Off (the default): every DM write asks."""
    from daimon.core.access_policy import AgentApprovals, ChannelRule, TenantAccessPolicy
    from daimon.core.approval_gate import ApprovalGate
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.admission import refresh_approval_gate
    from daimon.core.turn.approvals import chat_tool_confirmation
    from daimon.core.turn.posture import PolicyApproval

    # A rule keyed by the DM's own id is ignored: a DM has no channel setting.
    policy = TenantAccessPolicy(
        approvals="off",
        approvals_set_by="server-admin",
        channel_rules={"dm-1": ChannelRule(approvals="on", approvals_set_by="someone")},
    )
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    if follows:
        await set_workspace_feature(
            db_session,
            None,
            tenant_id=tenant.id,
            platform="discord",
            key="dm_approvals",
            value="on",
            account_id=None,
            surface="cli",
        )
        await db_session.commit()
    deps = replace(
        _deps(
            native_member_admin=False,
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    admission = await admit_chat(
        deps, tenant, channel_id="dm-1", is_dm=True, verified_membership=True, now=_NOW
    )

    gate = await refresh_approval_gate(deps, admission)
    assert gate == (
        ApprovalGate("off", "server", "server-admin", tenant.id) if follows else None
    ), "a DM reads the workspace value only with dm_approvals on"
    posture = chat_tool_confirmation(
        deps.tool_safety,
        requester_platform_user_id="user-1",
        confirm=None,
        approval_gate_for=lambda: refresh_approval_gate(deps, admission),
        server_urls={"third": "https://third.example/mcp"},
    )
    assert isinstance(posture, PolicyApproval)
    decided = await posture.decide(
        ToolCall(tool_use_id="dm-write", server_name="third", tool_name="create_issue")
    )
    assert decided.allow is follows, "Allow writes reaches a DM only with dm_approvals on"
    if follows:
        agent_id = admission.agent.id
        own = {agent_id: AgentApprovals(approvals="on", approvals_set_by="agent-admin")}
        await seed_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=policy.model_copy(update={"agent_approvals": own}),
        )
        await db_session.commit()
        assert await refresh_approval_gate(deps, admission) == ApprovalGate(
            "on", f"agent:{agent_id}", "agent-admin", tenant.id
        ), "a DM follows its agent's own value over the workspace's"


@pytest.mark.parametrize("scope", ["server", "channel", "thread"])
@pytest.mark.parametrize("revoked", ["on", "inherit"])
@pytest.mark.parametrize("between_calls", [False, True])
async def test_gate_revocation_reaches_prepared_and_running_turns(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    scope: str,
    revoked: str,
    between_calls: bool,
) -> None:
    from typing import cast
    from unittest.mock import AsyncMock

    from daimon.core.access_policy import Approvals
    from daimon.core.approval_gate import set_approval_gate
    from daimon.core.authz import Subject
    from daimon.core.tool_safety import ToolCall, ToolSafetyPolicy
    from daimon.core.turn.admission import decide_before_send, refresh_approval_gate
    from daimon.core.turn.approvals import chat_tool_confirmation
    from daimon.core.turn.errors import SessionBusyError
    from daimon.core.turn.posture import PolicyApproval

    tenant = await make_tenant(db_session)
    await _tenant_config(db_session, tenant=tenant)
    await make_ledger_entry(db_session, tenant=tenant, delta_usd=Decimal("10"))
    await db_session.commit()
    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=resolved_agent_env_router(
                ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
                ma_environment(id="env_1", name="default", tenant_id=tenant.id),
            ),
        ),
        tool_safety=ToolSafetyPolicy(enabled=True),
    )
    target = {"server": None, "channel": "chan-1", "thread": "thread-1"}[scope]

    async def change(value: Approvals) -> None:
        await set_approval_gate(
            db_session_factory,
            tenant_id=tenant.id,
            platform="discord",
            target=target,
            value=value,
            subject=Subject(is_admin=True, platform_user_id="admin"),
        )

    await change("off")
    admission = await admit_chat(deps, tenant, thread_id="thread-1", now=_NOW)
    card = AsyncMock(return_value="denied")
    posture = chat_tool_confirmation(
        deps.tool_safety,
        requester_platform_user_id="user-1",
        confirm=card,
        approval_gate_for=lambda: refresh_approval_gate(deps, admission),
        server_urls={"third": "https://third.example/mcp"},
    )
    assert isinstance(posture, PolicyApproval)
    call = ToolCall(tool_use_id="first", server_name="third", tool_name="create_issue")
    if between_calls:
        assert (await posture.decide(call)).allow
        card.assert_not_awaited()
    await change(cast(Approvals, revoked))
    from daimon.core.session_fence_retry import retry_fences

    attempts = 0

    async def stale_send() -> None:
        nonlocal attempts
        attempts += 1
        await decide_before_send(deps, admission)()

    with pytest.raises(SessionBusyError):
        await retry_fences(stale_send, backoff=False)
    assert attempts == 1, "a changed gate must escape the fence retry loop"
    # A retry is a newly admitted turn, never a spin over the stale prepared grant.
    readmitted = await admit_chat(deps, tenant, thread_id="thread-1", now=_NOW)
    assert readmitted.approval_gate is not None and readmitted.approval_gate.value == revoked
    await retry_fences(decide_before_send(deps, readmitted), backoff=False)
    # Unattended policy is unaffected by approval-gate changes.
    await decide_before_send(deps, admission, attended=False)()
    assert not (await posture.decide(call.model_copy(update={"tool_use_id": "next"}))).allow
    card.assert_awaited_once()


async def test_explicit_grant_does_not_promote_stored_role_when_platform_is_unavailable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.stores.accounts import get_account
    from daimon.core.stores.daimon_admins import change_grant

    tenant = await _seed_admittable_tenant(db_session, policy=None, platform="teams")
    await change_grant(
        db_session,
        tenant_id=tenant.id,
        platform="teams",
        subject_kind="user",
        subject_id="user-1",
        actor_user_id="owner",
        is_platform_admin=True,
    )
    await db_session.commit()
    admission = await admit_chat(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        tenant,
        platform="teams",
        now=_NOW,
        role=None,
    )
    assert admission.is_admin
    assert not admission.grant.subject.is_admin, "delegation does not exempt turn admission"
    account = await get_account(db_session, admission.account_id)
    assert account is not None and account.role is Role.USER


@pytest.mark.parametrize(
    ("platform", "kind"),
    [("discord", "user"), ("discord", "role"), ("slack", "user"), ("teams", "user")],
)
async def test_delegated_admission_never_caches_admin_authority(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    platform: str,
    kind: str,
) -> None:
    from daimon.core.stores.accounts import get_account
    from daimon.core.stores.daimon_admins import change_grant

    tenant = await _seed_admittable_tenant(db_session, policy=None, platform=platform)
    await change_grant(
        db_session,
        tenant_id=tenant.id,
        platform=platform,
        subject_kind=kind,
        subject_id="granted-role" if kind == "role" else "user-1",
        actor_user_id="owner",
        is_platform_admin=True,
    )
    await db_session.commit()
    admission = await admit_chat(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        tenant,
        platform=platform,
        now=_NOW,
        role=Role.USER,
        role_ids=("granted-role",) if kind == "role" else (),
        verified_membership=True,
    )
    assert admission.is_admin and not admission.is_platform_admin
    account = await get_account(db_session, admission.account_id)
    assert account is not None and account.role is Role.USER


async def test_stale_answer_roles_cannot_pass_an_agent_invoker_gate(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.stores.workspace_members import upsert_member

    tenant = await _seed_admittable_tenant(
        db_session,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
    )
    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id="user-1",
        is_admin=False,
        role_ids=("123",),
        now=_NOW,
    )
    await db_session.commit()
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await admit_chat(
            _deps(
                sessionmaker=db_session_factory,
                defaults_root=tmp_path,
                router=_admittable_router(tenant),
            ),
            tenant,
            role_ids=(),
            verified_membership=None,
            event_role_ids=None,
            now=_NOW,
        )


@pytest.mark.parametrize("native_admin", [False, True])
async def test_live_discord_authority_is_independent_of_answer_roles(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    native_admin: bool,
) -> None:
    from daimon.core.stores.accounts import get_account
    from daimon.core.stores.daimon_admins import change_grant

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    if not native_admin:
        await change_grant(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            subject_kind="role",
            subject_id="delegated",
            actor_user_id="owner",
            is_platform_admin=True,
        )
    await db_session.commit()

    async def lookup(*_args, **_kwargs) -> Membership:
        return Membership(is_member=True, is_admin=native_admin, role_ids=("delegated",))

    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        membership_resolver=CachedMembershipResolver(lookup),
    )
    admission = await admit_chat(
        deps,
        tenant,
        role=Role.USER,
        role_ids=(),
        verified_membership=None,
        event_role_ids=("delegated",) if not native_admin else None,
        now=_NOW,
    )
    assert admission.is_admin
    account = await get_account(db_session, admission.account_id)
    assert account is not None and account.role is (Role.ADMIN if native_admin else Role.USER)


async def test_raising_membership_resolver_keeps_mains_admission_failure(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)

    class RaisingResolver:
        async def resolve(
            self, tenant_id: uuid.UUID, guild_id: str, user_id: str, *, require_fresh: bool = False
        ) -> Membership:
            raise RuntimeError("membership service unavailable")

    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        membership_resolver=RaisingResolver(),
    )
    with pytest.raises(RuntimeError, match="membership service unavailable"):
        await admit_chat(deps, tenant, event_role_ids=None, now=_NOW)


_RELAY_APP = "https://daimon.example.com"


async def _admit_with_servers(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    server_urls: list[str],
    *,
    channel_id: str = "chan-1",
    unscoped: frozenset[str] = frozenset(),
) -> Admission:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1",
            name="daimon",
            tenant_id=tenant.id,
            mcp_servers=[
                {"type": "url", "name": f"s{i}", "url": url} for i, url in enumerate(server_urls)
            ],
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router),
        public_url=f"{_RELAY_APP}/mcp",
        relay_unscoped=unscoped,
    )
    CACHE.clear()
    return await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="user-1",
        channel_id=channel_id,
        role=Role.ADMIN,
        now=_NOW,
    )


async def test_admit_holds_a_relay_agent_to_its_channel_and_drops_its_memory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """An agent with an identity-relay server runs held to the channel the relay signs,
    with no admin standing and no long-term memory."""
    admission = await _admit_with_servers(
        db_session, db_session_factory, tmp_path, [f"{_RELAY_APP}/mcp-identity/old-records"]
    )
    assert admission.hold is not None
    assert (admission.hold.channel_id, admission.hold.client) == ("chan-1", False)
    assert admission.grant is not None and admission.grant.hold == admission.hold
    assert not admission.grant.subject.is_admin and not admission.is_admin
    identity = admission.identity
    assert not (identity.personal_memory or identity.shared_memory or identity.channel_memory)
    assert not admission.feature_on("repo_memory")
    assert admission.origin_seal_ids == {"chan-1"}, "its session is sealed to its channel"


async def test_admit_leaves_an_agent_whose_only_relay_server_is_unscoped_as_it_was(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A relay server with `channel_scoped=false` leaves memory, sessions and the hold
    alone; one scoped server beside it still restricts the agent."""
    old_records, tools = (
        f"{_RELAY_APP}/mcp-identity/old-records",
        f"{_RELAY_APP}/mcp-identity/tools",
    )
    open_agent = await _admit_with_servers(
        db_session, db_session_factory, tmp_path, [old_records], unscoped=frozenset({"old-records"})
    )
    assert open_agent.hold is None and not open_agent.relay_scoped, "no hold, session resumes"
    assert open_agent.grant is not None and open_agent.grant.subject.is_admin, "admin kept"
    assert not open_agent.origin_seal_ids and not open_agent.source_sealed, "not sealed"
    assert not open_agent.memory_read_only, "memory stays writable"
    identity = open_agent.identity
    assert identity.personal_memory and identity.shared_memory and identity.channel_memory
    assert open_agent.feature_on("repo_memory")

    mixed = await _admit_with_servers(
        db_session,
        db_session_factory,
        tmp_path,
        [old_records, tools],
        channel_id="chan-2",
        unscoped=frozenset({"old-records"}),
    )
    assert mixed.hold is not None and mixed.relay_scoped, "one scoped server restricts it"
    assert not mixed.feature_on("repo_memory")


async def test_admit_leaves_an_agent_without_a_relay_server_as_it_was(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """No relay server (none, or another server): no hold, admin kept, memory on."""
    for urls in ([], ["https://tools.example.com/mcp", f"{_RELAY_APP}/mcp"]):
        admission = await _admit_with_servers(
            db_session, db_session_factory, tmp_path, urls, channel_id=f"chan-{len(urls)}"
        )
        assert admission.hold is None
        assert admission.grant is not None and admission.grant.hold is None
        assert admission.grant.subject.is_admin
        identity = admission.identity
        assert identity.personal_memory and identity.shared_memory and identity.channel_memory
        assert admission.feature_on("repo_memory")
        assert not admission.origin_seal_ids and not admission.source_sealed


async def test_a_relay_agents_helper_inherits_its_hold_seal_and_no_memory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A helper with no relay server of its own still runs held, sealed and memory-free
    when the asking turn is a relay agent's; a plain asker's helper is unchanged."""
    from daimon.core.scope import HelperTarget
    from daimon.core.turn.admission import HelperCall, admit_helper

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    relay_agent = ma_agent(
        id="ag_1",
        name="daimon",
        tenant_id=tenant.id,
        mcp_servers=[
            {"type": "url", "name": "old-records", "url": f"{_RELAY_APP}/mcp-identity/old-records"}
        ],
    )
    helper_agent = ma_agent(id="ag_2", name="helper", tenant_id=tenant.id)
    router = resolved_agent_env_router(
        relay_agent, ma_environment(id="env_1", name="default", tenant_id=tenant.id)
    )
    router.add_agent(helper_agent)
    deps = replace(
        _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router),
        public_url=f"{_RELAY_APP}/mcp",
    )
    call = HelperCall(target=HelperTarget(ma_agent_id="ag_2", name="helper"), thread_key="h-1")
    CACHE.clear()
    parent = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id="user-1",
        channel_id="chan-1",
        role=Role.ADMIN,
        now=_NOW,
    )
    assert parent.request is not None and parent.request.relay_scoped
    helper = await admit_helper(deps, parent.request, call, now=_NOW)
    assert helper.agent.id == "ag_2"
    assert helper.hold is not None and helper.hold.relay and helper.hold.channel_id == "chan-1"
    assert helper.origin_seal_ids == {"chan-1"}
    identity = helper.identity
    assert not (identity.personal_memory or identity.shared_memory or identity.channel_memory)
    assert not helper.feature_on("repo_memory") and not helper.is_admin

    plain = replace(parent.request, relay_scoped=False)
    unchanged = await admit_helper(deps, plain, call, now=_NOW)
    assert unchanged.hold is None and not unchanged.origin_seal_ids
    assert unchanged.identity.shared_memory
