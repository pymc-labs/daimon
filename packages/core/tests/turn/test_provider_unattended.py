"""Provider turns nobody watches: what may run, and the origin the MCP gate reads."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.membership import Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.turn_origins import get_active_origin
from daimon.core.turn.errors import SHELL_UNATTENDED, AdmissionDenied
from daimon.core.turn.unattended import (
    native_owner_gate,
    provider_origin,
    require_native_unattended_capabilities,
)
from daimon.core.turn.unattended_capabilities import UnattendedEntryPoint, capability_policy
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.membership import FixtureMembershipResolver
from mux.contracts.ids import ModelRef
from mux.contracts.resources import AgentSpec, MCPConnection, ToolSpec
from mux.profiles import PROFILES
from sqlalchemy import text

if TYPE_CHECKING:
    from daimon.core.turn.admission import Admission
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

PROVIDER_PROFILES = (
    "openai.persistent_workspace",
    "openai.conversation_only",
    "gemini.inline_reuse",
)
ENTRY_POINTS: tuple[UnattendedEntryPoint, ...] = ("routine", "wake", "watch", "long_job")


def _spec(*tools: ToolSpec, options: dict[str, str] | None = None) -> AgentSpec:
    return AgentSpec(
        name="worker",
        model=ModelRef(provider="openai", id="gpt-6-astra", options=options or {}),
        tools=tools,
        mcp_servers=(MCPConnection(name="daimon", url="https://example.invalid/mcp"),),
    )


def _check(spec: AgentSpec, profile: str, entry: UnattendedEntryPoint, *, gated: bool) -> None:
    require_native_unattended_capabilities(
        spec, profile_id=profile, gated=gated, sandbox=capability_policy(entry).allow_builtins
    )


@pytest.mark.parametrize("entry", ENTRY_POINTS)
@pytest.mark.parametrize("profile", PROVIDER_PROFILES)
def test_gated_mcp_runs_unattended_and_hosted_shell_needs_the_sandbox_opt_in(
    profile: str, entry: UnattendedEntryPoint
) -> None:
    hosted_shell = PROFILES[profile].implicit_execution
    opted_in = capability_policy(entry).allow_builtins
    spec = _spec(ToolSpec(name="web_search", kind="builtin", permission="auto"))
    if hosted_shell and not opted_in:
        with pytest.raises(AdmissionDenied, match=SHELL_UNATTENDED):
            _check(spec, profile, entry, gated=True)
    else:
        _check(spec, profile, entry, gated=True)
    with pytest.raises(AdmissionDenied):
        _check(spec, profile, entry, gated=False)
    bash = _spec(ToolSpec(name="bash", kind="builtin", permission="auto"))
    if opted_in:
        _check(bash, profile, entry, gated=True)
    else:
        refusal = SHELL_UNATTENDED if hosted_shell else "Automatic sandbox"
        with pytest.raises(AdmissionDenied, match=refusal):
            _check(bash, profile, entry, gated=True)


def test_watches_never_get_the_sandbox() -> None:
    assert not capability_policy("watch").allow_builtins, "a watch wake must not run a shell"
    assert not capability_policy("wake").allow_builtins
    assert capability_policy("routine", routine_sandbox_tools=True).allow_builtins


def test_custom_auto_tools_stay_refused_with_the_gate_on() -> None:
    spec = _spec(ToolSpec(name="deploy", kind="custom", permission="auto"))
    with pytest.raises(AdmissionDenied, match="Automatic sandbox"):
        _check(spec, "gemini.inline_reuse", "long_job", gated=True)


def test_model_options_pass_only_when_the_profile_declares_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    profile = "openai.conversation_only"
    spec = _spec(options={"effort": "high"})
    with pytest.raises(AdmissionDenied, match="cannot inspect"):
        _check(spec, profile, "routine", gated=True)
    declared = PROFILES[profile].model_copy(update={"model_controls": ("effort",)})
    monkeypatch.setitem(cast("dict[str, object]", PROFILES), profile, declared)
    _check(spec, profile, "routine", gated=True)
    with pytest.raises(AdmissionDenied, match="cannot inspect"):
        _check(_spec(options={"effort": "high", "other": "x"}), profile, "routine", gated=True)


@pytest.mark.parametrize("entry", ENTRY_POINTS)
@pytest.mark.parametrize("profile", PROVIDER_PROFILES)
def test_an_agent_with_effort_runs_unattended_because_effort_rides_the_revision(
    profile: str, entry: UnattendedEntryPoint
) -> None:
    """Effort is stored on the backend revision, so the spec the check reads carries none."""
    assert PROFILES[profile].effort_map, "this profile declares the effort levels it accepts"
    spec = _spec()
    assert not spec.model.options
    sandbox = capability_policy(entry).allow_builtins
    if PROFILES[profile].implicit_execution and not sandbox:
        pytest.skip("a hosted shell needs the sandbox opt-in whatever the effort")
    _check(spec, profile, entry, gated=True)
    # A raw effort option is still refused where the profile does not declare it.
    if "effort" not in PROFILES[profile].model_controls:
        with pytest.raises(AdmissionDenied, match="cannot inspect"):
            require_native_unattended_capabilities(
                _spec(options={"effort": "high"}), profile_id=profile, gated=True, sandbox=True
            )


async def test_unattended_provider_origin_is_unattended_and_removed_after(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    admission = cast(
        "Admission",
        SimpleNamespace(
            account_id=account.id,
            origin_channel_id="parent",
            budget_channel_id=None,
            agent=SimpleNamespace(id="agent", name="Agent"),
            config=SimpleNamespace(agent_name=None),
            hold=None,
            shared_channel=False,
        ),
    )
    async with provider_origin(
        db_session_factory,
        admission,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="t",
        attended=False,
    ) as origin:
        assert not origin.attended, "the MCP gate must read this turn as unattended"
        assert (
            origin.direct_mention_message_id,
            origin.lease_holder,
            origin.door_release_revision,
        ) == (None, None, None), "an unattended provider execution has no gateway evidence"
        async with db_session_factory() as evidence_db:
            assert (
                await evidence_db.scalar(
                    text(
                        "SELECT direct_mention_user_id IS NULL AND door_release_evidence IS NULL "
                        "FROM turn_origins WHERE id = :id"
                    ),
                    {"id": origin.id},
                )
                is True
            )
        assert origin.responder_ma_agent_id == "agent"
        assert origin.parent_channel_id == "parent"
    async with db_session_factory() as session:
        gone = await get_active_origin(
            session,
            origin_id=origin.id,
            tenant_id=tenant.id,
            account_id=account.id,
            platform="discord",
            now=origin.created_at,
        )
    assert gone is None, "the origin must not outlive the turn"
    assert uuid.UUID(str(origin.id))


@pytest.mark.parametrize("shared", [False, True], ids=["own-connection", "callers"])
async def test_native_owner_gate_refuses_a_role_gated_agent_once_the_owner_lost_the_role(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    shared: bool,
) -> None:
    tenant = await make_tenant(db_session)
    rules = {"worker": AgentRule(invoker_role_ids=("1",))}
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(agent_rules=rules)
    )
    await db_session.commit()
    members = FixtureMembershipResolver()
    deps = SimpleNamespace(sessionmaker=db_session_factory, membership_resolver=members)
    admission = SimpleNamespace(
        agent=SimpleNamespace(name="worker", metadata={}),
        grant=SimpleNamespace(subject=SimpleNamespace(platform_user_id="42")),
    )

    async def ask() -> None:
        gate = native_owner_gate(cast("Any", deps), cast("Any", admission), tenant.id)
        if not shared:
            await gate()
            return
        async with db_session_factory() as db:
            await gate.check(db)

    members.members["42"] = Membership(is_member=True, role_ids=("1",))
    await ask()
    members.members["42"] = Membership(is_member=True, role_ids=("2",))
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await ask()


async def test_a_provider_origin_without_an_origin_channel_sits_at_its_thread(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Origin-bound tools address the origin's channel: never the channel the turn is charged to."""
    tenant = await make_tenant(db_session)
    account = await make_account(db_session, tenant=tenant)
    await db_session.commit()
    admission = cast(
        "Admission",
        SimpleNamespace(
            account_id=account.id,
            origin_channel_id=None,
            budget_channel_id="charged",
            agent=SimpleNamespace(id="agent", name="Agent"),
            config=SimpleNamespace(agent_name=None),
            hold=None,
            shared_channel=False,
        ),
    )
    async with provider_origin(
        db_session_factory,
        admission,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="t",
        attended=True,
    ) as origin:
        assert origin.parent_channel_id == "t"
