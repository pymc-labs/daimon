"""Who may run a role-gated agent unattended: a freshly verified owner holding its roles."""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import httpx
import pytest
from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.agent_rename import rename_user_agent
from daimon.core.authz import (
    Action,
    AgentRef,
    Subject,
    Surface,
    authorize,
    build_subject,
    holds_agent_roles,
)
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.mux_backend import platform_scope
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.tool_safety import ToolSafetyPolicy
from daimon.core.turn import unattended
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.unattended import (
    PRINCIPAL_RECHECK_SECONDS,
    PrincipalCheck,
    gate_session_snapshot,
    native_owner_gate,
    owner_principal_check,
)
from daimon.testing import ma_agent
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_tenant
from mux.testing.drivers.anthropic.ma import (
    FakeMAState,
    build_fake_anthropic,
    ma_session,
    make_fake_ma_handler,
)
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

POLICY = TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))})
AGENT = AgentRef.of("daimon")
OWNER = Subject(
    platform_user_id="u1", role_ids=("123",), verified_membership=True, membership_fresh=True
)


def test_fresh_owner_holding_the_role_qualifies() -> None:
    assert holds_agent_roles(POLICY, AGENT.names, OWNER)


@pytest.mark.parametrize(
    "change",
    [
        {"membership_fresh": False},
        {"verified_membership": None},
        {"verified_membership": False},
        {"role_ids": ("999",)},
        {"role_ids": ()},
        {"platform_user_id": None},
        {"client": True},
        {"is_admin": True, "role_ids": ()},
    ],
)
def test_forged_or_missing_facts_never_qualify(change: dict[str, object]) -> None:
    assert not holds_agent_roles(POLICY, AGENT.names, replace(OWNER, **change))


def test_build_subject_drops_freshness_without_verified_membership() -> None:
    assert not build_subject(
        is_admin=False, platform_user_id="u1", membership_fresh=True
    ).membership_fresh
    assert not build_subject(
        is_admin=False,
        platform_user_id="u1",
        verified_membership=True,
        client=True,
        membership_fresh=True,
    ).membership_fresh


def test_routine_run_and_save_follow_the_owner_not_an_admin() -> None:
    def decide(action: Action, subject: Subject) -> bool:
        return bool(
            authorize(POLICY, subject=subject, action=action, surface=Surface.ROUTINE, agent=AGENT)
        )

    for action in (Action.RUN_AGENT, Action.SAVE_ROUTINE):
        assert decide(action, OWNER)
        assert not decide(action, replace(OWNER, role_ids=(), is_admin=True))
        assert not decide(action, replace(OWNER, membership_fresh=False))
        assert not decide(action, Subject())


async def _unchanged() -> TenantAccessPolicy:
    return POLICY


class _Clock:
    now = 0.0

    def __call__(self) -> float:
        return self.now


def _check(monkeypatch: pytest.MonkeyPatch, reads: list[Subject | Exception], clock: _Clock):
    calls: list[int] = []

    async def fake_resolve(*_a: object, **kw: object) -> Subject:
        assert kw["require_fresh"] is True
        calls.append(1)
        out = reads[min(len(calls), len(reads)) - 1]
        if isinstance(out, Exception):
            raise out
        return out

    monkeypatch.setattr(unattended, "resolve_subject", fake_resolve)
    check = owner_principal_check(
        object(),  # type: ignore[arg-type]
        None,
        tenant_id=uuid.uuid4(),
        owner_user_id="u1",
        clock=clock,
    )
    return check, calls


async def test_owner_check_memoizes_for_a_minute_then_rereads(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _Clock()
    lapsed = replace(OWNER, role_ids=())
    check, calls = _check(monkeypatch, [OWNER, lapsed], clock)
    assert await check(POLICY, _unchanged, AGENT)
    clock.now = PRINCIPAL_RECHECK_SECONDS - 1
    assert await check(POLICY, _unchanged, AGENT)
    assert len(calls) == 1
    clock.now = PRINCIPAL_RECHECK_SECONDS
    assert not await check(POLICY, _unchanged, AGENT)
    assert len(calls) == 2


async def test_owner_check_denies_and_forgets_a_denial(monkeypatch: pytest.MonkeyPatch) -> None:
    clock = _Clock()
    check, calls = _check(monkeypatch, [replace(OWNER, role_ids=()), OWNER], clock)
    assert not await check(POLICY, _unchanged, AGENT)
    assert await check(POLICY, _unchanged, AGENT), "a denial is not remembered"
    assert len(calls) == 2


async def test_owner_check_raises_when_the_platform_cannot_say(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from daimon.core.turn.errors import AdmissionDenied
    from daimon.core.workflows.step_errors import classify_step_error

    unknown = replace(
        OWNER, verified_membership=None, membership_fresh=False, membership_lookup_failed=True
    )
    check, calls = _check(monkeypatch, [unknown, OWNER], _Clock())
    with pytest.raises(AdmissionDenied, match="membership_unavailable") as refused:
        await check(POLICY, _unchanged, AGENT)
    assert classify_step_error(refused.value, site="test").error_class == "retryable"
    assert await check(POLICY, _unchanged, AGENT)
    assert len(calls) == 2, "a temporary refusal is never cached as an authorization"


async def test_owner_check_without_an_owner_denies() -> None:
    check = owner_principal_check(None, None, tenant_id=None, owner_user_id=None)
    assert not await check(POLICY, _unchanged, AGENT)


def _rules(**needs: str) -> TenantAccessPolicy:
    return TenantAccessPolicy(
        agent_rules={name: AgentRule(invoker_role_ids=(role,)) for name, role in needs.items()}
    )


@contextmanager
def _rule_reads(sessions: async_sessionmaker[AsyncSession]) -> Iterator[list[str]]:
    """The statements that read a stored access policy, as the database got them."""
    engine = sessions.kw["bind"].sync_engine
    seen: list[str] = []

    def observe(_connection: object, _cursor: object, statement: str, *_rest: object) -> None:
        if "FROM tenant_access_policies" in statement:
            seen.append(statement)

    event.listen(engine, "before_cursor_execute", observe)
    try:
        yield seen
    finally:
        event.remove(engine, "before_cursor_execute", observe)


async def _pass_gate(
    gate: str,
    client: AsyncAnthropic,
    agent: BetaManagedAgentsAgent,
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    resolver: CachedMembershipResolver,
    check: PrincipalCheck | None = None,
) -> None:
    """The run of owner `u1` passes the `native` gate, or the managed one with `check`."""
    if gate == "native":
        deps = SimpleNamespace(sessionmaker=sessions, membership_resolver=resolver)
        grant = SimpleNamespace(subject=SimpleNamespace(platform_user_id="u1"))
        admission = SimpleNamespace(agent=agent, grant=grant)
        await native_owner_gate(cast("Any", deps), cast("Any", admission), tenant_id)()
        return
    await gate_session_snapshot(
        client,
        ma_session(id="ses_gate", agent=agent),
        ToolSafetyPolicy(enabled=True),
        scope=platform_scope("test unattended gate"),
        public_url=None,
        session_factory=sessions,
        tenant_id=tenant_id,
        entry_point="routine",
        principal_check=check
        or owner_principal_check(sessions, resolver, tenant_id=tenant_id, owner_user_id="u1"),
    )


# The rules before the wait | what is done during it: the rules saved, or a rename of the agent.
RULE_CHANGES: dict[str, tuple[TenantAccessPolicy, TenantAccessPolicy | str]] = {
    "unchanged": (_rules(research="123"), _rules(research="123")),
    "tightened": (_rules(research="123"), _rules(research="456")),
    "loosened": (_rules(research="456"), _rules(research="123")),
    "removed": (_rules(research="456"), _rules()),
    "renamed": (_rules(research="456"), "analysis"),
}


# In "managed-agent-read" the wait is the provider's answer about the agent.
@pytest.mark.parametrize("gate", ["native", "managed", "managed-agent-read"])
@pytest.mark.parametrize("change", RULE_CHANGES)
async def test_a_change_during_the_lookup_can_only_refuse_the_run(
    committing_sessionmaker: async_sessionmaker[AsyncSession], gate: str, change: str
) -> None:
    """The owner of an agent named `research` holds role 123."""
    sessions = committing_sessionmaker
    before, during = RULE_CHANGES[change]
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        await seed_access_policy(db, tenant_id=tenant.id, policy=before)
    agent = ma_agent(id="agent_x", name="research", tenant_id=tenant.id)
    provider = make_fake_ma_handler(FakeMAState(agents={"agent_x": agent.model_dump(mode="json")}))
    posts: list[str] = []

    async def make_change() -> None:
        if isinstance(during, str):
            async with build_fake_anthropic(provider) as admin:
                await rename_user_agent(
                    admin,
                    sessions,
                    tenant_id=tenant.id,
                    old="research",
                    new=during,
                    relay_servers=(),
                )
            async with sessions() as db:
                moved = await load_access_policy(db, tenant_id=tenant.id)
            assert list(moved.agent_rules) == [during]
            return
        async with sessions.begin() as db:
            await seed_access_policy(db, tenant_id=tenant.id, policy=during)

    async def fetch(*_args: object) -> Membership:
        if gate != "managed-agent-read":
            await make_change()
        return Membership(is_member=True, role_ids=("123",))

    async def serve(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            posts.append(request.url.path)
        answer = provider(request)
        if gate == "managed-agent-read":
            await make_change()
        return answer

    async with build_fake_anthropic(serve) as client:
        with (
            nullcontext()
            if change == "unchanged"
            else pytest.raises(AdmissionDenied, match="invoker_not_allowed")
        ):
            await _pass_gate(
                gate, client, agent, sessions, tenant.id, CachedMembershipResolver(fetch)
            )
    assert posts == []


@pytest.mark.parametrize("gate", ["native", "managed"])
@pytest.mark.parametrize(
    ("policy", "reads", "lookups"),
    [(_rules(), 1, 0), (_rules(other="123"), 1, 0), (_rules(research="123"), 2, 1)],
    ids=["no-rule", "another-agents-rule", "restricted"],
)
async def test_only_a_restricted_agent_costs_an_owner_lookup_and_a_second_rule_read(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    gate: str,
    policy: TenantAccessPolicy,
    reads: int,
    lookups: int,
) -> None:
    sessions = committing_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        await seed_access_policy(db, tenant_id=tenant.id, policy=policy)
    agent = ma_agent(id="agent_x", name="research", tenant_id=tenant.id)
    provider = make_fake_ma_handler(FakeMAState(agents={"agent_x": agent.model_dump(mode="json")}))
    asked: list[object] = []

    async def fetch(*args: object) -> Membership:
        asked.append(args)
        return Membership(is_member=True, role_ids=("123",))

    async with build_fake_anthropic(provider) as client:
        with _rule_reads(sessions) as seen:
            await _pass_gate(
                gate, client, agent, sessions, tenant.id, CachedMembershipResolver(fetch)
            )
    assert (len(seen), len(asked)) == (reads, lookups)


async def test_a_rule_added_during_the_agent_read_leaves_the_owner_to_the_next_send(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    """The first send is judged by a rule that did not name the agent, so nothing about the owner
    is remembered: the confirmation ten seconds later asks the platform, and refuses."""
    sessions = committing_sessionmaker
    async with sessions.begin() as db:
        tenant = await make_tenant(db)
        await seed_access_policy(db, tenant_id=tenant.id, policy=_rules(other="123"))
    agent = ma_agent(id="agent_x", name="research", tenant_id=tenant.id)
    provider = make_fake_ma_handler(FakeMAState(agents={"agent_x": agent.model_dump(mode="json")}))
    clock, holds, asked = _Clock(), ["123"], list[object]()

    async def serve(request: httpx.Request) -> httpx.Response:
        answer = provider(request)
        async with sessions.begin() as db:
            await seed_access_policy(
                db, tenant_id=tenant.id, policy=_rules(other="123", research="123")
            )
        return answer

    async def fetch(*args: object) -> Membership:
        asked.append(args)
        return Membership(is_member=True, role_ids=tuple(holds))

    resolver = CachedMembershipResolver(fetch)
    check = owner_principal_check(
        sessions, resolver, tenant_id=tenant.id, owner_user_id="u1", clock=clock
    )
    async with build_fake_anthropic(serve) as client:
        await _pass_gate("managed", client, agent, sessions, tenant.id, resolver, check)
        assert asked == []
        holds.clear()
        clock.now = 10.0
        with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
            await _pass_gate("managed", client, agent, sessions, tenant.id, resolver, check)
    assert len(asked) == 1


def test_only_the_resolvers_and_the_subject_builder_mark_membership_fresh() -> None:
    """A fresh mark is a claim about a platform read; nothing else may make it."""
    root = Path(__file__).resolve().parents[3] / "packages"
    pattern = re.compile(r"membership_fresh\s*=\s*(?!False\b)")
    found = {
        str(p.relative_to(root))
        for p in root.rglob("*.py")
        if "/tests/" not in str(p) and pattern.search(p.read_text())
    }
    assert found == {
        "core/daimon/core/authz.py",
        "core/daimon/core/membership_subject.py",
        "adapters/mcp/daimon/adapters/mcp/tools/routines.py",
    }
