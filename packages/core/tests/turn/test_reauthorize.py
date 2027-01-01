"""Admission decided again at the moment the session is built (model: G_recheck_at_create).

`admit()` decides on the policy as it was; the session is built, reused,
replaced or recovered later. Each test admits a turn, changes the policy the
way an operator would in between, and asks `reauthorize` -- the check
`bind_session` and the dead-session recovery run before any session does.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import httpx
import pytest
from daimon.core import membership_subject, native_admins
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Surface, build_agent_ref, build_subject, build_turn_place
from daimon.core.channel_audience import ChannelAudience
from daimon.core.discord_membership import DiscordRestMembershipResolver
from daimon.core.provider_keys import DEFAULT_KEY_ENV
from daimon.core.scope import ResolvedConfig
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Role
from daimon.core.turn import admission as turn_admission
from daimon.core.turn import outcomes
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    AdmissionGrant,
    DmSource,
    reauthorize,
)
from daimon.core.turn.errors import DmSourceSealedError
from daimon.core.turn.notices import (
    RefusalNouns,
    admission_refusal_lines,
    render_termination_notice,
)
from daimon.core.turn.termination import termination_reason
from daimon.testing.builders import admit_chat, plain_turn_deps
from daimon.testing.ma_models import ma_agent, ma_environment
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .conformance_support import REVISION
from .test_admission import (
    _NOW,
    _admittable_router,
    _deps,
    _seed_admittable_tenant,
)


async def _admit(db_session_factory, tmp_path: Path, tenant, *, role=Role.USER, is_dm=False):  # type: ignore[no-untyped-def]
    if is_dm:
        from daimon.core.stores.direct_messages import set_dm_enabled

        async with db_session_factory.begin() as session:
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    from daimon.core.membership import CachedMembershipResolver, Membership

    async def member(*_args):
        return Membership(is_member=True, is_admin=role is Role.ADMIN)

    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    deps = replace(deps, membership_resolver=CachedMembershipResolver(member))
    admission = await admit_chat(
        deps,
        tenant,
        external_user_id="member-1",
        thread_id="thr-1",
        now=_NOW,
        role=role,
        is_dm=is_dm,
        verified_membership=True,
    )
    return deps, admission


async def _set_policy(db_session: AsyncSession, tenant, policy: TenantAccessPolicy) -> None:  # type: ignore[no-untyped-def]
    await set_access_policy(db_session, tenant_id=tenant.id, policy=policy)
    await db_session.commit()


async def test_a_pin_added_after_admission_refuses_the_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)

    await _set_policy(
        db_session, tenant, TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await reauthorize(deps, admission)
    assert exc_info.value.reason == "runs_elsewhere"


async def test_a_channel_protected_after_admission_refuses_the_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)

    await _set_policy(db_session, tenant, TenantAccessPolicy(protected_channel_ids=("chan-1",)))

    with pytest.raises(AdmissionDenied) as exc_info:
        await reauthorize(deps, admission)
    assert exc_info.value.reason == "writers_none"


async def test_an_invoker_removed_after_admission_is_refused(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)

    await _set_policy(db_session, tenant, TenantAccessPolicy(invoker_user_ids=("someone-else",)))

    with pytest.raises(AdmissionDenied) as exc_info:
        await reauthorize(deps, admission)
    assert exc_info.value.reason == "invoker_not_allowed"


async def test_a_seal_added_after_admission_is_stamped_and_makes_memory_read_only(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)
    assert admission.origin_seal_ids == frozenset()

    await _set_policy(db_session, tenant, TenantAccessPolicy(sealed_channel_ids=("chan-1",)))

    current = await reauthorize(deps, admission)
    assert current.origin_seal_ids == frozenset({"chan-1"})
    assert current.memory_read_only
    assert current.source_sealed


async def test_an_unseal_after_admission_never_drops_a_seal_the_turn_had(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(sealed_channel_ids=("chan-1",))
    )
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)

    await _set_policy(db_session, tenant, TenantAccessPolicy())

    current = await reauthorize(deps, admission)
    assert current.origin_seal_ids == frozenset({"chan-1"})


async def test_an_admin_dm_stays_exempt_and_an_unchanged_policy_returns_the_same_admission(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
    )
    deps, admission = await _admit(
        db_session_factory, tmp_path, tenant, role=Role.ADMIN, is_dm=True
    )

    assert await reauthorize(deps, admission) == admission


async def test_bind_session_decides_again_before_any_session_is_found_or_created(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The chokepoint wiring: a pin added after admit refuses inside `bind_session`,
    before `prepare_session_for_turn` runs."""
    from daimon.core import session_preparation
    from daimon.core.turn.prepare import bind_session

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)
    await _set_policy(
        db_session, tenant, TenantAccessPolicy(agent_channel_pins={"daimon": ("elsewhere",)})
    )

    async def must_not_run(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("a refused turn must not reach session preparation")

    monkeypatch.setattr(session_preparation, "prepare_session_for_turn", must_not_run)

    with pytest.raises(AdmissionDenied):
        await bind_session(
            deps,
            admission,
            tenant_id=tenant.id,
            platform="discord",
            external_user_id="member-1",
            thread_id="thr-1",
            session_account_id=admission.account_id,
            reuse_existing=True,
        )


async def test_a_dm_source_sealed_after_admission_refuses_the_dm_session(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """The DM path records its source in the grant; a seal on it since admission stops the DM."""
    from daimon.core.turn.admission import DmSource
    from daimon.core.turn.errors import DmSourceSealedError

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant, is_dm=True)
    assert admission.grant is not None
    admission = replace(
        admission,
        grant=replace(
            admission.grant, dm_source=DmSource(channel_id="src-chan", thread_id="src-thr")
        ),
    )

    await _set_policy(db_session, tenant, TenantAccessPolicy(sealed_channel_ids=("src-chan",)))

    with pytest.raises(DmSourceSealedError):
        await reauthorize(deps, admission)


async def test_an_isolation_added_after_admission_refuses_a_shared_agent(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)

    await _set_policy(
        db_session,
        tenant,
        TenantAccessPolicy(
            sealed_channel_ids=("chan-1",),
            isolated_channel_ids=("chan-1",),
            agent_channel_pins={"local": ("chan-1",)},
        ),
    )

    with pytest.raises(AdmissionDenied) as exc_info:
        await reauthorize(deps, admission)
    assert exc_info.value.reason == "own_agents_only"


async def test_an_isolated_channels_own_agent_keeps_its_memory_writable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    isolated = TenantAccessPolicy(
        sealed_channel_ids=("chan-1",),
        isolated_channel_ids=("chan-1",),
        agent_channel_pins={"daimon": ("chan-1",)},
    )
    tenant = await _seed_admittable_tenant(db_session, policy=isolated)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant)
    assert admission.source_sealed and not admission.memory_read_only

    current = await reauthorize(deps, admission)
    assert current.source_sealed and not current.memory_read_only


async def test_role_removed_after_admission_refuses_reauthorization(
    db_session, db_session_factory, tmp_path
):  # type: ignore[no-untyped-def]
    from daimon.core.membership import CachedMembershipResolver, Membership

    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(invoker_role_ids=("123",))
    )
    facts = [Membership(is_member=True, role_ids=("123",))]

    async def fetch(tenant_id, guild_id, user_id):  # type: ignore[no-untyped-def]
        return facts[0]

    resolver = CachedMembershipResolver(fetch)
    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        membership_resolver=resolver,
    )
    admission = await admit_chat(deps, tenant, external_user_id="member-1", now=_NOW)
    facts[0] = Membership(is_member=True)
    resolver.invalidate(tenant.id, tenant.external_id, "member-1")
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await reauthorize(deps, admission)


@pytest.mark.parametrize("checkpoint", ["admission", "reauthorization"])
@pytest.mark.parametrize("lookup", ["timeout", "unverified_404", "unknown_member"])
async def test_discord_membership_refusal_at_both_checks(
    monkeypatch: pytest.MonkeyPatch,
    checkpoint: str,
    lookup: str,
) -> None:
    tenant = SimpleNamespace(id=uuid4(), external_id="789", platform="discord", archived_at=None)
    user_id, channel_id, account_id = "456", "321", uuid4()
    # Stub storage I/O and Discord transport. Both turn gates and the membership
    # resolver run their actual decision code without credentials or a database.
    monkeypatch.setattr(membership_subject, "get_tenant", AsyncMock(return_value=tenant))
    monkeypatch.setattr(native_admins, "is_daimon_admin", AsyncMock(return_value=False))
    monkeypatch.setattr(outcomes, "_write", AsyncMock())
    monkeypatch.setattr(turn_admission, "audience_mode", AsyncMock(return_value="off"))
    monkeypatch.setattr(turn_admission, "find_platform_principal", AsyncMock(return_value=None))
    monkeypatch.setattr(
        turn_admission,
        "load_access_policy",
        AsyncMock(return_value=TenantAccessPolicy(invoker_role_ids=("123",))),
    )
    monkeypatch.setattr(
        turn_admission,
        "channel_has_outsiders",
        AsyncMock(return_value=ChannelAudience(False, False, False, "none")),
    )
    requested: list[str] = []

    def discord(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.path)
        if lookup == "timeout":
            raise httpx.ReadTimeout("Discord did not answer", request=request)
        code = 10007 if lookup == "unknown_member" else 10004
        return httpx.Response(404, json={"code": code})

    session = AsyncMock()
    session.__aenter__.return_value.get.return_value = None  # no harness setup of its own
    deps = plain_turn_deps(
        MagicMock(),
        MagicMock(return_value=session),
        membership_resolver=DiscordRestMembershipResolver(
            "test-token", transport=httpx.MockTransport(discord)
        ),
    )
    with pytest.raises(AdmissionDenied) as refused:
        if checkpoint == "admission":
            await admit_chat(
                deps,
                tenant.id,
                external_user_id=user_id,
                channel_id=channel_id,
                personless_account_id=account_id,
                now=_NOW,
            )
        else:
            place = build_turn_place(channel_id=channel_id, thread_id=None)
            grant = AdmissionGrant(
                tenant_id=tenant.id,
                subject=build_subject(
                    is_admin=False,
                    platform_user_id=user_id,
                    role_ids=("123",),
                    verified_membership=True,
                ),
                surface=Surface.CHANNEL,
                turn_place=place,
                agent=build_agent_ref("daimon", {}),
                run_place=place,
                channel_id=channel_id,
                thread_id=None,
                is_dm=False,
                platform="discord",
            )
            await reauthorize(
                deps,
                Admission(
                    account_id=account_id,
                    agent=ma_agent(id="ag_1", name="daimon", tenant_id=tenant.id),
                    environment=ma_environment(id="env_1", name="default", tenant_id=tenant.id),
                    config=ResolvedConfig(),
                    grant=grant,
                ),
            )

    error = refused.value
    assert requested == [f"/api/v10/guilds/{tenant.external_id}/members/{user_id}"]
    absent = lookup == "unknown_member"
    assert error.reason == ("invoker_not_allowed" if absent else "membership_unavailable")
    _, next_step = admission_refusal_lines(error.reason, RefusalNouns.for_platform("discord"))
    assert next_step == ("Ask an admin to add you." if absent else "Try again in a minute.")
    if not absent:
        notice = render_termination_notice(termination_reason(error), error=error)
        assert notice is not None
        assert notice.next_step == next_step


async def test_concurrent_role_admissions_do_not_need_nested_pool_connections(
    db_session, db_engine, tmp_path
):  # type: ignore[no-untyped-def]
    import asyncio

    from daimon.core.membership import CachedMembershipResolver, Membership

    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(invoker_role_ids=("123",))
    )

    async def fetch(tenant_id, guild_id, user_id):  # type: ignore[no-untyped-def]
        await asyncio.sleep(0)
        return Membership(is_member=True, role_ids=("123",))

    factory = async_sessionmaker(db_engine, expire_on_commit=False)
    deps = replace(
        _deps(
            sessionmaker=factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        membership_resolver=CachedMembershipResolver(fetch),
    )
    async with asyncio.timeout(10):
        admissions = await asyncio.gather(
            *(admit_chat(deps, tenant, external_user_id=user, now=_NOW) for user in ("one", "two"))
        )
    assert len(admissions) == 2


async def test_native_private_surface_does_not_inherit_conversation_opt_in(
    db_session, db_session_factory, tmp_path
):
    from daimon.core.stores.direct_messages import set_dm_enabled

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant, is_dm=True)
    assert not admission.grant.cold_dm and admission.grant.dm_source is None
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    assert await reauthorize(deps, admission) == admission


async def test_admin_bypass_disabled_after_admission(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    policy = TenantAccessPolicy(invoker_user_ids=("someone-else",))
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant, role=Role.ADMIN)
    await _set_policy(db_session, tenant, policy.model_copy(update={"invoker_admin_bypass": False}))
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await reauthorize(deps, admission)


@pytest.mark.parametrize("is_admin", [False, True])
@pytest.mark.parametrize("checkpoint", ["continuation", "queued_send", "tool_recheck"])
async def test_agent_role_revoked_without_cache_invalidation_denies_every_recheck(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    is_admin: bool,
    checkpoint: str,
) -> None:
    from daimon.core.access_policy import AgentRule
    from daimon.core.membership import CachedMembershipResolver, Membership
    from daimon.core.turn.admission import decide_before_send

    tenant = await _seed_admittable_tenant(
        db_session,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
    )
    facts = [Membership(is_member=True, role_ids=("123",), is_admin=is_admin)]
    fresh: list[bool] = []

    class Resolver(CachedMembershipResolver):
        async def resolve(
            self,
            tenant_id: UUID,
            guild_id: str,
            user_id: str,
            *,
            require_fresh: bool = False,
        ) -> Membership:
            fresh.append(require_fresh)
            return await super().resolve(tenant_id, guild_id, user_id, require_fresh=require_fresh)

    async def fetch(*_args: object) -> Membership:
        return facts[0]

    deps = replace(
        _deps(
            sessionmaker=db_session_factory,
            defaults_root=tmp_path,
            router=_admittable_router(tenant),
        ),
        membership_resolver=Resolver(fetch),
    )
    admission = await admit_chat(
        deps, tenant, external_user_id="member-1", thread_id="thr-1", now=_NOW
    )
    assert admission.grant is not None
    assert admission.grant.subject.role_ids == ("123",)
    facts[0] = Membership(is_member=True, is_admin=is_admin)
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        if checkpoint == "queued_send":
            await decide_before_send(deps, admission)()
        elif checkpoint == "continuation":
            await admit_chat(deps, tenant, external_user_id="member-1", thread_id="thr-1", now=_NOW)
        else:
            await reauthorize(deps, admission)
    assert fresh[-1] is True


async def test_agent_role_gate_denies_missing_resolver_on_new_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    from daimon.core.access_policy import AgentRule

    tenant = await _seed_admittable_tenant(
        db_session,
        policy=TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
    )
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await admit_chat(
            deps,
            tenant,
            external_user_id="member-1",
            now=_NOW,
            role=Role.ADMIN,
            role_ids=("123",),
            verified_membership=True,
        )


@pytest.mark.parametrize(
    "origin,attended",
    [
        ("chat", False),  # timer continuation retains the chat rendering origin
        ("watch_fired", True),
        ("job_finished", True),
        ("routine", True),
        ("long_job", True),
        ("cli", True),
        ("headless", True),
        ("new_wake_reason", True),
        ("github_access_ready", True),
        ("private_input_applied", True),
    ],
)
@pytest.mark.parametrize(("owner_roles", "admitted"), [(("123",), True), (("999",), False)])
async def test_nonhuman_origins_admit_gated_agent_only_for_an_owner_holding_the_role(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    origin: str,
    attended: bool,
    owner_roles: tuple[str, ...],
    admitted: bool,
) -> None:
    from dataclasses import replace
    from unittest.mock import AsyncMock

    from daimon.core.access_policy import AgentRule
    from daimon.core.membership import CachedMembershipResolver, Membership

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, _ = await _admit(db_session_factory, tmp_path, tenant)
    deps = replace(
        deps,
        membership_resolver=CachedMembershipResolver(
            AsyncMock(return_value=Membership(is_member=True, role_ids=owner_roles)),
        ),
    )
    await _set_policy(
        db_session,
        tenant,
        TenantAccessPolicy(agent_rules={"daimon": AgentRule(invoker_role_ids=("123",))}),
    )

    async def run() -> object:
        return await admit_chat(
            deps,
            tenant,
            external_user_id="member-1",
            thread_id="thr-1",
            now=_NOW,
            origin=origin,
            attended=attended,
        )

    if admitted:
        await run()
        return
    with pytest.raises(AdmissionDenied, match="invoker_not_allowed"):
        await run()


async def test_a_sealed_source_room_is_told_before_a_provider_that_is_gone(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both refuse the turn. Who may have the answer is decided first, so the source room is
    what the person is told of, and the provider only when the room still allows it."""
    monkeypatch.delenv(DEFAULT_KEY_ENV["openai"], raising=False)
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    deps, admission = await _admit(db_session_factory, tmp_path, tenant, is_dm=True)
    assert admission.grant is not None
    deps = replace(deps, channel_backends=True)
    admission = replace(
        admission,
        backend_revision=REVISION,
        backend_revision_origin="channel",
        grant=replace(admission.grant, dm_source=DmSource("chan-9", None)),
    )

    with pytest.raises(AdmissionDenied) as gone:
        await reauthorize(deps, admission)
    assert (gone.value.reason, gone.value.cause) == (
        "backend_unsupported",
        "provider_not_configured",
    )

    await _set_policy(db_session, tenant, TenantAccessPolicy(sealed_channel_ids=("chan-9",)))
    with pytest.raises(DmSourceSealedError, match="dm_source_limited"):
        await reauthorize(deps, admission)
