"""DM access I/O: grants, locks and picks decide a person's DM at start and at delivery."""

from __future__ import annotations

import uuid
from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from daimon.core.access_policy import AgentRule, ChannelRule, TenantAccessPolicy
from daimon.core.authz import AgentRef, Place, Surface, build_subject
from daimon.core.config import DirectMessagePolicy, Settings
from daimon.core.direct_messages import (
    DirectMessageAccessRevoked,
    DirectMessageMembershipUnknown,
    DirectMessageReply,
    require_dm_delivery,
    require_dm_turn_grant,
    start_cold_dm,
    start_dm,
)
from daimon.core.dm_access import (
    SEALED_SINCE_MESSAGE,
    DmAgent,
    DmAgentListing,
    decide_dm,
    groups_by_members,
    list_routable_dm_agents,
    lookup_dm_groups,
    member_roles,
    permits_dm,
    private_chat_over,
    resolve_groups,
    roles_by_membership,
    sender_admission,
    sender_admits,
)
from daimon.core.dm_routing import DmChoose, DmRefused, DmStart
from daimon.core.errors import UserFacingError
from daimon.core.features.service import FeatureActor, change_feature
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.native_admins import GroupLookupFailed
from daimon.core.privacy import collect_purge_preview, held_lines
from daimon.core.purge import purge_account, purge_principal
from daimon.core.scope import ResolvedConfig
from daimon.core.stores import dm_access as store
from daimon.core.stores.direct_messages import (
    delete_conversations_for_account,
    dm_enabled,
    get_conversation,
    set_dm_agent_name,
    set_dm_enabled,
)
from daimon.core.turn.admission import Admission, AdmissionGrant
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import (
    make_account,
    make_dm_conversation,
    make_platform_principal,
    make_tenant,
)
from daimon.testing.ma import MARouter
from daimon.testing.ma_models import ma_agent, ma_environment
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import build_fake_anthropic
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

NOW = datetime(2026, 1, 1, tzinfo=UTC)
POLICY = TenantAccessPolicy()
ADA = build_subject(is_admin=False, platform_user_id="999", verified_membership=True)
BLIND = build_subject(is_admin=False, platform_user_id="999")


def dm_agent(name: str, tenant_id: uuid.UUID) -> DmAgent:
    record = ma_agent(id=f"ag_{name}", name=name, tenant_id=tenant_id)
    return DmAgent(name, record.id, AgentRef.of(name))


async def seed(factory, *names: str, routed: bool = False):
    """A workspace with DMs on; `routed` adds a rule sending everyone to the default."""
    async with factory.begin() as session:
        tenant = await make_tenant(session, workspace_id="700000101")
        account = await make_account(session, tenant=tenant)
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        if routed:
            await store.add_rule(
                session, tenant_id=tenant.id, subject="everyone", subject_id=None,
                agent_name=None, locked=False, set_by=None, now=NOW,
            )  # fmt: skip
    return tenant, account, [dm_agent(n, tenant.id) for n in names]


async def decide(factory, tenant, agents, subject=ADA, account_id=None):
    async with factory() as session:
        return await decide_dm(
            session,
            None,
            POLICY,
            tenant_id=tenant.id,
            platform="discord",
            agents=agents,
            subject=subject,
            account_id=account_id,
        )


async def test_decide_dm_with_dms_off_refuses(db_session_factory):
    """A workspace with DMs off reaches no agent, however its grants read."""
    tenant, _, agents = await seed(db_session_factory, "a")
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    decision = await decide(db_session_factory, tenant, agents)
    assert decision.route == DmRefused("no_agent"), "DMs off admit nobody"


@pytest.mark.parametrize(
    ("platform", "thread", "over"),
    [
        ("teams", "a:chat", True),
        ("teams", "a:chat;setup=1", False),
        ("teams", "", False),
        ("teams", "19:room@thread.tacv2;messageid=1", False),
        ("teams", "19:group@thread.v2", False),
        ("slack", "dm:1", True),
        ("discord", "dm:1", True),
        ("slack", "1700000000.000100", False),
        ("discord", "222", False),
    ],
)
async def test_only_a_private_chat_ends_when_dms_go_off(db_session_factory, platform, thread, over):
    tenant, account, _ = await seed(db_session_factory)
    place = {"tenant_id": tenant.id, "account_id": account.id, "platform": platform}
    async with db_session_factory.begin() as session:
        if platform == "teams":
            assert await private_chat_over(session, **place, scope_id=thread) is None, "DMs are on"
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
        why = await private_chat_over(session, **place, scope_id=thread)
    assert (why is not None and "are off here" in why) is over, why


@pytest.mark.parametrize("source", ["123", None], ids=["channel", "started before sources"])
async def test_a_chat_closed_by_its_channel_names_the_channel(db_session_factory, source):
    """The person is sent back to it, so they are told which one it is."""
    tenant, account, _ = await seed(db_session_factory)
    policy = TenantAccessPolicy(channel_rules={"123": ChannelRule(readers="inside")})
    async with db_session_factory.begin() as session:
        await make_dm_conversation(
            session, tenant=tenant, account_id=account.id, source_channel_id=source
        )
        await seed_access_policy(session, tenant_id=tenant.id, policy=policy)
        why = await private_chat_over(
            session, tenant_id=tenant.id, account_id=account.id, platform="discord",
            scope_id="dm:1",
        )  # fmt: skip
    where = f"\n\nChannel: <#{source}>" if source else ""
    assert why == f"{SEALED_SINCE_MESSAGE}{where}"


@pytest.mark.parametrize(("platform", "on"), [("discord", True), ("slack", True), ("teams", True)])
async def test_dm_enabled_when_unset_then_the_workspace_platform_default_holds(
    db_session_factory, platform, on
):
    """Every caller gets the workspace's own platform default (DMs start on)."""
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id=f"{platform}-1")
    async with db_session_factory() as session:
        assert await dm_enabled(session, tenant_id=tenant.id) is on, platform
        assert not await dm_enabled(session, tenant_id=uuid.uuid4()), "no workspace, no DMs"


async def test_decide_dm_with_one_open_agent_starts_it(db_session_factory):
    """A sole agent that admits the person is reached at once."""
    tenant, _, agents = await seed(db_session_factory, "a", routed=True)
    decision = await decide(db_session_factory, tenant, agents)
    assert decision.route == DmStart("a", "only"), "one agent in play starts directly"


async def test_decide_dm_when_unrouted_then_only_the_default_starts(db_session_factory):
    """With no rule or narrower grant, a sole agent does not start, yet stays usable."""
    tenant, _, agents = await seed(db_session_factory, "a")
    decision = await decide(db_session_factory, tenant, agents)
    async with db_session_factory() as session:
        permitted = await permits_dm(
            session, None, POLICY, tenant_id=tenant.id, platform="discord",
            agent=agents[0], subject=ADA,
        )  # fmt: skip
    assert decision.route == DmRefused("unrouted"), "nothing new starts a DM"
    assert permitted, "/dm-me still reaches an agent the person may use"
    async with db_session_factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="a")
    decision = await decide(db_session_factory, tenant, agents)
    assert decision.route == DmStart("a", "default"), "the default answers"


async def test_decide_dm_when_the_env_policy_leaves_them_out_then_start_and_permit_refuse(
    db_session_factory,
):
    """The deprecated env allowlist holds with the stored access, as on delivery."""
    tenant, _, agents = await seed(db_session_factory, "a", routed=True)
    for listed, admitted in ((["999"], True), (["7"], False)):
        settings = Settings(
            _env_file=None,  # pyright: ignore[reportCallIssue]
            database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
            direct_message_policies={
                tenant.id: DirectMessagePolicy(mode="allowlist", recipient_ids=listed)
            },
        )
        async with db_session_factory() as session:
            decision = await decide_dm(
                session, settings, POLICY, tenant_id=tenant.id, platform="discord",
                agents=agents, subject=ADA, account_id=None,
            )  # fmt: skip
            permitted = await permits_dm(
                session, settings, POLICY, tenant_id=tenant.id, platform="discord",
                agent=agents[0], subject=ADA,
            )  # fmt: skip
        assert (decision.route == DmStart("a", "only")) is admitted, listed
        assert permitted is admitted, listed


@pytest.mark.parametrize(
    ("platform", "starts"), [("discord", False), ("slack", True), ("teams", True)]
)
async def test_decide_dm_when_the_env_policy_excludes_them_then_only_discord_inbound_refuses(
    db_session_factory, platform, starts
):
    """Main applied the env policy to Discord DMs only; Slack and Teams stay as they were."""
    tenant, _, agents = await seed(db_session_factory, "a", routed=True)
    settings = Settings(
        _env_file=None,  # pyright: ignore[reportCallIssue]
        database={"url": "postgresql+asyncpg://u:p@h/db"},  # pyright: ignore[reportArgumentType]
        direct_message_policies={
            tenant.id: DirectMessagePolicy(mode="allowlist", recipient_ids=["7"])
        },
    )
    async with db_session_factory() as session:
        decision = await decide_dm(
            session, settings, POLICY, tenant_id=tenant.id, platform=platform,
            agents=agents, subject=ADA, account_id=None,
        )  # fmt: skip
    assert (decision.route == DmStart("a", "only")) is starts, platform


async def test_sender_admits_when_dms_were_turned_off_then_refuses_but_not_when_unset(
    db_session_factory,
):
    """`disabled` (as imported from the env policy) still stops agent-sent DMs; the default does not."""
    async with db_session_factory.begin() as session:
        tenant = await make_tenant(session, workspace_id="700000102")
    none = groups_by_members(None)

    async def admits() -> bool:
        return await sender_admits(
            db_session_factory, tenant_id=tenant.id, agent_name="ada", user_id="999", groups=none
        )

    assert await admits(), "never set: main sent regardless"
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
    assert await admits(), "on admits"
    async with db_session_factory.begin() as session:
        await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
    assert not await admits(), "turned off admits nobody"


async def test_decide_dm_with_agent_opted_out_drops_it(db_session_factory):
    """An agent that turned the feature off at its own tier is not offered."""
    tenant, _, agents = await seed(db_session_factory, "a", "b", routed=True)
    place = FeaturePlace(tenant.id, "discord", agent_id=agents[0].ma_agent_id)

    async def _admin(_: object) -> bool:
        return True

    await change_feature(
        db_session_factory,
        None,
        FeatureActor(tenant.id, None, "web", None, _admin),
        key="direct_messages",
        tier="agent",
        value="off",
        place=place,
    )
    decision = await decide(db_session_factory, tenant, agents)
    assert decision.route == DmStart("b", "only"), "the opted-out agent is skipped"


async def _statements(db_engine, run) -> tuple[object, int]:
    """What `run` returned, and how many statements it sent."""
    sent: list[str] = []

    def saw(_conn, _cursor, statement, *_rest) -> None:
        sent.append(statement)

    event.listen(db_engine.sync_engine, "before_cursor_execute", saw)
    try:
        return await run(), len(sent)
    finally:
        event.remove(db_engine.sync_engine, "before_cursor_execute", saw)


async def test_decide_dm_when_many_agents_then_reads_once_and_admits_as_one_by_one(
    db_engine, db_session_factory
):
    """One read for all the agents, and the same ones admitted as when each is asked alone."""
    tenant, account, agents = await seed(db_session_factory, "open", "off", "listed", "ruled")
    unknown = dm_agent("unheard-of", tenant.id)
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="listed", who="listed", user_ids=["1"],
            group_ids=[], set_by=None, now=NOW,
        )  # fmt: skip
        await store.set_grant(  # names an agent the workspace no longer has
            session, tenant_id=tenant.id, agent_name="gone", who="listed", user_ids=["999"],
            group_ids=[], set_by=None, now=NOW,
        )  # fmt: skip

    async def _admin(_: object) -> bool:
        return True

    await change_feature(
        db_session_factory,
        None,
        FeatureActor(tenant.id, None, "web", None, _admin),
        key="direct_messages",
        tier="agent",
        value="off",
        place=FeaturePlace(tenant.id, "discord", agent_id=agents[1].ma_agent_id),
    )
    policy = TenantAccessPolicy(agent_rules={"ruled": AgentRule(invoker_role_ids=("456",))})

    async def ask(asked: list[DmAgent]):
        async with db_session_factory() as session:
            return await decide_dm(
                session, None, policy, tenant_id=tenant.id, platform="discord",
                agents=asked, subject=ADA, account_id=account.id,
            )  # fmt: skip

    together, few = await _statements(db_engine, lambda: ask([*agents, unknown]))
    admitted = {a.name for a in [*agents, unknown] if together.may_use(a.name)}
    alone = {a.name for a in [*agents, unknown] if (await ask([a])).may_use(a.name)}
    assert admitted == alone, "asking together admits exactly who asking one by one does"
    assert {"open"} == admitted & {"open", "off", "listed", "ruled"}, "the refused stay refused"
    assert not together.may_use("gone"), "a grant alone does not make an agent"
    more = [dm_agent(f"extra-{n}", tenant.id) for n in range(40)]
    _, many = await _statements(db_engine, lambda: ask([*agents, *more]))
    assert many == few, "forty more agents cost no further read"


async def test_dm_agent_listing_when_several_workspaces_ask_then_lists_once(db_session_factory):
    """The organisation is listed once, when first needed; each workspace gets its own agents."""
    async with db_session_factory.begin() as session:
        tenants = [await make_tenant(session, workspace_id=f"70000020{n}") for n in range(3)]
        for tenant in tenants[:2]:
            await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="ada")
    router = MARouter()
    router.add_agent_list(
        *(ma_agent(id=f"ag_{n}", name="ada", tenant_id=t.id) for n, t in enumerate(tenants))
    )
    listed = 0

    def handle(request):
        nonlocal listed
        listed += request.url.path == "/v1/agents"
        return router.dispatch(request)

    client = build_fake_anthropic(handle)
    listing = DmAgentListing({t.id for t in tenants}, client)

    async def agents(tenant) -> list[str]:
        async with db_session_factory() as session:
            return [
                a.ma_agent_id
                for a in await list_routable_dm_agents(
                    session, tenant_id=tenant.id, anthropic=client,
                    records=db_session_factory, listing=listing,
                )
            ]  # fmt: skip

    assert await agents(tenants[2]) == [], "nothing there starts a DM"
    assert listed == 0, "so the agents were not listed for it"
    assert [await agents(t) for t in tenants[:2]] == [["ag_0"], ["ag_1"]], "each its own"
    assert listed == 1, "one listing answers for both"


async def test_decide_dm_with_listed_grant_hides_agent_from_others(db_session_factory):
    """A listed agent admits only its people; the rest see the other agents."""
    tenant, _, agents = await seed(db_session_factory, "a", "b")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="a", who="listed", user_ids=["1"],
            group_ids=[], set_by=None, now=NOW,
        )  # fmt: skip
    decision = await decide(db_session_factory, tenant, agents)
    assert decision.route == DmStart("b", "only"), "999 is not on a's list"
    listed = await decide(db_session_factory, tenant, agents, build_subject(
        is_admin=False, platform_user_id="1", verified_membership=True
    ))  # fmt: skip
    assert isinstance(listed.route, DmChoose), "the listed person chooses between both"


async def test_decide_dm_with_a_lock_ignores_the_pick(db_session_factory):
    """A locked rule names the agent; a remembered pick for another is ignored."""
    tenant, account, agents = await seed(db_session_factory, "a", "b")
    async with db_session_factory.begin() as session:
        await store.add_rule(
            session, tenant_id=tenant.id, subject="everyone", subject_id=None,
            agent_name="a", locked=True, set_by=None, now=NOW,
        )  # fmt: skip
        await store.set_pick(
            session, tenant_id=tenant.id, account_id=account.id, agent_name="b", now=NOW
        )
    decision = await decide(db_session_factory, tenant, agents, account_id=account.id)
    assert decision.route == DmStart("a", "locked"), "the lock wins over the pick"
    assert not decision.may_use("b"), "a locked person cannot switch"


async def test_decide_dm_with_a_pick_starts_the_picked_agent(db_session_factory):
    """Without a lock the saved pick decides among several agents."""
    tenant, account, agents = await seed(db_session_factory, "a", "b", routed=True)
    async with db_session_factory.begin() as session:
        await store.set_pick(
            session, tenant_id=tenant.id, account_id=account.id, agent_name="b", now=NOW
        )
    decision = await decide(db_session_factory, tenant, agents, account_id=account.id)
    assert decision.route == DmStart("b", "pick"), "the pick is honoured"


async def test_decide_dm_with_unknown_groups_fails_closed(db_session_factory):
    """A group-based grant cannot be checked without membership: no agent is chosen."""
    tenant, _, agents = await seed(db_session_factory, "a")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="a", who="listed", user_ids=[],
            group_ids=["eng"], set_by=None, now=NOW,
        )  # fmt: skip
    decision = await decide(db_session_factory, tenant, agents, BLIND)
    assert type(decision.route).__name__ == "DmUnchecked", "unknown groups never admit"


async def test_permits_dm_is_false_under_a_lock_for_another_agent(db_session_factory):
    """A lock naming one agent refuses every other, even if its own grant is open."""
    tenant, _, agents = await seed(db_session_factory, "a", "b")
    async with db_session_factory.begin() as session:
        await store.add_rule(
            session, tenant_id=tenant.id, subject="user", subject_id="999",
            agent_name="a", locked=True, set_by=None, now=NOW,
        )  # fmt: skip

    async def ask(agent):
        async with db_session_factory() as session:
            return await permits_dm(
                session, None, POLICY, tenant_id=tenant.id, platform="discord",
                agent=agent, subject=ADA,
            )  # fmt: skip

    assert await ask(agents[0]), "the locked agent is permitted"
    assert not await ask(agents[1]), "another agent is refused under the lock"


async def cold(factory, agent_name="private", *, with_binding=True):
    tenant, account, _ = await seed(factory)
    async with factory.begin() as session:
        await make_platform_principal(
            session, platform="discord", external_id="999", tenant=tenant, account=account
        )
    admission = Admission(
        account_id=account.id,
        agent=ma_agent(id=f"ag_{agent_name}", name=agent_name, tenant_id=tenant.id),
        environment=ma_environment(id="env_1", name="default", tenant_id=tenant.id),
        config=ResolvedConfig(agent_name=agent_name, environment_name="default"),
    )
    deps = replace(
        deps_for(None, factory),
        membership_resolver=CachedMembershipResolver(
            AsyncMock(return_value=Membership(is_member=True, role_ids=("eng",)))
        ),
    )
    return tenant, account, admission, deps


async def test_start_cold_dm_under_a_grant_refusal_is_denied(db_session_factory):
    """Cold start rechecks the agent's grant at write time."""
    tenant, _, admission, deps = await cold(db_session_factory)
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="private", who="listed", user_ids=["1"],
            group_ids=[], set_by=None, now=NOW,
        )  # fmt: skip
    with pytest.raises(AdmissionDenied):
        await start_cold_dm(
            deps, admission, tenant_id=tenant.id, workspace_id=tenant.external_id,
            route_key="555", external_user_id="999",
        )  # fmt: skip


async def test_start_cold_dm_with_remember_pick_saves_the_agent(db_session_factory):
    """A person's dropdown choice is stored for their next conversation."""
    tenant, account, admission, deps = await cold(db_session_factory)
    await start_cold_dm(
        deps, admission, tenant_id=tenant.id, workspace_id=tenant.external_id,
        route_key="555", external_user_id="999", remember_pick=True,
    )  # fmt: skip
    async with db_session_factory() as session:
        saved = await store.get_pick(session, tenant_id=tenant.id, account_id=account.id)
    assert saved is not None and saved.agent_name == "private", "the pick is remembered"


async def test_start_cold_dm_on_slack_when_groups_admit_then_binds_the_dm_channel(
    db_session_factory,
):
    """A Slack cold start keys the route by workspace but binds the DM channel; groups decide."""
    tenant, _, admission, deps = await cold(db_session_factory)
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="private", who="listed", user_ids=[],
            group_ids=["S1"], set_by=None, now=NOW,
        )  # fmt: skip

    async def start(groups):
        return await start_cold_dm(
            deps, admission, tenant_id=tenant.id, workspace_id="T1", route_key="T1:D1",
            external_user_id="999", platform="slack", groups=groups, channel_id="D1",
        )  # fmt: skip

    with pytest.raises(AdmissionDenied):
        await start(None)
    row = await start(frozenset({"S1"}))
    assert row is not None and row.channel_id == "D1", "the row names the DM channel"
    with pytest.raises(DirectMessageAccessRevoked):
        await require_dm_turn_grant(
            deps,
            admission,
            tenant_id=row.tenant_id,
            platform=row.platform,
            user_id=row.external_user_id,
            groups=frozenset(),
        )
    await require_dm_turn_grant(
        deps,
        admission,
        tenant_id=row.tenant_id,
        platform=row.platform,
        user_id=row.external_user_id,
        groups=frozenset({"S1"}),
    )


async def reply_for(deps, admission, tenant):
    row = await start_cold_dm(
        deps, admission, tenant_id=tenant.id, workspace_id=tenant.external_id,
        route_key="555", external_user_id="999",
    )  # fmt: skip
    grant = AdmissionGrant(
        tenant_id=tenant.id,
        subject=build_subject(
            is_admin=False, platform_user_id="999", role_ids=("eng",), verified_membership=True
        ),
        surface=Surface.DM,
        turn_place=Place(),
        agent=AgentRef.of("private"),
        run_place=Place(),
        channel_id=row.channel_id,
        thread_id=row.scope_id,
        is_dm=True,
        cold_dm=row.is_cold,
        human_invocation=True,
    )
    return DirectMessageReply(text="hi", conversation=row, grant=grant)


async def test_require_dm_delivery_with_open_grant_passes(db_session_factory):
    """An agent that still admits the person delivers."""
    tenant, _, admission, deps = await cold(db_session_factory)
    await require_dm_delivery(deps, await reply_for(deps, admission, tenant))


@pytest.mark.parametrize(
    ("mode", "roles", "refused"),
    [
        ("on", ("4001",), False),
        ("on", ("4002",), True),
        ("shadow", ("4002",), False),
        ("off", ("4002",), False),
    ],
)
async def test_require_dm_delivery_rechecks_standing_in_mode_on(
    db_session_factory, monkeypatch, mode, roles, refused
):
    """A private answer goes only to a recipient who still holds an internal role."""

    async def read(*_args, **_kwargs):
        return mode

    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", read)
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    async with db_session_factory.begin() as session:
        await seed_access_policy(
            session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("4001",))
        )
    deps = replace(
        deps,
        membership_resolver=CachedMembershipResolver(
            AsyncMock(return_value=Membership(is_member=True, role_ids=roles))
        ),
    )
    if refused:
        with pytest.raises(DirectMessageAccessRevoked, match="Private access revoked"):
            await require_dm_delivery(deps, reply)
    else:
        await require_dm_delivery(deps, reply)


@pytest.mark.parametrize(
    ("mode", "error"),
    [("on", DirectMessageAccessRevoked), ("shadow", "unknown"), ("off", "unknown")],
)
async def test_require_dm_delivery_with_unknown_membership_refuses_only_in_mode_on(
    db_session_factory, monkeypatch, mode, error
):
    """A failed lookup proves no role: `on` refuses the private output, the other modes
    keep the old answer (membership unknown, so the caller may retry)."""
    from daimon.core.direct_messages import DirectMessageMembershipUnknown

    async def read(*_args, **_kwargs):
        return mode

    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", read)
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    async with db_session_factory.begin() as session:
        await seed_access_policy(
            session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("4001",))
        )
    deps = replace(
        deps, membership_resolver=CachedMembershipResolver(AsyncMock(return_value=Membership()))
    )
    if error == "unknown":
        with pytest.raises(DirectMessageMembershipUnknown):
            await require_dm_delivery(deps, reply)
    else:
        with pytest.raises(error) as caught:
            await require_dm_delivery(deps, reply)
        assert not isinstance(caught.value, DirectMessageMembershipUnknown)


@pytest.mark.parametrize(
    ("kind", "grant_users", "grant_groups"),
    [("listed", ["1"], []), ("excluded", ["999"], [])],
)
async def test_require_dm_delivery_after_grant_change_raises(
    db_session_factory, kind, grant_users, grant_groups
):
    """Removing the person from the agent's list stops output at once."""
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="private", who=kind, user_ids=grant_users,
            group_ids=grant_groups, set_by=None, now=NOW,
        )  # fmt: skip
    with pytest.raises(DirectMessageAccessRevoked, match="Private agent access revoked"):
        await require_dm_delivery(deps, reply)


async def test_require_dm_delivery_after_a_lock_for_another_agent_raises(db_session_factory):
    """A lock created after the chat began moves the person off this agent."""
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    async with db_session_factory.begin() as session:
        await store.add_rule(
            session, tenant_id=tenant.id, subject="everyone", subject_id=None,
            agent_name="other", locked=True, set_by=None, now=NOW,
        )  # fmt: skip
    with pytest.raises(DirectMessageAccessRevoked):
        await require_dm_delivery(deps, reply)


async def test_require_dm_delivery_with_unknown_membership_keeps_proved_revocation(
    db_session_factory,
):
    """With membership unknown the admitted roles decide: a refusal there is revocation."""
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    deps = replace(
        deps,
        membership_resolver=CachedMembershipResolver(AsyncMock(return_value=Membership())),
    )
    with pytest.raises(DirectMessageMembershipUnknown):
        await require_dm_delivery(deps, reply)
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="private", who="listed", user_ids=[],
            group_ids=["ops"], set_by=None, now=NOW,
        )  # fmt: skip
    with pytest.raises(DirectMessageAccessRevoked):
        await require_dm_delivery(deps, reply)


async def replace_dm(deps, admission, tenant, reply, how):
    """Open another conversation in the reply's DM, the way `how` does it."""
    old = reply.conversation
    if how == "another_agent":
        agent = ma_agent(id="ag_maya", name="maya", tenant_id=tenant.id)
        config = ResolvedConfig(agent_name="maya", environment_name="default")
        admission = replace(admission, agent=agent, config=config)
    elif how == "another_server":
        async with deps.sessionmaker.begin() as session:
            tenant = await make_tenant(session, workspace_id="700000202")
            account = await make_account(session, tenant=tenant)
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=True)
        admission = replace(admission, account_id=account.id)
    if how == "dm_me":
        new = await start_dm(
            deps, admission, tenant_id=tenant.id, platform="discord",
            workspace_id=tenant.external_id, route_key=old.route_key, channel_id=old.channel_id,
            external_user_id="999", source_url="https://x/y", source_channel_id="1",
            source_thread_id=None, context=[],
        )  # fmt: skip
    else:
        new = await start_cold_dm(
            deps, admission, tenant_id=tenant.id, workspace_id=tenant.external_id,
            route_key=old.route_key, external_user_id="999", expected_scope_id=old.scope_id,
        )  # fmt: skip
    assert new is not None and new.scope_id != old.scope_id, "the DM holds another conversation"


SWITCHES = ["another_agent", "another_server", "new", "dm_me"]


@pytest.mark.parametrize("how", SWITCHES)
async def test_a_finished_reply_still_goes_out_after_the_dm_moved_on(db_session_factory, how):
    """The person it was written for still gets it, checked against the old conversation."""
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    await replace_dm(deps, admission, tenant, reply, how)
    await require_dm_delivery(deps, reply)
    deps = replace(
        deps, membership_resolver=CachedMembershipResolver(AsyncMock(return_value=Membership()))
    )
    with pytest.raises(DirectMessageMembershipUnknown):
        await require_dm_delivery(deps, reply)


@pytest.mark.parametrize("state", ["under_way", "stopped"])
@pytest.mark.parametrize("how", SWITCHES)
async def test_an_unfinished_reply_ends_with_its_conversation(db_session_factory, how, state):
    """Nothing more of a reply under way, or one a pick stopped, follows into the next."""
    tenant, _, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    if state == "stopped":
        reply = replace(reply, stopped=True)
        await require_dm_delivery(deps, reply)  # its files still come while the DM is its own
    else:
        claimed = reply.conversation.model_copy(update={"claimed_at": NOW})
        reply = replace(reply, conversation=claimed)
    await replace_dm(deps, admission, tenant, reply, how)
    with pytest.raises(DirectMessageAccessRevoked) as refused:
        await require_dm_delivery(deps, reply)
    assert refused.value.reason == "delivery_access_revoked", how


@pytest.mark.parametrize(
    "change",
    [
        "account_deleted",
        "account_replaced",
        "dms_off",
        "left_the_server",
        "agent_refused",
        "conversation_deleted",
        "another_person",
    ],
)
async def test_a_finished_reply_is_refused_once_its_person_lost_access(db_session_factory, change):
    """Outliving its conversation is all a finished reply gains: every other check holds."""
    tenant, account, admission, deps = await cold(db_session_factory)
    reply = await reply_for(deps, admission, tenant)
    await replace_dm(deps, admission, tenant, reply, "another_server")
    await require_dm_delivery(deps, reply)
    reason = "delivery_access_revoked"
    if change == "left_the_server":
        resolver = CachedMembershipResolver(AsyncMock(return_value=Membership(is_member=False)))
        deps = replace(deps, membership_resolver=resolver)
    if change in ("account_deleted", "account_replaced"):
        await purge_account(
            doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
        )
    async with db_session_factory.begin() as session:
        if change == "account_replaced":
            await make_platform_principal(
                session, platform="discord", external_id="999", tenant=tenant
            )
        elif change == "dms_off":
            await set_dm_enabled(session, tenant_id=tenant.id, enabled=False)
        elif change == "agent_refused":
            reason = "delivery_dm_grant"
            await store.set_grant(
                session, tenant_id=tenant.id, agent_name="private", who="excluded",
                user_ids=["999"], group_ids=[], set_by=None, now=NOW,
            )  # fmt: skip
        elif change == "conversation_deleted":
            current = await get_conversation(
                session, platform="discord", route_key="555", external_user_id="999"
            )
            assert current is not None, "the DM holds the new conversation"
            await delete_conversations_for_account(session, account_id=current.account_id)
        elif change == "another_person":
            await make_platform_principal(
                session, platform="discord", external_id="998", tenant=tenant
            )
            other = reply.conversation.model_copy(update={"external_user_id": "998"})
            reply = replace(reply, conversation=other)
    with pytest.raises(DirectMessageAccessRevoked) as refused:
        await require_dm_delivery(deps, reply)
    assert refused.value.reason == reason, change


async def test_a_finished_reply_is_refused_once_its_source_is_sealed(db_session_factory):
    """A moved chat's reply carries its channel's content, so the seal outlives the switch."""
    tenant, _, admission, deps = await cold(db_session_factory)
    first = await reply_for(deps, admission, tenant)
    await replace_dm(deps, admission, tenant, first, "dm_me")
    async with db_session_factory() as session:
        moved = await get_conversation(
            session, platform="discord", route_key="555", external_user_id="999"
        )
    assert moved is not None, "/dm-me moved the chat"
    reply = replace(first, conversation=moved, grant=replace(first.grant, cold_dm=False))
    await replace_dm(deps, admission, tenant, reply, "new")
    await require_dm_delivery(deps, reply)
    async with db_session_factory.begin() as session:
        await seed_access_policy(
            session, tenant_id=tenant.id, policy=TenantAccessPolicy(sealed_channel_ids=("1",))
        )
    with pytest.raises(DirectMessageAccessRevoked):
        await require_dm_delivery(deps, reply)
    async with db_session_factory() as session:
        current = await get_conversation(
            session, platform="discord", route_key="555", external_user_id="999"
        )
    assert current is not None, "the conversation they moved on to stays"


async def test_start_dm_refuses_an_agent_the_person_may_not_use(db_session_factory):
    """/dm-me from a channel whose agent a lock or grant rules out ends in a refusal."""
    tenant, _, admission, deps = await cold(db_session_factory)
    async with db_session_factory.begin() as session:
        await store.add_rule(
            session, tenant_id=tenant.id, subject="everyone", subject_id=None,
            agent_name="other", locked=True, set_by=None, now=NOW,
        )  # fmt: skip
    with pytest.raises(UserFacingError, match="private conversation with this agent"):
        await start_dm(
            deps, admission, tenant_id=tenant.id, platform="discord",
            workspace_id=tenant.external_id, route_key="555", channel_id="555",
            external_user_id="999", source_url="https://x/y", source_channel_id="1",
            source_thread_id=None, context=[],
        )  # fmt: skip


@pytest.mark.parametrize(
    ("who", "user_ids", "group_ids", "groups", "expected"),
    [
        ("members", [], [], None, True),
        ("listed", ["999"], [], None, True),
        ("listed", ["1"], [], None, False),
        ("listed", [], ["g1"], frozenset({"g1"}), True),
        ("listed", [], ["g1"], None, False),
        ("excluded", ["999"], [], None, False),
        ("excluded", [], ["g1"], frozenset({"g2"}), True),
    ],
)
async def test_sender_admits_by_the_sending_agents_grant(
    db_session_factory, who, user_ids, group_ids, groups, expected
):
    """An agent-sent DM follows the sender's grant, and unknown groups fail closed."""
    tenant, _, _ = await seed(db_session_factory, "ada")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who=who,
            user_ids=user_ids, group_ids=group_ids, set_by=None, now=NOW,
        )  # fmt: skip
    lookup = groups_by_members(None) if groups is None else member_roles(groups)
    admitted = await sender_admits(
        db_session_factory, tenant_id=tenant.id, agent_name="ada", user_id="999", groups=lookup
    )
    assert admitted is expected, f"{who} {user_ids} {group_ids} {groups}"


async def test_sender_admission_when_the_group_lookup_fails_is_unknown_not_refused(
    db_session_factory,
):
    """A failed lookup is None for callers that can retry; `sender_admits` still refuses."""
    tenant, _, _ = await seed(db_session_factory, "ada")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who="listed",
            user_ids=[], group_ids=["g1"], set_by=None, now=NOW,
        )  # fmt: skip

    async def failing(_user: str, _wanted: frozenset[str]) -> frozenset[str]:
        raise GroupLookupFailed("boom")

    ask = dict(tenant_id=tenant.id, agent_name="ada", user_id="999", groups=failing)
    assert await sender_admission(db_session_factory, **ask) is None, "unknown"
    assert await sender_admits(db_session_factory, **ask) is False, "other callers fail closed"


async def test_sender_admits_ignores_a_lock_for_another_agent(db_session_factory):
    """A lock decides who answers; it does not stop an agent from messaging the person."""
    tenant, _, _ = await seed(db_session_factory, "ada", "bob")
    async with db_session_factory.begin() as session:
        await store.add_rule(
            session, tenant_id=tenant.id, subject="everyone", subject_id=None,
            agent_name="bob", locked=True, set_by=None, now=NOW,
        )  # fmt: skip
    admitted = await sender_admits(
        db_session_factory, tenant_id=tenant.id, agent_name="ada", user_id="999",
        groups=groups_by_members(None),
    )  # fmt: skip
    assert admitted, "the grant alone admits an agent-sent DM"


async def test_sender_admits_without_a_sender_uses_the_default_agents_grant(
    db_session_factory,
):
    """A budget notice has no sending agent: the workspace default's grant decides."""
    tenant, _, _ = await seed(db_session_factory, "ada")
    none = groups_by_members(None)
    assert await sender_admits(
        db_session_factory, tenant_id=tenant.id, agent_name=None, user_id="1", groups=none
    ), "no default agent: nothing to hold the notice to"
    async with db_session_factory.begin() as session:
        await set_dm_agent_name(session, tenant_id=tenant.id, agent_name="ada")
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who="listed",
            user_ids=["999"], group_ids=[], set_by=None, now=NOW,
        )  # fmt: skip
    admitted = [
        await sender_admits(
            db_session_factory, tenant_id=tenant.id, agent_name=None, user_id=u, groups=none
        )
        for u in ("999", "1")
    ]
    assert admitted == [True, False], "the default agent's list decides"


def group_members(groups: dict[str, frozenset[str]], asked: list[str] | None = None):
    """A platform group lookup over `groups`; a missing group fails like an API error."""

    async def members(group_id: str) -> frozenset[str]:
        if asked is not None:
            asked.append(group_id)
        if group_id not in groups:
            raise GroupLookupFailed("missing_scope")
        return groups[group_id]

    return members


async def test_lookup_dm_groups_when_grants_and_rules_name_groups_then_only_those_are_checked(
    db_session_factory,
):
    """Only groups a grant or rule names are looked up; a failed lookup means unknown."""
    tenant, _, _ = await seed(db_session_factory, "ada")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who="listed",
            user_ids=[], group_ids=["g1"], set_by=None, now=NOW,
        )  # fmt: skip
        await store.add_rule(
            session, tenant_id=tenant.id, subject="group", subject_id="g2",
            agent_name="ada", locked=False, set_by=None, now=NOW,
        )  # fmt: skip
    asked: list[str] = []
    members = group_members(
        {"g1": frozenset({"999"}), "g2": frozenset(), "g3": frozenset({"999"})}, asked
    )
    groups = await lookup_dm_groups(
        db_session_factory, tenant_id=tenant.id, user_id="999", groups=groups_by_members(members)
    )
    assert groups == frozenset({"g1"}), "the person's named groups"
    assert sorted(asked) == ["g1", "g2"], "groups nobody names are never looked up"
    unknown = await lookup_dm_groups(
        db_session_factory, tenant_id=tenant.id, user_id="999",
        groups=groups_by_members(group_members({})),
    )  # fmt: skip
    assert unknown is None, "a failed lookup leaves the groups unknown"


@pytest.mark.parametrize(
    ("user_ids", "groups", "expected"),
    [
        (["999"], {}, True),
        ([], {"g1": frozenset({"999"})}, True),
        ([], {"g1": frozenset({"1"})}, False),
        ([], {}, False),
    ],
)
async def test_sender_admits_when_the_grant_lists_groups_then_lookups_decide_and_errors_deny(
    db_session_factory, user_ids, groups, expected
):
    """An agent-sent DM looks up the grant's groups; a failed lookup denies."""
    tenant, _, _ = await seed(db_session_factory, "ada")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who="listed",
            user_ids=user_ids, group_ids=["g1"], set_by=None, now=NOW,
        )  # fmt: skip
    admitted = await sender_admits(
        db_session_factory, tenant_id=tenant.id, agent_name="ada", user_id="999",
        groups=groups_by_members(group_members(groups)),
    )  # fmt: skip
    assert admitted is expected, f"{user_ids} {groups}"


async def test_sender_admits_when_no_lookup_is_wired_then_group_grants_deny(db_session_factory):
    """Without a group lookup a group-only grant fails closed; members grants still pass."""
    tenant, _, _ = await seed(db_session_factory, "ada", "bob")
    async with db_session_factory.begin() as session:
        await store.set_grant(
            session, tenant_id=tenant.id, agent_name="ada", who="listed",
            user_ids=[], group_ids=["g1"], set_by=None, now=NOW,
        )  # fmt: skip
    admitted = [
        await sender_admits(
            db_session_factory,
            tenant_id=tenant.id,
            agent_name=n,
            user_id="999",
            groups=groups_by_members(None),
        )  # fmt: skip
        for n in ("ada", "bob")
    ]
    assert admitted == [False, True], "an unknown group denies; no row admits members"


async def test_roles_by_membership_when_roles_are_known_then_only_named_ones_count():
    """Discord roles come from the membership lookup; none wired or unknown fails closed."""
    tenant_id = uuid.uuid4()

    async def fetch(_tenant_id: uuid.UUID, _guild_id: str, user_id: str) -> Membership:
        if user_id == "gone":
            return Membership(is_member=None, role_ids=())
        return Membership(is_member=True, role_ids=("staff", "other"))

    resolver = CachedMembershipResolver(fetch)
    lookup = roles_by_membership(resolver, tenant_id=tenant_id, guild_id="g")
    wanted = frozenset({"staff", "client"})
    found = [await resolve_groups(lookup, u, wanted, tenant_id=tenant_id) for u in ("1", "gone")]
    assert found == [frozenset({"staff"}), None], "named roles held; unknown membership"
    none = roles_by_membership(None, tenant_id=tenant_id, guild_id="g")
    assert await resolve_groups(none, "1", wanted, tenant_id=tenant_id) is None, "no lookup"
    assert await resolve_groups(none, "1", frozenset(), tenant_id=tenant_id) == frozenset(), (
        "no named group needs no lookup"
    )


async def test_purge_account_when_person_has_dm_rows_then_they_are_erased_and_counted(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Erasure removes the pick, personal rules and listed-grant entry; others' stay."""
    tenant = await make_tenant(db_session, workspace_id="G_DM_PURGE")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session, platform="discord", external_id="77", tenant=tenant, account=account
    )
    await store.set_pick(
        db_session, tenant_id=tenant.id, account_id=account.id, agent_name="a", now=NOW
    )
    for who in ("77", "88"):
        await store.add_rule(
            db_session,
            tenant_id=tenant.id,
            subject="user",
            subject_id=who,
            agent_name="a",
            locked=False,
            set_by=None,
            now=NOW,
        )
    await store.set_grant(
        db_session,
        tenant_id=tenant.id,
        agent_name="a",
        who="listed",
        user_ids=["77", "88"],
        group_ids=["g1"],
        set_by=None,
        now=NOW,
    )
    await db_session.commit()

    preview = await collect_purge_preview(sm=db_session_factory, account_id=account.id)
    report = await purge_account(
        doors=(), confirmation=None, sm=db_session_factory, account_id=account.id
    )

    assert preview.dm_picks.count == 1, "the summary counts the pick"
    assert preview.dm_rules.count == 1, "the summary counts the personal rule"
    assert preview.dm_grant_users.count == 1, "the summary counts the grant entry"
    assert "1 private conversation routing rule" in held_lines(preview), "the panel lists it"
    assert (report.db.dm_picks, report.db.dm_rules, report.db.dm_grant_users) == (1, 1, 1), (
        "the purge reports each"
    )
    async with db_session_factory() as fresh:
        rules = await store.list_rules(fresh, tenant_id=tenant.id)
        grant = (await store.list_grants(fresh, tenant_id=tenant.id))["a"]
        assert await store.get_pick(fresh, tenant_id=tenant.id, account_id=account.id) is None, (
            "the pick is gone"
        )
    assert [r.subject_id for r in rules] == ["88"], "only the other person's rule stays"
    assert (grant.user_ids, grant.group_ids) == (("88",), ("g1",)), "only the entry is removed"


async def test_purge_principal_when_platform_user_has_dm_rows_then_rules_and_entries_go(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Purging one platform user removes their rule and grant entry; others' stay."""
    tenant = await make_tenant(db_session, workspace_id="G_DM_PURGE_PRINCIPAL")
    principal = await make_platform_principal(
        db_session, platform="discord", external_id="77", tenant=tenant
    )
    for who in ("77", "88"):
        await store.add_rule(
            db_session, tenant_id=tenant.id, subject="user", subject_id=who,
            agent_name="a", locked=False, set_by=None, now=NOW,
        )  # fmt: skip
    await store.set_grant(
        db_session, tenant_id=tenant.id, agent_name="a", who="listed",
        user_ids=["77", "88"], group_ids=[], set_by=None, now=NOW,
    )  # fmt: skip
    await db_session.commit()

    report = await purge_principal(
        doors=(), sm=db_session_factory, principal_id=principal.id, kind="platform"
    )

    assert (report.db.dm_rules, report.db.dm_grant_users) == (1, 1), "the purge reports each"
    async with db_session_factory() as fresh:
        rules = await store.list_rules(fresh, tenant_id=tenant.id)
        grant = (await store.list_grants(fresh, tenant_id=tenant.id))["a"]
    assert [r.subject_id for r in rules] == ["88"], "only the other person's rule stays"
    assert grant.user_ids == ("88",), "only the purged id leaves the grant"


async def test_purge_account_when_admin_set_dm_rows_then_set_by_is_cleared(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """The admin's account id leaves `set_by` on grants and rules; the settings stay."""
    tenant = await make_tenant(db_session, workspace_id="G_DM_PURGE_SETBY")
    admin = await make_account(db_session, tenant=tenant)
    other = await make_account(db_session, tenant=tenant)
    await store.add_rule(
        db_session, tenant_id=tenant.id, subject="everyone", subject_id=None,
        agent_name="a", locked=False, set_by=str(admin.id), now=NOW,
    )  # fmt: skip
    await store.set_grant(
        db_session, tenant_id=tenant.id, agent_name="a", who="excluded",
        user_ids=["5"], group_ids=[], set_by=str(admin.id), now=NOW,
    )  # fmt: skip
    await store.set_grant(
        db_session, tenant_id=tenant.id, agent_name="b", who="excluded",
        user_ids=["5"], group_ids=[], set_by=str(other.id), now=NOW,
    )  # fmt: skip
    await db_session.commit()

    await purge_account(doors=(), confirmation=None, sm=db_session_factory, account_id=admin.id)

    async with db_session_factory() as fresh:
        rules = await store.list_rules(fresh, tenant_id=tenant.id)
        grants = await store.list_grants(fresh, tenant_id=tenant.id)
    assert [r.set_by for r in rules] == [None], "the rule stays without its setter"
    assert (grants["a"].set_by, grants["b"].set_by) == (None, str(other.id)), (
        "only the purged admin leaves a grant"
    )
