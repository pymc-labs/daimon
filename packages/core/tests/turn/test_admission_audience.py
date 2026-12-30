"""Discord rooms in `audience_hold` modes: the stored facts hold a turn in mode `on` only."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
import structlog
from daimon.core.access_policy import AgentRule, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_audience import ChannelAudience
from daimon.core.channel_audience import audience_mode as _real_audience_mode
from daimon.core.features.snapshot import CACHE, FeaturePlace
from daimon.core.membership import CachedMembershipResolver, Membership, MembershipResolver
from daimon.core.stores.audience_facts import StoredRoom, publish_facts, retire_facts
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role, TenantRow
from daimon.core.stores.shared_channels import is_channel_shared
from daimon.core.turn.admission import (
    Admission,
    AdmissionDenied,
    StandingRequest,
    admit,
    reauthorize,
)
from daimon.core.turn.errors import DmSourceSealedError
from daimon.core.turn_hold import RequesterOrg, TurnHold
from daimon.testing.builders import admit_chat
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .test_admission import _NOW, _admittable_router, _deps, _seed_admittable_tenant

ROOM = "7001"
THREAD = "7002"
USER = "8001"
RELAY_APP = "https://daimon.example.com"
CONTAINED = RoomFacts(contained=True, narrow=False)
OPEN = RoomFacts(contained=False, narrow=False)
NARROW = RoomFacts(contained=False, narrow=True)


_MODES: dict[uuid.UUID, str] = {}


@pytest.fixture(autouse=True)
def _mode_table(monkeypatch: pytest.MonkeyPatch) -> None:
    """The registry has no `on` value yet, so the mode comes from a table the tests set."""
    _MODES.clear()

    async def mode(_session: AsyncSession, place: FeaturePlace, **_kw: object) -> str:
        return _MODES.get(place.tenant_id, "off")

    monkeypatch.setattr("daimon.core.turn.admission.audience_mode", mode)
    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", mode)
    monkeypatch.setattr("daimon.core.host_memory.audience_mode", mode)


async def _mode(db_session: AsyncSession, tenant: TenantRow, value: str) -> None:
    _MODES[tenant.id] = value


async def _facts(
    db_session: AsyncSession, tenant: TenantRow, rooms: dict[str, RoomFacts | StoredRoom]
) -> None:
    now = datetime.now(UTC)
    await publish_facts(
        db_session,
        tenant_id=tenant.id,
        rooms={k: v if isinstance(v, StoredRoom) else StoredRoom(v) for k, v in rooms.items()},
        now=now,
        fresh_until=now + timedelta(hours=1),
    )
    await db_session.commit()


async def _admit(
    factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    tenant: TenantRow,
    *,
    org: RequesterOrg = RequesterOrg.HOST,
    thread_id: str | None = None,
    is_dm: bool = False,
    channel_id: str = ROOM,
    membership_resolver: MembershipResolver | None = None,
    **fields: object,
) -> Admission:
    deps = _deps(sessionmaker=factory, defaults_root=tmp_path, router=_admittable_router(tenant))
    if membership_resolver is not None:
        deps = replace(deps, membership_resolver=membership_resolver)
    return await admit_chat(
        deps,
        tenant,
        platform="discord",
        external_user_id=USER,
        channel_id=channel_id,
        thread_id=thread_id,
        now=_NOW,
        role=Role.USER,
        requester_org=org,
        is_dm=is_dm,
        **fields,
    )


async def test_space_agent_missing_at_provider_keeps_the_space_answer_until_recreated(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> None:
    """A missing Space agent refuses; a later agent under that name answers it."""
    from daimon.core._models import FeatureValue
    from daimon.core.ma_resolver import MAResolverMissError
    from daimon.core.spaces import SpaceSpec
    from daimon.core.stores.access_policy import set_access_policy
    from mux.testing.drivers.anthropic.ma import MARouter

    role = "710000000000000001"
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await set_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(
            spaces={"guests": SpaceSpec("guests", guest_roles=(role,), agent="Support").to_json()}
        ),
    )
    db_session.add(
        FeatureValue(tenant_id=tenant.id, tier="workspace", key="spaces", value="on", surface="cli")
    )
    await db_session.commit()
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    room_agent = ma_agent(id="ag_room", name="daimon", tenant_id=tenant.id)
    space_agent = ma_agent(id="ag_space", name="Support", tenant_id=tenant.id)
    environment = ma_environment(id="env_1", name="default", tenant_id=tenant.id)

    def router(with_space: bool) -> MARouter:
        offered = (room_agent, space_agent) if with_space else (room_agent,)
        result = MARouter()
        result.add_agent_list(*offered)
        for agent in offered:
            result.add_agent(agent)
        result.add_environment_list(environment)
        result.add_environment(environment)
        return result

    async def ask(with_space: bool) -> Admission:
        return await admit_chat(
            _deps(
                sessionmaker=db_session_factory, defaults_root=tmp_path, router=router(with_space)
            ),
            tenant,
            platform="discord",
            external_user_id=USER,
            channel_id=ROOM,
            requester_org=RequesterOrg.OUTSIDER,
            event_role_ids=(role,),
            role=Role.USER,
            now=_NOW,
        )

    with pytest.raises(MAResolverMissError) as missing:
        await ask(False)
    assert missing.value.daimon_tag == "Support"
    admitted = await ask(True)
    assert admitted.agent.id == space_agent.id


@pytest.mark.parametrize(
    ("case", "reason"),
    [
        ("open", None),
        ("role-present", None),
        ("role-missing", "invoker_not_allowed"),
        ("writers-first", "writers_none"),
        ("elsewhere", "runs_elsewhere"),
        ("own-only", "own_agents_only"),
        ("at-home", None),
        ("held-admin", "invoker_not_allowed"),
    ],
)
async def test_public_permission_matches_ordinary_discord_admission(
    db_session,
    db_session_factory,
    tmp_path,
    case,
    reason,
):
    from daimon.core.access_policy import ChannelRule
    from daimon.core.authz import AgentRef, build_subject, build_turn_place
    from daimon.core.turn.admission import require_public_discord_permission

    role_id = "700000000000000001"
    agent_rule = {
        "role-present": AgentRule(invoker_role_ids=(role_id,)),
        "role-missing": AgentRule(invoker_role_ids=(role_id,)),
        "elsewhere": AgentRule(runs_in=("7101",)),
        "at-home": AgentRule(runs_in=(ROOM,)),
    }.get(case)
    channel_rule = {
        "writers-first": ChannelRule(writers="none"),
        "own-only": ChannelRule(readers="own", writers="own"),
        "at-home": ChannelRule(readers="own", writers="own"),
    }.get(case)
    policy = TenantAccessPolicy(
        agent_rules={} if agent_rule is None else {"daimon": agent_rule},
        channel_rules={} if channel_rule is None else {ROOM: channel_rule},
        invoker_user_ids=("8100",) if case in {"held-admin", "writers-first"} else (),
    )
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED if case == "held-admin" else OPEN})
    roles = (role_id,) if case == "role-present" else ()

    async def fetch_membership(tenant_id, guild_id, user_id):
        assert (tenant_id, guild_id, user_id) == (tenant.id, tenant.external_id, USER)
        return Membership(is_member=True, role_ids=roles)

    async def ordinary():
        if case == "held-admin":
            deps = _deps(
                sessionmaker=db_session_factory,
                defaults_root=tmp_path,
                router=_admittable_router(tenant),
            )
            return await admit_chat(
                deps,
                tenant,
                platform="discord",
                external_user_id=USER,
                channel_id=ROOM,
                thread_id=THREAD,
                now=_NOW,
                role=Role.ADMIN,
                verified_membership=True,
                role_ids=roles,
                public_thread=True,
            )
        return await _admit(
            db_session_factory,
            tmp_path,
            tenant,
            thread_id=THREAD,
            role_ids=roles,
            verified_membership=True,
            membership_resolver=CachedMembershipResolver(fetch_membership),
            public_thread=True,
        )

    subject = build_subject(
        is_admin=False,
        platform_user_id=USER,
        role_ids=roles,
        verified_membership=True,
    )
    assert subject.membership_fresh is False, "the comparison uses stored membership"
    agent = AgentRef.of("daimon")
    place = build_turn_place(channel_id=ROOM, thread_id=THREAD)
    if reason is None:
        assert (await ordinary()).grant is not None
        assert (
            require_public_discord_permission(policy, subject=subject, agent=agent, place=place)
            is None
        )
    else:
        with pytest.raises(AdmissionDenied) as before:
            await ordinary()
        assert before.value.reason == reason
        with pytest.raises(AdmissionDenied) as shared:
            require_public_discord_permission(policy, subject=subject, agent=agent, place=place)
        assert shared.value.reason == reason


async def test_a_contained_room_holds_the_turn_and_writes_no_permanent_mark(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """Spec checks 1 and 2 at admission; the room is not recorded as shared for good."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED})

    admission = await _admit(db_session_factory, tmp_path, tenant)

    assert admission.hold == TurnHold("discord", ROOM, client=False)
    assert admission.shared_channel is True
    assert not await is_channel_shared(
        db_session, tenant_id=tenant.id, platform="discord", channel_id=ROOM
    )


@pytest.mark.parametrize("narrow", [False, True])
async def test_a_team_room_holds_only_the_turn_of_a_person_who_is_not_internal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    narrow: bool,
) -> None:
    """An admin's mark opens the room for its internal people. The people it counts as team
    stay outsiders in their own turns: held to the room, with no private surface."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(
        db_session, tenant, {ROOM: RoomFacts(contained=False, narrow=narrow, team_by_mark=True)}
    )

    internal = await _admit(db_session_factory, tmp_path, tenant)
    outsider = await _admit(db_session_factory, tmp_path, tenant, org=RequesterOrg.OUTSIDER)

    assert internal.hold is None and internal.shared_channel is False
    assert outsider.hold == TurnHold("discord", ROOM, client=True)
    assert outsider.shared_channel is False


async def test_reauthorize_holds_a_person_who_lost_their_internal_role_in_a_team_room(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A team room is open for its internal people only, and the room no longer holds a
    turn there: so the person's standing is read again, in a team room alone."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    standing = [RequesterOrg.HOST]
    asked: list[str | None] = []

    async def read(_session: AsyncSession, **kw: object) -> RequesterOrg:
        asked.append(kw["channel_id"])  # type: ignore[arg-type]
        return standing[0]

    monkeypatch.setattr("daimon.core.turn.admission.requester_standing", read)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    await _facts(db_session, tenant, {ROOM: OPEN})
    admission = await _admit(db_session_factory, tmp_path, tenant)
    assert (await reauthorize(deps, admission)).hold is None and not asked, "no extra read"

    await _facts(db_session, tenant, {ROOM: RoomFacts(False, False, team_by_mark=True)})
    assert (await reauthorize(deps, admission)).hold is None and asked == [ROOM]

    standing[0] = RequesterOrg.OUTSIDER
    held = await reauthorize(deps, admission)
    assert held.hold == TurnHold("discord", ROOM, client=True)
    assert held.grant is not None and held.grant.subject.client


async def test_the_room_opens_again_when_its_outsider_leaves(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """Spec check 10: the next turn after the facts relax is not held."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED})
    assert (await _admit(db_session_factory, tmp_path, tenant)).hold is not None

    await _facts(db_session, tenant, {ROOM: OPEN})

    assert (await _admit(db_session_factory, tmp_path, tenant)).hold is None


async def test_a_room_with_no_facts_is_contained_in_mode_on(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """Spec check 8 at admission: unknown is contained."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")

    admission = await _admit(db_session_factory, tmp_path, tenant)

    assert admission.hold is not None and admission.memory_read_only, "unknown is narrow too"


async def test_a_thread_under_a_contained_room_is_held_to_the_room(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED})

    admission = await _admit(db_session_factory, tmp_path, tenant, thread_id=THREAD)

    assert admission.hold == TurnHold("discord", ROOM, client=False)


@pytest.mark.parametrize(
    ("parent", "public", "read_only", "seals"),
    [
        (OPEN, True, False, set[str]()),
        (NARROW, True, True, {ROOM}),  # a public thread lies in its parent's room
        (OPEN, False, True, {THREAD}),  # private, or a kind the adapter did not know
        (None, True, True, {ROOM, THREAD}),  # the parent has no fact: unknown, narrow
    ],
)
async def test_a_new_thread_with_no_row_is_judged_by_its_parent_only_when_public(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    parent: RoomFacts | None,
    public: bool,
    read_only: bool,
    seals: set[str],
) -> None:
    """The row of a thread made seconds ago is not there yet: no seal, no read-only memory."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {} if parent is None else {ROOM: parent, "7099": OPEN})

    admission = await _admit(
        db_session_factory, tmp_path, tenant, thread_id=THREAD, public_thread=public
    )

    assert admission.memory_read_only is read_only
    assert admission.origin_seal_ids == seals

    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    again = await reauthorize(deps, admission)
    assert again.memory_read_only is read_only
    assert again.origin_seal_ids == seals


class _Pauses:
    """Stands in for the wait's sleep: no real time passes. `then` runs on the first pause."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, then: object = None) -> None:
        self.count = 0
        self.now = 1000.0
        self._then = then
        monkeypatch.setattr("daimon.core.stores.audience_facts._pause", self)
        monkeypatch.setattr("daimon.core.stores.audience_facts._clock", lambda: self.now)
        monkeypatch.setattr("daimon.core.stores.audience_facts.FACTS_WAIT_S", 2.0)
        monkeypatch.setattr("daimon.core.turn.admission.FACTS_WAIT_S", 2.0)

    async def __call__(self, seconds: float) -> None:
        self.count += 1
        self.now += seconds
        if self.count == 1 and self._then is not None:
            await self._then()  # type: ignore[operator]


async def _retire(db_session: AsyncSession, tenant: TenantRow, *, ago_s: float = 3.0) -> None:
    await retire_facts(
        db_session, tenant_id=tenant.id, now=datetime.now(UTC) - timedelta(seconds=ago_s)
    )
    await db_session.commit()


async def test_a_turn_in_a_short_gap_waits_for_the_facts_and_is_not_sealed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    await _retire(db_session, tenant)

    async def publish() -> None:
        await _facts(db_session, tenant, {ROOM: OPEN})

    pauses = _Pauses(monkeypatch, publish)

    with structlog.testing.capture_logs() as logs:
        admission = await _admit(db_session_factory, tmp_path, tenant)

    assert pauses.count == 1
    assert admission.hold is None and not admission.memory_read_only
    assert admission.origin_seal_ids == set()
    waits = [e for e in logs if e["event"] == "audience.facts_wait"]
    assert [(e["result"], e["waited_s"]) for e in waits] == [("usable", 0.5)]
    assert set(waits[0]) == {"event", "log_level", "tenant_id", "waited_s", "result"}


async def test_facts_that_never_come_back_fail_closed_after_the_bound(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    await _retire(db_session, tenant)
    pauses = _Pauses(monkeypatch)

    with structlog.testing.capture_logs() as logs:
        admission = await _admit(db_session_factory, tmp_path, tenant)

    assert pauses.count == 4, "2 s in 0.5 s steps"
    assert admission.hold is not None and admission.memory_read_only
    assert [e["result"] for e in logs if e["event"] == "audience.facts_wait"] == ["gave_up"]


@pytest.mark.parametrize("mode", ["on", "off", "shadow"])
async def test_no_wait_in_a_long_outage_and_none_outside_mode_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
) -> None:
    """Retired five minutes ago is an outage; modes `off` and `shadow` never wait."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, mode)
    await _facts(db_session, tenant, {ROOM: OPEN})
    pauses = _Pauses(monkeypatch)
    await _retire(db_session, tenant, ago_s=300 if mode == "on" else 3)

    await _admit(db_session_factory, tmp_path, tenant)

    assert pauses.count == 0


async def test_a_server_with_no_state_row_is_not_waited_for(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    pauses = _Pauses(monkeypatch)

    await _admit(db_session_factory, tmp_path, tenant)

    assert pauses.count == 0


async def test_one_wait_budget_covers_admission_and_every_reauthorize(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    await _retire(db_session, tenant)
    pauses = _Pauses(monkeypatch)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    called: list[int] = []

    async def on_wait() -> None:
        called.append(1)

    admission = await _admit(db_session_factory, tmp_path, tenant, on_facts_wait=on_wait)
    assert (pauses.count, admission.facts_wait.waited_s, called) == (4, 2.0, [1])

    again = await reauthorize(deps, admission)

    assert pauses.count == 4, "the budget is spent: no second wait"
    assert again.hold is not None and again.facts_wait is admission.facts_wait
    assert admission.facts_wait.waited_s == 2.0, (
        "a reference kept by a caller sees the spent budget"
    )


async def test_two_short_waits_share_the_budget(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    admission = await _admit(db_session_factory, tmp_path, tenant)
    await _retire(db_session, tenant)
    pauses = _Pauses(monkeypatch)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    admission = replace(admission)
    admission.facts_wait.waited_s = 1.0

    again = await reauthorize(deps, admission)

    assert pauses.count == 2, "1 s left of 2 s, in 0.5 s steps"
    assert again.facts_wait is admission.facts_wait and admission.facts_wait.waited_s == 2.0


async def test_reauthorize_does_not_wait_for_a_turn_already_held_and_narrow(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: RoomFacts(contained=True, narrow=True)})
    admission = await _admit(db_session_factory, tmp_path, tenant)
    assert admission.grant is not None and admission.grant.narrow_room and admission.hold
    await _retire(db_session, tenant)
    pauses = _Pauses(monkeypatch)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    await reauthorize(deps, admission)

    assert pauses.count == 0


async def test_reauthorize_waits_for_the_facts_before_it_tightens(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    admission = await _admit(db_session_factory, tmp_path, tenant)
    await _retire(db_session, tenant)

    async def publish() -> None:
        await _facts(db_session, tenant, {ROOM: OPEN})

    pauses = _Pauses(monkeypatch, publish)
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    again = await reauthorize(deps, admission)

    assert pauses.count == 1
    assert again is admission, "a wait alone changes nothing: the same admission comes back"
    assert admission.facts_wait.waited_s == 0.5
    assert again.hold is None and not again.memory_read_only


@pytest.mark.parametrize("republished", ["open", "contained", "never", "before_the_check"])
async def test_the_output_gate_waits_out_a_republish_with_admissions_wait(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    republished: str,
) -> None:
    """The incident, on the real store: a turn admitted unheld in a team room, then the
    server's facts withdrawn between two card writes. The second write settles the facts
    with the store's rule admission uses, and judges what is published: the room still
    open goes out and keeps nothing; a room that gained an outsider is refused and kept
    (never allowed on the old facts); facts that never come back within the budget refuse
    the answer and end the turn's output, with that reason. A publish that lands between
    the write's first read and its check for a publish is read, with no wait."""
    from daimon.core.stores import audience_facts as store
    from daimon.core.turn.output import OutputAuthorization, audience_output_check

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    admission = await _admit(db_session_factory, tmp_path, tenant, thread_id=THREAD)
    assert admission.hold is None
    check = audience_output_check(
        db_session_factory,
        tenant_id=tenant.id,
        platform="discord",
        channel_id=ROOM,
        thread_id=THREAD,
        hold=admission.hold,
        agent="helper",
        mode="on",
    )
    assert check is not None
    latch = OutputAuthorization(check)
    await latch.check()  # the first card write
    await _retire(db_session, tenant, ago_s=0.5)

    async def publish() -> None:
        if republished in ("open", "contained"):
            await _facts(
                db_session, tenant, {ROOM: CONTAINED if republished == "contained" else OPEN}
            )

    pauses = _Pauses(monkeypatch, publish)
    if republished == "before_the_check":
        real_status = store.read_status

        async def published_first(*args: object, **kwargs: object) -> object:
            await _facts(db_session, tenant, {ROOM: OPEN})
            return await real_status(*args, **kwargs)  # type: ignore[arg-type]

        monkeypatch.setattr(store, "read_status", published_first)
        await latch.check()
        assert pauses.count == 0 and not latch.failed, "read again, nothing to wait for"
    elif republished == "open":
        await latch.check()
        assert pauses.count == 1 and not latch.failed
    elif republished == "contained":
        with pytest.raises(AdmissionDenied) as denied:
            await latch.check()
        assert denied.value.detail == "audience_contained" and latch.failed
    else:
        with pytest.raises(AdmissionDenied) as unconfirmed:
            await latch.check()
        assert pauses.count == 4, "2 s in 0.5 s steps"
        assert unconfirmed.value.detail == "audience_unconfirmed" and latch.failed
        await _facts(db_session, tenant, {ROOM: OPEN})
        with pytest.raises(AdmissionDenied) as kept:
            await latch.check()
        assert kept.value.detail == "audience_unconfirmed", "kept for the turn"


@pytest.mark.parametrize("wait", [True, False])
async def test_a_caller_that_keeps_its_transaction_judges_at_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    wait: bool,
) -> None:
    """`settled_audience(wait=True)` may end the caller's transaction (its reads only) to
    wait; `wait=False` keeps a transaction with a write in it, waits for nothing and judges
    the first answer, unknown as contained."""
    from daimon.core.channel_audience import settled_audience
    from daimon.core.stores.shared_channels import mark_channel_shared

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    await _retire(db_session, tenant, ago_s=0.5)

    async def publish() -> None:
        await _facts(db_session, tenant, {ROOM: OPEN})

    pauses = _Pauses(monkeypatch, publish)
    async with db_session_factory() as caller:
        await mark_channel_shared(
            caller, tenant_id=tenant.id, platform="discord", channel_id="probe", source="platform"
        )
        audience = await settled_audience(
            caller, tenant_id=tenant.id, platform="discord", channel_id=ROOM, wait=wait
        )
        await caller.rollback()
    async with db_session_factory() as check:
        kept = await is_channel_shared(
            check, tenant_id=tenant.id, platform="discord", channel_id="probe"
        )
    if wait:
        assert audience.known and not audience.contained and pauses.count == 1
        assert kept, "the wait committed the caller's transaction"
    else:
        assert audience.contained and not audience.known and pauses.count == 0
        assert not kept, "the caller's transaction was kept to its own end"


async def test_a_burst_of_readers_in_the_gap_shares_a_pool_of_one(
    db_clean: None, db_committing_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Five read-only callers, each with its own transaction open, read the room while the
    facts are withdrawn, on a pool of one connection. Each ends its transaction before it
    waits, so the publish and every caller get the connection in turn and all finish with
    the new facts; none waits for a second connection beside its own."""
    from daimon.core.channel_audience import settled_audience
    from daimon.core.stores import audience_facts as store
    from daimon.testing.db import build_test_engine, isolated_test_schema
    from daimon.testing.factories import make_tenant
    from sqlalchemy import text

    schema = isolated_test_schema(db_committing_engine)
    assert schema is not None
    engine = build_test_engine(
        db_committing_engine.url.render_as_string(hide_password=False),
        schema,
        pool_size=1,
        max_overflow=0,
        pool_timeout=5,
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    callers = 5
    try:
        async with factory() as setup:
            tenant = await make_tenant(setup, platform="discord", workspace_id="4401")
            await setup.commit()
        _MODES[tenant.id] = "on"

        async def write(facts: RoomFacts, *, retire: bool = False) -> None:
            async with factory() as session:
                now = datetime.now(UTC)
                await publish_facts(
                    session,
                    tenant_id=tenant.id,
                    rooms={ROOM: StoredRoom(facts)},
                    now=now,
                    fresh_until=now + timedelta(hours=1),
                )
                if retire:
                    await retire_facts(session, tenant_id=tenant.id, now=now)
                await session.commit()

        await write(OPEN, retire=True)
        pauses = 0

        async def pause(_seconds: float) -> None:  # no real sleep; publish once all wait
            nonlocal pauses
            pauses += 1
            if pauses == callers:
                await write(OPEN)
            await asyncio.sleep(0)

        monkeypatch.setattr(store, "_pause", pause)

        async def caller() -> ChannelAudience:
            async with factory() as session:
                await session.execute(text("SELECT 1"))  # the caller's own read comes first
                return await settled_audience(
                    session, tenant_id=tenant.id, platform="discord", channel_id=ROOM, wait=True
                )

        results = await asyncio.wait_for(asyncio.gather(*(caller() for _ in range(callers))), 10)
        assert all(r.known and not r.contained for r in results)
    finally:
        await engine.dispose()


@pytest.mark.parametrize("mode", ["off", "shadow"])
async def test_modes_off_and_shadow_hold_nothing_and_shadow_logs(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    mode: str,
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, mode)
    await _facts(db_session, tenant, {ROOM: CONTAINED})

    with structlog.testing.capture_logs() as logs:
        admission = await _admit(db_session_factory, tmp_path, tenant)

    assert admission.hold is None and admission.shared_channel is False
    shadow = [e for e in logs if e["event"] == "audience.shadow"]
    if mode == "off":
        assert shadow == []
        return
    shadow = [e for e in shadow if e["kind"] == "turn_held"]
    assert [(e["kind"], e["channel_id"], e["reason"]) for e in shadow] == [
        ("turn_held", ROOM, "room_contained")
    ]
    assert set(shadow[0]) == {
        "event",
        "log_level",
        "kind",
        "tenant_id",
        "channel_id",
        "agent",
        "reason",
    }


async def test_a_narrow_room_makes_memory_read_only_even_for_its_own_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """The agent pinned to a room is exempt from a seal, not from a narrow room."""
    policy = TenantAccessPolicy(agent_rules={"daimon": AgentRule(runs_in=(ROOM,))})
    tenant = await _seed_admittable_tenant(db_session, policy=policy)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    assert not (await _admit(db_session_factory, tmp_path, tenant)).memory_read_only

    await _facts(db_session, tenant, {ROOM: NARROW})

    narrow = await _admit(db_session_factory, tmp_path, tenant)
    assert narrow.memory_read_only and narrow.hold is None


async def test_reauthorize_holds_a_turn_whose_room_became_contained_and_never_relaxes(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    admission = await _admit(db_session_factory, tmp_path, tenant)
    assert admission.hold is None

    await _facts(db_session, tenant, {ROOM: CONTAINED})
    held = await reauthorize(deps, admission)
    assert held.hold == TurnHold("discord", ROOM, client=False) and held.shared_channel

    await _facts(db_session, tenant, {ROOM: OPEN})
    assert (await reauthorize(deps, held)).hold == held.hold


async def _relay_agent_admit(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    tenant: TenantRow,
    *,
    names: tuple[str, ...] = ("old-records",),
    unscoped: frozenset[str] = frozenset({"old-records"}),
    toolsets: tuple[str, ...] = (),
):
    allow = {"enabled": True, "permission_policy": {"type": "always_allow"}}
    router = resolved_agent_env_router(
        ma_agent(
            id="ag_1",
            name="daimon",
            tenant_id=tenant.id,
            tools=[
                {
                    "type": "mcp_toolset",
                    "mcp_server_name": n,
                    "default_config": allow,
                    "configs": [],
                }
                for n in toolsets
            ],
            mcp_servers=[
                *(
                    {"type": "url", "name": n, "url": f"{RELAY_APP}/mcp-identity/{n}"}
                    for n in names
                ),
                {"type": "url", "name": "other", "url": "https://tools.example.com/mcp"},
            ],
        ),
        ma_environment(id="env_1", name="default", tenant_id=tenant.id),
    )
    deps = replace(
        _deps(sessionmaker=db_session_factory, defaults_root=tmp_path, router=router),
        public_url=f"{RELAY_APP}/mcp",
        relay_unscoped=unscoped,
    )
    CACHE.clear()
    admission = await admit(
        deps,
        event_role_ids=None,
        origin="chat",
        tenant_id=tenant.id,
        requester_org=RequesterOrg.HOST,
        platform="discord",
        external_user_id=USER,
        channel_id=ROOM,
        role=Role.USER,
        now=_NOW,
    )
    return deps, admission


@pytest.mark.parametrize(("mode", "hidden"), [("off", False), ("shadow", False), ("on", True)])
async def test_a_contained_room_hides_signed_identity_servers_and_keeps_room_memory(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    mode: str,
    hidden: bool,
) -> None:
    """Spec check 1 and 11 at admission: no signed-identity server, plain hold, room memory."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, mode)
    await _facts(db_session, tenant, {ROOM: CONTAINED})

    with structlog.testing.capture_logs() as logs:
        _deps_, admission = await _relay_agent_admit(
            db_session, db_session_factory, tmp_path, tenant
        )

    names = {server.name for server in admission.agent.mcp_servers}
    assert ("old-records" not in names) is hidden and "other" in names
    if hidden:
        assert admission.hold == TurnHold("discord", ROOM, client=False), "plain, not a relay hold"
        assert not admission.relay_scoped
        assert admission.identity.channel_memory, "the room keeps its own memory"
    if mode == "shadow":
        kinds = [e["kind"] for e in logs if e["event"] == "audience.shadow"]
        assert "tool_removed" in kinds


async def test_a_room_that_became_contained_loses_the_identity_servers_at_reauthorize(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    deps, admission = await _relay_agent_admit(
        db_session, db_session_factory, tmp_path, tenant, toolsets=("old-records",)
    )
    assert "old-records" in {s.name for s in admission.agent.mcp_servers}
    assert "old-records" in {
        t.mcp_server_name for t in admission.agent.tools if hasattr(t, "mcp_server_name")
    }, "the open room's turn has the server's toolset"

    await _facts(db_session, tenant, {ROOM: CONTAINED})
    held = await reauthorize(deps, admission)

    assert "old-records" not in {s.name for s in held.agent.mcp_servers}
    assert "old-records" not in {
        t.mcp_server_name for t in held.agent.tools if hasattr(t, "mcp_server_name")
    }


async def test_a_dm_with_no_recorded_source_uses_the_budget_channel_only_when_none_was_recorded(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """C4: the budget channel stands in for a DM's source only when no source was recorded."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED})
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )
    dm = await admit_chat(
        deps, tenant, platform="discord", external_user_id=USER, channel_id="dm-1",
        is_dm=True, role=Role.USER, verified_membership=True, now=_NOW,
    )  # fmt: skip
    assert dm.grant is not None and not dm.grant.dm_no_source
    unrecorded = replace(dm, budget_channel_id=ROOM)
    with pytest.raises(DmSourceSealedError):
        await reauthorize(deps, unrecorded)

    assert unrecorded.grant is not None
    private = replace(unrecorded, grant=replace(unrecorded.grant, dm_no_source=True))
    await reauthorize(deps, private)


async def test_an_outsider_asking_in_a_room_is_held_and_refused_every_private_surface(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """Spec check 4: OUTSIDER gets room turns only (DM, hub, agent chat, routines, agent setup)."""
    from daimon.core.authz import Action, Surface, authorize

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    admission = await _admit(db_session_factory, tmp_path, tenant, org=RequesterOrg.OUTSIDER)
    assert admission.grant is not None
    subject = admission.grant.subject
    assert subject.client
    policy = TenantAccessPolicy()
    for surface in (Surface.DM, Surface.HUB, Surface.AGENT_CHAT, Surface.ROUTINE):
        assert not authorize(policy, subject=subject, action=Action.START_TURN, surface=surface)
    for action in (Action.SAVE_ROUTINE, Action.CREATE_AGENT, Action.CONFIGURE):
        assert not authorize(policy, subject=subject, action=action)
    with pytest.raises(AdmissionDenied):
        await _admit(db_session_factory, tmp_path, tenant, org=RequesterOrg.OUTSIDER, is_dm=True)


_BOTH = {"names": ("old-records", "tools"), "unscoped": frozenset({"tools"})}


async def test_a_contained_room_strips_scoped_and_unscoped_identity_servers_alike(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """`channel_scoped=false` changes a relay agent's hold, not the room rule."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: CONTAINED})
    deps, admission = await _relay_agent_admit(
        db_session, db_session_factory, tmp_path, tenant, **_BOTH
    )
    assert {s.name for s in admission.agent.mcp_servers} == {"other"}

    await _facts(db_session, tenant, {ROOM: OPEN})
    deps, open_admission = await _relay_agent_admit(
        db_session, db_session_factory, tmp_path, tenant, **_BOTH
    )
    assert {s.name for s in open_admission.agent.mcp_servers} == {"old-records", "tools", "other"}
    assert open_admission.relay_scoped, "the scoped server still holds an open room's turn"

    await _facts(db_session, tenant, {ROOM: CONTAINED})
    held = await reauthorize(deps, open_admission)
    assert {s.name for s in held.agent.mcp_servers} == {"other"}, "a reused turn loses both"


async def test_an_open_room_keeps_an_agent_with_only_an_unscoped_identity_server_unheld(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})

    _deps_, admission = await _relay_agent_admit(
        db_session,
        db_session_factory,
        tmp_path,
        tenant,
        names=("tools",),
        unscoped=frozenset({"tools"}),
    )

    assert admission.hold is None and not admission.relay_scoped
    assert {s.name for s in admission.agent.mcp_servers} == {"tools", "other"}


async def test_a_mode_off_mention_turn_reads_the_mode_once_and_no_audience_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Query count: standing, hold and facts share one mode read; off touches no facts,
    members or policy-role rows for them."""
    from sqlalchemy import event

    tenant = await _seed_admittable_tenant(db_session, policy=None)
    reads: list[str] = []
    real = _real_audience_mode

    async def counting(*args: object, **kwargs: object) -> str:
        # The policy's own per-transaction read (`stores.access_policy`) has no channel.
        if isinstance(args[1], FeaturePlace) and args[1].channel_id is not None:
            reads.append("mode")
        return await real(*args, **kwargs)  # pyright: ignore[reportArgumentType]

    monkeypatch.setattr("daimon.core.turn.admission.audience_mode", counting)
    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", counting)
    statements: list[str] = []
    sync_target = db_session_factory.kw["bind"].sync_connection  # pyright: ignore[reportAttributeAccessIssue,reportUnknownMemberType]

    def record(_conn: object, _cur: object, statement: str, *_a: object) -> None:
        statements.append(statement)

    event.listen(sync_target, "before_cursor_execute", record)
    try:
        admission = await _admit(
            db_session_factory, tmp_path, tenant, standing=StandingRequest(("1",))
        )
    finally:
        event.remove(sync_target, "before_cursor_execute", record)

    assert admission.hold is None
    assert reads == ["mode"], "one mode read serves standing, hold and facts"
    touched = [
        t
        for t in ("discord_channel_audience", "discord_audience_state", "workspace_members")
        for st in statements
        if t in st
    ]
    assert touched == [], "mode off reads no audience facts or member rows"


async def test_admission_works_out_the_standing_in_its_own_transaction(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    from daimon.core.access_policy import TenantAccessPolicy

    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})

    outsider = await _admit(db_session_factory, tmp_path, tenant, standing=StandingRequest(("1",)))
    internal = await _admit(
        db_session_factory, tmp_path, tenant, standing=StandingRequest(("9001",))
    )

    assert outsider.hold is not None and outsider.hold.client
    assert internal.hold is None


@pytest.mark.parametrize(("mode", "read_only"), [("off", False), ("shadow", False), ("on", True)])
async def test_a_dm_turns_memory_is_read_only_only_in_mode_on(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    mode: str,
    read_only: bool,
) -> None:
    """The one audience rule (`audience_memory_read_only`) reaches a DM's mounted memory."""
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await _mode(db_session, tenant, mode)
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()
    deps = _deps(
        native_member_admin=False,
        sessionmaker=db_session_factory,
        defaults_root=tmp_path,
        router=_admittable_router(tenant),
    )

    dm = await admit_chat(
        deps,
        tenant,
        platform="discord",
        external_user_id=USER,
        channel_id="dm-1",
        is_dm=True,
        role=Role.USER,
        verified_membership=True,
        now=_NOW,
    )

    assert dm.memory_read_only is read_only


@pytest.mark.parametrize("mode", ["on", "shadow"])
async def test_the_github_answer_follows_the_room_and_the_person_and_is_logged_at_build(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
    mode: str,
) -> None:
    """The room rule's GitHub answer (`daimon.core.outside_access`) on the chat path: read
    in Report only as in `on`, logged when the session is built, and applied to nothing."""
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await _mode(db_session, tenant, mode)
    marked = RoomFacts(contained=False, narrow=False, team_by_mark=True)
    await _facts(db_session, tenant, {ROOM: CONTAINED, "7101": marked})
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    staff, supplier = StandingRequest(("9001",)), StandingRequest(("1",))

    async def answer(
        channel: str, standing: StandingRequest | None, thread: str | None = None
    ) -> tuple[str, str | None, str | None, list[tuple[str, str]]]:
        admission = await _admit(
            db_session_factory,
            tmp_path,
            tenant,
            channel_id=channel,
            thread_id=thread,
            standing=standing,
        )
        with structlog.testing.capture_logs() as logs:
            built = await reauthorize(deps, admission)
        lines = [
            (e["kind"], e["reason"])
            for e in logs
            if e["event"] == "audience.shadow" and e["kind"].startswith("github")
        ]
        return built.github.answer, built.github.reason, admission.room_readers, lines

    contained = ("withhold", "contained")
    assert (await answer(ROOM, staff))[:2] == contained, "nothing overrides a contained room"
    assert (await answer("7101", staff))[:2] == ("keep", None), "staff keep it in a team room"
    assert (await answer("7101", supplier))[:2] == ("keep", None), (
        "everyone in a team room is team, a supplier with no internal role included"
    )
    assert (await answer("7101", supplier, thread="7102"))[:2] == ("withhold", "not_internal"), (
        "a private thread of a team room is not marked, and the person is read"
    )
    assert (await answer("7101", None))[:2] == ("keep", None)
    assert (await answer("7101", None, thread="7102"))[:2] == ("unknown", "standing_unknown"), (
        "no event roles, no member row and no fetch: never a confirmed role loss"
    )
    assert (await answer("7999", staff))[:2] == ("unknown", "room_unknown")

    _, _, cue, lines = await answer(ROOM, staff)
    assert lines == [("github_withheld", "contained")]
    assert cue == ("outside" if mode == "on" else None)
    assert (await answer("7101", staff))[2] == ("outside_counted_as_team" if mode == "on" else None)
    assert (await answer("7101", staff))[3] == [], "keep logs nothing"


async def test_a_helper_turn_gets_the_answer_of_the_turn_that_asked_it(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """A helper is admitted on the asking turn's room and takes the standing that turn read
    (`HelperCall.person`), even where the member list says otherwise."""
    from daimon.core.scope import HelperTarget
    from daimon.core.turn.admission import HelperCall, admit_helper

    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    from daimon.core.stores.workspace_members import upsert_member

    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id=USER,
        is_admin=False,
        now=datetime.now(UTC),
        role_ids=("1",),
    )
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    for roles, answer in ((("1",), "withhold"), (("9001",), "keep")):
        parent = await _admit(db_session_factory, tmp_path, tenant, standing=StandingRequest(roles))
        assert parent.request is not None
        call = HelperCall(
            target=HelperTarget(name="default", ma_agent_id=parent.agent.id), thread_key="h"
        )
        helper = await admit_helper(deps, parent.request, call, now=_NOW)
        assert (await reauthorize(deps, parent)).github.answer == answer
        assert (await reauthorize(deps, helper)).github.answer == answer, (
            "the helper takes its asker's standing, not the member list's"
        )


async def test_a_web_chat_is_judged_on_its_linked_discord_member_in_a_discord_server(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """Web chat has no room: the person alone, read through the Discord server it belongs to.
    An unlinked person or a visitor is no member of the server."""
    from daimon.core.stores.workspace_members import upsert_member
    from daimon.core.turn.admission import _turn_person  # pyright: ignore[reportPrivateUsage]
    from daimon.testing.factories import make_tenant

    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    slack = await make_tenant(db_session, platform="slack", workspace_id="T-web")
    await _mode(db_session, tenant, "shadow")
    await _mode(db_session, slack, "on")
    await upsert_member(
        db_session,
        tenant_id=tenant.id,
        platform_user_id=USER,
        is_admin=False,
        now=datetime.now(UTC),
        role_ids=("1",),
    )
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )

    async def person(
        tenant_row: TenantRow, linked: str | None, org: RequesterOrg = RequesterOrg.HOST
    ) -> tuple[str, str | None, tuple[str, ...] | None]:
        mode, standing, roles_read = await _turn_person(
            db_session,
            deps,
            tenant_id=tenant_row.id,
            platform="web",
            principal_platform=linked,
            external_user_id=USER,
            requester_org=org,
            foreign=False,
            mode="off",
            event_role_ids=None,
        )
        return mode, standing, roles_read

    assert await person(tenant, "discord") == ("shadow", "not_internal", ("1",))
    assert await person(tenant, "web") == ("shadow", "not_internal", None), "not linked: no member"
    assert await person(tenant, "web", RequesterOrg.OTHER) == ("shadow", "not_internal", None)
    assert await person(slack, "web") == ("off", None, None), "a Slack workspace has no room rule"


async def test_the_standing_comes_from_the_persons_roles_not_the_organisation_passed_in(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    """An adapter's organisation guess never stands in for the roles: "the platform could not
    say" with internal event roles is internal, for the hold as before and for GitHub."""
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    for org in (RequesterOrg.UNKNOWN, RequesterOrg.OUTSIDER):
        admission = await _admit(
            db_session_factory, tmp_path, tenant, org=org, standing=StandingRequest(("9001",))
        )
        assert admission.hold is None
        assert (admission.person, admission.github.answer) == ("internal", "keep")


async def test_the_room_cue_follows_the_room_as_it_is_when_the_session_is_built(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], tmp_path: Path
) -> None:
    tenant = await _seed_admittable_tenant(
        db_session, policy=TenantAccessPolicy(internal_role_ids=("9001",))
    )
    await _mode(db_session, tenant, "on")
    await _facts(db_session, tenant, {ROOM: OPEN})
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    admission = await _admit(
        db_session_factory, tmp_path, tenant, standing=StandingRequest(("9001",))
    )
    assert admission.room_readers is None
    await _facts(db_session, tenant, {ROOM: CONTAINED})
    built = await reauthorize(deps, admission)
    assert (built.room_readers, built.github.answer) == ("outside", "withhold")
