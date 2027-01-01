"""A turn nobody changed is never told to wait.

`require_prepared_settings` makes a turn wait when `reauthorize` answers something else than what
its runtime was made for. Preparation makes the runtime from `reauthorize`'s own answer, so that
answer, asked again with nothing changed in between, must be the same for every entry point's
admission, as it is handed to `bind_session`. One that is not would wait on every try.
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any, Literal

import pytest
from daimon.core import direct_messages, provider_routine
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_chat_turns import ChatCaller, _admit_as
from daimon.core.audience_facts import RoomFacts
from daimon.core.contained_run import ContainedRun
from daimon.core.direct_messages import (
    admit_cold_dm,
    run_channel_timer,
    run_dm_routine,
    run_dm_timer,
    run_dm_watch,
)
from daimon.core.fire.subject import Subject
from daimon.core.membership import CachedMembershipResolver, Membership
from daimon.core.provider_routine import admit_provider_routine
from daimon.core.routine_hold import routine_hold
from daimon.core.rule_views import routine_origin
from daimon.core.scope import HelperTarget
from daimon.core.stores.access_policy import load_access_policy, set_access_policy
from daimon.core.stores.direct_messages import set_dm_enabled
from daimon.core.stores.domain import Role, TenantRow
from daimon.core.stores.shared_channels import mark_channel_shared
from daimon.core.turn.admission import (
    Admission,
    DmSource,
    HelperCall,
    StandingRequest,
    admit,
    admit_helper,
    decide_before_send,
    reauthorize,
    require_prepared_settings,
)
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.errors import AdmissionDenied, SessionBusyError
from daimon.core.turn.prepare import (
    PreparedTurn,
    ProviderPreparationRequest,
    bind_session_impl,
)
from daimon.core.turn_hold import RequesterOrg, TurnHold
from mux.contracts.ids import ResourceRef
from mux.state.memory import MemoryStateStore

from .conformance_support import patch_hosted
from .test_admission import _admittable_router, _deps, _seed_admittable_tenant
from .test_admission_audience import _facts, _mode
from .test_admission_audience import _mode_table as _mode_table
from .test_provider_dispatch import admission as hosted_admission

ROOM, THREAD, USER, TEAM = "7001", "7002", "8001", "9001"
type Room = Literal[
    "open", "shared", "contained", "narrow", "team", "sealed", "sealed thread", "tied", "roles"
]
ROOMS: tuple[Room, ...] = (
    "open",
    "shared",
    "contained",
    "narrow",
    "team",
    "sealed",
    "sealed thread",
    "tied",
    "roles",
)
POLICIES: dict[str, dict[str, Any]] = {
    "sealed": {"sealed_channel_ids": (ROOM,)},
    "sealed thread": {"sealed_channel_ids": (THREAD,)},
    "tied": {"agent_channel_pins": {"daimon": (ROOM,)}},
    "roles": {"invoker_role_ids": ("42",)},
}


class _Bound(Exception):
    """What an entry point hands to `bind_session`."""

    def __init__(self, admission: Admission) -> None:
        self.admission = admission


@dataclass(frozen=True)
class _Ask:
    deps: TurnDeps
    tenant: TenantRow


type Entry = Callable[[_Ask], Awaitable[Admission]]


async def _bound(run: Awaitable[object]) -> Admission:
    with pytest.raises(_Bound) as bound:
        await run
    return bound.value.admission


async def _chat(
    ask: _Ask, *, roles: tuple[str, ...] = (TEAM, "42"), role: Role = Role.USER, **fields: Any
) -> Admission:
    """As the Discord adapter admits a message."""
    return await admit(
        ask.deps,
        tenant_id=ask.tenant.id,
        platform="discord",
        external_user_id=USER,
        channel_id=ROOM,
        now=datetime.now(UTC),
        role=role,
        role_ids=roles,
        event_role_ids=roles,
        standing=StandingRequest(roles),
        verified_membership=True,
        requester_org=RequesterOrg.HOST,
        **{"origin": "chat", **fields},
    )


async def _helper(ask: _Ask, **fields: Any) -> Admission:
    asking = await _chat(ask, **fields)
    assert asking.request is not None
    call = HelperCall(
        target=HelperTarget(ma_agent_id="ag_1", name="daimon"), thread_key="h", asked_by="ag_1"
    )
    return await admit_helper(ask.deps, asking.request, call, now=datetime.now(UTC))


async def _agent_chat(ask: _Ask) -> Admission:
    caller = ChatCaller(ask.tenant.id, "discord", USER, channel_id=ROOM)
    # `admit_agent_chat` past its provider check, which the tests' Claude agent fails.
    return await _admit_as(
        ask.deps, caller, "daimon", agent_id=None, channel_id=ROOM, now=datetime.now(UTC)
    )


async def _routine(
    ask: _Ask,
    *,
    thread: bool = False,
    scheduler_only: bool = False,
    step: Callable[[Admission], Admission] | None = None,
) -> Admission:
    """A routine or a workflow step, placed by what the scheduler reads for it."""
    row = Subject(
        id=uuid.uuid4(),
        tenant_id=ask.tenant.id,
        created_by_user_id=USER,
        agent_id="ag_1",
        agent_name="daimon",
        cron_expr="0 9 * * *",
        timezone="UTC",
        trigger_message="go",
        destination_kind="thread" if thread else "channel",
        destination_id=THREAD if thread else ROOM,
        channel_id=ROOM,
    )
    async with ask.deps.sessionmaker() as session:
        policy = await load_access_policy(session, tenant_id=ask.tenant.id)
        hold = await routine_hold(
            session,
            row,
            platform="discord",
            owner_user_id=USER,
            resolver=ask.deps.membership_resolver,
        )
    return await admit_provider_routine(
        ask.deps,
        row,
        platform="discord",
        owner=USER,
        subject=await _owner(ask),
        sandbox=None,
        hold=TurnHold("discord", ROOM, client=False) if scheduler_only else hold,
        origin_place=routine_origin(policy, row, platform="discord"),
        step=step,
    )


async def _owner(ask: _Ask) -> Any:
    from daimon.core.membership_subject import resolve_subject

    return await resolve_subject(
        ask.deps.sessionmaker,
        ask.deps.membership_resolver,
        tenant_id=ask.tenant.id,
        user_id=USER,
        require_fresh=True,
    )


def _wake(ask: _Ask, reason: str) -> Any:
    return SimpleNamespace(
        reason=reason,
        tenant_id=ask.tenant.id,
        parent_channel_id=ROOM,
        idempotency_key=uuid.uuid4(),
        requester_external_user_id=USER,
        target_ma_agent_id="ag_1",
        target_name="daimon",
    )


async def _room_timer(ask: _Ask) -> Admission:
    return await _bound(
        run_channel_timer(
            ask.deps, _wake(ask, "timer"), prompt="p", role=Role.USER, role_ids=(TEAM, "42")
        )
    )


async def _dm_timer(ask: _Ask) -> Admission:
    return await _bound(run_dm_timer(ask.deps, _wake(ask, "timer"), prompt="p"))


async def _dm_watch(ask: _Ask) -> Admission:
    return await _bound(
        run_dm_watch(
            ask.deps,
            _wake(ask, "watch_report"),
            owner_user_id=USER,
            prompt="p",
            source=DmSource(channel_id=ROOM, thread_id=None, thread_keys=()),
            budget_channel_id=ROOM,
        )
    )


async def _dm_routine(ask: _Ask) -> Admission:
    return await _bound(
        run_dm_routine(
            ask.deps,
            tenant_id=ask.tenant.id,
            owner_user_id=USER,
            agent_name="daimon",
            prompt="p",
            source=None,
            budget_channel_id=None,
            requester_org=RequesterOrg.HOST,
        )
    )


async def _cold_dm(ask: _Ask) -> Admission:
    return await admit_cold_dm(
        ask.deps,
        tenant_id=ask.tenant.id,
        external_user_id=USER,
        channel_id=f"dm:{uuid.uuid4()}",
        role=Role.USER,
        role_ids=(TEAM, "42"),
        event_role_ids=None,
        verified_membership=True,
        agent_name="daimon",
    )


IN_ROOM: dict[str, Entry] = {
    "message": _chat,
    "admin": lambda ask: _chat(ask, role=Role.ADMIN),
    "no role": lambda ask: _chat(ask, roles=("42",)),
    "thread": lambda ask: _chat(ask, thread_id=THREAD),
    "public thread": lambda ask: _chat(ask, thread_id=THREAD, public_thread=True),
    "room wake": lambda ask: _chat(ask, origin="watch_report", attended=False),
    "helper": _helper,
    "agent chat": _agent_chat,
    "room routine": _routine,
    "thread routine": lambda ask: _routine(ask, thread=True),
    "scheduler's hold only": lambda ask: _routine(ask, scheduler_only=True),
    "workflow step": lambda ask: _routine(ask, step=lambda admission: admission),
    "room timer": _room_timer,
}
PRIVATE: dict[str, Entry] = {
    "dm": _cold_dm,
    "dm routine": _dm_routine,
    "dm timer": _dm_timer,
    "dm watch": _dm_watch,
}


@pytest.fixture
async def ask(db_session, db_session_factory, tmp_path, monkeypatch):
    async def bound(_deps: TurnDeps, admission: Admission, **_fields: Any) -> None:
        raise _Bound(admission)

    async def as_admitted(_deps: TurnDeps, admission: Admission, *_a: Any, **_k: Any) -> Admission:
        return admission

    def provider(_admission: Admission) -> bool:
        return True

    monkeypatch.setattr(direct_messages, "bind_session", bound)
    # The tests' agent runs on Claude; what a provider adds here is no part of the comparison.
    monkeypatch.setattr(provider_routine, "is_provider_turn", provider)
    monkeypatch.setattr(provider_routine, "with_routine_sandbox", as_admitted)
    tenant = await _seed_admittable_tenant(db_session, policy=None)
    await set_dm_enabled(db_session, tenant_id=tenant.id, enabled=True)
    await db_session.commit()
    deps = _deps(
        sessionmaker=db_session_factory, defaults_root=tmp_path, router=_admittable_router(tenant)
    )
    return _Ask(deps, tenant)


async def _room(db_session, ask: _Ask, room: Room, roles: tuple[str, ...]) -> _Ask:
    async def member(*_args: object) -> Membership:
        return Membership(is_member=True, is_admin=False, role_ids=roles)

    if room == "shared":
        await mark_channel_shared(
            db_session,
            tenant_id=ask.tenant.id,
            platform="discord",
            channel_id=ROOM,
            source="platform",
        )
    policy = TenantAccessPolicy(internal_role_ids=(TEAM,), **POLICIES.get(room, {}))
    await set_access_policy(db_session, tenant_id=ask.tenant.id, policy=policy)
    await db_session.commit()
    # Last: a change of the rules retires the facts, and a turn then waits for new ones.
    if room in ("contained", "narrow", "team"):
        await _mode(db_session, ask.tenant, "on")
        facts = RoomFacts(room == "contained", room == "narrow", team_by_mark=room == "team")
        await _facts(db_session, ask.tenant, {ROOM: facts})
    return replace(
        ask, deps=replace(ask.deps, membership_resolver=CachedMembershipResolver(member))
    )


#: Never run for a client (`_CLIENT_REFUSED_SURFACES`). Admitted as the team's, they are
#: refused when preparation decides again.
NOT_FOR_A_CLIENT = (
    "agent chat",
    "room routine",
    "thread routine",
    "scheduler's hold only",
    "workflow step",
)


async def _prepared(
    ask: _Ask, admission: Admission, monkeypatch: pytest.MonkeyPatch
) -> tuple[Admission, PreparedTurn]:
    """The turn prepared on a hosted provider that asks again itself, as each does, and the
    admission its runtime is made from."""
    revision = hosted_admission().backend_revision
    assert revision is not None
    made_from: list[Admission] = []

    async def prepare(request: ProviderPreparationRequest) -> PreparedTurn:
        made_from.append(request.admission)

        async def record(**_usage: object) -> bool:
            return True

        return PreparedTurn(
            await reauthorize(request.deps, request.admission),
            "sesn",
            None,
            None,
            False,
            request.session_account_id,
            record,
            session_ref=ResourceRef(
                id="sesn",
                kind="session",
                provider=revision.backend,
                account_scope_id="scope",
                tenant_id=str(ask.tenant.id),
                account_id=str(admission.account_id),
            ),
        )

    patch_hosted(monkeypatch, prepare=prepare)
    prepared = await bind_session_impl(
        replace(ask.deps, channel_backends=True, state_store=MemoryStateStore()),
        replace(admission, backend_revision=revision, backend_revision_origin="channel"),
        tenant_id=ask.tenant.id,
        platform="discord",
        external_user_id=USER,
        thread_id=THREAD,
        session_account_id=admission.account_id,
        reuse_existing=True,
    )
    (current,) = made_from
    return current, prepared


async def _settled(
    ask: _Ask,
    entry: Entry,
    label: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    client: bool = False,
) -> str | None:
    """Preparation decides again before the runtime is made; what the turn then carries, and
    what the check before its send finds, is what the runtime was made for."""
    admission = await entry(ask)
    if client and label in NOT_FOR_A_CLIENT:
        with pytest.raises(AdmissionDenied) as refused:
            await _prepared(ask, admission, monkeypatch)
        assert refused.value.reason == "runs_elsewhere"
        return None
    try:
        made_for, prepared = await _prepared(ask, admission, monkeypatch)
        require_prepared_settings(made_for, prepared.admission, attended=False)
        await decide_before_send(ask.deps, prepared.admission, attended=False)()
    except SessionBusyError as error:
        return f"{label}: {error.pending_reasons}"
    return None


@pytest.mark.parametrize("internal", [True, False], ids=["team", "outsider"])
@pytest.mark.parametrize("room", ROOMS)
async def test_an_unchanged_turn_in_a_room_is_never_told_to_wait(
    db_session, ask, provider_keys, monkeypatch, room, internal
):
    ask = await _room(db_session, ask, room, (TEAM, "42") if internal else ("42",))
    entries = IN_ROOM if internal else {k: v for k, v in IN_ROOM.items() if k != "admin"}
    client = room == "team" and not internal
    told = [
        await _settled(ask, entry, label, monkeypatch, client=client)
        for label, entry in entries.items()
    ]
    assert not [line for line in told if line], "\n".join(line for line in told if line)


@pytest.mark.parametrize("entry", PRIVATE)
async def test_an_unchanged_private_turn_is_never_told_to_wait(
    db_session, ask, provider_keys, monkeypatch, entry
):
    ask = await _room(db_session, ask, "open", (TEAM, "42"))
    assert await _settled(ask, PRIVATE[entry], entry, monkeypatch) is None


@pytest.mark.parametrize("entry", ["room timer", "helper"])
async def test_an_outsider_in_a_team_room_runs_held_on_a_hosted_provider(
    db_session, ask, provider_keys, monkeypatch, entry
):
    """These entry points ask for no role at admission, so only the re-decision holds the person.
    What the admission narrows the turn to stays."""
    ask = await _room(db_session, ask, "team", ("42",))
    narrowed = ContainedRun("private_job", frozenset({"list_routines"}), frozenset(), (), ())
    admission = replace(await IN_ROOM[entry](ask), contained=narrowed)
    current, _ = await _prepared(ask, admission, monkeypatch)
    assert current.hold is not None and current.hold.client
    assert current.contained == narrowed
