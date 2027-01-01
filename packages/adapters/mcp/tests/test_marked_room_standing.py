"""A person with no internal role in a team room: held at the connector, however the turn began."""

# pyright: reportPrivateUsage=false
from __future__ import annotations

import datetime as dt
from dataclasses import replace
from decimal import Decimal

import pytest
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.ma_resolver import ResolverCache
from daimon.core.membership import Membership
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import Role
from daimon.core.stores.tenants import get_tenant
from daimon.core.turn.admission import (
    Admission,
    StandingRequest,
    admit,
    decide_before_send,
    reauthorize,
)
from daimon.core.turn.errors import SessionBusyError
from daimon.core.turn_hold import RequesterOrg
from daimon.testing.builders import plain_turn_deps
from daimon.testing.factories import make_ledger_entry, make_tenant_config
from daimon.testing.ma import resolved_agent_env_router
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.testing.drivers.anthropic.ma import build_fake_anthropic

from .test_identity_relay_access import _switch
from .test_identity_relay_room import NARROW, TEAM, _facts
from .test_signed_servers_parity import (
    AGENT,
    KEY,
    LISTED,
    PUBLIC,
    ROOM,
    Sessions,
    _case,
    _sql,
    _turn,
    relay_url,
)

INTERNAL = "740000000000000099"
MARKED = RoomFacts(contained=False, narrow=False, team_by_mark=True)
THREAD = "thread-1"
#: Whether Discord says it is a public thread, and the thread's own row once the room is marked.
PLACES: dict[str, tuple[bool, RoomFacts | None]] = {
    "room itself": (False, None),
    "public thread, no row": (True, None),
    "public thread, own row": (True, MARKED),
    "private thread, no row": (False, None),
    "private thread, own row": (False, NARROW),
}
UNMARKED = "public thread of an unmarked room"

HELD = ("client", "sent", False)
STOPPED = ("none", "stopped", True)
OPEN = ("none", "sent", True)
#: The hold admission gave, then the hold, the send and the connector after preparation.
#: "asks": Discord's messages and wakes, which ask for the person's standing at admission.
#: "does not ask": the callers of `admit` that pass no `standing` (routines, the setup wizard,
#: direct messages, evals).
IN_A_MARKED_ROOM = {
    ("asks", "no role from the start"): ("client", HELD),
    ("asks", "marked while preparing"): ("client", HELD),
    ("asks", "role lost while preparing"): ("none", HELD),
    ("asks", "role lost before the send"): ("none", STOPPED),
    ("does not ask", "no role from the start"): ("none", HELD),
    ("does not ask", "marked while preparing"): ("none", HELD),
    ("does not ask", "role lost while preparing"): ("none", HELD),
    ("does not ask", "role lost before the send"): ("none", STOPPED),
    ("asks", "keeps the role"): ("none", OPEN),
}
IN_AN_UNMARKED_ROOM = {
    ("asks", "no role from the start"): ("client", ("client", "sent", True)),
    ("asks", "marked while preparing"): ("client", ("client", "sent", True)),
    ("asks", "role lost while preparing"): ("none", OPEN),
    ("asks", "role lost before the send"): ("none", OPEN),
    ("does not ask", "no role from the start"): ("none", OPEN),
    ("does not ask", "marked while preparing"): ("none", OPEN),
    ("does not ask", "role lost while preparing"): ("none", OPEN),
    ("does not ask", "role lost before the send"): ("none", OPEN),
}
CASES = [
    *((place, *case, *want) for place in PLACES for case, want in IN_A_MARKED_ROOM.items()),
    *((UNMARKED, *case, *want) for case, want in IN_AN_UNMARKED_ROOM.items()),
]


class _Roles:
    """The person's roles, asked of the platform each time."""

    ids: tuple[str, ...] = (INTERNAL,)

    async def resolve(self, *_: object, require_fresh: bool = False) -> Membership:
        return Membership(is_member=True, role_ids=self.ids)


def _hold(admission: Admission) -> str:
    return "none" if admission.hold is None else "client" if admission.hold.client else "shared"


@pytest.mark.parametrize(("place", "entry", "change", "admitted_hold", "prepared_turn"), CASES)
async def test_a_person_without_an_internal_role_is_held_in_every_part_of_a_team_room(
    db_session_factory: Sessions,
    place: str,
    entry: str,
    change: str,
    admitted_hold: str,
    prepared_turn: tuple[str, str, bool],
) -> None:
    public, own = (True, TEAM) if place == UNMARKED else PLACES[place]

    async def facts(*, marked: bool) -> None:
        rooms = {ROOM: MARKED if marked and place != UNMARKED else TEAM}
        if own is not None:
            rooms[THREAD] = TEAM if own is MARKED and not marked else own
        await _facts(db_session_factory, case.person, rooms)

    async with _case(db_session_factory, "claude") as case:
        case.server = LISTED.model_copy(update={"channel_scoped": False})
        tenant_id, roles = case.person.tenant_id, _Roles()
        await _switch(db_session_factory, case.person, "audience_hold", "on")
        policy = TenantAccessPolicy(internal_role_ids=(INTERNAL,))
        async with db_session_factory.begin() as db:
            tenant = await get_tenant(db, tenant_id)
            assert tenant is not None
            await make_tenant_config(
                db, tenant=tenant, agent_name=AGENT, environment_name="default"
            )
            await make_ledger_entry(db, tenant=tenant, delta_usd=Decimal("10"))
            await set_access_policy(db, tenant_id=tenant_id, policy=policy)
        address = {"type": "url", "name": KEY, "url": relay_url(PUBLIC, case.server.name)}
        router = resolved_agent_env_router(
            ma_agent(id="agent_a", name=AGENT, tenant_id=tenant_id, mcp_servers=[address]),
            ma_environment(id="env_1", name="default", tenant_id=tenant_id),
        )
        deps = replace(
            plain_turn_deps(
                build_fake_anthropic(router.dispatch),
                db_session_factory,
                resolver_cache=ResolverCache(),
            ),
            public_url=PUBLIC,
            relay_unscoped=frozenset({case.server.name}),
            membership_resolver=roles,
        )
        if change in ("no role from the start", "marked while preparing"):
            roles.ids = ()
        await facts(marked=change != "marked while preparing")
        admitted = await admit(
            deps,
            event_role_ids=None,
            origin="chat",
            tenant_id=tenant_id,
            requester_org=RequesterOrg.HOST,
            standing=StandingRequest() if entry == "asks" else None,
            platform="discord",
            external_user_id="user-1",
            channel_id=ROOM,
            thread_id=ROOM if place == "room itself" else THREAD,
            role=Role.USER,
            now=dt.datetime.now(dt.UTC),
            public_thread=public,
        )
        assert _hold(admitted) == admitted_hold
        if change == "marked while preparing":
            await facts(marked=True)
        elif change == "role lost while preparing":
            roles.ids = ()
        prepared = await reauthorize(deps, admitted)
        if change == "role lost before the send":
            roles.ids = ()
        try:
            await decide_before_send(deps, prepared)()
            send = "sent"
        except SessionBusyError:
            send = "stopped"
        await _sql(case, "DELETE FROM turn_origins")
        case.credential, _ = await _turn(
            db_session_factory, case.person, "claude", hold=prepared.hold
        )
        reached = await case.ask()
        assert (_hold(prepared), send, reached) == prepared_turn
        assert case.refusals() == (set() if reached else {"held_session"})
