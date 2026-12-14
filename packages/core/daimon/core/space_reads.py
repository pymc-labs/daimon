"""Reads by place: the one home of every read of keys, tool rules and grants.

Each read is given the workspace's `spaces` switch as its caller already holds it
(`Switch`): from the turn's feature snapshot, or read once for a request or job that has
none, so a read below On asks the database nothing it did not ask before. Off and Report
only, it reads exactly what it read before Spaces: the running agent's rows. A switch
whose value Daimon does not have is not Off: a tool rule keeps today's answer, and a key
read reaches no shared key (`key_mode`). On, it reads what the caller's place reaches
(`space_access`), and the agent that runs is not an input. The caller says where it is
with a `PlaceFor`, built only from a verified `daimon.core.call_place.CallPlace`; it is
asked only when the switch is On.

On, a place that cannot be established (no proven place, or a Spaces decision that is
unknown, failed or opened no Space) is `Unplaced`, never an empty place. The two kinds of
read take it apart: a tool rule is a restriction, so it reads the strictest rule any Space
or room of the workspace holds for the tool; a key opens access, so it reads none.

`tests/test_space_reads.py` finds every old read in the code and fails on one outside
this module that has no listed reason, checks that both reads agree on the same rows, and
that no restriction a read by agent finds is lost at On.

Tool rules:

- `rule_reader`: the rule one call is decided by (`turn.approvals.agent_rule_lookup`).
- `rule_tools`: the Daimon tools a session pauses on before any call names its place.
  On, the rules of every Space in the workspace, as Off reads every room's.
- `own_tool_denies` and `own_tool_gated`: the MCP server's backstop on Daimon's own tools
  (`adapters.mcp.middleware.tool_rule_backstop`).

Keys read as `key_mode` says: by place On, by agent Off, and none with no value for the
switch. The `.env` keys: `env_rows`, the file a session mounts, and `env_file`, one key of it.
"""

from __future__ import annotations

import hashlib
import uuid
from collections.abc import Awaitable, Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, Literal, Protocol

import structlog
from daimon.core import space_access
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.stores import (
    agent_files,
    agent_mcp_credentials,
    agent_tool_rules,
    key_targets,
)
from daimon.core.stores.domain import AgentFileRow, AgentMcpCredentialRow
from daimon.core.tool_safety import ResolvedAgentToolRule
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from cryptography.fernet import MultiFernet
    from daimon.core.agent_mcp_credentials import ResolvedMcpCredential
    from daimon.core.call_place import CallPlace
    from daimon.core.config import Settings
    from daimon.core.features.snapshot import FeatureSnapshot
    from daimon.core.long_job_models import LongJob
    from daimon.core.mcp_oauth.connector_tokens import HttpFactory
    from daimon.core.stores.domain import ConnectorTokenRow, TurnOriginRow, WatchRow
    from daimon.core.stores.workflow_runs import RunRow
    from daimon.core.turn.admission import Admission

log = structlog.get_logger(__name__)

# The places and the turn record are imported where they are read: the place module
# imports the turn path, which reads its rules through here.

type PlaceFor = Callable[[], Awaitable[CallPlace]]
"""Where a read is and for whom, asked only when the workspace reads by place."""


# ---- The switch -------------------------------------------------------------------------------


class Switch:
    """The workspace's `spaces` switch, as the caller holds it: only On reads by place.

    `of` takes it from a feature snapshot already resolved (a turn's `Admission.features`),
    and asks nothing. `read` is for a request or job with no snapshot: it resolves one the
    first time a read asks, and never again. A switch whose value Daimon does not have (a
    read that failed, no snapshot, a snapshot without the switch, a workspace not found) is
    not `on`, and is logged once; `state` tells it apart from one confirmed Off. With no
    value, a key read opens nothing more than Off does, and a rule read adds every ask and
    deny any Space holds to the agent's own rules (`rule_reader`). A cold cache and a
    workspace with no stored value are not missing values: they resolve to the registry's
    default, Off."""

    __slots__ = ("_on", "_read", "_unreadable")

    def __init__(
        self, on: bool | None, read: Callable[[], Awaitable[bool | None]] | None = None
    ) -> None:
        """`on` True or False is a value read; None with `read` resolves it when asked, and
        None alone is a value Daimon does not have (`unknown`)."""
        self._on = on
        self._read = read
        self._unreadable = on is None and read is None

    @classmethod
    def unknown(cls, why: str) -> Switch:
        """A switch whose value Daimon does not have, and why: not On, and not Off either."""
        log.warning("space_reads.switch_unknown", why=why)
        return cls(None)

    @classmethod
    def of(cls, features: FeatureSnapshot | None) -> Switch:
        """From a resolved snapshot. None (a hand-built admission), and a snapshot without
        the switch (resolved by a release before it), hold no value: `unknown`."""
        if features is None:
            return cls.unknown("no feature snapshot")
        found = features.features.get("spaces")
        if found is None:
            return cls.unknown(f"a {features.place.platform} snapshot without the switch")
        return cls(found.value == "on")

    @classmethod
    def read(
        cls,
        sessions: async_sessionmaker[AsyncSession],
        settings: Settings | None,
        *,
        tenant_id: uuid.UUID,
        platform: str | None,
    ) -> Switch:
        """Resolved once, when a read first asks: for a request or job with no snapshot.
        With no `platform`, the workspace's own."""

        async def resolve() -> bool | None:
            from daimon.core.features.snapshot import FeaturePlace, resolve_features
            from daimon.core.stores.tenants import get_tenant

            try:
                where = platform
                if where is None:
                    async with sessions() as session:
                        tenant = await get_tenant(session, tenant_id)
                    if tenant is None:
                        log.warning("space_reads.switch_unknown", why="no such workspace")
                        return None
                    where = tenant.platform
                features = await resolve_features(
                    sessions, settings, FeaturePlace(tenant_id, where), keys=("spaces",)
                )
            except Exception:  # named boundary: an unreadable switch keeps today's read
                log.warning("space_reads.switch_read_failed", exc_info=True)
                return None
            return await cls.of(features).value()

        return cls(None, resolve)

    async def on(self) -> bool:
        """On. A switch that cannot be read is not On."""
        return await self.state() == "on"

    async def value(self) -> bool | None:
        """True On, False confirmed Off, None a value Daimon does not have."""
        state = await self.state()
        return None if state == "unreadable" else state == "on"

    async def state(self) -> Literal["on", "off", "unreadable"]:
        """On, confirmed Off (Report only included), or no value (`unknown`, a read that
        failed): for a reader that must not take a missing value for Off
        (`daimon.core.signed_room.spaces_room`)."""
        if self._on is None and self._read is not None:
            found = await self._read()
            self._read = None
            self._on, self._unreadable = found is True, found is None
        if self._unreadable:
            return "unreadable"
        return "on" if self._on else "off"


# ---- Places -----------------------------------------------------------------------------------


def at(place: CallPlace) -> PlaceFor:
    """A place the caller already holds."""

    async def place_for() -> CallPlace:
        return place

    return place_for


def nowhere(tenant_id: uuid.UUID, why: str) -> PlaceFor:
    """A read with no place Daimon can prove, and why: it reads as `CallPlace.unknown`,
    which opens no room and no Space a workspace names."""
    from daimon.core.call_place import CallPlace

    if not why:
        raise ValueError("say why this read has no place")
    return at(CallPlace.unknown(tenant_id))


def current_turn(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    platform: str,
    held: str | None,
) -> PlaceFor:
    """The place of the turn now running (`turn_origin.current_origin_id`), from the turn
    record Daimon wrote for it, for the person who asked. Captured when called, so a read
    later in the turn sees the same turn; with no live record it is unknown."""
    from daimon.core.turn_origin import current_origin_id

    origin_id = current_origin_id.get()

    async def place_for() -> CallPlace:
        from daimon.core.call_place import CallPlace
        from daimon.core.stores.turn_origins import get_live_origin

        if origin_id is None:
            return CallPlace.unknown(tenant_id, platform, held=held)
        async with sessions() as session:
            origin = await get_live_origin(
                session,
                origin_id=origin_id,
                tenant_id=tenant_id,
                platform=platform,
                now=datetime.now(UTC),
            )
        if origin is None:
            return CallPlace.unknown(tenant_id, platform, held=held)
        return await of_origin(origin, held=held)()

    return place_for


def admitted_turn(
    admission: Admission, *, tenant_id: uuid.UUID, platform: str, thread_id: str | None
) -> PlaceFor:
    """The place of a chat turn whose turn record is not written yet, as it was admitted:
    the one its record will hold (`call_place.of_admitted`), for the person who asked. A
    session is bound before the record exists. With no admission facts it is unknown."""
    from daimon.core.call_place import CallPlace, TurnIds, of_admitted

    grant, hold = admission.grant, admission.hold
    held = hold.channel_id if hold is not None else None
    if grant is None:
        return at(CallPlace.unknown(tenant_id, platform, held=held))
    ids = TurnIds(tenant_id, platform, grant.channel_id, thread_id or grant.channel_id)
    return at(
        of_admitted(ids, person=admission.account_id, public_thread=grant.public_thread, held=held)
    )


def of_origin(origin: TurnOriginRow, *, held: str | None) -> PlaceFor:
    """The place of a turn from the record Daimon wrote for it, for the person who asked."""
    from daimon.core.call_place import of_turn

    return at(of_turn(origin, person=origin.account_id, asker_user_id=None, held=held))


def of_watch(watch: WatchRow) -> PlaceFor:
    """A watch's poll: where it reports (its thread, or its owner's DM), for its owner."""
    return speaking_in(
        watch.tenant_id,
        platform=watch.platform,
        room=watch.parent_channel_id,
        thread=watch.thread_id,
        dm=watch.delivery == "dm",
        owner=watch.owner_account_id,
    )


def speaking_in(
    tenant_id: uuid.UUID,
    *,
    platform: str,
    room: str,
    thread: str | None,
    dm: bool,
    owner: uuid.UUID | None,
) -> PlaceFor:
    """Where a watch reports, saved or about to be (its thread, or its owner's DM), for its
    owner: the place of its every poll (`of_watch`). Also where a person asks what answers
    here (`here_card.load_here_card`): the room, thread or DM they asked in, for them."""
    from daimon.core.call_place import of_run

    room_id = space_access.normalize_channel_id(room)
    thread_id = space_access.normalize_channel_id(thread)
    thread_id = None if dm or thread_id == room_id else thread_id
    return at(
        of_run(
            tenant_id,
            platform=platform,
            kind="dm" if dm else "thread" if thread_id else "channel",
            person=owner,
            room=None if dm else room_id,
            thread=thread_id,
        )
    )


def speaking_as(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    platform: str,
    user_id: str | None,
    room: str,
    thread: str | None,
    dm: bool,
) -> PlaceFor:
    """`speaking_in` for a person known by their user id on `platform` (a setup panel's
    reader): their account is looked up only when a read asks for the place, so a panel
    below On asks the database nothing it did not ask before."""

    async def place() -> CallPlace:
        from daimon.core.stores.identity import find_platform_principal

        owner: uuid.UUID | None = None
        if user_id:
            async with sessions() as session:
                found = await find_platform_principal(
                    session, tenant_id=tenant_id, platform=platform, external_id=user_id
                )
            owner = found.account_id if found is not None else None
        return await speaking_in(
            tenant_id, platform=platform, room=room, thread=thread, dm=dm, owner=owner
        )()

    return place


def run_in(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    room: str,
    person: uuid.UUID | None,
    platform: str | None = None,
    thread: str | None = None,
) -> PlaceFor:
    """An unattended run in `room`, or its `thread` (a workflow step, an operator's run, a
    move's checkpoint), for `person` when it runs as someone. With no `platform`, the
    workspace's own, read only when the place is asked."""
    from daimon.core.call_place import CallPlace, of_run
    from daimon.core.stores.tenants import get_tenant

    async def place_for() -> CallPlace:
        where = platform
        if where is None:
            async with sessions() as session:
                tenant = await get_tenant(session, tenant_id)
            if tenant is None:
                return CallPlace.unknown(tenant_id)
            where = tenant.platform
        kind = "thread" if thread is not None and thread != room else "channel"
        return of_run(
            tenant_id,
            platform=where,
            kind=kind,
            person=person,
            room=room,
            thread=thread if kind == "thread" else None,
        )

    return place_for


def workflow_home(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    *,
    room: str | None,
    person: uuid.UUID | None,
) -> PlaceFor:
    """A workflow's run, step or check at `room` (its run's room, else its home), for
    `person` when it runs as someone; a workflow with no room is in no place."""
    if room is None:
        return nowhere(tenant_id, "a workflow with no room")
    return run_in(sessions, tenant_id, room=room, person=person)


def of_workflow(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    workflow_id: uuid.UUID,
    *,
    run_as: uuid.UUID | Literal["publisher"] | None,
) -> PlaceFor:
    """A workflow's trigger poll, which has no run yet, at its home (its live version's,
    else the workflow's, as `workflows.gate.home_features` reads it): as `run_as`, or as
    the run it starts runs, its live version's publisher. A running workflow's wait is
    placed by its run (`of_workflow_run`). Read only when the place is asked."""
    from daimon.core.call_place import CallPlace
    from daimon.core.stores.workflows import get_version, get_workflow
    from daimon.core.workflows.spec import parse_spec

    async def place_for() -> CallPlace:
        async with sessions() as session:
            found = await get_workflow(session, tenant_id=tenant_id, workflow_id=workflow_id)
            live = (
                None
                if found is None or found.live_version is None
                else await get_version(
                    session,
                    tenant_id=tenant_id,
                    workflow_id=workflow_id,
                    number=found.live_version,
                )
            )
        if found is None:
            return CallPlace.unknown(tenant_id)
        home = parse_spec(live.spec).home if live is not None else None
        room = home.channel if home is not None else found.home_channel_id
        person = (
            (live.published_by_account_id if live is not None else None)
            if run_as == "publisher"
            else run_as
        )
        return await workflow_home(sessions, tenant_id, room=room, person=person)()

    return place_for


def of_workflow_run(sessions: async_sessionmaker[AsyncSession], run: RunRow) -> PlaceFor:
    """A step of a running workflow that has no turn (a poll wait): the room the run started
    in, else the home of the version the run is pinned to, for the person it runs as. Only
    what the run itself fixed places it, so a version published while it waits never moves
    it: with neither, the place is unknown and reaches no shared key, never the workflow's
    current home, which a publish rewrites. Read only when the place is asked."""
    from daimon.core.workflows.runs import spec_of

    async def place_for() -> CallPlace:
        from daimon.core.call_place import CallPlace

        started = (run.origin or {}).get("channel")
        room = str(started) if started else None
        if room is None:
            try:
                async with sessions() as session:
                    spec = await spec_of(session, run)
            except LookupError:  # the pinned version is gone: nothing the run fixed is left
                return CallPlace.unknown(run.tenant_id)
            if spec.home is None:
                return CallPlace.unknown(run.tenant_id)
            room = spec.home.channel
        return await workflow_home(
            sessions, run.tenant_id, room=room, person=run.run_as_account_id
        )()

    return place_for


#: The platforms an unattended run has a row for in `spaces.PATHS` (`call_place.of_run`).
_RUN_PLATFORMS = frozenset({"discord", "slack", "teams"})


def of_long_job(job: LongJob) -> PlaceFor:
    """A long job runs where the turn that started it was (its own record of that turn's
    room and thread), for the person who started it. A DM is that person's own place; a
    group chat, or a platform with no unattended run, is a place Daimon cannot prove."""
    from daimon.core.call_place import CallPlace, of_run
    from daimon.core.turn_origin import origin_place

    kind = origin_place(job)
    if job.platform not in _RUN_PLATFORMS or kind not in ("dm", "channel"):
        return at(CallPlace.unknown(job.tenant_id, job.platform))
    thread = job.thread_id if job.thread_id != job.parent_channel_id else None
    return at(
        of_run(
            job.tenant_id,
            platform=job.platform,
            kind="dm" if kind == "dm" else "thread" if thread else "channel",
            person=job.owner_account_id,
            room=job.parent_channel_id,
            thread=None if kind == "dm" else thread,
        )
    )


async def routine_fire(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    routine_id: uuid.UUID,
    execution_id: uuid.UUID,
    platform: str | None,
    held: str | None = None,
) -> CallPlace:
    """A routine's fire, for the owner and destination it started with while it is live,
    on every path that runs one (the MCP server's routine credential, the scheduler's run).
    An edit since it began (another owner, room, prompt or agent) places it nowhere."""
    from daimon.core.call_place import CallPlace, of_routine
    from daimon.core.routine_approval import revision_now
    from daimon.core.stores.identity import find_platform_principal
    from daimon.core.stores.lead_intake import fire_revision
    from daimon.core.stores.routines import get_routine
    from daimon.core.stores.tenants import get_tenant

    unknown = CallPlace.unknown(tenant_id, platform or "", held=held)
    started = await fire_revision(session, tenant_id, routine_id, execution_id)
    row = await get_routine(session, routine_id, tenant_id=tenant_id)
    if started is None or row is None or await revision_now(session, row) != started:
        return unknown
    if platform is None:
        tenant = await get_tenant(session, tenant_id)
        platform = tenant.platform if tenant is not None else None
    if platform is None:
        return unknown
    owner = (
        await find_platform_principal(
            session, tenant_id=tenant_id, platform=platform, external_id=row.created_by_user_id
        )
        if row.created_by_user_id
        else None
    )
    return of_routine(row, platform=platform, owner=owner.account_id if owner else None, held=held)


@dataclass(frozen=True)
class Unplaced:
    """On, a read whose place Daimon could not establish, and why: no proven place, or a
    Spaces decision that is unknown, failed or opened no Space. Never an empty place: a
    tool rule reads the strictest rule the workspace holds anywhere (a restriction holds),
    and a key reads none (access does not open)."""

    why: str


async def access_at(
    sessions: async_sessionmaker[AsyncSession], place: PlaceFor
) -> space_access.Access | Unplaced:
    """What the place reaches, with the Spaces decision made for it, or `Unplaced`. Asked only
    with the switch On, so the Spaces are read as On."""
    from daimon.core.place_audience import decide_place

    try:
        call = await place()
        if not call.known:
            return Unplaced("a place Daimon cannot prove")
        decision = await decide_place(sessions, call)
    except Exception:  # named boundary: a decision that fails establishes no place
        log.warning("space_reads.decision_failed", exc_info=True)
        return Unplaced("the Spaces decision failed")
    if not decision.spaces:
        return Unplaced(decision.reason or "the Spaces decision opened no Space")
    async with sessions() as session:
        return await space_access.resolve_place(
            session, space_access.Place.of(call, decision), on=True
        )


# ---- Tool rules -------------------------------------------------------------------------------


class PlacelessRule(ResolvedAgentToolRule):
    """A rule read for a call whose place Daimon could not establish (`Unplaced`): the
    strictest the workspace holds for the tool anywhere. A refusal it causes says so, and
    how to resolve it (`turn.approvals.refusal_message`), since the call's own room or
    agent rules may not be what refused it."""


class SwitchUnreadRule(ResolvedAgentToolRule):
    """A restriction read while Daimon had no value for the workspace's Spaces switch: an
    ask or deny some Space holds for the tool, stricter than the agent's own rule. A refusal
    it causes says Daimon couldn't check the workspace's settings, and what to do
    (`turn.approvals.SWITCH_UNREAD_WHAT`), not that the place was unknown."""


class Denials(list[str]):
    """The tool keys a deny refuses, whether that deny came from a place Daimon could not
    establish (`placeless`, as `PlacelessRule`), and which keys a Space's deny refuses only
    because the switch had no value (`switch_unread`, as `SwitchUnreadRule`)."""

    def __init__(
        self,
        keys: Sequence[str] = (),
        *,
        placeless: bool = False,
        switch_unread: Collection[str] = (),
    ) -> None:
        super().__init__(keys)
        self.placeless = placeless
        self.switch_unread = frozenset(switch_unread)


class RuleRead(Protocol):
    """One tool's rule for one server; `channel_id` is the room whose own rules join (None
    for none). On, the room is the place's, and `channel_id` says only whether it joins."""

    async def __call__(
        self, tool_key: str, server_url: str, channel_id: str | None
    ) -> ResolvedAgentToolRule | None: ...


async def _rules_at(
    sessions: async_sessionmaker[AsyncSession],
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    place: PlaceFor,
) -> Callable[[str, str, bool], ResolvedAgentToolRule | None]:
    """On: one tool's rule at `place`, `(tool key, server, room rules join)`. A place not
    established reads the strictest rule the workspace holds anywhere."""
    found = await access_at(sessions, place)
    if isinstance(found, Unplaced):
        log.info("space_reads.rules_unplaced", why=found.why)
        rows = await space_access.workspace_rules(session, tenant_id, on=True)

        def strictest(key: str, url: str, _rooms: bool) -> ResolvedAgentToolRule | None:
            rule = space_access.strictest_anywhere(rows, tool_key=key, server_url=url)
            return None if rule is None else PlacelessRule(rule=rule.rule, scope=rule.scope)

        return strictest
    return lambda key, url, rooms: space_access.rule_for(found, key, url, room_rules=rooms)


_RANK: Final = {"allow": 0, "ask": 1, "deny": 2}


async def _restrictions_anywhere(
    session: AsyncSession, tenant_id: uuid.UUID
) -> Callable[[str, str], SwitchUnreadRule | None]:
    """With a switch that has no value: one tool's strictest ask or deny any Space or room
    of the workspace holds, read as On (`space_access.workspace_rules`) whatever value is
    stored, so Space rules prepared before Spaces is On take part. Never an allow: a
    Space's allow is not a restriction, and no stored rule means the normal policy, which
    may still ask or refuse. One read, for every lookup after it."""
    rows = await space_access.workspace_rules(session, tenant_id, on=True)

    def restriction(key: str, url: str) -> SwitchUnreadRule | None:
        found = space_access.strictest_restriction(rows, tool_key=key, server_url=url)
        return None if found is None else SwitchUnreadRule(rule=found.rule, scope=found.scope)

    return restriction


def _stricter(
    own: ResolvedAgentToolRule | None, restriction: SwitchUnreadRule | None
) -> ResolvedAgentToolRule | None:
    """With a switch that has no value: the agent's own rule, today's answer, unless a
    Space's restriction is stricter. A tie, and any rule when no Space restricts the tool,
    keep the agent's own, so nothing is ever allowed that today's read would not allow."""
    if restriction is None or (own is not None and _RANK[own.rule] >= _RANK[restriction.rule]):
        return own
    return restriction


async def rule_reader(
    sessions: async_sessionmaker[AsyncSession],
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: str,
    switch: Switch,
    place: PlaceFor,
) -> RuleRead:
    """How one call's rules are read: by `agent_id` (its Managed Agents id) below On, at
    `place` On, the place read once for all of the call's lookups. With a switch that
    cannot be read, the stricter of the agent's rule and any Space's (`_stricter`)."""
    state = await switch.state()
    if state != "on":

        async def by_agent(
            tool_key: str, server_url: str, channel_id: str | None
        ) -> ResolvedAgentToolRule | None:
            return await agent_tool_rules.get_for_call(
                session,
                tenant_id=tenant_id,
                agent_id=agent_id,
                tool_key=tool_key,
                server_url=server_url,
                channel_id=channel_id,
            )

        if state == "off":
            return by_agent
        restrictions = await _restrictions_anywhere(session, tenant_id)

        async def held(
            tool_key: str, server_url: str, channel_id: str | None
        ) -> ResolvedAgentToolRule | None:
            own = await by_agent(tool_key, server_url, channel_id)
            return _stricter(own, restrictions(tool_key, server_url))

        return held
    rule = await _rules_at(sessions, session, tenant_id=tenant_id, place=place)

    async def by_place(
        tool_key: str, server_url: str, channel_id: str | None
    ) -> ResolvedAgentToolRule | None:
        return rule(tool_key, server_url, channel_id is not None)

    return by_place


async def rule_tools(
    session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: str, switch: Switch
) -> frozenset[str]:
    """The Daimon tools a session pauses on (`agent_tool_rules.daimon_rule_tools`): the
    agent's ask and deny rules in any room below On, every Space's in the workspace On.
    The rule that fits the call decides it when the call comes. With a switch that cannot
    be read, both: the session pauses wherever either would."""
    state = await switch.state()
    own = (
        await agent_tool_rules.daimon_rule_tools(session, tenant_id=tenant_id, agent_id=agent_id)
        if state != "on"
        else frozenset[str]()
    )
    if state == "off":
        return own
    rows = await space_access.workspace_rules(session, tenant_id, on=True)
    return own | agent_tool_rules.daimon_rule_names(
        (r.tool_key, r.rule, r.channel_id) for r in space_access.current_rules(rows)
    )


async def own_tool_denies(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    chat_agent_id: uuid.UUID,
    public_url: str,
    tool_keys: Sequence[str],
    wildcard_key: str,
    switch: Switch,
    place: PlaceFor,
) -> Denials:
    """Which of `tool_keys` a deny refuses for the calling chat credential, in the order
    the rules were read. Below On: the agent-wide denies of the agent `chat_agent_id` is
    derived from, on Daimon's own server at `public_url`. On: the denies at `place`; a
    room's own deny holds except on `wildcard_key`, which holds workspace-wide. With a
    switch that cannot be read, the agent's denies and any deny a Space holds anywhere."""
    async with sessions() as session:
        state = await switch.state()
        if state != "on":
            rows = await agent_tool_rules.deny_rules_for_trusted_tool(
                session, tenant_id=tenant_id, tool_keys=tool_keys
            )
            own = Denials(
                [
                    row.tool_key
                    for row in rows
                    if same_mcp_url(row.server_url, public_url)
                    and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id)
                    == chat_agent_id
                ]
            )
            if state == "off":
                return own
            restrictions = await _restrictions_anywhere(session, tenant_id)
            more = [
                key
                for key in tool_keys
                if key not in own
                and (found := restrictions(key, public_url)) is not None
                and found.rule == "deny"
            ]
            return Denials([*own, *more], switch_unread=more)
        rule = await _rules_at(sessions, session, tenant_id=tenant_id, place=place)
    found = {key: rule(key, public_url, key != wildcard_key) for key in tool_keys}
    denied = [key for key, at_place in found.items() if at_place and at_place.rule == "deny"]
    return Denials(denied, placeless=any(isinstance(found[key], PlacelessRule) for key in denied))


async def own_tool_gated(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    chat_agent_id: uuid.UUID,
    public_url: str,
    tool_keys: Sequence[str],
    switch: Switch,
    place: PlaceFor,
) -> bool:
    """Whether an ask rule, or a room's deny, holds on any of `tool_keys` for the calling
    chat credential: such a call goes to the host call gate. Below On: the agent's rows.
    On: the rules at `place`. With a switch that cannot be read, the agent's rows or an
    ask or deny any Space holds anywhere."""
    async with sessions() as session:
        state = await switch.state()
        if state != "on":
            rows = [
                row
                for key in tool_keys
                for row in await agent_tool_rules.gate_rules_for_trusted_tool(
                    session, tenant_id=tenant_id, tool_key=key
                )
            ]
            own = any(
                same_mcp_url(row.server_url, public_url)
                and derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=row.agent_id)
                == chat_agent_id
                for row in rows
            )
            if state == "off" or own:
                return own
            restrictions = await _restrictions_anywhere(session, tenant_id)
            return any(restrictions(key, public_url) is not None for key in tool_keys)
        rule = await _rules_at(sessions, session, tenant_id=tenant_id, place=place)
    return any(
        (found := rule(key, public_url, True)) is not None and found.rule in ("ask", "deny")
        for key in tool_keys
    )


# ---- Tool servers' keys -----------------------------------------------------------------------


KeyMode = Literal["by agent", "by place", "none"]
"""How a key read answers: today's read by agent, the read by place, or no shared key."""


async def key_mode(switch: Switch) -> KeyMode:
    """How a key read answers: by place On, today's read by agent Off or Report only, and no
    shared key for a switch whose value Daimon does not have (`Switch.state`).

    The one place a key read meets the switch. A missing value is never read as Off: the
    read by agent would hand out the agent's keys wherever the call is, keys the place may
    not reach at On. A caller that ends a call for want of a key says why with
    `unknown_key_text`; an unattended run raises `KeysUnknown` and tries again later."""
    state = await switch.state()
    if state == "unreadable":
        return "none"
    return "by place" if state == "on" else "by agent"


def unknown_key_text(name: str) -> str:
    """What the agent is told of a call held back because the switch had no value, `name`
    being what was held (a tool server, or its tool as `server/tool`): the one wording for
    an unreadable switch, a held tool rule's too (`turn.approvals.switch_unread_refusal`).
    A workflow step shows a person `SWITCH_UNREAD_WHAT` and `SWITCH_UNREAD_STEP` itself."""
    from daimon.core.turn.approvals import switch_unread_refusal

    return switch_unread_refusal(name)


class KeysUnknown(ValueError):
    """A call needs a tool server's key and the switch had no value (`key_mode` "none"):
    its text is `unknown_key_text`. A tool shows it; an unattended run keeps its schedule
    and tries again, as for any feature it could not read."""

    def __init__(self, name: str) -> None:
        super().__init__(unknown_key_text(name))


class KeysMoved(Exception):
    """A session continued without being composed again (a workflow step on its lane's
    session, an agent chat, an operator's run) whose place now reaches other keys than it
    was made with (`KeyReach.key`). It is refused before anything is sent: the session's
    vault can't change, and it must never run with keys the place no longer reaches."""

    def __init__(self) -> None:
        super().__init__(
            "The keys this place can use changed since this conversation started, so it "
            "can't go on with the old ones. Start it again to use them as they are now."
        )


class KeysNotRefreshed(KeysMoved):
    """A session continued without being composed again whose mounted vault of keys can't
    be filled again before it sends (`agent_mcp_credentials.mirror_continued_session`): it
    might still hold a key removed since, so it is refused, as `KeysMoved` is."""

    def __init__(self) -> None:
        Exception.__init__(
            self,
            "The keys this conversation holds can't be brought up to date here, so it can't "
            "go on with the old ones. Start it again to use them as they are now.",
        )


def _row_of(version: str) -> uuid.UUID | None:
    """The row a key's version names (`stores.spaces.KeyRow.version`)."""
    row, at, _ = version.removeprefix("oauth:").partition("@")
    try:
        return uuid.UUID(row) if at else None
    except ValueError:
        return None


async def _shared_at(
    sessions: async_sessionmaker[AsyncSession], place: PlaceFor
) -> tuple[space_access.Credential, ...]:
    """On: the saved shared key `place` reaches for each tool server, in the order
    `space_access.resolve_credentials` ranks them (a Space in reach first), never a
    person's own sign-in or an integration's key. A place not established reaches none.

    Decided over every shared credential, a sign-in for everyone included, as the relay
    decides (`server_token`); only then narrowed to saved keys. A server whose shared
    credential here is a sign-in, or whose shared credentials collide, has no saved key."""
    found = await access_at(sessions, place)
    if isinstance(found, Unplaced):
        log.info("space_reads.keys_unplaced", why=found.why)
        return ()
    return _shared_of(found)


def _shared_of(found: space_access.Access) -> tuple[space_access.Credential, ...]:
    """`_shared_at` for a place already resolved."""
    keys = [k for k in found.rows.keys if not key_targets.is_integration_target(k.server_url)]
    shared = space_access.resolve_credentials(
        replace(found.place, hide_personal=True), found.spaces, keys=keys, sign_ins=()
    )
    return tuple(k for k in shared.values() if not k.version.startswith("oauth:"))


def _resolved(
    found: space_access.Access, *, hide_personal: bool
) -> dict[str, space_access.Credential]:
    """Per tool server, the one credential a call at a resolved place uses, the person's own
    sign-ins included unless others read the answer (`hide_personal`): what the relay sends
    (`server_token`) and what a session's vault holds (`key_reach`), read by one rule."""
    tool_servers = [
        k for k in found.rows.keys if not key_targets.is_integration_target(k.server_url)
    ]
    sign_ins = [
        k for k in found.rows.sign_ins if not key_targets.is_integration_target(k.server_url)
    ]
    return space_access.resolve_credentials(
        replace(found.place, hide_personal=True) if hide_personal else found.place,
        found.spaces,
        keys=tool_servers,
        sign_ins=sign_ins,
    )


async def _key_rows(
    sessions: async_sessionmaker[AsyncSession],
    tenant_id: uuid.UUID,
    versions: Sequence[str],
) -> tuple[AgentMcpCredentialRow, ...]:
    ids = [row for row in map(_row_of, versions) if row is not None]
    async with sessions() as session:
        return await agent_mcp_credentials.list_credentials_by_id(
            session, tenant_id=tenant_id, ids=ids
        )


def _opened(fernet: MultiFernet, rows: Sequence[AgentMcpCredentialRow]) -> tuple[Any, ...]:
    from daimon.core.agent_mcp_credentials import ResolvedMcpCredential
    from daimon.core.github_credentials import decrypt_token

    return tuple(
        ResolvedMcpCredential(
            mcp_server_url=row.mcp_server_url,
            token=decrypt_token(fernet, row.encrypted_token),
            version=row.updated_at.isoformat(),
            row=row.id,
        )
        for row in rows
    )


async def shared_key_rows(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    switch: Switch,
    place: PlaceFor,
) -> tuple[AgentMcpCredentialRow, ...]:
    """The saved shared keys of tool servers a call may use, still encrypted: below On the
    agent's (`agent_id`, its derived key), On the ones `place` reaches, one per server."""
    mode = await key_mode(switch)
    if mode == "none":
        return ()
    if mode == "by agent":
        async with sessions() as session:
            return await agent_mcp_credentials.list_credentials(
                session, tenant_id=tenant_id, agent_id=agent_id
            )
    return await _key_rows(
        sessions, tenant_id, [k.version for k in await _shared_at(sessions, place)]
    )


async def shared_key_urls(
    session: AsyncSession,
    sessions: async_sessionmaker[AsyncSession] | None,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    switch: Switch,
    place: PlaceFor,
) -> frozenset[str]:
    """The tool servers with a shared key a call may use, never a key itself: below On the
    agent's, read in `session`; On the ones `place` reaches, which needs `sessions`; none
    for a switch with no value."""
    mode = await key_mode(switch)
    if mode == "none" or (mode == "by place" and sessions is None):
        return frozenset()
    if mode == "by agent" or sessions is None:
        rows = await agent_mcp_credentials.list_credentials(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        return frozenset(row.mcp_server_url for row in rows)
    return frozenset(k.server_url for k in await _shared_at(sessions, place))


async def shared_keys(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    switch: Switch,
    place: PlaceFor,
) -> tuple[ResolvedMcpCredential, ...]:
    """`shared_key_rows`, opened: what Daimon's own calls to a tool server send (a turn's
    briefing, a skill's download, a tool list's annotations)."""
    mode = await key_mode(switch)
    if mode == "none":
        return ()
    if mode == "by agent":
        from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials

        return await resolve_agent_mcp_credentials(
            sessionmaker=sessions, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
        )
    rows = await shared_key_rows(
        sessions, tenant_id=tenant_id, agent_id=agent_id, switch=switch, place=place
    )
    return _opened(fernet, rows)


async def agent_page_keys(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    switch: Switch,
) -> tuple[ResolvedMcpCredential, ...]:
    """What an agent's page lists its servers' tools with, opened. A page is no place: it
    reads where the page lists its servers' keys from (`saved_key_urls`). Below On the
    agent's keys, today's read untouched; On the keys of the Space its rows moved to
    (`space_access.agent_space_keys`); none for a switch with no value."""
    from daimon.core.agent_mcp_credentials import resolve_agent_mcp_credentials

    mode = await key_mode(switch)
    if mode == "none":
        return ()
    if mode == "by agent":
        return await resolve_agent_mcp_credentials(
            sessionmaker=sessions, fernet=fernet, tenant_id=tenant_id, agent_id=agent_id
        )
    async with sessions() as session:
        keys = await space_access.agent_space_keys(session, tenant_id, agent_id)
    return _opened(fernet, await _key_rows(sessions, tenant_id, [k.version for k in keys]))


async def saved_key_urls(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agents: Mapping[uuid.UUID, Iterable[str]],
    switch: Switch,
) -> dict[uuid.UUID, frozenset[str]]:
    """Per agent (its uuid to its servers' URLs), which servers have a saved key, as its page
    shows them and a fork leaves them out: an address, never a key. On, the key home's (the
    Space the agent's rows moved to); below On, and for a switch with no value, the agent's,
    today's read untouched, so a fork never keeps a server whose key it lacks."""
    from daimon.core.key_home import AGENT_KEY_HOME

    home = space_access.KEY_HOME
    if home is None or await switch.state() != "on":
        home = AGENT_KEY_HOME
    return await home.credential_urls(session, tenant_id, agents)


async def source_key_urls(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    urls: Iterable[str],
    switch: Switch,
) -> frozenset[str]:
    """The servers of one agent a fork copies from (`urls`) that have a saved key, which
    the fork leaves out: an address, never a key. On, the key home's (`saved_key_urls`);
    below On, and for a switch with no value, today's read of the agent's own rows, the
    same statement as before Spaces."""
    if space_access.KEY_HOME is not None and await switch.state() == "on":
        found = await saved_key_urls(
            session, tenant_id=tenant_id, agents={agent_id: urls}, switch=switch
        )
        return found[agent_id]
    rows = await agent_mcp_credentials.list_credentials(
        session, tenant_id=tenant_id, agent_id=agent_id
    )
    return frozenset(row.mcp_server_url for row in rows)


async def server_token(
    sessions: async_sessionmaker[AsyncSession],
    fernet: MultiFernet,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    server_url: str,
    requester: uuid.UUID,
    hide_personal: bool,
    switch: Switch,
    place: PlaceFor,
    http_factory: HttpFactory | None = None,
) -> str | None:
    """The bearer one relayed call to `server_url` uses, or None (reconnect). Below On:
    today's read by agent (`connector_access_token`: the person's own sign-in, the agent's
    sign-in for everyone, then its saved key). On: the one credential `place` reaches for
    the server (`space_access.resolve_credentials`: a Space in reach first, and within a
    Space a person's own sign-in first; none on a thread others read, `hide_personal`), a
    sign-in renewed first when near expiry."""
    from daimon.core.mcp_oauth.connector_tokens import connector_access_token, grant_access_token

    mode = await key_mode(switch)
    if mode == "none":
        return None
    if mode == "by agent":
        return await connector_access_token(
            sessions,
            tenant_id=tenant_id,
            agent_id=agent_id,
            server_url=server_url,
            requester_account_id=requester,
            hide_personal=hide_personal,
            fernet=fernet,
            http_factory=http_factory,
        )
    found = await access_at(sessions, place)
    if isinstance(found, Unplaced):
        log.info("space_reads.keys_unplaced", why=found.why)
        return None
    credential = _resolved(found, hide_personal=hide_personal).get(canonical_mcp_url(server_url))
    row = None if credential is None else _row_of(credential.version)
    if credential is None or row is None:
        return None
    if credential.whose == "person" or credential.version.startswith("oauth:"):
        return await grant_access_token(
            sessions, tenant_id=tenant_id, token_id=row, fernet=fernet, http_factory=http_factory
        )
    opened = _opened(fernet, await _key_rows(sessions, tenant_id, [credential.version]))
    return opened[0].token if opened else None


async def hidden_server_names(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    server_urls: Mapping[str, str],
    switch: Switch,
    place: PlaceFor,
) -> frozenset[str]:
    """The servers that need each person's own sign-in for this caller
    (`resolve_hidden_mcp_server_names`): a server with a shared key is open to everyone.
    Below On the agent's shared keys count; On the ones `place` reaches."""
    from daimon.core.agent_mcp_credentials import resolve_hidden_mcp_server_names

    mode = await key_mode(switch)
    shared = (
        None
        if mode == "by agent"
        else [k.server_url for k in await _shared_at(sessions, place)]
        if mode == "by place"
        else []
    )
    return await resolve_hidden_mcp_server_names(
        sessions,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        server_urls=server_urls,
        shared_urls=shared,
    )


# ---- The .env keys ----------------------------------------------------------------------------


async def _env_at(
    sessions: async_sessionmaker[AsyncSession], session: AsyncSession, place: PlaceFor
) -> list[agent_files.SpaceFile]:
    """On: the `.env` keys `place` reaches (`space_access.env_files`), none where the place
    is not established."""
    found = await access_at(sessions, place)
    if isinstance(found, Unplaced):
        log.info("space_reads.env_unplaced", why=found.why)
        return []
    return await space_access.env_files(session, found)


async def env_rows(
    sessions: async_sessionmaker[AsyncSession],
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    switch: Switch,
    place: PlaceFor,
) -> list[AgentFileRow]:
    """The `.env` a session at `place` mounts, with values, ordered by key in byte order:
    the running agent's rows below On (`stores.agent_files.list_agent_files`, the place
    never asked), the place's On, and none with no value for the switch (`key_mode`)."""
    mode = await key_mode(switch)
    if mode == "by agent":
        return await agent_files.list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
    if mode == "none":
        return []
    picked = await _env_at(sessions, session, place)
    return await agent_files.files_of(session, tenant_id=tenant_id, picked=picked)


async def env_file(
    sessions: async_sessionmaker[AsyncSession],
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    key: str,
    switch: Switch,
    place: PlaceFor,
) -> AgentFileRow | None:
    """One `.env` key, with its value, as `env_rows` reads: the running agent's below On
    (`stores.agent_files.get_agent_file`), the place's On, and None with no value for the
    switch."""
    mode = await key_mode(switch)
    if mode == "by agent":
        return await agent_files.get_agent_file(
            session, tenant_id=tenant_id, agent_id=agent_id, key=key
        )
    if mode == "none":
        return None
    picked = [f for f in await _env_at(sessions, session, place) if f.key == key]
    found = await agent_files.files_of(session, tenant_id=tenant_id, picked=picked)
    return found[0] if found else None


async def session_env_rows(
    session: AsyncSession, *, reach: KeyReach, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> list[AgentFileRow]:
    """The `.env` a session whose vault holds `reach` mounts, with values, ordered by key in
    byte order: the running agent's rows below On (`stores.agent_files.list_agent_files`,
    the same statement), the keys the session's place reaches On (`KeyReach.env`), and none
    with no value for the switch. One rule with the session's vault: the same place, read
    once (`key_reach`)."""
    if reach.mode == "by agent":
        return await agent_files.list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
    if reach.mode == "none":
        return []
    return await agent_files.files_of(session, tenant_id=tenant_id, picked=reach.env)


async def session_env_revisions(
    session: AsyncSession, *, reach: KeyReach, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> tuple[tuple[str, datetime], ...]:
    """The keys `session_env_rows` reads, as names and generations, never a value: what a
    move to another provider must carry (`sessions.project_session_resources`)."""
    if reach.mode == "by agent":
        return await agent_files.list_agent_file_revisions(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
    if reach.mode == "none":
        return ()
    return await agent_files.file_revisions_of(session, tenant_id=tenant_id, picked=reach.env)


# ---- A session's vault ------------------------------------------------------------------------


def _digest(parts: Sequence[str]) -> str:
    return hashlib.sha256("\n".join(parts).encode()).hexdigest()[:20]


#: The reach of a place that reaches no key: not established, outside every Space, or read
#: while the switch had no value. Its vault holds no tool server's key.
NOTHING: Final = _digest(("nothing",))


@dataclass(frozen=True)
class KeyReach:
    """The tool servers' keys a person's vault holds for one agent at one place
    (`daimon.core.mcp_vault`), and the part of the vault's name that tells reaches apart.

    Below On it is today's vault, filled by agent (`BY_AGENT`). On, its contents come from
    the one resolver the relay sends by (`_resolved`, `server_token`): per tool server, the
    person's own sign-in where it wins, else a saved shared key; a server whose credential is
    a sign-in for everyone is left to the relay, as before. So a session's mounted keys and
    a call's key read never disagree. A key added to or removed from a Space changes what the
    vault holds, on its next mirror; only a change of `key` replaces a session. A switch
    with no value reaches no key (`NOTHING`), and never replaces a session that has one."""

    mode: KeyMode
    key: str | None
    """`reach_key`: None for today's vault."""
    saved: tuple[uuid.UUID, ...] = ()
    """On: the saved keys the place reaches, by row."""
    sign_ins: tuple[uuid.UUID, ...] = ()
    """On: the person's own sign-ins that win here, by row."""
    shared_urls: frozenset[str] = frozenset()
    """On: the servers with a shared key here (`hidden_server_names`)."""
    lost: tuple[str, ...] = ()
    """On: the agent's servers whose key its Space keeps out of this place's reach."""
    env: tuple[agent_files.SpaceFile, ...] = ()
    """On: the `.env` keys the place reaches (`space_access.env_files`), without values."""
    env_lost: tuple[str, ...] = ()
    """On: the names of the `.env` keys the agent's own Space holds that this place can't
    reach (`space_access.agent_space_files`)."""


#: Below On: today's vault, read by agent.
BY_AGENT: Final = KeyReach("by agent", None)


def reach_key(
    place: space_access.Place, spaces: space_access.Spaces, *, hide_personal: bool
) -> str | None:
    """The part of a vault's name that tells reaches apart: a digest of exactly what the
    resolver's answer depends on besides the rows (`space_access.resolve_credentials`): the
    Spaces in reach in order, a room kept apart, a place with no room where that changes the
    answer, and whether the person's own sign-ins count. Never a Space's name.

    None is today's vault: the workspace's own Space alone where others read the answer, the
    reach of every room of a workspace with no named Space, so its sessions stay as they are
    when the switch turns On."""
    visible = space_access.visible_spaces(place, spaces)
    own = not hide_personal and place.person is not None
    workspace = spaces.workspace
    if visible.order and visible.order == (workspace,) and not visible.kept_apart and not own:
        return None
    parts = [str(space) for space in visible.order]
    if visible.kept_apart:
        parts.append(f"kept apart from {workspace}")
    no_room = isinstance(place.room, space_access.NoRoom)
    if no_room and (len(visible.order) > 1 or workspace not in visible.order):
        parts.append(f"no room in {workspace}")
    if own:
        parts.append("own sign-ins")
    return _digest(parts) if visible.order or own else NOTHING


async def key_reach(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    servers: Mapping[str, str],
    switch: Switch,
    place: PlaceFor,
    shared_only: bool = False,
) -> KeyReach:
    """What a session's vault holds at `place`, for the agent with `servers` (name to URL).
    `shared_only` is a shared thread's vault: shared keys only. Below On it asks nothing."""
    mode = await key_mode(switch)
    if mode == "by agent":
        return BY_AGENT
    if mode == "none":
        return KeyReach("none", NOTHING)
    found = await access_at(sessions, place)
    reached: dict[str, space_access.Credential] = {}
    key, shared = NOTHING, ()
    env: list[agent_files.SpaceFile] = []
    if isinstance(found, Unplaced):
        log.info("space_reads.keys_unplaced", why=found.why)
    else:
        hide = shared_only or found.place.hide_personal
        reached = _resolved(found, hide_personal=hide)
        key, shared = reach_key(found.place, found.spaces, hide_personal=hide), _shared_of(found)
    saved: list[uuid.UUID] = []
    sign_ins: list[uuid.UUID] = []
    for credential in reached.values():
        row = _row_of(credential.version)
        if row is None:
            continue
        if credential.whose == "person":
            sign_ins.append(row)
        elif not credential.version.startswith("oauth:"):
            saved.append(row)
    async with sessions() as session:
        kept = {
            canonical_mcp_url(k.server_url)
            for k in await space_access.agent_space_keys(session, tenant_id, agent_id)
        }
        if not isinstance(found, Unplaced):
            env = await space_access.env_files(session, found)
        own_env = await space_access.agent_space_files(session, tenant_id, agent_id)
    lost = tuple(
        name
        for name, url in servers.items()
        if canonical_mcp_url(url) in kept and canonical_mcp_url(url) not in reached
    )
    return KeyReach(
        "by place",
        key,
        tuple(saved),
        tuple(sign_ins),
        frozenset(k.server_url for k in shared),
        lost,
        tuple(env),
        tuple(sorted(own_env - {f.key for f in env})),
    )


async def _vault_sign_ins(
    session: AsyncSession,
    *,
    reach: KeyReach,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
) -> tuple[ConnectorTokenRow, ...]:
    from daimon.core.stores import connector_tokens

    if reach.mode == "none":
        return ()
    if reach.mode == "by agent":
        return tuple(
            await connector_tokens.list_connector_tokens(
                session, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
            )
        )
    found: list[ConnectorTokenRow] = []
    for token_id in reach.sign_ins:
        row = await connector_tokens.get_connector_token_by_id(
            session, tenant_id=tenant_id, token_id=token_id
        )
        if row is not None and row.account_id == account_id:
            found.append(row)
    return tuple(found)


async def vault_sign_ins(
    sessions: async_sessionmaker[AsyncSession],
    *,
    reach: KeyReach,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
) -> tuple[ConnectorTokenRow, ...]:
    """The person's own sign-ins their vault holds (`vault_contents`), for renewal before
    the mirror copies them (`connector_tokens.refresh_due_grants`)."""
    async with sessions() as session:
        return await _vault_sign_ins(
            session, reach=reach, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        )


async def vault_contents(
    session: AsyncSession,
    fernet: MultiFernet,
    *,
    reach: KeyReach,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID | None,
) -> tuple[tuple[ResolvedMcpCredential, ...], tuple[ConnectorTokenRow, ...]]:
    """What a vault holds, read in `session` (the vault lock's, so a key removed meanwhile
    is never written back): the saved keys, opened, and for a person's vault (`account_id`)
    their own sign-ins. Below On the agent's, as before Spaces; On the rows `reach` chose,
    read again by id; nothing for a switch with no value."""
    if reach.mode == "none":
        return (), ()
    grants = (
        ()
        if account_id is None
        else await _vault_sign_ins(
            session, reach=reach, tenant_id=tenant_id, agent_id=agent_id, account_id=account_id
        )
    )
    if reach.mode == "by agent":
        rows = await agent_mcp_credentials.list_credentials(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
    else:
        rows = await agent_mcp_credentials.list_credentials_by_id(
            session, tenant_id=tenant_id, ids=reach.saved
        )
    return _opened(fernet, rows), grants


async def vault_key_revisions(
    session: AsyncSession, *, reach: KeyReach, tenant_id: uuid.UUID, agent_id: uuid.UUID
) -> tuple[tuple[uuid.UUID, str, datetime], ...]:
    """The saved keys a vault holds, as their rows and generations, never a key: what a move
    to another provider must carry (`sessions.project_session_resources`)."""
    if reach.mode == "none":
        return ()
    if reach.mode == "by agent":
        return await agent_mcp_credentials.list_credential_revisions(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
    rows = await agent_mcp_credentials.list_credentials_by_id(
        session, tenant_id=tenant_id, ids=reach.saved
    )
    return tuple((row.id, row.mcp_server_url, row.updated_at) for row in rows)


async def vault_hidden_names(
    sessions: async_sessionmaker[AsyncSession],
    *,
    reach: KeyReach,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    account_id: uuid.UUID,
    server_urls: Mapping[str, str],
) -> frozenset[str]:
    """The servers a session leaves off (`resolve_hidden_mcp_server_names`): below On as
    before Spaces; On, those that need each person's own sign-in where this place has no
    shared key, and the agent's servers whose key is out of reach here (`KeyReach.lost`)."""
    from daimon.core.agent_mcp_credentials import resolve_hidden_mcp_server_names

    hidden = await resolve_hidden_mcp_server_names(
        sessions,
        tenant_id=tenant_id,
        agent_id=agent_id,
        account_id=account_id,
        server_urls=server_urls,
        shared_urls=None if reach.mode == "by agent" else reach.shared_urls,
    )
    return hidden | frozenset(name for name in reach.lost if name in server_urls)


__all__ = [
    "BY_AGENT",
    "NOTHING",
    "Denials",
    "KeyReach",
    "KeyMode",
    "KeysUnknown",
    "PlaceFor",
    "PlacelessRule",
    "SwitchUnreadRule",
    "RuleRead",
    "Switch",
    "Unplaced",
    "access_at",
    "agent_page_keys",
    "at",
    "current_turn",
    "env_file",
    "env_rows",
    "hidden_server_names",
    "key_mode",
    "key_reach",
    "reach_key",
    "nowhere",
    "of_workflow",
    "of_workflow_run",
    "of_long_job",
    "of_origin",
    "of_watch",
    "own_tool_denies",
    "own_tool_gated",
    "routine_fire",
    "rule_reader",
    "rule_tools",
    "run_in",
    "saved_key_urls",
    "source_key_urls",
    "vault_contents",
    "vault_hidden_names",
    "vault_key_revisions",
    "vault_sign_ins",
    "server_token",
    "shared_key_rows",
    "shared_key_urls",
    "shared_keys",
    "speaking_in",
    "unknown_key_text",
    "workflow_home",
]
