"""Reads by place: the one home of every read of keys, tool rules and grants.

Each read is given the workspace's `spaces` switch as its caller already holds it
(`Switch`): from the turn's feature snapshot, or read once for a request or job that has
none, so a read below On asks the database nothing it did not ask before. Off and Report
only, it reads exactly what it read before Spaces: the running agent's rows, and a switch
that cannot be read counts as Off. On, it reads what the caller's place reaches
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
"""

from __future__ import annotations

import uuid
from collections.abc import Awaitable, Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Final, Literal, Protocol

import structlog
from daimon.core import space_access
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_server_url import same_mcp_url
from daimon.core.stores import agent_tool_rules
from daimon.core.tool_safety import ResolvedAgentToolRule
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.call_place import CallPlace
    from daimon.core.config import Settings
    from daimon.core.features.snapshot import FeatureSnapshot
    from daimon.core.long_job_models import LongJob
    from daimon.core.stores.domain import TurnOriginRow, WatchRow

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


def of_origin(origin: TurnOriginRow, *, held: str | None) -> PlaceFor:
    """The place of a turn from the record Daimon wrote for it, for the person who asked."""
    from daimon.core.call_place import of_turn

    return at(of_turn(origin, person=origin.account_id, asker_user_id=None, held=held))


def of_watch(watch: WatchRow) -> PlaceFor:
    """A watch's poll: where it reports (its thread, or its owner's DM), for its owner."""
    from daimon.core.call_place import of_run

    dm = watch.delivery == "dm"
    room = space_access.normalize_channel_id(watch.parent_channel_id)
    thread = space_access.normalize_channel_id(watch.thread_id)
    thread = None if dm or thread == room else thread
    return at(
        of_run(
            watch.tenant_id,
            platform=watch.platform,
            kind="dm" if dm else "thread" if thread else "channel",
            person=watch.owner_account_id,
            room=None if dm else room,
            thread=thread,
        )
    )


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


__all__ = [
    "Denials",
    "PlaceFor",
    "PlacelessRule",
    "SwitchUnreadRule",
    "RuleRead",
    "Switch",
    "Unplaced",
    "access_at",
    "at",
    "current_turn",
    "nowhere",
    "of_long_job",
    "of_origin",
    "of_watch",
    "own_tool_denies",
    "own_tool_gated",
    "routine_fire",
    "rule_reader",
    "rule_tools",
    "run_in",
]
