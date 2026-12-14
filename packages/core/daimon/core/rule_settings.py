"""The tool rules a person sees and changes: the one home of every rule settings path.

The agent's page and the room's settings on the web app, the MCP tools, the CLI, the agent
setup apply, an "Always allow" press on an approval card and the copy of an agent all list
and change rules here, as the workspace's `spaces` switch says:

- Off and Report only: today's rules by agent, read and written unchanged.
- A switch with no value: nothing listed and nothing changed, in the one wording
  (`turn.approvals.SWITCH_UNREAD_WHAT`); a card offers Approve once only. Tool rules only add
  restrictions, so none is changed while Daimon can't tell where it would hold.
- On: a page is about one Space (`RuleHome`), and lists and changes that Space's rules
  (`stores.agent_tool_rules.set_space_rule`), which hold wherever a place reaches the Space
  (`space_access.rules_in_reach`). An agent's page: the Space its rows moved to, or the
  workspace's, which every agent without one shares, so the page says who a rule is for
  ("Everyone on the team"). A room's page: the room's own Space by the stored Spaces decision,
  whoever views it, its rules in that room only. A room Daimon can't decide (stale or missing
  facts) or that is in no Space is shown read-only, with one line saying why and what to do.

Who may change a rule is unchanged: an admin (`stores.agent_tool_rules.set_rule`'s checks).

`tests/test_rule_settings.py` finds every writer of the rule table in the code and fails on
one that does not write through here, or is not listed with its reason.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final, Literal

import structlog
from daimon.core import space_access
from daimon.core.spaces import STALE, UNKNOWN_ROOM, UNREADABLE, WORKSPACE, Audience, SaveStanding
from daimon.core.stores import agent_tool_rules as store
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

if TYPE_CHECKING:
    from daimon.core.authz import Subject
    from daimon.core.call_place import CallPlace
    from daimon.core.confirmation import ToolRuleCardPlace, ToolRuleCardReference
    from daimon.core.space_reads import PlaceFor, Switch

log = structlog.get_logger(__name__)

State = Literal["on", "off", "unreadable"]
RefusalKind = Literal["unread", "unknown", "outside"]

ROOM_UNKNOWN_WHAT: Final = (
    "Daimon couldn't check who is in this room, so its tool rules can't be changed right now."
)
ROOM_UNKNOWN_STEP: Final = "Try again in a moment. If it keeps happening, ask an admin or an owner."
ROOM_OUTSIDE_WHAT: Final = "This room isn't in a Space, so a tool rule set here wouldn't apply."
ROOM_OUTSIDE_STEP: Final = "Ask an admin or an owner to add the room to a Space."

#: The Spaces decision's reasons that mean Daimon could not decide (fail closed), as opposed
#: to a room it decided is in no Space.
_UNDECIDED: Final = frozenset({UNREADABLE, STALE, UNKNOWN_ROOM, "the Spaces decision failed"})


class RuleChangeRefused(Exception):
    """Rules that can't be listed or changed here, as one line of what happened and one of
    what to do."""

    def __init__(self, what: str, step: str, *, kind: RefusalKind) -> None:
        super().__init__(f"{what} {step}")
        self.what, self.step, self.kind = what, step, kind


def _unread() -> RuleChangeRefused:
    from daimon.core.turn.approvals import SWITCH_UNREAD_STEP, SWITCH_UNREAD_WHAT

    return RuleChangeRefused(SWITCH_UNREAD_WHAT, SWITCH_UNREAD_STEP, kind="unread")


@dataclass(frozen=True)
class RuleHome:
    """What one page lists and changes. Below On (`space_id` None, `by_space` False): rules
    by agent. On: the rules of `space_id`, for `applies_to`; `held` says why they are shown
    read-only (a room Daimon can't decide, or in no Space)."""

    tenant_id: uuid.UUID
    by_space: bool = False
    space_id: uuid.UUID | None = None
    applies_to: str | None = None
    held: RuleChangeRefused | None = None
    channel_id: str | None = None
    """A room's page: the room."""


def rules_switch(sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID) -> Switch:
    """The switch for a page or editor that holds none: read once, when first asked."""
    from daimon.core.space_reads import Switch

    return Switch.read(sessions, None, tenant_id=tenant_id, platform=None)


async def state_of(
    sessions: async_sessionmaker[AsyncSession], tenant_id: uuid.UUID, switch: Switch | None
) -> State:
    """The switch as the caller holds it, or read once for it."""
    return await (switch or rules_switch(sessions, tenant_id)).state()


async def _labels(session: AsyncSession, tenant_id: uuid.UUID) -> space_access.Spaces:
    return await space_access.load_spaces(session, tenant_id, on=True)


def _names(spaces: space_access.Spaces) -> Mapping[uuid.UUID, str]:
    return {space: name for name, space in spaces.named.items() if name != WORKSPACE}


def _label(spaces: space_access.Spaces, space: uuid.UUID) -> str:
    from daimon.core.key_saves import space_label

    return space_label(_names(spaces), space)


async def agent_home(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    ma_agent_id: str,
    switch: Switch | None = None,
) -> RuleHome:
    """An agent's page: its rules by agent below On; On, the Space its rows moved to, or
    the workspace's (`space_access.agent_rule_space`). Refused with no switch value."""
    state = await state_of(sessions, tenant_id, switch)
    if state == "off":
        return RuleHome(tenant_id)
    if state == "unreadable":
        raise _unread()
    async with sessions() as session:
        space = await space_access.agent_rule_space(session, tenant_id, ma_agent_id)
        spaces = await _labels(session, tenant_id)
    if space is None:
        held = RuleChangeRefused(ROOM_UNKNOWN_WHAT, ROOM_UNKNOWN_STEP, kind="unknown")
        return RuleHome(tenant_id, by_space=True, held=held)
    return RuleHome(tenant_id, by_space=True, space_id=space, applies_to=_label(spaces, space))


def _room_call(tenant_id: uuid.UUID, platform: str, channel_id: str) -> CallPlace:
    """A room, for nobody: a page about the room decides its Space whoever views it."""
    from daimon.core.call_place import of_run

    return of_run(tenant_id, platform=platform, kind="channel", person=None, room=channel_id)


async def room_home(
    sessions: async_sessionmaker[AsyncSession],
    *,
    tenant_id: uuid.UUID,
    platform: str | None,
    channel_id: str,
    switch: Switch | None = None,
) -> RuleHome:
    """A room's page: every agent's rules in the room below On; On, the room's own Space by
    the stored Spaces decision (`spaces.save_standing`: a room's Space, whoever asks), its
    rules in this room. Read-only, with why, when Daimon can't decide the room or it is in no
    Space. `platform` None is the workspace's own chat app. Refused with no switch value."""
    from daimon.core.place_audience import save_standing_at

    state = await state_of(sessions, tenant_id, switch)
    if state == "off":
        return RuleHome(tenant_id, channel_id=channel_id)
    if state == "unreadable":
        raise _unread()
    if platform is None:
        from daimon.core.stores.tenants import get_tenant

        async with sessions() as session:
            tenant = await get_tenant(session, tenant_id)
        platform = tenant.platform if tenant is not None else ""
    call = _room_call(tenant_id, platform, channel_id)
    try:
        standing, _ = await save_standing_at(sessions, call)
    except Exception:  # named boundary: a decision that fails is not decided
        log.warning("rule_settings.room_decision_failed", exc_info=True)
        standing = SaveStanding((), (), "the Spaces decision failed")
    async with sessions() as session:
        spaces = await _labels(session, tenant_id)
    home = RuleHome(tenant_id, by_space=True, channel_id=channel_id)
    if standing.why in _UNDECIDED:
        held = RuleChangeRefused(ROOM_UNKNOWN_WHAT, ROOM_UNKNOWN_STEP, kind="unknown")
        return RuleHome(home.tenant_id, by_space=True, held=held, channel_id=channel_id)
    kind = "space" if standing.spaces else "outside"
    place = space_access.Place.of(call, Audience(kind, standing.spaces, (), (), standing.why))
    order = space_access.visible_spaces(place, spaces).order
    if not order:
        held = RuleChangeRefused(ROOM_OUTSIDE_WHAT, ROOM_OUTSIDE_STEP, kind="outside")
        return RuleHome(home.tenant_id, by_space=True, held=held, channel_id=channel_id)
    space = order[0]
    return RuleHome(
        tenant_id,
        by_space=True,
        space_id=space,
        applies_to=_label(spaces, space),
        channel_id=channel_id,
    )


async def listed(
    session: AsyncSession,
    home: RuleHome,
    *,
    agent_id: str | None = None,
    channel_id: str | None = None,
) -> list[store.AgentToolRule]:
    """The rules a page shows: below On as `list_rules` reads them (one agent's, or every
    agent's in `channel_id`; with no `channel_id`, in every room); On, the page's Space's,
    in `channel_id` or, with none, everywhere. A room shown read-only lists every Space's
    rules recorded for it."""
    if not home.by_space:
        return await store.list_rules(
            session, tenant_id=home.tenant_id, agent_id=agent_id, channel_id=channel_id
        )
    if home.space_id is not None:
        spaces = [home.space_id]
    elif home.channel_id is not None:
        found = await _labels(session, home.tenant_id)
        every = {found.workspace, *found.named.values(), *found.pinned.values()}
        spaces = [s for s in every if s is not None]
        channel_id = home.channel_id
    else:
        return []
    by_space = await store.list_space_rules(session, tenant_id=home.tenant_id, space_ids=spaces)
    rows = [rule for space in spaces for rule in by_space.get(space, ())]
    return sorted(
        (r for r in rows if channel_id is None or r.channel_id == channel_id),
        key=lambda r: (r.tool_key, r.channel_id or ""),
    )


async def current(
    session: AsyncSession,
    home: RuleHome,
    *,
    agent_id: str,
    tool_key: str,
    channel_id: str | None,
) -> store.AgentToolRule | None:
    """The one rule a change replaces: the agent's below On, the page's Space's On."""
    if not home.by_space:
        return await store.get_rule(
            session,
            tenant_id=home.tenant_id,
            agent_id=agent_id,
            tool_key=tool_key,
            channel_id=channel_id,
        )
    if home.space_id is None:
        raise home.held or _unread()
    return await store.get_space_rule(
        session,
        tenant_id=home.tenant_id,
        space_id=home.space_id,
        tool_key=tool_key,
        channel_id=channel_id,
    )


async def save(
    session: AsyncSession,
    home: RuleHome,
    *,
    agent_id: str,
    agent_name: str,
    tool_key: str,
    channel_id: str | None,
    server_url: str,
    rule: store.Rule | None,
    scope: store.Scope = "chat",
    set_by: str,
    actor: Subject,
    expected_revision: int | None = None,
) -> store.AgentToolRule:
    """Set (None: clear) one rule: the agent's below On, the page's Space's On. Read-only
    homes refuse with their reason."""
    if not home.by_space:
        return await store.set_rule(
            session,
            tenant_id=home.tenant_id,
            agent_id=agent_id,
            agent_name=agent_name,
            tool_key=tool_key,
            channel_id=channel_id,
            server_url=server_url,
            rule=rule,
            scope=scope,
            set_by=set_by,
            actor=actor,
            expected_revision=expected_revision,
        )
    if home.space_id is None:
        raise home.held or _unread()
    return await store.set_space_rule(
        session,
        tenant_id=home.tenant_id,
        space_id=home.space_id,
        tool_key=tool_key,
        channel_id=channel_id,
        server_url=server_url,
        rule=rule,
        scope=scope,
        set_by=set_by,
        actor=actor,
        expected_revision=expected_revision,
    )


async def page_rules(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    agents: Mapping[str, str],
    switch: Switch,
) -> list[store.AgentToolRule]:
    """The rules each agent's page and setup draft show (`agents`: id to name): the key
    home's (`key_home.KeyHome.tool_rules`), by Space On, by agent below On. With no switch
    value, today's by agent: shown, never changed (`save` refuses)."""
    from daimon.core.key_home import AGENT_KEY_HOME

    home = space_access.KEY_HOME
    if home is None or await switch.state() != "on":
        home = AGENT_KEY_HOME
    return await home.tool_rules(session, tenant_id, agents)


async def copy_rules(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    source_agent_id: str,
    agent_id: str,
    agent_name: str,
    set_by: str,
    switch: Switch,
) -> int:
    """A new copy of an agent gets its source's rules below On. On, rules belong to Spaces,
    not agents, and the copy runs where the same Spaces' rules already hold: nothing to
    copy. With no switch value, copied as below On: a rule by agent holds only below On,
    where the copy then runs no looser than its source."""
    if await switch.state() == "on":
        return 0
    return await store.copy_rules(
        session,
        tenant_id=tenant_id,
        source_agent_id=source_agent_id,
        agent_id=agent_id,
        agent_name=agent_name,
        set_by=set_by,
    )


# ---- An "Always allow" press on an approval card ------------------------------------------


BY_AGENT: Final = "by agent"


async def _one_space(
    sessions: async_sessionmaker[AsyncSession], call: CallPlace
) -> uuid.UUID | None:
    """The one Space `call` reaches from the facts now; None when it reaches none or more
    than one, or Daimon can't establish it (facts unreadable, stale or failing)."""
    from daimon.core.place_audience import decide_place

    if not call.known:
        return None
    try:
        decision = await decide_place(sessions, call)
        async with sessions() as session:
            spaces = await space_access.load_spaces(session, call.tenant_id, on=True)
    except Exception:  # named boundary: a place not established offers once only
        log.warning("rule_settings.card_place_failed", exc_info=True)
        return None
    if not decision.spaces:
        return None
    order = space_access.visible_spaces(space_access.Place.of(call, decision), spaces).order
    return order[0] if len(order) == 1 else None


async def card_space(
    sessions: async_sessionmaker[AsyncSession], *, switch: Switch, place: PlaceFor
) -> tuple[uuid.UUID, CallPlace] | Literal["by agent"] | None:
    """Where an "Always allow" on a card asked at `place` saves: `BY_AGENT` below On; On,
    the one Space the place reaches, with the place; None (Approve once only) when it
    reaches none or more than one, Daimon can't establish it, or the switch has no value.

    A card offers Always allow only for a call no rule in reach decided
    (`turn.approvals`, `write_needs_confirmation`), so an allow saved in the place's one
    Space is the rule the next call there meets: it takes effect. With two Spaces in reach,
    another's rule could still decide, so the card does not offer it."""
    state = await switch.state()
    if state == "off":
        return BY_AGENT
    if state == "unreadable":
        return None
    try:
        call = await place()
    except Exception:  # named boundary: a place not established offers once only
        log.warning("rule_settings.card_place_failed", exc_info=True)
        return None
    space = await _one_space(sessions, call)
    return None if space is None else (space, call)


def _card_place(call: CallPlace) -> ToolRuleCardPlace:
    from daimon.core.confirmation import ToolRuleCardPlace

    return ToolRuleCardPlace(
        platform=call.platform,
        kind=call.kind,
        person=call.person,
        asker_user_id=call.asker_user_id,
        room_id=call.room_id,
        thread_id=call.thread_id,
        public_thread=call.public_thread,
        held=call.held,
        reach=call.reach,
    )


async def card_for(
    sessions: async_sessionmaker[AsyncSession],
    *,
    switch: Switch,
    place: PlaceFor,
    reference: ToolRuleCardReference | None,
) -> ToolRuleCardReference | None:
    """The rule a card's "Always allow" saves (`turn.approvals.RuleCardFor`): `reference`
    below On; On, with the Space it saves in and the place it was asked in; or None for
    Approve once only (`card_space`)."""
    if reference is None:
        return None
    where = await card_space(sessions, switch=switch, place=place)
    if where is None:
        return None
    if where == BY_AGENT:
        return reference
    space, call = where
    return reference.model_copy(update={"space_id": space, "place": _card_place(call)})


async def card_home(
    sessions: async_sessionmaker[AsyncSession],
    *,
    reference: ToolRuleCardReference,
    switch: Switch | None = None,
) -> RuleHome | None:
    """Where a pressed "Always allow" saves, decided again at the press: by agent below On.
    On, the Space the card carries, only while the card's place still reaches exactly that
    Space from the facts now. None (approve once only) with no switch value; or On for a
    card that carries no Space or place (posted before Spaces, or before this change), a
    place that now reaches another Space, none or several, or facts Daimon can't read."""
    from daimon.core.call_place import CallPlace

    tenant_id = reference.tenant_id
    state = await state_of(sessions, tenant_id, switch)
    if state == "off":
        return RuleHome(tenant_id)
    if state == "unreadable" or reference.space_id is None or reference.place is None:
        return None
    asked = reference.place
    call = CallPlace(
        tenant_id,
        "turn",
        asked.platform,
        asked.kind,
        asked.person,
        asked.asker_user_id,
        asked.room_id,
        thread_id=asked.thread_id,
        public_thread=asked.public_thread,
        held=asked.held,
        reach=asked.reach,
        attended=True,
    )
    if await _one_space(sessions, call) != reference.space_id:
        return None
    return RuleHome(tenant_id, by_space=True, space_id=reference.space_id)


__all__ = [
    "BY_AGENT",
    "RuleChangeRefused",
    "RuleHome",
    "agent_home",
    "card_for",
    "card_home",
    "card_space",
    "copy_rules",
    "current",
    "listed",
    "page_rules",
    "room_home",
    "save",
]
