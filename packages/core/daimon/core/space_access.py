"""What Spaces answer for a place: which keys, tool rules and GitHub grants it reaches.

A saved key, a person's sign-in, a tool rule and a repository grant each belong to a Space
(`daimon.core.stores.spaces`): the workspace's own, a Space the access policy names, or a
room set kept apart for an agent pinned to rooms. Who asks and where (`Place`) decides
which Spaces are in reach; the agent that runs is never an input.

`visible_spaces` is the one rule:

1. A room the Spaces decision found outside every Space reaches nothing. On a workspace
   that tells people apart, so does a room whose decision is not known.
2. Any other room reaches the Spaces its decision opened, `WORKSPACE` read as the room's
   own Space when the room is kept in one, else the workspace's. With no decision on a
   workspace that tells nobody apart, a room reaches its own Space or the workspace's.
3. A place with no room reaches every Space its decision opened for the person, and
   nothing when there is no decision.

Inside what is in reach, per tool server, the person's own sign-in beats a shared key and
the first Space in reach beats a later one; a shared thread and a call for nobody get
shared keys only. A room kept apart also reaches the workspace's keys and grants an admin
shared across Spaces. A person's own sign-in saved in the workspace's Space follows them to
any place with no room: it opens only their own account. Tool rules combine as the
strictest wins; a room's own rule joins only in that room; with no room, or outside every
Space, the workspace's deny and ask rules still hold. Where two Spaces in reach of a place
with no room both hold a shared key for one server, neither is used: which one to use would
be a guess.

`KEY_HOME` is the port the Spaces build fills: which keys and rules are in reach
(`daimon.core.key_home.KeyHome`), None until set here and asked only where the workspace's
`spaces` switch is On (`daimon.core.features.staged.switch_on`); while it is None or the
switch is not On, every caller keeps today's answer.
"""

from __future__ import annotations

import re
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Final, Literal

from daimon.core.access_policy import TenantAccessPolicy, tells_people_apart
from daimon.core.mcp_server_url import canonical_mcp_url, same_mcp_url
from daimon.core.spaces import OPEN_WORKSPACE, WORKSPACE, Audience
from daimon.core.stores import spaces as space_store
from daimon.core.stores.access_policy import load_access_policy, spaces_on
from daimon.core.stores.agent_tool_rules import (
    _NEW_KEY,  # pyright: ignore[reportPrivateUsage]
    StoredAgentToolRule,
    current_rows,
)
from daimon.core.stores.spaces import GrantRow, KeyRow, RuleRow, SignInRow, SpaceIds, SpaceRows
from daimon.core.tool_safety import ResolvedAgentToolRule, stricter_agent_tool_rule
from sqlalchemy.ext.asyncio import AsyncSession

if TYPE_CHECKING:
    from daimon.core.key_home import KeyHome

KEY_HOME: KeyHome | None = None


# ---- The place --------------------------------------------------------------------------------

#: How a platform writes a thread inside its room's id. A Teams channel id holds colons of its
#: own, so only its `;messageid=` part is the thread. A Discord thread (and the web app's) is a
#: channel of its own: its id is never cut, and its room comes from the facts.
THREAD_IN_ID: Final[Mapping[str, str]] = {"slack": ":", "teams": ";messageid="}

_ROOT_WRAPPED: Final = re.compile(r"^root='([0-9]+)'$")


def normalize_channel_id(channel_id: str | None) -> str | None:
    """A channel id as stored, with an older `root='<id>'` wrapping taken off (as migration
    `0255_watch_root_channel_ids` does to the rows it finds). None and an empty id are None."""
    if not channel_id:
        return None
    found = _ROOT_WRAPPED.match(channel_id.strip())
    return found.group(1) if found else channel_id


def parent_room(platform: str | None, place_id: str) -> str:
    """The room of a place id on its platform: a thread's id cut to its room's, any other id
    as given."""
    sep = THREAD_IN_ID.get(platform or "")
    return place_id.partition(sep)[0] if sep else place_id


@dataclass(frozen=True)
class Room:
    """A room is a parent channel; a thread's room is its parent."""

    channel_id: str

    @classmethod
    def of(cls, channel_id: str, platform: str | None) -> Room:
        """The room of `channel_id` on `platform`: only the platform says where a thread's
        part of the id begins."""
        return cls(parent_room(platform, channel_id))


class NoRoom:
    """A place with no room, and why, so that no room is never an accident."""

    __slots__ = ("why",)

    def __init__(self, why: str) -> None:
        if not why:
            raise ValueError("say why this place has no room")
        self.why = why

    def __repr__(self) -> str:
        return f"NoRoom({self.why!r})"

    def __eq__(self, other: object) -> bool:
        return isinstance(other, NoRoom) and other.why == self.why

    def __hash__(self) -> int:
        return hash((NoRoom, self.why))


@dataclass(frozen=True)
class Standing:
    """The Spaces the Spaces decision opened for the person at the place, by name
    (`WORKSPACE` for the workspace's own), and why. Built from that decision only; this
    module never judges a person."""

    spaces: tuple[str, ...]
    why: str = ""

    @classmethod
    def of(cls, decision: Audience) -> Standing:
        return cls(decision.spaces, decision.reason)


#: A place that is nobody's: a settings page or an operator's check listing what the workspace
#: holds. Whether a tool may run for someone is still decided at that person's own place.
WORKSPACE_VIEW: Final = Standing((WORKSPACE,), "a settings page or an operator's check")


@dataclass(frozen=True)
class Place:
    """Who asks and where. The agent that runs is deliberately absent.

    It is a `daimon.core.key_home.KeyAsk`: `room_id` and `platform` are what the key home
    reads of the room."""

    tenant_id: uuid.UUID
    platform: str
    """The chat app the place is on (`web` for the web app)."""
    room: Room | NoRoom
    person: uuid.UUID | None
    """The account the call is for; None for an unattended run with no owner."""
    hide_personal: bool = False
    """Others read the answer (a shared thread): shared keys only."""
    standing: Standing | None = None
    """The Spaces decision for this place; None while it is not known, and not known opens
    nothing on a workspace that tells people apart."""
    outside_room: bool = False
    """A room the Spaces decision found outside every Space."""
    known: bool = field(kw_only=True)
    """Daimon proved where the call is and for whom (`call_place.CallPlace.known`). Every
    builder states it; an unknown place reaches no key (`key_home`)."""

    @property
    def room_id(self) -> str | None:
        return self.room.channel_id if isinstance(self.room, Room) else None

    def decided(self, decision: Audience) -> Place:
        """This place with the Spaces decision made for it: a room that it opens no Space
        in is outside."""
        return replace(
            self,
            standing=Standing.of(decision),
            outside_room=self.outside_room or (isinstance(self.room, Room) and not decision.spaces),
        )


# ---- The rule ---------------------------------------------------------------------------------


@dataclass(frozen=True)
class Spaces:
    """A workspace's Space rows, as `visible_spaces` reads them."""

    workspace: uuid.UUID | None
    """The workspace's own Space."""
    pinned: Mapping[str, uuid.UUID] = field(default_factory=dict[str, uuid.UUID])
    """Each room kept in a Space of its own, by room."""
    named: Mapping[str, uuid.UUID] = field(default_factory=dict[str, uuid.UUID])
    """Each Space the access policy names, by its name."""
    fenced: bool = False
    """The workspace tells people apart (`daimon.core.access_policy.tells_people_apart`):
    a place whose decision is not known reaches nothing."""


@dataclass(frozen=True)
class Visible:
    """The Spaces a place reaches, first one first, and whether its room is kept apart."""

    order: tuple[uuid.UUID, ...]
    kept_apart: bool
    room: str | None


def _ids(names: Iterable[str], spaces: Spaces, *, room: str | None) -> tuple[uuid.UUID, ...]:
    found: list[uuid.UUID] = []
    for name in names:
        if name == WORKSPACE:
            space = spaces.pinned.get(room, spaces.workspace) if room else spaces.workspace
        else:
            space = spaces.named.get(name)
        if space is not None and space not in found:
            found.append(space)
    return tuple(found)


def visible_spaces(place: Place, spaces: Spaces) -> Visible:
    """The one rule: the Spaces whose keys, sign-ins, tool rules and grants `place` reaches."""
    standing = place.standing
    if isinstance(place.room, Room):
        room = place.room.channel_id
        if place.outside_room:
            return Visible((), False, room)
        if standing is None:
            if spaces.fenced or spaces.named:
                return Visible((), False, room)
            own = spaces.pinned.get(room)
            if own is not None:
                return Visible((own,), True, room)
            return Visible(_just(spaces.workspace), False, room)
        order = _ids(standing.spaces, spaces, room=room)
        return Visible(order, bool(order) and room in spaces.pinned, room)
    if place.outside_room or standing is None:
        return Visible((), False, None)
    # Never kept apart: what is shared across Spaces opens to rooms kept apart, not to a
    # place with no room, which reaches only the Spaces the person belongs to.
    return Visible(_ids(standing.spaces, spaces, room=None), False, None)


def _just(space: uuid.UUID | None) -> tuple[uuid.UUID, ...]:
    return () if space is None else (space,)


def _rank(space: uuid.UUID, visible: Visible) -> int | None:
    return visible.order.index(space) if space in visible.order else None


def _shared_rank(space: uuid.UUID, shared: bool, visible: Visible, spaces: Spaces) -> int | None:
    """A Space's rank in reach, or, in a room kept apart, the rank after its own Spaces of
    a workspace item shared across Spaces."""
    found = _rank(space, visible)
    if found is None and visible.kept_apart and shared and space == spaces.workspace:
        return len(visible.order)
    return found


@dataclass(frozen=True)
class Credential:
    """What a call to one tool server uses, and whose it is."""

    server_url: str
    whose: Literal["person", "shared"]
    space_id: uuid.UUID
    version: str


def resolve_credentials(
    place: Place, spaces: Spaces, *, keys: Iterable[KeyRow], sign_ins: Iterable[SignInRow]
) -> dict[str, Credential]:
    """Per tool server (its canonical URL), the one credential a call at `place` uses."""
    visible = visible_spaces(place, spaces)
    best: dict[str, tuple[tuple[int, int], Credential]] = {}

    def offer(rank: tuple[int, int], found: Credential) -> None:
        url = canonical_mcp_url(found.server_url)
        if url not in best or rank < best[url][0]:
            best[url] = (rank, found)

    no_room = isinstance(place.room, NoRoom)
    if place.person is not None and not place.hide_personal:
        for s in sign_ins:
            if s.account_id != place.person:
                continue
            level = _rank(s.space_id, visible)
            if level is None and no_room and s.space_id == spaces.workspace:
                level = len(visible.order)
            if level is not None:
                offer((level, 0), Credential(s.server_url, "person", s.space_id, s.version))

    keys = tuple(keys)
    colliding: set[str] = set()
    if no_room and len(visible.order) > 1:
        holders: dict[str, set[uuid.UUID]] = {}
        for k in keys:
            if k.space_id in visible.order:
                holders.setdefault(canonical_mcp_url(k.server_url), set()).add(k.space_id)
        colliding = {url for url, held in holders.items() if len(held) > 1}
    for k in keys:
        if canonical_mcp_url(k.server_url) in colliding:
            continue
        level = _shared_rank(k.space_id, k.shared_across_spaces, visible, spaces)
        if level is not None:
            offer((level, 1), Credential(k.server_url, "shared", k.space_id, k.version))
    return {url: found for url, (_, found) in best.items()}


def server_rules(
    place: Place, spaces: Spaces, *, rules: Iterable[RuleRow], server_url: str
) -> dict[str, ResolvedAgentToolRule]:
    """The strictest rule in reach for each tool of the server at `server_url`, by the tool's
    current name; a tool with none has its default.

    A row is the server's by its address, never by the name an agent attached the server
    under: one server attached under several names is one server, and the strictest of the
    rules its names hold is the one that holds. A renamed tool's rule under its old key
    stands until the same Space and room has a row, set or cleared, under the new key, as
    `daimon.core.stores.agent_tool_rules` reads them. A row no Space holds yet (the calling
    agent's own, which the caller reads for that agent alone: `stores.spaces.rule_rows`)
    holds wherever its room does, and only a deny or an ask of it, as a narrowing Space's."""
    return resolve_server_matches(server_matches(place, spaces, rules=rules, server_url=server_url))


def server_matches(
    place: Place, spaces: Spaces, *, rules: Iterable[RuleRow], server_url: str
) -> Iterable[tuple[str, RuleRow]]:
    visible = visible_spaces(place, spaces)
    sources = rule_sources(place, spaces)
    # Every row that may speak here, cleared and allowing ones included, so that a row under
    # a renamed tool's new key hides its old key before anything is dropped.
    rows = [
        r
        for r in rules
        if (r.channel_id is None or r.channel_id == visible.room)
        and (r.space_id is None or r.space_id in sources)
    ]
    for r in current_rows(rows, key=lambda row: ((row.space_id, row.channel_id), row.tool_key)):
        if r.rule is None or not same_mcp_url(r.server_url, server_url):
            continue
        if r.space_id not in visible.order and r.rule not in ("deny", "ask"):
            continue  # outside the Spaces in reach, only a rule that narrows holds
        yield _tool(current_tool_key(r.tool_key)), r


def current_space_rows(rows: Iterable[StoredAgentToolRule]) -> list[StoredAgentToolRule]:
    return current_rows(
        rows,
        key=lambda r: (
            (r.tenant_id, r.space_id, r.agent_id if r.space_id is None else None, r.channel_id),
            r.tool_key,
        ),
    )


def resolve_server_matches(
    matches: Iterable[tuple[str, RuleRow]],
) -> dict[str, ResolvedAgentToolRule]:
    found: dict[str, ResolvedAgentToolRule] = {}
    for tool, row in matches:
        # The matching iterator excludes clears before yielding any row.
        rule = ResolvedAgentToolRule.model_validate({"rule": row.rule, "scope": row.rule_scope})
        found[tool] = stricter_agent_tool_rule(found.get(tool), rule) or rule
    return found


def current_tool_key(tool_key: str) -> str:
    """The key a tool goes by now: a renamed tool's new key for its old one."""
    return _NEW_KEY.get(tool_key, tool_key)


def _tool(tool_key: str) -> str:
    """The tool a `server/tool` key names."""
    return tool_key.partition("/")[2]


def rule_sources(place: Place, spaces: Spaces) -> tuple[uuid.UUID, ...]:
    """The Spaces whose tool rules may speak at `place`, first one first: those in reach and,
    with no room or outside every Space, those whose deny and ask rules hold anyway."""
    narrowing = isinstance(place.room, NoRoom) or place.outside_room
    found = [*visible_spaces(place, spaces).order, *(_narrowers(spaces) if narrowing else ())]
    return tuple(dict.fromkeys(found))


def _narrowers(spaces: Spaces) -> frozenset[uuid.UUID]:
    """The Spaces whose deny and ask rules hold with no room or outside every Space: the
    workspace's own, or, in a workspace with none, every named Space's."""
    if spaces.workspace is not None:
        return frozenset({spaces.workspace})
    return frozenset(spaces.named.values())


def resolve_repo_grants(
    place: Place, spaces: Spaces, *, grants: Iterable[GrantRow]
) -> dict[int, GrantRow]:
    """Per repository, the grant `place` gets: the first Space in reach wins, and with no
    room, grants of one repository from several Spaces in reach join, write over read."""
    visible = visible_spaces(place, spaces)
    joining = isinstance(place.room, NoRoom) and len(visible.order) > 1
    best: dict[int, tuple[int, GrantRow]] = {}
    for g in grants:
        level = _shared_rank(g.space_id, g.shared_across_spaces, visible, spaces)
        if level is None:
            continue
        if g.repo_id not in best:
            best[g.repo_id] = (level, g)
            continue
        before_level, before = best[g.repo_id]
        if joining and g.space_id in visible.order and before.space_id in visible.order:
            best[g.repo_id] = (
                min(before_level, level),
                GrantRow(
                    before.space_id,
                    g.repo_id,
                    _wider(before.baseline, g.baseline),
                    _wider(before.ceiling, g.ceiling),
                    before.shared_across_spaces or g.shared_across_spaces,
                ),
            )
        elif level < before_level:
            best[g.repo_id] = (level, g)
    return {repo: g for repo, (_, g) in best.items()}


_ACCESS_ORDER: Final = ("none", "read", "write")


def _wider(first: str, second: str) -> str:
    """The wider of two access levels, `none` < `read` < `write`."""
    return max(first, second, key=_ACCESS_ORDER.index)


# ---- Reading it for a place -------------------------------------------------------------------


async def load_spaces(session: AsyncSession, tenant_id: uuid.UUID) -> Spaces:
    """The workspace's Space rows, and whether it tells people apart.

    While the workspace's `spaces` switch is not On, the Spaces its policy names are left
    out: their rows, the rooms pinned to them, and their member roles as a way to tell
    people apart. So Spaces staged before the switch (`daimon spaces apply --stage-only`)
    change nothing a place reaches.

    While it is On, only the Spaces the current policy names count. A Space taken out of the
    policy keeps its row and what is kept in it, but nothing resolves to it any more: not a
    decision made before it was taken out, and not a room still pinned to it. With no Space
    named, the workspace is open again."""
    ids = await space_store.space_ids(session, tenant_id=tenant_id)
    policy = await load_access_policy(session, tenant_id=tenant_id)
    return spaces_from(ids, policy, on=await spaces_on(session, tenant_id))


def spaces_from(ids: SpaceIds, policy: TenantAccessPolicy, *, on: bool) -> Spaces:
    """`load_spaces` on what it read: the Space ids, the policy and whether the switch is On."""
    named = {n: i for n, i in ids.named.items() if n in policy.spaces} if on else {}
    gone = frozenset(ids.named.values()) - frozenset(named.values())
    return Spaces(
        workspace=ids.workspace,
        pinned={r: s for r, s in ids.pinned.items() if s not in gone},
        named=named,
        fenced=tells_people_apart(policy, spaces_on=on),
    )


@dataclass(frozen=True)
class Access:
    """What a place reaches: its credentials and grants, and the rows its tool rules come
    from (`rule_for`)."""

    place: Place
    spaces: Spaces
    rows: SpaceRows
    credentials: dict[str, Credential]
    grants: dict[int, GrantRow]


async def resolve_place(session: AsyncSession, place: Place) -> Access:
    """What `place` reaches, read in the caller's session.

    A workspace that tells nobody apart opens its one Space to everyone, as the Spaces
    decision does there, so a place with no decision gets that. On any other workspace a
    place must carry its decision (`Place.decided`); without one it reaches nothing."""
    spaces = await load_spaces(session, place.tenant_id)
    if place.standing is None and not spaces.fenced and not spaces.named:
        place = replace(place, standing=Standing((WORKSPACE,), OPEN_WORKSPACE))
    visible = visible_spaces(place, spaces)
    workspace = list(_just(spaces.workspace))
    rows = await space_store.space_rows(
        session,
        tenant_id=place.tenant_id,
        person=place.person,
        visible=visible.order,
        shared_from=workspace if visible.kept_apart else (),
        sign_ins_from=dict.fromkeys(
            [*visible.order, *(workspace if isinstance(place.room, NoRoom) else ())]
        ),
        rules_from=rule_sources(place, spaces),
    )
    return Access(
        place=place,
        spaces=spaces,
        rows=rows,
        credentials=resolve_credentials(place, spaces, keys=rows.keys, sign_ins=rows.sign_ins),
        grants=resolve_repo_grants(place, spaces, grants=rows.grants),
    )


def rule_for(access: Access, tool_key: str, server_url: str) -> ResolvedAgentToolRule | None:
    """The tool rule for one call at the place `access` was read for."""
    rules = server_rules(
        access.place, access.spaces, rules=access.rows.rules, server_url=server_url
    )
    return rules.get(_tool(current_tool_key(tool_key)))


__all__ = [
    "KEY_HOME",
    "THREAD_IN_ID",
    "WORKSPACE_VIEW",
    "Access",
    "Credential",
    "GrantRow",
    "KeyRow",
    "NoRoom",
    "Place",
    "Room",
    "RuleRow",
    "SignInRow",
    "Spaces",
    "Standing",
    "Visible",
    "current_space_rows",
    "current_tool_key",
    "load_spaces",
    "normalize_channel_id",
    "parent_room",
    "resolve_credentials",
    "resolve_place",
    "resolve_repo_grants",
    "resolve_server_matches",
    "rule_for",
    "rule_sources",
    "server_matches",
    "server_rules",
    "spaces_from",
    "visible_spaces",
]
