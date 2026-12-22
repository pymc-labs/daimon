"""Folding raw gateway events into a read (`audience_fold`) and the shadow that measures it
against the next read (`audience_shadow`). Pure: no database, no Discord, no real waits.

`Server` is a model of a Discord server. Each operation changes the model and returns the
raw gateway events that the fold assumes Discord sends for it; a REST read of the model
goes through the real strict parser. So the model is the list of what the fold assumes
about Discord, and only the production log (`discord.audience.shadow_fold`) tests it
against Discord itself:

1. Events of one server arrive in the order Discord applied them (one shard).
2. GUILD_MEMBER_ADD and GUILD_MEMBER_UPDATE carry the member's full role list (not a
   change) and their current timeout.
3. GUILD_MEMBER_REMOVE comes for every leave, kick or ban; the owner never leaves.
4. GUILD_ROLE_CREATE and GUILD_ROLE_UPDATE carry the role's full permission bits; the
   role whose id is the server's is @everyone.
5. GUILD_ROLE_DELETE carries only the role id. The role leaves every member and every
   channel's overwrites at once. Discord may also send member or channel updates for
   that, or not: the model does either.
6. CHANNEL_CREATE and CHANNEL_UPDATE carry the channel's full overwrites. A category
   permission change synced to its rooms sends one CHANNEL_UPDATE per room. Deleting a
   category sends one CHANNEL_UPDATE per room it held.
7. CHANNEL_DELETE takes the channel's threads with it; no thread event is needed.
8. GUILD_UPDATE carries `owner_id`, and ownership only moves to a member.
9. A member overwrite stays on a channel after the member leaves; an overwrite only
   names a role or member that exists when it is set.
10. Thread events are not folded: the bot asks for a read on them.
11. Daimon's bot (`BOT`) is a member, never leaves, and its roles, timeout, overwrites and
    ownership change like anyone's. A read omits each room it cannot view, with that
    room's threads. The gateway sends such a room masked (flag 1 << 17), or as it is
    (Discord does not say which when a room becomes hidden): the model sends either. When
    the bot views the room again, its threads come back by a thread event (10), so the
    model forgets them. A read also omits a category the bot cannot view; the model keeps
    and sends every category as it is, since a category decides no room's facts.
"""

from __future__ import annotations

import asyncio
import threading
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any

import pytest
from daimon.adapters.discord import audience_shadow
from daimon.adapters.discord.audience_fold import (
    FOLDED_EVENTS,
    OWN_VIEW,
    AudienceBasis,
    RoomRow,
    Unfoldable,
    fold,
    more_open_facts,
    opens,
    rows_of,
    tighten,
)
from daimon.adapters.discord.audience_rest import GuildSnapshot, snapshot_from_payloads
from daimon.adapters.discord.audience_shadow import (
    ShadowEvent,
    ShadowFold,
    ShadowReport,
    measure,
)
from daimon.adapters.discord.audience_sync import AUDIENCE_EVENTS, MAX_SEEN_KEYS
from daimon.core.channel_visibility import (
    DiscordMember,
    DiscordOverwrite,
    discord_base_permissions,
    discord_can_view,
)
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from structlog.testing import capture_logs

GUILD = "900"
NOW = datetime(2026, 12, 1, tzinfo=UTC)
RUNNING_TIMEOUT, ENDED_TIMEOUT = "2026-12-02T00:00:00+00:00", "2026-11-01T00:00:00+00:00"
ADMIN, VIEW, SEND, READ = 1 << 3, 1 << 10, 1 << 11, 1 << 16
ROLE_BITS = [0, VIEW, READ, VIEW | READ, VIEW | READ | SEND, ADMIN]
OVERWRITE_BITS = [0, VIEW, READ, VIEW | READ]
ROLE_IDS = [str(n) for n in range(10, 16)]
MEMBER_IDS = [str(n) for n in range(100, 110)]
BOT = "190"
"""Daimon's own bot."""
ROOM_IDS = [str(n) for n in range(200, 207)]
CATEGORY_IDS = ["250", "251"]
THREAD_IDS = ["300", "301", "302"]
ROOM_TYPES = [0, 0, 2, 5, 15]
EXAMPLES = settings(max_examples=150, deadline=None, suppress_health_check=[HealthCheck.too_slow])

Event = tuple[str, dict[str, Any]]
Draw = Callable[..., Any]
"""`st.DataObject.draw` or a composite's `draw`."""
Policy = tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]]


# --- the model server ---------------------------------------------------------------------


@dataclass
class Member:
    roles: list[str]
    bot: bool = False
    timeout: str | None = None
    nick: str = ""


@dataclass
class Channel:
    type: int
    name: str
    overwrites: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    category: str | None = None


@dataclass
class Server:
    owner: str
    roles: dict[str, int]
    members: dict[str, Member]
    channels: dict[str, Channel]
    """Rooms and categories."""
    threads: dict[str, tuple[int, str]] = field(default_factory=dict[str, tuple[int, str]])
    """Active threads: type and parent room."""

    def bot_views(self, channel: Channel) -> bool:
        """Discord's rule (`channel_visibility`) for Daimon's bot and one channel."""
        bot = self.members[BOT]
        member = DiscordMember(
            BOT,
            frozenset(bot.roles),
            is_owner=self.owner == BOT,
            timed_out=bot.timeout == RUNNING_TIMEOUT,
        )
        overwrites = [
            DiscordOverwrite(o["id"], o["type"], int(o["allow"]), int(o["deny"]))
            for o in channel.overwrites
        ]
        base = discord_base_permissions(member, guild_id=GUILD, role_permissions=self.roles)
        return discord_can_view(
            member, guild_id=GUILD, base_permissions=base, overwrites=overwrites
        )

    def listed(self) -> dict[str, Channel]:
        """The channels a read lists: each room the bot views, and every category (11)."""
        return {c: ch for c, ch in self.channels.items() if ch.type == 4 or self.bot_views(ch)}

    def listed_threads(self) -> dict[str, tuple[int, str]]:
        listed = self.listed()
        return {t: v for t, v in self.threads.items() if v[1] in listed}

    def read(self) -> GuildSnapshot:
        """What a REST read returns, through the real strict parser."""
        return snapshot_from_payloads(
            GUILD,
            guild={
                "id": GUILD,
                "owner_id": self.owner,
                "roles": [{"id": r, "permissions": str(b)} for r, b in self.roles.items()],
            },
            channels=[channel_payload(c, ch) for c, ch in self.listed().items()],
            threads={
                "threads": [
                    {"id": t, "type": kind, "name": "thread", "parent_id": parent}
                    for t, (kind, parent) in self.listed_threads().items()
                ],
                "members": [],
            },
            member_pages=[
                [member_payload(m, self.members[m]) for m in sorted(self.members, key=int)]
            ],
            now=NOW,
        )


def overwrite(target: str, kind: int, allow: int = 0, deny: int = 0) -> dict[str, Any]:
    return {"id": target, "type": kind, "allow": str(allow), "deny": str(deny)}


def member_payload(user_id: str, member: Member) -> dict[str, Any]:
    user: dict[str, Any] = {"id": user_id, "username": "someone", "avatar": None}
    if member.bot:
        user["bot"] = True
    return {
        "guild_id": GUILD,
        "user": user,
        "roles": list(member.roles),
        "nick": member.nick or None,
        "joined_at": "2026-01-01T00:00:00+00:00",
        "communication_disabled_until": member.timeout,
        "deaf": False,
        "mute": False,
        "flags": 0,
    }


def role_payload(role_id: str, bits: int) -> dict[str, Any]:
    role = {"id": role_id, "name": "role", "permissions": str(bits), "position": 1, "color": 0}
    return {"guild_id": GUILD, "role": role}


def channel_payload(channel_id: str, channel: Channel) -> dict[str, Any]:
    return {
        "id": channel_id,
        "guild_id": GUILD,
        "type": channel.type,
        "name": channel.name,
        "position": 0,
        "parent_id": channel.category,
        "permission_overwrites": [dict(o) for o in channel.overwrites],
    }


def guild_payload(server: Server) -> dict[str, Any]:
    return {"id": GUILD, "name": "Model", "owner_id": server.owner, "roles": []}


def masked_payload(channel_id: str, channel: Channel) -> dict[str, Any]:
    """A channel the bot cannot view, as the gateway masks it."""
    hidden = [overwrite(GUILD, 0, deny=VIEW)]
    return {
        **channel_payload(channel_id, channel),
        "permission_overwrites": hidden,
        "flags": 1 << 17,
    }


def basis_of(snapshot: GuildSnapshot) -> AudienceBasis:
    return AudienceBasis.of(snapshot, own_id=BOT)


def rooms(server_or_basis: GuildSnapshot | AudienceBasis, policy: Policy) -> dict[str, RoomRow]:
    basis = (
        server_or_basis if isinstance(server_or_basis, AudienceBasis) else basis_of(server_or_basis)
    )
    return rows_of(
        basis.rooms(internal_role_ids=policy[0], team_role_ids=policy[1], team_room_ids=policy[2])
    )


# --- operations: each changes the model and returns Discord's events --------------------


def _overwrites(draw: Draw, server: Server) -> list[dict[str, Any]]:
    targets = [(GUILD, 0), *((r, 0) for r in server.roles if r != GUILD)]
    targets += [(m, 1) for m in server.members]
    chosen = draw(st.lists(st.sampled_from(targets), max_size=3, unique=True))
    return [
        overwrite(
            target,
            kind,
            draw(st.sampled_from(OVERWRITE_BITS)),
            draw(st.sampled_from(OVERWRITE_BITS)),
        )
        for target, kind in chosen
    ]


def _roles(data: st.DataObject, server: Server) -> list[str]:
    held = [r for r in server.roles if r != GUILD]
    return data.draw(st.lists(st.sampled_from(held), unique=True, max_size=3)) if held else []


def _rooms_of(server: Server) -> list[str]:
    return [c for c, ch in server.channels.items() if ch.type != 4]


def _categories(server: Server) -> list[str]:
    return [c for c, ch in server.channels.items() if ch.type == 4]


def _strip_role(server: Server, role_id: str) -> list[str]:
    """Discord's role delete: the role leaves every member and overwrite. The channels
    whose overwrites changed."""
    del server.roles[role_id]
    for member in server.members.values():
        member.roles = [r for r in member.roles if r != role_id]
    changed: list[str] = []
    for channel_id, channel in server.channels.items():
        kept = [o for o in channel.overwrites if not (o["type"] == 0 and o["id"] == role_id)]
        if len(kept) != len(channel.overwrites):
            channel.overwrites = kept
            changed.append(channel_id)
    return changed


def _forget_hidden_threads(server: Server) -> None:
    """The threads of a room the bot cannot view (11)."""
    server.threads = {
        t: v for t, v in server.threads.items() if server.bot_views(server.channels[v[1]])
    }


def _sent(data: st.DataObject, server: Server, kind: str, channel_id: str) -> Event:
    """A channel event as Discord sends it: a room the bot cannot view may come masked."""
    channel = server.channels[channel_id]
    if channel.type != 4 and not server.bot_views(channel) and data.draw(st.booleans()):
        return kind, masked_payload(channel_id, channel)
    return kind, channel_payload(channel_id, channel)


def operate(data: st.DataObject, server: Server) -> list[Event]:
    """One change an admin or member makes, and the events Discord sends for it."""
    events = _operate(data, server)
    _forget_hidden_threads(server)
    return events


def _operate(data: st.DataObject, server: Server) -> list[Event]:
    free_members = [m for m in MEMBER_IDS if m not in server.members]
    members = list(server.members)
    others = [m for m in members if m != server.owner]
    leavers = [m for m in others if m != BOT]
    free_roles = [r for r in ROLE_IDS if r not in server.roles]
    deletable_roles = [r for r in server.roles if r != GUILD]
    free_rooms = [c for c in ROOM_IDS if c not in server.channels]
    ops = ["roles", "timeout", "nick", "role_update", "channel_update"]
    ops += ["join"] * bool(free_members) + ["owner"] * bool(others) + ["leave"] * bool(leavers)
    ops += ["role_create"] * bool(free_roles) + ["role_delete"] * bool(deletable_roles)
    ops += ["channel_create"] * bool(free_rooms) + ["channel_delete"] * bool(server.channels)
    ops += ["category_sync"] * bool(_categories(server))
    op = data.draw(st.sampled_from(ops))

    if op == "join":
        user_id = data.draw(st.sampled_from(free_members))
        joined = server.members[user_id] = Member(
            _roles(data, server), bot=data.draw(st.booleans())
        )
        return [("GUILD_MEMBER_ADD", member_payload(user_id, joined))]
    if op == "leave":
        user_id = data.draw(st.sampled_from(leavers))
        del server.members[user_id]
        user = {"id": user_id, "username": "someone", "avatar": None}
        return [("GUILD_MEMBER_REMOVE", {"guild_id": GUILD, "user": user})]
    if op in ("roles", "timeout", "nick"):
        user_id = data.draw(st.sampled_from(members))
        member = server.members[user_id]
        if op == "roles":
            member.roles = _roles(data, server)
        elif op == "timeout":
            member.timeout = data.draw(st.sampled_from([None, RUNNING_TIMEOUT, ENDED_TIMEOUT]))
        else:
            member.nick += "x"
        return [("GUILD_MEMBER_UPDATE", member_payload(user_id, member))]
    if op == "owner":
        server.owner = data.draw(st.sampled_from(others))
        return [("GUILD_UPDATE", guild_payload(server))]
    if op in ("role_create", "role_update"):
        role_id = data.draw(
            st.sampled_from(free_roles if op == "role_create" else list(server.roles))
        )
        server.roles[role_id] = data.draw(st.sampled_from(ROLE_BITS))
        kind = "GUILD_ROLE_CREATE" if op == "role_create" else "GUILD_ROLE_UPDATE"
        return [(kind, role_payload(role_id, server.roles[role_id]))]
    if op == "role_delete":
        role_id = data.draw(st.sampled_from(deletable_roles))
        member_ids = [m for m, member in server.members.items() if role_id in member.roles]
        changed = _strip_role(server, role_id)
        events: list[Event] = [("GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": role_id})]
        if data.draw(st.booleans()):  # Discord may also send the members and channels
            events += [
                ("GUILD_MEMBER_UPDATE", member_payload(m, server.members[m])) for m in member_ids
            ]
            events += [_sent(data, server, "CHANNEL_UPDATE", c) for c in changed]
        return events
    if op == "channel_create":
        channel_id = data.draw(st.sampled_from(free_rooms))
        server.channels[channel_id] = Channel(
            data.draw(st.sampled_from(ROOM_TYPES)),
            data.draw(st.sampled_from(["general", "client-acme", "team"])),
            _overwrites(data.draw, server),
            data.draw(st.sampled_from([None, *_categories(server)])),
        )
        return [_sent(data, server, "CHANNEL_CREATE", channel_id)]
    if op == "channel_update":
        if not server.channels:
            return []
        channel_id = data.draw(st.sampled_from(list(server.channels)))
        channel = server.channels[channel_id]
        change = data.draw(st.sampled_from(["overwrites", "name", "type", "topic"]))
        if change == "overwrites":
            channel.overwrites = _overwrites(data.draw, server)
        elif change == "name":
            channel.name = data.draw(st.sampled_from(["general", "client-acme", "renamed"]))
        elif change == "type" and channel.type in (0, 5):
            channel.type = 5 if channel.type == 0 else 0  # text and announcement convert
        return [_sent(data, server, "CHANNEL_UPDATE", channel_id)]
    if op == "channel_delete":
        channel_id = data.draw(st.sampled_from(list(server.channels)))
        deleted = server.channels.pop(channel_id)
        server.threads = {t: v for t, v in server.threads.items() if v[1] != channel_id}
        events = [("CHANNEL_DELETE", channel_payload(channel_id, deleted))]
        for child_id, child in server.channels.items():
            if child.category == channel_id:
                child.category = None
                events.append(_sent(data, server, "CHANNEL_UPDATE", child_id))
        return events
    # category_sync: one update for the category, then one per room synced to it
    category_id = data.draw(st.sampled_from(_categories(server)))
    synced = _overwrites(data.draw, server)
    events = []
    for channel_id, channel in server.channels.items():
        if channel_id == category_id or channel.category == category_id:
            channel.overwrites = [dict(o) for o in synced]
            events.append(_sent(data, server, "CHANNEL_UPDATE", channel_id))
    return events


@st.composite
def servers(draw: st.DrawFn) -> Server:
    role_ids = draw(st.lists(st.sampled_from(ROLE_IDS), min_size=1, max_size=4, unique=True))
    roles = {GUILD: draw(st.sampled_from(ROLE_BITS[:4]))}
    roles |= {r: draw(st.sampled_from(ROLE_BITS)) for r in role_ids}
    member_ids = draw(st.lists(st.sampled_from(MEMBER_IDS), min_size=2, max_size=7, unique=True))
    members = {
        m: Member(
            draw(st.lists(st.sampled_from(role_ids), unique=True, max_size=2)),
            bot=n > 0 and draw(st.booleans()),
            timeout=draw(st.sampled_from([None, None, RUNNING_TIMEOUT])),
        )
        for n, m in enumerate(member_ids)
    }
    members[BOT] = Member(
        draw(st.lists(st.sampled_from(role_ids), unique=True, max_size=2)), bot=True
    )
    server = Server(owner=member_ids[0], roles=roles, members=members, channels={})
    for category_id in draw(st.lists(st.sampled_from(CATEGORY_IDS), max_size=2, unique=True)):
        server.channels[category_id] = Channel(4, "area", _overwrites(draw, server))
    for room_id in draw(st.lists(st.sampled_from(ROOM_IDS), min_size=1, max_size=4, unique=True)):
        server.channels[room_id] = Channel(
            draw(st.sampled_from(ROOM_TYPES)),
            draw(st.sampled_from(["general", "client-acme", "team"])),
            _overwrites(draw, server),
            draw(st.sampled_from([None, *_categories(server)])),
        )
    for thread_id in draw(st.lists(st.sampled_from(THREAD_IDS), max_size=3, unique=True)):
        parent = draw(st.sampled_from(_rooms_of(server)))
        server.threads[thread_id] = (draw(st.sampled_from([11, 12])), parent)
    _forget_hidden_threads(server)
    return server


@st.composite
def policies(draw: st.DrawFn) -> Policy:
    """Role lists and marks may name roles and rooms that do not exist yet."""
    internal = draw(st.lists(st.sampled_from(ROLE_IDS), min_size=1, max_size=3, unique=True))
    team = draw(st.lists(st.sampled_from(internal), max_size=2, unique=True))
    marks = draw(st.lists(st.sampled_from(ROOM_IDS), max_size=2, unique=True))
    return tuple(internal), tuple(team), tuple(marks)


# --- (1) folding every event gives what a read gives ----------------------------------------


@EXAMPLES
@given(server=servers(), policy=policies(), data=st.data())
def test_folding_every_event_gives_the_facts_a_read_of_the_server_gives(
    server: Server, policy: Policy, data: st.DataObject
) -> None:
    """Also when the bot's own view moves: a read omits the rooms it cannot view, and an
    event that may change what it sees is not folded (the sync then reads again)."""
    basis: AudienceBasis | None = basis_of(server.read())
    for _ in range(data.draw(st.integers(1, 10))):
        for kind, payload in operate(data, server):
            folded = None if basis is None else fold(basis, kind, payload, now=NOW)
            if isinstance(folded, Unfoldable):
                assert folded.reason == OWN_VIEW, (kind, folded)
                folded = None
            basis = folded
        read = server.read()
        if basis is None:
            basis = basis_of(read)
        assert basis == basis_of(read), "the same inputs as a read"
        assert rooms(basis, policy) == rooms(read, policy), "so the same facts"


# --- (2) the sync's in-place rule: a write that may only close ----------------------------


@EXAMPLES
@given(server=servers(), policy=policies(), data=st.data())
def test_writes_that_may_only_close_never_leave_a_room_more_open_than_discord(
    server: Server, policy: Policy, data: st.DataObject
) -> None:
    """The rule the sync applies in place (`tighten`). After each change, every stored room
    is at least as closed as Discord's truth, unless an event was lost since the last read;
    an event that cannot be folded withdraws the whole server. After a read, what is stored
    is the truth."""
    read = server.read()
    basis: AudienceBasis | None = basis_of(read)
    stored = rooms(read, policy)
    lost_since_read = False
    for _ in range(data.draw(st.integers(1, 10))):
        if data.draw(st.integers(0, 5)) == 0:  # quiet, then a read lands
            read = server.read()
            basis, stored, lost_since_read = basis_of(read), rooms(read, policy), False
            continue
        for kind, payload in operate(data, server):
            if data.draw(st.integers(0, 9)) == 0:
                lost_since_read = True  # Discord never sent it, or the socket lost it
                continue
            folded = None if basis is None else fold(basis, kind, payload, now=NOW)
            if folded is None or isinstance(folded, Unfoldable):
                basis, stored = None, {}  # every room unknown until a read
                continue
            basis = folded
            stored = tighten(stored, rooms(basis, policy))
        truth = rooms(server.read(), policy)
        if not lost_since_read:
            for room_id in stored.keys() | truth.keys():
                assert not more_open_facts(stored.get(room_id), truth.get(room_id)), room_id
    stored = rooms(server.read(), policy)  # quiet, then a read: it replaces every row
    assert stored == rooms(basis_of(server.read()), policy)


def test_a_lost_event_can_keep_a_later_event_from_closing_a_room() -> None:
    """Why the rule above excuses any lost event, not only a lost closing one. Discord
    lifts a by-name block on a member (that event is lost: it only opens), then the member
    stops being internal (delivered: it closes the room). Folded onto the old block, the
    member still cannot see the room, so the write closes nothing and the room stays open
    to an outsider until the next read."""
    server = Server(
        owner="100",
        roles={GUILD: VIEW | READ, "10": 0},
        members={"100": Member(["10"]), "101": Member(["10"]), BOT: Member([], bot=True)},
        channels={"200": Channel(0, "general", [overwrite("101", 1, deny=VIEW)])},
    )
    policy: Policy = (("10",), (), ())
    read = server.read()
    basis = basis_of(read)
    stored = rooms(read, policy)
    assert stored["200"] == RoomRow(contained=False, narrow=True, team_by_mark=False)

    server.channels["200"].overwrites = []  # lost
    server.members["101"].roles = []
    folded = fold(
        basis, "GUILD_MEMBER_UPDATE", member_payload("101", server.members["101"]), now=NOW
    )
    assert isinstance(folded, AudienceBasis)
    stored = tighten(stored, rooms(folded, policy))

    truth = rooms(server.read(), policy)
    assert truth["200"].contained, "an outsider can see the room"
    assert more_open_facts(stored["200"], truth["200"]) == ("contained",)


# --- each fold, and each reason a fold is refused ---------------------------------------------


def _base() -> Server:
    """Owner 100 and member 101 internal (role 10), 102 an outsider, 103 another bot, and
    Daimon's bot, which views rooms 200 and 201 through its own role 13. Room 200 is
    internal only, room 201 lets the outsider in by name, thread 300 is private in 200."""
    internal_only = [
        overwrite(GUILD, 0, deny=VIEW),
        overwrite("10", 0, allow=VIEW | READ),
        overwrite("13", 0, allow=VIEW | READ),
    ]
    return Server(
        owner="100",
        roles={GUILD: VIEW | READ, "10": VIEW | READ, "11": 0, "13": VIEW | READ},
        members={
            "100": Member(["10"]),
            "101": Member(["10"]),
            "102": Member([]),
            "103": Member([], bot=True),
            BOT: Member(["13"], bot=True),
        },
        channels={
            "200": Channel(0, "planning", internal_only),
            "201": Channel(0, "guest", [*internal_only, overwrite("102", 1, allow=VIEW)]),
        },
        threads={"300": (12, "200")},
    )


POLICY: Policy = (("10",), ("10",), ())


def _fold_one(change: Callable[[Server], Event]) -> tuple[AudienceBasis, AudienceBasis, Server]:
    server = _base()
    before = basis_of(server.read())
    kind, payload = change(server)
    after = fold(before, kind, payload, now=NOW)
    assert isinstance(after, AudienceBasis), after
    assert after == basis_of(server.read()), "folded as a read sees it"
    unknown = fold(replace(before, own_id=None), kind, payload, now=NOW)
    assert unknown == Unfoldable(OWN_VIEW), "without the bot's own id nothing is folded"
    return before, after, server


def _join(s: Server) -> Event:
    s.members["104"] = Member(["11"])
    return "GUILD_MEMBER_ADD", member_payload("104", s.members["104"])


def _leave(s: Server) -> Event:
    del s.members["102"]
    return "GUILD_MEMBER_REMOVE", {"guild_id": GUILD, "user": {"id": "102", "username": "x"}}


def _promote(s: Server) -> Event:
    s.members["102"].roles = ["10"]
    return "GUILD_MEMBER_UPDATE", member_payload("102", s.members["102"])


def _time_out(s: Server) -> Event:
    s.members["101"].timeout = RUNNING_TIMEOUT
    return "GUILD_MEMBER_UPDATE", member_payload("101", s.members["101"])


def _new_role(s: Server) -> Event:
    s.roles["12"] = VIEW
    return "GUILD_ROLE_CREATE", role_payload("12", VIEW)


def _role_gains_bits(s: Server) -> Event:
    s.roles["10"] = VIEW | READ | SEND
    return "GUILD_ROLE_UPDATE", role_payload("10", s.roles["10"])


def _delete_internal_role(s: Server) -> Event:
    _strip_role(s, "10")
    return "GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": "10"}


def _new_room(s: Server) -> Event:
    s.channels["202"] = Channel(2, "client-voice", [overwrite("102", 1, deny=VIEW)])
    return "CHANNEL_CREATE", channel_payload("202", s.channels["202"])


def _open_room(s: Server) -> Event:
    s.channels["200"].overwrites = []
    return "CHANNEL_UPDATE", channel_payload("200", s.channels["200"])


def _delete_room(s: Server) -> Event:
    gone = s.channels.pop("200")
    s.threads.clear()
    return "CHANNEL_DELETE", channel_payload("200", gone)


def _transfer(s: Server) -> Event:
    s.owner = "102"
    return "GUILD_UPDATE", guild_payload(s)


@pytest.mark.parametrize(
    ("change", "room", "before_row", "after_row"),
    [
        (_join, "200", RoomRow(False, False, False), RoomRow(False, False, False)),
        (_leave, "201", RoomRow(True, False, False), RoomRow(False, False, False)),
        (_promote, "201", RoomRow(True, False, False), RoomRow(False, False, False)),
        (_time_out, "200", RoomRow(False, False, False), RoomRow(False, False, False)),
        (_new_role, "200", RoomRow(False, False, False), RoomRow(False, False, False)),
        (_role_gains_bits, "200", RoomRow(False, False, False), RoomRow(False, False, False)),
        (_delete_internal_role, "200", RoomRow(False, False, False), RoomRow(True, False, False)),
        (_new_room, "202", None, RoomRow(True, False, False)),
        (_open_room, "300", RoomRow(False, True, False), RoomRow(True, True, False)),
        (_delete_room, "300", RoomRow(False, True, False), None),
        (_transfer, "200", RoomRow(False, False, False), RoomRow(True, False, False)),
    ],
    ids=lambda v: v.__name__.strip("_") if callable(v) else None,
)
def test_each_event_kind_folds_as_a_read_of_the_changed_server_sees_it(
    change: Callable[[Server], Event],
    room: str,
    before_row: RoomRow | None,
    after_row: RoomRow | None,
) -> None:
    before, after, server = _fold_one(change)
    assert rooms(before, POLICY).get(room) == before_row
    assert rooms(after, POLICY).get(room) == after_row
    assert rooms(after, POLICY) == rooms(server.read(), POLICY)


def test_a_role_delete_strips_the_role_from_members_and_overwrites_and_moves_ownership() -> None:
    _, after, _ = _fold_one(_delete_internal_role)
    assert "10" not in after.role_permissions
    assert all("10" not in m.role_ids for m in after.members.values())
    assert all(o.id != "10" for c in after.channels.values() for o in c.overwrites)

    _, after, _ = _fold_one(_transfer)
    assert [m.user_id for m in after.members.values() if m.is_owner] == ["102"]


def _shut_out(by_name: bool) -> Callable[[Server], Event]:
    """Room 200 changes so that Daimon's bot cannot view it: its role loses the room's
    allow, or a member overwrite denies the bot by name."""

    def change(s: Server) -> Event:
        room = s.channels["200"]
        if by_name:
            room.overwrites = [*room.overwrites, overwrite(BOT, 1, deny=VIEW)]
        else:
            room.overwrites = [o for o in room.overwrites if o["id"] != "13"]
        _forget_hidden_threads(s)
        return "CHANNEL_UPDATE", channel_payload("200", room)

    return change


def test_a_room_the_bot_cannot_view_leaves_the_basis_with_its_threads() -> None:
    """Discord sends such a room masked, with one overwrite that hides it from everyone,
    and a read omits it. Folding the mask would say that nobody outside can view the room;
    instead it has no facts, as after a read. A room sent as it is, with overwrites that
    shut the bot out, leaves in the same way."""
    basis = basis_of(_base().read())
    masked = masked_payload("200", _base().channels["200"])
    after = fold(basis, "CHANNEL_UPDATE", masked, now=NOW)
    assert isinstance(after, AudienceBasis)
    assert after.channels.keys() == {"201"}, "room 200 and its thread 300 are gone"
    assert rooms(after, POLICY).keys() == {"201"}
    assert fold(basis, "CHANNEL_CREATE", {**masked, "id": "202"}, now=NOW) is basis
    seen_again = {**channel_payload("200", _base().channels["200"]), "flags": 0}
    back = fold(after, "CHANNEL_UPDATE", seen_again, now=NOW)
    assert isinstance(back, AudienceBasis)
    assert back.channels.keys() == {"200", "201"}

    for by_name in (False, True):
        server = _base()
        kind, payload = _shut_out(by_name)(server)
        assert fold(basis, kind, payload, now=NOW) == after, "exactly as when masked"
        assert after == basis_of(server.read()), "as a read leaves it"
        created = fold(basis, "CHANNEL_CREATE", {**payload, "id": "202"}, now=NOW)
        assert created is basis, "a new room the bot cannot view never enters"


def test_a_category_the_bot_cannot_view_is_taken_as_it_comes_and_keeps_its_rooms() -> None:
    """A category decides no room's facts, and a room in it has its own overwrites."""
    server = _base()
    hidden = [overwrite(GUILD, 0, deny=VIEW)]
    server.channels["250"] = Channel(4, "area", hidden)
    server.channels["200"].category = "250"
    basis = basis_of(server.read())
    renamed = Channel(4, "renamed", hidden)
    for payload in (channel_payload("250", renamed), masked_payload("250", renamed)):
        after = fold(basis, "CHANNEL_UPDATE", payload, now=NOW)
        assert isinstance(after, AudienceBasis), payload
        assert {"200", "300"} <= after.channels.keys(), "its room and the room's thread stay"
        assert rooms(after, POLICY) == rooms(basis, POLICY), "with their rows"
    assert fold(basis, "CHANNEL_UPDATE", channel_payload("250", renamed), now=NOW) == replace(
        basis, channels={**basis.channels, "250": replace(basis.channels["250"], name="renamed")}
    ), "taken as it comes"


def _bot_member(
    change: Callable[[Member], None], kind: str = "GUILD_MEMBER_UPDATE"
) -> Callable[[Server], Event]:
    def event(s: Server) -> Event:
        change(s.members[BOT])
        return kind, member_payload(BOT, s.members[BOT])

    event.__name__ = f"{kind}:{change.__name__}"
    return event


def _loses_its_role(m: Member) -> None:
    m.roles = []


def _gains_a_role(m: Member) -> None:
    m.roles = ["13", "10"]


def _timed_out(m: Member) -> None:
    m.timeout = RUNNING_TIMEOUT


def _bot_leaves(s: Server) -> Event:
    del s.members[BOT]
    return "GUILD_MEMBER_REMOVE", {"guild_id": GUILD, "user": {"id": BOT, "username": "x"}}


def _role_bits(role_id: str, bits: int) -> Callable[[Server], Event]:
    def event(s: Server) -> Event:
        s.roles[role_id] = bits
        return "GUILD_ROLE_UPDATE", role_payload(role_id, bits)

    event.__name__ = f"role {role_id} to {bits}"
    return event


def _bot_role_deleted(s: Server) -> Event:
    _strip_role(s, "13")
    return "GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": "13"}


def _bot_owns(s: Server) -> Event:
    s.owner = BOT
    return "GUILD_UPDATE", guild_payload(s)


def _bot_hands_over(s: Server) -> Event:
    s.owner = "100"
    return "GUILD_UPDATE", guild_payload(s)


@pytest.mark.parametrize(
    ("start", "change"),
    [
        (None, _bot_member(_loses_its_role)),
        (None, _bot_member(_gains_a_role)),
        (None, _bot_member(_timed_out)),
        (None, _bot_member(_gains_a_role, "GUILD_MEMBER_ADD")),  # sent again, changed
        (None, _bot_leaves),
        (None, _role_bits("13", 0)),  # a role the bot holds loses its bits
        (None, _role_bits("13", ADMIN)),  # or gains some
        (None, _role_bits(GUILD, 0)),  # @everyone loses its bits
        (None, _role_bits(GUILD, VIEW | READ | SEND)),  # or gains some
        (None, _bot_role_deleted),
        (None, _bot_owns),  # the owner moves to the bot
        (_bot_owns, _bot_hands_over),  # and from it
    ],
    ids=lambda v: v.__name__.strip("_") if callable(v) else None,
)
def test_an_event_that_may_change_which_rooms_the_bot_sees_is_not_folded(
    start: Callable[[Server], Event] | None, change: Callable[[Server], Event]
) -> None:
    """A read omits every room the bot cannot view, and once it cannot view one Discord
    sends it nothing more about it. When the bot gains a view, rooms exist that the basis
    never had. Either way the basis no longer says what a read would."""
    server = _base()
    if start is not None:
        start(server)
    basis = basis_of(server.read())
    kind, payload = change(server)
    assert fold(basis, kind, payload, now=NOW) == Unfoldable(OWN_VIEW)


def test_with_the_bot_missing_from_the_members_no_room_or_role_change_is_folded() -> None:
    """What the bot sees cannot be known then; a change to another member still folds.
    (Without its own id, no change folds at all: `_fold_one` checks each kind.)"""
    read = basis_of(_base().read())
    basis = replace(read, members={k: m for k, m in read.members.items() if k != BOT})
    for change in (_open_room, _new_room, _role_gains_bits, _delete_internal_role):
        kind, payload = change(_base())
        assert fold(basis, kind, payload, now=NOW) == Unfoldable(OWN_VIEW), change.__name__
    kind, payload = _promote(_base())
    assert isinstance(fold(basis, kind, payload, now=NOW), AudienceBasis)


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        ("GUILD_MEMBER_UPDATE", {**member_payload("102", Member([])), "nick": "new"}),
        ("GUILD_MEMBER_UPDATE", {**member_payload(BOT, Member(["13"], bot=True)), "nick": "d"}),
        ("GUILD_MEMBER_ADD", member_payload(BOT, Member(["13"], bot=True))),  # sent again
        ("GUILD_MEMBER_REMOVE", {"guild_id": GUILD, "user": {"id": "999"}}),
        ("GUILD_ROLE_UPDATE", role_payload("10", VIEW | READ)),
        ("GUILD_ROLE_UPDATE", role_payload("13", VIEW | READ)),
        ("CHANNEL_UPDATE", {**channel_payload("200", _base().channels["200"]), "topic": "t"}),
        ("CHANNEL_DELETE", {"id": "299", "guild_id": GUILD, "type": 0}),
        ("GUILD_UPDATE", guild_payload(_base())),
    ],
)
def test_an_event_that_changes_no_input_returns_the_same_basis(
    kind: str, payload: dict[str, Any]
) -> None:
    basis = basis_of(_base().read())
    assert fold(basis, kind, payload, now=NOW) is basis
    unknown = replace(basis, own_id=None)
    assert fold(unknown, kind, payload, now=NOW) is unknown, "also without the bot's own id"


@pytest.mark.parametrize(
    ("kind", "payload", "reason"),
    [
        ("GUILD_MEMBER_ADD", {"guild_id": GUILD, "roles": []}, "member_user_missing"),
        ("GUILD_MEMBER_UPDATE", member_payload("102", Member(["77"])), "member_role_unresolved"),
        (
            "GUILD_MEMBER_UPDATE",
            {**member_payload("102", Member([])), "communication_disabled_until": "soon"},
            "timeout",
        ),
        ("GUILD_MEMBER_REMOVE", {"guild_id": GUILD, "user": {"id": "100"}}, "owner_not_a_member"),
        (
            "GUILD_ROLE_CREATE",
            {"guild_id": GUILD, "role": {"id": "12", "permissions": 8}},
            "role_permissions_missing",
        ),
        ("GUILD_ROLE_UPDATE", {"guild_id": GUILD}, "role_missing"),
        ("GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": "77"}, "role_unknown"),
        ("GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": GUILD}, "everyone_role"),
        ("CHANNEL_CREATE", {"id": "202", "type": 0, "name": "n"}, "overwrites_missing"),
        (
            "CHANNEL_UPDATE",
            {**channel_payload("200", _base().channels["200"]), "type": "0"},
            "channel_type_missing",
        ),
        (
            "CHANNEL_UPDATE",
            {**channel_payload("200", _base().channels["200"]), "flags": "0"},
            "channel_flags_missing",
        ),
        ("CHANNEL_DELETE", {"guild_id": GUILD}, "channel_id_missing"),
        ("GUILD_UPDATE", {"id": "901", "owner_id": "101"}, "guild_id_mismatch"),
        ("GUILD_UPDATE", {"id": GUILD, "owner_id": "999"}, "owner_not_a_member"),
        ("GUILD_UPDATE", {"id": GUILD}, "owner_id_missing"),
        ("THREAD_CREATE", {"id": "301", "guild_id": GUILD}, "not_an_audience_event"),
    ],
)
def test_an_event_the_basis_cannot_take_with_certainty_is_unfoldable(
    kind: str, payload: dict[str, Any], reason: str
) -> None:
    assert fold(basis_of(_base().read()), kind, payload, now=NOW) == Unfoldable(reason)


def test_every_audience_event_of_the_sync_is_folded() -> None:
    assert FOLDED_EVENTS == AUDIENCE_EVENTS
    assert audience_shadow.MAX_EVENTS == MAX_SEEN_KEYS


# --- measuring a read against the fold ------------------------------------------------------


def _measure(
    events: list[Event],
    read: Server,
    *,
    base: Server | None = None,
    base_policy: Policy = POLICY,
    policy: Policy = POLICY,
    lost: str | None = None,
    max_computes: int = 16,
) -> ShadowReport:
    base_snapshot = (base or _base()).read()
    read_snapshot = read.read()

    def stored(snapshot: GuildSnapshot, p: Policy) -> Mapping[str, Any]:
        return basis_of(snapshot).rooms(
            internal_role_ids=p[0], team_role_ids=p[1], team_room_ids=p[2]
        )

    return measure(
        base=base_snapshot,
        base_rooms=stored(base_snapshot, base_policy),
        base_policy=base_policy,
        base_own_id=BOT,
        events=[ShadowEvent(kind, payload, NOW) for kind, payload in events],
        lost=lost,
        read=read_snapshot,
        read_rooms=stored(read_snapshot, policy),
        policy=policy,
        max_computes=max_computes,
    )


def test_a_read_that_agrees_with_the_folded_events_compares_equal() -> None:
    server = _base()
    report = _measure(
        [
            _promote(server),
            ("GUILD_MEMBER_UPDATE", member_payload("101", Member(["10"], nick="n"))),
        ],
        server,
    )
    assert report.status == "compared"
    assert report.folded == {"GUILD_MEMBER_UPDATE": 2}
    assert (report.rooms_compared, report.equal, report.more_open, report.more_closed) == (
        3,
        3,
        0,
        0,
    )
    assert (report.step2_fallback, report.step2_closed, report.step2_left_to_read) == (False, 0, 1)
    assert report.step2_unsafe == 0 and report.computes == 1, "a nickname runs no room rule"


def test_a_change_no_event_told_of_shows_as_a_room_more_open_than_the_read() -> None:
    server = _base()
    _open_room(server)  # no event: the shadow still has the old overwrites
    report = _measure([], server)
    assert report.more_open == 2, "room 200 and its private thread"
    assert dict(report.open_rooms) == {"200": ("contained",), "300": ("contained",)}
    assert report.computes == 0, "nothing folded: the base read's own facts"


def test_a_room_the_read_omits_is_more_open_and_counted_apart() -> None:
    """A read omits a room the bot can no longer view. The fold still has its row, which
    is more open than no row, but no fact of the room was contradicted."""
    server = _base()
    del server.channels["200"]  # no event told of it
    server.threads.clear()
    report = _measure([], server)
    assert (report.more_open, report.more_open_no_row) == (1, 1)
    assert dict(report.open_rooms) == {"200": ("contained", "narrow")}
    assert report.threads_unmatched == 1


def test_the_next_step_keeps_a_room_closed_until_the_read_opens_it() -> None:
    server = _base()
    closes = _open_room(server)
    server.channels["200"].overwrites = _base().channels["200"].overwrites
    reopens = ("CHANNEL_UPDATE", channel_payload("200", server.channels["200"]))
    report = _measure([closes, reopens], server)
    assert (report.more_open, report.step2_closed, report.step2_left_to_read) == (0, 2, 2)
    assert report.step2_unsafe == 0 and report.step2_exact
    spread = _measure([closes, reopens], server, max_computes=1)
    assert (spread.step2_closed, spread.step2_exact, spread.computes) == (0, False, 1)


def test_what_cannot_be_compared_says_why_and_the_next_step_would_withdraw() -> None:
    server = _base()
    unfoldable = _measure(
        [("GUILD_ROLE_DELETE", {"guild_id": GUILD, "role_id": "77"}), _promote(server)], server
    )
    assert (unfoldable.status, unfoldable.unfoldable, unfoldable.not_folded) == (
        "unfoldable",
        {"role_unknown": 1},
        1,
    )
    assert unfoldable.step2_fallback and unfoldable.rooms_compared == 0
    lost = _measure([], _base(), lost="disconnect")
    assert (lost.status, lost.lost, lost.step2_fallback) == ("lost", "disconnect", True)
    changed = _measure([], _base(), base_policy=(("10", "11"), (), ()))
    assert (changed.status, changed.policy_changed, changed.step2_fallback) == (
        "compared",
        True,
        True,
    )
    assert changed.more_open == 0 and changed.computes == 1


def test_threads_in_only_one_of_the_two_are_counted_apart() -> None:
    server = _base()
    server.threads = {"301": (11, "201")}  # 300 archived, 301 opened: thread events
    report = _measure([], server)
    assert (report.threads_unmatched, report.more_open, report.rooms_compared) == (2, 0, 2)


def test_tighten_only_closes_and_opens_says_when_only_a_read_may_write() -> None:
    old = {
        "a": RoomRow(False, False, True),
        "b": RoomRow(True, False, False),
        "c": RoomRow(False, False, False),
    }
    new = {
        "a": RoomRow(True, False, False),
        "b": RoomRow(False, True, False),
        "d": RoomRow(False, False, False),
    }
    assert tighten(old, new) == {"a": RoomRow(True, False, False), "b": RoomRow(True, True, False)}
    assert more_open_facts(RoomRow(True, True, False), None) == ("known",)
    assert more_open_facts(None, RoomRow(False, False, False)) == ()

    assert not opens(old, tighten(old, new)), "a write that may only close opens nothing"
    assert not opens(old, {"a": RoomRow(True, False, False)}), "closing, or a room that leaves"
    assert opens(old, {"b": RoomRow(False, False, False)}), "a fact of a stored row opens"
    assert opens(old, {**old, "d": RoomRow(True, True, False)}), "a room with no stored row"


# --- the shadow never touches the real path ---------------------------------------------


async def test_the_tap_only_appends_and_the_measurement_runs_in_another_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def no_fold(*_: Any, **__: Any) -> Any:
        raise AssertionError("folded in the tap")

    measured_in: list[int] = []
    kinds: list[list[str]] = []

    def measured(**kwargs: Any) -> ShadowReport:
        measured_in.append(threading.get_ident())
        kinds.append([e.kind for e in kwargs["events"]])
        return ShadowReport(status="compared")

    monkeypatch.setattr(audience_shadow, "fold", no_fold)
    monkeypatch.setattr(audience_shadow, "measure", measured)
    shadow, tenant = ShadowFold(), uuid.uuid4()
    snapshot = _base().read()
    shadow.published(tenant, 900, snapshot, {}, POLICY, own_id=BOT)
    await shadow.settle()
    shadow.event(tenant, "GUILD_MEMBER_UPDATE", member_payload("102", Member([])), lambda: NOW)
    with capture_logs() as logs:
        shadow.published(tenant, 900, snapshot, {}, POLICY, own_id=BOT)
        await shadow.settle()
    assert kinds == [[], ["GUILD_MEMBER_UPDATE"]]
    assert measured_in and threading.get_ident() not in measured_in, "off the event loop"
    assert not shadow._failures, "the tap folded nothing"  # pyright: ignore[reportPrivateUsage]
    line = next(e for e in logs if e["event"] == "discord.audience.shadow_fold")
    assert line["events"] == {"GUILD_MEMBER_UPDATE": 1} and line["guild_id"] == "900"


async def test_a_failing_shadow_never_raises_and_logs_each_kind_of_failure_once() -> None:
    async def broken(_job: Any) -> ShadowReport:
        raise RuntimeError("broken")

    def broken_clock() -> datetime:
        raise ValueError("no clock")

    shadow, tenant = ShadowFold(run=broken), uuid.uuid4()
    snapshot = _base().read()
    with capture_logs() as logs:
        for _ in range(2):
            shadow.published(tenant, 900, snapshot, {}, POLICY, own_id=BOT)
            await shadow.settle()
            shadow.event(tenant, "GUILD_MEMBER_UPDATE", {}, broken_clock)
    failed = [
        (e["stage"], e["err_type"]) for e in logs if e["event"] == "discord.audience.shadow_failed"
    ]
    assert failed == [("measure", "RuntimeError"), ("event", "ValueError")]
    assert shadow._failures == {"measure": 2, "event": 2}  # pyright: ignore[reportPrivateUsage]


async def test_a_read_published_during_a_measurement_waits_and_is_compared_by_itself() -> None:
    """One measurement runs per server and the reads that come meanwhile wait their turn,
    each with the events before it. So a change no event told of shows at its own read,
    also when a later event brings the fold back into agreement before the next read."""
    gate = asyncio.Event()
    told: list[str] = []

    async def slow(job: Callable[[], ShadowReport]) -> ShadowReport:
        await gate.wait()
        return job()

    def publish(server: Server) -> None:
        snapshot = server.read()
        facts = basis_of(snapshot).rooms(
            internal_role_ids=POLICY[0], team_role_ids=POLICY[1], team_room_ids=POLICY[2]
        )
        shadow.published(tenant, 900, snapshot, facts, POLICY, own_id=BOT)

    shadow = ShadowFold(run=slow, max_pending=2, on_report=lambda _t, r: told.append(r.status))
    tenant, server = uuid.uuid4(), _base()
    publish(server)  # no read before: nothing to compare
    await asyncio.sleep(0)  # its measurement starts, and waits at the gate
    late = _open_room(server)  # Discord changed; the event is not delivered yet
    publish(server)  # waits its turn
    shadow.event(tenant, late[0], late[1], lambda: NOW)  # the event, after that read
    publish(server)  # waits too: the fold agrees again by now
    publish(server)  # the queue is full: not compared, and it says so
    assert told == ["skipped"]
    with capture_logs() as logs:
        gate.set()
        await shadow.settle()
    lines = [
        (e["status"], e["more_open"], e["events"])
        for e in logs
        if e["event"] == "discord.audience.shadow_fold"
    ]
    assert lines == [
        ("no_read", 0, {}),
        ("compared", 2, {}),
        ("compared", 0, {"CHANNEL_UPDATE": 1}),
    ]
    assert told == ["skipped", "no_read", "compared", "compared"]
    assert next(e["skipped"] for e in logs if e["event"].endswith("shadow_fold")) == 1


async def test_too_many_events_give_up_that_interval() -> None:
    gate = asyncio.Event()

    async def slow(job: Callable[[], ShadowReport]) -> ShadowReport:
        await gate.wait()
        return job()

    def member_update() -> None:
        payload = member_payload("102", Member([]))
        shadow.event(tenant, "GUILD_MEMBER_UPDATE", payload, lambda: NOW)

    shadow, tenant = ShadowFold(run=slow, max_events=2), uuid.uuid4()
    snapshot = _base().read()
    gate.set()
    shadow.published(
        tenant, 900, snapshot, {}, POLICY, own_id=BOT
    )  # no read before: nothing to compare
    await shadow.settle()

    for _ in range(3):
        member_update()
    with capture_logs() as logs:
        shadow.published(tenant, 900, snapshot, {}, POLICY, own_id=BOT)
        await shadow.settle()
    line = next(e for e in logs if e["event"] == "discord.audience.shadow_fold")
    assert (line["status"], line["lost"], line["skipped"]) == ("lost", "too_many_events", 0)
    assert line["events"] == {"GUILD_MEMBER_UPDATE": 3}, "every event is counted, kept or not"


@pytest.mark.timeout(5)
async def test_settle_returns_after_a_measurement_cancelled_before_it_ran() -> None:
    """Such a task never removes itself; waiting on it must not spin."""
    shadow, snapshot = ShadowFold(), _base().read()
    before = asyncio.all_tasks()
    shadow.published(uuid.uuid4(), 900, snapshot, {}, POLICY, own_id=BOT)
    (task,) = asyncio.all_tasks() - before
    task.cancel()
    while not task.done():
        await asyncio.sleep(0)
    await shadow.settle()
