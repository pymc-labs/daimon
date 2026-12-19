"""Gateway receipt and permission-bearing dispatch classification."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal, Protocol, cast
from uuid import UUID

from daimon.core.audience_facts import is_client_name
from daimon.core.channel_visibility import (
    DISCORD_ADMINISTRATOR,
    DISCORD_READ_HISTORY,
    DISCORD_VIEW_CHANNEL,
)

from discord import AuditLogAction, utils

if TYPE_CHECKING:
    from daimon.core.stores.audience_facts import StoredRoom

    import discord
    from discord.gateway import DiscordWebSocket
    from discord.state import ConnectionState

    from .audience_rest import GuildSnapshot, ParsedScan

Decision = Literal["yes", "no", "unknown"]


@dataclass(frozen=True)
class SignedNotice:
    n: int
    kind: str
    guild_id: int | None
    tenant_id: UUID | None
    payload: object


class SignedSink(Protocol):
    def offer(self, notice: SignedNotice) -> bool: ...


class DiscardSignedSink:
    def offer(self, notice: SignedNotice) -> bool:
        return True


@dataclass(frozen=True)
class GatewayState:
    allowed_available: frozenset[int]
    members_intent: bool
    bot_user_id: str | None
    connected: bool
    leased: bool
    hook_current: bool
    socket_epoch: int


@dataclass(frozen=True)
class WriterState:
    mirror_version: int
    mirror_active: int
    raw_version: int
    raw_due: bool
    raw_active: int
    ordinary_version: int
    retirement_due: bool
    retirement_active: int
    closure_due: bool
    closure_active: int


@dataclass(frozen=True)
class ReadyAllocation:
    t: UUID
    k: int
    S: datetime
    epoch: int
    socket_epoch: int
    owner_key: int
    bot_user_id: str


@dataclass(frozen=True)
class ScanTicket:
    n: int
    guild_id: int
    tenant_id: UUID
    allocation: ReadyAllocation


@dataclass(frozen=True)
class CertifiedProjection:
    guild_id: str
    owner_id: str
    bot_user_id: str
    roles: Mapping[str, int]
    members: Mapping[str, tuple[bool, tuple[str, ...]]]
    channels: Mapping[str, tuple[int, str | None, bool, tuple[tuple[int, str, int, int], ...]]]
    categories: Mapping[str, str]

    def __post_init__(self) -> None:
        object.__setattr__(self, "roles", MappingProxyType(dict(self.roles)))
        object.__setattr__(self, "members", MappingProxyType(dict(self.members)))
        object.__setattr__(self, "channels", MappingProxyType(dict(self.channels)))
        object.__setattr__(self, "categories", MappingProxyType(dict(self.categories)))


@dataclass(frozen=True)
class EventEffect:
    guild_id: int | None
    decision: Decision


class SignedObservationHandle:
    def __init__(self, *, sink: SignedSink | None = None) -> None:
        self.issued = 0
        self.lost_through = 0
        self.stopped = False
        self.gateway_at = 0.0
        self.socket_epoch = 0
        self.sink = DiscardSignedSink() if sink is None else sink
        self.ready: dict[UUID, ReadyAllocation] = {}
        self.writers: dict[UUID, WriterState] = {}
        self.gateway_state: GatewayState | None = None
        self._state: ConnectionState | None = None
        self._state_wrapper: Callable[[DiscordWebSocket], None] | None = None
        self._socket: DiscordWebSocket | None = None
        self._receive_wrapper: Callable[[str], None] | None = None

    def _offer(
        self, kind: str, guild_id: int | None, tenant_id: UUID | None, payload: object
    ) -> None:
        self.issued += 1
        if not self.sink.offer(SignedNotice(self.issued, kind, guild_id, tenant_id, payload)):
            self.lost_through = self.issued

    def frame(self, data: str) -> None:
        self._offer("frame", None, None, data)

    def ownership_probe_failed(self) -> None:
        self._offer("ownership_probe_failed", None, None, None)

    def ownership_discarding(self) -> None:
        self._offer("ownership_discarding", None, None, None)

    def ownership_restored(self) -> None:
        self._offer("ownership_restored", None, None, None)

    def gateway_changed(self, state: GatewayState) -> None:
        self._offer("gateway_changed", None, None, None)

    def invalidate(self, t: UUID, reason: str) -> None:
        self._offer("invalidate", None, t, None)

    def writers_changed(self, t: UUID, state: WriterState) -> None:
        self._offer("writers_changed", None, t, None)

    def mirror_started(self, t: UUID) -> None:
        self._offer("mirror_started", None, t, None)

    def mirror_finished(self, t: UUID, *, ok: bool, is_reload: bool) -> None:
        self._offer("mirror_finished", None, t, None)

    def take_ready_allocation(self, G: int, t: UUID) -> ScanTicket | None:
        return None

    def parsed(self, ticket: ScanTicket, parsed_scan: ParsedScan) -> None:
        self._offer("parsed", ticket.guild_id, ticket.tenant_id, None)

    def abandon(self, ticket: ScanTicket) -> None:
        self._offer("abandon", ticket.guild_id, ticket.tenant_id, None)

    def published(
        self,
        t: UUID,
        ticket_or_none: ScanTicket | None,
        generation: int,
        raw: bool,
        roles: tuple[tuple[str, ...], tuple[str, ...], tuple[str, ...]],
        rooms: Mapping[str, StoredRoom],
        snapshot: GuildSnapshot,
    ) -> None:
        self._offer("published", int(snapshot.guild_id), t, None)

    def stop(self) -> None:
        if not self.stopped:
            self.stopped = True
            self._offer("stop", None, None, None)

    def _record_loss(self) -> None:
        self.issued += 1
        self.lost_through = self.issued


def guard_observation[R](
    handle: SignedObservationHandle | None, operation: Callable[[], R], *, default: R | None = None
) -> R | None:
    issued = handle.issued if handle is not None else 0
    try:
        return operation()
    except (Exception, asyncio.CancelledError):
        # The optional hook must leave both the ordinary path and caller cancellation alone.
        if handle is not None:
            if handle.issued == issued:
                handle.issued += 1
            handle.lost_through = handle.issued
        return default


def _install_socket(ws: DiscordWebSocket, handle: SignedObservationHandle) -> None:
    previous_receive = cast("Callable[[str], None]", ws.log_receive)
    old_socket = handle._socket  # pyright: ignore[reportPrivateUsage]
    old_wrapper = handle._receive_wrapper  # pyright: ignore[reportPrivateUsage]
    if old_socket is ws and previous_receive is old_wrapper:
        return
    if old_socket is not None and old_socket.log_receive is not old_wrapper:
        handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    if old_socket is not ws:
        handle.socket_epoch += 1

    def receive(data: str, /) -> None:
        if (
            handle._receive_wrapper is receive  # pyright: ignore[reportPrivateUsage]
            and ws.log_receive is receive
        ):
            guard_observation(handle, lambda: handle.frame(data))
        return previous_receive(data)

    ws.log_receive = receive  # pyright: ignore[reportAttributeAccessIssue]  # SDK passes str before decode
    handle._socket, handle._receive_wrapper = ws, receive  # pyright: ignore[reportPrivateUsage]
    if ws.log_receive is not receive:
        handle._record_loss()  # pyright: ignore[reportPrivateUsage]


def install_signed_observer(bot: discord.Client, handle: SignedObservationHandle) -> None:
    # The SDK exposes no hook between decompression and JSON decoding.
    state = bot._connection  # pyright: ignore[reportPrivateUsage]
    previous_update = state._update_references  # pyright: ignore[reportPrivateUsage]
    if state is not handle._state or previous_update is not handle._state_wrapper:  # pyright: ignore[reportPrivateUsage]
        if handle._state is not None:  # pyright: ignore[reportPrivateUsage]
            handle._record_loss()  # pyright: ignore[reportPrivateUsage]

        def update_references(ws: DiscordWebSocket) -> None:
            result = previous_update(ws)
            if (
                handle._state_wrapper is update_references  # pyright: ignore[reportPrivateUsage]
                and state._update_references is update_references  # pyright: ignore[reportPrivateUsage]
            ):
                guard_observation(handle, lambda: _install_socket(ws, handle))
            return result

        state._update_references = update_references  # pyright: ignore[reportPrivateUsage]
        handle._state, handle._state_wrapper = state, update_references  # pyright: ignore[reportPrivateUsage]
        if state._update_references is not update_references:  # pyright: ignore[reportPrivateUsage]
            handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    ws = bot.ws
    if ws is not None:  # pyright: ignore[reportUnnecessaryComparison]  # SDK sets None before connecting
        if handle._socket is not None and handle._socket is not ws:  # pyright: ignore[reportPrivateUsage]
            handle._record_loss()  # pyright: ignore[reportPrivateUsage]
        guard_observation(handle, lambda: _install_socket(ws, handle))


def signed_hook_current(bot: discord.Client, handle: SignedObservationHandle) -> bool:
    state = bot._connection  # pyright: ignore[reportPrivateUsage]
    ws = handle._socket  # pyright: ignore[reportPrivateUsage]
    if (
        state is handle._state  # pyright: ignore[reportPrivateUsage]
        and state._update_references is handle._state_wrapper  # pyright: ignore[reportPrivateUsage]
        and ws is not None
        and ws.log_receive is handle._receive_wrapper  # pyright: ignore[reportPrivateUsage]
        and bot.ws is ws
    ):
        return True
    handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    return False


_PERMISSION_MASK = DISCORD_ADMINISTRATOR | DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
_ID = re.compile(r"[1-9][0-9]*")
_ROOM_TYPES = frozenset({0, 2, 5, 13, 15, 16})
_THREAD_PARENTS = {10: {5}, 11: {0, 15, 16}, 12: {0}}
_COSMETIC_FLAGS = (1 << 1) | (1 << 4) | (1 << 15)


def _require(condition: bool) -> None:
    if not condition:
        raise ValueError("invalid dispatch input")


def _object(value: object) -> dict[str, object]:
    if not isinstance(value, dict):
        raise ValueError("expected object")
    return cast("dict[str, object]", value)


def _array(value: object) -> list[object]:
    if not isinstance(value, list):
        raise ValueError("expected array")
    return cast("list[object]", value)


def _id(value: object) -> str:
    if not isinstance(value, str) or not _ID.fullmatch(value):
        raise ValueError("expected canonical ID")
    return value


def _integer(value: object) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError("expected nonnegative integer")
    return value


def _boolean(value: object) -> bool:
    if not isinstance(value, bool):
        raise ValueError("expected boolean")
    return value


def _string(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("expected string")
    return value


def _timestamp(value: object) -> None:
    if value is not None:
        _require(datetime.fromisoformat(_string(value)).utcoffset() is not None)


def _bits(value: object) -> int:
    bits = _string(value)
    _require(bits.isascii() and bits.isdecimal())
    integer = int(bits)
    _require(integer < 1 << 63)
    return integer & _PERMISSION_MASK


def _supplied_ids(payload: Mapping[str, object], *fields: str) -> None:
    for field in fields:
        if field in payload:
            _id(payload[field])


def _guild_matches(payload: Mapping[str, object], guild_id: str | None) -> None:
    if "guild_id" in payload:
        _require(_id(payload["guild_id"]) == guild_id)


def _combine(*decisions: Decision) -> Decision:
    if "unknown" in decisions:
        return "unknown"
    return "yes" if "yes" in decisions else "no"


def _member(
    payload: dict[str, object],
    projection: CertifiedProjection | None,
    *,
    user: Mapping[str, object] | None = None,
    user_id: str | None = None,
    compare: bool,
) -> Decision:
    if "user" in payload:
        embedded = _object(payload["user"])
        if user is not None:
            _require(_id(user["id"]) == _id(embedded["id"]))
            if "bot" in user and "bot" in embedded:
                _require(_boolean(user["bot"]) == _boolean(embedded["bot"]))
        user = embedded
    member_id = _id(user["id"]) if user is not None else _id(user_id)
    _require(user_id is None or user_id == member_id)
    bot = _boolean(user.get("bot", False)) if user is not None else None
    _timestamp(payload.get("communication_disabled_until"))
    roles = (
        tuple(sorted({_id(role) for role in _array(payload["roles"])}))
        if "roles" in payload
        else None
    )
    if roles is not None and projection is not None:
        _require(all(role in projection.roles for role in roles))
    if not compare:
        return "no"
    if projection is None or roles is None or member_id not in projection.members:
        return "unknown"
    old_bot, old_roles = projection.members[member_id]
    roles_changed = tuple(role for role in roles if role != projection.guild_id) != old_roles
    return "yes" if roles_changed or (bot is not None and bot != old_bot) else "no"


def _role(
    payload: dict[str, object], projection: CertifiedProjection | None, *, compare: bool
) -> Decision:
    role_id, bits = _id(payload["id"]), _bits(payload["permissions"])
    if not compare:
        return "no"
    if projection is None or role_id not in projection.roles:
        return "unknown"
    return "yes" if bits != projection.roles[role_id] & _PERMISSION_MASK else "no"


def _flags(payload: dict[str, object]) -> None:
    _require(_integer(payload.get("flags", 0)) & ~_COSMETIC_FLAGS == 0)


def _overwrites(
    value: object, projection: CertifiedProjection | None
) -> tuple[tuple[int, str, int, int], ...]:
    targets: dict[tuple[int, str], tuple[int, int]] = {}
    for value_row in _array(value):
        row = _object(value_row)
        kind, target = _integer(row["type"]), _id(row["id"])
        _require(kind in (0, 1) and (kind, target) not in targets)
        if kind == 0 and projection is not None:
            _require(target in projection.roles)
        targets[kind, target] = (_bits(row["allow"]), _bits(row["deny"]))
    return tuple(
        (kind, target, allow, deny)
        for (kind, target), (allow, deny) in sorted(targets.items())
        if allow or deny
    )


def _channel(
    event: str,
    payload: dict[str, object],
    guild_id: str | None,
    projection: CertifiedProjection | None,
) -> Decision:
    _guild_matches(payload, guild_id)
    channel_id, kind = _id(payload["id"]), _integer(payload["type"])
    _flags(payload)
    if kind in (1, 3):
        _require(
            guild_id is None
            and not {"parent_id", "permission_overwrites", "thread_metadata"} & payload.keys()
        )
        return "no"
    _require(guild_id is not None and (kind in _ROOM_TYPES or kind == 4))
    _require("thread_metadata" not in payload)
    comparing = event == "CHANNEL_UPDATE"
    parent = _id(payload["parent_id"]) if payload.get("parent_id") is not None else None
    if parent is not None:
        _require(parent != channel_id and kind != 4)
        if projection is not None:
            category = projection.channels.get(parent)
            _require(category is not None and category[0] == 4)
    name = _string(payload["name"]) if comparing or "name" in payload else ""
    overwrites = (
        _overwrites(payload["permission_overwrites"], projection)
        if comparing or "permission_overwrites" in payload
        else ()
    )
    if not comparing:
        return "yes"
    if projection is None or channel_id not in projection.channels or "parent_id" not in payload:
        return "unknown"
    old_kind, old_parent, old_client, old_overwrites = projection.channels[channel_id]
    old = (
        old_kind,
        old_parent,
        old_client,
        tuple(
            sorted(
                (k, i, a & _PERMISSION_MASK, d & _PERMISSION_MASK)
                for k, i, a, d in old_overwrites
                if (a | d) & _PERMISSION_MASK
            )
        ),
    )
    current = (kind, None, kind in _ROOM_TYPES and is_client_name(name), overwrites)
    return "yes" if old != current or parent != projection.categories.get(channel_id) else "no"


def _thread(
    event: str,
    payload: dict[str, object],
    guild_id: str | None,
    projection: CertifiedProjection | None,
) -> Decision:
    _guild_matches(payload, guild_id)
    thread_id, kind, parent_id = (
        _id(payload["id"]),
        _integer(payload["type"]),
        _id(payload["parent_id"]),
    )
    _flags(payload)
    _require(guild_id is not None and kind in _THREAD_PARENTS and thread_id != parent_id)
    _require("permission_overwrites" not in payload)
    _supplied_ids(payload, "owner_id")
    old = projection.channels.get(thread_id) if projection else None
    if old is not None:
        _require((kind, parent_id) == old[:2])
    parent = projection.channels.get(parent_id) if projection is not None else None
    if parent is not None:
        _require(parent[0] in _THREAD_PARENTS[kind])
    if event == "THREAD_DELETE":
        if "thread_metadata" in payload:
            _boolean(_object(payload["thread_metadata"])["archived"])
        return "yes"
    if parent is None:
        return "unknown"
    archived = _boolean(_object(payload["thread_metadata"])["archived"])
    if "archived" in payload:
        _require(_boolean(payload["archived"]) == archived)
    if archived:
        _require(event == "THREAD_UPDATE" and old is not None)
        return "yes" if kind in (10, 11) else "no"
    return "no"


def _thread_members(
    rows: object,
    guild_id: str | None,
    projection: CertifiedProjection | None,
    *,
    thread_id: str | None = None,
) -> Decision:
    decision: Decision = "no"
    for value in _array(rows):
        row = _object(value)
        actual_thread, user_id = _id(row["id"]), _id(row["user_id"])
        _guild_matches(row, guild_id)
        _require(thread_id is None or actual_thread == thread_id)
        if "member" in row:
            member = _object(row["member"])
            _guild_matches(member, guild_id)
            decision = _combine(
                decision,
                _member(member, projection, user_id=user_id, compare=True),
            )
    return decision


def _thread_list(
    payload: dict[str, object], guild_id: str | None, projection: CertifiedProjection | None
) -> Decision:
    parents = (
        {_id(value) for value in _array(payload["channel_ids"])}
        if "channel_ids" in payload
        else None
    )
    present: set[str] = set()
    decision: Decision = "no"
    for value in _array(payload["threads"]):
        thread = _object(value)
        thread_id, parent = _id(thread["id"]), _id(thread["parent_id"])
        _require(thread_id not in present and (parents is None or parent in parents))
        present.add(thread_id)
        decision = _combine(decision, _thread("THREAD_LIST_SYNC", thread, guild_id, projection))
    for member in _array(payload["members"]):
        _require(_id(_object(member)["id"]) in present)
        decision = _combine(decision, _thread_members([member], guild_id, projection))
    if projection is None:
        return "unknown"
    if any(
        kind in (10, 11) and (parents is None or parent in parents) and key not in present
        for key, (kind, parent, _, _) in projection.channels.items()
    ):
        decision = _combine(decision, "yes")
    return decision


# Required resource fields identify each inert envelope before embedded authority is compared.
_RESOURCE_IDS: dict[str, tuple[str, ...]] = {
    "MESSAGE_CREATE": ("channel_id", "id"),
    "MESSAGE_UPDATE": ("channel_id", "id"),
    "MESSAGE_DELETE": ("channel_id", "id"),
    "MESSAGE_DELETE_BULK": ("channel_id",),
    "MESSAGE_REACTION_ADD": ("channel_id", "message_id", "user_id"),
    "MESSAGE_REACTION_REMOVE": ("channel_id", "message_id", "user_id"),
    "MESSAGE_REACTION_REMOVE_ALL": ("channel_id", "message_id"),
    "MESSAGE_REACTION_REMOVE_EMOJI": ("channel_id", "message_id"),
    "MESSAGE_POLL_VOTE_ADD": ("channel_id", "user_id", "message_id"),
    "MESSAGE_POLL_VOTE_REMOVE": ("channel_id", "user_id", "message_id"),
    "TYPING_START": ("channel_id", "user_id"),
    "INTERACTION_CREATE": ("id", "application_id"),
    "APPLICATION_COMMAND_PERMISSIONS_UPDATE": ("id", "application_id"),
    "PRESENCE_UPDATE": (),
    "USER_UPDATE": ("id",),
    "VOICE_STATE_UPDATE": ("user_id",),
    "VOICE_SERVER_UPDATE": (),
    "VOICE_CHANNEL_EFFECT_SEND": ("channel_id", "user_id"),
    "GUILD_EMOJIS_UPDATE": (),
    "GUILD_STICKERS_UPDATE": (),
    "GUILD_SOUNDBOARD_SOUND_CREATE": ("sound_id",),
    "GUILD_SOUNDBOARD_SOUND_UPDATE": ("sound_id",),
    "GUILD_SOUNDBOARD_SOUND_DELETE": ("sound_id",),
    "GUILD_SOUNDBOARD_SOUNDS_UPDATE": (),
    "GUILD_SCHEDULED_EVENT_CREATE": ("id",),
    "GUILD_SCHEDULED_EVENT_UPDATE": ("id",),
    "GUILD_SCHEDULED_EVENT_DELETE": ("id",),
    "GUILD_SCHEDULED_EVENT_USER_ADD": ("guild_scheduled_event_id", "user_id"),
    "GUILD_SCHEDULED_EVENT_USER_REMOVE": ("guild_scheduled_event_id", "user_id"),
    "STAGE_INSTANCE_CREATE": ("id", "channel_id"),
    "STAGE_INSTANCE_UPDATE": ("id", "channel_id"),
    "STAGE_INSTANCE_DELETE": ("id", "channel_id"),
    "INVITE_CREATE": ("channel_id",),
    "INVITE_DELETE": ("channel_id",),
    "WEBHOOKS_UPDATE": ("channel_id",),
    "GUILD_INTEGRATIONS_UPDATE": (),
    "INTEGRATION_CREATE": ("id",),
    "INTEGRATION_UPDATE": ("id",),
    "INTEGRATION_DELETE": ("id",),
    "GUILD_AUDIT_LOG_ENTRY_CREATE": ("id",),
    "AUTO_MODERATION_RULE_CREATE": ("id",),
    "AUTO_MODERATION_RULE_UPDATE": ("id",),
    "AUTO_MODERATION_RULE_DELETE": ("id",),
    "AUTO_MODERATION_ACTION_EXECUTION": ("rule_id", "user_id"),
}
_OPTIONAL_GUILD = frozenset(
    {
        "CHANNEL_PINS_UPDATE",
        "MESSAGE_CREATE",
        "MESSAGE_UPDATE",
        "MESSAGE_DELETE",
        "MESSAGE_DELETE_BULK",
        "MESSAGE_REACTION_ADD",
        "MESSAGE_REACTION_REMOVE",
        "MESSAGE_REACTION_REMOVE_ALL",
        "MESSAGE_REACTION_REMOVE_EMOJI",
        "MESSAGE_POLL_VOTE_ADD",
        "MESSAGE_POLL_VOTE_REMOVE",
        "TYPING_START",
        "INTERACTION_CREATE",
        "USER_UPDATE",
        "INVITE_CREATE",
        "INVITE_DELETE",
        "WEBHOOKS_UPDATE",
    }
)


def _user(payload: dict[str, object], projection: CertifiedProjection | None) -> Decision:
    user_id = _id(payload["id"])
    if "bot" in payload:
        bot = _boolean(payload["bot"])
        if projection is not None:
            if user_id == projection.bot_user_id and not bot:
                return "unknown"
            if user_id in projection.members and projection.members[user_id][0] != bot:
                return "unknown"
    return "no"


def _embedded(
    payload: dict[str, object],
    guild_id: str | None,
    projection: CertifiedProjection | None,
    *,
    member: bool = False,
    owner: bool = False,
) -> Decision:
    effects: list[Decision] = []
    users = [_object(payload[key]) for key in ("user", "author") if key in payload]
    if not member and "member" not in payload:
        effects.extend(_user(user, projection) for user in users)
    if len(users) == 2:
        _require(_id(users[0]["id"]) == _id(users[1]["id"]))
    if "owner_id" in payload and owner:
        owner_id = _id(payload["owner_id"])
        effects.append(
            "unknown" if projection is None else "yes" if owner_id != projection.owner_id else "no"
        )
    if "role" in payload:
        role = _object(payload["role"])
        _guild_matches(role, guild_id)
        effects.append(_role(role, projection, compare=True))
    if "roles" in payload and not member:
        roles = [_object(value) for value in _array(payload["roles"])]
        ids = {_id(role["id"]) for role in roles}
        _require(len(ids) == len(roles))
        for role in roles:
            _guild_matches(role, guild_id)
            existing = projection is not None and _id(role["id"]) in projection.roles
            effects.append(_role(role, projection, compare=not owner or existing))
        if owner and projection is not None and ids != set(projection.roles):
            effects.append("yes")
    if "guild" in payload:
        guild = _object(payload["guild"])
        _require(_id(guild["id"]) == guild_id)
        effects.append(_embedded(guild, guild_id, projection, owner=True))
    if "member" in payload:
        row = _object(payload["member"])
        _guild_matches(row, guild_id)
        effects.append(
            _member(
                row,
                projection,
                user=users[0] if users else None,
                user_id=_id(payload["user_id"]) if "user_id" in payload else None,
                compare=True,
            )
        )
    if "members" in payload and not member:
        for value in _array(payload["members"]):
            row = _object(value)
            _guild_matches(row, guild_id)
            effects.append(_member(row, projection, compare=True))
    if "mentions" in payload:
        for value in _array(payload["mentions"]):
            mention = _object(value)
            if "member" in mention:
                row = _object(mention["member"])
                _guild_matches(row, guild_id)
                effects.append(_member(row, projection, user=mention, compare=True))
            else:
                effects.append(_user(mention, projection))
    if "channel" in payload:
        channel = _object(payload["channel"])
        if "channel_id" in payload:
            _require(_id(channel["id"]) == _id(payload["channel_id"]))
        effects.append(_embedded_channel(channel, guild_id, projection))
    if "channels" in payload:
        effects.extend(
            _channel("CHANNEL_UPDATE", _object(value), guild_id, projection)
            for value in _array(payload["channels"])
        )
    if "thread" in payload:
        effects.append(_thread("THREAD_UPDATE", _object(payload["thread"]), guild_id, projection))
    return _combine(*effects)


def _embedded_channel(
    channel: dict[str, object], guild_id: str | None, projection: CertifiedProjection | None
) -> Decision:
    kind, channel_id = _integer(channel["type"]), _id(channel["id"])
    if kind in _THREAD_PARENTS and "parent_id" in channel:
        return _thread("THREAD_UPDATE", channel, guild_id, projection)
    if "permission_overwrites" in channel:
        return _channel("CHANNEL_UPDATE", channel, guild_id, projection)
    _guild_matches(channel, guild_id)
    _flags(channel)
    if kind in (1, 3):
        _require(guild_id is None)
        return "no"
    _require(kind in _ROOM_TYPES or kind == 4 or kind in _THREAD_PARENTS)
    has_authority = {"name", "parent_id", "thread_metadata"} & channel.keys()
    if projection is None or channel_id not in projection.channels:
        return "unknown" if has_authority else "no"
    old = projection.channels[channel_id]
    if kind in _THREAD_PARENTS:
        _require(kind == old[0])
        if "thread_metadata" not in channel:
            return "no"
        # A partial thread can report archive state without resupplying the parent.
        return _thread("THREAD_UPDATE", {**channel, "parent_id": old[1]}, guild_id, projection)
    projected_category = projection.categories.get(channel_id)
    parent = channel.get("parent_id", projected_category)
    if parent is not None:
        parent = _id(parent)
    if parent is not None:
        _require(parent != channel_id and kind != 4 and projection.channels[parent][0] == 4)
    client_changed = (
        "name" in channel
        and kind in _ROOM_TYPES
        and is_client_name(_string(channel["name"])) != old[2]
    )
    return "yes" if kind != old[0] or parent != projected_category or client_changed else "no"


def _resolved(
    payload: dict[str, object], guild_id: str | None, projection: CertifiedProjection | None
) -> Decision:
    effects: list[Decision] = []
    users = _object(payload.get("users", {}))
    members = _object(payload.get("members", {}))
    for key, value in users.items():
        user = _object(value)
        _require(_id(key) == _id(user["id"]))
        if key not in members:
            effects.append(_user(user, projection))
    for key, value in members.items():
        row = _object(value)
        _guild_matches(row, guild_id)
        effects.append(_member(row, projection, user=_object(users[key]), compare=True))
    for key, value in _object(payload.get("roles", {})).items():
        role = _object(value)
        _require(_id(key) == _id(role["id"]))
        _guild_matches(role, guild_id)
        effects.append(_role(role, projection, compare=True))
    for key, value in _object(payload.get("channels", {})).items():
        channel = _object(value)
        _require(_id(key) == _id(channel["id"]))
        effects.append(_embedded_channel(channel, guild_id, projection))
    return _combine(*effects)


def _audit(
    payload: dict[str, object], guild_id: str | None, projection: CertifiedProjection | None
) -> Decision:
    action = AuditLogAction(_integer(payload["action_type"]))
    target_id = payload["target_id"]
    target = _id(target_id) if target_id is not None else None
    decision: Decision = "no"
    for value in _array(payload.get("changes", [])):
        change = _object(value)
        field = _string(change["key"])
        if not {"old_value", "new_value"} & change.keys():
            raise ValueError("empty audit change")
        if action is AuditLogAction.guild_update and field == "owner_id":
            _require(target is not None and target == guild_id)
            _supplied_ids(change, "old_value")
            owner_id = _id(change["new_value"])
            if projection is None:
                decision = "unknown"
            elif owner_id != projection.owner_id:
                decision = _combine(decision, "yes")
        elif action is AuditLogAction.role_update and field == "permissions":
            if "old_value" in change:
                _bits(change["old_value"])
            decision = _combine(
                decision,
                _role({"id": target, "permissions": change["new_value"]}, projection, compare=True),
            )
        elif action is AuditLogAction.channel_update and field == "name":
            old_name = _string(change["old_value"])
            new_name = _string(change["new_value"])
            if projection is None or target is None or target not in projection.channels:
                decision = "unknown"
            elif projection.channels[target][0] in _ROOM_TYPES and (
                is_client_name(old_name) != is_client_name(new_name)
            ):
                decision = _combine(decision, "yes")
        elif field in {
            "owner_id",
            "permissions",
            "permission_overwrites",
            "allow",
            "deny",
            "$add",
            "$remove",
            "parent_id",
            "flags",
            "archived",
        } and action in {
            AuditLogAction.guild_update,
            AuditLogAction.channel_create,
            AuditLogAction.channel_update,
            AuditLogAction.channel_delete,
            AuditLogAction.overwrite_create,
            AuditLogAction.overwrite_update,
            AuditLogAction.overwrite_delete,
            AuditLogAction.member_update,
            AuditLogAction.member_role_update,
            AuditLogAction.role_create,
            AuditLogAction.role_update,
            AuditLogAction.role_delete,
            AuditLogAction.thread_create,
            AuditLogAction.thread_update,
            AuditLogAction.thread_delete,
        }:
            decision = _combine(decision, "unknown")
    if action in {
        AuditLogAction.channel_create,
        AuditLogAction.channel_delete,
        AuditLogAction.kick,
        AuditLogAction.ban,
        AuditLogAction.bot_add,
        AuditLogAction.role_create,
        AuditLogAction.role_delete,
        AuditLogAction.thread_delete,
    }:
        decision = _combine(decision, "yes" if target is not None else "unknown")
    elif action in {
        AuditLogAction.member_prune,
        AuditLogAction.member_role_update,
        AuditLogAction.overwrite_create,
        AuditLogAction.overwrite_update,
        AuditLogAction.overwrite_delete,
    }:
        decision = "unknown"
    return decision


def _resource(
    name: str,
    payload: dict[str, object],
    guild_id: str | None,
    projection: CertifiedProjection | None,
) -> Decision:
    for field in _RESOURCE_IDS[name]:
        _id(payload[field])
    _supplied_ids(payload, "user_id", "role_id", "rule_id", "application_id", "message_id")
    if payload.get("channel_id") is not None:
        _id(payload["channel_id"])
    match name:
        case "MESSAGE_DELETE_BULK":
            for value in _array(payload["ids"]):
                _id(value)
        case "MESSAGE_REACTION_ADD" | "MESSAGE_REACTION_REMOVE" | "MESSAGE_REACTION_REMOVE_EMOJI":
            emoji = _object(payload["emoji"])
            if emoji.get("id") is not None:
                _id(emoji["id"])
            else:
                _require(bool(_string(emoji["name"])))
        case "MESSAGE_POLL_VOTE_ADD" | "MESSAGE_POLL_VOTE_REMOVE":
            _integer(payload["answer_id"])
        case "INTERACTION_CREATE":
            _integer(payload["type"])
            interaction = _object(payload.get("data", {}))
            if "resolved" in interaction:
                return _resolved(_object(interaction["resolved"]), guild_id, projection)
        case "APPLICATION_COMMAND_PERMISSIONS_UPDATE":
            for value in _array(payload["permissions"]):
                command = _object(value)
                _id(command["id"])
                _require(_integer(command["type"]) in (1, 2, 3))
                _boolean(command["permission"])
        case "PRESENCE_UPDATE":
            return _user(_object(payload["user"]), projection)
        case "USER_UPDATE":
            return _user(payload, projection)
        case "VOICE_STATE_UPDATE":
            if payload["channel_id"] is not None:
                _id(payload["channel_id"])
        case "VOICE_SERVER_UPDATE":
            if payload["endpoint"] is not None:
                _string(payload["endpoint"])
        case "GUILD_EMOJIS_UPDATE" | "GUILD_STICKERS_UPDATE" | "GUILD_SOUNDBOARD_SOUNDS_UPDATE":
            fields = {
                "GUILD_EMOJIS_UPDATE": ("emojis", "id"),
                "GUILD_STICKERS_UPDATE": ("stickers", "id"),
                "GUILD_SOUNDBOARD_SOUNDS_UPDATE": ("soundboard_sounds", "sound_id"),
            }
            collection, field = fields[name]
            for value in _array(payload[collection]):
                _id(_object(value)[field])
        case "INVITE_CREATE" | "INVITE_DELETE":
            _require(bool(_string(payload["code"])))
        case "GUILD_AUDIT_LOG_ENTRY_CREATE":
            return _audit(payload, guild_id, projection)
        case (
            "AUTO_MODERATION_RULE_CREATE"
            | "AUTO_MODERATION_RULE_UPDATE"
            | "AUTO_MODERATION_RULE_DELETE"
        ):
            for field in ("exempt_roles", "exempt_channels"):
                for value in _array(payload.get(field, [])):
                    _id(value)
        case "AUTO_MODERATION_ACTION_EXECUTION":
            _integer(_object(payload["action"])["type"])
            _supplied_ids(payload, "alert_system_message_id")
        case _:
            pass
    return "no"


def _dispatch(
    name: str,
    payload: dict[str, object],
    guild_id: str | None,
    projection: CertifiedProjection | None,
) -> Decision:
    if (
        guild_id is None
        and name not in _OPTIONAL_GUILD
        and name not in {"CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE"}
    ):
        return "unknown"
    match name:
        case "GUILD_CREATE":
            return "unknown"
        case "GUILD_DELETE":
            if _boolean(payload.get("unavailable", False)):
                return "unknown"
            return _combine("yes", _embedded(payload, guild_id, projection, owner=True))
        case "GUILD_UPDATE":
            _id(payload["owner_id"])
            return _embedded(payload, guild_id, projection, owner=True)
        case (
            "GUILD_MEMBER_ADD"
            | "GUILD_MEMBER_REMOVE"
            | "GUILD_BAN_ADD"
            | "GUILD_BAN_REMOVE"
            | "GUILD_MEMBER_UPDATE"
        ):
            effect = _member(payload, projection, compare=name == "GUILD_MEMBER_UPDATE")
            base = (
                "yes"
                if name in {"GUILD_MEMBER_ADD", "GUILD_MEMBER_REMOVE", "GUILD_BAN_ADD"}
                else effect
            )
            return _combine(base, _embedded(payload, guild_id, projection, member=True))
        case "GUILD_MEMBERS_CHUNK":
            _require(_integer(payload["chunk_index"]) < _integer(payload["chunk_count"]))
            seen: set[str] = set()
            not_found = {_id(value) for value in _array(payload.get("not_found", []))}
            for value in _array(payload["members"]):
                row = _object(value)
                _guild_matches(row, guild_id)
                member_id = _id(_object(row["user"])["id"])
                _require(
                    member_id not in seen
                    and member_id not in not_found
                    and _member(row, projection, compare=True) == "no"
                )
                seen.add(member_id)
            if projection is None or not not_found.isdisjoint(projection.members):
                return "unknown"
            return "no"
        case "GUILD_ROLE_CREATE" | "GUILD_ROLE_UPDATE":
            effect = _role(
                _object(payload["role"]), projection, compare=name == "GUILD_ROLE_UPDATE"
            )
            _guild_matches(_object(payload["role"]), guild_id)
            return "yes" if name == "GUILD_ROLE_CREATE" else effect
        case "GUILD_ROLE_DELETE":
            _id(payload["role_id"])
            return _combine("yes", _embedded(payload, guild_id, projection))
        case "CHANNEL_CREATE" | "CHANNEL_UPDATE" | "CHANNEL_DELETE":
            return _combine(
                _channel(name, payload, guild_id, projection),
                _embedded(payload, guild_id, projection),
            )
        case "CHANNEL_PINS_UPDATE":
            _id(payload["channel_id"])
            _timestamp(payload.get("last_pin_timestamp"))
            return _embedded(payload, guild_id, projection)
        case "THREAD_CREATE" | "THREAD_UPDATE" | "THREAD_DELETE":
            effect = _thread(name, payload, guild_id, projection)
            if "member" in payload:
                effect = _combine(
                    effect,
                    _thread_members(
                        [payload["member"]], guild_id, projection, thread_id=_id(payload["id"])
                    ),
                )
            if "members" in payload:
                effect = _combine(
                    effect,
                    _thread_members(
                        payload["members"], guild_id, projection, thread_id=_id(payload["id"])
                    ),
                )
            return effect
        case "THREAD_LIST_SYNC":
            return _thread_list(payload, guild_id, projection)
        case "THREAD_MEMBER_UPDATE":
            return _thread_members([payload], guild_id, projection)
        case "THREAD_MEMBERS_UPDATE":
            thread_id = _id(payload["id"])
            _integer(payload["member_count"])
            for value in _array(payload.get("removed_member_ids", [])):
                _id(value)
            return _thread_members(
                payload.get("added_members", []), guild_id, projection, thread_id=thread_id
            )
        case _:
            if name not in _RESOURCE_IDS:
                return "unknown"
            return _combine(
                _resource(name, payload, guild_id, projection),
                _embedded(payload, guild_id, projection),
            )


def classify_frame(
    data: str, projections: Mapping[int, CertifiedProjection]
) -> tuple[EventEffect, ...]:
    guild: int | None = None
    try:
        frame = _object(utils._from_json(data))  # pyright: ignore[reportPrivateUsage]
        opcode = _integer(frame["op"])
        if opcode != 0:
            _require(frame.get("t") is None and frame.get("s") is None)
            if opcode == 1 and frame.get("d") is not None:
                _integer(frame["d"])
            healthy = opcode == 1 or (opcode == 11 and frame.get("d") is None)
            return (EventEffect(None, "no" if healthy else "unknown"),)
        name = _string(frame["t"])
        if name in ("READY", "RESUMED"):
            return (EventEffect(None, "unknown"),)
        payload = _object(frame["d"])
        guild_id = None
        if name in {"GUILD_CREATE", "GUILD_DELETE", "GUILD_UPDATE"}:
            guild_id = _id(payload["id"])
            _guild_matches(payload, guild_id)
        elif "guild_id" in payload:
            guild_id = _id(payload["guild_id"])
        elif name == "INTERACTION_CREATE" and "guild" in payload:
            guild_id = _id(_object(payload["guild"])["id"])
        if guild_id is not None:
            guild = int(guild_id)
        if "s" in frame:
            _integer(frame["s"])
        projection = projections.get(guild) if guild is not None else None
        if projection is not None:
            _require(projection.guild_id == guild_id)
        if name == "USER_UPDATE" and guild is None:
            mismatches = tuple(
                EventEffect(key, "unknown")
                for key, value in projections.items()
                if _user(payload, value) == "unknown"
            )
            if mismatches:
                return mismatches
        return (EventEffect(guild, _dispatch(name, payload, guild_id, projection)),)
    except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
        return (EventEffect(guild, "unknown"),)
