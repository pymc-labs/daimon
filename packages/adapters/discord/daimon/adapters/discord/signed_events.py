"""Gateway receipt and permission-bearing dispatch classification."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal, Protocol, cast
from uuid import UUID

from daimon.core.audience_facts import PUBLIC_THREAD_TYPES, is_client_name
from daimon.core.signed_contents import COSMETIC_CHANNEL_FLAGS as _COSMETIC_FLAGS
from daimon.core.signed_contents import PERMISSION_MASK as _PERMISSION_MASK
from daimon.core.signed_contents import ROLE_PERMISSION_MASK as _ROLE_PERMISSION_MASK
from daimon.core.signed_contents import ROOM_TYPES as _ROOM_TYPES
from daimon.core.signed_contents import THREAD_PARENT_TYPES as _THREAD_PARENTS
from daimon.core.signed_contents import (
    ScanFacts,
    is_canonical_id,
    preview_features,
)

from discord import ActivityType, EntitlementType, MessageType, utils

if TYPE_CHECKING:
    from daimon.core.stores.audience_facts import StoredRoom
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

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


_socket_provenance: ContextVar[tuple[SignedObservationHandle, DiscordWebSocket, int] | None] = (
    ContextVar("signed_socket_provenance", default=None)
)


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
    scan_facts: ScanFacts

    def __post_init__(self) -> None:
        object.__setattr__(self, "roles", MappingProxyType(dict(self.roles)))
        object.__setattr__(self, "members", MappingProxyType(dict(self.members)))
        object.__setattr__(self, "channels", MappingProxyType(dict(self.channels)))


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
        self._admission_scans: dict[asyncio.Event, int] = {}
        self.ready: dict[UUID, ReadyAllocation] = {}
        self.writers: dict[UUID, WriterState] = {}
        self.gateway_state: GatewayState | None = None
        self._state: ConnectionState | None = None
        self._state_wrapper: Callable[[DiscordWebSocket], None] | None = None
        self._socket: DiscordWebSocket | None = None
        self._receive_wrapper: Callable[[str], None] | None = None
        self._received_message_wrapper: Callable[[str | bytes], Awaitable[None]] | None = None

    def _socket_changed(self) -> None:
        pass

    def _offer(
        self, kind: str, guild_id: int | None, tenant_id: UUID | None, payload: object
    ) -> None:
        self.issued += 1
        if kind in {"ownership_probe_failed", "ownership_discarding", "stop"}:
            for crossed in self._admission_scans:
                crossed.set()
        if not self.sink.offer(SignedNotice(self.issued, kind, guild_id, tenant_id, payload)):
            self.lost_through = self.issued

    @contextmanager
    def watch_admission(self, guild_id: int) -> Iterator[asyncio.Event]:
        """Observe changes only while the caller collects one REST scan."""
        crossed = asyncio.Event()
        self._admission_scans[crossed] = guild_id
        try:
            yield crossed
        finally:
            del self._admission_scans[crossed]

    def frame(self, data: str) -> None:
        self._offer("frame", None, None, data)
        if not self._admission_scans:
            return
        try:
            effects = classify_frame(data, {})
        except Exception:
            for crossed in self._admission_scans:
                crossed.set()
            return
        for effect in effects:
            if effect.decision == "no":
                continue
            for crossed, guild_id in self._admission_scans.items():
                if effect.guild_id is None or effect.guild_id == guild_id:
                    crossed.set()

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


@asynccontextmanager
async def observed_write(
    factory: async_sessionmaker[AsyncSession], observer: SignedObservationHandle | None
) -> AsyncIterator[AsyncSession]:
    """Disqualify the observation stream if cancellation interrupts transaction exit."""
    entered = False
    body_cancel: asyncio.CancelledError | None = None
    try:
        async with factory.begin() as session:
            entered = True
            try:
                yield session
            except asyncio.CancelledError as error:
                body_cancel = error
                raise
    except asyncio.CancelledError as error:
        if entered and error is not body_cancel and observer is not None:
            guard_observation(observer, observer._record_loss)  # pyright: ignore[reportPrivateUsage]
        raise


def _message_processor(
    ws: DiscordWebSocket,
) -> Callable[[str | bytes], Awaitable[None]] | None:
    try:
        return ws.received_message
    except AttributeError:
        return None


def _install_socket(ws: DiscordWebSocket, handle: SignedObservationHandle) -> None:
    previous_receive = cast("Callable[[str], None]", ws.log_receive)
    previous_message = _message_processor(ws)
    old_socket = handle._socket  # pyright: ignore[reportPrivateUsage]
    old_receive = handle._receive_wrapper  # pyright: ignore[reportPrivateUsage]
    old_message = handle._received_message_wrapper  # pyright: ignore[reportPrivateUsage]
    receive_current = old_socket is ws and previous_receive is old_receive
    message_current = (
        old_socket is ws and old_message is not None and previous_message is old_message
    )
    if receive_current and message_current:
        return
    if old_socket is not None and (
        old_socket.log_receive is not old_receive
        or _message_processor(old_socket) is not old_message
    ):
        handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    replacement = old_socket is not ws
    if replacement:
        handle.socket_epoch += 1
    epoch = handle.socket_epoch

    if not receive_current:

        def receive(data: str, /) -> None:
            def observe() -> None:
                if (
                    handle._socket is ws  # pyright: ignore[reportPrivateUsage]
                    and handle.socket_epoch == epoch
                    and handle._receive_wrapper is receive  # pyright: ignore[reportPrivateUsage]
                    and ws.log_receive is receive
                ):
                    handle.frame(data)

            guard_observation(handle, observe)
            return previous_receive(data)

        ws.log_receive = receive  # pyright: ignore[reportAttributeAccessIssue]  # SDK passes str before decode
        installed_receive = receive
    else:
        installed_receive = previous_receive

    handle._socket = ws  # pyright: ignore[reportPrivateUsage]
    handle._receive_wrapper = installed_receive  # pyright: ignore[reportPrivateUsage]
    if not callable(previous_message):
        handle._received_message_wrapper = None  # pyright: ignore[reportPrivateUsage]
        handle._record_loss()  # pyright: ignore[reportPrivateUsage]
        return

    if not message_current:
        process_message = previous_message

        async def message(data: str | bytes, /) -> None:
            def provenance() -> tuple[SignedObservationHandle, DiscordWebSocket, int] | None:
                if handle._socket is not ws or handle.socket_epoch != epoch:  # pyright: ignore[reportPrivateUsage]
                    return None
                current = (handle, ws, epoch)
                if (
                    handle._received_message_wrapper is message  # pyright: ignore[reportPrivateUsage]
                    and ws.received_message is message
                ):
                    return current
                outer = _socket_provenance.get()
                if (
                    outer is not None
                    and outer[0] is handle
                    and outer[1] is ws
                    and outer[2] == epoch
                ):
                    return outer
                return None

            token = _socket_provenance.set(guard_observation(handle, provenance))
            try:
                return await process_message(data)
            finally:
                _socket_provenance.reset(token)

        ws.received_message = message
        installed_message = message
    else:
        installed_message = previous_message

    handle._received_message_wrapper = installed_message  # pyright: ignore[reportPrivateUsage]
    if ws.log_receive is not installed_receive or ws.received_message is not installed_message:
        handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    elif replacement:
        guard_observation(handle, handle._socket_changed)  # pyright: ignore[reportPrivateUsage]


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
        and handle._received_message_wrapper is not None  # pyright: ignore[reportPrivateUsage]
        and ws.received_message is handle._received_message_wrapper  # pyright: ignore[reportPrivateUsage]
        and bot.ws is ws
    ):
        return True
    handle._record_loss()  # pyright: ignore[reportPrivateUsage]
    return False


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
    if (
        not isinstance(value, str)
        or len(value) > 20
        or not is_canonical_id(value)
        or (len(value) == 20 and value > "18446744073709551615")
    ):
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
    _require(datetime.fromisoformat(_string(value)).utcoffset() is not None)


def _bits(value: object, *, mask: int = _PERMISSION_MASK) -> int:
    bits = _string(value)
    _require(bits.isascii() and bits.isdecimal())
    integer = int(bits)
    _require(integer < 1 << 63)
    return integer & mask


def _combine(*decisions: Decision) -> Decision:
    if "unknown" in decisions:
        return "unknown"
    return "yes" if "yes" in decisions else "no"


type _Object = dict[str, object]
type _Validator = Callable[[object], object]

_RECOGNIZED_KEYS = frozenset(
    {
        "guild_id",
        "guild",
        "features",
        "owner_id",
        "member",
        "members",
        "member_count",
        "added_members",
        "removed_member_ids",
        "user",
        "users",
        "user_id",
        "author",
        "target_user",
        "creator",
        "inviter",
        "recipients",
        "mentions",
        "bot",
        "username",
        "discriminator",
        "primary_guild",
        "roles",
        "role",
        "role_id",
        "role_ids",
        "permissions",
        "app_permissions",
        "permission_overwrites",
        "allow",
        "deny",
        "$add",
        "$remove",
        "channel",
        "channels",
        "channel_id",
        "channel_ids",
        "thread",
        "threads",
        "parent_id",
        "category",
        "category_id",
        "thread_metadata",
        "archived",
        "flags",
        "type",
        "id",
        "name",
        "resolved",
        "message",
        "referenced_message",
        "message_reference",
        "message_snapshots",
        "presence",
        "presences",
        "voice_states",
        "interaction",
        "interaction_metadata",
        "triggering_interaction_metadata",
    }
)
_CATEGORY = 4
_ORDINARY_CHANNELS = _ROOM_TYPES | {_CATEGORY}
_DM_CHANNELS = frozenset({1, 3})
_GLOBAL_UNKNOWN = (EventEffect(None, "unknown"),)
_GLOBAL_NO = (EventEffect(None, "no"),)


def _nullable(check: _Validator) -> _Validator:
    def validate(value: object) -> object:
        return None if value is None else check(value)

    return validate


def _one_of(*values: int) -> _Validator:
    allowed = frozenset(values)

    def validate(value: object) -> int:
        number = _integer(value)
        _require(number in allowed)
        return number

    return validate


def _one_of_strings(*values: str) -> _Validator:
    def validate(value: object) -> str:
        name = _string(value)
        _require(name in values)
        return name

    return validate


def _nonempty(value: object) -> str:
    name = _string(value)
    _require(bool(name))
    return name


def _ids(value: object) -> set[str]:
    rows = _array(value)
    ids = {_id(row) for row in rows}
    _require(len(ids) == len(rows))
    return ids


def _strings(value: object) -> None:
    for row in _array(value):
        _string(row)


def _supplied(payload: _Object, fields: Mapping[str, _Validator]) -> None:
    for field in payload.keys() & fields.keys():
        fields[field](payload[field])


def _channel_flags(value: object) -> None:
    _require(_integer(value) & ~_COSMETIC_FLAGS == 0)


def _archive(value: object) -> bool:
    row = _object(value)
    archived = _boolean(row["archived"])
    _supplied(row, _THREAD_METADATA_FIELDS)
    return archived


def _overwrite_type(value: object, *, audit: bool) -> int:
    if audit and isinstance(value, str) and value in ("0", "1"):
        return int(value)
    kind = _integer(value)
    _require(kind in (0, 1))
    return kind


def _overwrites(
    value: object,
    projection: CertifiedProjection | None,
    *,
    audit: bool = False,
) -> tuple[tuple[int, str, int, int], ...]:
    targets: dict[tuple[int, str], tuple[int, int]] = {}
    for value_row in _array(value):
        row = _object(value_row)
        kind, target = _overwrite_type(row["type"], audit=audit), _id(row["id"])
        _require((kind, target) not in targets)
        if kind == 0:
            _require(projection is not None and target in projection.roles)
        targets[kind, target] = (_bits(row["allow"]), _bits(row["deny"]))
    return tuple(
        (kind, target, allow, deny)
        for (kind, target), (allow, deny) in sorted(targets.items())
        if allow or deny
    )


def _projected_overwrites(
    row: tuple[int, str | None, bool, tuple[tuple[int, str, int, int], ...]],
) -> tuple[tuple[int, str, int, int], ...]:
    return tuple(
        sorted(
            (kind, target, allow & _PERMISSION_MASK, deny & _PERMISSION_MASK)
            for kind, target, allow, deny in row[3]
            if (allow | deny) & _PERMISSION_MASK
        )
    )


@dataclass(frozen=True)
class _Edge:
    kind: str
    shape: Literal["object", "nullable", "array", "map"] = "object"
    context: str = ""


@dataclass(frozen=True)
class _DispatchRule:
    kind: str
    required: tuple[str, ...] = ()
    scope: Literal["required", "optional", "guild", "session", "authenticated"] = "required"
    decision: Decision = "no"
    context: str = ""


def _registry[K, V](*groups: tuple[tuple[K, ...], V]) -> Mapping[K, V]:
    rules: dict[K, V] = {}
    for keys, value in groups:
        for key in keys:
            if key in rules:
                raise ValueError(f"duplicate rule: {key}")
            rules[key] = value
    return MappingProxyType(rules)


_DISPATCH_RULES = _registry(
    (("READY", "RESUMED"), _DispatchRule("session", scope="session", decision="unknown")),
    (("GUILD_CREATE",), _DispatchRule("guild", ("id",), "guild", "unknown")),
    (("GUILD_DELETE",), _DispatchRule("guild", ("id",), "guild", "yes", "delete")),
    (
        ("GUILD_UPDATE",),
        _DispatchRule("guild", ("id", "owner_id", "features"), "guild"),
    ),
    (
        ("GUILD_MEMBER_ADD",),
        _DispatchRule("member", ("user", "roles"), decision="yes", context="add"),
    ),
    (
        ("GUILD_MEMBER_REMOVE", "GUILD_BAN_ADD"),
        _DispatchRule("member", ("user",), decision="yes", context="remove"),
    ),
    (("GUILD_MEMBER_UPDATE",), _DispatchRule("member", ("user", "roles"))),
    (("GUILD_BAN_REMOVE",), _DispatchRule("member", ("user",), context="unban")),
    (("GUILD_MEMBERS_CHUNK",), _DispatchRule("chunk", ("members", "chunk_index", "chunk_count"))),
    (("GUILD_ROLE_CREATE",), _DispatchRule("role_event", ("role",), decision="yes", context="add")),
    (("GUILD_ROLE_UPDATE",), _DispatchRule("role_event", ("role",))),
    (("GUILD_ROLE_DELETE",), _DispatchRule("role_event", ("role_id",), decision="yes")),
    (("CHANNEL_CREATE",), _DispatchRule("channel", ("id", "type"), "optional", context="add_room")),
    (
        ("CHANNEL_UPDATE",),
        _DispatchRule("channel", ("id", "type"), "optional", context="full_room"),
    ),
    (
        ("CHANNEL_DELETE",),
        _DispatchRule("channel", ("id", "type"), "optional", context="delete_room"),
    ),
    (("CHANNEL_PINS_UPDATE",), _DispatchRule("pins", ("channel_id",), "optional")),
    (
        ("THREAD_CREATE",),
        _DispatchRule(
            "channel", ("id", "type", "parent_id", "thread_metadata"), context="add_thread"
        ),
    ),
    (
        ("THREAD_UPDATE",),
        _DispatchRule(
            "channel", ("id", "type", "parent_id", "thread_metadata"), context="full_thread"
        ),
    ),
    (
        ("THREAD_DELETE",),
        _DispatchRule("channel", ("id", "type", "parent_id"), context="delete_thread"),
    ),
    (("THREAD_LIST_SYNC",), _DispatchRule("thread_sync", ("threads", "members"))),
    (("THREAD_MEMBER_UPDATE",), _DispatchRule("thread_member", ("id", "user_id"))),
    (("THREAD_MEMBERS_UPDATE",), _DispatchRule("thread_members", ("id", "member_count"))),
    (
        ("MESSAGE_CREATE", "MESSAGE_UPDATE", "MESSAGE_DELETE"),
        _DispatchRule("message", ("id", "channel_id"), "optional"),
    ),
    (("MESSAGE_DELETE_BULK",), _DispatchRule("bulk_messages", ("channel_id", "ids"), "optional")),
    (
        ("MESSAGE_REACTION_ADD", "MESSAGE_REACTION_REMOVE"),
        _DispatchRule("reaction", ("channel_id", "message_id", "user_id", "emoji"), "optional"),
    ),
    (
        ("MESSAGE_REACTION_REMOVE_ALL",),
        _DispatchRule("reaction", ("channel_id", "message_id"), "optional"),
    ),
    (
        ("MESSAGE_REACTION_REMOVE_EMOJI",),
        _DispatchRule("reaction", ("channel_id", "message_id", "emoji"), "optional"),
    ),
    (
        ("MESSAGE_POLL_VOTE_ADD", "MESSAGE_POLL_VOTE_REMOVE"),
        _DispatchRule(
            "poll_vote", ("channel_id", "message_id", "user_id", "answer_id"), "optional"
        ),
    ),
    (("TYPING_START",), _DispatchRule("typing", ("channel_id", "user_id"), "optional")),
    (
        ("INTERACTION_CREATE",),
        _DispatchRule("interaction", ("id", "application_id", "type"), "optional"),
    ),
    (
        ("APPLICATION_COMMAND_PERMISSIONS_UPDATE",),
        _DispatchRule("command_permissions", ("id", "application_id", "permissions")),
    ),
    (("PRESENCE_UPDATE",), _DispatchRule("presence", ("user",))),
    (("USER_UPDATE",), _DispatchRule("user", ("id",), "authenticated")),
    (("VOICE_STATE_UPDATE",), _DispatchRule("voice", ("user_id", "channel_id"))),
    (("VOICE_SERVER_UPDATE",), _DispatchRule("voice_server", ("endpoint",))),
    (("VOICE_CHANNEL_EFFECT_SEND",), _DispatchRule("voice_effect", ("channel_id", "user_id"))),
    (("GUILD_EMOJIS_UPDATE",), _DispatchRule("emoji_list", ("emojis",))),
    (("GUILD_STICKERS_UPDATE",), _DispatchRule("sticker_list", ("stickers",))),
    (
        (
            "GUILD_SOUNDBOARD_SOUND_CREATE",
            "GUILD_SOUNDBOARD_SOUND_UPDATE",
            "GUILD_SOUNDBOARD_SOUND_DELETE",
        ),
        _DispatchRule("sound", ("sound_id",)),
    ),
    (("GUILD_SOUNDBOARD_SOUNDS_UPDATE",), _DispatchRule("sound_list", ("soundboard_sounds",))),
    (
        (
            "GUILD_SCHEDULED_EVENT_CREATE",
            "GUILD_SCHEDULED_EVENT_UPDATE",
            "GUILD_SCHEDULED_EVENT_DELETE",
        ),
        _DispatchRule("scheduled", ("id",)),
    ),
    (
        ("GUILD_SCHEDULED_EVENT_USER_ADD", "GUILD_SCHEDULED_EVENT_USER_REMOVE"),
        _DispatchRule("scheduled_user", ("guild_scheduled_event_id", "user_id")),
    ),
    (
        ("STAGE_INSTANCE_CREATE", "STAGE_INSTANCE_UPDATE", "STAGE_INSTANCE_DELETE"),
        _DispatchRule("stage", ("id", "channel_id")),
    ),
    (
        ("INVITE_CREATE", "INVITE_DELETE"),
        _DispatchRule("invite", ("channel_id", "code"), "optional"),
    ),
    (("WEBHOOKS_UPDATE",), _DispatchRule("webhooks", ("guild_id", "channel_id"))),
    (("GUILD_INTEGRATIONS_UPDATE",), _DispatchRule("integrations", ("guild_id",))),
    (("INTEGRATION_CREATE", "INTEGRATION_UPDATE"), _DispatchRule("integration", ("id",))),
    (("INTEGRATION_DELETE",), _DispatchRule("integration_delete", ("id",))),
    (("GUILD_AUDIT_LOG_ENTRY_CREATE",), _DispatchRule("audit", ("id", "action_type", "target_id"))),
    (
        (
            "AUTO_MODERATION_RULE_CREATE",
            "AUTO_MODERATION_RULE_UPDATE",
            "AUTO_MODERATION_RULE_DELETE",
        ),
        _DispatchRule("automod_rule", ("id",)),
    ),
    (
        ("AUTO_MODERATION_ACTION_EXECUTION",),
        _DispatchRule("automod_execution", ("rule_id", "user_id", "action")),
    ),
    (
        ("ENTITLEMENT_CREATE", "ENTITLEMENT_UPDATE", "ENTITLEMENT_DELETE"),
        _DispatchRule("entitlement", ("id",), decision="unknown"),
    ),
    (
        ("SUBSCRIPTION_CREATE", "SUBSCRIPTION_UPDATE", "SUBSCRIPTION_DELETE"),
        _DispatchRule("subscription", ("id",), decision="unknown"),
    ),
)


@dataclass(frozen=True)
class _AuditRule:
    kind: str
    mode: str = "resource"


_AUDIT_RULES = _registry(
    ((1,), _AuditRule("guild", "update")),
    ((11,), _AuditRule("channel", "update")),
    ((24,), _AuditRule("member", "update")),
    ((31,), _AuditRule("role", "update")),
    ((111,), _AuditRule("thread", "update")),
    ((10,), _AuditRule("channel", "create")),
    ((12,), _AuditRule("channel", "delete")),
    ((20, 22), _AuditRule("member", "delete")),
    ((28,), _AuditRule("member", "create")),
    ((30,), _AuditRule("role", "create")),
    ((32,), _AuditRule("role", "delete")),
    ((112,), _AuditRule("thread", "delete")),
    ((13,), _AuditRule("overwrite", "create")),
    ((14,), _AuditRule("overwrite", "update")),
    ((15,), _AuditRule("overwrite", "delete")),
    ((21,), _AuditRule("prune")),
    ((25,), _AuditRule("member", "assign")),
    ((110,), _AuditRule("thread", "create")),
    ((23, 26, 27), _AuditRule("participation")),
    ((40, 41, 42), _AuditRule("invite")),
    ((50, 51, 52), _AuditRule("webhook")),
    ((60, 61, 62), _AuditRule("emoji")),
    ((72, 73, 74, 75), _AuditRule("message_resource")),
    ((80, 81, 82), _AuditRule("integration")),
    ((83, 84, 85), _AuditRule("stage")),
    ((90, 91, 92), _AuditRule("sticker")),
    ((100, 101, 102), _AuditRule("scheduled")),
    ((121,), _AuditRule("command_target", "command")),
    ((130, 131, 132), _AuditRule("sound")),
    ((140, 141, 142), _AuditRule("automod_rule")),
    ((143, 144, 145, 146), _AuditRule("automod_execution")),
    ((150, 151), _AuditRule("monetization")),
    ((163, 164, 165), _AuditRule("onboarding_prompt")),
    ((166, 167), _AuditRule("onboarding")),
    ((190, 191), _AuditRule("home")),
)


@dataclass(frozen=True)
class _Node:
    data: _Object
    kind: str
    context: str
    parent: _Node | None
    field: str
    index: str | None
    scope: int


@dataclass(frozen=True)
class _Visit:
    value: object
    edge: _Edge | None
    parent: _Node | None
    field: str
    scope: int
    index: str | None = None


@dataclass
class _Scope:
    claims: list[object]
    source: _Node | None = None
    message: _Object | None = None


# A relationship gives a field its schema. Unlisted children still enter the walk.
_CHILDREN: dict[str, dict[str, _Edge]] = {
    "guild": {
        "roles": _Edge("role", "array", "inventory"),
        "members": _Edge("member", "array"),
        "channels": _Edge("channel", "array"),
        "threads": _Edge("channel", "array", "active_thread"),
        "presences": _Edge("presence", "array"),
        "voice_states": _Edge("voice", "array"),
        "emojis": _Edge("emoji", "array"),
        "stickers": _Edge("sticker", "array"),
        "soundboard_sounds": _Edge("sound", "array"),
        "stage_instances": _Edge("stage", "array"),
        "guild_scheduled_events": _Edge("scheduled", "array"),
        "welcome_screen": _Edge("welcome_screen"),
    },
    "chunk": {
        "members": _Edge("member", "array", "chunk"),
        "presences": _Edge("presence", "array"),
    },
    "thread_sync": {
        "threads": _Edge("channel", "array", "sync_thread"),
        "members": _Edge("thread_member", "array", "sync"),
    },
    "thread_members": {"added_members": _Edge("thread_member", "array", "added")},
    "thread_member": {"member": _Edge("member"), "presence": _Edge("presence", "nullable")},
    "message": {
        "author": _Edge("user"),
        "member": _Edge("member"),
        "mentions": _Edge("user", "array"),
        "mention_channels": _Edge("channel_mention", "array"),
        "message_reference": _Edge("message_reference"),
        "message_snapshots": _Edge("snapshot", "array"),
        "referenced_message": _Edge("message", "nullable", "reference"),
        "interaction": _Edge("legacy_interaction"),
        "interaction_metadata": _Edge("interaction_metadata"),
        "attachments": _Edge("attachment", "array"),
        "embeds": _Edge("embed", "array"),
        "components": _Edge("component", "array"),
        "reactions": _Edge("message_reaction", "array"),
        "poll": _Edge("poll"),
        "activity": _Edge("message_activity"),
        "application": _Edge("application"),
        "sticker_items": _Edge("sticker_item", "array"),
        "purchase_notification": _Edge("purchase_notification"),
        "resolved": _Edge("resolved"),
    },
    "interaction": {
        "data": _Edge("command_data"),
        "channel": _Edge("channel", context="summary"),
        "member": _Edge("member", context="summary"),
        "message": _Edge("message", context="originating"),
        "authorizing_integration_owners": _Edge("installation_owners"),
        "entitlements": _Edge("entitlement", "array"),
    },
    "legacy_interaction": {"member": _Edge("member")},
    "interaction_metadata": {
        "triggering_interaction_metadata": _Edge("triggering_metadata"),
        "authorizing_integration_owners": _Edge("installation_owners"),
    },
    "triggering_metadata": {"authorizing_integration_owners": _Edge("installation_owners")},
    "resolved": {
        "users": _Edge("user", "map"),
        "members": _Edge("member", "map", "summary"),
        "roles": _Edge("role", "map"),
        "channels": _Edge("channel", "map", "summary"),
        "messages": _Edge("message", "map"),
        "attachments": _Edge("attachment", "map"),
    },
    "reaction": {"emoji": _Edge("reaction_emoji"), "member": _Edge("member")},
    "message_reaction": {"emoji": _Edge("reaction_emoji")},
    "voice": {"member": _Edge("member")},
    "voice_effect": {"emoji": _Edge("component_emoji", "nullable")},
    "typing": {"member": _Edge("member")},
    "presence": {
        "user": _Edge("user", context="presence"),
        "activities": _Edge("activity", "array"),
    },
    "activity": {
        "party": _Edge("activity_party"),
        "emoji": _Edge("activity_emoji", "nullable"),
    },
    "embed": {
        "author": _Edge("embed_author"),
        "provider": _Edge("embed_provider"),
        "fields": _Edge("embed_field", "array"),
        "image": _Edge("embed_media"),
        "thumbnail": _Edge("embed_media"),
        "video": _Edge("embed_media"),
        "footer": _Edge("embed_footer"),
    },
    "component": {
        "components": _Edge("component", "array"),
        "component": _Edge("component"),
        "accessory": _Edge("component"),
        "default_values": _Edge("default_selection", "array"),
        "media": _Edge("component_media"),
        "file": _Edge("component_media"),
        "items": _Edge("component_item", "array"),
        "emoji": _Edge("component_emoji"),
    },
    "component_item": {"media": _Edge("component_media")},
    "component_option": {"emoji": _Edge("component_emoji")},
    "poll": {
        "results": _Edge("poll_results"),
        "answers": _Edge("poll_answer", "array"),
        "question": _Edge("poll_media"),
    },
    "poll_answer": {"poll_media": _Edge("poll_media")},
    "poll_media": {"emoji": _Edge("component_emoji", "nullable")},
    "poll_results": {"answer_counts": _Edge("answer_count", "array")},
    "command_data": {
        "options": _Edge("command_option", "array"),
        "components": _Edge("component", "array"),
        "resolved": _Edge("resolved"),
    },
    "command_option": {"options": _Edge("command_option", "array")},
    "command_permissions": {"permissions": _Edge("command_target", "array")},
    "application": {
        "bot": _Edge("user", context="application_bot"),
        "owner": _Edge("user"),
        "team": _Edge("team", "nullable"),
        "install_params": _Edge("install_request"),
        "integration_types_config": _Edge("oauth_config", "map"),
    },
    "oauth_config": {"oauth2_install_params": _Edge("install_request")},
    "team": {"members": _Edge("team_member", "array")},
    "integration": {"account": _Edge("integration_account"), "application": _Edge("application")},
    "emoji_list": {"emojis": _Edge("emoji", "array")},
    "sticker_list": {"stickers": _Edge("sticker", "array")},
    "sound_list": {"soundboard_sounds": _Edge("sound", "array")},
    "automod_rule": {"actions": _Edge("automod_action", "array")},
    "automod_execution": {"action": _Edge("automod_action")},
    "automod_action": {"metadata": _Edge("automod_metadata")},
    "audit": {"changes": _Edge("audit_change", "array"), "options": _Edge("audit_options")},
    "onboarding_prompt": {"options": _Edge("onboarding_option", "array", "nested")},
    "onboarding_option": {"emoji": _Edge("component_emoji")},
    "invite": {"target_application": _Edge("application")},
    "purchase_notification": {
        "guild_product_purchase": _Edge("guild_product_purchase", "nullable")
    },
    "welcome_screen": {"welcome_channels": _Edge("welcome_channel", "array")},
}

_NAMED_OBJECTS = {
    "guild": _Edge("guild"),
    "role": _Edge("role"),
    "member": _Edge("member"),
    "user": _Edge("user"),
    "author": _Edge("user"),
    "target_user": _Edge("user"),
    "creator": _Edge("user"),
    "inviter": _Edge("user"),
    "recipients": _Edge("user", "array"),
    "mentions": _Edge("user", "array"),
    "message_reference": _Edge("message_reference"),
    "channel": _Edge("channel"),
    "thread": _Edge("channel", context="thread"),
}

_REFERENCE_GUILD_KINDS = frozenset(
    {"message_reference", "channel_mention", "entitlement", "application"}
)


def _audit_rule(payload: _Object) -> _AuditRule | None:
    action = payload.get("action_type")
    return _AUDIT_RULES.get(action) if type(action) is int else None


def _audit_value_edge(node: _Node) -> _Edge | None:
    assert node.parent is not None
    rule = _audit_rule(node.parent.data)
    key = node.data.get("key")
    if rule is None or not isinstance(key, str):
        return None
    if rule.mode == "command":
        return _Edge("command_target")
    if rule.kind == "guild":
        return {
            "roles": _Edge("role", "array", "audit_inventory"),
            "members": _Edge("member", "array"),
            "channels": _Edge("channel", "array"),
            "threads": _Edge("channel", "array", "active_thread"),
        }.get(key)
    if rule.kind in {"channel", "thread"}:
        thread_context = "audit_target" if node.parent.data.get("action_type") == 110 else ""
        return {
            "permission_overwrites": _Edge("overwrite", "array", "audit")
            if rule.kind == "channel"
            else None,
            "thread_metadata": _Edge("thread_metadata") if rule.kind == "thread" else None,
            "available_tags": _Edge("forum_tag", "array"),
            "default_reaction_emoji": _Edge("reaction_reference", "nullable"),
            "member": _Edge("thread_member", context=thread_context)
            if rule.kind == "thread"
            else None,
            "members": _Edge("thread_member", "array", thread_context)
            if rule.kind == "thread"
            else None,
        }.get(key)
    if rule.kind == "member":
        return {
            "user": _Edge("user", context="audit_member"),
            "$add": _Edge("assignment_role", "array"),
            "$remove": _Edge("assignment_role", "array"),
        }.get(key)
    if rule.kind == "automod_rule" and key == "actions":
        return _Edge("automod_action", "array")
    if rule.kind == "onboarding" and key == "prompts":
        return _Edge("onboarding_prompt", "array")
    if rule.kind == "onboarding_prompt" and key == "options":
        return _Edge("onboarding_option", "array", "stored")
    return None


def _child(node: _Node, key: str) -> _Edge | None:
    if node.kind == "component" and key == "options":
        component_type = node.data.get("type")
        if type(component_type) is int:
            if component_type == 3:
                return _Edge("component_option", "array")
            if component_type in {21, 22}:
                return _Edge("group_option", "array")
        return None
    if node.kind == "channel":
        data = node.data
        channel_type = data.get("type")
        thread = type(channel_type) is int and channel_type in _THREAD_PARENTS
        if key == "permission_overwrites":
            return _Edge("overwrite", "array")
        if key == "thread_metadata":
            return _Edge("thread_metadata")
        if key == "available_tags":
            return _Edge("forum_tag", "array")
        if key == "default_reaction_emoji":
            return _Edge("reaction_reference", "nullable")
        if thread or node.context in {
            "thread",
            "active_thread",
            "sync_thread",
            "add_thread",
            "full_thread",
            "delete_thread",
        }:
            if key == "member":
                return _Edge("thread_member", context="singular")
            if key == "members":
                return _Edge("thread_member", "array", "thread")
            if key == "message":
                return _Edge("message", context="starter")
    if node.kind == "audit_change" and key in {"new_value", "old_value"}:
        return _audit_value_edge(node)
    if node.kind == "role_event" and key == "role":
        return _Edge("role", context=node.context)
    if node.kind == "user" and key == "primary_guild":
        return _Edge("primary_guild", "nullable")
    if node.kind == "team_member" and key == "role":
        return None
    return _CHILDREN.get(node.kind, {}).get(key) or _NAMED_OBJECTS.get(key)


def _infer_kind(data: _Object) -> str:
    fields = data.keys()
    if {"id", "owner_id"} <= fields and fields & {
        "roles",
        "members",
        "channels",
        "afk_channel_id",
        "verification_level",
        "system_channel_id",
    }:
        return "guild"
    if "id" in fields and fields & {"permission_overwrites", "parent_id", "thread_metadata"}:
        return "channel"
    if "id" in fields and "permissions" in fields:
        return "role"
    if "roles" in fields and fields & {"user", "user_id"}:
        return "member"
    if {"id", "bot"} <= fields or {"id", "username", "discriminator", "avatar"} <= fields:
        return "user"
    return ""


def _reference(payload: object) -> _Object:
    ref = _object(payload)
    _id(ref["channel_id"])
    _supplied(ref, {"message_id": _id, "guild_id": _id, "type": _one_of(0, 1)})
    if ref.get("type") == 1:
        _id(ref["message_id"])
    return ref


def _is_forward(payload: _Object) -> bool:
    try:
        return _reference(payload["message_reference"]).get("type") == 1
    except (KeyError, ValueError):
        return False


def _has_historical_message(node: _Node, key: str) -> bool:
    owner = node.parent
    if node.kind != "snapshot" or key != "message" or owner is None:
        return False
    return (
        owner.kind == "message"
        and isinstance(node.data[key], dict)
        and len(_array(owner.data["message_snapshots"])) == 1
        and _is_forward(owner.data)
    )


def _collect(
    frame: _Object, rule: _DispatchRule | None
) -> tuple[list[_Node], list[_Scope], set[int]]:
    reports: list[_Node] = []
    scopes = [_Scope([])]
    issues: set[int] = set()
    edge = _Edge(rule.kind, context=rule.context) if rule is not None else None
    pending = [_Visit(frame, _Edge("gateway"), None, "", 0)]
    while pending:
        visit = pending.pop()
        value, relationship = visit.value, visit.edge
        if relationship is not None and relationship.shape == "array":
            if isinstance(value, list):
                pending.extend(
                    _Visit(
                        row,
                        _Edge(relationship.kind, context=relationship.context),
                        visit.parent,
                        visit.field,
                        visit.scope,
                    )
                    for row in cast("list[object]", value)
                )
                continue
            issues.add(visit.scope)
            relationship = None
        if relationship is not None and relationship.shape == "map":
            if isinstance(value, dict):
                entries = cast("_Object", value)
                if "guild_id" in entries:
                    scopes[visit.scope].claims.append(entries["guild_id"])
                for key, row in entries.items():
                    try:
                        if relationship.kind == "oauth_config":
                            _one_of_strings("0", "1")(key)
                        else:
                            _id(key)
                    except ValueError:
                        issues.add(visit.scope)
                        pending.append(
                            _Visit(row, _NAMED_OBJECTS.get(key), visit.parent, key, visit.scope)
                        )
                        continue
                    pending.append(
                        _Visit(
                            row,
                            _Edge(relationship.kind, context=relationship.context),
                            visit.parent,
                            visit.field,
                            visit.scope,
                            key,
                        )
                    )
                continue
            issues.add(visit.scope)
            relationship = None
        if not isinstance(value, dict):
            if relationship is not None and relationship.kind == "guild":
                scopes[visit.scope].claims.append(None)
            if relationship is not None and not (
                relationship.shape == "nullable" and value is None
            ):
                issues.add(visit.scope)
            if isinstance(value, list):
                pending.extend(
                    _Visit(row, None, visit.parent, visit.field, visit.scope)
                    for row in cast("list[object]", value)
                )
            continue
        data = cast("_Object", value)
        kind = relationship.kind if relationship is not None else _infer_kind(data)
        if kind == "embed_author" and _infer_kind(data) == "user":
            kind = "embed_author_user"
        context = relationship.context if relationship is not None else ""
        scope = visit.scope
        if context == "reference" and visit.parent is not None:
            scope = len(scopes)
            scopes.append(_Scope([], visit.parent, data))
        node = _Node(data, kind, context, visit.parent, visit.field, visit.index, scope)
        reports.append(node)
        claims = scopes[scope].claims
        if "guild_id" in data and (
            kind not in _REFERENCE_GUILD_KINDS or (kind == "entitlement" and visit.parent is None)
        ):
            claims.append(data["guild_id"])
        if kind == "guild":
            claims.append(data.get("id"))
        if (
            kind == "audit"
            and type(data.get("action_type")) is int
            and data["action_type"] == 1
            and data.get("target_id") is not None
        ):
            claims.append(data["target_id"])
        if kind == "audit_change" and node.parent is not None:
            key = data.get("key")
            action = node.parent.data.get("action_type")
            if key == "guild_id" or (key == "id" and type(action) is int and action == 1):
                claims.extend(data[side] for side in ("old_value", "new_value") if side in data)
        for key, child in data.items():
            if _has_historical_message(node, key):
                continue
            if kind == "gateway" and key == "d":
                pending.append(_Visit(child, edge, None, "", scope))
            else:
                pending.append(_Visit(child, _child(node, key), node, key, scope))
    return reports, scopes, issues


def _resolve(
    root: _Object,
    rule: _DispatchRule | None,
    scopes: list[_Scope],
    projections: Mapping[int, CertifiedProjection],
    issues: set[int],
) -> list[int | None]:
    root_guild = None
    if rule is not None and rule.scope == "guild":
        root_guild = _id(root["id"])
    elif "guild_id" in root:
        root_guild = _id(root["guild_id"])
    elif rule is not None and rule.kind == "interaction" and "guild" in root:
        root_guild = _id(_object(root["guild"])["id"])
    guilds: list[int | None] = []
    for index, scope in enumerate(scopes):
        guild = root_guild
        if scope.source is not None:
            parent = guilds[scope.source.scope]
            guild = str(parent) if parent is not None else None
            reference = scope.source.data.get("message_reference")
            source_guild = guild
            if isinstance(reference, dict) and "guild_id" in reference:
                source_guild = _id(cast("_Object", reference)["guild_id"])
            try:
                ref = _reference(scope.source.data["message_reference"])
            except (KeyError, ValueError):
                _require(source_guild == guild)
                if "message_reference" in scope.source.data:
                    issues.add(index)
            else:
                assert scope.message is not None
                matches = scope.message.get("channel_id") == ref["channel_id"] and (
                    "message_id" not in ref or scope.message.get("id") == ref["message_id"]
                )
                if source_guild != guild:
                    _require(matches and "message_id" in ref)
                    guild = source_guild
                elif not matches:
                    issues.add(index)
        _require(all(_id(claim) == guild for claim in scope.claims))
        guild_number = int(guild) if guild is not None else None
        if guild_number is not None and guild_number in projections:
            _require(projections[guild_number].guild_id == guild)
        guilds.append(guild_number)
    return guilds


def _voice_effect_sound_id(value: object) -> None:
    if type(value) is int:
        _integer(value)
    else:
        _id(value)


def _answer_id(value: object) -> None:
    if isinstance(value, str):
        _require(
            value.isascii() and value.isdecimal() and (value == "0" or not value.startswith("0"))
        )
    else:
        _integer(value)


def _archive_duration(value: object) -> None:
    _require(_integer(value) in (60, 1440, 4320, 10080))


def _emoji_reference(value: object) -> None:
    row = _object(value)
    if row.get("emoji_id") is not None:
        _id(row["emoji_id"])
    else:
        _nonempty(row["emoji_name"])
    if "emoji_name" in row:
        _nullable(_string)(row["emoji_name"])


_THREAD_METADATA_FIELDS: dict[str, _Validator] = {
    "archived": _boolean,
    "auto_archive_duration": _archive_duration,
    "archive_timestamp": _timestamp,
    "archiver_id": _id,
    "locked": _boolean,
    "invitable": _boolean,
    "create_timestamp": _nullable(_timestamp),
}
_USER_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "bot": _boolean,
    "username": _string,
    "discriminator": _string,
    "avatar": _nullable(_string),
    "global_name": _nullable(_string),
    "public_flags": _integer,
    "flags": _integer,
}
_MEMBER_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "user_id": _id,
    "roles": _ids,
    "flags": _integer,
    "joined_at": _nullable(_timestamp),
    "communication_disabled_until": _nullable(_timestamp),
}
_CHANNEL_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "type": _integer,
    "name": _string,
    "parent_id": _nullable(_id),
    "flags": _channel_flags,
    "last_message_id": _nullable(_id),
    "archived": _boolean,
}
_EMOJI_FIELDS: dict[str, _Validator] = {
    "id": _nullable(_id),
    "name": _nullable(_string),
    "animated": _boolean,
}
_MESSAGE_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "channel_id": _id,
    "application_id": _id,
    "webhook_id": _id,
    "type": _one_of(*(kind.value for kind in MessageType)),
    "flags": _integer,
    "mention_roles": _ids,
}
_INTEGRATION_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "type": _string,
    "name": _string,
    "role_id": _nullable(_id),
    "application_id": _id,
    "enabled": _boolean,
    "syncing": _boolean,
    "enable_emoticons": _boolean,
    "revoked": _boolean,
}
_LEGACY_FIELDS: dict[str, _Validator] = {"id": _id, "type": _one_of(1, 2, 3, 4, 5), "name": _string}
_METADATA_IDS: dict[str, _Validator] = {
    "id": _id,
    "original_response_message_id": _id,
    "interacted_message_id": _id,
    "target_message_id": _id,
}
_SCHEDULED_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "name": _string,
    "description": _nullable(_string),
    "channel_id": _nullable(_id),
    "creator_id": _nullable(_id),
    "entity_id": _nullable(_id),
    "entity_type": _one_of(1, 2, 3),
}
_INVITE_FIELDS: dict[str, _Validator] = {
    "channel_id": _id,
    "code": _nonempty,
    "uses": _integer,
    "max_uses": _integer,
    "max_age": _integer,
    "flags": _integer,
    "temporary": _boolean,
    "inviter_id": _id,
    "expires_at": _nullable(_timestamp),
}
_AUTOMOD_RULE_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "name": _string,
    "creator_id": _id,
    "enabled": _boolean,
    "event_type": _integer,
    "trigger_type": _integer,
    "exempt_roles": _ids,
    "exempt_channels": _ids,
}
_AUTOMOD_EXECUTION_FIELDS: dict[str, _Validator] = {
    "rule_id": _id,
    "user_id": _id,
    "channel_id": _id,
    "message_id": _id,
    "alert_system_message_id": _id,
    "rule_trigger_type": _integer,
}
_ONBOARDING_OPTION_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "role_ids": _ids,
    "channel_ids": _ids,
    "title": _string,
    "description": _nullable(_string),
    "emoji_id": _nullable(_id),
    "emoji_name": _nullable(_string),
    "emoji_animated": _boolean,
}
_SOUND_FIELDS: dict[str, _Validator] = {
    "sound_id": _id,
    "name": _string,
    "user_id": _id,
    "emoji_id": _nullable(_id),
    "emoji_name": _nullable(_string),
    "available": _boolean,
}
_APPLICATION_FIELDS: dict[str, _Validator] = {
    "id": _id,
    "guild_id": _id,
    "name": _string,
    "flags": _integer,
    "description": _string,
    "bot_public": _boolean,
    "bot_require_code_grant": _boolean,
}


# These fields belong to the named resource. Their values carry no room authority.
# A matching property in a different resource still needs its own meaning.
_FIELDS: dict[str, dict[str, _Validator]] = {
    "guild": {
        "id": _id,
        "owner_id": _id,
        "features": preview_features,
        "permissions": _bits,
        "member_count": _integer,
        "name": _string,
        "joined_at": _nullable(_timestamp),
        "unavailable": _boolean,
    },
    "member": _MEMBER_FIELDS,
    "role": {"id": _id, "permissions": _bits, "name": _string, "flags": _one_of(0, 1)},
    "role_event": {"role_id": _id},
    "channel": _CHANNEL_FIELDS,
    "thread_metadata": _THREAD_METADATA_FIELDS,
    "overwrite": {"allow": _bits, "deny": _bits, "id": _id, "type": _integer},
    "pins": {"channel_id": _id, "last_pin_timestamp": _nullable(_timestamp)},
    "thread_member": {"id": _id, "user_id": _id, "join_timestamp": _timestamp, "flags": _integer},
    "thread_members": {"id": _id, "member_count": _integer, "removed_member_ids": _ids},
    "thread_sync": {"channel_ids": _ids},
    "chunk": {"chunk_index": _integer, "chunk_count": _integer, "not_found": _ids},
    "message": _MESSAGE_FIELDS,
    "bulk_messages": {"channel_id": _id, "ids": _ids},
    "message_reference": {
        "guild_id": _id,
        "channel_id": _id,
        "message_id": _id,
        "type": _one_of(0, 1),
    },
    "channel_mention": {
        "id": _id,
        "guild_id": _id,
        "type": _one_of(*sorted(_ORDINARY_CHANNELS | _THREAD_PARENTS.keys() | _DM_CHANNELS)),
        "name": _string,
    },
    "reaction": {
        "channel_id": _id,
        "message_id": _id,
        "user_id": _id,
        "message_author_id": _id,
        "type": _one_of(0, 1),
    },
    "message_reaction": {"type": _one_of(0, 1)},
    "reaction_emoji": _EMOJI_FIELDS,
    "emoji": {
        **_EMOJI_FIELDS,
        "id": _id,
        "roles": _ids,
        "require_colons": _boolean,
        "managed": _boolean,
        "available": _boolean,
    },
    "component_emoji": _EMOJI_FIELDS,
    "poll_vote": {"channel_id": _id, "message_id": _id, "user_id": _id, "answer_id": _integer},
    "typing": {"channel_id": _id, "user_id": _id},
    "interaction": {
        "id": _id,
        "application_id": _id,
        "type": _one_of(1, 2, 3, 4, 5),
        "channel_id": _id,
        "app_permissions": _bits,
        "entitlement_sku_ids": _ids,
    },
    "legacy_interaction": _LEGACY_FIELDS,
    "interaction_metadata": {**_METADATA_IDS, "type": _one_of(2, 3, 5)},
    "triggering_metadata": {**_METADATA_IDS, "type": _one_of(2, 3)},
    "command_data": {
        "id": _id,
        "name": _string,
        "type": _one_of(1, 2, 3, 4),
        "target_id": _id,
        "component_type": _integer,
    },
    "command_option": {"name": _string, "type": _one_of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11)},
    "command_permissions": {"id": _id, "application_id": _id},
    "command_target": {"id": _id, "type": _one_of(1, 2, 3), "permission": _boolean},
    "user": _USER_FIELDS,
    "embed_author_user": {
        **_USER_FIELDS,
        "name": _string,
        "url": _string,
        "icon_url": _string,
        "proxy_icon_url": _string,
    },
    "primary_guild": {
        "identity_guild_id": _nullable(_id),
        "identity_enabled": _nullable(_boolean),
        "tag": _nullable(_string),
        "badge": _nullable(_string),
    },
    "activity": {
        "id": _nonempty,
        "type": _one_of(*(kind.value for kind in ActivityType)),
        "name": _string,
        "flags": _integer,
        "application_id": _id,
    },
    "activity_party": {"id": _string},
    "activity_emoji": {"id": _id, "name": _nonempty, "animated": _boolean},
    "message_activity": {"type": _one_of(1, 2, 3, 5), "party_id": _string},
    "voice": {"user_id": _id, "channel_id": _nullable(_id)},
    "voice_server": {"endpoint": _nullable(_string)},
    "voice_effect": {"channel_id": _id, "user_id": _id, "sound_id": _voice_effect_sound_id},
    "attachment": {"id": _id, "flags": _integer},
    "embed": {
        "type": _one_of_strings("rich", "image", "video", "gifv", "article", "link", "poll_result"),
        "flags": _integer,
    },
    "embed_media": {"flags": _integer},
    "embed_author": {
        "name": _string,
        "url": _string,
        "icon_url": _string,
        "proxy_icon_url": _string,
    },
    "embed_provider": {"name": _string, "url": _string},
    "embed_field": {"name": _string, "value": _string},
    "component": {"id": _integer, "type": _integer, "name": _string},
    "default_selection": {"id": _id, "type": _one_of_strings("user", "role", "channel")},
    "component_media": {"flags": _integer},
    "poll_answer": {"answer_id": _integer},
    "answer_count": {"id": _answer_id, "count": _integer, "me_voted": _boolean},
    "sticker": {
        "id": _id,
        "name": _string,
        "type": _one_of(1, 2),
        "format_type": _one_of(1, 2, 3, 4),
        "description": _nullable(_string),
    },
    "sticker_item": {"id": _id, "name": _string, "format_type": _one_of(1, 2, 3, 4)},
    "sound": _SOUND_FIELDS,
    "scheduled": _SCHEDULED_FIELDS,
    "scheduled_user": {"guild_scheduled_event_id": _id, "user_id": _id},
    "stage": {
        "id": _id,
        "channel_id": _id,
        "guild_scheduled_event_id": _nullable(_id),
        "topic": _string,
    },
    "invite": _INVITE_FIELDS,
    "purchase_notification": {"type": _one_of(0)},
    "guild_product_purchase": {"listing_id": _id, "product_name": _string},
    "welcome_channel": {
        "channel_id": _id,
        "emoji_id": _nullable(_id),
        "emoji_name": _nullable(_string),
    },
    "webhooks": {"channel_id": _id},
    "webhook": {
        "id": _id,
        "channel_id": _nullable(_id),
        "type": _one_of(1, 2, 3),
        "name": _nullable(_string),
        "application_id": _nullable(_id),
    },
    "integration": _INTEGRATION_FIELDS,
    "integration_delete": {"id": _id, "application_id": _id},
    "integration_account": {"id": _string, "name": _string},
    "application": _APPLICATION_FIELDS,
    "install_request": {"permissions": _bits, "scopes": _strings},
    "team": {"id": _id, "name": _string, "owner_id": _id},
    "team_member": {
        "team_id": _id,
        "role": _one_of_strings("admin", "developer", "read_only"),
        "permissions": _strings,
        "membership_state": _integer,
    },
    "entitlement": {
        "id": _id,
        "guild_id": _id,
        "sku_id": _id,
        "application_id": _id,
        "user_id": _nullable(_id),
        "type": _one_of(*(kind.value for kind in EntitlementType)),
    },
    "subscription": {"id": _id, "user_id": _id, "sku_ids": _ids, "entitlement_ids": _ids},
    "automod_rule": _AUTOMOD_RULE_FIELDS,
    "automod_execution": _AUTOMOD_EXECUTION_FIELDS,
    "automod_action": {"type": _one_of(1, 2, 3, 4)},
    "automod_metadata": {
        "channel_id": _id,
        "duration_seconds": _integer,
        "custom_message": _nullable(_string),
    },
    "audit": {
        "id": _id,
        "action_type": _integer,
        "user_id": _nullable(_id),
        "target_id": _nullable(_id),
    },
    "audit_options": {
        "id": _id,
        "channel_id": _id,
        "message_id": _id,
        "application_id": _id,
        "type": _one_of_strings("0", "1"),
        "role_name": _string,
    },
    "assignment_role": {"id": _id, "name": _string, "permissions": _bits, "flags": _one_of(0, 1)},
    "forum_tag": {
        "id": _id,
        "name": _string,
        "moderated": _boolean,
        "emoji_id": _nullable(_id),
        "emoji_name": _nullable(_string),
    },
    "reaction_reference": {"emoji_id": _nullable(_id), "emoji_name": _nullable(_string)},
    "onboarding_prompt": {
        "id": _id,
        "type": _one_of(0, 1),
        "title": _string,
        "single_select": _boolean,
        "required": _boolean,
        "in_onboarding": _boolean,
    },
    "onboarding_option": _ONBOARDING_OPTION_FIELDS,
}


def _row_id(node: _Node, field: str = "id") -> str:
    row_id = _id(node.data[field])
    _require(node.index is None or row_id == node.index)
    return row_id


def _profile(data: _Object, *, presence: bool = False) -> tuple[str, bool | None]:
    user_id = _id(data["id"])
    _supplied(data, _USER_FIELDS)
    if "bot" in data:
        return user_id, _boolean(data["bot"])
    if not presence and {"username", "discriminator", "avatar"} <= data.keys():
        return user_id, False
    return user_id, None


def _projected_member(
    projection: CertifiedProjection | None,
    user_id: str,
) -> tuple[bool, tuple[str, ...]]:
    if projection is None:
        raise ValueError("missing member projection")
    return projection.members[user_id]


def _member_roles(value: object, projection: CertifiedProjection | None) -> tuple[str, ...]:
    roles = _ids(value)
    if projection is None or not roles <= projection.roles.keys():
        raise ValueError("unresolved member roles")
    return tuple(sorted(roles - {projection.guild_id}))


def _compare_member(
    user_id: str,
    bot: bool | None,
    roles: tuple[str, ...],
    projection: CertifiedProjection | None,
) -> Decision:
    old_bot, old_roles = _projected_member(projection, user_id)
    return "yes" if roles != old_roles or (bot is not None and bot != old_bot) else "no"


def _is_webhook_author(node: _Node) -> bool:
    parent = node.parent
    return (
        parent is not None
        and parent.kind == "message"
        and node.field == "author"
        and "webhook_id" in parent.data
        and _id(parent.data["webhook_id"]) == _id(node.data["id"])
    )


def _user(node: _Node, guild: int | None, projection: CertifiedProjection | None) -> Decision:
    parent = node.parent
    user_id, bot = _profile(node.data, presence=node.context == "presence")
    _require(node.index is None or user_id == node.index)
    if node.context == "application_bot":
        _require(bot is not False)
        bot = True
    if node.context == "audit_member":
        return "no"
    if parent is not None:
        if parent.kind == "message" and node.field == "author":
            if "webhook_id" in parent.data:
                _require(_is_webhook_author(node))
                return "no"
            if "member" in parent.data:
                return "no"
        if (
            parent.kind in {"member", "legacy_interaction", "interaction"}
            and node.field == "user"
            and (parent.kind == "member" or "member" in parent.data)
        ):
            return "no"
        if (
            parent.kind == "resolved"
            and node.index is not None
            and node.index in _object(parent.data.get("members", {}))
        ):
            return "no"
    if node.field == "mentions" and "member" in node.data:
        return "no"
    return "no" if guild is None else _compare_profile(user_id, bot, projection)


def _compare_profile(
    user_id: str, bot: bool | None, projection: CertifiedProjection | None
) -> Decision:
    if bot is not None:
        if projection is None:
            return "unknown"
        old = projection.members.get(user_id)
        if (old is not None and old[0] != bot) or (user_id == projection.bot_user_id and not bot):
            return "unknown"
    return "no"


def _thread_member_identity(
    node: _Node,
    projection: CertifiedProjection | None,
) -> tuple[str, str]:
    data = node.data
    outer_thread = None
    if node.parent is not None and node.context in {"singular", "thread", "added"}:
        outer_thread = _id(node.parent.data["id"])
    if node.context == "audit_target":
        change = node.parent
        assert change is not None and change.parent is not None
        outer_thread = _id(change.parent.data["target_id"])
    if node.context == "singular":
        if projection is None:
            raise ValueError("missing authenticated member")
        bot_id = _id(projection.bot_user_id)
        _require(projection.members[bot_id][0])
        if "id" not in data or "user_id" not in data:
            _timestamp(data["join_timestamp"])
            _integer(data["flags"])
        thread_id = _id(data.get("id", outer_thread))
        user_id = _id(data.get("user_id", bot_id))
        _require(user_id == bot_id)
    else:
        thread_id, user_id = _id(data["id"]), _id(data["user_id"])
    _require(outer_thread is None or thread_id == outer_thread)
    return thread_id, user_id


def _member_identity(
    node: _Node,
    projection: CertifiedProjection | None,
) -> tuple[str, bool | None]:
    data = node.data
    parent = node.parent
    profiles: list[_Object] = []
    ids: set[str] = set()
    if "user" in data:
        profiles.append(_object(data["user"]))
    if "user_id" in data:
        ids.add(_id(data["user_id"]))
    if "id" in data:
        ids.add(_id(data["id"]))
    if node.index is not None:
        assert parent is not None
        ids.add(_id(node.index))
        profiles.append(_object(_object(parent.data["users"])[node.index]))
    if parent is not None and node.field == "member":
        owner = parent.data
        if parent.kind == "thread_member":
            ids.add(_thread_member_identity(parent, projection)[1])
        elif parent.kind == "message" and "author" in owner and "webhook_id" not in owner:
            profiles.append(_object(owner["author"]))
        elif parent.kind in {"interaction", "legacy_interaction", "member"} and "user" in owner:
            profiles.append(_object(owner["user"]))
        elif parent.kind == "user":
            profiles.append(owner)
        elif parent.kind in {"reaction", "typing", "voice"}:
            ids.add(_id(owner["user_id"]))
    explicit: set[bool] = set()
    implicit = False
    for profile in profiles:
        user_id, bot = _profile(profile)
        ids.add(user_id)
        if "bot" in profile:
            explicit.add(_boolean(profile["bot"]))
        elif bot is False:
            implicit = True
    _require(len(ids) == 1 and len(explicit) <= 1)
    bot = next(iter(explicit)) if explicit else False if implicit else None
    return next(iter(ids)), bot


def _member(node: _Node, projection: CertifiedProjection | None) -> Decision:
    user_id, bot = _member_identity(node, projection)
    if node.context in {"add", "remove", "unban"} and "roles" not in node.data:
        if node.context == "unban" and "member" not in node.data:
            return _compare_profile(user_id, bot, projection)
        return "no"
    roles = _member_roles(node.data["roles"], projection)
    if node.context in {"add", "remove"}:
        return "no"
    effect = _compare_member(user_id, bot, roles, projection)
    return "unknown" if node.context == "chunk" and effect != "no" else effect


def _role(node: _Node, projection: CertifiedProjection | None) -> Decision:
    role_id = _row_id(node)
    bits = _bits(node.data["permissions"], mask=_ROLE_PERMISSION_MASK)
    if node.context == "add":
        return "no"
    if projection is None:
        return "unknown"
    if role_id not in projection.roles:
        return "yes" if node.context in {"inventory", "audit_inventory"} else "unknown"
    return "yes" if bits != projection.roles[role_id] & _ROLE_PERMISSION_MASK else "no"


def _known_parent(parent: str, channel_id: str, projection: CertifiedProjection | None) -> int:
    if projection is None:
        raise ValueError("missing parent projection")
    _require(parent != channel_id)
    return projection.channels[parent][0]


def _thread_channel(
    data: _Object,
    channel_id: str,
    kind: int,
    context: str,
    projection: CertifiedProjection | None,
) -> Decision:
    if projection is None:
        return "unknown"
    _require("permission_overwrites" not in data)
    old = projection.channels.get(channel_id)
    if "parent_id" in data:
        parent = _id(data["parent_id"])
    elif old is not None:
        parent = _id(old[1])
    else:
        return "unknown"
    _require(_known_parent(parent, channel_id, projection) in _THREAD_PARENTS[kind])
    _require(old is None or old[:2] == (kind, parent))
    archived = _archive(data["thread_metadata"]) if "thread_metadata" in data else None
    if "archived" in data:
        _require(archived is not None and _boolean(data["archived"]) == archived)
    if context == "delete_thread":
        return "yes"
    if archived:
        _require(context not in {"add_thread", "sync_thread", "active_thread"} and old is not None)
        return "yes" if kind in PUBLIC_THREAD_TYPES else "no"
    _require(old is not None or archived is False)
    return "no"


def _channel(
    node: _Node,
    guild: int | None,
    projection: CertifiedProjection | None,
) -> Decision:
    data = node.data
    channel_id = _row_id(node)
    old = projection.channels.get(channel_id) if projection is not None else None
    kind = _integer(data["type"]) if "type" in data else old[0] if old is not None else None
    parent = node.parent
    if parent is not None and parent.kind == "interaction":
        interaction = parent.data
        if "channel_id" in interaction:
            _require(_id(interaction["channel_id"]) == channel_id)
        if "message" in interaction:
            _require(_id(_object(interaction["message"])["channel_id"]) == channel_id)
    if kind in _DM_CHANNELS:
        _require(guild is None)
        _require(
            not (
                data.keys() & {"parent_id", "permission_overwrites", "thread_metadata", "archived"}
            )
        )
        return "no"
    _require(guild is not None)
    if kind in _THREAD_PARENTS:
        assert kind is not None
        _require(node.context not in {"add_room", "delete_room", "full_room"})
        return _thread_channel(data, channel_id, kind, node.context, projection)
    _require(kind in _ORDINARY_CHANNELS)
    _require(
        node.context
        not in {
            "thread",
            "add_thread",
            "full_thread",
            "delete_thread",
            "sync_thread",
            "active_thread",
        }
    )
    _require(old is None or old[0] in _ORDINARY_CHANNELS)
    _require(not (data.keys() & {"thread_metadata", "archived"}))
    if node.context == "full_room":
        _require({"name", "permission_overwrites"} <= data.keys())
        _require(kind == _CATEGORY or "parent_id" in data)
    compared: list[Decision] = []
    if "parent_id" in data:
        category = _nullable(_id)(data["parent_id"])
        if category is not None:
            _require(
                kind != _CATEGORY
                and _known_parent(_id(category), channel_id, projection) == _CATEGORY
            )
        if projection is not None:
            compared.append(
                "yes" if category != projection.scan_facts.categories.get(channel_id) else "no"
            )
    if "permission_overwrites" in data:
        overwrites = _overwrites(data["permission_overwrites"], projection)
        if old is not None:
            compared.append("yes" if overwrites != _projected_overwrites(old) else "no")
    if node.context in {"add_room", "delete_room"}:
        return "yes"
    if old is None:
        return "unknown"
    if kind != old[0]:
        compared.append("yes")
    if "name" in data and kind in _ROOM_TYPES and is_client_name(_string(data["name"])) != old[2]:
        compared.append("yes")
    return _combine(*compared)


def _inventory_ids(value: object, *, member: bool = False) -> set[str]:
    rows = [_object(row) for row in _array(value)]
    ids = {_id(_object(row["user"])["id"] if member else row["id"]) for row in rows}
    _require(len(ids) == len(rows))
    return ids


def _guild(node: _Node, projection: CertifiedProjection | None) -> Decision:
    data = node.data
    if data.get("unavailable") is True:
        return "unknown"
    listed: set[str] = _inventory_ids(data["members"], member=True) if "members" in data else set()
    for field in ("channels", "threads"):
        if field in data:
            _inventory_ids(data[field])
    effects: list[Decision] = []
    if "features" in data:
        reported_preview = preview_features(data["features"])
        effects.append(
            "unknown"
            if projection is None
            else "yes"
            if reported_preview != projection.scan_facts.preview_features
            else "no"
        )
    if "member_count" in data:
        count = _integer(data["member_count"])
        _require(count > 0 and count >= len(listed))
        effects.append(
            "unknown" if projection is None else "yes" if count != len(projection.members) else "no"
        )
    if "owner_id" in data:
        effects.append(
            "unknown"
            if projection is None
            else "yes"
            if data["owner_id"] != projection.owner_id
            else "no"
        )
    if "roles" in data:
        reported = _inventory_ids(data["roles"])
        effects.append(
            "unknown"
            if projection is None
            else "yes"
            if reported != set(projection.roles)
            else "no"
        )
    return _combine(*effects)


def _chunk(data: _Object, projection: CertifiedProjection | None) -> Decision:
    present = _inventory_ids(data["members"], member=True)
    missing = _ids(data.get("not_found", []))
    _require(_integer(data["chunk_index"]) < _integer(data["chunk_count"]))
    _require(not (present & missing))
    _require(projection is not None and not (missing & projection.members.keys()))
    return "no"


def _thread_list(data: _Object, projection: CertifiedProjection | None) -> Decision:
    if projection is None:
        return "unknown"
    parents = _ids(data["channel_ids"]) if "channel_ids" in data else None
    if parents is not None:
        for parent_id in parents:
            parent_kind = projection.channels[parent_id][0]
            _require(any(parent_kind in allowed for allowed in _THREAD_PARENTS.values()))
    present = _inventory_ids(data["threads"])
    if parents is not None:
        _require(all(_id(_object(row)["parent_id"]) in parents for row in _array(data["threads"])))
    for row in _array(data["members"]):
        _require(_id(_object(row)["id"]) in present)
    for channel_id, (kind, parent, _, _) in projection.channels.items():
        if (
            kind in PUBLIC_THREAD_TYPES
            and channel_id not in present
            and (parents is None or parent in parents)
        ):
            return "yes"
    return "no"


def _colors(value: object) -> None:
    data = _object(value)
    _integer(data["primary_color"])
    _supplied(data, {"secondary_color": _nullable(_integer), "tertiary_color": _nullable(_integer)})


def _tags(value: object) -> None:
    for row in _array(value):
        data = _object(row)
        _id(data["id"])
        _string(data["name"])
        _boolean(data["moderated"])
        _supplied(data, _FIELDS["forum_tag"])


# Cosmetic changes can be one-sided. Null is a reset only for fields
# whose owning resource permits it.
_AUDIT_COSMETIC: dict[str, dict[str, _Validator]] = {
    "guild": {
        "name": _string,
        "preferred_locale": _string,
        "description": _nullable(_string),
        "vanity_url_code": _nullable(_string),
        "icon": _nullable(_string),
        "icon_hash": _nullable(_string),
        "splash": _nullable(_string),
        "splash_hash": _nullable(_string),
        "discovery_splash": _nullable(_string),
        "discovery_splash_hash": _nullable(_string),
        "banner": _nullable(_string),
        "banner_hash": _nullable(_string),
        "region": _nullable(_string),
        "afk_timeout": _integer,
        "default_message_notifications": _integer,
        "verification_level": _integer,
        "explicit_content_filter": _integer,
        "mfa_level": _integer,
        "system_channel_flags": _integer,
        "premium_tier": _integer,
        "widget_enabled": _boolean,
        "premium_progress_bar_enabled": _boolean,
        "afk_channel_id": _nullable(_id),
        "widget_channel_id": _nullable(_id),
        "system_channel_id": _nullable(_id),
        "rules_channel_id": _nullable(_id),
        "public_updates_channel_id": _nullable(_id),
        "safety_alerts_channel_id": _nullable(_id),
        "joined_at": _nullable(_timestamp),
    },
    "channel": {
        "topic": _nullable(_string),
        "rtc_region": _nullable(_string),
        "position": _integer,
        "bitrate": _integer,
        "user_limit": _integer,
        "rate_limit_per_user": _integer,
        "video_quality_mode": _integer,
        "default_auto_archive_duration": _integer,
        "default_thread_rate_limit_per_user": _integer,
        "default_forum_layout": _integer,
        "default_sort_order": _nullable(_integer),
        "last_message_id": _nullable(_id),
        "last_pin_timestamp": _nullable(_timestamp),
        "available_tags": _tags,
        "default_reaction_emoji": _nullable(_emoji_reference),
    },
    "member": {
        "nick": _nullable(_string),
        "avatar": _nullable(_string),
        "avatar_hash": _nullable(_string),
        "banner": _nullable(_string),
        "banner_hash": _nullable(_string),
        "flags": _integer,
        "mute": _boolean,
        "deaf": _boolean,
        "pending": _boolean,
        "premium_since": _nullable(_timestamp),
        "joined_at": _nullable(_timestamp),
        "communication_disabled_until": _nullable(_timestamp),
        "avatar_decoration_data": _nullable(_object),
    },
    "role": {
        "name": _string,
        "icon": _nullable(_string),
        "icon_hash": _nullable(_string),
        "unicode_emoji": _nullable(_string),
        "color": _integer,
        "position": _integer,
        "hoist": _boolean,
        "mentionable": _boolean,
        "managed": _boolean,
        "colors": _colors,
        "tags": _object,
    },
    "thread": {
        "name": _string,
        "message_count": _integer,
        "member_count": _integer,
        "total_message_sent": _integer,
        "auto_archive_duration": _archive_duration,
        "rate_limit_per_user": _integer,
        "locked": _boolean,
        "invitable": _boolean,
        "applied_tags": _ids,
        "archive_timestamp": _timestamp,
        "create_timestamp": _nullable(_timestamp),
        "last_pin_timestamp": _nullable(_timestamp),
        "last_message_id": _nullable(_id),
    },
}

_AUDIT_AUTHORITY: dict[str, frozenset[str]] = {
    "guild": frozenset({"id", "guild_id", "owner_id", "roles", "members", "channels", "threads"}),
    "channel": frozenset({"type", "name", "parent_id", "permission_overwrites", "flags"}),
    "member": frozenset({"roles", "user", "bot", "$add", "$remove"}),
    "role": frozenset({"permissions", "flags"}),
    "thread": frozenset({"type", "parent_id", "archived", "thread_metadata", "flags", "owner_id"}),
}
_AUDIT_RESOURCE_FIELDS: dict[str, dict[str, _Validator]] = {
    "participation": {"channel_id": _id, "user_id": _id},
    "invite": _INVITE_FIELDS,
    "webhook": _FIELDS["webhook"],
    "emoji": _FIELDS["emoji"],
    "message_resource": {"channel_id": _id, "message_id": _id, "user_id": _id, "count": _integer},
    "integration": _INTEGRATION_FIELDS,
    "stage": _FIELDS["stage"],
    "sticker": _FIELDS["sticker"],
    "scheduled": _SCHEDULED_FIELDS,
    "sound": _SOUND_FIELDS,
    "automod_rule": {
        **_AUTOMOD_RULE_FIELDS,
        "$add_keyword_filter": _strings,
        "$remove_keyword_filter": _strings,
    },
    "automod_execution": _AUTOMOD_EXECUTION_FIELDS,
    "monetization": {"id": _id},
    "onboarding_prompt": _FIELDS["onboarding_prompt"],
    "onboarding": {"default_channel_ids": _ids, "enabled": _boolean, "mode": _integer},
    "home": {"id": _id},
}


@dataclass(frozen=True)
class _Change:
    sides: _Object

    def pair(self, *, nullable: bool = False) -> tuple[object, object]:
        if nullable:
            return self.sides.get("old_value"), self.sides.get("new_value")
        return self.sides["old_value"], self.sides["new_value"]

    def supplied(self) -> tuple[object, ...]:
        return tuple(self.sides.values())

    def only(self, side: str) -> object:
        _require(self.sides.keys() == {side})
        return self.sides[side]


def _audit_changes(value: object, rule: _AuditRule) -> dict[str, _Change]:
    changes: dict[str, _Change] = {}
    rows = _array(value)
    _require(rule.mode != "update" or bool(rows))
    for raw in rows:
        row = _object(raw)
        key = _nonempty(row["key"])
        if (rule.kind == "guild" and key == "nsfw_level") or (
            rule.kind in {"channel", "thread"} and key == "nsfw"
        ):
            continue
        sides = {side: row[side] for side in ("old_value", "new_value") if side in row}
        _require(key not in changes and bool(sides))
        changes[key] = _Change(sides)
    return changes


def _assignment(
    changes: Mapping[str, _Change], target: str, projection: CertifiedProjection | None
) -> Decision:
    _projected_member(projection, target)
    assert projection is not None
    ids: set[str] = set()
    for delta in changes.values():
        roles = _inventory_ids(delta.only("new_value"))
        _require(bool(roles) and roles <= projection.roles.keys())
        _require(projection.guild_id not in roles and not (ids & roles))
        ids.update(roles)
    _require(bool(ids))
    return "yes"


def _audit_overwrite(
    changes: Mapping[str, _Change],
    target: str,
    rule: _AuditRule,
    options: _Object,
    projection: CertifiedProjection | None,
) -> Decision:
    if projection is None:
        return "unknown"
    row = projection.channels[target]
    _require(row[0] in _ORDINARY_CHANNELS)
    _require(changes.keys() <= {"id", "type", "allow", "deny"})
    overwrite_id = _id(options["id"])
    kind = int(_string(_one_of_strings("0", "1")(options["type"])))
    _require(kind == 1 or overwrite_id in projection.roles)
    for value in changes["id"].supplied() if "id" in changes else ():
        _require(_id(value) == overwrite_id)
    for value in changes["type"].supplied() if "type" in changes else ():
        _require(_overwrite_type(value, audit=True) == kind)
    certified = next(
        (
            (allow, deny)
            for role, identity, allow, deny in _projected_overwrites(row)
            if (role, identity) == (kind, overwrite_id)
        ),
        (0, 0),
    )
    if rule.mode == "create":
        before = (0, 0)
        after = tuple(_bits(changes[key].only("new_value")) for key in ("allow", "deny"))
    elif rule.mode == "delete":
        before = tuple(_bits(changes[key].only("old_value")) for key in ("allow", "deny"))
        after = (0, 0)
    else:
        _require(bool(changes.keys() & {"allow", "deny"}))
        pairs = [
            tuple(_bits(value) for value in changes[key].pair()) if key in changes else (bits, bits)
            for key, bits in zip(("allow", "deny"), certified, strict=True)
        ]
        before = tuple(pair[0] for pair in pairs)
        after = tuple(pair[1] for pair in pairs)
    return "yes" if before != certified or after != certified else "no"


def _thread_parent(
    value: object,
    target: str,
    kind: int | None,
    projection: CertifiedProjection,
) -> str:
    parent = _id(value)
    parent_kind = _known_parent(parent, target, projection)
    if kind is None:
        _require(any(parent_kind in compatible for compatible in _THREAD_PARENTS.values()))
    else:
        _require(parent_kind in _THREAD_PARENTS[kind])
    return parent


def _audit_thread_creation(
    changes: Mapping[str, _Change],
    target: str,
    projection: CertifiedProjection | None,
) -> Decision:
    if projection is None or target in projection.channels:
        return "unknown"
    values = {key: change.only("new_value") for key, change in changes.items()}
    cosmetics = _AUDIT_COSMETIC["thread"]
    _require(
        values.keys()
        <= cosmetics.keys()
        | _AUDIT_AUTHORITY["thread"]
        | {
            "id",
            "guild_id",
            "newly_created",
            "member",
            "members",
        }
    )
    _supplied(values, cosmetics)
    _supplied(values, {"owner_id": _id, "flags": _channel_flags, "newly_created": _boolean})
    if "id" in values:
        _require(_id(values["id"]) == target)
    kind = _integer(values["type"]) if "type" in values else None
    _require(kind is None or kind in _THREAD_PARENTS)
    if "parent_id" in values:
        _thread_parent(values["parent_id"], target, kind, projection)
    if "archived" in values:
        _require(not _boolean(values["archived"]))
    if "thread_metadata" in values:
        _require(not _archive(values["thread_metadata"]))
    return "no"


def _audit_structural(
    rule: _AuditRule,
    target: str,
    changes: Mapping[str, _Change],
    projection: CertifiedProjection | None,
) -> Decision:
    side = "new_value" if rule.mode == "create" else "old_value"
    kind = rule.kind
    fields = _AUDIT_COSMETIC[kind]
    values: _Object = {}
    for key, change in changes.items():
        if key in _AUDIT_AUTHORITY[kind] or key in {"id", "guild_id"}:
            values[key] = change.only(side)
        elif key in fields:
            for supplied in change.supplied():
                fields[key](supplied)
        else:
            _require(key not in _RECOGNIZED_KEYS)
    if "id" in values:
        _require(_id(values["id"]) == target)
    match kind:
        case "channel":
            _supplied(
                values,
                {
                    "type": _one_of(*sorted(_ORDINARY_CHANNELS)),
                    "name": _string,
                    "flags": _channel_flags,
                },
            )
            if values.get("parent_id") is not None:
                _require(values.get("type") != _CATEGORY)
                _require(_known_parent(_id(values["parent_id"]), target, projection) == _CATEGORY)
            if "permission_overwrites" in values:
                _overwrites(values["permission_overwrites"], projection, audit=True)
        case "thread":
            _supplied(
                values,
                {
                    "type": _one_of(10, 11, 12),
                    "flags": _channel_flags,
                    "owner_id": _id,
                    "archived": _boolean,
                },
            )
            if "thread_metadata" in values:
                archived = _archive(values["thread_metadata"])
                _require("archived" not in values or archived == values["archived"])
            if "parent_id" in values:
                parent = _id(values["parent_id"])
                known_parent = _known_parent(parent, target, projection)
                _require(any(known_parent in parents for parents in _THREAD_PARENTS.values()))
                if "type" in values:
                    _require(known_parent in _THREAD_PARENTS[_integer(values["type"])])
            if projection is not None and target in projection.channels:
                old = projection.channels[target]
                _require(old[0] in _THREAD_PARENTS)
                _require("type" not in values or values["type"] == old[0])
                _require("parent_id" not in values or values["parent_id"] == old[1])
        case "role":
            _supplied(values, {"permissions": _bits, "flags": _one_of(0, 1)})
        case "member":
            _require(not (values.keys() & {"$add", "$remove"}))
            if "user" in values:
                user_id, bot = _profile(_object(values["user"]))
                _require(
                    user_id == target
                    and ("bot" not in values or bot is None or values["bot"] == bot)
                )
            if "bot" in values:
                _boolean(values["bot"])
            if "roles" in values:
                _member_roles(values["roles"], projection)
        case _:
            raise ValueError("unrecognized structural target")
    return "yes"


def _audit_archive_sides(changes: Mapping[str, _Change]) -> tuple[bool, bool] | None:
    states = None
    if "archived" in changes:
        before, after = changes["archived"].pair()
        states = (_boolean(before), _boolean(after))
    if "thread_metadata" in changes:
        before, after = changes["thread_metadata"].pair()
        metadata_states = (_archive(before), _archive(after))
        _require(states is None or states == metadata_states)
        states = metadata_states
    return states


def _audit_thread_update(
    changes: Mapping[str, _Change],
    target: str,
    projection: CertifiedProjection,
) -> Decision:
    states = _audit_archive_sides(changes)
    old = projection.channels.get(target)
    kinds: tuple[int, int] | None = None
    if "type" in changes:
        first, second = changes["type"].pair()
        kinds = (_integer(first), _integer(second))
        _require(kinds[0] == kinds[1] and kinds[0] in _THREAD_PARENTS)
    parents = None
    if "parent_id" in changes:
        first, second = changes["parent_id"].pair()
        kind = kinds[0] if kinds is not None else old[0] if old is not None else None
        _require(kind is None or kind in _THREAD_PARENTS)
        parents = (
            _thread_parent(first, target, kind, projection),
            _thread_parent(second, target, kind, projection),
        )
        _require(parents[0] == parents[1])
    for key, check in (("flags", _channel_flags), ("owner_id", _id)):
        if key in changes:
            for value in changes[key].pair():
                check(value)
    if old is None:
        return (
            "no"
            if states == (True, False) and kinds is not None and parents is not None
            else "unknown"
        )
    _require(old[0] in _THREAD_PARENTS and (kinds is None or kinds[0] == old[0]))
    _require(parents is None or parents[0] == old[1])
    return "yes" if old[0] in PUBLIC_THREAD_TYPES and states is not None and any(states) else "no"


def _audit_update(
    kind: str,
    target: str,
    changes: Mapping[str, _Change],
    projection: CertifiedProjection | None,
) -> Decision:
    if projection is None:
        return "unknown"
    cosmetics = _AUDIT_COSMETIC[kind]
    authority: dict[str, _Change] = {}
    for key, change in changes.items():
        if key in _AUDIT_AUTHORITY[kind]:
            authority[key] = change
        else:
            check = cosmetics[key]
            for value in change.supplied():
                check(value)
    if kind == "thread":
        return _audit_thread_update(authority, target, projection)
    effects: list[Decision] = []
    if kind == "guild":
        _require(target == projection.guild_id)
        for key, change in authority.items():
            for value in change.pair():
                if key == "owner_id":
                    effects.append("yes" if _id(value) != projection.owner_id else "no")
                elif key == "roles":
                    effects.append(
                        "yes" if _inventory_ids(value) != set(projection.roles) else "no"
                    )
                elif key == "members":
                    _inventory_ids(value, member=True)
                elif key in {"channels", "threads"}:
                    _inventory_ids(value)
                else:
                    _require(_id(value) == target)
    elif kind == "channel":
        old = projection.channels[target]
        _require(old[0] in _ORDINARY_CHANNELS)
        for key, change in authority.items():
            for value in change.pair(nullable=key == "parent_id"):
                if key == "permission_overwrites":
                    effects.append(
                        "yes"
                        if _overwrites(value, projection, audit=True) != _projected_overwrites(old)
                        else "no"
                    )
                else:
                    _CHANNEL_FIELDS[key](value)
                    row = _Node({"id": target, key: value}, "channel", "", None, "", None, 0)
                    effects.append(_channel(row, int(projection.guild_id), projection))
    elif kind == "role":
        old_permissions = projection.roles[target] & _ROLE_PERMISSION_MASK
        for key, change in authority.items():
            for value in change.pair():
                if key == "permissions":
                    bits = _bits(value, mask=_ROLE_PERMISSION_MASK)
                    effects.append("yes" if bits != old_permissions else "no")
                else:
                    _one_of(0, 1)(value)
    else:
        old_bot, old_roles = projection.members[target]
        assignments = {
            key: change for key, change in authority.items() if key in {"$add", "$remove"}
        }
        if assignments:
            effects.append(_assignment(assignments, target, projection))
        for side in range(2):
            explicit: set[bool] = set()
            implicit = None
            if "user" in authority:
                user = _object(authority["user"].pair()[side])
                user_id, implicit = _profile(user)
                _require(user_id == target)
                if "bot" in user:
                    explicit.add(_boolean(user["bot"]))
            if "bot" in authority:
                explicit.add(_boolean(authority["bot"].pair()[side]))
            _require(len(explicit) <= 1)
            bot = next(iter(explicit)) if explicit else implicit
            roles = (
                _member_roles(authority["roles"].pair()[side], projection)
                if "roles" in authority
                else old_roles
            )
            effects.append(
                "yes" if roles != old_roles or (bot is not None and bot != old_bot) else "no"
            )
    return _combine(*effects)


def _audit(data: _Object, projection: CertifiedProjection | None) -> Decision:
    rule = _audit_rule(data)
    if rule is None or rule.kind == "prune":
        return "unknown"
    target = data["target_id"]
    options = _object(data.get("options", {}))
    changes = _audit_changes(data.get("changes", []), rule)
    if rule.kind == "overwrite":
        return _audit_overwrite(changes, _id(target), rule, options, projection)
    if rule.mode == "update":
        return _audit_update(rule.kind, _id(target), changes, projection)
    if rule.mode == "assign":
        _require(changes.keys() <= {"$add", "$remove"})
        return _assignment(changes, _id(target), projection)
    if rule.mode == "command":
        _id(target)
        for key, change in changes.items():
            for value in change.supplied():
                row = _object(value)
                _require(_id(row["id"]) == _id(key))
        return "no"
    if rule.kind == "thread" and rule.mode == "create":
        return _audit_thread_creation(changes, _id(target), projection)
    if rule.mode in {"create", "delete"}:
        return _audit_structural(rule, _id(target), changes, projection)
    fields = _AUDIT_RESOURCE_FIELDS[rule.kind]
    for key, change in changes.items():
        if key == "guild_id":
            continue
        if key in fields:
            for value in change.supplied():
                fields[key](value)
        elif (rule.kind, key) in {
            ("automod_rule", "actions"),
            ("onboarding", "prompts"),
            ("onboarding_prompt", "options"),
        }:
            for value in change.supplied():
                rows = _array(value)
                if key == "actions":
                    _require(bool(rows))
        else:
            _require(key not in _RECOGNIZED_KEYS)
    return "no"


def _automod_action(data: _Object) -> None:
    kind = _integer(data["type"])
    metadata = _object(data.get("metadata", {}))
    supplied_parameters = metadata.keys() & {"custom_message", "channel_id", "duration_seconds"}
    match kind:
        case 1:
            _require(supplied_parameters <= {"custom_message"})
            message = metadata.get("custom_message")
            _require(message is None or len(_string(message)) <= 150)
        case 2:
            _require(supplied_parameters == {"channel_id"})
            _id(metadata["channel_id"])
        case 3:
            _require(supplied_parameters == {"duration_seconds"})
            _require(1 <= _integer(metadata["duration_seconds"]) <= 2419200)
        case 4:
            _require(not metadata)
        case _:
            raise ValueError("unrecognized action")


def _installation_owners(data: _Object, *, guild: int | None) -> None:
    _require(data.keys() <= {"0", "1"})
    for key, value in data.items():
        if key != "0" or value != "0" or guild is not None:
            _id(value)


# A known object can own these ambiguous fields only in the stated relation.
# For example, effective permissions are a summary in interactions, while a
# permission definition on a role must match the certified role.
def _judge(
    node: _Node,
    guild: int | None,
    projection: CertifiedProjection | None,
) -> Decision:
    data, kind = node.data, node.kind
    checks = _FIELDS.get(kind, {})
    owned = set(checks) | {"guild_id"}
    if kind in {"member", "channel"} and node.context == "summary":
        owned.add("permissions")
        if "permissions" in data:
            _bits(data["permissions"])
    if kind == "channel" and "owner_id" in data:
        raw = data.get("type")
        if raw is None and projection is not None:
            row = projection.channels.get(_id(data["id"]))
            raw = row[0] if row is not None else None
        _require(type(raw) is int and (raw == 3 or raw in _THREAD_PARENTS))
        _id(data["owner_id"])
        owned.add("owner_id")
    if kind == "channel" and "member_count" in data:
        if "type" in data:
            count_kind = _integer(data["type"])
        else:
            if projection is None:
                raise ValueError("unresolved thread count")
            count_kind = projection.channels[_row_id(node)][0]
        _require(count_kind in _THREAD_PARENTS)
        _integer(data["member_count"])
        owned.add("member_count")
    if kind == "component" and "name" in data:
        _require(data.get("type") == 13)
    if kind == "snapshot" and "message" in data and _has_historical_message(node, "message"):
        owned.add("message")
    if kind == "installation_owners":
        _installation_owners(data, guild=guild)
    if kind == "channel_mention":
        _require(
            not (
                data.keys() & {"parent_id", "permission_overwrites", "thread_metadata", "archived"}
            )
        )
    _require(all(_child(node, key) is not None for key in (_RECOGNIZED_KEYS & data.keys()) - owned))
    if kind == "overwrite" and node.context == "audit":
        _overwrite_type(data["type"], audit=True)
        _supplied(data, {"id": _id, "allow": _bits, "deny": _bits})
    else:
        _supplied(data, checks)
    if node.index is not None and kind not in {"member", "oauth_config"}:
        _row_id(node)
    parent = node.parent
    match kind:
        case "guild":
            return _guild(node, projection)
        case "member":
            return _member(node, projection)
        case "role":
            return _role(node, projection)
        case "channel":
            return _channel(node, guild, projection)
        case "user" | "embed_author_user":
            return _user(node, guild, projection)
        case "chunk":
            return _chunk(data, projection)
        case "thread_sync":
            return _thread_list(data, projection)
        case "thread_member":
            _thread_member_identity(node, projection)
        case "presence":
            user = _object(data["user"])
            if parent is not None and parent.kind == "thread_member":
                _require(_id(user["id"]) == _thread_member_identity(parent, projection)[1])
        case "message":
            _id(data["id"])
            channel_id = _id(data["channel_id"])
            if parent is not None and node.context == "starter":
                _require(channel_id == _id(parent.data["id"]))
            if parent is not None and node.context == "originating":
                if "channel_id" in parent.data:
                    _require(channel_id == _id(parent.data["channel_id"]))
                if "channel" in parent.data:
                    _require(channel_id == _id(_object(parent.data["channel"])["id"]))
            if "message_snapshots" in data:
                snapshots = _array(data["message_snapshots"])
                _require(len(snapshots) == 1 and _is_forward(data))
                _object(_object(snapshots[0])["message"])
        case "message_reference":
            _reference(data)
        case "channel_mention":
            _require({"id", "guild_id", "type", "name"} <= data.keys())
        case "primary_guild":
            _require("identity_guild_id" in data)
        case "interaction_metadata" | "triggering_metadata" | "legacy_interaction":
            _id(data["id"])
            checks["type"](data["type"])
            user_id = _id(_object(data["user"])["id"])
            if kind == "triggering_metadata" and parent is not None:
                _require(parent.data.get("type") == 5)
                _require(user_id == _id(_object(parent.data["user"])["id"]))
        case "team_member":
            _require(parent is not None and _id(data["team_id"]) == _id(parent.data["id"]))
            _id(_object(data["user"])["id"])
            _strings(data["permissions"])
        case "reaction_emoji":
            if data["id"] is None:
                _nonempty(data["name"])
        case "emoji" | "attachment" | "sticker" | "sticker_item" | "onboarding_prompt":
            _id(data["id"])
        case "onboarding_option":
            if "id" not in data:
                _require(node.context == "nested" and "emoji" not in data)
                _require({"channel_ids", "role_ids", "title", "description"} <= data.keys())
                _supplied(data, {"emoji_id": _id, "emoji_name": _string})
        case "activity_emoji":
            _nonempty(data["name"])
        case "welcome_channel":
            _id(data["channel_id"])
        case "stage":
            _id(data["id"])
            _id(data["channel_id"])
        case "sound":
            _id(data["sound_id"])
            if "user" in data and "user_id" in data:
                _require(_id(_object(data["user"])["id"]) == data["user_id"])
        case "scheduled":
            _id(data["id"])
            entity_type = data.get("entity_type")
            if entity_type in (1, 2):
                _id(data["channel_id"])
            elif entity_type == 3:
                _require("channel_id" in data and data["channel_id"] is None)
        case "command_target":
            _require({"id", "type", "permission"} <= data.keys())
        case "default_selection":
            _require({"id", "type"} <= data.keys())
        case "automod_rule":
            if "actions" in data:
                _require(bool(_array(data["actions"])))
        case "automod_action":
            _automod_action(data)
        case "audit":
            return _audit(data, projection)
        case "assignment_role":
            if "permissions" in data:
                return _role(node, projection)
        case "embed_author":
            _string(data["name"])
        case "forum_tag":
            _tags([data])
        case "reaction_reference":
            _emoji_reference(data)
        case "integration_account":
            _string(data["id"])
            _string(data["name"])
        case _:
            pass
    return "no"


def _authenticated_user(root: _Object, projections: Mapping[int, CertifiedProjection]) -> None:
    _require("guild_id" not in root)
    user_id, bot = _profile(root)
    _require(bot is not False)
    for key, row in projections.items():
        _require(type(key) is int and _id(row.guild_id) == str(key))
        _require(row.bot_user_id == user_id and row.members[user_id][0])


def _controls(frame: _Object, opcode: int) -> tuple[EventEffect, ...]:
    _require(frame.get("t") is None and frame.get("s") is None)
    if opcode == 1:
        if frame["d"] is not None:
            _integer(frame["d"])
        return _GLOBAL_NO
    if opcode == 11 and frame["d"] is None:
        return _GLOBAL_NO
    return _GLOBAL_UNKNOWN


def classify_frame(
    data: str, projections: Mapping[int, CertifiedProjection]
) -> tuple[EventEffect, ...]:
    try:
        frame = _object(utils._from_json(data))  # pyright: ignore[reportPrivateUsage]
        opcode = _integer(frame["op"])
        if opcode != 0:
            return _controls(frame, opcode)
        name = frame.get("t")
        rule = _DISPATCH_RULES.get(name) if isinstance(name, str) else None
        if rule is not None and rule.scope == "session":
            return _GLOBAL_UNKNOWN
        root = _object(frame["d"])
        reports, scopes, issues = _collect(frame, rule)
        guilds = _resolve(root, rule, scopes, projections, issues)
        guild = guilds[0]
        if rule is not None and rule.scope == "authenticated":
            _authenticated_user(root, projections)
    except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
        return _GLOBAL_UNKNOWN

    base: Decision = "unknown"
    if (
        rule is not None
        and set(rule.required) <= root.keys()
        and (rule.scope != "required" or guild is not None)
    ):
        base = rule.decision
    try:
        if "s" in frame:
            _integer(frame["s"])
    except ValueError:
        base = "unknown"

    effects: dict[int | None, Decision] = {guild: base}
    for scope in issues:
        effects[guilds[scope]] = "unknown"
    for report in reports:
        report_guild = guilds[report.scope]
        projection = projections.get(report_guild) if report_guild is not None else None
        try:
            decision = _judge(report, report_guild, projection)
            if (
                rule is not None
                and rule.scope == "authenticated"
                and report.parent is not None
                and report.kind in {"guild", "member", "role", "channel", "user", "thread_member"}
            ):
                decision = "unknown"
        except (KeyError, ValueError, TypeError, OverflowError, RecursionError):
            decision = "unknown"
        effects[report_guild] = _combine(effects.get(report_guild, "no"), decision)
    if effects.get(None) == "unknown":
        return _GLOBAL_UNKNOWN
    return tuple(
        EventEffect(key, effects[key]) for key in sorted(effects, key=lambda key: key or 0)
    )
