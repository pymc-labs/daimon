"""Discord gateway receipt observation."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import TYPE_CHECKING, Protocol, cast
from uuid import UUID

if TYPE_CHECKING:
    from daimon.core.stores.audience_facts import StoredRoom

    import discord
    from discord.gateway import DiscordWebSocket
    from discord.state import ConnectionState

    from .audience_rest import GuildSnapshot, ParsedScan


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
