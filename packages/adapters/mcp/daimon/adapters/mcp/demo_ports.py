"""What server history's tools call, as ports on `McpRuntime`.

The tools learn who asks from the call's turn origin, build their audience from the directory,
read main's per-room rule on the read's own connection, and read: the stored days or those that
match a query, in a period, with what the copy still owes it, or an add-on's outside tool
(`live_read`). They rename a day and undo that (`run_change`, `undo_change`). Each call writes
its receipt; a call that ends without one has it written after (`settle_receipt`). Each default
is imported when the bundle is built, not when this module is, and a test passes fakes in
instead of patching the tools' module. The clocks, the waits between builds and their bounds
(`Retry`, `READ_DEADLINE_S`, `CALL_DEADLINE_S`) are ports too.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from daimon.core.extend import CALL_SECONDS

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.audience import AudienceContext, Rebuild
    from daimon.core.changes import ChangeRequest, Receipt, UndoRequest
    from daimon.core.directory import AskedFrom
    from daimon.core.ids import TenantId
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.data.demo_edit import NewTitle, TitleState
    from daimon.data.live_read import LiveRead, Shown
    from daimon.data.read_tool import DemoRead, Period
    from daimon.data.store import CallReceipt
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = ["CALL_DEADLINE_S", "READ_DEADLINE_S", "DemoPorts", "Retry"]

READ_DEADLINE_S = 15.0
"""The one deadline of a read of copied history, search or not, from its receipt: one whose
last check has not passed by then releases nothing (`Deadline`)."""
CALL_DEADLINE_S = CALL_SECONDS + READ_DEADLINE_S
"""The one deadline of every other call (an add-on's read, a rename, an undo), from its
receipt: an outside call's own time (`CALL_SECONDS`) and a read's. One whose last check has
not passed by then lets nothing out and makes no change. An undo's notebook take-down
(`take_down.IN_CALL`) fits inside it."""


@dataclass(frozen=True)
class Retry:
    """How a call builds its audience again while room permissions are changing: at most
    ``attempts`` builds, waiting ``waits`` between them, and none started ``bound_s`` after
    the call began."""

    attempts: int = 4
    waits: tuple[float, ...] = (0.5, 1.0, 1.5)
    bound_s: float = 3.5


class SessionOrigin(Protocol):
    """The live turn the call's signed session runs (`get_session_turn_origin`)."""

    async def __call__(self, runtime: McpRuntime, auth: AuthIdentity) -> TurnOriginRow | None: ...


class ReadPolicy(Protocol):
    """Who reads and from where, for main's per-room rule (`load_read_policy`)."""

    async def __call__(
        self,
        runtime: McpRuntime,
        auth: AuthIdentity,
        *,
        origin_context_id: str | None,
        resolve_without_seals: bool = False,
    ) -> ChannelReadPolicy: ...


class BuildAudience(Protocol):
    """The asker's audience in a place, from the directory (`build_audience`), read on an
    engine or on a read's own connection."""

    async def __call__(
        self,
        bind: AsyncEngine | AsyncConnection,
        tenant_id: TenantId,
        asked: AskedFrom,
        *,
        now: datetime,
        rebuild: Rebuild,
        clock: Callable[[], float] = time.monotonic,
    ) -> AudienceContext | None: ...


class RoomPolicy(Protocol):
    """Main's access policy, read on the store's connection in the read's transaction."""

    async def __call__(
        self, conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy: ...


class ReadDemo(Protocol):
    """The stored days an audience reads, or those that match a query, in a period, and what
    the copy still owes it, with the call's receipt committed with the read (`read_demo`)."""

    async def __call__(
        self,
        engine: AsyncEngine,
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        period: Period = ...,
    ) -> DemoRead: ...


class CheckDirectory(Protocol):
    """Whether the workspace's directory holds main's facts as they stand (`check_directory`):
    raises `MainMoved` when not."""

    async def __call__(
        self, engine: AsyncEngine, tenant_id: TenantId, *, clock: Callable[[], datetime]
    ) -> None: ...


class LiveReadPort(Protocol):
    """An add-on's read, decided after its outside call, with the call's receipt committed
    before anything is returned (`live_call`)."""

    async def __call__(self, engine: AsyncEngine, request: LiveRead) -> Shown: ...


class SettleReceipt(Protocol):
    """The receipt of a call that ended without one, in its own transaction
    (`write_unwritten_receipt`)."""

    async def __call__(self, engine: AsyncEngine, call: CallReceipt) -> None: ...


class RunChange(Protocol):
    """A rename of a day, decided, made and journaled in one transaction (`run_change`)."""

    async def __call__(
        self, engine: AsyncEngine, request: ChangeRequest[TitleState, NewTitle]
    ) -> Receipt: ...


class UndoChange(Protocol):
    """The undo of a rename by the person who made it (`undo_change`)."""

    async def __call__(
        self, engine: AsyncEngine, request: UndoRequest[TitleState, NewTitle]
    ) -> Receipt: ...


async def main_room_policy(
    conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
) -> TenantAccessPolicy:
    """Main's policy through the store's views, its audience mode resolved as main does."""
    from daimon.core.channel_audience import mode_from_rows
    from daimon.data.store import load_room_policy

    return await load_room_policy(conn, tenant_id, now=now, resolve_mode=mode_from_rows)


def _session_origin() -> SessionOrigin:
    from daimon.adapters.mcp.tools._channel_policy import get_session_turn_origin

    return get_session_turn_origin


def _read_policy() -> ReadPolicy:
    from daimon.adapters.mcp.tools._channel_policy import load_read_policy

    return load_read_policy


def _build_audience() -> BuildAudience:
    from daimon.core.directory import build_audience

    return build_audience


def _read() -> ReadDemo:
    from daimon.data.read_tool import read_demo

    return read_demo


def _check_directory() -> CheckDirectory:
    from daimon.data.store import check_directory

    return check_directory


def _live_read() -> LiveReadPort:
    from daimon.data.live_read import live_call

    return live_call


def _settle_receipt() -> SettleReceipt:
    from daimon.data.store import write_unwritten_receipt

    return write_unwritten_receipt


def _run_change() -> RunChange:
    from daimon.core.changes import run_change

    return run_change


def _undo_change() -> UndoChange:
    from daimon.core.changes import undo_change

    return undo_change


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class DemoPorts:
    """Server history tools' collaborators; each default is the production function."""

    session_origin: SessionOrigin = field(default_factory=_session_origin)
    read_policy: ReadPolicy = field(default_factory=_read_policy)
    build_audience: BuildAudience = field(default_factory=_build_audience)
    room_policy: RoomPolicy = main_room_policy
    read: ReadDemo = field(default_factory=_read)
    check_directory: CheckDirectory = field(default_factory=_check_directory)
    live_read: LiveReadPort = field(default_factory=_live_read)
    run_change: RunChange = field(default_factory=_run_change)
    undo_change: UndoChange = field(default_factory=_undo_change)
    settle_receipt: SettleReceipt = field(default_factory=_settle_receipt)
    now: Callable[[], datetime] = _now
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    retry: Retry = field(default_factory=Retry)
    read_deadline_s: float = READ_DEADLINE_S
    call_deadline_s: float = CALL_DEADLINE_S
