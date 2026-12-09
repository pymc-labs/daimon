"""What the demo chat's read tool calls, as ports on `McpRuntime`.

The tool learns who asks from the call's turn origin, builds their audience from the directory,
reads main's per-room rule on the read's own connection and reads the stored days, which writes
the call's receipt; a call that ends without one has it written after. Each default
looks its function up when called (`late`), so a test passes fakes in instead of patching the
tool's module. The clocks are ports too.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Protocol

from daimon.core.turn.ports import late

if TYPE_CHECKING:
    from daimon.adapters.mcp.auth.resolver import AuthIdentity
    from daimon.adapters.mcp.runtime import McpRuntime
    from daimon.adapters.mcp.tools._channel_policy import ChannelReadPolicy
    from daimon.core.access_policy import TenantAccessPolicy
    from daimon.core.audience import AudienceContext
    from daimon.core.directory import AskedFrom
    from daimon.core.ids import TenantId
    from daimon.core.stores.domain import TurnOriginRow
    from daimon.data.embed import Embedder
    from daimon.data.read_tool import DemoRecord
    from daimon.data.store import CallReceipt
    from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

__all__ = ["DemoPorts"]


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
    """The asker's audience in a place, from the directory (`build_audience`)."""

    async def __call__(
        self,
        engine: AsyncEngine,
        tenant_id: TenantId,
        asked: AskedFrom,
        *,
        now: datetime,
        clock: Callable[[], float] = time.monotonic,
    ) -> AudienceContext | None: ...


class RoomPolicy(Protocol):
    """Main's access policy, read on the store's connection in the read's transaction."""

    async def __call__(
        self, conn: AsyncConnection, tenant_id: TenantId, *, now: datetime
    ) -> TenantAccessPolicy: ...


class ReadRecords(Protocol):
    """The stored days an audience reads, or those that match a query, with the call's
    receipt committed with the read (`read_demo_records`)."""

    async def __call__(
        self,
        engine: AsyncEngine,
        audience: AudienceContext,
        *,
        receipt: CallReceipt,
        limit: int = 20,
        query: str | None = None,
        embedder: Embedder | None = None,
    ) -> list[DemoRecord]: ...


class SettleReceipt(Protocol):
    """The receipt of a call that ended without one, in its own transaction
    (`write_unwritten_receipt`)."""

    async def __call__(self, engine: AsyncEngine, call: CallReceipt) -> None: ...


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


def _read_records() -> ReadRecords:
    from daimon.data.read_tool import read_demo_records

    return read_demo_records


def _settle_receipt() -> SettleReceipt:
    from daimon.data.store import write_unwritten_receipt

    return write_unwritten_receipt


def _now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class DemoPorts:
    """The demo chat tool's collaborators; each default is the production function."""

    session_origin: SessionOrigin = field(default_factory=lambda: late(_session_origin))
    read_policy: ReadPolicy = field(default_factory=lambda: late(_read_policy))
    build_audience: BuildAudience = field(default_factory=lambda: late(_build_audience))
    room_policy: RoomPolicy = main_room_policy
    read_records: ReadRecords = field(default_factory=lambda: late(_read_records))
    settle_receipt: SettleReceipt = field(default_factory=lambda: late(_settle_receipt))
    now: Callable[[], datetime] = _now
    clock: Callable[[], float] = time.monotonic
