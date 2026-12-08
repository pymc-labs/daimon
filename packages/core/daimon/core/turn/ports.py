"""The turn's test seam: the ports the turn calls through `TurnDeps`.

Each port is a Protocol over a function the turn calls today. `TurnDeps` always
carries one of each, so a call site reads `deps.<port>(...)` with no branch, and a
test hands the turn a fake (`daimon.testing.turn.fakes`) instead of patching it.

A default port looks the old name up in the turn module that calls it, at each
call: `admission.resolve_config`, `admission.spend_gate` and the like. A test that
still patches that name (`patch("daimon.core.turn.admission.resolve_config")`, or
`monkeypatch.setattr` on the module) therefore still intercepts the call. The
module is imported inside a function because each of those modules imports
`TurnDeps`, which imports this one; the import goes when the defaults point at the
functions themselves.

The lookup goes through a module object, which the type checker cannot follow, so
the block at the end of each port file assigns each looked-up name to its port: a
change to a real function's signature fails the type check there.

The three ports whose signatures name Anthropic SDK types are in `sdk_ports.py`.
"""

from __future__ import annotations

from collections.abc import Callable
from types import ModuleType
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from datetime import datetime
    from decimal import Decimal

    from daimon.core.scope import DeploymentDefault, ResolvedConfig, ScopeContext
    from daimon.core.spend_gate import SpendBlock, SpendCheck, SpendRequest
    from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "ConfigResolution",
    "SpendGate",
    "admission_names",
    "late",
    "late_config_resolution",
    "late_spend_gate",
    "prepare_names",
    "run_names",
]


class ConfigResolution(Protocol):
    """`scoped_config_read.resolve`: the config a turn runs with, as admission asks for it."""

    async def __call__(
        self, session: AsyncSession, /, *, context: ScopeContext, default: DeploymentDefault
    ) -> ResolvedConfig: ...


class SpendGate(Protocol):
    """`spend_gate.spend_gate` and `spend_gate_in_new_session`, as admission calls them.

    Each returns the first check that stops the request, or None when it may spend.
    The default looks admission's name up at each call, including a call registered
    earlier and run later, such as the recheck a queued turn runs once it holds a slot.
    """

    async def spend_gate(
        self,
        session: AsyncSession,
        /,
        *,
        request: SpendRequest,
        markup: Decimal,
        now: datetime,
        checks: frozenset[SpendCheck] = ...,
    ) -> SpendBlock | None: ...

    async def spend_gate_in_new_session(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        /,
        *,
        request: SpendRequest,
        markup: Decimal,
        now: datetime | None = ...,
        checks: frozenset[SpendCheck] = ...,
    ) -> SpendBlock | None: ...


def late[**P, R](look: Callable[[], Callable[P, R]]) -> Callable[P, R]:
    """A default port: calls what `look` returns at each call, so a later patch still holds."""

    def call(*args: P.args, **kwargs: P.kwargs) -> R:
        return look()(*args, **kwargs)

    return call


def admission_names() -> ModuleType:
    """`daimon.core.turn.admission`, where the config and spend defaults look their names up."""
    from daimon.core.turn import admission

    return admission


def prepare_names() -> ModuleType:
    """`daimon.core.turn.prepare`, where the session-creation default looks its name up."""
    from daimon.core.turn import prepare

    return prepare


def run_names() -> ModuleType:
    """`daimon.core.turn.run`, where the model-call default looks its name up."""
    from daimon.core.turn import run

    return run


class _LateSpendGate:
    """The default `SpendGate`: admission's two names, looked up at each call."""

    spend_gate = staticmethod(late(lambda: admission_names().spend_gate))
    spend_gate_in_new_session = staticmethod(
        late(lambda: admission_names().spend_gate_in_new_session)
    )


def late_config_resolution() -> ConfigResolution:
    """The default `ConfigResolution`: `admission.resolve_config`, looked up at each call."""
    return late(lambda: admission_names().resolve_config)


def late_spend_gate() -> SpendGate:
    """The default `SpendGate`."""
    return _LateSpendGate()


if TYPE_CHECKING:
    # The names the defaults look up, held to their ports by the type checker.
    from daimon.core.turn import admission as _admission

    class _AdmissionSpendGate:
        spend_gate = staticmethod(_admission.spend_gate)
        spend_gate_in_new_session = staticmethod(_admission.spend_gate_in_new_session)

    _CONFIG_RESOLUTION: ConfigResolution = _admission.resolve_config
    _SPEND_GATE: SpendGate = _AdmissionSpendGate()
