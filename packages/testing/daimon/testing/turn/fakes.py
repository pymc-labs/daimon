"""Fakes for the turn's ports, and `deps_with_ports`, the turn bundle that carries them.

A test hands the turn a fake where a port stands (`daimon.core.turn.ports`) instead
of patching the function behind it::

    gate = FakeSpendGate(block="balance_depleted")
    deps = deps_with_ports(client, sessionmaker, fakes=PortFakes(spend_gate=gate))

Each fake answers with the value it was built with, as `AsyncMock(return_value=...)`
does, and keeps each call as a `Call`. The fakes for the three ports whose
signatures name Anthropic SDK types are in `daimon.testing.turn.sdk_fakes`.
"""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from types import CoroutineType
from typing import Concatenate, Protocol

from daimon.core.scope import DeploymentDefault, ResolvedConfig, ScopeContext
from daimon.core.spend_gate import ALL_CHECKS, SpendBlock, SpendCheck, SpendRequest
from daimon.core.turn.deps import TurnDeps
from daimon.core.turn.ports import ConfigResolution, SpendGate
from daimon.core.turn.sdk_ports import AgentResolution, ModelCall, SessionCreation
from daimon.testing.turn_fakes import deps_for
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

__all__ = [
    "Call",
    "FakeConfigResolution",
    "FakeSpendGate",
    "PortFakes",
    "deps_with_ports",
    "records",
]


@dataclass(frozen=True, slots=True)
class Call:
    """One call of a port: its positional and its keyword arguments.

    The fakes here keep every argument, defaults included. The wide fakes in
    `sdk_fakes` keep what the caller passed, as `AsyncMock.call_args` does
    (`records`), since their signatures are too long to write out twice.
    """

    args: tuple[object, ...]
    kwargs: Mapping[str, object]


class _Recording(Protocol):
    @property
    def calls(self) -> list[Call]: ...


def records[F: _Recording, **P, R](
    answer: Callable[Concatenate[F, P], CoroutineType[object, object, R]],
) -> Callable[Concatenate[F, P], CoroutineType[object, object, R]]:
    """Keep each call of a fake's port method in its `calls`, then answer as `answer` does."""

    @functools.wraps(answer)
    async def recorded(fake: F, /, *args: P.args, **kwargs: P.kwargs) -> R:
        fake.calls.append(Call(args=args, kwargs=kwargs))
        return await answer(fake, *args, **kwargs)

    return recorded


@dataclass(frozen=True, eq=False)
class FakeConfigResolution(ConfigResolution):
    """A `ConfigResolution` that resolves every scope to `config`."""

    config: ResolvedConfig
    calls: list[Call] = field(default_factory=list[Call])

    async def __call__(
        self, session: AsyncSession, /, *, context: ScopeContext, default: DeploymentDefault
    ) -> ResolvedConfig:
        self.calls.append(Call(args=(session,), kwargs={"context": context, "default": default}))
        return self.config


@dataclass(frozen=True, eq=False)
class FakeSpendGate(SpendGate):
    """A `SpendGate` that answers with `block` and, in a new session, `block_in_new_session`.

    None, the default for both, lets the request spend.
    """

    block: SpendBlock | None = None
    block_in_new_session: SpendBlock | None = None
    calls: list[Call] = field(default_factory=list[Call])
    calls_in_new_session: list[Call] = field(default_factory=list[Call])

    async def spend_gate(
        self,
        session: AsyncSession,
        /,
        *,
        request: SpendRequest,
        markup: Decimal,
        now: datetime,
        checks: frozenset[SpendCheck] = ALL_CHECKS,
    ) -> SpendBlock | None:
        kwargs = {"request": request, "markup": markup, "now": now, "checks": checks}
        self.calls.append(Call(args=(session,), kwargs=kwargs))
        return self.block

    async def spend_gate_in_new_session(
        self,
        sessionmaker: async_sessionmaker[AsyncSession],
        /,
        *,
        request: SpendRequest,
        markup: Decimal,
        now: datetime | None = None,
        checks: frozenset[SpendCheck] = ALL_CHECKS,
    ) -> SpendBlock | None:
        kwargs = {"request": request, "markup": markup, "now": now, "checks": checks}
        self.calls_in_new_session.append(Call(args=(sessionmaker,), kwargs=kwargs))
        return self.block_in_new_session


@dataclass(frozen=True, slots=True)
class PortFakes:
    """The ports a test replaces; each one left None keeps the turn's default."""

    config_resolution: ConfigResolution | None = None
    spend_gate: SpendGate | None = None
    agent_resolution: AgentResolution | None = None
    session_creation: SessionCreation | None = None
    model_call: ModelCall | None = None


def deps_with_ports(
    client: object, sm: async_sessionmaker[AsyncSession], *, fakes: PortFakes
) -> TurnDeps:
    """`turn_fakes.deps_for(client, sm)` with the ports `fakes` names in place of the defaults.

    `client` is the HTTP fake that answers the turn's other provider calls
    (`build_fake_anthropic`), as for `deps_for`.
    """
    deps = deps_for(client, sm)
    return dataclasses.replace(
        deps,
        config_resolution=_either(fakes.config_resolution, deps.config_resolution),
        spend_gate=_either(fakes.spend_gate, deps.spend_gate),
        agent_resolution=_either(fakes.agent_resolution, deps.agent_resolution),
        session_creation=_either(fakes.session_creation, deps.session_creation),
        model_call=_either(fakes.model_call, deps.model_call),
    )


def _either[T](fake: T | None, default: T) -> T:
    return default if fake is None else fake
