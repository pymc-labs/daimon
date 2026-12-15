"""Coming back from a per-thread model choice reads the conversation it held.

Back on the default provider a turn has no backend revision of its own. Reading the
predecessor's session builds a runtime for the predecessor's revision, which must
carry the predecessor's origin: with this turn's (none), the admission refuses
itself and the conversation is lost ("turns: 0").
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from typing import Any
from uuid import UUID

import pytest
from daimon.core.scope import ResolvedConfig
from daimon.core.turn import carry_over
from daimon.core.turn.admission import Admission
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.ma_models import ma_agent, ma_environment
from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
from mux.contracts.ids import ChannelRef
from mux.profiles import backend_selection

ACCOUNT = UUID(int=801)
STORE = object()
CHANNEL = ChannelRef(tenant_id="tenant", platform="discord", channel_id="channel")


def _admission() -> Admission:
    return Admission(
        account_id=ACCOUNT,
        agent=ma_agent(id="agent"),
        environment=ma_environment(id="environment"),
        config=ResolvedConfig(agent_name="agent", environment_name="environment"),
        origin_channel_id="channel",
        origin_thread_id="thread",
        origin_seal_ids=frozenset({"channel"}),
    )


def _gemini_revision() -> ConfigRevision:
    resolved = resolve_default(
        BackendConfig(
            backend="gemini",
            profile=backend_selection("gemini").profile,
            model=backend_selection("gemini").model,
        )  # pyright: ignore[reportArgumentType]
    )
    return ConfigRevision.create(CHANNEL, 3, resolved)


@dataclass(frozen=True)
class _Deps:
    sessionmaker: Any
    turn_runtimes: dict[str, object]
    turn_runtime_factory: Any
    state_store: Any = None


@dataclass(frozen=True)
class _Request:
    deps: Any
    admission: Admission


def _request() -> tuple[Any, list[Admission]]:
    built: list[Admission] = []

    @contextlib.asynccontextmanager
    async def sessionmaker() -> AsyncIterator[None]:
        yield None

    def factory(request: Any) -> object:
        # The real Gemini builder refuses without a state store (`build_gemini_runtime`).
        assert request.deps.state_store is STORE, "the predecessor host reads through the store"
        built.append(request.admission)
        return object()

    request = _Request(
        deps=_Deps(sessionmaker=sessionmaker, turn_runtimes={}, turn_runtime_factory=factory),
        admission=_admission(),
    )
    return request, built


def test_the_unfixed_read_refuses_itself() -> None:
    """The defect: this turn's origin (none) with the predecessor's revision refuses."""
    with pytest.raises(AdmissionDenied):
        replace(_admission(), backend_revision=_gemini_revision())


@pytest.mark.parametrize(
    ("persisted", "origin"),
    [("thread", "agent"), ("agent", "agent"), ("channel", "channel")],
)
async def test_the_predecessor_runtime_carries_its_own_origin(
    monkeypatch: pytest.MonkeyPatch, persisted: str, origin: str
) -> None:
    async def config_origin(session: object, channel: object, local: int) -> str:
        return persisted

    from daimon.core.stores import mux_state

    monkeypatch.setattr(mux_state, "config_origin", config_origin)
    request, built = _request()
    revision = _gemini_revision()
    found = await carry_over._predecessor_origin(request, revision)  # pyright: ignore[reportPrivateUsage]
    assert found == origin
    carry_over._runtime(request, revision, found, STORE)  # pyright: ignore[reportPrivateUsage]
    assert built[0].backend_revision == revision
    assert built[0].backend_revision_origin == origin
