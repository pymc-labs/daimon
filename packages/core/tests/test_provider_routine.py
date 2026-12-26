"""`at_fire_place`: a provider routine fire is held and sealed where it posts, as on Claude."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.core import provider_routine
from daimon.core.authz import AgentRef, Place, Surface, build_subject
from daimon.core.provider_routine import (
    SHELL_NEEDS_SANDBOX,
    at_fire_place,
    refusal_text,
    run_provider_routine,
)
from daimon.core.rule_views import RoutineOrigin
from daimon.core.scope import ResolvedConfig
from daimon.core.turn.admission import Admission, AdmissionGrant
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.unattended_capabilities import COORDINATOR_DETAIL
from daimon.core.turn_hold import TurnHold
from daimon.testing.ma_models import ma_agent, ma_environment

TENANT = uuid.UUID(int=7)


def _admitted() -> Admission:
    """What admission gives a fire into the channel: no hold, the channel's seal only."""
    return Admission(
        account_id=uuid.UUID(int=8),
        agent=ma_agent(id="ag_routine", name="routine-agent", tenant_id=TENANT),
        environment=ma_environment(id="env_1", name="default", tenant_id=TENANT),
        config=ResolvedConfig(agent_name="routine-agent", environment_name="default"),
        origin_channel_id="channel",
        origin_seal_ids=frozenset({"channel"}),
        grant=AdmissionGrant(
            tenant_id=TENANT,
            subject=build_subject(is_admin=True, platform_user_id="owner"),
            surface=Surface.ROUTINE,
            turn_place=Place(channel_id="channel"),
            agent=AgentRef.of("routine-agent"),
            run_place=Place(channel_id="channel"),
            channel_id="channel",
            thread_id=None,
            is_dm=False,
        ),
    )


def test_a_fire_takes_the_schedulers_hold_and_its_threads_own_seal() -> None:
    """The thread it posts to and that thread's seal join; the hold drops admin standing."""
    hold = TurnHold("discord", "channel", client=False)
    origin = RoutineOrigin(
        channel_id="channel",
        thread_id="thread",
        seal_ids=frozenset({"thread"}),
        private_dm_id="routine:x",
        reads_inside=True,
    )
    placed = at_fire_place(_admitted(), hold=hold, origin_place=origin)
    assert placed.hold == hold and placed.grant is not None and placed.grant.hold == hold, placed
    assert not placed.grant.subject.is_admin, "a held fire has no admin standing"
    assert placed.origin_thread_id == "thread", "stamped in the thread it posts to"
    assert placed.origin_seal_ids == {"channel", "thread"}, "the thread's own seal joins"
    assert placed.memory_read_only, "a routine's memory is read-only, as on Claude"
    assert placed.unattended_room, "it works inside the room it posts to"


def test_an_unplaced_fire_keeps_its_admission_but_reads_memory_only() -> None:
    """A fire with no destination nor hold changes nothing but its memory access."""
    admitted = _admitted()
    placed = at_fire_place(admitted, hold=None, origin_place=None)
    assert placed.hold is None and placed.origin_thread_id is None, placed
    assert placed.origin_seal_ids == admitted.origin_seal_ids and placed.memory_read_only
    assert not placed.unattended_room, "it works in no room"


def test_a_refused_routine_shows_only_a_person_facing_detail() -> None:
    """The DM and channel paths record this text: the sandbox opt-in names who can help,
    while an internal detail leaves the routine showing only its reason."""
    sandbox = AdmissionDenied(reason="backend_unsupported", detail=SHELL_NEEDS_SANDBOX)
    assert refusal_text(sandbox) == SHELL_NEEDS_SANDBOX
    internal = AdmissionDenied(reason="backend_unsupported", detail=COORDINATOR_DETAIL)
    assert refusal_text(internal) is None
    assert refusal_text(AdmissionDenied(reason="invoker_not_allowed")) is None
    membership = refusal_text(AdmissionDenied(reason="membership_unavailable"))
    assert membership is not None and "Try again in a minute." in membership


async def test_a_step_saves_its_snapshot_before_the_session_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A lost worker's successor resumes on the session id, so the snapshot must already be saved."""
    calls: list[str] = []
    prepared = SimpleNamespace(session_ref=None, ma_session_id="ses")

    async def bind(*_a: object, **_k: object) -> SimpleNamespace:
        return prepared

    class Stop(Exception):
        pass

    def no_runtime(*_a: object, **_k: object) -> None:
        return None

    async def stop(*_a: object, **_k: object) -> None:
        raise Stop

    async def on_session(_sid: str) -> None:
        calls.append("session")

    async def on_outputs(_outputs: object) -> None:
        calls.append("outputs")

    monkeypatch.setattr(provider_routine, "delete_scope_origins", AsyncMock())
    monkeypatch.setattr(provider_routine, "bind_session", bind)
    monkeypatch.setattr(provider_routine, "turn_output_runtime", no_runtime)
    monkeypatch.setattr(provider_routine, "run_prepared_turn", stop)
    admission = cast("Any", SimpleNamespace(account_id=uuid.UUID(int=1), turn_ceiling_s=60))
    with pytest.raises(Stop):
        await run_provider_routine(
            cast("Any", MagicMock()),
            admission,
            routine_id=uuid.UUID(int=2),
            tenant_id=TENANT,
            platform="discord",
            owner="u",
            prompt="p",
            on_session=on_session,
            on_outputs=on_outputs,
        )
    assert calls == ["outputs", "session"]
