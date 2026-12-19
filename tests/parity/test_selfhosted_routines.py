"""Executable record of routines, timers, workflow steps and DM routines on a self-hosted harness.

A self-hosted turn is a provider turn (`is_provider_turn`), so every path that runs one on
OpenAI or Gemini runs it the same way, for the setup's agent and an agent's own choice
alike: the scheduler's fire (`admit_provider_routine`), a DM routine or timer
(`direct_messages`) and a workflow step (`ProviderLaneTurn`). Each turn gets an unattended
origin, the routine sandbox opt-in (`with_routine_sandbox`, `capability_policy`) and the
owner gate. Its shell is not always on (`shell_always_on`): a request nobody waits on runs
no built-in but `read` for skills unless the opt-in allows them (`TurnOptions.builtins`,
`test_a_turn_without_built_ins_runs_none_but_read_for_skills`), and every server tool
pauses for the host (`ConfiguredTransport`). A job wake takes the `wake` policy.
`test_selfhosted_e2e_paths` fires a routine and a due timer through the real scheduler and
harness, and shows the routine's pi is given no built-in without the opt-in.
"""

from __future__ import annotations

import ast
import uuid
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from daimon.core import provider_routine
from daimon.core.turn.errors import AdmissionDenied
from daimon.core.turn.unattended import is_provider_turn, runs_scope_timers, shell_always_on
from mux.profiles import PROFILES
from mux.profiles.anthropic import MANAGED_AGENTS
from mux.profiles.openai import PERSISTENT_WORKSPACE

CORE = Path(__file__).resolve().parents[2] / "packages" / "core" / "daimon" / "core"
#: Where a routine, timer or workflow step is admitted or refused before its turn.
FIRE_PATHS = ("fire/admit.py", "workflows/preflight.py", "provider_routine.py")


@dataclass(frozen=True)
class _Admitted:
    backend_revision: Any
    backend_revision_origin: str
    routine_sandbox_tools: bool = False
    memory_read_only: bool = False
    backend_counterpart: None = None


async def _admit(monkeypatch: pytest.MonkeyPatch, profile: str, origin: str) -> Any:
    revision = SimpleNamespace(profile=profile, backend=profile.split(".")[0])

    async def admitted(*_: object, **__: object) -> object:
        return _Admitted(revision, origin)

    monkeypatch.setattr(provider_routine, "admit", admitted)
    monkeypatch.setattr(provider_routine, "at_fire_place", lambda admission, **_: admission)
    row: Any = SimpleNamespace(tenant_id=None, agent_name="analyst", channel_id="1", id=None)
    row.destination_kind = row.destination_id = row.destination_parent_id = None
    subject: Any = SimpleNamespace(is_admin=True, role_ids=(), verified_membership=True)
    return await provider_routine.admit_provider_routine(
        SimpleNamespace(), row, platform="discord", owner="1", subject=subject, sandbox=None
    )


@pytest.mark.parametrize("origin", ["channel", "agent"])
async def test_a_selfhosted_fire_without_the_opt_in_runs_without_builtins(
    monkeypatch: pytest.MonkeyPatch, origin: str
) -> None:
    """OpenAI's fire stops (`test_native_provider_gaps`); a self-hosted one runs, its
    built-ins off, as Gemini's does."""
    admission = await _admit(monkeypatch, "selfhosted.loop", origin)
    assert is_provider_turn(admission) and admission.routine_sandbox_tools is False
    with pytest.raises(AdmissionDenied):
        await _admit(monkeypatch, "openai.persistent_workspace", origin)


def test_only_openai_keeps_a_shell_the_turn_cannot_turn_off() -> None:
    assert shell_always_on("openai.persistent_workspace")
    assert not shell_always_on("selfhosted.loop") and not shell_always_on("gemini.inline_reuse")
    managed = SimpleNamespace(backend_revision=SimpleNamespace(profile="anthropic.managed_agents"))
    assert not is_provider_turn(managed), "Managed Agents runs routines in its own sessions"


@pytest.mark.parametrize("profile", sorted(set(PROFILES) - {MANAGED_AGENTS.profile_id}))
async def test_go_live_holds_exactly_the_timers_the_runtime_refuses(profile: str) -> None:
    """The go-live gate (`runs_scope_timers`) is the rule a timer's turn is admitted by: a
    self-hosted agent's held timers are scheduled, OpenAI's stay held."""
    revision = SimpleNamespace(profile=profile, backend=profile.split(".")[0])
    admission = _Admitted(revision, "agent")
    try:
        await provider_routine.with_routine_sandbox(
            SimpleNamespace(),  # pyright: ignore[reportArgumentType]
            admission,  # pyright: ignore[reportArgumentType]
            None,
            tenant_id=uuid.uuid4(),
            platform="discord",
            refusal=provider_routine.TIMER_NEEDS_NO_SHELL,
        )
        runs = True
    except AdmissionDenied:
        runs = False
    assert runs_scope_timers(profile) is runs, profile
    assert runs_scope_timers(profile) is (profile != PERSISTENT_WORKSPACE.profile_id)


def test_no_fire_path_refuses_a_selfhosted_place() -> None:
    named = [
        path
        for path in FIRE_PATHS
        for node in ast.walk(ast.parse((CORE / path).read_text()))
        if isinstance(node, ast.Constant) and node.value == "selfhosted"
    ]
    assert named == [], "a self-hosted place takes the provider path, never a refusal of its own"
