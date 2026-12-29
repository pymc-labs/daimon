"""Provider conditions shared by live admission and the operator's switch check."""

from __future__ import annotations

from typing import TYPE_CHECKING

from mux.contracts.ids import Provider
from mux.profiles import MANAGED_AGENTS
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP

if TYPE_CHECKING:
    from daimon.core.config import Settings


def provider_dm_binding_enabled(provider: Provider, settings: Settings | None) -> bool:
    """Whether a provider can open its owner's DM for a signed routine relay."""
    from daimon.core.features.snapshot import deployment_on
    from daimon.core.mcp_auth import TEMPLATE_TURN_PROVIDERS

    return provider in TEMPLATE_TURN_PROVIDERS.values() and deployment_on(
        settings, "provider_dm_signing", "discord"
    )


def private_job_provider_allowed(*, native: bool) -> bool:
    """The current private-job proof exists only on Claude."""
    return not native


def require_private_job_provider(*, native: bool) -> None:
    """The private-job admission used by DM fire and switch preflight."""
    from daimon.core.turn.errors import AdmissionDenied

    if not private_job_provider_allowed(native=native):
        raise AdmissionDenied(reason="backend_unsupported")


def watch_report_supported(profile: str) -> bool:
    """A watch report has a constrained turn on these two existing profiles."""
    return profile in (MANAGED_AGENTS.profile_id, SELFHOSTED_LOOP.profile_id)


def job_wake_supported(profile: str) -> bool:
    """The current long-job wake accepts the same constrained session profiles."""
    return profile in (MANAGED_AGENTS.profile_id, SELFHOSTED_LOOP.profile_id)


def wake_profile_supported(profile: str, reason: str) -> bool:
    """The unattended run's profile gate for each wake reason."""
    if reason == "timer":
        from daimon.core.turn.unattended import runs_scope_timers

        return runs_scope_timers(profile)
    if reason == "job_finished":
        return job_wake_supported(profile)
    if reason in ("watch_fired", "watch_report"):
        return watch_report_supported(profile)
    return True


def dm_turn_profile_supported(profile: str, *, hosted: bool) -> bool:
    """The existing DM profile check admits Managed Agents or a hosted turn."""
    return profile == MANAGED_AGENTS.profile_id or hosted


def code_worker_available(agent_count: int) -> bool:
    """A code step needs at least one Claude agent record in the workspace."""
    return agent_count > 0
