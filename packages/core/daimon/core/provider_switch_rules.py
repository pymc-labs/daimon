"""Provider conditions shared by live admission and the operator's switch check."""

from __future__ import annotations

from typing import TYPE_CHECKING

from daimon.core.private_job_words import (
    PRIVATE_JOB_PLATFORM,
    SHARED_JOB_HINT,
    SHARED_JOB_ROOMS_HINT,
)
from mux.contracts.ids import Provider
from mux.profiles import INLINE_REUSE, MANAGED_AGENTS, backend_profile
from mux.profiles.selfhosted import LOOP as SELFHOSTED_LOOP

if TYPE_CHECKING:
    from daimon.core.config import Settings


def dm_fact_signed(settings: Settings | None, platform: str) -> bool:
    """Whether a DM routine's credential carries its signed owner, chat and revision, for an
    attached server to read. The minter and the server that checks the credential both ask."""
    from daimon.core.features.snapshot import deployment_on

    return deployment_on(settings, "provider_dm_signing", platform)


def private_jobs_hosted(settings: Settings | None) -> bool:
    """Whether this deployment runs private jobs on another provider than Claude too."""
    from daimon.core.features.snapshot import deployment_on

    return deployment_on(settings, "provider_private_jobs", PRIVATE_JOB_PLATFORM)


def provider_dm_binding_enabled(
    provider: Provider | None,
    settings: Settings | None,
    *,
    profile: str | None = None,
    private_job: bool = False,
) -> bool:
    """Whether a DM fire on this provider is bound to its owner's chat. A private job is
    wherever it may run; any other hosted fire only to carry the signed fact."""
    from daimon.core.mcp_auth import TEMPLATE_TURN_PROVIDERS

    selected_profile = (
        profile
        if profile is not None
        else backend_profile(provider)
        if provider is not None
        else MANAGED_AGENTS.profile_id
    )
    if selected_profile == MANAGED_AGENTS.profile_id:
        return True
    if private_job:
        return private_job_provider_allowed(provider, settings, profile=selected_profile)
    return provider in TEMPLATE_TURN_PROVIDERS.values() and dm_fact_signed(settings, "discord")


def private_job_refusal(
    provider: Provider | None,
    settings: Settings | None,
    *,
    profile: str | None = None,
    pinned: bool = False,
) -> str | None:
    """Why an agent on this provider may not hold or run a private job (`PRIVATE_JOB_REFUSALS`),
    None when it may: on Claude, or, where the deployment turned it on, in the one hosted
    runtime a contained run has. There each call has to reach Daimon's own check, and the agent
    has to run on its own copy, not on a deployment an operator `pinned` to it.

    Saving, the switch check and the fire all ask this. Only the fire's process reads the
    operator's runtime file, so only it can say `pinned`."""
    from daimon.core.features.snapshot import deployment_on

    if profile is None:
        profile = MANAGED_AGENTS.profile_id if provider is None else backend_profile(provider)
    if profile == MANAGED_AGENTS.profile_id:
        return None
    if not private_jobs_hosted(settings):
        return "private_job_agent_elsewhere"
    if profile != INLINE_REUSE.profile_id:
        return "private_job_provider_unsupported"
    if not deployment_on(settings, "host_call_gate", PRIVATE_JOB_PLATFORM):
        return "private_job_calls_unchecked"
    return "private_job_agent_pinned" if pinned else None


def private_job_provider_allowed(
    provider: Provider | None, settings: Settings | None, *, profile: str | None = None
) -> bool:
    return private_job_refusal(provider, settings, profile=profile) is None


def shared_job_hint(
    provider: Provider | None, settings: Settings | None, *, rooms: bool
) -> str | None:
    """What a shared job is told when it may not read as its owner: how to become a private one,
    where that gives its agent the read. On another provider than Claude a private job reads
    closed `rooms` and nothing personal, if it runs there at all."""
    if provider in (None, MANAGED_AGENTS.provider) or not private_jobs_hosted(settings):
        return SHARED_JOB_HINT
    if rooms and private_job_provider_allowed(provider, settings):
        return SHARED_JOB_ROOMS_HINT
    return None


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
