"""Provider choices for a job, evaluated on plain facts at the live read boundaries."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal, assert_never

from mux.contracts.config import DEFAULT_BACKEND

if TYPE_CHECKING:
    from daimon.core.turn.errors import AdmissionDenialReason, BackendRefusalCause
    from mux.contracts.ids import Provider


@dataclass(frozen=True)
class FireRoute:
    to_dm: bool
    native: bool


@dataclass(frozen=True)
class DefaultAgent:
    agent_id: str
    name: str


@dataclass(frozen=True)
class DmHold:
    private: bool
    destination_kind: str | None
    destination_id: str | None
    owner: str
    source_known: bool


@dataclass(frozen=True)
class PrivateProvider:
    native: bool


@dataclass(frozen=True)
class ProviderProfile:
    profile: str | None


@dataclass(frozen=True)
class AgentOrigin:
    profile: str
    origin: Literal["agent", "channel"]
    agent_backends: bool


@dataclass(frozen=True)
class RecordBackend:
    daimon_record: bool
    provider: Provider | None


@dataclass(frozen=True)
class HostRule:
    # On a provider that can enforce host rules, live does not read the hold.
    held_to_hosts: bool


@dataclass(frozen=True)
class Sandbox:
    profile: str
    opted_in: bool | None
    refusal: str


@dataclass(frozen=True)
class Unreadable:
    reason: str


@dataclass(frozen=True)
class JobRuns:
    route: Literal["dm", "provider", "default"] | None = None


@dataclass(frozen=True)
class JobRefused:
    reason: AdmissionDenialReason
    detail: str | None = None
    cause: BackendRefusalCause | None = None
    provider: str | None = None


@dataclass(frozen=True)
class JobDeliveryRefused:
    reason: Literal["private_job_reports_elsewhere", "source_provenance_unknown"]
    fence: Literal["private", "claim"]


@dataclass(frozen=True)
class JobUnknown:
    reason: str


type JobFacts = (
    FireRoute
    | DefaultAgent
    | DmHold
    | PrivateProvider
    | ProviderProfile
    | AgentOrigin
    | RecordBackend
    | HostRule
    | Sandbox
    | Unreadable
)
type JobDecision = JobRuns | JobRefused | JobDeliveryRefused | JobUnknown


def decide_job(facts: JobFacts) -> JobDecision:
    """Decide the next provider gate from the facts available at that point.

    The caller advances only after the gate passes. In particular, agent resolution
    and sandbox matching may provision resources or clear a stale opt-in in a live
    fire. The test of those facts does neither.
    """
    match facts:
        case FireRoute(to_dm=to_dm, native=native):
            return JobRuns(route="dm" if to_dm else "provider" if native else "default")
        case DefaultAgent(agent_id=agent_id, name=name):
            from daimon.core.agent_record_ports import claude_cannot_run

            if (detail := claude_cannot_run(agent_id, name)) is not None:
                return JobRefused("backend_unsupported", detail=detail)
        case DmHold():
            to_owner = facts.destination_kind == "dm" and facts.destination_id == facts.owner
            if facts.private and not to_owner:
                return JobDeliveryRefused("private_job_reports_elsewhere", "claim")
            if not facts.source_known or not to_owner:
                return JobDeliveryRefused(
                    "source_provenance_unknown",
                    "private" if facts.destination_kind == "dm" else "claim",
                )
        case PrivateProvider(native=native):
            from daimon.core.provider_switch_rules import private_job_provider_allowed

            if not private_job_provider_allowed(native=native):
                return JobRefused("backend_unsupported")
        case ProviderProfile(profile=profile):
            from daimon.core.turn.unattended import is_provider_profile

            if profile is None or not is_provider_profile(profile):
                return JobRefused("backend_unsupported")
        case AgentOrigin(profile=profile, origin=origin, agent_backends=enabled):
            from daimon.core.turn.runtime_manifest import fixed_plan_origin_allowed
            from daimon.core.turn.unattended import is_provider_profile

            if is_provider_profile(profile) and not (
                fixed_plan_origin_allowed(origin) or (origin == "agent" and enabled)
            ):
                return JobRefused("backend_unsupported")
        case RecordBackend(daimon_record=daimon_record, provider=provider):
            if daimon_record and provider in (None, DEFAULT_BACKEND):
                return JobRefused(
                    "backend_unsupported", cause="record_on_claude", provider=DEFAULT_BACKEND
                )
        case HostRule(held_to_hosts=held):
            if held:
                return JobRefused("backend_unsupported", cause="host_rule")
        case Sandbox(profile=profile, opted_in=opted_in, refusal=refusal):
            from daimon.core.turn.unattended import shell_always_on

            if opted_in is not True and shell_always_on(profile):
                if opted_in is None:
                    return JobUnknown("The saved sandbox choice could not be confirmed.")
                return JobRefused("backend_unsupported", detail=refusal)
        case Unreadable(reason=reason):
            return JobUnknown(reason)
        case _:
            assert_never(facts)
    return JobRuns()
