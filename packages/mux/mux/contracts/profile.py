"""Capabilities and profiles: what a backend can do, declared up front.

A profile is one way of running a provider (Anthropic Managed Agents, an
OpenAI hosted workspace, ...). It declares a `Support` level for each
capability. Anything it does not declare is `unknown`, and admission treats
`unknown` exactly like `unsupported`: no evidence, no promise.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Literal

from pydantic import Field, JsonValue, model_validator

from mux.contracts._base import Contract, FrozenMap
from mux.contracts.errors import ExtensionVersionError, UnsupportedCapability
from mux.contracts.extensions import ExtensionRef
from mux.contracts.ids import Provider

Support = Literal["native", "emulated", "unsupported", "unknown"]

Effort = Literal["low", "medium", "high"]
"""A neutral reasoning effort; each profile maps it to its provider's own value."""

SUPPORTED: frozenset[Support] = frozenset({"native", "emulated"})
"""The support levels admission accepts."""

Capability = Literal[
    # Core: a profile missing any of these is not core-conforming.
    "thread_workspace_persistence",
    "turn_lifecycle",
    "cancel",
    "tool_loop",
    "required_actions",
    "skills_bundle",
    "artifacts",
    "usage_observations",
    "reconcile",
    # Negotiable: a channel may require or optionally want these.
    "steer",
    "tool_confirmation",
    "native_event_replay",
    "event_previews",
    "vaults",
    "memory_stores",
    "session_resources",
    "skills_versions",
    "multiagent",
    "environments_fork",
    "native_schedules",
    "model_request_usage",
    "model_request_limit",
    "input_token_limit",
    "output_token_limit",
    "session_spend_control",
    "workspace_export_import",
    "neutral_catalog",
    "agent_delete",
    "video_input",
]

CORE_CAPABILITIES: frozenset[Capability] = frozenset(
    {
        "thread_workspace_persistence",
        "turn_lifecycle",
        "cancel",
        "tool_loop",
        "required_actions",
        "skills_bundle",
        "artifacts",
        "usage_observations",
        "reconcile",
    }
)


class AccountingMode(StrEnum):
    """The host settlement protocol for a profile's measured observations.

    Native root totals describe already decoded disjoint child usage, not
    permission to provision delegation or a claim that a roster port exists.
    Native requests settle incremental model-request observations through the
    same native protocol; `usage_grain` is the grain a driver must emit.
    """

    REQUEST_SPANS = "request_spans"
    NATIVE_TOTALS = "native_totals"
    NATIVE_REQUESTS = "native_requests"
    NATIVE_ROOT_TOTALS = "native_root_totals"

    @property
    def settles_natively(self) -> bool:
        return self is not AccountingMode.REQUEST_SPANS

    @property
    def supports_root_usage(self) -> bool:
        return self is AccountingMode.NATIVE_ROOT_TOTALS

    @property
    def usage_grain(self) -> Literal["model_request", "turn"]:
        """The grain of the observations this mode settles."""
        if self in (AccountingMode.REQUEST_SPANS, AccountingMode.NATIVE_REQUESTS):
            return "model_request"
        return "turn"


class SkillLimits(Contract):
    """The largest skill a profile installs: an attached skill never exceeds these."""

    total_bytes: int = Field(gt=0)
    file_bytes: int = Field(gt=0)
    files: int = Field(gt=0)
    text_only: bool = False
    combined_bytes: int | None = Field(default=None, gt=0)
    """The bytes all of a session's skills may take together; None: no shared cap."""

    def fits(self, *, total_bytes: int, largest_file_bytes: int, files: int, text: bool) -> bool:
        return (
            0 < files <= self.files
            and total_bytes <= self.total_bytes
            and largest_file_bytes <= self.file_bytes
            and (text or not self.text_only)
        )


class Profile(Contract):
    """One provider profile and what it supports.

    `core` is declared, and checked: a profile may only call itself core
    when it supports every core capability. A non-core profile is admitted
    only for a channel whose configuration names it explicitly.
    """

    provider: Provider
    profile_id: str
    schema_version: str
    sdk_pin: str
    core: bool
    support: FrozenMap[Capability, Support]
    accounting_mode: AccountingMode = AccountingMode.REQUEST_SPANS
    extensions: tuple[ExtensionRef, ...] = ()
    execution_tool: Literal["bash", "code_execution"] = "code_execution"
    implicit_execution: bool = False
    model_controls: tuple[str, ...] = ()
    """`ModelRef.options` keys this profile's driver compiles; any other key is refused."""
    effort_map: FrozenMap[Effort, str] = Field(default_factory=dict[Effort, str], exclude=True)
    """The provider value for each neutral effort the profile carries; empty: none.
    Excluded from dumps, so profile digests hold."""
    mcp_policy_keys: tuple[Literal["allowed_tools", "required"], ...] = ()
    skill_digest: Literal["version", "content"] | None = None
    tool_readback: Literal["authored", "compiled"] = "authored"
    catalog_readback: Literal["retrieve", "verify"] = "retrieve"
    emits_legacy_events: bool = False
    """The host receives SDK events alongside normalized events for rendering."""
    meters_cache_writes: bool = True
    """The usage meter counts cache-write input. False where the provider bills cache
    writes but its usage has no such count: the host then prices none, an estimate."""
    skill_limits: SkillLimits | None = Field(default=None, exclude=True)
    """The largest custom skill the profile attaches; None: no custom skills.
    Excluded from dumps, so profile digests hold."""
    skill_upload_limits: SkillLimits | None = Field(default=None, exclude=True)
    """A larger tier for a skill past `skill_limits`: its files are uploaded and only
    its SKILL.md spends the inline budget. None: no such tier."""
    skill_copy_format: str | None = Field(default=None, exclude=True)
    """Kept beside a copied skill's source version when the driver uploads other bytes
    than the source's; changing it uploads every copy anew. Excluded: digests hold."""
    carries_caller_resources: bool = Field(default=False, exclude=True)
    """The host carries the caller's seals, Slack turn context and private DM on its
    per-turn credential, not as a native resource. Excluded from dumps: digests hold."""

    @model_validator(mode="after")
    def _check(self) -> Profile:
        if not self.profile_id.startswith(f"{self.provider}."):
            raise ValueError(f"profile id {self.profile_id!r} must start with {self.provider!r}.")
        if self.core:
            gaps = sorted(
                cap for cap in CORE_CAPABILITIES if self.support_for(cap) not in SUPPORTED
            )
            if gaps:
                raise ValueError(f"core profile {self.profile_id!r} lacks {', '.join(gaps)}")
        for ext in self.extensions:
            if not ext.namespace.startswith(f"{self.provider}."):
                raise ValueError(f"extension {ext.namespace!r} is not a {self.provider} namespace")
        return self

    def support_for(self, capability: Capability) -> Support:
        return self.support.get(capability, "unknown")

    def undeclared_model_options(self, options: Mapping[str, JsonValue]) -> tuple[str, ...]:
        """The option keys outside `model_controls`, sorted: empty when all are declared."""
        return tuple(sorted(set(options) - set(self.model_controls)))

    @property
    def execution_tools(self) -> frozenset[str]:
        """Builtin workspace actions removed when no sandbox is delegated."""
        return frozenset(
            (
                self.execution_tool,
                "bash",
                "code_execution",
                "computer",
                "apply_patch",
                "edit",
                "read",
                "write",
                "glob",
                "grep",
            )
        )

    def missing_core(self) -> tuple[Capability, ...]:
        """Core capabilities this profile does not support, sorted."""
        return tuple(sorted(c for c in CORE_CAPABILITIES if self.support_for(c) not in SUPPORTED))

    def offered_extension(self, namespace: str, version: int) -> ExtensionRef:
        """The offered extension, or the error that says why it is not.

        A namespace the profile does not offer at all is an unsupported
        capability; an offered namespace at another version is a version
        error, so the caller can tell "never" from "not this one".
        """
        versions = tuple(sorted(e.version for e in self.extensions if e.namespace == namespace))
        if not versions:
            raise UnsupportedCapability((namespace,), self.profile_id)
        if version not in versions:
            raise ExtensionVersionError(namespace, version, versions)
        return ExtensionRef(namespace=namespace, version=version)


__all__ = [
    "AccountingMode",
    "CORE_CAPABILITIES",
    "Capability",
    "Effort",
    "Profile",
    "SUPPORTED",
    "Support",
]
