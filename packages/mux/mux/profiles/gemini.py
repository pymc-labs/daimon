"""Gemini managed agent with inline environment reuse.

Not core: the inline environment expires after inactivity, so a thread's
workspace is not guaranteed to persist. Expiry surfaces as `ContinuityLost`,
never as a silent fresh start, and a channel has to name this profile to get
it.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final, Literal

from mux.contracts.extensions import ExtensionRef
from mux.contracts.profile import AccountingMode, Effort, Profile, SkillLimits

InlineReuseId = Literal["gemini.inline_reuse"]
"""The profile id as a type, for a record that must name this profile."""
INLINE_REUSE_ID: Final[InlineReuseId] = "gemini.inline_reuse"
#: The extension config that carries a thread's session binding.
SESSION_NAMESPACE: Final = "gemini.session"
WITHHOLD_BUILTINS: Final = "withhold_builtins"
"""A `gemini.session` key: True runs the session without its agent's built-in tools."""
CONTAINED_TOOLS: Final = "contained_tools"
"""A `gemini.session` key mapping declared server names to allowed tools."""

#: Opt-in models, defined once: each is its own single attempt, never the Flash
#: fallback chain, and is selectable only while the host holds a current price.
OPT_IN_MODELS: Final = (
    "gemini-4-argon",
    "gemini-4-carbon",
    "gemini-4-hydrogen",
    "gemini-helium",
    "gemini-4-neon",
)
#: Opt-in models Google retired, each with the model it now answers with. An agent or
#: thread already on one keeps running; it is not offered, and its name picks the other.
RETIRED_MODELS: Final[Mapping[str, str]] = MappingProxyType({"gemini-4-argon": "gemini-4-carbon"})

# A model interaction's thinking level (agent interactions take none); names match.
_EFFORT: dict[Effort, str] = {"low": "low", "medium": "medium", "high": "high"}
MIB = 1024 * 1024

INLINE_REUSE = Profile(
    provider="gemini",
    profile_id=INLINE_REUSE_ID,
    carries_caller_resources=True,
    schema_version="1",
    accounting_mode=AccountingMode.NATIVE_TOTALS,
    # Google bills Gemini 4 cache writes from 2027-01-12, but an interaction's usage
    # has no count of them (google-genai 3.12.0 `Usage`).
    meters_cache_writes=False,
    sdk_pin="google-genai>=2.7.0,<3",
    core=False,
    effort_map=_EFFORT,
    extensions=(ExtensionRef(namespace=SESSION_NAMESPACE, version=1),),
    execution_tool="code_execution",
    mcp_policy_keys=("allowed_tools",),
    skill_digest="version",
    # Inline mounts: UTF-8 text, 1 MiB a file, 2 MiB across the session.
    skill_limits=SkillLimits(
        total_bytes=2 * MIB, file_bytes=MIB, files=256, text_only=True, combined_bytes=2 * MIB
    ),
    # Past those, uploaded into a pre-created environment; binaries allowed.
    skill_upload_limits=SkillLimits(total_bytes=28 * MIB, file_bytes=28 * MIB, files=256),
    catalog_readback="verify",
    support={
        "neutral_catalog": "emulated",
        "input_token_limit": "unsupported",
        "output_token_limit": "native",
        "agent_delete": "unsupported",
        "thread_workspace_persistence": "unsupported",
        "turn_lifecycle": "native",
        "cancel": "native",
        "tool_loop": "native",
        # source-G-runtime.txt pending function results + pinned SDK Usage schema;
        # tests/drivers/gemini/test_core.py proves actions, nulls and revisions.
        "required_actions": "native",
        "usage_observations": "emulated",
        # source-G-agent.txt inline SKILL.md + source-G-env.txt Files snapshot;
        # tests/drivers/gemini/test_resources.py checks pins, bytes and scope.
        "skills_bundle": "emulated",
        "artifacts": "emulated",
        "vaults": "unsupported",
        "memory_stores": "unsupported",
        "steer": "unsupported",
        "tool_confirmation": "unsupported",
        "native_event_replay": "unknown",
        # Stored interactions can be re-read; lossless delta replay is unknown.
        "reconcile": "emulated",
        "event_previews": "native",
        "multiagent": "unsupported",
        "native_schedules": "unsupported",  # no trigger port in this driver
        # Interactions `video` input blocks, inline base64 (drivers/gemini/core.py).
        "video_input": "native",
    },
)
