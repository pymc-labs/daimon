"""Self-hosted harness profile, explicitly selected and fail-closed.

HTTP driver tests cover turn lifecycle, approvals, cancellation and durable replay.
Usage remains unwaivable at admission; missing measurements never become zero.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from mux.contracts.profile import AccountingMode, Effort, Profile

if TYPE_CHECKING:
    from mux.drivers.selfhosted.wire import ModelEntry

_EFFORT: dict[Effort, str] = {"low": "low", "medium": "medium", "high": "high"}

LOOP = Profile(
    provider="selfhosted",
    profile_id="selfhosted.loop",
    carries_caller_resources=True,
    schema_version="1",
    sdk_pin="daimon-harness/0",
    core=True,
    accounting_mode=AccountingMode.NATIVE_REQUESTS,
    execution_tool="bash",
    implicit_execution=True,
    model_controls=("effort",),
    effort_map=_EFFORT,
    support={
        "thread_workspace_persistence": "native",
        "skills_bundle": "native",  # bundles ride each turn; the Skills port stays refused
        "turn_lifecycle": "native",
        "cancel": "native",
        "tool_loop": "native",
        "required_actions": "native",
        "usage_observations": "native",
        "model_request_usage": "native",
        "reconcile": "native",
        "native_event_replay": "native",
        "event_previews": "native",
        "artifacts": "native",
        "tool_confirmation": "native",
        "steer": "unsupported",
        "video_input": "unsupported",
        "multiagent": "unsupported",
        "vaults": "unsupported",
        "memory_stores": "unsupported",
        "workspace_export_import": "unsupported",
        "skills_versions": "unsupported",
    },
)


def model_profile(entry: ModelEntry) -> Profile:
    """The loop profile narrowed to one model: the input kinds and effort its entry lists."""
    effort = "effort" in entry.supports
    return Profile.model_validate(
        {
            **dict(LOOP),
            "support": {
                **LOOP.support,
                "video_input": "native" if "video" in entry.input else "unsupported",
            },
            "model_controls": LOOP.model_controls if effort else (),
            "effort_map": LOOP.effort_map if effort else {},
        }
    )
