"""Self-hosted harness profile, explicitly selected and fail-closed.

HTTP driver tests cover turn lifecycle, approvals, cancellation and durable replay.
Usage remains unwaivable at admission; missing measurements never become zero.

The harness runs an agent's `[self]` roster as workers of the reply: the host translates
the roster into the turn's `workers` (`daimon.core.self_helpers`), and it does so only for
a profile without native `multiagent`. So `multiagent` stays unsupported here while the
driver sends workers.
"""

from __future__ import annotations

from mux.contracts.profile import AccountingMode, Effort, Profile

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
        "steer": "native",
        "video_input": "native",  # only for a model that lists video; others get a line of text
        "multiagent": "unsupported",
        "vaults": "unsupported",
        "memory_stores": "unsupported",
        "workspace_export_import": "native",  # only on a harness that lists workspace
        # The provider Skills port stays refused; Daimon versions its catalog skills itself.
        "skills_versions": "unsupported",
    },
)
