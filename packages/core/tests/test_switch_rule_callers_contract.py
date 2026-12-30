"""Inventory named provider rules across production Python.

Limits: a function passed as a value, a name looked up by string, and a refusal
class taken from a variable or a caught error's type are outside this scan.
"""

from __future__ import annotations

import ast
import re
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class FixedCall:
    path: str
    function: str
    arguments: tuple[tuple[str, object], ...]
    branch: str | None = None
    in_test: bool = False


@dataclass(frozen=True)
class ProviderRule:
    classification: str
    refuses: str
    reason: str
    fixed_calls: tuple[FixedCall, ...] = ()
    dynamic_reasons: str | None = None
    writer_refusal: tuple[str, str] | None = None
    driver_gate: tuple[str, str] | None = None
    site_groups: tuple[SiteGroup, ...] = ()


@dataclass(frozen=True)
class SiteGroup:
    label: str
    classification: str
    count: int
    nonliteral: int = 0


CORE = "packages/core/daimon/core/"
DRIVERS = "packages/mux/mux/drivers/"
PROFILES = "packages/mux/mux/profiles/"

# Provider comparisons without a refusal construction remain outside this scan.
_CORE_RULES = {
    ("agent_chat_turns.py", "admit_agent_chat"): ProviderRule(
        "static", "raises", "the saved agent profile decides whether agent chat is admitted"
    ),
    ("auxiliary_models.py", "side_call_priced"): ProviderRule(
        "unrelated", "neither", "side-call pricing, not stored behavior"
    ),
    ("channel_backend.py", "check_backend"): ProviderRule(
        "writer",
        "raises",
        "writer checks the proposed profile and model before saving",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
    ("channel_backend.py", "require_current_tariff"): ProviderRule(
        "writer",
        "raises",
        "writer's check_backend refuses a model without a current published price; target preparation refuses it again",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
    ("continuity/timers.py", "can_fire_on"): ProviderRule(
        "static", "false", "Whether `provider` runs a turn nobody waits on (`runs_scope_timers`)."
    ),
    ("continuity/watch_turn.py", "validate_watch_snapshot"): ProviderRule(
        "runtime", "raises", "current watch session snapshot and toolset"
    ),
    ("handoff_context.py", "takes_system_message"): ProviderRule(
        "runtime", "neither", "current session model and system message fallback"
    ),
    ("media/files.py", "saves_files"): ProviderRule(
        "runtime", "neither", "current workspace file attachment routing"
    ),
    ("media/video.py", "takes_video"): ProviderRule(
        "runtime", "neither", "current video attachment and admitted model input"
    ),
    ("model_hosts.py", "hold_model"): ProviderRule(
        "writer",
        "raises",
        "writer checks the agent host rule before saving",
        writer_refusal=(CORE + "channel_backend.py", "_check_hosts"),
    ),
    ("mux_backend.py", "turn_backend"): ProviderRule(
        "runtime",
        "raises",
        "Compose exactly the admitted profile, or fail before any provider I/O.",
    ),
    ("neutral_resources.py", "NeutralResourceHost.__init__"): ProviderRule(
        "runtime", "raises", "native resource state and operation"
    ),
    ("neutral_resources.py", "NeutralResourceHost._require_native_delete"): ProviderRule(
        "runtime", "raises", "native resource state and operation"
    ),
    ("neutral_resources.py", "NeutralResourceHost.concrete"): ProviderRule(
        "runtime", "raises", "native resource state and operation"
    ),
    ("neutral_resources.py", "NeutralResourceHost.fork"): ProviderRule(
        "runtime", "raises", "native resource state and operation"
    ),
    ("neutral_resources.py", "NeutralResourceHost.retained"): ProviderRule(
        "runtime", "raises", "native resource state and operation"
    ),
    ("provider_keys.py", "provider_key_present"): ProviderRule(
        "runtime",
        "neither",
        "current deployment key for the selected provider; a runtime manifest can supply another route",
    ),
    ("provider_routine.py", "admit_provider_routine"): ProviderRule(
        "runtime",
        "raises",
        "current routine fire and admitted place",
    ),
    ("provider_routine.py", "require_routine_sandbox"): ProviderRule(
        "static",
        "raises",
        "The provider routine's built-in tool admission, shared with switch preflight.",
    ),
    ("provider_switch_rules.py", "dm_turn_profile_supported"): ProviderRule(
        "static", "false", "The existing DM profile check admits Managed Agents or a hosted turn."
    ),
    ("provider_switch_rules.py", "job_wake_supported"): ProviderRule(
        "static",
        "false",
        "The current long-job wake accepts the same constrained session profiles.",
    ),
    ("provider_switch_rules.py", "provider_dm_binding_enabled"): ProviderRule(
        "static", "neither", "saved owner-DM binding on the proposed provider"
    ),
    ("provider_switch_rules.py", "require_private_job_provider"): ProviderRule(
        "static", "raises", "The private-job admission used by DM fire and switch preflight."
    ),
    ("provider_switch_rules.py", "wake_profile_supported"): ProviderRule(
        "static",
        "false",
        "A timer, finished job, or watch report can wake on this provider.",
        (
            FixedCall(CORE + "continuity/timers.py", "can_fire_on", (("arg:1", "timer"),)),
            FixedCall(CORE + "turn/unattended.py", "require_unattended_work", ()),
            FixedCall(
                CORE + "turn/run.py",
                "run_prepared_turn_impl.persisted",
                (("arg:1", "job_finished"),),
                "job_row is not None",
                True,
            ),
            FixedCall(
                CORE + "turn/run.py",
                "run_prepared_turn_impl.persisted",
                (("arg:1", "watch_report"),),
                "watch_row is not None",
                True,
            ),
        ),
    ),
    ("provider_switch_rules.py", "watch_report_supported"): ProviderRule(
        "static", "false", "A watch report has a constrained turn on these two existing profiles."
    ),
    ("routine_sandbox.py", "provider_pin_matches_provider"): ProviderRule(
        "static", "false", "Whether an existing sandbox opt-in names the admitted provider."
    ),
    ("self_helpers.py", "translates_self_roster"): ProviderRule(
        "static", "neither", "stored self roster takes host translation on this profile"
    ),
    ("selfhosted_models.py", "load_turn_setup"): ProviderRule(
        "runtime", "raises", "current tenant catalog offer, setup, and agent host rule"
    ),
    ("shared_threads.py", "resolve_shared_thread"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: shared binding compared with its bound revision; the switch rewrites neither",
    ),
    ("thread_models.py", "step_revision"): ProviderRule(
        "runtime",
        "raises",
        "workflow step model and current revision allocation",
    ),
    ("thread_models.py", "step_selection"): ProviderRule(
        "runtime",
        "raises",
        "workflow step model in the tenant's current offered set",
    ),
    ("turn/admission.py", "_admit_gates.resolve_preference"): ProviderRule(
        "runtime", "raises", "current admission, selected revision, and stored thread state"
    ),
    ("turn/admission.py", "_admit_gates.take_step_model"): ProviderRule(
        "runtime", "raises", "current admission, selected revision, and stored thread state"
    ),
    ("turn/admission.py", "_admit_gates.verify_origin"): ProviderRule(
        "runtime", "raises", "current admission, selected revision, and stored thread state"
    ),
    ("turn/admission.py", "_refuse_managed_fallback"): ProviderRule(
        "static",
        "raises",
        "A Daimon record never runs on Managed Agents: refuse rather than fall back.",
    ),
    ("turn/admission.py", "_require_backend_origin"): ProviderRule(
        "writer",
        "raises",
        "writer checks the agent backend enablement before saving",
        writer_refusal=(CORE + "channel_backend.py", "AgentBackendService._require_enabled"),
    ),
    ("turn/admission.py", "carries_platform_skills"): ProviderRule(
        "static", "neither", "provider profile selects a skill attachment path"
    ),
    ("turn/admission.py", "require_tool_limits_hold"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: channel pin and tool limits; agent-origin turns skip this check",
    ),
    ("turn/gemini.py", "GeminiTurnIO.__init__"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "GeminiTurnIO._interrupt"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "GeminiTurnIO.frame"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "GeminiTurnIO.send"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "_display_part"): ProviderRule(
        "runtime",
        "raises",
        "Host display text for a saved tool-result part; the journal keeps it native.",
    ),
    ("turn/gemini.py", "compose_gemini_backend"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "compose_gemini_codec"): ProviderRule(
        "runtime", "raises", "prepared turn, session, and provider event"
    ),
    ("turn/gemini.py", "gemini_backend"): ProviderRule(
        "runtime", "raises", "Compose an explicit scoped runtime before a logical session exists."
    ),
    ("turn/gemini_deployment.py", "GeminiPlan.deployment"): ProviderRule(
        "runtime", "raises", "Compile the prepared source target for this agent."
    ),
    ("turn/gemini_deployment.py", "GeminiPlan.read_counterpart.verify_native"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_deployment.py", "build_gemini_runtime"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_deployment.py", "build_gemini_runtime.read"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_deployment.py", "build_gemini_runtime.transport"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_deployment.py", "build_gemini_runtime.verify_storage"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_deployment.py", "load_gemini_deployment"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/gemini_prepare.py", "_prepare_gemini_turn"): ProviderRule(
        "runtime", "raises", "current admission and session binding"
    ),
    ("turn/gemini_prepare.py", "old_gemini_session"): ProviderRule(
        "runtime",
        "raises",
        "A released Gemini session, read after its thread moved to another provider.",
    ),
    ("turn/gemini_prepare.py", "prepare_gemini_turn"): ProviderRule(
        "runtime", "raises", "current admission and session binding"
    ),
    ("turn/gemini_state.py", "_FlashAccounting.before_attempt"): ProviderRule(
        "unrelated", "raises", "in-flight usage accounting"
    ),
    ("turn/hosted_codec.py", "_origin_input"): ProviderRule(
        "runtime", "raises", "provider action or event payload"
    ),
    ("turn/hosted_codec.py", "_text_content"): ProviderRule(
        "runtime", "raises", "provider action or event payload"
    ),
    ("turn/hosted_codec.py", "confirmation_display_id"): ProviderRule(
        "runtime",
        "raises",
        "OpenAI shows an approval under its request id; self-hosted under its tool call.",
    ),
    ("turn/hosted_codec.py", "display_event"): ProviderRule(
        "runtime",
        "raises",
        "Decode authoritative root display work without inspecting SDK/native JSON.",
    ),
    ("turn/hosted_io.py", "HostedTurnIO.archive"): ProviderRule(
        "runtime", "raises", "provider action or event payload"
    ),
    ("turn/hosted_io.py", "HostedTurnIO.interrupt"): ProviderRule(
        "runtime", "raises", "prepared turn and provider reply"
    ),
    ("turn/hosted_io.py", "HostedTurnIO.send"): ProviderRule(
        "runtime", "raises", "prepared turn and provider reply"
    ),
    ("turn/hosted_io.py", "SelfHostedTurnIO._expected_turn"): ProviderRule(
        "runtime", "raises", "prepared turn and provider reply"
    ),
    ("turn/hosted_io.py", "SelfHostedTurnIO._resolve_inputs"): ProviderRule(
        "runtime", "raises", "prepared turn and provider reply"
    ),
    ("turn/hosted_io.py", "_inputs"): ProviderRule(
        "runtime", "raises", "prepared turn and provider reply"
    ),
    ("turn/io.py", "MuxTurnIO.replay.walk"): ProviderRule(
        "runtime", "raises", "in-flight provider event or session"
    ),
    ("turn/io.py", "_MuxStream.__anext__"): ProviderRule(
        "runtime", "raises", "in-flight provider event or session"
    ),
    ("turn/io.py", "_content"): ProviderRule(
        "runtime", "raises", "in-flight provider event or session"
    ),
    ("turn/io.py", "neutral_inputs"): ProviderRule(
        "runtime", "raises", "Translate only the typed host inputs this turn driver produces."
    ),
    ("turn/io.py", "turn_io"): ProviderRule(
        "runtime", "raises", "Bind every turn helper to the same authorized session as its driver."
    ),
    ("turn/openai_deployment.py", "OpenAIDeployment.read_counterpart"): ProviderRule(
        "runtime",
        "raises",
        "Read the operator-pinned catalog component; complete source proof remains separate.",
    ),
    ("turn/openai_deployment.py", "OpenAIDeployment.verify_environment"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "_manifest_deployment"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "build_openai_runtime"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "build_openai_runtime.materialize_root"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "build_openai_runtime.plan"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "build_openai_runtime.transport"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_deployment.py", "load_deployment"): ProviderRule(
        "runtime", "raises", "prepared source, environment, and runtime plan"
    ),
    ("turn/openai_host.py", "_check_spec"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/openai_host.py", "_create"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/openai_host.py", "_prepare_with_runtime"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/openai_host.py", "prepare_openai"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/openai_host.py", "runtime_for"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/prepare.py", "_shared_thread"): ProviderRule(
        "runtime", "raises", "The thread's shared binding, or None to run per caller as before."
    ),
    ("turn/prepare.py", "bind_session"): ProviderRule(
        "runtime", "raises", "current admission and session binding"
    ),
    ("turn/prepare.py", "create_ma_session"): ProviderRule(
        "runtime",
        "raises",
        "Create a brand-new MA session and snapshot the configuration it froze.",
    ),
    ("turn/prepare.py", "stamp_session_seal"): ProviderRule(
        "runtime",
        "raises",
        "Add `admission`'s seal to an existing session's recorded seal (`_stamp_reused_seal`).",
    ),
    ("turn/provider_actions.py", "BoundProviderActions.request"): ProviderRule(
        "runtime", "raises", "Ask only for an authoritative current-root action; never send it."
    ),
    ("turn/provider_gate.py", "GateHold.enter"): ProviderRule(
        "runtime", "raises", "Refuse a cooling or full key; else take a lease on it."
    ),
    ("turn/run.py", "run_prepared_turn_impl"): ProviderRule(
        "runtime", "raises", "prepared turn and upstream answer"
    ),
    ("turn/run.py", "run_prepared_turn_impl.persisted"): ProviderRule(
        "runtime", "raises", "prepared turn and upstream answer"
    ),
    ("turn/runtime_manifest.py", "_configured_rows"): ProviderRule(
        "runtime", "raises", "The operator manifest's rows; none when no manifest is configured."
    ),
    ("turn/runtime_manifest.py", "asks_before_gated_calls"): ProviderRule(
        "runtime", "false", "Whether a gated Daimon tool call gets an Approve card on this turn."
    ),
    ("turn/runtime_manifest.py", "configuration_matches"): ProviderRule(
        "static",
        "false",
        "the target row's admitted revision can cease matching an installed runtime grant; ask through _matching_rows and runtime_row for RuntimePlace.agent_own",
    ),
    ("turn/runtime_manifest.py", "materialize_root_counterpart"): ProviderRule(
        "runtime",
        "raises",
        "Publish this agent version's counterpart from its derived target, once.",
    ),
    ("turn/runtime_manifest.py", "prepare_source"): ProviderRule(
        "runtime",
        "raises",
        "Prepare scoped source intent; native output verification remains mandatory.",
    ),
    ("turn/runtime_manifest.py", "preview_source_drops"): ProviderRule(
        "writer",
        "raises",
        "writer previews source losses before saving",
        writer_refusal=(CORE + "channel_backend.py", "AgentBackendService._preview"),
    ),
    ("turn/runtime_manifest.py", "read_counterpart"): ProviderRule(
        "runtime",
        "raises",
        "Verify an installed native catalog component, without authorizing execution.",
    ),
    ("turn/runtime_manifest.py", "read_preparation_counterpart"): ProviderRule(
        "runtime", "raises", "Verify the prepared source's owned native counterpart before handoff."
    ),
    ("turn/runtime_manifest.py", "root_counterpart_catalog_id"): ProviderRule(
        "runtime",
        "raises",
        "The one catalog entry a template row's counterpart lives at for this agent version.",
    ),
    ("turn/runtime_manifest.py", "runtime_row"): ProviderRule(
        "runtime",
        "raises",
        "Select exactly one installed scope/configuration grant before credential discovery.",
    ),
    ("turn/runtime_manifest.py", "select_runtime_manifest"): ProviderRule(
        "runtime", "raises", "The turn's plan: its `runtime_row`, as `plan_type`."
    ),
    ("turn/runtime_manifest.py", "validate_counterpart_request"): ProviderRule(
        "runtime",
        "raises",
        "Validate the same immutable source/configuration pins before native allocation.",
    ),
    ("turn/runtimes.py", "authorized_channel_deployments"): ProviderRule(
        "unchanged",
        "raises",
        "deployment-state: operator channel grants; the switch writes no grant",
    ),
    ("turn/runtimes.py", "build_channel_runtime"): ProviderRule(
        "runtime", "raises", "Construct only the explicitly admitted provider's scoped runtime."
    ),
    ("turn/runtimes.py", "require_shared_agent_thread"): ProviderRule(
        "static",
        "raises",
        "An agent's own conversation in a shared thread.",
        (
            FixedCall(
                CORE + "turn/prepare.py",
                "bind_session_impl",
                (("shared", True), ("agent_choice", True)),
                "admission.shared_owner is not None and admission.backend_revision_origin == 'agent'",
            ),
            FixedCall(CORE + "turn/gemini_prepare.py", "_prepare_gemini_turn", ()),
        ),
    ),
    ("turn/runtimes.py", "shared_agent_thread_supported"): ProviderRule(
        "static", "false", "Whether this provider admits an agent-origin shared thread."
    ),
    ("turn/runtimes.py", "shares_agent_threads"): ProviderRule(
        "static",
        "false",
        "Whether `profile` runs an agent's own copy in a shared thread (as its owner).",
    ),
    ("turn/selfhosted_deployment.py", "build_selfhosted_runtime"): ProviderRule(
        "runtime", "raises", "prepared source and host response"
    ),
    (
        "turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.ConfiguredTransport.request",
    ): ProviderRule("runtime", "raises", "prepared source and host response"),
    ("turn/selfhosted_deployment.py", "build_selfhosted_runtime.abilities"): ProviderRule(
        "runtime",
        "raises",
        "The turn's model abilities from its admission snapshot, the one a retry reads again.",
    ),
    ("turn/selfhosted_deployment.py", "build_selfhosted_runtime.counterpart"): ProviderRule(
        "runtime", "raises", "prepared source and host response"
    ),
    (
        "turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.mint_reply_credential",
    ): ProviderRule(
        "runtime",
        "raises",
        "This reply's MCP credential: its limits, valid to its deadline at most.",
    ),
    ("turn/selfhosted_deployment.py", "build_selfhosted_runtime.plan"): ProviderRule(
        "runtime", "raises", "prepared source and host response"
    ),
    ("turn/selfhosted_deployment.py", "reading_runtime"): ProviderRule(
        "runtime",
        "raises",
        "A runtime that only reads an old session here, whatever the turn itself runs on.",
    ),
    ("turn/selfhosted_deployment.py", "reading_runtime.no_plan"): ProviderRule(
        "runtime", "raises", "prepared source and host response"
    ),
    ("turn/selfhosted_host.py", "_prepare_selfhosted"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/selfhosted_host.py", "prepare_selfhosted"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/selfhosted_host.py", "runtime_for"): ProviderRule(
        "runtime", "raises", "prepared agent and runtime configuration"
    ),
    ("turn/selfhosted_records.py", "resolve_records"): ProviderRule(
        "runtime", "raises", "current agent and environment lookup"
    ),
    ("turn/session_skills.py", "attaches_session_skills"): ProviderRule(
        "static", "neither", "stored session skills take this provider attachment path"
    ),
    ("turn/session_skills.py", "skill_fits"): ProviderRule(
        "static", "neither", "stored skill size and profile limit; an upload may still fit"
    ),
    ("turn/template_mcp.py", "consented_catalogue"): ProviderRule(
        "runtime",
        "raises",
        "The Daimon MCP catalogue the switch consented to: allowed plus named-unavailable.",
    ),
    ("turn/unattended.py", "require_explicit_execution"): ProviderRule(
        "static",
        "raises",
        "An unattended agent chat or workflow step needs a sandbox opt-in.",
        (
            FixedCall(CORE + "agent_chat_turns.py", "admit_agent_chat", (("sandbox", False),)),
            FixedCall(CORE + "turn/unattended.py", "require_native_unattended_capabilities", ()),
            FixedCall(CORE + "workflows/preflight.py", "_step_refusal", ()),
        ),
    ),
    ("turn/unattended.py", "require_native_unattended_capabilities"): ProviderRule(
        "runtime",
        "raises",
        "Refuse unreviewed or automatic native sandbox/custom tools before send.",
    ),
    ("turn/unattended.py", "require_unattended_work"): ProviderRule(
        "runtime", "raises", "The profile and prepared-tool admission used by unattended sends."
    ),
    ("turn/unattended.py", "runs_scope_timers"): ProviderRule(
        "static",
        "false",
        "timer fire on a provider without an always-on shell",
    ),
    ("turn/unattended.py", "shell_always_on"): ProviderRule(
        "static", "true", "A provider whose hosted shell runs whatever the agent lists (OpenAI)."
    ),
    ("turn/unattended.py", "unattended_spec_required"): ProviderRule(
        "runtime", "neither", "prepared agent spec needs inspection on this profile"
    ),
    ("turn/unattended_capabilities.py", "_refuse"): ProviderRule(
        "runtime", "raises", "prepared tools and capability policy"
    ),
}
_DRIVER_RULES = {
    ("anthropic/__init__.py", "AnthropicManagedAgents.extension"): ProviderRule(
        "driver", "raises", "none; driver operation extension"
    ),
    ("anthropic/__init__.py", "_required"): ProviderRule(
        "driver", "raises", "none; driver operation _required"
    ),
    ("anthropic/actions.py", "_content"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for _content"
    ),
    ("anthropic/actions.py", "_system_message"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for _system_message"
    ),
    ("anthropic/actions.py", "translate_inputs"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for translate_inputs"
    ),
    ("anthropic/resources/agents.py", "AnthropicAgents.delete"): ProviderRule(
        "driver", "raises", "agents; driver operation delete"
    ),
    ("anthropic/resources/agents.py", "AnthropicAgents.list"): ProviderRule(
        "driver", "raises", "agents; driver operation list"
    ),
    ("anthropic/resources/agents.py", "AnthropicAgents.list_versions"): ProviderRule(
        "driver", "raises", "agents; driver operation list_versions"
    ),
    ("anthropic/resources/artifacts.py", "AnthropicArtifacts.list"): ProviderRule(
        "driver", "raises", "artifacts; driver operation list"
    ),
    ("anthropic/resources/environments.py", "AnthropicEnvironments.list"): ProviderRule(
        "driver", "raises", "environments; driver operation list"
    ),
    ("anthropic/resources/environments.py", "_self_hosted"): ProviderRule(
        "driver", "raises", "environments; driver operation _self_hosted"
    ),
    ("anthropic/resources/environments.py", "environment_payload"): ProviderRule(
        "driver", "raises", "environments; driver operation environment_payload"
    ),
    ("anthropic/resources/memory_stores.py", "AnthropicMemoryStores.list"): ProviderRule(
        "driver", "raises", "memory_stores; driver operation list"
    ),
    ("anthropic/resources/memory_stores.py", "AnthropicMemoryStores.memories"): ProviderRule(
        "driver", "raises", "memory_stores; driver operation memories"
    ),
    ("anthropic/resources/memory_stores.py", "AnthropicMemoryStores.write"): ProviderRule(
        "driver", "raises", "memory_stores; driver operation write"
    ),
    ("anthropic/resources/platform_export.py", "AnthropicPlatformExport.export"): ProviderRule(
        "driver", "raises", "agents, environments, and memory stores; export"
    ),
    ("anthropic/resources/platform_export.py", "AnthropicPlatformExport.skills_page"): ProviderRule(
        "driver", "raises", "skills; paged listing"
    ),
    ("anthropic/resources/sessions_admin.py", "AnthropicSessionAdmin.add"): ProviderRule(
        "driver", "raises", "sessions_admin; driver operation add"
    ),
    ("anthropic/resources/sessions_admin.py", "AnthropicSessionAdmin.add_file"): ProviderRule(
        "driver", "raises", "sessions_admin; driver operation add_file"
    ),
    ("anthropic/resources/skills.py", "AnthropicSkillVersions.versions"): ProviderRule(
        "driver", "raises", "skills; driver operation versions"
    ),
    ("anthropic/resources/skills.py", "AnthropicSkills.list"): ProviderRule(
        "driver", "raises", "skills; driver operation list"
    ),
    ("anthropic/resources/vaults.py", "AnthropicVaults.list"): ProviderRule(
        "driver", "raises", "vaults; driver operation list"
    ),
    ("anthropic/resources/vaults.py", "AnthropicVaults.put"): ProviderRule(
        "driver", "raises", "vaults; driver operation put"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions._create_request"): ProviderRule(
        "driver", "raises", "session; driver operation _create_request"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.apply_update"): ProviderRule(
        "driver", "raises", "session; driver operation apply_update"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.archive"): ProviderRule(
        "driver", "raises", "session; driver operation archive"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.begin_create"): ProviderRule(
        "driver", "raises", "session; driver operation begin_create"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.delete"): ProviderRule(
        "driver", "raises", "session; driver operation delete"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.export"): ProviderRule(
        "driver", "raises", "session; driver operation export"
    ),
    ("anthropic/sessions_lifecycle.py", "AnthropicSessions.restore"): ProviderRule(
        "driver", "raises", "session; driver operation restore"
    ),
    ("anthropic/turn.py", "AnthropicEvents.open_stream"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for open_stream"
    ),
    ("anthropic/turn.py", "AnthropicEvents.send"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for send"
    ),
    ("gemini/__init__.py", "GeminiManagedAgents.__init__"): ProviderRule(
        "driver", "raises", "agent and environment; driver construction"
    ),
    ("gemini/__init__.py", "GeminiManagedAgents.extension"): ProviderRule(
        "driver", "raises", "none; driver operation extension"
    ),
    ("gemini/__init__.py", "GeminiManagedAgents.models"): ProviderRule(
        "driver", "raises", "none; driver operation models"
    ),
    ("gemini/bundles.py", "inline_files"): ProviderRule(
        "driver", "raises", "skill bundle; driver operation inline_files"
    ),
    ("gemini/bundles.py", "skill_sources"): ProviderRule(
        "driver", "raises", "skill bundle; driver operation skill_sources"
    ),
    ("gemini/bundles.py", "text_bytes"): ProviderRule(
        "driver", "raises", "skill bundle; driver operation text_bytes"
    ),
    ("gemini/bundles.py", "validate_bundle"): ProviderRule(
        "driver", "raises", "skill bundle; driver operation validate_bundle"
    ),
    ("gemini/bundles.py", "validate_targets"): ProviderRule(
        "driver", "raises", "skill bundle; driver operation validate_targets"
    ),
    ("gemini/core.py", "refuse"): ProviderRule("driver", "raises", "none; driver operation refuse"),
    ("gemini/flash.py", "FlashTransport._environments"): ProviderRule(
        "driver", "raises", "environment; upload support"
    ),
    ("gemini/mcp_auth.py", "refuse"): ProviderRule(
        "driver", "raises", "none; driver operation refuse"
    ),
    ("openai/__init__.py", "OpenAIDriver._required"): ProviderRule(
        "driver", "raises", "none; driver operation _required"
    ),
    ("openai/__init__.py", "OpenAIDriver.extension"): ProviderRule(
        "driver", "raises", "none; driver operation extension"
    ),
    ("openai/actions.py", "content"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for content"
    ),
    ("openai/actions.py", "translate"): ProviderRule(
        "driver", "raises", "none; in-flight turn input for translate"
    ),
    ("selfhosted/__init__.py", "SelfHostedDriver.extension"): ProviderRule(
        "driver", "raises", "none; driver operation extension"
    ),
    ("selfhosted/__init__.py", "SelfHostedDriver.skills"): ProviderRule(
        "driver", "raises", "none; driver operation skills"
    ),
    ("selfhosted/events.py", "agent_tool_policy"): ProviderRule(
        "driver", "raises", "agent tools; compiled host permissions"
    ),
}
_PROFILE_RULES = {
    ("__init__.py", "emits_legacy_events_for"): ProviderRule(
        "unrelated", "neither", "event decoding compatibility, not a stored thing"
    ),
    ("__init__.py", "meters_cache_writes_for"): ProviderRule(
        "unrelated", "neither", "cache write metering, not a stored thing"
    ),
    ("__init__.py", "runnable_selection"): ProviderRule(
        "writer",
        "false",
        "writer checks the proposed profile, model, and thread mode",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
}
_ADDED_RULES = {
    ("apps/harness/src/daimon_harness/catalog.py", "Catalog.due.is_due"): ProviderRule(
        "unrelated", "neither", "harness catalog schedule, not an agent selection"
    ),
    ("apps/harness/src/daimon_harness/catalog.py", "is_listable"): ProviderRule(
        "unrelated", "neither", "harness catalog display, not an agent selection"
    ),
    ("apps/harness/src/daimon_harness/pi_adapter.py", "reasons"): ProviderRule(
        "unrelated", "neither", "harness response classification, not a stored agent"
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn",
    ): ProviderRule(
        "unrelated", "raises", "current membership lookup", dynamic_reasons="membership_unavailable"
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/connection_forms.py",
        "_presser",
    ): ProviderRule(
        "unrelated",
        "raises",
        "current membership lookup",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.guild_id",
    ): ProviderRule(
        "unrelated",
        "raises",
        "current membership lookup",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
    ),
    (
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._run_turn_observed_guarded",
    ): ProviderRule(
        "unrelated",
        "raises",
        "queued turn spend slot",
        dynamic_reasons="balance_depleted, cap_exceeded, or allowance_exhausted",
    ),
    ("packages/adapters/web/daimon/adapters/web/turns.py", "WebTurns._admitted"): ProviderRule(
        "unrelated",
        "raises",
        "queued turn spend slot",
        dynamic_reasons="balance_depleted, cap_exceeded, or allowance_exhausted",
    ),
    (CORE + "channel_backend.py", "compatibility_missing"): ProviderRule(
        "static",
        "lists a loss",
        "the writer preview lists source capabilities absent on the target without refusing the save",
    ),
    (CORE + "door_selection.py", "hosted_receiver_conflicts"): ProviderRule(
        "runtime", "true", "current hosted receiver and connection declarations"
    ),
    (CORE + "door_selection.py", "hosted_saved_agent_allowed"): ProviderRule(
        "runtime", "false", "current credential and saved hosted agent identity"
    ),
    (CORE + "door_selection.py", "receiver_record_allowed"): ProviderRule(
        "runtime", "false", "current provider receiver and agent record identity"
    ),
    (CORE + "door_selection.py", "saved_agent_matches"): ProviderRule(
        "runtime", "false", "current saved agent and receiver identity"
    ),
    (CORE + "github_router_tokens.py", "_within_profile"): ProviderRule(
        "unrelated", "neither", "token permission profile, not a model provider"
    ),
    (CORE + "stores/agent_backends.py", "has_backend_preference_by_name"): ProviderRule(
        "unrelated", "neither", "friendly-name authorization lookup, not a provider capability"
    ),
    (CORE + "thread_model_switch.py", "moves_conversation"): ProviderRule(
        "unrelated", "neither", "a later thread model pick, not a saved agent item"
    ),
    (CORE + "thread_models.py", "_consented"): ProviderRule(
        "unchanged",
        "false",
        "stored-records: thread choice compared with its consent; the switch rewrites neither",
    ),
    (CORE + "turn/admission.py", "_backend_refusal"): ProviderRule(
        "runtime", "raises", "current admission origin, revision, and provider error"
    ),
    (CORE + "turn/admission.py", "_require_agent_action"): ProviderRule(
        "unrelated",
        "raises",
        "current agent action authorization",
        dynamic_reasons="own_agents_only, invoker_not_allowed, or runs_elsewhere",
    ),
    (CORE + "turn/admission.py", "_tightened_hold"): ProviderRule(
        "unrelated", "raises", "current DM source hold", dynamic_reasons="client_requester"
    ),
    (CORE + "turn/admission.py", "reauthorize"): ProviderRule(
        "runtime",
        "raises",
        "current policy, membership, and backend revision",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
    ),
    (CORE + "turn/admission.py", "require_current_spend"): ProviderRule(
        "unrelated",
        "raises",
        "current spend allowance",
        dynamic_reasons="balance_depleted, cap_exceeded, or allowance_exhausted",
    ),
    (CORE + "turn/admission.py", "require_turn_start"): ProviderRule(
        "unrelated",
        "raises",
        "current invoker authorization",
        dynamic_reasons="invoker_not_allowed or writers_none",
    ),
    (CORE + "turn/output.py", "_again"): ProviderRule(
        "unrelated",
        "raises",
        "copy of a refusal already decided",
        dynamic_reasons="any AdmissionDenialReason on the kept refusal",
    ),
    (CORE + "turn/output.py", "OutputAuthorization.check"): ProviderRule(
        "unrelated", "raises", "repeats an output refusal already decided"
    ),
    (CORE + "turn/prepare.py", "hosted_dm_fire_receiver"): ProviderRule(
        "runtime", "false", "current DM fire credential and admitted receiver"
    ),
    (CORE + "turn/prepare.py", "private_receiver_listing"): ProviderRule(
        "runtime", "neither", "current private DM receiver listing"
    ),
    (CORE + "turn/replace_binding.py", "delete_env_file"): ProviderRule(
        "runtime", "neither", "native artifact deletion result for an old session"
    ),
    (CORE + "turn/replace_binding.py", "end_session"): ProviderRule(
        "runtime", "neither", "native archive or deletion result for an old session"
    ),
    (CORE + "turn/replace_binding.py", "retire_session"): ProviderRule(
        "runtime", "neither", "native retirement result for an old session"
    ),
    (CORE + "turn/runtimes.py", "ScopedTurnRuntimes.has_runtime"): ProviderRule(
        "runtime", "false", "current injected or built turn runtime"
    ),
    (CORE + "turn/session_skills.py", "fetches_skill_files"): ProviderRule(
        "runtime", "neither", "prepared request and skill file loader"
    ),
    (CORE + "turn/unattended.py", "automatic_native_tools_refused"): ProviderRule(
        "runtime", "true", "prepared tools and unattended gate"
    ),
    (CORE + "turn/unattended.py", "owner_principal_check.check"): ProviderRule(
        "unrelated",
        "raises",
        "current owner membership lookup",
        dynamic_reasons="membership_unavailable",
    ),
    (CORE + "workflows/preflight.py", "_provider_configured"): ProviderRule(
        "runtime", "false", "current tenant offer, deployment key, or operator manifest"
    ),
    ("packages/mux/mux/contracts/admission.py", "admit"): ProviderRule(
        "writer",
        "raises",
        "writer checks required profile capabilities before saving",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
    ("packages/mux/mux/contracts/profile.py", "Profile.offered_extension"): ProviderRule(
        "runtime", "raises", "requested extension and version for this turn"
    ),
    (DRIVERS + "openai/_common.py", "Context.unsupported"): ProviderRule(
        "driver",
        "raises",
        "none; capability named by driver caller; preview uses the capability gate",
        driver_gate=("packages/mux/mux/contracts/admission.py", "admit"),
    ),
    (DRIVERS + "selfhosted/context.py", "Context.unsupported"): ProviderRule(
        "driver",
        "raises",
        "none; capability named by driver caller; preview uses the capability gate",
        driver_gate=("packages/mux/mux/contracts/admission.py", "admit"),
    ),
    (DRIVERS + "selfhosted/events.py", "refusal"): ProviderRule(
        "driver",
        "raises",
        "none; capability named by driver caller; preview uses the capability gate",
        driver_gate=("packages/mux/mux/contracts/admission.py", "admit"),
    ),
    (PROFILES + "__init__.py", "open_models"): ProviderRule(
        "writer",
        "false",
        "writer checks host-only models before saving",
        writer_refusal=(CORE + "channel_backend.py", "_check_hosts"),
    ),
    (PROFILES + "__init__.py", "shared_threads_available"): ProviderRule(
        "writer",
        "false",
        "writer checks selected thread mode before saving",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
    (CORE + "provider_switch_rules.py", "private_job_provider_allowed"): ProviderRule(
        "static", "false", "saved private job's agent provider"
    ),
    (CORE + "stores/routines.py", "agent_may_hold_private_job"): ProviderRule(
        "static", "false", "saved private job's agent provider"
    ),
    (CORE + "stores/routines.py", "private_job_save_allowed"): ProviderRule(
        "static", "false", "saved private job binding and agent provider"
    ),
    (CORE + "provider_switch_rules.py", "code_worker_available"): ProviderRule(
        "unchanged",
        "false",
        "deployment-state: workspace code-worker count; an agent backend switch rewrites no worker record",
    ),
    (CORE + "routine_provider.py", "routine_uses_dm_fire"): ProviderRule(
        "unchanged",
        "neither",
        "stored-records: saved job destination and privacy select the fire path; the check reads the same fields",
    ),
    (CORE + "routine_provider.py", "routine_fire_provider"): ProviderRule(
        "static", "neither", "saved job's admitted provider at fire"
    ),
    (CORE + "continuity/timers.py", "timer_dispatch_scope"): ProviderRule(
        "unchanged",
        "neither",
        "stored-records: saved timer platform and thread select the dispatch path; the check reads those fields",
    ),
    (CORE + "continuity/watch_turn.py", "watch_delivery_scope"): ProviderRule(
        "unchanged",
        "neither",
        "stored-records: saved watch delivery selects the dispatch path; the check reads that field",
    ),
    (CORE + "turn/unattended.py", "require_unattended_send"): ProviderRule(
        "runtime", "raises", "prepared tools and unattended send request"
    ),
    (CORE + "turn/unattended_capabilities.py", "session_skills_allowed"): ProviderRule(
        "runtime",
        "false",
        "current session snapshot and skill policy at send",
    ),
}

_SPECIAL_RULES = {
    (CORE + "channel_backend.py", "_kept_backend"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: retained binding compared with the revision it kept",
        site_groups=(SiteGroup("retained binding comparisons", "unchanged", 2),),
    ),
    (CORE + "turn/admission.py", "Admission.__post_init__"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: admitted revision origin must be channel or agent",
        site_groups=(SiteGroup("origin invariant", "unchanged", 1),),
    ),
    (CORE + "turn/admission.py", "_admit_gates.read_retained"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: retained binding compared with its bound revision",
        site_groups=(SiteGroup("retained revision and binding", "unchanged", 3),),
    ),
    (CORE + "turn/admission.py", "_admit_gates"): ProviderRule(
        "runtime",
        "raises",
        "current turn admission, membership, spend, and agent record",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
        site_groups=(
            SiteGroup("missing workspace key before backend selection", "unchanged", 2),
            SiteGroup(
                "retained host rule also refused by keeping_hosts and _check_hosts", "writer", 1
            ),
            SiteGroup("current admission and spend", "runtime", 9, 2),
        ),
        writer_refusal=(CORE + "channel_backend.py", "_check_hosts"),
    ),
    (CORE + "turn/prepare.py", "bind_session_impl"): ProviderRule(
        "writer",
        "raises",
        "writer's enablement guard runs before the turn binds",
        site_groups=(
            SiteGroup("origin refused by AgentBackendService._require_enabled", "writer", 1),
            SiteGroup("missing hosted preparer is install state", "unchanged", 1),
        ),
        writer_refusal=(CORE + "channel_backend.py", "AgentBackendService._require_enabled"),
    ),
}

_EXTRA_RULES = {
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_channel_timer.run_turn",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed.watch_binding",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_dm_timer.run_turn",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_watch_report",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_watch_report.run_turn",
    ): ProviderRule("runtime", "raises", "current Discord turn or delivery permission"),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn_card.build.still_allowed",
    ): ProviderRule(
        "runtime", "raises", "current private conversation permission and agent choice"
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "_deliver",
    ): ProviderRule("runtime", "raises", "current timer owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "_deliver.after_turn",
    ): ProviderRule("runtime", "raises", "current timer owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "deliver_dm_timer.still_open",
    ): ProviderRule("runtime", "raises", "current timer owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "require_channel_timer_access",
    ): ProviderRule("runtime", "raises", "current timer owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_access.py",
        "require_watch_parent_access",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_access.py",
        "require_watch_thread_access",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "_pause"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "_watch_of",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.still_open",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "open_report_thread",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    (
        "packages/adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_continuation_turn_observed",
    ): ProviderRule("runtime", "raises", "current chat turn, owner, or spend state"),
    (
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._require_watch_owner",
    ): ProviderRule("runtime", "raises", "current chat turn, owner, or spend state"),
    (
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._run_continuation",
    ): ProviderRule("runtime", "raises", "current chat turn, owner, or spend state"),
    (
        "packages/adapters/web/daimon/adapters/web/watch_runner.py",
        "WebWatchRunner.run",
    ): ProviderRule("runtime", "raises", "current watch owner, delivery, or turn state"),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_owner"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_report_chat"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    (
        "packages/core/daimon/core/continuity/private_chats.py",
        "dispatch_private_continuations.run",
    ): ProviderRule("runtime", "raises", "current turn or delivery state"),
    ("packages/core/daimon/core/continuity/watch_turn.py", "pause_for_lost_access"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    ("packages/core/daimon/core/continuity/watch_turn.py", "require_watch_send"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    ("packages/core/daimon/core/direct_messages.py", "admit_cold_dm"): ProviderRule(
        "runtime", "raises", "current private conversation permission and agent choice"
    ),
    ("packages/core/daimon/core/direct_messages.py", "start_cold_dm"): ProviderRule(
        "runtime", "raises", "current private conversation permission and agent choice"
    ),
    ("packages/core/daimon/core/door_comparison.py", "require_current_permission"): ProviderRule(
        "unrelated", "raises", "current room or reader permission, independent of provider choice"
    ),
    ("packages/core/daimon/core/door_comparison.py", "require_room_reader"): ProviderRule(
        "unrelated", "raises", "current room or reader permission, independent of provider choice"
    ),
    ("packages/core/daimon/core/door_private.py", "private_reader_grant"): ProviderRule(
        "unrelated", "raises", "current room or reader permission, independent of provider choice"
    ),
    (
        "packages/core/daimon/core/headless_runner.py",
        "run_turn_impl._assemble_session",
    ): ProviderRule("runtime", "raises", "current turn or delivery state"),
    ("packages/core/daimon/core/turn/admission.py", "require_run_agent"): ProviderRule(
        "runtime", "raises", "current turn permission, session, or spend state"
    ),
    (
        "packages/core/daimon/core/turn/daily_model_cap.py",
        "CappedFlashAccounting.before_attempt",
    ): ProviderRule("runtime", "raises", "current usage and daily model allowance"),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "ProviderCeiling.check"): ProviderRule(
        "runtime", "raises", "current usage and daily model allowance"
    ),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "check_daily_model_cap"): ProviderRule(
        "runtime", "raises", "current usage and daily model allowance"
    ),
    ("packages/core/daimon/core/turn/openai_environment.py", "_create"): ProviderRule(
        "runtime", "raises", "current hosted environment preparation and provider response"
    ),
    ("packages/core/daimon/core/turn/openai_environment.py", "_pending"): ProviderRule(
        "runtime", "raises", "current hosted environment preparation and provider response"
    ),
    ("packages/core/daimon/core/turn/openai_environment.py", "_recorded_id"): ProviderRule(
        "runtime", "raises", "current hosted environment preparation and provider response"
    ),
    ("packages/core/daimon/core/turn/openai_environment.py", "_reread"): ProviderRule(
        "runtime", "raises", "current hosted environment preparation and provider response"
    ),
    ("packages/core/daimon/core/turn/openai_environment.py", "tenant_environment"): ProviderRule(
        "runtime", "raises", "current hosted environment preparation and provider response"
    ),
    ("packages/core/daimon/core/turn/output.py", "audience_output_check.check"): ProviderRule(
        "unrelated", "raises", "current output audience and room permission"
    ),
    (
        "packages/core/daimon/core/turn/output.py",
        "audience_output_check.check.check_space",
    ): ProviderRule("unrelated", "raises", "current output audience and room permission"),
    (
        "packages/core/daimon/core/turn/run.py",
        "run_prepared_turn_impl.persisted._fenced_wake_gate",
    ): ProviderRule("runtime", "raises", "current turn or delivery state"),
    ("packages/core/daimon/core/turn/unattended.py", "_note_private_tools"): ProviderRule(
        "runtime", "raises", "current unattended owner, session, or tool permission"
    ),
    ("packages/core/daimon/core/turn/unattended.py", "dm_session_authority"): ProviderRule(
        "runtime", "raises", "current unattended owner, session, or tool permission"
    ),
    ("packages/core/daimon/core/turn/unattended.py", "dm_session_authority.gate"): ProviderRule(
        "runtime", "raises", "current unattended owner, session, or tool permission"
    ),
    ("packages/core/daimon/core/turn/unattended.py", "gate_session_snapshot"): ProviderRule(
        "runtime", "raises", "current unattended owner, session, or tool permission"
    ),
    ("packages/core/daimon/core/turn/unattended.py", "native_owner_gate.gate"): ProviderRule(
        "runtime", "raises", "current unattended owner, session, or tool permission"
    ),
}

PROVIDER_RULES: dict[tuple[str, str], ProviderRule] = {
    **{(CORE + path, name): rule for (path, name), rule in _CORE_RULES.items()},
    **{(DRIVERS + path, name): rule for (path, name), rule in _DRIVER_RULES.items()},
    **{(PROFILES + path, name): rule for (path, name), rule in _PROFILE_RULES.items()},
    **_ADDED_RULES,
    **_EXTRA_RULES,
    **_SPECIAL_RULES,
}

_SITE_COUNTS = {
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_channel_timer.run_turn",
    ): (1, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed",
    ): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_continuation_turn_observed.watch_binding",
    ): (3, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_dm_timer.run_turn",
    ): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "DaimonBot._run_watch_report"): (
        2,
        0,
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "DaimonBot._run_watch_report.run_turn",
    ): (1, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn",
    ): (1, 1),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn_card.build.still_allowed",
    ): (2, 0),
    ("packages/adapters/discord/daimon/adapters/discord/connection_forms.py", "_presser"): (1, 1),
    ("packages/adapters/discord/daimon/adapters/discord/timer_delivery.py", "_deliver"): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "_deliver.after_turn",
    ): (1, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "deliver_dm_timer.still_open",
    ): (4, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/timer_delivery.py",
        "require_channel_timer_access",
    ): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_access.py",
        "require_watch_parent_access",
    ): (1, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_access.py",
        "require_watch_thread_access",
    ): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "_pause"): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "_watch_of"): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "deliver_dm_report"): (
        1,
        0,
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.guild_id",
    ): (2, 1),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.still_open",
    ): (2, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "open_report_thread"): (
        5,
        0,
    ),
    (
        "packages/adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_continuation_turn_observed",
    ): (2, 0),
    ("packages/adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._require_watch_owner"): (
        1,
        0,
    ),
    ("packages/adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._run_continuation"): (2, 0),
    (
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._run_turn_observed_guarded",
    ): (2, 1),
    ("packages/adapters/web/daimon/adapters/web/turns.py", "WebTurns._admitted"): (2, 2),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "WebWatchRunner.run"): (2, 0),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_owner"): (2, 0),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_report_chat"): (2, 0),
    ("packages/core/daimon/core/agent_chat_turns.py", "admit_agent_chat"): (1, 0),
    ("packages/core/daimon/core/channel_backend.py", "_kept_backend"): (2, 0),
    ("packages/core/daimon/core/channel_backend.py", "check_backend"): (3, 0),
    ("packages/core/daimon/core/channel_backend.py", "require_current_tariff"): (2, 0),
    (
        "packages/core/daimon/core/continuity/private_chats.py",
        "dispatch_private_continuations.run",
    ): (1, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "pause_for_lost_access"): (1, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "require_watch_send"): (3, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "validate_watch_snapshot"): (2, 0),
    ("packages/core/daimon/core/direct_messages.py", "admit_cold_dm"): (1, 0),
    ("packages/core/daimon/core/direct_messages.py", "start_cold_dm"): (1, 0),
    ("packages/core/daimon/core/door_comparison.py", "require_current_permission"): (1, 0),
    ("packages/core/daimon/core/door_comparison.py", "require_room_reader"): (2, 0),
    ("packages/core/daimon/core/door_private.py", "private_reader_grant"): (1, 0),
    ("packages/core/daimon/core/headless_runner.py", "run_turn_impl._assemble_session"): (1, 0),
    ("packages/core/daimon/core/model_hosts.py", "hold_model"): (1, 0),
    ("packages/core/daimon/core/mux_backend.py", "turn_backend"): (1, 0),
    ("packages/core/daimon/core/neutral_resources.py", "NeutralResourceHost.__init__"): (3, 0),
    (
        "packages/core/daimon/core/neutral_resources.py",
        "NeutralResourceHost._require_native_delete",
    ): (1, 0),
    ("packages/core/daimon/core/neutral_resources.py", "NeutralResourceHost.concrete"): (1, 0),
    ("packages/core/daimon/core/neutral_resources.py", "NeutralResourceHost.fork"): (1, 0),
    ("packages/core/daimon/core/neutral_resources.py", "NeutralResourceHost.retained"): (1, 0),
    ("packages/core/daimon/core/provider_routine.py", "admit_provider_routine"): (1, 0),
    ("packages/core/daimon/core/provider_routine.py", "require_routine_sandbox"): (1, 0),
    ("packages/core/daimon/core/provider_switch_rules.py", "require_private_job_provider"): (1, 0),
    ("packages/core/daimon/core/selfhosted_models.py", "load_turn_setup"): (3, 0),
    ("packages/core/daimon/core/shared_threads.py", "resolve_shared_thread"): (1, 0),
    ("packages/core/daimon/core/thread_models.py", "step_revision"): (1, 0),
    ("packages/core/daimon/core/thread_models.py", "step_selection"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "Admission.__post_init__"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates"): (12, 2),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.read_retained"): (3, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.resolve_preference"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.take_step_model"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.verify_origin"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_backend_refusal"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_refuse_managed_fallback"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_require_agent_action"): (2, 2),
    ("packages/core/daimon/core/turn/admission.py", "_require_backend_origin"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_tightened_hold"): (1, 1),
    ("packages/core/daimon/core/turn/admission.py", "reauthorize"): (4, 1),
    ("packages/core/daimon/core/turn/admission.py", "require_current_spend"): (2, 1),
    ("packages/core/daimon/core/turn/admission.py", "require_run_agent"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "require_tool_limits_hold"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "require_turn_start"): (1, 1),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "CappedFlashAccounting.before_attempt"): (
        1,
        0,
    ),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "ProviderCeiling.check"): (1, 0),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "check_daily_model_cap"): (2, 0),
    ("packages/core/daimon/core/turn/gemini.py", "GeminiTurnIO.__init__"): (1, 0),
    ("packages/core/daimon/core/turn/gemini.py", "GeminiTurnIO._interrupt"): (1, 0),
    ("packages/core/daimon/core/turn/gemini.py", "GeminiTurnIO.frame"): (2, 0),
    ("packages/core/daimon/core/turn/gemini.py", "GeminiTurnIO.send"): (2, 0),
    ("packages/core/daimon/core/turn/gemini.py", "_display_part"): (1, 0),
    ("packages/core/daimon/core/turn/gemini.py", "compose_gemini_backend"): (2, 0),
    ("packages/core/daimon/core/turn/gemini.py", "compose_gemini_codec"): (1, 0),
    ("packages/core/daimon/core/turn/gemini.py", "gemini_backend"): (5, 0),
    ("packages/core/daimon/core/turn/gemini_deployment.py", "GeminiPlan.deployment"): (4, 0),
    (
        "packages/core/daimon/core/turn/gemini_deployment.py",
        "GeminiPlan.read_counterpart.verify_native",
    ): (3, 0),
    ("packages/core/daimon/core/turn/gemini_deployment.py", "build_gemini_runtime"): (4, 0),
    ("packages/core/daimon/core/turn/gemini_deployment.py", "build_gemini_runtime.read"): (1, 0),
    ("packages/core/daimon/core/turn/gemini_deployment.py", "build_gemini_runtime.transport"): (
        1,
        0,
    ),
    (
        "packages/core/daimon/core/turn/gemini_deployment.py",
        "build_gemini_runtime.verify_storage",
    ): (2, 0),
    ("packages/core/daimon/core/turn/gemini_deployment.py", "load_gemini_deployment"): (3, 0),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "_prepare_gemini_turn"): (10, 0),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "old_gemini_session"): (1, 0),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "prepare_gemini_turn"): (2, 0),
    ("packages/core/daimon/core/turn/gemini_state.py", "_FlashAccounting.before_attempt"): (2, 0),
    ("packages/core/daimon/core/turn/hosted_codec.py", "_origin_input"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_codec.py", "_text_content"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_codec.py", "confirmation_display_id"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_codec.py", "display_event"): (3, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "HostedTurnIO.archive"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "HostedTurnIO.interrupt"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "HostedTurnIO.send"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "SelfHostedTurnIO._expected_turn"): (1, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "SelfHostedTurnIO._resolve_inputs"): (2, 0),
    ("packages/core/daimon/core/turn/hosted_io.py", "_inputs"): (10, 0),
    ("packages/core/daimon/core/turn/io.py", "MuxTurnIO.replay.walk"): (1, 0),
    ("packages/core/daimon/core/turn/io.py", "_MuxStream.__anext__"): (1, 0),
    ("packages/core/daimon/core/turn/io.py", "_content"): (2, 0),
    ("packages/core/daimon/core/turn/io.py", "neutral_inputs"): (1, 0),
    ("packages/core/daimon/core/turn/io.py", "turn_io"): (1, 0),
    ("packages/core/daimon/core/turn/openai_deployment.py", "OpenAIDeployment.read_counterpart"): (
        1,
        0,
    ),
    (
        "packages/core/daimon/core/turn/openai_deployment.py",
        "OpenAIDeployment.verify_environment",
    ): (2, 0),
    ("packages/core/daimon/core/turn/openai_deployment.py", "_manifest_deployment"): (1, 0),
    ("packages/core/daimon/core/turn/openai_deployment.py", "build_openai_runtime"): (2, 0),
    (
        "packages/core/daimon/core/turn/openai_deployment.py",
        "build_openai_runtime.materialize_root",
    ): (2, 0),
    ("packages/core/daimon/core/turn/openai_deployment.py", "build_openai_runtime.plan"): (6, 0),
    ("packages/core/daimon/core/turn/openai_deployment.py", "build_openai_runtime.transport"): (
        1,
        0,
    ),
    ("packages/core/daimon/core/turn/openai_deployment.py", "load_deployment"): (2, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_create"): (2, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_pending"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_recorded_id"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_reread"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "tenant_environment"): (2, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_check_spec"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_create"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_prepare_with_runtime"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "prepare_openai"): (2, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "runtime_for"): (3, 0),
    ("packages/core/daimon/core/turn/output.py", "OutputAuthorization.check"): (1, 0),
    ("packages/core/daimon/core/turn/output.py", "_again"): (2, 1),
    ("packages/core/daimon/core/turn/output.py", "audience_output_check.check"): (2, 0),
    ("packages/core/daimon/core/turn/output.py", "audience_output_check.check.check_space"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "_shared_thread"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "bind_session"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "bind_session_impl"): (2, 0),
    ("packages/core/daimon/core/turn/prepare.py", "create_ma_session"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "stamp_session_seal"): (1, 0),
    ("packages/core/daimon/core/turn/provider_actions.py", "BoundProviderActions.request"): (2, 0),
    ("packages/core/daimon/core/turn/provider_gate.py", "GateHold.enter"): (2, 0),
    ("packages/core/daimon/core/turn/run.py", "run_prepared_turn_impl"): (2, 0),
    ("packages/core/daimon/core/turn/run.py", "run_prepared_turn_impl.persisted"): (3, 0),
    (
        "packages/core/daimon/core/turn/run.py",
        "run_prepared_turn_impl.persisted._fenced_wake_gate",
    ): (1, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "_configured_rows"): (1, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "materialize_root_counterpart"): (2, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "prepare_source"): (6, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "preview_source_drops"): (5, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "read_counterpart"): (4, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "read_preparation_counterpart"): (10, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "root_counterpart_catalog_id"): (1, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "runtime_row"): (4, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "select_runtime_manifest"): (2, 0),
    ("packages/core/daimon/core/turn/runtime_manifest.py", "validate_counterpart_request"): (5, 0),
    ("packages/core/daimon/core/turn/runtimes.py", "authorized_channel_deployments"): (1, 0),
    ("packages/core/daimon/core/turn/runtimes.py", "build_channel_runtime"): (2, 0),
    ("packages/core/daimon/core/turn/runtimes.py", "require_shared_agent_thread"): (1, 0),
    ("packages/core/daimon/core/turn/selfhosted_deployment.py", "build_selfhosted_runtime"): (4, 0),
    (
        "packages/core/daimon/core/turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.ConfiguredTransport.request",
    ): (6, 0),
    (
        "packages/core/daimon/core/turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.abilities",
    ): (1, 0),
    (
        "packages/core/daimon/core/turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.counterpart",
    ): (1, 0),
    (
        "packages/core/daimon/core/turn/selfhosted_deployment.py",
        "build_selfhosted_runtime.mint_reply_credential",
    ): (1, 0),
    ("packages/core/daimon/core/turn/selfhosted_deployment.py", "build_selfhosted_runtime.plan"): (
        5,
        0,
    ),
    ("packages/core/daimon/core/turn/selfhosted_deployment.py", "reading_runtime"): (1, 0),
    ("packages/core/daimon/core/turn/selfhosted_deployment.py", "reading_runtime.no_plan"): (1, 0),
    ("packages/core/daimon/core/turn/selfhosted_host.py", "_prepare_selfhosted"): (4, 0),
    ("packages/core/daimon/core/turn/selfhosted_host.py", "prepare_selfhosted"): (2, 0),
    ("packages/core/daimon/core/turn/selfhosted_host.py", "runtime_for"): (2, 0),
    ("packages/core/daimon/core/turn/selfhosted_records.py", "resolve_records"): (2, 0),
    ("packages/core/daimon/core/turn/template_mcp.py", "consented_catalogue"): (3, 0),
    ("packages/core/daimon/core/turn/unattended.py", "_note_private_tools"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "dm_session_authority"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "dm_session_authority.gate"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "gate_session_snapshot"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "native_owner_gate.gate"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "owner_principal_check.check"): (1, 1),
    ("packages/core/daimon/core/turn/unattended.py", "require_explicit_execution"): (1, 0),
    ("packages/core/daimon/core/turn/unattended.py", "require_native_unattended_capabilities"): (
        3,
        0,
    ),
    ("packages/core/daimon/core/turn/unattended.py", "require_unattended_work"): (1, 0),
    ("packages/core/daimon/core/turn/unattended_capabilities.py", "_refuse"): (1, 0),
    ("packages/mux/mux/contracts/admission.py", "admit"): (1, 0),
    ("packages/mux/mux/contracts/profile.py", "Profile.offered_extension"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/__init__.py", "AnthropicManagedAgents.extension"): (2, 0),
    ("packages/mux/mux/drivers/anthropic/__init__.py", "_required"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/actions.py", "_content"): (2, 0),
    ("packages/mux/mux/drivers/anthropic/actions.py", "_system_message"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/actions.py", "translate_inputs"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/agents.py", "AnthropicAgents.delete"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/agents.py", "AnthropicAgents.list"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/agents.py", "AnthropicAgents.list_versions"): (
        1,
        0,
    ),
    ("packages/mux/mux/drivers/anthropic/resources/artifacts.py", "AnthropicArtifacts.list"): (
        1,
        0,
    ),
    (
        "packages/mux/mux/drivers/anthropic/resources/environments.py",
        "AnthropicEnvironments.list",
    ): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/environments.py", "_self_hosted"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/environments.py", "environment_payload"): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/memory_stores.py",
        "AnthropicMemoryStores.list",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/memory_stores.py",
        "AnthropicMemoryStores.memories",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/memory_stores.py",
        "AnthropicMemoryStores.write",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/platform_export.py",
        "AnthropicPlatformExport.export",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/platform_export.py",
        "AnthropicPlatformExport.skills_page",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.add",
    ): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/resources/sessions_admin.py",
        "AnthropicSessionAdmin.add_file",
    ): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/skills.py", "AnthropicSkillVersions.versions"): (
        1,
        0,
    ),
    ("packages/mux/mux/drivers/anthropic/resources/skills.py", "AnthropicSkills.list"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/vaults.py", "AnthropicVaults.list"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/resources/vaults.py", "AnthropicVaults.put"): (1, 0),
    (
        "packages/mux/mux/drivers/anthropic/sessions_lifecycle.py",
        "AnthropicSessions._create_request",
    ): (2, 0),
    (
        "packages/mux/mux/drivers/anthropic/sessions_lifecycle.py",
        "AnthropicSessions.apply_update",
    ): (1, 0),
    ("packages/mux/mux/drivers/anthropic/sessions_lifecycle.py", "AnthropicSessions.archive"): (
        1,
        0,
    ),
    (
        "packages/mux/mux/drivers/anthropic/sessions_lifecycle.py",
        "AnthropicSessions.begin_create",
    ): (1, 0),
    ("packages/mux/mux/drivers/anthropic/sessions_lifecycle.py", "AnthropicSessions.delete"): (
        1,
        0,
    ),
    ("packages/mux/mux/drivers/anthropic/sessions_lifecycle.py", "AnthropicSessions.export"): (
        1,
        0,
    ),
    ("packages/mux/mux/drivers/anthropic/sessions_lifecycle.py", "AnthropicSessions.restore"): (
        1,
        0,
    ),
    ("packages/mux/mux/drivers/anthropic/turn.py", "AnthropicEvents.open_stream"): (1, 0),
    ("packages/mux/mux/drivers/anthropic/turn.py", "AnthropicEvents.send"): (1, 0),
    ("packages/mux/mux/drivers/gemini/__init__.py", "GeminiManagedAgents.__init__"): (2, 0),
    ("packages/mux/mux/drivers/gemini/__init__.py", "GeminiManagedAgents.extension"): (1, 0),
    ("packages/mux/mux/drivers/gemini/__init__.py", "GeminiManagedAgents.models"): (1, 0),
    ("packages/mux/mux/drivers/gemini/bundles.py", "inline_files"): (2, 0),
    ("packages/mux/mux/drivers/gemini/bundles.py", "skill_sources"): (1, 0),
    ("packages/mux/mux/drivers/gemini/bundles.py", "text_bytes"): (1, 0),
    ("packages/mux/mux/drivers/gemini/bundles.py", "validate_bundle"): (1, 0),
    ("packages/mux/mux/drivers/gemini/bundles.py", "validate_targets"): (1, 0),
    ("packages/mux/mux/drivers/gemini/core.py", "refuse"): (1, 0),
    ("packages/mux/mux/drivers/gemini/flash.py", "FlashTransport._environments"): (1, 0),
    ("packages/mux/mux/drivers/gemini/mcp_auth.py", "refuse"): (1, 0),
    ("packages/mux/mux/drivers/openai/__init__.py", "OpenAIDriver._required"): (1, 0),
    ("packages/mux/mux/drivers/openai/__init__.py", "OpenAIDriver.extension"): (2, 0),
    ("packages/mux/mux/drivers/openai/_common.py", "Context.unsupported"): (1, 0),
    ("packages/mux/mux/drivers/openai/actions.py", "content"): (1, 0),
    ("packages/mux/mux/drivers/openai/actions.py", "translate"): (5, 0),
    ("packages/mux/mux/drivers/selfhosted/__init__.py", "SelfHostedDriver.extension"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/__init__.py", "SelfHostedDriver.skills"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/context.py", "Context.unsupported"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/events.py", "agent_tool_policy"): (5, 0),
    ("packages/mux/mux/drivers/selfhosted/events.py", "refusal"): (1, 0),
}

# Counts are copied into each function row; mixed rows keep their labelled entries.
PROVIDER_RULES = {
    key: replace(
        rule, site_groups=(SiteGroup("all sites", rule.classification, *_SITE_COUNTS[key]),)
    )
    if key in _SITE_COUNTS and not rule.site_groups
    else rule
    for key, rule in PROVIDER_RULES.items()
}


def _named_functions(tree: ast.AST) -> list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]]:
    found: list[tuple[str, ast.FunctionDef | ast.AsyncFunctionDef]] = []

    def visit(node: ast.AST, parents: tuple[str, ...] = ()) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.ClassDef):
                visit(child, (*parents, child.name))
            elif isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                found.append((".".join((*parents, child.name)), child))
                visit(child, (*parents, child.name))
            else:
                visit(child, parents)

    visit(tree)
    return found


@dataclass(frozen=True)
class RefusalSite:
    path: str
    function: str
    exception: str
    reason: str | None
    nonliteral: bool
    raised: bool
    returned: bool


@dataclass(frozen=True)
class RuleCall:
    path: str
    function: str
    name: str
    expression: str
    returned: bool
    call: ast.Call


def _provider_questions(node: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    returns_bool = (isinstance(node.returns, ast.Name) and node.returns.id == "bool") or (
        isinstance(node.returns, ast.Constant) and node.returns.value == "bool"
    )
    if not returns_bool:
        return False
    arguments = (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
    return any(
        arg.arg in {"profile", "profile_id", "provider", "backend"}
        or (
            arg.annotation is not None
            and re.search(r"\b(?:Provider|Profile)\b", ast.unparse(arg.annotation)) is not None
        )
        for arg in arguments
    )


def _refusal_call(call: ast.Call) -> tuple[str, str | None, bool] | None:
    name = (
        call.func.id
        if isinstance(call.func, ast.Name)
        else call.func.attr
        if isinstance(call.func, ast.Attribute)
        else None
    )
    if name not in {"AdmissionDenied", "BackendUnsupported", "UnsupportedCapability"}:
        return None
    if name != "AdmissionDenied":
        return name, None, False
    reason = next((kw.value for kw in call.keywords if kw.arg == "reason"), None)
    if reason is None and call.args:
        reason = call.args[0]
    if reason is None:
        return None
    if isinstance(reason, ast.Constant):
        return name, str(reason.value), False
    return name, ast.unparse(reason), True


def _driver_package(path: str) -> str | None:
    match = re.search(r"^packages/mux/mux/drivers/([^/]+)/", path)
    return match.group(1) if match else None


REFUSAL_CLASSES = frozenset({"AdmissionDenied", "BackendUnsupported", "UnsupportedCapability"})


@dataclass(frozen=True)
class FormUse:
    path: str
    function: str
    name: str
    form: str
    line: int


@dataclass
class ClosedScan:
    candidates: dict[tuple[str, str], set[str]]
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef]
    sites: list[RefusalSite]
    other_forms: Counter[tuple[str, str, str, str]]
    builders: set[tuple[str, str]]
    driver_builder_calls: int
    calls: list[RuleCall]
    fixed_violations: list[FormUse]


def _tree_locations(
    path: str,
    tree: ast.AST,
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef],
    candidates: dict[tuple[str, str], set[str]],
) -> tuple[dict[ast.AST, ast.AST], dict[ast.AST, str]]:
    parents: dict[ast.AST, ast.AST] = {}
    scopes: dict[ast.AST, str] = {}
    names: list[str] = []

    def locate(node: ast.AST, parent: ast.AST | None = None) -> None:
        if parent is not None:
            parents[node] = parent
        entered = isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))
        if entered:
            names.append(node.name)
        scopes[node] = ".".join(names)
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            key = path, scopes[node]
            functions[key] = node
            if _provider_questions(node):
                candidates.setdefault(key, set()).add("question")
        for child in ast.iter_child_nodes(node):
            locate(child, node)
        if entered:
            names.pop()

    locate(tree)
    return parents, scopes


def _closed_scan(root: Path = ROOT) -> ClosedScan:
    """Classify references by spelling. Unknown uses fail the contract below."""
    trees: list[tuple[str, ast.AST, dict[ast.AST, ast.AST], dict[ast.AST, str], set[ast.AST]]] = []
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef] = {}
    candidates: dict[tuple[str, str], set[str]] = {}
    for source in _production_python(root):
        path = source.relative_to(root).as_posix()
        tree = ast.parse(source.read_text())
        parents, scopes = _tree_locations(path, tree, functions, candidates)
        exempt: set[ast.AST] = set()
        for node in ast.walk(tree):
            annotation: ast.AST | None = None
            if isinstance(node, ast.arg):
                annotation = node.annotation
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                annotation = node.returns
            elif isinstance(node, ast.AnnAssign):
                annotation = node.annotation
            elif isinstance(node, ast.ExceptHandler):
                annotation = node.type
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id == "isinstance"
                and len(node.args) > 1
            ):
                annotation = node.args[1]
            if annotation is not None:
                exempt.update(ast.walk(annotation))
        trees.append((path, tree, parents, scopes, exempt))

    for key in SWITCH_EXPORTS:
        if key in functions:
            candidates.setdefault(key, set()).add("export")
    for key in {
        (CORE + "routine_sandbox.py", "provider_pin_matches_provider"),
        (CORE + "turn/runtime_manifest.py", "configuration_matches"),
        (PROFILES + "__init__.py", "runnable_selection"),
    }:
        if key in functions:
            candidates.setdefault(key, set()).add("named question")

    # A returned construction starts the builder set. A direct returned builder
    # call grows it until no more names appear. Existing assigned returns are
    # explicit exceptions below, never inferred from an arbitrary reference.
    calls = [
        (path, node, parents, scopes)
        for path, tree, parents, scopes, _ in trees
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    ]
    builders: set[tuple[str, str]] = set()
    for path, call, parents, scopes in calls:
        name = _last_identifier(call.func)
        parent = parents.get(call)
        if name in REFUSAL_CLASSES and isinstance(parent, ast.Return) and parent.value is call:
            builders.add((path, scopes[call]))
    builders.update(_ASSIGNED_RETURN_BUILDERS & functions.keys())
    while True:
        names = {name.rsplit(".", 1)[-1] for _, name in builders}
        added = {
            (path, scopes[call])
            for path, call, parents, scopes in calls
            if _last_identifier(call.func) in names
            and isinstance(parent := parents.get(call), ast.Return)
            and parent.value is call
        } - builders
        if not added:
            break
        builders.update(added)

    builder_names = {name.rsplit(".", 1)[-1] for _, name in builders}
    driver_names = {
        name.rsplit(".", 1)[-1] for path, name in builders if _driver_package(path) is not None
    }
    driver_packages = {
        name: {
            _driver_package(path)
            for path, function in builders
            if function.endswith(name) and _driver_package(path)
        }
        for name in driver_names
    }
    interesting = REFUSAL_CLASSES | builder_names
    sites: list[RefusalSite] = []
    forms: Counter[tuple[str, str, str, str]] = Counter()
    driver_calls = 0
    for path, tree, parents, scopes, exempt in trees:
        for node in ast.walk(tree):
            if isinstance(node, ast.alias):
                name = node.name.rsplit(".", 1)[-1]
                if name in interesting and node.asname not in {None, name}:
                    forms[path, scopes[node], name, "alias"] += 1
                continue
            if not isinstance(node, (ast.Name, ast.Attribute)):
                continue
            name = _last_identifier(node)
            if name not in interesting or node in exempt:
                continue
            function = scopes[node]
            parent = parents.get(node)
            if isinstance(parent, ast.Call) and parent.func is node:
                outer = parents.get(parent)
                direct_raise = isinstance(outer, ast.Raise) and outer.exc is parent
                direct_return = isinstance(outer, ast.Return) and outer.value is parent
                if name in REFUSAL_CLASSES:
                    refusal = _refusal_call(parent)
                    reason = refusal[1] if refusal is not None else None
                    nonliteral = refusal[2] if refusal is not None else False
                    sites.append(
                        RefusalSite(
                            path, function, name, reason, nonliteral, direct_raise, direct_return
                        )
                    )
                    candidates.setdefault((path, function), set()).add("refusal")
                if name in driver_names and _driver_package(path) in driver_packages[name]:
                    driver_calls += 1
                    continue
                if name in driver_names:
                    forms[path, function, name, "driver builder outside package"] += 1
                    continue
                if direct_raise or direct_return:
                    if name not in REFUSAL_CLASSES:
                        sites.append(
                            RefusalSite(
                                path, function, name, None, False, direct_raise, direct_return
                            )
                        )
                        candidates.setdefault((path, function), set()).add("refusal")
                else:
                    forms[path, function, name, "indirect call"] += 1
            else:
                forms[path, function, name, type(parent).__name__ if parent else "module"] += 1
    fixed_names = {
        name.rsplit(".", 1)[-1] for (_, name), row in PROVIDER_RULES.items() if row.fixed_calls
    }
    recorded_calls = [
        RuleCall(
            path,
            scopes[call],
            _last_identifier(call.func) or "",
            ast.unparse(call.func),
            isinstance(parents.get(call), ast.Return),
            call,
        )
        for path, call, parents, scopes in calls
    ]
    fixed_violations = [
        FormUse(call.path, call.function, call.name, "qualified fixed call", call.call.lineno)
        for call in recorded_calls
        if call.name in fixed_names and not isinstance(call.call.func, ast.Name)
    ]
    for path, tree, _, scopes, _ in trees:
        for node in ast.walk(tree):
            if isinstance(node, ast.alias) and node.name in fixed_names and node.asname:
                fixed_violations.append(
                    FormUse(path, scopes[node], node.name, "aliased fixed import", node.lineno)
                )
    return ClosedScan(
        candidates,
        functions,
        sites,
        forms,
        builders,
        driver_calls,
        recorded_calls,
        fixed_violations,
    )


def _last_identifier(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


# Existing assigned-then-return builders. The reference forms themselves are
# recorded with file, function, form, count, and reason in _KNOWN_OTHER_FORMS.
_ASSIGNED_RETURN_BUILDERS = {(CORE + "turn/output.py", "_again")}


_KNOWN_OTHER_FORMS_TEXT = """\
apps/harness/src/daimon_harness/completions.py|read_answer|refusal|BoolOp|2|same name, other thing
apps/harness/src/daimon_harness/completions.py|read_answer|refusal|Tuple|2|same name, other thing
apps/harness/src/daimon_harness/relay.py|ModelRelay.relay|refusal|Assign|1|same name, other thing
apps/harness/src/daimon_harness/relay.py|ModelRelay.relay|refusal|For|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/agent_chat.py|create_conversation|refusal|driver builder outside package|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/config.py|_refuse_breaking_home|refusal|Assign|2|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/config.py|_refuse_breaking_home|refusal|Call|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/config.py|_refuse_breaking_home|refusal|Compare|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/mcp_erasure.py|register_erasure_commands.identity_erasure_pending_command|_pending|indirect call|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/mcp_registration.py|_load_deployment_settings|refusal|FormattedValue|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/mcp_registration.py|_load_deployment_settings|refusal|NamedExpr|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/mcp_registration.py|read_reviewed|refusal|Call|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/mcp_registration.py|read_reviewed|refusal|NamedExpr|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/skills.py|add_skill.recheck|refusal|Assign|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/skills.py|add_skill.recheck|refusal|Compare|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/skills.py|add_skill.recheck|refusal|FormattedValue|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/spaces.py|spaces_apply|refusal|Assign|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/spaces.py|spaces_apply|refusal|Compare|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/commands/spaces.py|spaces_apply|refusal|FormattedValue|1|same name, other thing
packages/adapters/cli/daimon/adapters/cli/run/chat.py|run_conversation|refusal|driver builder outside package|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/admission_events.py|AdmissionInvalidations.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/admission_events.py|AdmissionInvalidations._run|_pending|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/admission_events.py|AdmissionInvalidations.invalidate|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/admission_events.py|AdmissionInvalidations.invalidate|_pending|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|AddSkillModal.on_submit|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|AddSkillModal.on_submit|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|AddSkillModal.on_submit|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|SkillPreviewView._on_add|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|SkillPreviewView._on_add.recheck|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|SkillPreviewView._on_add.recheck|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|SkillPreviewView._on_add.recheck|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|_AddRefused.__init__|refusal|Assign|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/add_skill.py|_AddRefused.__init__|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView.__init__|refusal|Assign|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView.__init__|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView.__init__|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._details_view|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_add_skill|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_add_skill|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_add_skill|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_host_select|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_host_select|refusal|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_host_select|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._on_host_select|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/details_view.py|DetailsView._refusal_container|refusal|Attribute|3|same name, other thing
packages/adapters/discord/daimon/adapters/discord/agent_setup/github_requests.py|handle_request_card|refusal|driver builder outside package|5|same name, other thing
packages/adapters/discord/daimon/adapters/discord/audience_shadow.py|ShadowFold.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/audience_shadow.py|ShadowFold._drain|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/audience_shadow.py|ShadowFold.published|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|DaimonBot.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|DaimonBot._archive_when_idle|_pending|Attribute|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|DaimonBot._participation_fire|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|DaimonBot._release_and_clear|_pending|Attribute|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|DaimonBot._thread_queue|_pending|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|end_card_refused_by_the_room|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|end_card_refused_by_the_room|refusal|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|end_card_refused_by_the_room|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|end_card_refused_by_the_room|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|end_card_refused_by_the_room|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|stopped_for_outsiders|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|stopped_for_outsiders|refusal|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|stopped_for_outsiders|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/bot.py|stopped_for_outsiders|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._access|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._access|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._access|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer|_pending|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer.choose|_pending|Attribute|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer.choose|_pending|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer.expire|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer.expire|_pending|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._offer.tell_failure|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._open_pick|_pending|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._turn|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._turn|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog._turn|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|DirectMessageCog.cog_unload|_pending|Attribute|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|_PendingSelection|refusal|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|_PendingSelection.drop_notice|refusal|FormattedValue|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py|_PendingSelection.drop_notice|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|ShareSecretCog.share_secret|refusal|Assign|3|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|ShareSecretCog.share_secret|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|ShareSecretCog.share_secret|refusal|NamedExpr|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|confirm|refusal|Assign|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|confirm|refusal|BoolOp|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|confirm|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|confirm|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|reveal|refusal|Assign|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|reveal|refusal|BoolOp|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|reveal|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|reveal|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|share|refusal|NamedExpr|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/share_secret.py|share|refusal|Tuple|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/workflows.py|WorkflowsCog.workflows|refusal|BoolOp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/commands/workflows.py|WorkflowsCog.workflows|refusal|Tuple|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/confirm_click.py|_ClickAdapter.create_interaction_response|_post|indirect call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/confirm_click.py|_ClickAdapter.execute_webhook|_post|indirect call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/confirm_click.py|start_confirm_click_server|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/confirm_click.py|start_confirm_click_server|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/confirm_click.py|start_confirm_click_server|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/credential_modals.py|RepoBindModal.on_submit|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/credential_modals.py|SkillRepoModal.on_submit|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/credential_origin.py|refuse_if_pinned_elsewhere|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/credential_origin.py|refuse_if_pinned_elsewhere|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/credential_origin.py|refuse_if_pinned_elsewhere|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/file_edit_card.py|FileEditCards._run|_post|indirect call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/github_connect_button.py|GitHubConnectButton._reveal|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/github_connect_button.py|GitHubConnectButton._reveal|refusal|Call|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/github_connect_button.py|GitHubConnectButton._reveal|refusal|Compare|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/github_connect_button.py|_ClickerCheck|refusal|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/lifecycle.py|DiscordTurnLifecycle._edit_progress|refusal|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/lifecycle.py|DiscordTurnLifecycle.on_render|refusal|Attribute|3|same name, other thing
packages/adapters/discord/daimon/adapters/discord/posted_controls/edit.py|edit_posted_card|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/private_answer.py|press_private_answer|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/private_answer.py|press_private_answer|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/private_answer.py|press_private_answer|refusal|Subscript|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/private_answer.py|press_private_answer|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/provider_actions.py|ProviderActionView.settle|refusal|Assign|4|same name, other thing
packages/adapters/discord/daimon/adapters/discord/provider_actions.py|ProviderActionView.settle|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/provider_actions.py|ProviderActionView.settle|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals._show_notice|refusal|Compare|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals._show_notice|refusal|IfExp|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer|refusal|AnnAssign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer|refusal|Assign|5|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer.recheck_before_send|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer.show_current|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer.show_current|refusal|Return|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|RoomWriteApprovals.wait_for_answer.show_current.show_settlement|refusal|keyword|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/room_write_approval.py|_confirmed_refusal|refusal|Return|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster|_post|Return|1|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster._dm_fallback|creator_still_cleared|indirect call|1|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster._post|creator_still_cleared|indirect call|4|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster._post|refusal|driver builder outside package|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster._post.fallback_guard|creator_still_cleared|indirect call|1|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster.attach.may_post|creator_still_cleared|indirect call|1|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/routine_delivery.py|make_discord_poster.creator_still_cleared|refusal|driver builder outside package|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_DestinationPicker.callback|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_DestinationPicker.callback|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_DestinationPicker.callback|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_MoveButton.callback|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_MoveButton.callback|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_MoveButton.callback|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_PauseButton.callback|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_PauseButton.callback|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/routines_panel/panel.py|_PauseButton.callback|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._on_always|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._on_always|refusal|NamedExpr|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._settle|refusal|Assign|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._settle|refusal|Attribute|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._settle|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView._settle|refusal|Compare|2|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView.authorize|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView.authorize|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|_ConfirmationView.authorize|refusal|Return|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|discord_confirmation_hook._qa_auto_approve|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|discord_confirmation_hook._qa_auto_approve|refusal|Compare|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/tool_confirmation.py|discord_confirmation_hook._qa_auto_approve|refusal|FormattedValue|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/watch_delivery.py|deliver_dm_report|_pause|indirect call|1|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/watch_delivery.py|deliver_dm_report.guild_id|_pause|indirect call|2|existing indirect builder use
packages/adapters/discord/daimon/adapters/discord/workflow_cards.py|_open|refusal|Assign|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/workflow_cards.py|_open|refusal|Call|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/workflow_cards.py|_open|refusal|If|1|same name, other thing
packages/adapters/discord/daimon/adapters/discord/workflow_delivery.py|make_discord_workflow_poster|_post|Return|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/auth/verifier.py|DaimonJWTVerifier._verify|refusal|Assign|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/auth/verifier.py|DaimonJWTVerifier._verify|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/auth/verifier.py|DaimonJWTVerifier._verify|refusal|Compare|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/auth/verifier.py|DaimonJWTVerifier._verify|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connection_tools.py|Connection|refusal|AnnAssign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connection_tools.py|Connection._require|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connector_relay.py|ConnectorRelay._handle_message|refusal|Assign|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connector_relay.py|ConnectorRelay._handle_message|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connector_relay.py|ConnectorRelay._handle_message|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connector_relay.py|ConnectorRelay.answer|unsupported|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/connector_relay.py|ConnectorRelay.answer|unsupported|Return|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.handle_door_request|refusal|Attribute|8|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.list_for_session|refusal|Assign|3|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.list_for_session|refusal|BoolOp|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.list_for_session|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.list_for_session|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/door_relay.py|build_door_handler.list_for_session|refusal|Tuple|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/github_router.py|_audit|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/github_router.py|_audit|refusal|Attribute|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/github_router.py|_audit|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/github_router.py|_audit|refusal|IfExp|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/github_router.py|_error|refusal|Attribute|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|CapabilityGateMiddleware._off_here|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|CapabilityGateMiddleware._off_here|refusal|comprehension|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|CapabilityGateMiddleware.on_call_tool|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|CapabilityGateMiddleware.on_call_tool|refusal|Subscript|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|_after_company_data|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|_after_company_data|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|_after_company_data|refusal|IfExp|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|capability_refusal|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|capability_refusal|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/capability_gate.py|capability_refusal|refusal|Subscript|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/host_call_gate.py|HostCallGate.ask|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/host_call_gate.py|HostCallGate.ask|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py|IdentityMiddleware._resolve_held|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py|IdentityMiddleware._resolve_held|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py|IdentityMiddleware._resolve_held|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/oauth_mcp.py|build_oauth_mcp_routes._draw|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/oauth_mcp.py|build_oauth_mcp_routes._settle|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/oauth_mcp.py|build_oauth_mcp_routes._settle|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/personal_decision.py|_admit|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/personal_decision.py|_admit|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/search_transform.py|AgentChatAwareBM25SearchTransform._make_call_tool.call_tool|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/search_transform.py|AgentChatAwareBM25SearchTransform._make_call_tool.call_tool|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/server.py|create_mcp_app|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py|_answer.decide|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py|_answer.decide|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py|resume_paused|_pause|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py|turn_status|_pause|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|_raise_refusal|refusal|Compare|4|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_agent_creatable|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_agent_creatable|refusal|Compare|3|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_channel_writable|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_channel_writable|refusal|Attribute|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_dm_recipient_allowed|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_dm_recipient_allowed|refusal|Attribute|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_identity_changeable|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_identity_changeable|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_publishable|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_publishable|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_channel_policy.py|require_publishable|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_rule_view.py|refuse|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/_rule_view.py|refuse|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_archive_agent_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_archive_agent_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_archive_agent_impl|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_reject_unknown_model|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_reject_unknown_model|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_reject_unknown_model|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_require_agent_editor|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_require_agent_editor|refusal|Compare|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_start_on_backend|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_start_on_backend|refusal|Attribute|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_update_agent_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_update_agent_impl|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/agents.py|_update_agent_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/artifacts.py|_check_sources|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/artifacts.py|_check_sources|refusal|Raise|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/artifacts.py|publish_impl|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/artifacts.py|publish_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connection_forms.py|add_connection_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connection_forms.py|set_connection_key_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connection_forms.py|set_connection_key_impl|refusal|Attribute|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connection_forms.py|set_connection_key_impl|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connection_forms.py|sign_in_to_connection_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connections.py|list_agent_shares_impl|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connections.py|list_connection_calls_impl|refusal|Attribute|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/connections.py|list_connection_calls_impl|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_credential_button.py|edit_card_state|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_visibility.py|_check_create_thread_permission|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_visibility.py|_check_create_thread_permission|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_visibility.py|_check_send_permission|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/discord/_visibility.py|_check_send_permission|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/environments.py|_archive_environment_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/environments.py|_archive_environment_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/environments.py|_archive_environment_impl|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/environments.py|_reject_managed_environment|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/operator_token_renew.py|_renew|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/operator_token_renew.py|_renew|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/operator_token_renew.py|_renew|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/own_tidy.py|_refuse_part|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/own_tidy.py|_refuse_part|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/own_tidy.py|_refuse_part|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/promo_codes.py|RedeemPromoCodeResult|refusal|AnnAssign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/promo_issuing.py|_create_promo_code_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/promo_issuing.py|_create_promo_code_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/promo_issuing.py|_create_promo_code_impl|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/publish.py|publish_for|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/publish.py|publish_for|refusal|NamedExpr|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/schedules.py|_part_off|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/schedules.py|_part_off|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/schedules.py|_part_off|refusal|Tuple|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/scope_settings.py|_change_setting_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/scope_settings.py|_change_setting_impl|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/scope_settings.py|_change_setting_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/secret_shares.py|share_secret_with_impl|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/secret_shares.py|share_secret_with_impl|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/secret_shares.py|share_secret_with_impl|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/self_edit.py|_require_member_may_remove|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/self_edit.py|_require_member_may_remove|refusal|Raise|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/setup_target.py|require_unsealed_agent|refusal|Assign|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/setup_target.py|require_unsealed_agent|refusal|Compare|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/setup_target.py|require_unsealed_agent|refusal|FormattedValue|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/slack/_credential_button.py|edit_card_state_for_tenant|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/task_continuity.py|_hand_off_task_impl|refusal|Attribute|2|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/task_continuity.py|_hand_off_task_impl|refusal|Call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/task_continuity.py|_refusal_text|refusal|Attribute|12|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/task_continuity.py|_refusal_text|refusal|Call|3|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/teams/_read.py|_teams_list_threads_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/teams/_read.py|_teams_read_channel_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/teams/_send.py|edit_teams_card_state|refusal|keyword|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/workflows.py|_decide_publish_request_impl|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/workflows.py|_post_draft|_post|indirect call|1|same name, other thing
packages/adapters/mcp/daimon/adapters/mcp/tools/workflows.py|_run_workflow_impl|_post|indirect call|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_policy.py|refuse_unless_pin_allows|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_policy.py|refuse_unless_pin_allows|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_policy.py|refuse_unless_pin_allows|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_dispatch_panel_action|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_dispatch_panel_action|refusal|keyword|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_model_action|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_model_action|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_model_action|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/actions.py|_model_action.refuse|refusal|Attribute|3|same name, other thing
packages/adapters/slack/daimon/adapters/slack/agent_setup/github_requests.py|handle_action|refusal|driver builder outside package|5|same name, other thing
packages/adapters/slack/daimon/adapters/slack/app.py|SlackApp.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/app.py|SlackApp._orchestrate|_pending|Attribute|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/app.py|SlackApp._thread_queue|_pending|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/app.py|SlackApp.dispatch_continuations_in_thread|_pending|Attribute|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_forms.py|refusal_text|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_requests.py|handle_credential_request_click|refusal|AnnAssign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_requests.py|handle_credential_request_click|refusal|Assign|7|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_requests.py|handle_credential_request_click|refusal|BoolOp|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_requests.py|handle_credential_request_click|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_submissions.py|run_repo_bind_credential_submission|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/credential_submissions.py|run_skill_repo_credential_submission|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/direct_messages.py|handle_dm_agent_pick|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/direct_messages.py|handle_dm_agent_pick|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/direct_messages.py|handle_dm_command|refusal|Assign|3|same name, other thing
packages/adapters/slack/daimon/adapters/slack/direct_messages.py|handle_dm_command|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/direct_messages.py|handle_dm_command|refusal|IfExp|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/memory.py|handle_memory_command|_post|indirect call|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/posted_controls.py|edit_posted_card|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/provider_actions.py|SlackProviderActions.handle_click|refusal|Assign|4|same name, other thing
packages/adapters/slack/daimon/adapters/slack/provider_actions.py|SlackProviderActions.handle_click|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/provider_actions.py|SlackProviderActions.handle_click|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routine_delivery.py|make_slack_poster|_post|Return|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routine_delivery.py|make_slack_poster._post|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routine_delivery.py|make_slack_poster._post|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routine_delivery.py|make_slack_poster._post|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routine_delivery.py|make_slack_poster._post|refusal|keyword|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routines_panel/actions.py|handle_routine_action|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routines_panel/actions.py|handle_routine_action|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/routines_panel/actions.py|handle_routine_action|refusal|Compare|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/support_escalation.py|_picked_menu|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/support_escalation.py|_picked_menu|refusal|Compare|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/support_escalation.py|_picked_menu|refusal|Tuple|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/support_menu_form.py|read_menu_form|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/support_menu_form.py|read_menu_form|refusal|Dict|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards._handle_always|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards._handle_always|refusal|NamedExpr|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards.handle_click|refusal|Assign|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards.handle_click|refusal|Attribute|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards.handle_click|refusal|Call|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards.handle_click|refusal|Compare|2|same name, other thing
packages/adapters/slack/daimon/adapters/slack/tool_confirmation.py|SlackConfirmationCards.handle_click|refusal|NamedExpr|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/watch_access.py|require_watch_post_access|pause_for_lost_access|indirect call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_cards.py|handle_workflow_click|refusal|Assign|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_cards.py|handle_workflow_click|refusal|Call|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_cards.py|handle_workflow_click|refusal|If|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_delivery.py|make_slack_workflow_poster|_post|Return|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_delivery.py|make_slack_workflow_poster._post|refusal|driver builder outside package|1|same name, other thing
packages/adapters/slack/daimon/adapters/slack/workflow_delivery.py|make_slack_workflow_poster._post.may_post|refusal|driver builder outside package|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/add_skill.py|SkillAddRefused.__init__|refusal|Assign|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/add_skill.py|SkillAddRefused.__init__|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/add_skill.py|add_previewed_skill.recheck|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/add_skill.py|add_previewed_skill.recheck|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/add_skill.py|add_previewed_skill.recheck|refusal|Compare|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._answer_burst|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._holding|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._refuse|refusal|Attribute|3|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._require_watch_owner|pause_for_lost_access|indirect call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._run_turn_observed_guarded|refusal|Assign|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._run_turn_observed_guarded|refusal|Call|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._run_turn_observed_guarded|refusal|Compare|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._run_turns.compose|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._run_turns.run|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp._thread_queue|_pending|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/app.py|TeamsApp.dispatch_after_input.drain|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/credential_requests.py|TeamsCredentialRequests._checked|refusal|driver builder outside package|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/credential_requests.py|TeamsCredentialRequests._edit|refusal|keyword|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/deployment_admins.py|with_admin_team|refusal|FormattedValue|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/deployment_admins.py|with_admin_team|refusal|Return|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/participation.py|TeamsParticipation.__init__|_pending|AnnAssign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/participation.py|TeamsParticipation.cancel|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/participation.py|TeamsParticipation.cancel_all|_pending|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/participation.py|TeamsParticipation.judge|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/participation.py|TeamsParticipation.observe|_pending|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/personal_chat.py|TeamsDmPick._on_action|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/personal_chat.py|TeamsDmPick._on_action|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/routines_panel.py|RoutinesPanel._start_move.move|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/routines_panel.py|RoutinesPanel._start_move.move|refusal|keyword|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._model_op|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._model_op|refusal|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._model_op|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._model_op|refusal|Compare|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._model_op.refused|refusal|Attribute|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._skill_open|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._skill_open|refusal|NamedExpr|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._skill_submit|refusal|Call|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/setup_panel.py|SetupPanel._skill_submit|refusal|NamedExpr|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/support.py|SupportCommand._ask_open|refusal|driver builder outside package|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/support.py|SupportCommand._escalate|refusal|Return|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/support.py|SupportCommand._escalate|refusal|Tuple|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/support.py|SupportCommand._escalate.allowed_at_place|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/support.py|SupportCommand.command|refusal|driver builder outside package|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards._on_always|refusal|Call|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards._on_always|refusal|NamedExpr|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards.on_action|refusal|Assign|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards.on_action|refusal|Attribute|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards.on_action|refusal|Call|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards.on_action|refusal|Compare|2|same name, other thing
packages/adapters/teams/daimon/adapters/teams/tool_confirmation.py|TeamsConfirmationCards.on_action|refusal|NamedExpr|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/wizard.py|TeamsWizards._on_action|refusal|Assign|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/wizard.py|TeamsWizards._on_action|refusal|BoolOp|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/wizard.py|TeamsWizards._on_action|refusal|Compare|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/workflow_delivery.py|make_teams_workflow_poster.post|refusal|driver builder outside package|1|same name, other thing
packages/adapters/teams/daimon/adapters/teams/workflow_delivery.py|make_teams_workflow_poster.send_files.may_post|refusal|driver builder outside package|1|same name, other thing
packages/adapters/web/daimon/adapters/web/agents.py|agents_router.create|refusal|Assign|1|same name, other thing
packages/adapters/web/daimon/adapters/web/agents.py|agents_router.create|refusal|Compare|1|same name, other thing
packages/adapters/web/daimon/adapters/web/agents.py|agents_router.create|refusal|keyword|1|same name, other thing
packages/adapters/web/daimon/adapters/web/cards.py|WebCards.answer|refusal|NamedExpr|2|same name, other thing
packages/adapters/web/daimon/adapters/web/cards.py|WebCards.answer|refusal|Return|2|same name, other thing
packages/adapters/web/daimon/adapters/web/chat.py|chat_router.answer|refusal|Assign|1|same name, other thing
packages/adapters/web/daimon/adapters/web/chat.py|chat_router.answer|refusal|Compare|1|same name, other thing
packages/adapters/web/daimon/adapters/web/chat.py|chat_router.answer|refusal|keyword|1|same name, other thing
packages/adapters/web/daimon/adapters/web/connections.py|AgentShares|refusal|AnnAssign|1|same name, other thing
packages/adapters/web/daimon/adapters/web/connections.py|connections_router.agent_shares|refusal|keyword|1|same name, other thing
packages/adapters/web/daimon/adapters/web/credential_cards.py|WebCredentialCards._save|refusal|Call|1|same name, other thing
packages/adapters/web/daimon/adapters/web/model_preview.py|ModelPreview|refusal|AnnAssign|1|same name, other thing
packages/adapters/web/daimon/adapters/web/model_preview.py|refused_doc|refusal|Attribute|2|same name, other thing
packages/adapters/web/daimon/adapters/web/security.py|SecurityMiddleware.__call__|refusal|Assign|1|same name, other thing
packages/adapters/web/daimon/adapters/web/security.py|SecurityMiddleware.__call__|refusal|Compare|1|same name, other thing
packages/adapters/web/daimon/adapters/web/security.py|SecurityMiddleware.__call__|refusal|Dict|2|same name, other thing
packages/adapters/web/daimon/adapters/web/turns.py||AdmissionDenied|Tuple|1|existing indirect refusal-class use
packages/adapters/web/daimon/adapters/web/turns.py|WebTurns._admitted|AdmissionDenied|indirect call|2|existing indirect refusal-class use
packages/core/daimon/core/agent_admin.py|archive|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_admin.py|archive|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_admin.py|archive|refusal|Compare|1|same name, other thing
packages/core/daimon/core/agent_changes.py|_write|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_changes.py|_write|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_changes.py|_write|refusal|Compare|1|same name, other thing
packages/core/daimon/core/agent_changes.py|_write|unsupported|driver builder outside package|1|same name, other thing
packages/core/daimon/core/agent_editing.py|check_places|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_editing.py|check_places|refusal|Compare|1|same name, other thing
packages/core/daimon/core/agent_editing.py|check_places|refusal|FormattedValue|1|same name, other thing
packages/core/daimon/core/agent_editing.py|update_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_editing.py|update_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_editing.py|update_agent|refusal|Compare|1|same name, other thing
packages/core/daimon/core/agent_editing.py|write_agent_patch._apply|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_editing.py|write_agent_patch._apply|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_editing.py|write_agent_patch._apply|refusal|Compare|1|same name, other thing
packages/core/daimon/core/agent_pins.py|FormPinRefused.__init__|refusal|Assign|2|same name, other thing
packages/core/daimon/core/agent_pins.py|FormPinRefused.__init__|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_pins.py|consume_form_unless_pinned|refusal|Assign|1|same name, other thing
packages/core/daimon/core/agent_pins.py|consume_form_unless_pinned|refusal|Call|1|same name, other thing
packages/core/daimon/core/agent_pins.py|consume_form_unless_pinned|refusal|Compare|1|same name, other thing
packages/core/daimon/core/authz.py|_decide|refusal|Assign|2|same name, other thing
packages/core/daimon/core/authz.py|_decide|refusal|Call|2|same name, other thing
packages/core/daimon/core/authz.py|_decide|refusal|Compare|4|same name, other thing
packages/core/daimon/core/broker/providers/gcloud.py|GcloudTokenProvider.mint_token|refusal|Assign|1|same name, other thing
packages/core/daimon/core/broker/providers/gcloud.py|GcloudTokenProvider.mint_token|refusal|Call|1|same name, other thing
packages/core/daimon/core/broker/providers/gcloud.py|GcloudTokenProvider.mint_token|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|AdmissionDenied|Dict|1|existing indirect refusal-class use
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|BackendUnsupported|Dict|1|existing indirect refusal-class use
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|UnsupportedCapability|Dict|1|existing indirect refusal-class use
packages/core/daimon/core/channel_changes.py|clear_default_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_changes.py|clear_default_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_changes.py|clear_default_agent|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_changes.py|set_default_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_changes.py|set_default_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_changes.py|set_default_agent|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_copies.py|archive_channel_copy|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_copies.py|archive_channel_copy|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_copies.py|archive_channel_copy|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_rules.py|_ChannelAgent|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/channel_rules.py|_channel_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_rules.py|_channel_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_rules.py|_write_rule|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_agent_rule|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_agent_rule|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_agent_rule|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_channel_rule|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_channel_rule|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_channel_rule.finish_copy|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_rules.py|set_channel_rule.finish_copy|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_settings.py|set_workspace_default_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_settings.py|set_workspace_default_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/channel_settings.py|set_workspace_default_agent|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_skills.py|choose_channel_skill|refusal|Assign|1|same name, other thing
packages/core/daimon/core/channel_skills.py|choose_channel_skill|refusal|Compare|1|same name, other thing
packages/core/daimon/core/channel_skills.py|choose_channel_skill|refusal|Return|1|same name, other thing
packages/core/daimon/core/config.py|_identity_server_item|refusal|Call|1|same name, other thing
packages/core/daimon/core/config.py|_identity_server_item|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/confirmation.py|PendingConfirmations.__init__|_pending|AnnAssign|1|same name, other thing
packages/core/daimon/core/confirmation.py|PendingConfirmations.discard|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/confirmation.py|PendingConfirmations.open|_pending|Subscript|1|same name, other thing
packages/core/daimon/core/confirmation.py|PendingConfirmations.resolve|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/connections/calls.py|http_stop|refusal|Assign|1|same name, other thing
packages/core/daimon/core/connections/calls.py|http_stop|refusal|Call|1|same name, other thing
packages/core/daimon/core/connections/calls.py|http_stop|refusal|Compare|1|same name, other thing
packages/core/daimon/core/connections/connect.py|_still|refusal|Assign|1|same name, other thing
packages/core/daimon/core/connections/connect.py|_still|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/connections/connect.py|_still|refusal|Compare|1|same name, other thing
packages/core/daimon/core/connections/connect.py|_still|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/connect.py|add_alone|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/connect.py|add_alone|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/connect.py|propose|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/connect.py|propose|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/connect.py|sign_in_card|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/connect.py|sign_in_card|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/keys.py|set_key|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/keys.py|set_key|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|add|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage.py|add|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|create|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage.py|create|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|remove|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage.py|remove|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_only_in|refusal|Assign|3|same name, other thing
packages/core/daimon/core/connections/manage.py|set_only_in|refusal|Compare|5|same name, other thing
packages/core/daimon/core/connections/manage.py|set_only_in|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_only_in|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_outside|refusal|Assign|2|same name, other thing
packages/core/daimon/core/connections/manage.py|set_outside|refusal|Compare|4|same name, other thing
packages/core/daimon/core/connections/manage.py|set_outside|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_outside|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_preapproved|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_preapproved|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage.py|set_tools|refusal|NamedExpr|2|same name, other thing
packages/core/daimon/core/connections/manage.py|set_tools|refusal|Return|2|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_change|refusal|Assign|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_change|refusal|Compare|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_change|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_change|refusal|Return|2|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_remove|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_remove|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_share_agent|refusal|Assign|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_share_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/connections/manage_card.py|_share_agent|refusal|Compare|1|same name, other thing
packages/core/daimon/core/connections/upstream.py|open_channel|refusal|Call|1|same name, other thing
packages/core/daimon/core/connections/upstream.py|open_upstream|refusal|Call|1|same name, other thing
packages/core/daimon/core/connections/upstream.py|open_upstream|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/connections/upstream.py|open_upstream|refusal|Return|1|same name, other thing
packages/core/daimon/core/connections/upstream.py|plan_upstream|refusal|Call|1|same name, other thing
packages/core/daimon/core/connections/views.py|AgentShares|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/connections/views.py|agent_shares|refusal|Assign|1|same name, other thing
packages/core/daimon/core/connections/views.py|agent_shares|refusal|Call|1|same name, other thing
packages/core/daimon/core/credential_flow.py|CardEdit|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/credential_flow.py|submit_env|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/credential_flow.py|submit_env|refusal|Call|1|same name, other thing
packages/core/daimon/core/credential_flow.py|submit_env|refusal|Tuple|1|same name, other thing
packages/core/daimon/core/credential_flow.py|submit_env|refusal|keyword|2|same name, other thing
packages/core/daimon/core/credential_flow.py|submit_env_file|refusal|Call|1|same name, other thing
packages/core/daimon/core/defaults/owned.py|reconcile_owned_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/defaults/owned.py|reconcile_owned_agent|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/defaults/reconcile_agents.py|_write_agent._apply|refusal|Call|1|same name, other thing
packages/core/daimon/core/defaults/reconcile_agents.py|_write_agent._apply|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/defaults/reconcile_agents.py|reconcile_agent|refusal|Call|1|same name, other thing
packages/core/daimon/core/defaults/reconcile_agents.py|reconcile_agent|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/defaults/report.py|ResourceOutcome|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/door_decision.py|read_decision_io|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/door_hosted.py|listed_hosted_reads|refusal|Compare|1|same name, other thing
packages/core/daimon/core/door_hosted.py|listed_hosted_reads|refusal|Tuple|2|same name, other thing
packages/core/daimon/core/door_routine.py|_decide_unattended_room.proved_scope|refusal|Attribute|1|same name, other thing
packages/core/daimon/core/door_routine.py|_room_routine_release_by|refusal|Call|1|same name, other thing
packages/core/daimon/core/door_routine.py|decide_private_read|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/door_routine.py|decide_private_read.confirm_in|refusal|Assign|1|same name, other thing
packages/core/daimon/core/door_routine.py|decide_private_read.confirm_in|refusal|Attribute|4|same name, other thing
packages/core/daimon/core/door_routine.py|decide_private_read.confirm_in|refusal|Raise|1|same name, other thing
packages/core/daimon/core/door_routine.py|decide_private_read.confirm_in|refusal|Return|2|same name, other thing
packages/core/daimon/core/environment_admin.py|archive|refusal|Assign|1|same name, other thing
packages/core/daimon/core/environment_admin.py|archive|refusal|Call|1|same name, other thing
packages/core/daimon/core/environment_admin.py|archive|refusal|Compare|1|same name, other thing
packages/core/daimon/core/evals/runner/cli.py|CliTurns.turn|_post|indirect call|1|same name, other thing
packages/core/daimon/core/evals/world/relay.py|TargetRelay.rpc|refusal|driver builder outside package|1|same name, other thing
packages/core/daimon/core/features/service.py|change_feature|refusal|Assign|2|same name, other thing
packages/core/daimon/core/features/service.py|change_feature|refusal|Compare|2|same name, other thing
packages/core/daimon/core/features/service.py|change_feature|refusal|Raise|1|same name, other thing
packages/core/daimon/core/features/service.py|set_agent_feature|refusal|Assign|1|same name, other thing
packages/core/daimon/core/features/service.py|set_agent_feature|refusal|Compare|1|same name, other thing
packages/core/daimon/core/features/service.py|set_agent_feature|refusal|Raise|1|same name, other thing
packages/core/daimon/core/features/service.py|set_workspace_feature|refusal|Assign|1|same name, other thing
packages/core/daimon/core/features/service.py|set_workspace_feature|refusal|Compare|1|same name, other thing
packages/core/daimon/core/features/service.py|set_workspace_feature|refusal|Raise|1|same name, other thing
packages/core/daimon/core/github_reviews/client.py|RepoClient._call|_again|indirect call|1|same name, other thing
packages/core/daimon/core/github_reviews/client.py|RepoClient.files_at|_again|indirect call|1|same name, other thing
packages/core/daimon/core/github_router_tokens.py|choose_batch_token|refusal|Call|1|same name, other thing
packages/core/daimon/core/helpers.py|_Desk.serve|refusal|Assign|1|same name, other thing
packages/core/daimon/core/helpers.py|_Desk.serve|refusal|Call|1|same name, other thing
packages/core/daimon/core/helpers.py|_Desk.serve|refusal|Compare|1|same name, other thing
packages/core/daimon/core/lead_intake_workflow.py|workflow_intake.posting.may_post|refusal|Assign|1|same name, other thing
packages/core/daimon/core/lead_intake_workflow.py|workflow_intake.posting.may_post|refusal|Call|3|same name, other thing
packages/core/daimon/core/lead_intake_workflow.py|workflow_intake.posting.may_post|refusal|Compare|2|same name, other thing
packages/core/daimon/core/lead_intake_workflow.py|workflow_intake.posting.may_post|refusal|If|1|same name, other thing
packages/core/daimon/core/lead_intake_workflow.py|workflow_intake.posting.may_post|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/mcp_skills/protocol.py|call|_post|indirect call|1|same name, other thing
packages/core/daimon/core/mcp_skills/protocol.py|fetch_resource_listing|_post|indirect call|1|same name, other thing
packages/core/daimon/core/mcp_skills/protocol.py|fetch_skill_listing|_post|indirect call|1|same name, other thing
packages/core/daimon/core/mcp_tool_call.py|McpToolSession._rpc|_post|indirect call|1|same name, other thing
packages/core/daimon/core/mcp_tool_call.py|McpToolSession.initialize|_post|indirect call|1|same name, other thing
packages/core/daimon/core/ops_alerts.py||_pending|AnnAssign|1|same name, other thing
packages/core/daimon/core/ops_alerts.py|alert_ops|_pending|Attribute|2|same name, other thing
packages/core/daimon/core/ops_alerts.py|alert_ops|_post|indirect call|1|same name, other thing
packages/core/daimon/core/own_tools.py||_post|Dict|1|same name, other thing
packages/core/daimon/core/platform_names.py||_pending|AnnAssign|1|same name, other thing
packages/core/daimon/core/platform_names.py|_consume|_pending|While|1|same name, other thing
packages/core/daimon/core/platform_names.py|_enqueue|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/platform_names.py|_enqueue|_pending|Call|2|same name, other thing
packages/core/daimon/core/platform_names.py|_enqueue|_pending|Subscript|2|same name, other thing
packages/core/daimon/core/platform_names.py|_take_batch|_pending|Call|2|same name, other thing
packages/core/daimon/core/platform_names.py|_take_batch|_pending|Subscript|3|same name, other thing
packages/core/daimon/core/platform_names.py|forget_all|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/platform_names.py|forget_users|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/platform_names.py|pending_count|_pending|Call|1|same name, other thing
packages/core/daimon/core/platform_names.py|settle|_pending|While|1|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|_refusal_content|refusal|Compare|7|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|build_posted_card|refusal|Assign|1|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|build_posted_card|refusal|BoolOp|1|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|build_posted_card|refusal|Call|1|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|build_posted_card|refusal|Compare|3|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|card_for_request|refusal|Assign|1|same name, other thing
packages/core/daimon/core/posted_controls/cards.py|card_for_request|refusal|keyword|1|same name, other thing
packages/core/daimon/core/posted_controls/lifecycle.py|check_confirmation_admin|refusal|Assign|1|same name, other thing
packages/core/daimon/core/posted_controls/lifecycle.py|check_confirmation_admin|refusal|Return|2|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_in_session|refusal|Assign|1|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_in_session|refusal|Compare|1|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_in_session|refusal|keyword|1|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_into_channel|refusal|Assign|2|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_into_channel|refusal|Compare|2|same name, other thing
packages/core/daimon/core/promo_credit.py|_redeem_into_channel|refusal|keyword|2|same name, other thing
packages/core/daimon/core/provider_routine.py|admit_provider_routine|refusal|keyword|1|same name, other thing
packages/core/daimon/core/provider_routine.py|require_routine_sandbox|refusal|keyword|1|same name, other thing
packages/core/daimon/core/provider_routine.py|with_routine_sandbox|refusal|keyword|1|same name, other thing
packages/core/daimon/core/routine_delivery.py|clear_creator|refusal|Assign|1|same name, other thing
packages/core/daimon/core/routine_delivery.py|clear_creator|refusal|Compare|1|same name, other thing
packages/core/daimon/core/routine_delivery.py|clear_creator|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/routine_owner_notice.py|owner_notice_facts|_pause|indirect call|1|same name, other thing
packages/core/daimon/core/routine_service.py|create_routine|refusal|Call|1|same name, other thing
packages/core/daimon/core/routine_service.py|create_routine|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/routine_service.py|update_routine|refusal|Call|1|same name, other thing
packages/core/daimon/core/routine_service.py|update_routine|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/self_knowledge.py|_source_text|refusal|Assign|1|same name, other thing
packages/core/daimon/core/self_knowledge.py|_source_text|refusal|Raise|2|same name, other thing
packages/core/daimon/core/skill_library.py|sync_from_github|refusal|BoolOp|2|same name, other thing
packages/core/daimon/core/skills/sync.py|_ImportRefusedError.__init__|refusal|Assign|2|same name, other thing
packages/core/daimon/core/skills/sync.py|summarize_failed_imports|refusal|BoolOp|1|same name, other thing
packages/core/daimon/core/skills/sync.py|sync_skills|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/stores/agent_google_binding.py|upsert_agent_google_binding|refusal|Assign|1|same name, other thing
packages/core/daimon/core/stores/agent_google_binding.py|upsert_agent_google_binding|refusal|Call|1|same name, other thing
packages/core/daimon/core/stores/agent_google_binding.py|upsert_agent_google_binding|refusal|Compare|1|same name, other thing
packages/core/daimon/core/stores/audience_facts.py|settle_facts|_pause|indirect call|1|same name, other thing
packages/core/daimon/core/stores/host_call_cards.py|create_card|_pending|indirect call|2|same name, other thing
packages/core/daimon/core/stores/routines.py|_private_can_run|refusal|Call|1|same name, other thing
packages/core/daimon/core/stores/routines.py|_private_can_run|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/stores/secret_shares.py|Reveal|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/support.py|offer_refusal|refusal|Assign|1|same name, other thing
packages/core/daimon/core/support.py|offer_refusal|refusal|FormattedValue|1|same name, other thing
packages/core/daimon/core/support.py|offer_refusal|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/tenant_retirement.py|sweep|_pending|Tuple|1|same name, other thing
packages/core/daimon/core/thread_handoff.py|ThreadHandoffRefused.__init__|refusal|Assign|2|same name, other thing
packages/core/daimon/core/thread_handoff.py|ThreadHandoffRefused.__init__|refusal|Attribute|1|same name, other thing
packages/core/daimon/core/thread_handoff.py|hand_over_thread|refusal|Assign|2|same name, other thing
packages/core/daimon/core/thread_handoff.py|hand_over_thread|refusal|Compare|2|same name, other thing
packages/core/daimon/core/thread_handoff.py|hand_over_thread|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/thread_handoff.py|hand_over_thread|refusal|keyword|1|same name, other thing
packages/core/daimon/core/thread_handoff.py|render_handoff_refused|refusal|Attribute|4|same name, other thing
packages/core/daimon/core/thread_handoff.py|switch_thread_on_request|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/thread_handoff.py|switch_thread_on_request|refusal|Call|1|same name, other thing
packages/core/daimon/core/tool_safety.py|PagePublishDecision|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/tool_safety.py|page_publish_decision|refusal|Assign|4|same name, other thing
packages/core/daimon/core/tool_safety.py|page_publish_decision|refusal|Compare|2|same name, other thing
packages/core/daimon/core/tool_safety.py|page_publish_decision|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_admit_gates|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_admit_gates|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_admit_gates|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_tightened_hold|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_tightened_hold|refusal|Call|1|same name, other thing
packages/core/daimon/core/turn/admission.py|_tightened_hold|refusal|Compare|2|same name, other thing
packages/core/daimon/core/turn/admission.py|_tightened_hold|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|_page_change_refusal|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|_page_change_refusal|refusal|Return|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|admitted_page_publish|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|admitted_page_publish|refusal|Call|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|admitted_page_publish|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|admitted_person_change|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|admitted_person_change|refusal|BoolOp|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|interactive_decider._decide|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|interactive_decider._decide|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|interactive_decider._decide|refusal|Return|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|interactive_decider._decide|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|unattended_decider._decide|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/turn/approvals.py|unattended_decider._decide|refusal|Return|1|same name, other thing
packages/core/daimon/core/turn/driver.py|_await_or_cancel|_pending|Tuple|1|same name, other thing
packages/core/daimon/core/turn/driver.py|_bounded|_pending|Tuple|1|same name, other thing
packages/core/daimon/core/turn/driver.py|_consume_with_reconnect|_pending|Tuple|1|same name, other thing
packages/core/daimon/core/turn/gemini_state.py|_FlashAccounting.__init__|_pending|AnnAssign|1|same name, other thing
packages/core/daimon/core/turn/gemini_state.py|_FlashAccounting.after_attempt|_pending|Attribute|2|same name, other thing
packages/core/daimon/core/turn/gemini_state.py|_FlashAccounting.before_attempt|_pending|Attribute|2|same name, other thing
packages/core/daimon/core/turn/hosted_io.py|_HostedStream.__anext__|_pending|Attribute|2|same name, other thing
packages/core/daimon/core/turn/hosted_io.py|_HostedStream.__anext__|_pending|If|1|same name, other thing
packages/core/daimon/core/turn/hosted_io.py|_HostedStream.__init__|_pending|AnnAssign|1|same name, other thing
packages/core/daimon/core/turn/hosted_io.py|_HostedStream.close|_pending|Attribute|1|same name, other thing
packages/core/daimon/core/turn/output.py|OutputAuthorization|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/turn/output.py|OutputAuthorization.check|refusal|Assign|2|same name, other thing
packages/core/daimon/core/turn/output.py|OutputAuthorization.check|refusal|Call|1|same name, other thing
packages/core/daimon/core/turn/output.py|_again|AdmissionDenied|indirect call|1|existing indirect refusal-class use
packages/core/daimon/core/turn/output.py|_again|refusal|Attribute|5|same name, other thing
packages/core/daimon/core/turn/output.py|_again|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/reducers.py|apply|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/reducers.py|apply|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/reducers.py|apply|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/steering.py|Reply.offer|_post|indirect call|1|same name, other thing
packages/core/daimon/core/turn/termination.py|termination_reason|AdmissionDenied|MatchClass|1|existing indirect refusal-class use
packages/core/daimon/core/turn/unattended.py|owner_principal_check.check|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/unattended.py|owner_principal_check.check|refusal|Compare|1|same name, other thing
packages/core/daimon/core/turn/unattended.py|owner_principal_check.check|refusal|keyword|1|same name, other thing
packages/core/daimon/core/turn/unattended_capabilities.py|StepTools|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/turn/unattended_capabilities.py|capability_posture|refusal|Assign|1|same name, other thing
packages/core/daimon/core/turn/unattended_capabilities.py|capability_posture|refusal|IfExp|1|same name, other thing
packages/core/daimon/core/turn/unattended_capabilities.py|capability_posture.constrained|refusal|BoolOp|2|same name, other thing
packages/core/daimon/core/workflows/agent_step.py|AgentStepExecutor._recheck|refusal|Assign|1|same name, other thing
packages/core/daimon/core/workflows/agent_step.py|AgentStepExecutor._recheck|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/workflows/agent_step.py|AgentStepExecutor._recheck|refusal|Call|1|same name, other thing
packages/core/daimon/core/workflows/delivery.py|clear_post|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/workflows/delivery.py|clear_post|refusal|Return|1|same name, other thing
packages/core/daimon/core/workflows/delivery.py|post_refusal|refusal|NamedExpr|1|same name, other thing
packages/core/daimon/core/workflows/delivery.py|post_refusal|refusal|Return|1|same name, other thing
packages/core/daimon/core/workflows/ingress.py|receive|refusal|Assign|1|same name, other thing
packages/core/daimon/core/workflows/ingress.py|receive|refusal|Call|1|same name, other thing
packages/core/daimon/core/workflows/ingress.py|receive|refusal|keyword|1|same name, other thing
packages/core/daimon/core/workflows/polls.py|poll_triggers|_pause|indirect call|1|same name, other thing
packages/core/daimon/core/workflows/routine_translation.py|translate|_pending|indirect call|1|same name, other thing
packages/core/daimon/core/workflows/runs.py|_block|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/workflows/runs.py|_block|refusal|keyword|1|same name, other thing
packages/core/daimon/core/workflows/runs.py|execute|refusal|Assign|1|same name, other thing
packages/core/daimon/core/workflows/runs.py|execute|refusal|Attribute|5|same name, other thing
packages/core/daimon/core/workflows/runs.py|execute|refusal|Call|2|same name, other thing
packages/core/daimon/core/workflows/runs.py|recheck_blocked|refusal|Assign|1|same name, other thing
packages/core/daimon/core/workflows/runs.py|recheck_blocked|refusal|Attribute|3|same name, other thing
packages/core/daimon/core/workflows/runs.py|recheck_blocked|refusal|Call|4|same name, other thing
packages/core/daimon/core/workflows/service.py|_children_refusals|refusal|AnnAssign|1|same name, other thing
packages/core/daimon/core/workflows/service.py|_children_refusals|refusal|Assign|6|same name, other thing
packages/core/daimon/core/workflows/service.py|_children_refusals|refusal|Attribute|2|same name, other thing
packages/core/daimon/core/workflows/service.py|_children_refusals|refusal|Call|1|same name, other thing
packages/core/daimon/core/workflows/service.py|_problem|refusal|Attribute|3|same name, other thing
packages/core/daimon/core/workflows/service.py|_refused|refusal|Attribute|2|same name, other thing
packages/mux/mux/drivers/openai/turn.py|_NormalizedStream.__anext__|_pending|Attribute|2|same name, other thing
packages/mux/mux/drivers/openai/turn.py|_NormalizedStream.__anext__|_pending|If|1|same name, other thing
packages/mux/mux/drivers/openai/turn.py|_NormalizedStream.__init__|_pending|AnnAssign|1|same name, other thing
packages/mux/mux/drivers/openai/turn.py|_NormalizedStream.aclose|_pending|Attribute|1|same name, other thing
"""


def _known_other_forms() -> dict[tuple[str, str, str, str], tuple[int, str]]:
    rows = [line.split("|", 5) for line in _KNOWN_OTHER_FORMS_TEXT.splitlines()]
    known = {
        (path, function, name, form): (int(count), reason)
        for path, function, name, form, count, reason in rows
    }
    assert len(known) == len(rows), "duplicate known reference form"
    return known


_KNOWN_OTHER_FORMS = _known_other_forms()


def _provider_candidates(root: Path = ROOT) -> dict[tuple[str, str], set[str]]:
    return _closed_scan(root).candidates


def _missing_export_rows(
    exports: dict[tuple[str, str], tuple[str, str]],
    rows: dict[tuple[str, ...], ProviderRule],
) -> set[tuple[str, str]]:
    return exports.keys() - {(path, name) for path, name, *_ in rows}


def _assert_known_forms(
    scan: ClosedScan,
    known: dict[tuple[str, str, str, str], tuple[int, str]],
) -> None:
    expected = Counter({key: count for key, (count, _) in known.items()})
    assert scan.other_forms == expected, (
        f"use a direct form: new={scan.other_forms - expected}; stale={expected - scan.other_forms}"
    )


def _assert_site_counts(scan: ClosedScan, expected: dict[tuple[str, str], tuple[int, int]]) -> None:
    actual: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0])
    for site in scan.sites:
        counts = actual[site.path, site.function]
        counts[0] += 1
        counts[1] += site.nonliteral
    assert {key: tuple(value) for key, value in actual.items()} == expected


def _assigned_return_shape(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    assigned = {
        target.id
        for node in ast.walk(function)
        if isinstance(node, ast.Assign)
        and isinstance(node.value, ast.Call)
        and _last_identifier(node.value.func) in REFUSAL_CLASSES
        for target in node.targets
        if isinstance(target, ast.Name)
    }
    return any(
        isinstance(node, ast.Return)
        and isinstance(node.value, ast.Name)
        and node.value.id in assigned
        for node in ast.walk(function)
    )


def test_provider_rule_inventory_matches_product() -> None:
    """Silent inline comparisons, functions passed as values, string lookups,
    and refusal classes taken from variables or caught error types are outside this scan.
    """
    inventory = ast.parse(Path(__file__).read_text())
    for node in inventory.body:
        value = node.value if isinstance(node, (ast.Assign, ast.AnnAssign)) else None
        targets = (
            node.targets
            if isinstance(node, ast.Assign)
            else [node.target]
            if isinstance(node, ast.AnnAssign)
            else []
        )
        if not isinstance(value, ast.Dict) or not any(
            isinstance(target, ast.Name)
            and target.id
            in {
                "_CORE_RULES",
                "_DRIVER_RULES",
                "_PROFILE_RULES",
                "_ADDED_RULES",
                "_EXTRA_RULES",
                "_SPECIAL_RULES",
                "_SITE_COUNTS",
                "_KNOWN_OTHER_FORMS",
            }
            for target in targets
        ):
            continue
        keys = [ast.dump(key, include_attributes=False) for key in value.keys if key is not None]
        assert len(keys) == len(set(keys)), "inventory has duplicate keys"
    assert len(PROVIDER_RULES) == sum(
        len(rows)
        for rows in (
            _CORE_RULES,
            _DRIVER_RULES,
            _PROFILE_RULES,
            _ADDED_RULES,
            _EXTRA_RULES,
            _SPECIAL_RULES,
        )
    )
    scan = _closed_scan()
    assert scan.functions.keys() >= _ASSIGNED_RETURN_BUILDERS
    assert all(_assigned_return_shape(scan.functions[key]) for key in _ASSIGNED_RETURN_BUILDERS)
    assert scan.candidates.keys() == PROVIDER_RULES.keys(), (
        f"unlisted: {sorted(scan.candidates.keys() - PROVIDER_RULES.keys())}; "
        f"gone: {sorted(PROVIDER_RULES.keys() - scan.candidates.keys())}"
    )
    assert SWITCH_EXPORTS.keys() <= scan.candidates.keys()
    assert not _missing_export_rows(SWITCH_EXPORTS, PROVIDER_RULES)
    _assert_known_forms(scan, _KNOWN_OTHER_FORMS)
    assert not scan.fixed_violations, f"use a direct form: {scan.fixed_violations}"
    _assert_site_counts(scan, _SITE_COUNTS)
    driver_builders = {key for key in scan.builders if _driver_package(key[0]) is not None}
    for key, row in PROVIDER_RULES.items():
        path, name = key
        assert row.classification in {
            "static",
            "runtime",
            "driver",
            "writer",
            "unchanged",
            "unrelated",
        }
        assert row.refuses in {"raises", "true", "false", "neither", "lists a loss"}
        assert row.reason, f"{path}:{name} needs a checkable reason"
        if row.classification == "unchanged":
            assert row.reason.startswith(("stored-records: ", "deployment-state: "))
        if row.classification == "writer" or any(
            group.classification == "writer" for group in row.site_groups
        ):
            assert row.writer_refusal is not None
            assert row.writer_refusal in scan.functions
        if key in driver_builders:
            assert row.classification == "driver"
            assert row.driver_gate == ("packages/mux/mux/contracts/admission.py", "admit")
            assert row.driver_gate in scan.functions
        if key in _SITE_COUNTS:
            assert row.refuses == "raises", f"{path}:{name} constructs a refusal"
            assert row.site_groups
            assert sum(group.count for group in row.site_groups) == _SITE_COUNTS[key][0]
            assert sum(group.nonliteral for group in row.site_groups) == _SITE_COUNTS[key][1]
            assert len({group.label for group in row.site_groups}) == len(row.site_groups)
            assert all(
                group.count > 0
                and group.classification
                in {"static", "runtime", "driver", "writer", "unchanged", "unrelated"}
                for group in row.site_groups
            )
        else:
            assert not row.site_groups
        if _SITE_COUNTS.get(key, (0, 0))[1]:
            assert row.dynamic_reasons, f"{path}:{name} needs its possible reasons"
        for fixed in row.fixed_calls:
            tree = ast.parse((ROOT / fixed.path).read_text())
            function = next(
                (node for qualified, node in _named_functions(tree) if qualified == fixed.function),
                None,
            )
            assert function is not None, f"{fixed.path}:{fixed.function} is gone"
            if fixed.branch is None:
                sites = [function]
            else:
                expected = ast.dump(
                    ast.parse(fixed.branch, mode="eval").body, include_attributes=False
                )
                if fixed.in_test:
                    sites = [
                        node
                        for node in ast.walk(function)
                        if isinstance(node, ast.BoolOp)
                        and isinstance(node.op, ast.And)
                        and any(
                            ast.dump(value, include_attributes=False) == expected
                            for value in node.values
                        )
                    ]
                else:
                    sites = [
                        part
                        for node in ast.walk(function)
                        if isinstance(node, ast.If)
                        and ast.dump(node.test, include_attributes=False) == expected
                        for part in node.body
                    ]
            assert sites, f"{fixed.path}:{fixed.function} lost branch {fixed.branch}"
            assert any(
                _call_has_fixed_arguments(call, name.rsplit(".", 1)[-1], fixed.arguments)
                for site in sites
                for call in ast.walk(site)
                if isinstance(call, ast.Call)
            ), f"{fixed.path}:{fixed.function} no longer asks {name} with {fixed.arguments}"
        if row.fixed_calls:
            actual_callers = {
                (call.path, call.function)
                for call in scan.calls
                if call.name == name.rsplit(".", 1)[-1]
                and call.expression == name.rsplit(".", 1)[-1]
            }
            listed_callers = {(fixed.path, fixed.function) for fixed in row.fixed_calls}
            assert actual_callers == listed_callers, f"{path}:{name} lost a live caller"


def _call_has_fixed_arguments(
    call: ast.Call, name: str, arguments: tuple[tuple[str, object], ...]
) -> bool:
    if not isinstance(call.func, ast.Name) or call.func.id != name:
        return False
    for key, expected in arguments:
        if key.startswith("arg:"):
            index = int(key[4:])
            value = call.args[index] if len(call.args) > index else None
        else:
            value = next((kw.value for kw in call.keywords if kw.arg == key), None)
        if value is None:
            return False
        try:
            actual = ast.literal_eval(value)
        except (ValueError, TypeError):
            return False
        if actual != expected:
            return False
    return True


LIVE_CALLERS = (
    ("packages/core/daimon/core/direct_messages.py", "require_private_job_provider"),
    ("packages/core/daimon/core/direct_messages.py", "dm_turn_profile_supported"),
    ("packages/core/daimon/core/continuity/timers.py", "wake_profile_supported"),
    ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
    ("packages/core/daimon/core/turn/unattended.py", "automatic_native_tools_refused"),
    ("packages/core/daimon/core/turn/unattended_capabilities.py", "session_skills_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_provider_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_save_allowed"),
    ("packages/core/daimon/core/provider_routine.py", "require_routine_sandbox"),
    ("packages/core/daimon/core/turn/run.py", "require_unattended_work"),
    ("packages/core/daimon/core/turn/run.py", "wake_profile_supported"),
    ("packages/core/daimon/core/turn/prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/turn/prepare.py", "provider_dm_binding_enabled"),
    ("packages/core/daimon/core/turn/gemini_prepare.py", "require_shared_agent_thread"),
    ("packages/core/daimon/core/fire/run.py", "routine_uses_dm_fire"),
    ("packages/core/daimon/core/fire/admit.py", "routine_fire_provider"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "timer_dispatch_scope"),
    ("packages/adapters/discord/daimon/adapters/discord/bot.py", "watch_delivery_scope"),
    (
        "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "code_worker_available",
    ),
)

# (definition module, exported decision) -> (live caller module, enclosing function).
# An internal caller is listed only when that enclosing function reaches a live path.
SWITCH_EXPORTS = {
    (CORE + "provider_switch_rules.py", "private_job_provider_allowed"): (
        CORE + "stores/routines.py",
        "agent_may_hold_private_job",
    ),
    (CORE + "stores/routines.py", "agent_may_hold_private_job"): (
        CORE + "stores/routines.py",
        "private_job_save_allowed",
    ),
    (CORE + "stores/routines.py", "private_job_save_allowed"): (
        CORE + "stores/routines.py",
        "_private_can_run",
    ),
    (CORE + "provider_switch_rules.py", "require_private_job_provider"): (
        CORE + "direct_messages.py",
        "_run_dm_fire",
    ),
    (CORE + "provider_switch_rules.py", "watch_report_supported"): (
        CORE + "provider_switch_rules.py",
        "wake_profile_supported",
    ),
    (CORE + "provider_switch_rules.py", "job_wake_supported"): (
        CORE + "provider_switch_rules.py",
        "wake_profile_supported",
    ),
    (CORE + "provider_switch_rules.py", "wake_profile_supported"): (
        CORE + "turn/run.py",
        "run_prepared_turn_impl",
    ),
    (CORE + "provider_switch_rules.py", "dm_turn_profile_supported"): (
        CORE + "direct_messages.py",
        "_run_dm_fire",
    ),
    (CORE + "provider_switch_rules.py", "code_worker_available"): (
        "packages/adapters/scheduler/daimon/adapters/scheduler/workflows/lane_turn.py",
        "_claude_agent",
    ),
    (CORE + "provider_switch_rules.py", "provider_dm_binding_enabled"): (
        CORE + "turn/prepare.py",
        "owner_dm_binding_enabled",
    ),
    (CORE + "routine_provider.py", "routine_uses_dm_fire"): (CORE + "fire/run.py", "fire_turn"),
    (CORE + "routine_provider.py", "routine_fire_provider"): (
        CORE + "fire/admit.py",
        "admit_place",
    ),
    (CORE + "routine_sandbox.py", "provider_pin_matches_provider"): (
        CORE + "routine_sandbox.py",
        "provider_run_matches_pin",
    ),
    (CORE + "continuity/timers.py", "timer_dispatch_scope"): (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "_open_wake_thread",
    ),
    (CORE + "continuity/watch_turn.py", "watch_delivery_scope"): (
        "packages/adapters/discord/daimon/adapters/discord/bot.py",
        "_run_watch_report",
    ),
    (CORE + "turn/runtimes.py", "shared_agent_thread_supported"): (
        CORE + "turn/runtimes.py",
        "require_shared_agent_thread",
    ),
    (CORE + "turn/runtimes.py", "require_shared_agent_thread"): (
        CORE + "turn/prepare.py",
        "bind_session_impl",
    ),
    (CORE + "turn/unattended.py", "automatic_native_tools_refused"): (
        CORE + "turn/unattended.py",
        "require_native_unattended_capabilities",
    ),
    (CORE + "turn/unattended.py", "unattended_spec_required"): (
        CORE + "turn/unattended.py",
        "require_unattended_send",
    ),
    (CORE + "turn/unattended.py", "require_unattended_send"): (
        CORE + "turn/unattended.py",
        "require_unattended_work",
    ),
    (CORE + "turn/unattended.py", "require_unattended_work"): (
        CORE + "turn/run.py",
        "run_prepared_turn_impl",
    ),
    (CORE + "turn/unattended_capabilities.py", "session_skills_allowed"): (
        CORE + "turn/unattended_capabilities.py",
        "require_allowed_capabilities",
    ),
    (CORE + "provider_routine.py", "require_routine_sandbox"): (
        CORE + "provider_routine.py",
        "with_routine_sandbox",
    ),
}


def test_each_listed_extracted_switch_decision_has_a_live_caller() -> None:
    rules_path = CORE + "provider_switch_rules.py"
    rules = ast.parse((ROOT / rules_path).read_text())
    public = {
        node.name
        for node in rules.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        and not node.name.startswith("_")
    }
    assert public == {name for path, name in SWITCH_EXPORTS if path == rules_path}
    for (definition_path, decision), (caller_path, caller_name) in SWITCH_EXPORTS.items():
        defined = ast.parse((ROOT / definition_path).read_text())
        assert any(
            isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == decision
            for node in defined.body
        ), f"{decision} is not exported by {definition_path}"
        caller = ast.parse((ROOT / caller_path).read_text())
        enclosing = next(
            (
                node
                for node in ast.walk(caller)
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == caller_name
            ),
            None,
        )
        assert enclosing is not None, f"{caller_name} is missing from {caller_path}"
        assert any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == decision
            for node in ast.walk(enclosing)
        ), f"{caller_path}:{caller_name} does not call {decision}"


@pytest.mark.parametrize(
    "path,function",
    [
        ("channel_backend.py", "thread_follow"),
        ("channel_backend.py", "effective_thread_backend"),
        ("continuity/timers.py", "provider_at_fire"),
        ("routine_provider.py", "place_provider"),
        ("routine_provider.py", "routine_fire_provider"),
        ("workflows/preflight.py", "provider_refusals"),
        ("workflows/preflight.py", "step_provider"),
        ("workflows/preflight.py", "_provider"),
    ],
)
def test_live_readers_have_no_proposal_override_arguments(path: str, function: str) -> None:
    tree = ast.parse((ROOT / CORE / path).read_text())
    reader = next(
        node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == function
    )
    names = {
        arg.arg for arg in (*reader.args.posonlyargs, *reader.args.args, *reader.args.kwonlyargs)
    }
    assert names.isdisjoint({"agent_provider", "agent_model", "agent_providers"})


def _production_python(root: Path = ROOT) -> list[Path]:
    """Runtime Python in packages and apps; text scans cannot see names built at run time."""
    paths: list[Path] = []
    for base in (root / "packages", root / "apps"):
        if not base.exists():
            continue
        paths.extend(
            path
            for path in base.rglob("*.py")
            if not {"tests", "testing", "alembic", "migrations", "__pycache__"}.intersection(
                path.relative_to(root).parts
            )
        )
    return paths


def test_revision_view_key_is_set_only_by_its_context_manager() -> None:
    store = CORE + "stores/agent_backends.py"
    mentions = {
        path.relative_to(ROOT).as_posix()
        for path in _production_python(ROOT)
        if "agent_backend_revision_view" in path.read_text() or "_REVISION_VIEW" in path.read_text()
    }
    assert mentions == {store}
    source = (ROOT / store).read_text()
    assert source.count("agent_backend_revision_view") == 1
    assert source.count("_REVISION_VIEW") == 6
    view = source.split("async def revision_view(", 1)[1].split("\ndef _view_row(", 1)[0]
    reader = source.split("def _view_row(", 1)[1].split("\nasync def actor_exists(", 1)[0]
    writer = source.split("async def put_revision(", 1)[1].split("\nasync def save_revision(", 1)[0]
    assert view.count("_REVISION_VIEW") == 3
    assert "session.info[_REVISION_VIEW] = row" in view
    assert "del session.info[_REVISION_VIEW]" in view
    assert reader.count("_REVISION_VIEW") == 1 and "session.info.get(_REVISION_VIEW)" in reader
    assert writer.count("_REVISION_VIEW") == 1 and "if _REVISION_VIEW in session.info:" in writer


def test_revision_table_has_two_direct_users_outside_its_store() -> None:
    # The catalog asks about pin history; the rename counts and updates references.
    table_name = re.compile(r"\b(?:AgentBackendRevisionRecord|agent_backend_revision)\b", re.I)
    mentions = {
        path.relative_to(ROOT).as_posix()
        for path in _production_python(ROOT)
        if table_name.search(path.read_text())
    }
    assert mentions == {
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/selfhosted_catalog.py",
        CORE + "stores/agent_rename.py",
        # A re-key allow-list names the table but neither reads nor writes its rows.
        CORE + "stores/agent_rekey.py",
    }
    direct = mentions - {
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/agent_rekey.py",
    }
    assert direct == {CORE + "stores/selfhosted_catalog.py", CORE + "stores/agent_rename.py"}
    rekey = (ROOT / CORE / "stores/agent_rekey.py").read_text()
    assert len(table_name.findall(rekey)) == 1
    assert '("agent_backend_revision", "agent_id")' in rekey.split("KEPT: Final", 1)[1]


def _isolated_production_tree(root: Path) -> Path:
    """Copy only the expected production files for negative scanner cases."""
    for relative in (
        CORE + "_models.py",
        CORE + "stores/agent_backends.py",
        CORE + "stores/selfhosted_catalog.py",
        CORE + "stores/agent_rename.py",
        CORE + "stores/agent_rekey.py",
    ):
        destination = root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text((ROOT / relative).read_text())
    return root


def test_view_guard_rejects_a_factory_info_argument_outside_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text(
        'sessions = async_sessionmaker(info={"agent_backend_revision_view": row})\n'
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_view_guard_rejects_an_info_update_in_the_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    store = root / CORE / "stores/agent_backends.py"
    store.write_text(
        store.read_text()
        + "\ndef injected(session, row):\n    session.info.update({_REVISION_VIEW: row})\n"
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_view_guard_rejects_a_keyword_info_update(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    store = root / CORE / "stores/agent_backends.py"
    store.write_text(
        store.read_text()
        + "\ndef injected(session, row):\n    session.info.update(agent_backend_revision_view=row)\n"
    )
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_view_key_is_set_only_by_its_context_manager()


def test_table_guard_rejects_raw_sql_in_an_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text("query = text('SELECT * FROM agent_backend_revision')\n")
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_table_guard_rejects_uppercase_raw_sql_in_an_adapter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    injected = root / "packages/adapters/cli/daimon/adapters/cli/foreign.py"
    injected.parent.mkdir(parents=True)
    injected.write_text('query = text("SELECT * FROM AGENT_BACKEND_REVISION")\n')
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_table_guard_rejects_an_extra_rekey_query(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = _isolated_production_tree(tmp_path)
    rekey = root / CORE / "stores/agent_rekey.py"
    rekey.write_text(rekey.read_text() + "\nquery = text('SELECT * FROM agent_backend_revision')\n")
    monkeypatch.setitem(globals(), "ROOT", root)
    with pytest.raises(AssertionError):
        test_revision_table_has_two_direct_users_outside_its_store()


def test_wake_rule_caller_uses_the_refusing_branches() -> None:
    tree = ast.parse((ROOT / CORE / "turn/run.py").read_text())
    run = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "run_prepared_turn_impl"
    )
    reasons = {
        node.args[1].value
        for node in ast.walk(run)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "wake_profile_supported"
        and len(node.args) > 1
        and isinstance(node.args[1], ast.Constant)
    }
    assert {"job_finished", "watch_report"} <= reasons


def test_dm_fire_routing_precedes_the_admitted_provider_branch() -> None:
    tree = ast.parse((ROOT / CORE / "fire/run.py").read_text())
    fire = next(
        node
        for node in tree.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "fire_turn"
    )
    dm = next(
        node
        for node in ast.walk(fire)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Call)
        and isinstance(node.test.func, ast.Name)
        and node.test.func.id == "routine_uses_dm_fire"
    )
    native = next(
        node
        for node in ast.walk(fire)
        if isinstance(node, ast.If)
        and isinstance(node.test, ast.Compare)
        and isinstance(node.test.left, ast.Attribute)
        and node.test.left.attr == "native"
    )
    assert dm.lineno < native.lineno
    assert any(isinstance(node, ast.Return) for node in dm.body)


@pytest.mark.parametrize("path,decision", LIVE_CALLERS)
def test_live_path_calls_shared_switch_decision(path: str, decision: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    assert any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == decision
        for node in ast.walk(tree)
    ), f"{path} does not call {decision}"


@pytest.mark.parametrize(
    "path,name",
    [
        ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
        ("packages/core/daimon/core/continuity/timers.py", "timer_dispatch_scope"),
    ],
)
def test_switch_decision_is_in_module_exports(path: str, name: str) -> None:
    tree = ast.parse((ROOT / path).read_text())
    exports = next(
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets)
    )
    assert isinstance(exports, (ast.List, ast.Tuple))
    assert name in [item.value for item in exports.elts if isinstance(item, ast.Constant)]


@pytest.mark.parametrize(
    ("source", "function", "kind", "reason"),
    [
        (
            "def qualified():\n    raise errors.BackendUnsupported('no')\n",
            "qualified",
            "refusal",
            None,
        ),
        (
            "def positional():\n    raise AdmissionDenied('backend_unsupported')\n",
            "positional",
            "refusal",
            "backend_unsupported",
        ),
        (
            "def dynamic(reason):\n    raise AdmissionDenied(reason=reason)\n",
            "dynamic",
            "refusal",
            "reason",
        ),
        (
            "def chained(error):\n    raise BackendUnsupported('no') from error\n",
            "chained",
            "refusal",
            None,
        ),
        ("def keyword(*, provider) -> bool:\n    return True\n", "keyword", "question", None),
        (
            "class Holder:\n    def method(self, profile) -> bool:\n        return True\n",
            "Holder.method",
            "question",
            None,
        ),
        ("def named(backend) -> bool:\n    return True\n", "named", "question", None),
        (
            "def annotated(candidate: Provider) -> bool:\n    return True\n",
            "annotated",
            "question",
            None,
        ),
    ],
)
def test_scan_catches_planted_rule_forms(
    tmp_path: Path, source: str, function: str, kind: str, reason: str | None
) -> None:
    path = "packages/core/daimon/core/planted.py"
    target = tmp_path / path
    target.parent.mkdir(parents=True)
    target.write_text(source)
    scan = _closed_scan(tmp_path)
    assert kind in scan.candidates[path, function]
    if kind == "refusal":
        assert any(
            site.path == path and site.function == function and site.reason == reason
            for site in scan.sites
        )


def test_scan_follows_core_builder_to_its_caller(tmp_path: Path) -> None:
    path = "packages/core/daimon/core/planted.py"
    target = tmp_path / path
    target.parent.mkdir(parents=True)
    target.write_text(
        "def build():\n    return AdmissionDenied(reason='backend_unsupported')\n"
        "def caller():\n    raise build()\n"
    )
    scan = _closed_scan(tmp_path)
    assert "refusal" in scan.candidates[path, "build"]
    assert "refusal" in scan.candidates[path, "caller"]
    assert (path, "build") in scan.builders


def test_scan_follows_driver_builder_outside_its_package(tmp_path: Path) -> None:
    driver = tmp_path / "packages/mux/mux/drivers/planted/refusal.py"
    driver.parent.mkdir(parents=True)
    driver.write_text("def refusal():\n    return UnsupportedCapability('no')\n")
    caller_path = "packages/core/daimon/core/planted.py"
    caller = tmp_path / caller_path
    caller.parent.mkdir(parents=True)
    caller.write_text(
        "from mux.drivers.planted.refusal import refusal\ndef outside():\n    raise refusal()\n"
    )
    scan = _closed_scan(tmp_path)
    assert (
        scan.other_forms[caller_path, "outside", "refusal", "driver builder outside package"] == 1
    )
    with pytest.raises(AssertionError, match="use a direct form"):
        _assert_known_forms(scan, {})


def test_driver_builder_attribute_outside_its_package_fails(tmp_path: Path) -> None:
    driver = tmp_path / "packages/mux/mux/drivers/planted/context.py"
    driver.parent.mkdir(parents=True)
    driver.write_text(
        "class Context:\n    def unsupported(self):\n        return UnsupportedCapability('no')\n"
    )
    caller_path = CORE + "planted.py"
    caller = tmp_path / caller_path
    caller.parent.mkdir(parents=True)
    caller.write_text("def outside(context):\n    raise context.unsupported()\n")
    scan = _closed_scan(tmp_path)
    assert (
        scan.other_forms[caller_path, "outside", "unsupported", "driver builder outside package"]
        == 1
    )
    with pytest.raises(AssertionError, match="use a direct form"):
        _assert_known_forms(scan, {})


def test_export_guard_finds_a_missing_row() -> None:
    exported = {(CORE + "planted.py", "exported"): (CORE + "planted.py", "caller")}
    assert _missing_export_rows(exported, {}) == {(CORE + "planted.py", "exported")}


def test_selected_model_can_stop_matching_an_installed_grant() -> None:
    from daimon.core.turn.runtime_manifest import ConfigurationGrant, configuration_matches
    from mux.contracts.config import BackendConfig, ConfigRevision, resolve_default
    from mux.contracts.ids import ChannelRef

    channel = ChannelRef(tenant_id="tenant", platform="cli", channel_id="agent")

    def selected(model: str) -> ConfigRevision:
        return ConfigRevision.create(
            channel,
            1,
            resolve_default(
                BackendConfig(backend="gemini", profile="gemini.inline_reuse", model=model)
            ),
        )

    before = selected("gemini-3.8-flash")
    after = selected("gemini-4-neon")
    grant = ConfigurationGrant(
        profiles=(before.profile,),
        models=(before.model,),
        thread_modes=(before.thread_mode,),
        requires={},
    )
    assert configuration_matches(before, digest=None, grant=grant)
    assert not configuration_matches(after, digest=None, grant=grant)


def test_scan_uses_all_production_roots_by_exclusion(tmp_path: Path) -> None:
    source = "def refused():\n    raise UnsupportedCapability('no')\n"
    for path in (
        "apps/planted/src/planted/feature.py",
        "packages/mux/mux/contracts/planted.py",
        "packages/core/tests/planted.py",
        "packages/core/alembic/versions/planted.py",
    ):
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(source)
    candidates = _provider_candidates(tmp_path)
    assert ("apps/planted/src/planted/feature.py", "refused") in candidates
    assert ("packages/mux/mux/contracts/planted.py", "refused") in candidates
    assert ("packages/core/tests/planted.py", "refused") not in candidates
    assert ("packages/core/alembic/versions/planted.py", "refused") not in candidates


def _planted_scan(tmp_path: Path, source: str) -> ClosedScan:
    target = tmp_path / CORE / "planted.py"
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(source)
    return _closed_scan(tmp_path)


@pytest.mark.parametrize(
    "source",
    [
        "from errors import AdmissionDenied\n",
        "def f():\n    try:\n        pass\n    except AdmissionDenied:\n        pass\n",
        "def f(value):\n    return isinstance(value, AdmissionDenied)\n",
        "def f(value: AdmissionDenied) -> AdmissionDenied:\n    return value\n",
    ],
)
def test_plain_refusal_references_need_no_row(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    assert not scan.other_forms
    assert not scan.sites


def test_direct_builders_reach_callers_to_a_fixpoint(tmp_path: Path) -> None:
    path = CORE + "planted.py"
    scan = _planted_scan(
        tmp_path,
        "def make():\n    return AdmissionDenied(reason='backend_unsupported')\n"
        "def wrap():\n    return make()\n"
        "def use():\n    raise wrap()\n",
    )
    assert scan.builders == {(path, "make"), (path, "wrap")}
    _assert_site_counts(
        scan, {(path, "make"): (1, 0), (path, "wrap"): (1, 0), (path, "use"): (1, 0)}
    )
    assert not scan.other_forms


@pytest.mark.parametrize(
    "source",
    [
        "from errors import AdmissionDenied as Denied\n",
        "Denied = AdmissionDenied\n",
        "def f():\n    value = AdmissionDenied(reason='backend_unsupported')\n",
        "def f():\n    consume(AdmissionDenied(reason='backend_unsupported'))\n",
        "def f():\n    store['x'] = AdmissionDenied(reason='backend_unsupported')\n",
        "def f():\n    yield AdmissionDenied(reason='backend_unsupported')\n",
        "def f(value=AdmissionDenied(reason='backend_unsupported')):\n    pass\n",
        "def make():\n    return AdmissionDenied(reason='backend_unsupported')\n"
        "def use():\n    value = make()\n    return value\n",
    ],
)
def test_new_indirect_forms_fail_closed(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    with pytest.raises(AssertionError, match="use a direct form"):
        _assert_known_forms(scan, {})


@pytest.mark.parametrize(
    "source",
    [
        "def f(flag):\n    if flag:\n        raise BackendUnsupported('one')\n"
        "    else:\n        raise BackendUnsupported('two')\n",
        "def f(flag):\n    if flag:\n        raise BackendUnsupported('one')\n"
        "        raise BackendUnsupported('two')\n",
    ],
)
def test_another_site_changes_the_count(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    with pytest.raises(AssertionError):
        _assert_site_counts(scan, {(CORE + "planted.py", "f"): (1, 0)})


@pytest.mark.parametrize(
    "source",
    [
        "def f():\n    return rules.wake_profile_supported('x')\n",
        "from rules import wake_profile_supported as wake\n",
    ],
)
def test_fixed_call_aliases_fail_closed(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    assert scan.fixed_violations
