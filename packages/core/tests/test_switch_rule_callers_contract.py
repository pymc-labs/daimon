"""Each listed extracted switch decision remains wired into its live path."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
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
    branch_predicate: str | None = None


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
    ("channel_backend.py", "_kept_backend"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: retained binding compared with its bound revision; the switch rewrites neither",
    ),
    ("channel_backend.py", "check_backend"): ProviderRule(
        "writer",
        "raises",
        "writer checks the proposed profile and model before saving",
        writer_refusal=(CORE + "channel_backend.py", "check_backend"),
    ),
    ("channel_backend.py", "require_current_tariff"): ProviderRule(
        "unrelated", "raises", "current price publication, not provider capability"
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
    ("turn/admission.py", "Admission.__post_init__"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: constructor checks admitted revision origin; the switch cannot alter that invariant",
    ),
    ("turn/admission.py", "_admit_gates"): ProviderRule(
        "runtime",
        "raises",
        "current turn admission, membership, and agent record",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
    ),
    ("turn/admission.py", "_admit_gates.read_retained"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: retained binding compared with its bound revision; the switch rewrites neither",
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
    ("turn/prepare.py", "bind_session_impl"): ProviderRule(
        "runtime", "raises", "Find-or-create the MA session for this turn and bind its recorder."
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
        "unchanged",
        "false",
        "stored-records: the configuration revision is compared with its saved grant; the switch rewrites neither",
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
        "writer",
        "true",
        "preview checks source capabilities before saving",
        writer_refusal=(CORE + "channel_backend.py", "compatibility_preview"),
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
        "runtime",
        "neither",
        "saved job destination and privacy at fire",
    ),
    (CORE + "routine_provider.py", "routine_fire_provider"): ProviderRule(
        "static", "neither", "saved job's admitted provider at fire"
    ),
    (CORE + "continuity/timers.py", "timer_dispatch_scope"): ProviderRule(
        "runtime",
        "neither",
        "timer destination at dispatch",
    ),
    (CORE + "continuity/watch_turn.py", "watch_delivery_scope"): ProviderRule(
        "runtime",
        "neither",
        "watch delivery setting at dispatch",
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

_INLINE_RULES = {
    ("channel_backend.py", "_kept_backend", "retained default mismatch"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: binding compared with the default revision it kept",
        branch_predicate="IF (binding.provider, binding.profile) != (default.backend, default.profile)",
    ),
    ("channel_backend.py", "_kept_backend", "retained binding mismatch"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: binding compared with the revision it kept",
        branch_predicate="IF retained is None or (retained.channel != channel or retained.local != binding.config_revision or retained.backend != binding.provider or (retained.profile != binding.profile))",
    ),
    ("turn/admission.py", "Admission.__post_init__", "invalid revision origin"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: admitted revision origin must be channel or agent",
        branch_predicate="IF self.backend_revision is not None and self.backend_revision_origin not in ('channel', 'agent')",
    ),
    ("turn/admission.py", "_admit_gates.read_retained", "retained revision lookup"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: bound revision lookup fails before the proposed row is read",
        branch_predicate="EXCEPT (channel_backend.AgentBackendRefused, BackendUnsupported)",
    ),
    ("turn/admission.py", "_admit_gates.read_retained", "retained default mismatch"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: binding compared with the default revision it kept",
        branch_predicate="IF (binding.provider, binding.profile) != (default.backend, default.profile)",
    ),
    ("turn/admission.py", "_admit_gates.read_retained", "retained binding mismatch"): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: binding compared with the revision it kept",
        branch_predicate="IF retained is None or (retained.channel != thread.channel or retained.local != retained_revision or retained.backend != binding.provider or (retained.profile != binding.profile))",
    ),
    ("turn/admission.py", "_admit_gates", "missing key before backend selection"): ProviderRule(
        "unchanged",
        "raises",
        "deployment-state: workspace key and record kind are checked before the agent row",
        branch_predicate="IF not daimon_record and (not keyed)",
    ),
    ("turn/admission.py", "_admit_gates", "missing key after record lookup"): ProviderRule(
        "unchanged",
        "raises",
        "deployment-state: workspace key and record kind are checked before the agent row",
        branch_predicate="EXCEPT MAResolverMissError",
    ),
    ("turn/admission.py", "_admit_gates", "host rule on another provider"): ProviderRule(
        "writer",
        "raises",
        "writer's keeping_hosts preview and _check_hosts refuse the retained host rule first",
        writer_refusal=(CORE + "channel_backend.py", "_check_hosts"),
        branch_predicate="IF (backend_revision is None or not open_models(backend_revision.backend)) and await agent_host_rule(session, tenant_id, agent.id) is not None",
    ),
    ("turn/prepare.py", "bind_session_impl", "invalid origin while disabled"): ProviderRule(
        "writer",
        "raises",
        "writer checks backend enablement before saving",
        writer_refusal=(CORE + "channel_backend.py", "AgentBackendService._require_enabled"),
        branch_predicate="IF not fixed_plan_origin_allowed(admission.backend_revision_origin) and (not (admission.backend_revision_origin == 'agent' and deps.agent_backends and deps.channel_backends))",
    ),
    ("turn/prepare.py", "bind_session_impl", "no hosted preparation"): ProviderRule(
        "unchanged",
        "raises",
        "deployment-state: every savable profile has a hosted preparer; missing import is install state",
        branch_predicate="IF prepare is None",
    ),
}

PROVIDER_RULES: dict[tuple[str, str] | tuple[str, str, str], ProviderRule] = {
    **{(CORE + path, name): rule for (path, name), rule in _CORE_RULES.items()},
    **{(DRIVERS + path, name): rule for (path, name), rule in _DRIVER_RULES.items()},
    **{(PROFILES + path, name): rule for (path, name), rule in _PROFILE_RULES.items()},
    **_ADDED_RULES,
    **{(CORE + path, name, branch): rule for (path, name, branch), rule in _INLINE_RULES.items()},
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
    branch: str | None
    call: ast.Call


@dataclass(frozen=True)
class RuleCall:
    path: str
    function: str
    name: str
    expression: str
    returned: bool
    call: ast.Call


@dataclass
class ProductScan:
    candidates: dict[tuple[str, str], set[str]]
    sites: list[RefusalSite]
    calls: list[RuleCall]
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef]
    imports: dict[str, dict[str, str]]
    driver_builder_calls: int = 0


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
        return (name, str(reason.value), False) if reason.value == "backend_unsupported" else None
    return name, ast.unparse(reason), True


def _driver_package(path: str) -> str | None:
    match = re.search(r"^packages/mux/mux/drivers/([^/]+)/", path)
    return match.group(1) if match else None


def _module_name(path: str) -> str:
    parts = Path(path).with_suffix("").parts
    return ".".join(parts[2:]) if parts[0] == "packages" else ".".join(parts)


def _scan_product(root: Path = ROOT) -> ProductScan:
    scan = ProductScan({}, [], [], {}, {})

    class Visitor(ast.NodeVisitor):
        def __init__(self, path: str) -> None:
            self.path = path
            self.names: list[str] = []
            self.parents: list[ast.AST] = []

        def visit(self, node: ast.AST) -> None:
            self.parents.append(node)
            super().visit(node)
            self.parents.pop()

        def visit_ClassDef(self, node: ast.ClassDef) -> None:
            self.names.append(node.name)
            self.generic_visit(node)
            self.names.pop()

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.names.append(node.name)
            key = self.path, ".".join(self.names)
            scan.functions[key] = node
            if _provider_questions(node):
                scan.candidates.setdefault(key, set()).add("question")
            self.generic_visit(node)
            self.names.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
            if node.module is not None:
                imports = scan.imports.setdefault(self.path, {})
                for alias in node.names:
                    imports[alias.asname or alias.name] = f"{node.module}.{alias.name}"
            self.generic_visit(node)

        def visit_Import(self, node: ast.Import) -> None:
            imports = scan.imports.setdefault(self.path, {})
            for alias in node.names:
                imports[alias.asname or alias.name.split(".")[0]] = alias.name
            self.generic_visit(node)

        def visit_Call(self, node: ast.Call) -> None:
            if self.names:
                function = ".".join(self.names)
                parent = self.parents[-2] if len(self.parents) > 1 else None
                name = (
                    node.func.id
                    if isinstance(node.func, ast.Name)
                    else node.func.attr
                    if isinstance(node.func, ast.Attribute)
                    else ""
                )
                scan.calls.append(
                    RuleCall(
                        self.path,
                        function,
                        name,
                        ast.unparse(node.func),
                        isinstance(parent, ast.Return) and parent.value is node,
                        node,
                    )
                )
                refusal = _refusal_call(node)
                if refusal is not None:
                    exception, reason, nonliteral = refusal
                    branch = None
                    for ancestor in reversed(self.parents[:-1]):
                        if isinstance(ancestor, ast.If):
                            branch = "IF " + ast.unparse(ancestor.test)
                            break
                        if isinstance(ancestor, ast.ExceptHandler):
                            branch = "EXCEPT " + (
                                ast.unparse(ancestor.type) if ancestor.type is not None else "bare"
                            )
                            break
                        if isinstance(ancestor, (ast.FunctionDef, ast.AsyncFunctionDef)):
                            break
                    scan.sites.append(
                        RefusalSite(
                            self.path,
                            function,
                            exception,
                            reason,
                            nonliteral,
                            any(isinstance(ancestor, ast.Raise) for ancestor in self.parents[:-1]),
                            isinstance(parent, ast.Return) and parent.value is node,
                            branch,
                            node,
                        )
                    )
                    scan.candidates.setdefault((self.path, function), set()).add("refusal")
            self.generic_visit(node)

    for source in _production_python(root):
        path = source.relative_to(root).as_posix()
        Visitor(path).visit(ast.parse(source.read_text()))

    hand = {
        (CORE + "routine_sandbox.py", "provider_pin_matches_provider"),
        (CORE + "turn/runtime_manifest.py", "configuration_matches"),
        (PROFILES + "__init__.py", "runnable_selection"),
    }
    for key in hand:
        if key in scan.functions:
            scan.candidates.setdefault(key, set()).add("named question")
    for key in SWITCH_EXPORTS:
        if key in scan.functions:
            scan.candidates.setdefault(key, set()).add("export")

    # A returned core refusal is followed through callers. A caller that returns it
    # becomes a builder too; a caller that raises it is an inventory row only.
    core_builders = {
        (site.path, site.function)
        for site in scan.sites
        if site.returned and site.path.startswith(CORE)
    }
    for key, function in scan.functions.items():
        if not key[0].startswith(CORE):
            continue
        assigned = {
            target.id
            for node in ast.walk(function)
            if isinstance(node, ast.Assign)
            and any(
                site.call is node.value for site in scan.sites if (site.path, site.function) == key
            )
            for target in node.targets
            if isinstance(target, ast.Name)
        }
        if assigned and any(
            isinstance(node, ast.Return)
            and isinstance(node.value, ast.Name)
            and node.value.id in assigned
            for node in ast.walk(function)
        ):
            core_builders.add(key)
    pending = set(core_builders)
    while pending:
        builder_path, builder_function = pending.pop()
        leaf = builder_function.rsplit(".", 1)[-1]
        for call in scan.calls:
            if call.name != leaf:
                continue
            imported = scan.imports.get(call.path, {}).get(call.expression)
            if call.path != builder_path and imported != (_module_name(builder_path) + "." + leaf):
                continue
            key = call.path, call.function
            scan.candidates.setdefault(key, set()).add("core builder caller")
            if call.returned and key not in core_builders:
                core_builders.add(key)
                pending.add(key)

    driver_builders = {
        (site.path, site.function)
        for site in scan.sites
        if site.returned and _driver_package(site.path) is not None
    }
    for builder_path, builder_function in driver_builders:
        leaf = builder_function.rsplit(".", 1)[-1]
        package = _driver_package(builder_path)
        module = _module_name(builder_path)
        for call in scan.calls:
            if call.name != leaf:
                continue
            own_package = _driver_package(call.path) == package
            if own_package and (
                leaf == "refusal"
                and call.expression == "refusal"
                or leaf == "unsupported"
                and call.expression.endswith(".unsupported")
            ):
                scan.driver_builder_calls += 1
                continue
            imports = scan.imports.get(call.path, {})
            imported_function = imports.get(call.expression) == f"{module}.{leaf}"
            imported_class = any(
                call.expression.startswith(alias + ".") and target == f"{module}.Context"
                for alias, target in imports.items()
            )
            qualified = module in call.expression
            if imported_function or imported_class or qualified:
                scan.candidates.setdefault((call.path, call.function), set()).add(
                    "external driver builder caller"
                )
    return scan


def _provider_candidates(root: Path = ROOT) -> dict[tuple[str, str], set[str]]:
    return _scan_product(root).candidates


def _missing_export_rows(
    exports: dict[tuple[str, str], tuple[str, str]],
    rows: dict[tuple[str, ...], ProviderRule],
) -> set[tuple[str, str]]:
    return exports.keys() - {(path, name) for path, name, *_ in rows}


def test_provider_rule_inventory_matches_product() -> None:
    """Inline comparisons with a provider's name are outside this scan."""
    inventory = ast.parse(Path(__file__).read_text())
    for node in inventory.body:
        if not isinstance(node, ast.Assign) or not any(
            isinstance(target, ast.Name)
            and target.id
            in {"_CORE_RULES", "_DRIVER_RULES", "_PROFILE_RULES", "_ADDED_RULES", "_INLINE_RULES"}
            for target in node.targets
        ):
            continue
        assert isinstance(node.value, ast.Dict)
        keys = [
            ast.dump(key, include_attributes=False) for key in node.value.keys if key is not None
        ]
        assert len(keys) == len(set(keys)), "inventory has duplicate file/function rows"
    assert len(PROVIDER_RULES) == sum(
        len(rows)
        for rows in (_CORE_RULES, _DRIVER_RULES, _PROFILE_RULES, _ADDED_RULES, _INLINE_RULES)
    )
    scan = _scan_product()
    candidates = scan.candidates
    assert candidates.keys() == {(path, name) for path, name, *_ in PROVIDER_RULES}, (
        f"unlisted: {sorted(candidates.keys() - {(path, name) for path, name, *_ in PROVIDER_RULES})}; "
        f"gone: {sorted({(path, name) for path, name, *_ in PROVIDER_RULES} - candidates.keys())}"
    )
    assert SWITCH_EXPORTS.keys() <= candidates.keys()
    assert not _missing_export_rows(SWITCH_EXPORTS, PROVIDER_RULES)
    inline_functions = {(CORE + path, name) for path, name, _ in _INLINE_RULES}
    actual_inline = {
        (site.path, site.function, site.branch)
        for site in scan.sites
        if (site.path, site.function) in inline_functions
        and (site.exception != "AdmissionDenied" or site.reason == "backend_unsupported")
    }
    expected_inline = {
        (CORE + path, name, row.branch_predicate) for (path, name, _), row in _INLINE_RULES.items()
    }
    assert actual_inline == expected_inline, (
        f"new or missing inline refusal: {actual_inline ^ expected_inline}"
    )
    driver_builders = {
        (site.path, site.function)
        for site in scan.sites
        if site.returned and _driver_package(site.path) is not None
    }
    for key, row in PROVIDER_RULES.items():
        path, name = key[:2]
        assert row.classification in {
            "static",
            "runtime",
            "driver",
            "writer",
            "unchanged",
            "unrelated",
        }
        assert row.refuses in {"raises", "true", "false", "neither"}
        assert row.reason, f"{path}:{name} needs a checkable reason"
        if row.classification == "unchanged":
            assert row.reason.startswith(("stored-records: ", "deployment-state: "))
        if row.classification == "writer":
            assert row.writer_refusal is not None
            assert row.writer_refusal in scan.functions
        if (path, name) in driver_builders:
            assert row.classification == "driver"
            assert row.driver_gate == ("packages/mux/mux/contracts/admission.py", "admit")
            assert row.driver_gate in scan.functions
        if "refusal" in candidates[path, name] or "core builder caller" in candidates[path, name]:
            assert row.refuses == "raises", f"{path}:{name} constructs its refusal"
        elif "export" not in candidates[path, name]:
            assert row.refuses != "raises", f"{path}:{name} only answers a question"
        if len(key) == 2 and any(
            site.nonliteral for site in scan.sites if (site.path, site.function) == (path, name)
        ):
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
    scan = _scan_product(tmp_path)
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
    scan = _scan_product(tmp_path)
    assert "refusal" in scan.candidates[path, "build"]
    assert "core builder caller" in scan.candidates[path, "caller"]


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
    scan = _scan_product(tmp_path)
    assert "external driver builder caller" in scan.candidates[caller_path, "outside"]


def test_export_guard_finds_a_missing_row() -> None:
    exported = {(CORE + "planted.py", "exported"): (CORE + "planted.py", "caller")}
    assert _missing_export_rows(exported, {}) == {(CORE + "planted.py", "exported")}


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
