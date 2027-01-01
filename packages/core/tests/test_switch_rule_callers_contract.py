"""Inventory named provider rules across production Python.

This syntax scan does not follow values at run time. Its limits are a rebound or
shadowed builtin, a plain name whose value is not a class, a lookup by string
(including getattr and a module dictionary), and a framework that evaluates an
annotation.
In type positions a dotted name is accepted only when the tracked word is its
last part. Ellipsis is outside the grammar.
"""

from __future__ import annotations

import ast
import re
import tokenize
from collections import Counter, defaultdict
from dataclasses import dataclass, replace
from io import StringIO
from pathlib import Path
from typing import cast

import pytest

ROOT = Path(__file__).resolve().parents[3]


@dataclass(frozen=True)
class FixedCall:
    path: str
    function: str
    arguments: tuple[tuple[str, object], ...]
    branch: str | None = None
    in_test: bool = False
    count: int = 1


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
    ("channel_backend.py", "decide_turn_backend"): ProviderRule(
        "static",
        "raises",
        "a switch changes the agent choice; stored values and the provider profile decide the result",
    ),
    ("channel_backend.py", "agent_native_choice"): ProviderRule(
        "static",
        "neither",
        "saved agent preference selects the provider; switching that row changes the choice",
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
    ("continuity/watch_turn.py", "_require_one_toolset_each"): ProviderRule(
        "runtime", "raises", "the watch's agent lists a server's tools twice"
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
    ("provider_switch_rules.py", "dm_fact_signed"): ProviderRule(
        "static", "neither", "whether a DM routine's credential carries its signed facts"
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
    ("provider_switch_rules.py", "private_job_refusal"): ProviderRule(
        "static", "neither", "why a private job may not run on the proposed provider"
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
    ("turn/admission.py", "admission_channel_pin"): ProviderRule(
        "unchanged",
        "neither",
        "stored-records: saved channel pin, its origin and sharing history; an agent switch writes none",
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
    ("turn/contained_entrance.py", "contained_pair"): ProviderRule(
        "runtime", "raises", "A contained policy runs only as the run it was admitted for."
    ),
    ("turn/prepare.py", "bind_session_impl._checked"): ProviderRule(
        "runtime", "raises", "A provider that serves a contained kind must return its check."
    ),
    ("turn/gemini_deployment.py", "_contained_check"): ProviderRule(
        "runtime",
        "raises",
        "A contained run needs a template plan, its kind's rules and a signing secret.",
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
    ("workflows/tool_declarations.py", "tools_fit"): ProviderRule(
        "unrelated", "false", "contained step profile, not a model provider"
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
        "packages/adapters/cli/daimon/adapters/cli/commands/who_answers.py",
        "inspect_answer",
    ): ProviderRule(
        "unrelated",
        "raises",
        "operator preview's membership refusal uses the person and place, not the turn backend",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
        site_groups=(SiteGroup("preview membership", "unrelated", 1, 1),),
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn",
    ): ProviderRule(
        "runtime",
        "raises",
        "current DM access and membership",
        dynamic_reasons="membership_unavailable",
        site_groups=(
            SiteGroup("continuing turn access", "runtime", 2),
            SiteGroup("membership unavailable", "unrelated", 1, 1),
        ),
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._deliver_files.still_theirs",
    ): ProviderRule("runtime", "raises", "current DM recipient policy and delivery access"),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog.go_on",
    ): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: compares the current DM scope with the queued conversation scope",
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
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.require_insider",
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
    (CORE + "connector_relay.py", "record_connector_access"): ProviderRule(
        "runtime", "false", "current gate path and the local record's card and confirmation"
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
    (CORE + "turn/admission.py", "require_known_answer"): ProviderRule(
        "unrelated",
        "raises",
        "person and place answer refusal, the same on every turn backend",
        dynamic_reasons="membership_unavailable, several_agents, not_their_space, no_private_agent, or outside_private_place",
        site_groups=(SiteGroup("answer-rule refusal", "unrelated", 1, 1),),
    ),
    (CORE + "turn/admission.py", "turn_start_hold"): ProviderRule(
        "unrelated",
        "raises",
        "private-chat client hold before a turn backend is selected",
        site_groups=(SiteGroup("private client hold", "unrelated", 1),),
    ),
    (CORE + "turn/admission.py", "_tightened_hold"): ProviderRule(
        "unrelated", "raises", "current DM source hold", dynamic_reasons="client_requester"
    ),
    (CORE + "turn/admission.py", "decide_who_may"): ProviderRule(
        "unrelated",
        "raises",
        "current policy, membership, and source room",
        dynamic_reasons="membership_unavailable or invoker_not_allowed",
    ),
    (CORE + "turn/admission.py", "decide_next_input"): ProviderRule(
        "runtime", "raises", "current backend revision and configured providers"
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
    (CORE + "turn/output.py", "_refuse_repeated_output"): ProviderRule(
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
    (DRIVERS + "openai/_common.py", "Context.missing_capability_error"): ProviderRule(
        "driver",
        "raises",
        "none; capability named by driver caller; preview uses the capability gate",
        driver_gate=("packages/mux/mux/contracts/admission.py", "admit"),
    ),
    (DRIVERS + "selfhosted/context.py", "Context.missing_capability_error"): ProviderRule(
        "driver",
        "raises",
        "none; capability named by driver caller; preview uses the capability gate",
        driver_gate=("packages/mux/mux/contracts/admission.py", "admit"),
    ),
    (DRIVERS + "selfhosted/events.py", "refuse_missing_capabilities"): ProviderRule(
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
    (CORE + "stores/routines.py", "agent_private_job_refusal"): ProviderRule(
        "static", "neither", "saved private job's agent provider"
    ),
    (CORE + "stores/routines.py", "private_job_save_refusal"): ProviderRule(
        "static", "neither", "saved private job binding and agent provider"
    ),
    (CORE + "provider_switch_rules.py", "private_jobs_hosted"): ProviderRule(
        "unchanged",
        "neither",
        "deployment-state: whether private jobs run beside Managed Agents; no agent's switch sets it",
    ),
    (CORE + "provider_switch_rules.py", "shared_job_hint"): ProviderRule(
        "static", "neither", "words for a shared job whose read is already refused"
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
    (CORE + "routine_provider.py", "routine_fire_resolution"): ProviderRule(
        "static",
        "neither",
        "saved agent preference or place pin chooses the fire provider; a switch can change it",
    ),
    (CORE + "routine_provider.py", "place_resolution"): ProviderRule(
        "static",
        "neither",
        "saved agent preference is the fallback provider for a place; a switch can change it",
    ),
    (CORE + "provider_routine.py", "routine_sandbox_profile"): ProviderRule(
        "static",
        "neither",
        "saved revision profile feeds sandbox admission; a switch can change that profile",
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
            SiteGroup("current admission and spend", "runtime", 8, 2),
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
            SiteGroup("selected backend cannot enforce issued mail terms", "runtime", 1),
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
        "DaimonBot._run_watch_report.refuse_dm_report",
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
        "deliver_dm_report.still_due",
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
        "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
        "_answerer.answer.standing",
    ): ProviderRule("unrelated", "raises", "current membership lookup"),
    (
        "packages/adapters/slack/daimon/adapters/slack/watch_access.py",
        "require_watch_post_access",
    ): ProviderRule("runtime", "raises", "current watch owner and delivery access"),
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
    ): ProviderRule(
        "unchanged",
        "raises",
        "stored-records: checks the private conversation and saved continuation reason",
    ),
    ("packages/core/daimon/core/continuity/watch_turn.py", "pause_for_lost_access"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    ("packages/core/daimon/core/continuity/watch_turn.py", "require_watch_send"): ProviderRule(
        "runtime", "raises", "current watch owner, delivery, or turn state"
    ),
    ("packages/core/daimon/core/direct_messages.py", "_nothing_may_leave"): ProviderRule(
        "runtime", "raises", "current private conversation permission and agent choice"
    ),
    ("packages/core/daimon/core/direct_messages.py", "admit_cold_dm"): ProviderRule(
        "runtime", "raises", "current private conversation permission and agent choice"
    ),
    ("packages/core/daimon/core/direct_messages.py", "require_dm_turn_grant"): ProviderRule(
        "unrelated", "raises", "current groups of the person, independent of provider choice"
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
    ("packages/core/daimon/core/headless_runner.py", "run_turn_impl"): ProviderRule(
        "runtime", "raises", "a saved deciding session must be replaced before any provider request"
    ),
    (
        "packages/core/daimon/core/headless_runner.py",
        "run_turn_impl._assemble_session",
    ): ProviderRule("runtime", "raises", "current turn or delivery state"),
    ("packages/core/daimon/core/sessions.py", "_mail_decision_session"): ProviderRule(
        "runtime",
        "raises",
        "requires the deciding step's signed mail server and an eligible agent and place",
    ),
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
    ("packages/core/daimon/core/turn/openai_environment.py", "_refuse_pending_setup"): ProviderRule(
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
    (
        "packages/core/daimon/core/turn/contained_dispatch.py",
        "ContainedDispatch._deciding",
    ): ProviderRule(
        "runtime", "raises", "a private run that was not proven for its checked request"
    ),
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

_UNCOUNTED_RULES: dict[tuple[str, str], ProviderRule] = {
    **{(CORE + path, name): rule for (path, name), rule in _CORE_RULES.items()},
    **{(DRIVERS + path, name): rule for (path, name), rule in _DRIVER_RULES.items()},
    **{(PROFILES + path, name): rule for (path, name), rule in _PROFILE_RULES.items()},
    **_ADDED_RULES,
    **_EXTRA_RULES,
    **_SPECIAL_RULES,
}

_SITE_COUNTS = {
    (
        "packages/adapters/cli/daimon/adapters/cli/commands/who_answers.py",
        "inspect_answer",
    ): (1, 1),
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
        "DaimonBot._run_watch_report.refuse_dm_report",
    ): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn",
    ): (3, 1),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._deliver_files.still_theirs",
    ): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog.go_on",
    ): (1, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/commands/direct_messages.py",
        "DirectMessageCog._turn_card.build.still_allowed",
    ): (2, 0),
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
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "_watch_of"): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "deliver_dm_report"): (
        2,
        0,
    ),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.guild_id",
    ): (4, 1),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.still_open",
    ): (2, 0),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.require_insider",
    ): (2, 1),
    (
        "packages/adapters/discord/daimon/adapters/discord/watch_delivery.py",
        "deliver_dm_report.still_due",
    ): (1, 0),
    ("packages/adapters/discord/daimon/adapters/discord/watch_delivery.py", "open_report_thread"): (
        5,
        0,
    ),
    (
        "packages/adapters/slack/daimon/adapters/slack/app.py",
        "SlackApp._run_continuation_turn_observed",
    ): (2, 0),
    (
        "packages/adapters/slack/daimon/adapters/slack/direct_messages.py",
        "_answerer.answer.standing",
    ): (1, 0),
    (
        "packages/adapters/slack/daimon/adapters/slack/watch_access.py",
        "require_watch_post_access",
    ): (1, 0),
    ("packages/adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._require_watch_owner"): (
        2,
        0,
    ),
    ("packages/adapters/teams/daimon/adapters/teams/app.py", "TeamsApp._run_continuation"): (2, 0),
    (
        "packages/adapters/teams/daimon/adapters/teams/app.py",
        "TeamsApp._run_turn_observed_guarded",
    ): (2, 1),
    ("packages/adapters/web/daimon/adapters/web/turns.py", "WebTurns._admitted"): (2, 2),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "WebWatchRunner.run"): (2, 0),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_owner"): (1, 0),
    ("packages/adapters/web/daimon/adapters/web/watch_runner.py", "_report_chat"): (2, 0),
    ("packages/core/daimon/core/agent_chat_turns.py", "admit_agent_chat"): (1, 0),
    ("packages/core/daimon/core/channel_backend.py", "_kept_backend"): (2, 0),
    ("packages/core/daimon/core/channel_backend.py", "check_backend"): (3, 0),
    ("packages/core/daimon/core/channel_backend.py", "require_current_tariff"): (2, 0),
    (
        "packages/core/daimon/core/continuity/private_chats.py",
        "dispatch_private_continuations.run",
    ): (3, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "pause_for_lost_access"): (1, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "require_watch_send"): (3, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "_require_one_toolset_each"): (1, 0),
    ("packages/core/daimon/core/continuity/watch_turn.py", "validate_watch_snapshot"): (1, 0),
    ("packages/core/daimon/core/direct_messages.py", "_nothing_may_leave"): (1, 0),
    ("packages/core/daimon/core/direct_messages.py", "admit_cold_dm"): (1, 0),
    ("packages/core/daimon/core/direct_messages.py", "require_dm_turn_grant"): (1, 0),
    ("packages/core/daimon/core/direct_messages.py", "start_cold_dm"): (1, 0),
    ("packages/core/daimon/core/door_comparison.py", "require_current_permission"): (1, 0),
    ("packages/core/daimon/core/door_comparison.py", "require_room_reader"): (2, 0),
    ("packages/core/daimon/core/door_private.py", "private_reader_grant"): (1, 0),
    ("packages/core/daimon/core/headless_runner.py", "run_turn_impl"): (1, 0),
    ("packages/core/daimon/core/headless_runner.py", "run_turn_impl._assemble_session"): (1, 0),
    ("packages/core/daimon/core/sessions.py", "_mail_decision_session"): (1, 0),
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
    ("packages/core/daimon/core/selfhosted_models.py", "load_turn_setup"): (3, 0),
    ("packages/core/daimon/core/shared_threads.py", "resolve_shared_thread"): (1, 0),
    ("packages/core/daimon/core/thread_models.py", "step_revision"): (1, 0),
    ("packages/core/daimon/core/thread_models.py", "step_selection"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "Admission.__post_init__"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates"): (11, 2),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.read_retained"): (3, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.resolve_preference"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.take_step_model"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_admit_gates.verify_origin"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_backend_refusal"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "_refuse_managed_fallback"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_require_agent_action"): (2, 2),
    ("packages/core/daimon/core/turn/admission.py", "require_known_answer"): (1, 1),
    ("packages/core/daimon/core/turn/admission.py", "turn_start_hold"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_require_backend_origin"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "_tightened_hold"): (1, 1),
    ("packages/core/daimon/core/turn/admission.py", "decide_who_may"): (4, 1),
    ("packages/core/daimon/core/turn/admission.py", "decide_next_input"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "require_current_spend"): (2, 1),
    ("packages/core/daimon/core/turn/admission.py", "require_run_agent"): (2, 0),
    ("packages/core/daimon/core/turn/admission.py", "require_tool_limits_hold"): (1, 0),
    ("packages/core/daimon/core/turn/admission.py", "require_turn_start"): (1, 1),
    ("packages/core/daimon/core/turn/daily_model_cap.py", "CappedFlashAccounting.before_attempt"): (
        1,
        0,
    ),
    ("packages/core/daimon/core/turn/contained_dispatch.py", "ContainedDispatch._deciding"): (1, 0),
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
    ("packages/core/daimon/core/turn/gemini_deployment.py", "_contained_check"): (2, 0),
    ("packages/core/daimon/core/turn/contained_entrance.py", "contained_pair"): (2, 0),
    ("packages/core/daimon/core/turn/prepare.py", "bind_session_impl._checked"): (1, 0),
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
    ("packages/core/daimon/core/turn/gemini_prepare.py", "_prepare_gemini_turn"): (11, 0),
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
    ("packages/core/daimon/core/turn/openai_environment.py", "_refuse_pending_setup"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_recorded_id"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "_reread"): (1, 0),
    ("packages/core/daimon/core/turn/openai_environment.py", "tenant_environment"): (2, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_check_spec"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_create"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "_prepare_with_runtime"): (1, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "prepare_openai"): (2, 0),
    ("packages/core/daimon/core/turn/openai_host.py", "runtime_for"): (3, 0),
    ("packages/core/daimon/core/turn/output.py", "OutputAuthorization.check"): (1, 0),
    ("packages/core/daimon/core/turn/output.py", "_refuse_repeated_output"): (2, 1),
    ("packages/core/daimon/core/turn/output.py", "audience_output_check.check"): (2, 0),
    ("packages/core/daimon/core/turn/output.py", "audience_output_check.check.check_space"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "_shared_thread"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "bind_session"): (1, 0),
    ("packages/core/daimon/core/turn/prepare.py", "bind_session_impl"): (3, 0),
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
    ("packages/mux/mux/drivers/openai/_common.py", "Context.missing_capability_error"): (1, 0),
    ("packages/mux/mux/drivers/openai/actions.py", "content"): (1, 0),
    ("packages/mux/mux/drivers/openai/actions.py", "translate"): (5, 0),
    ("packages/mux/mux/drivers/selfhosted/__init__.py", "SelfHostedDriver.extension"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/__init__.py", "SelfHostedDriver.skills"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/context.py", "Context.missing_capability_error"): (1, 0),
    ("packages/mux/mux/drivers/selfhosted/events.py", "agent_tool_policy"): (5, 0),
    ("packages/mux/mux/drivers/selfhosted/events.py", "refuse_missing_capabilities"): (1, 0),
}

# Counts are copied into each function row; mixed rows keep their labelled entries.
PROVIDER_RULES = {
    key: replace(
        rule, site_groups=(SiteGroup("all sites", rule.classification, *_SITE_COUNTS[key]),)
    )
    if key in _SITE_COUNTS and not rule.site_groups
    else rule
    for key, rule in _UNCOUNTED_RULES.items()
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
        if any(kw.arg is None for kw in call.keywords):
            return name, "**kwargs", True
        return None
    if isinstance(reason, ast.Constant):
        return name, str(reason.value), False
    return name, ast.unparse(reason), True


def _driver_package(path: str) -> str | None:
    match = re.search(r"^packages/mux/mux/drivers/([^/]+)/", path)
    return match.group(1) if match else None


REFUSAL_CLASSES = frozenset({"AdmissionDenied", "BackendUnsupported", "UnsupportedCapability"})
_REFUSAL_DEFINITIONS = {
    (CORE + "turn/errors.py", "AdmissionDenied"),
    (CORE + "channel_backend.py", "BackendUnsupported"),
    ("packages/mux/mux/contracts/errors.py", "UnsupportedCapability"),
}


@dataclass(frozen=True)
class FormUse:
    path: str
    function: str
    name: str
    form: str
    line: int


@dataclass(frozen=True)
class KnownForm:
    count: int
    reason: str


@dataclass
class ClosedScan:
    candidates: dict[tuple[str, str], set[str]]
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef]
    sites: list[RefusalSite]
    other_forms: Counter[tuple[str, str, str, str]]
    builders: set[tuple[str, str]]
    builder_definitions: list[tuple[str, str, ast.FunctionDef | ast.AsyncFunctionDef]]
    driver_builder_calls: int
    calls: list[RuleCall]
    fixed_violations: list[FormUse]
    word_violations: list[FormUse]
    type_violations: list[FormUse]
    binding_violations: list[FormUse]


def _tree_locations(
    path: str,
    tree: ast.AST,
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef],
    definitions: dict[tuple[str, str], list[ast.FunctionDef | ast.AsyncFunctionDef]],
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
            definitions.setdefault(key, []).append(node)
            if _provider_questions(node):
                candidates.setdefault(key, set()).add("question")
        for child in ast.iter_child_nodes(node):
            locate(child, node)
        if entered:
            names.pop()

    locate(tree)
    return parents, scopes


def _char_position(lines: list[str], node: ast.AST, *, end: bool = False) -> tuple[int, int]:
    """Convert an AST UTF-8 byte column to tokenize's character column."""
    line = cast(int, getattr(node, "end_lineno" if end else "lineno"))
    column = cast(int, getattr(node, "end_col_offset" if end else "col_offset"))
    return line, len(lines[line - 1].encode("utf-8")[:column].decode("utf-8"))


def _source_lines(source: str) -> list[str]:
    """Use the same physical-line boundaries as the Python tokenizer."""
    reader = StringIO(source).readline
    return list(iter(reader, ""))


def _has_future_annotations(tree: ast.Module) -> bool:
    """Only a genuine leading future statement postpones annotations."""
    body = tree.body
    if (
        body
        and isinstance(body[0], ast.Expr)
        and isinstance(body[0].value, ast.Constant)
        and isinstance(body[0].value.value, str)
    ):
        body = body[1:]
    for node in body:
        if not isinstance(node, ast.ImportFrom) or node.module != "__future__" or node.level:
            break
        if any(alias.name == "annotations" for alias in node.names):
            return True
    return False


def _definition_name_position(
    source: str, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef
) -> tuple[int, int]:
    lines = _source_lines(source)
    start = _char_position(lines, node)
    return next(
        token.start
        for token in tokenize.generate_tokens(StringIO(source).readline)
        if token.type == tokenize.NAME and token.string == node.name and token.start >= start
    )


def _dotted_type_name(expression: ast.AST) -> bool:
    if isinstance(expression, ast.Name):
        return True
    return isinstance(expression, ast.Attribute) and _dotted_type_name(expression.value)


TYPE_GRAMMAR: dict[str, frozenset[type[ast.expr]]] = {
    "name": frozenset({ast.Name, ast.Attribute}),
    "except": frozenset({ast.Name, ast.Attribute, ast.Tuple}),
    "isinstance": frozenset({ast.Name, ast.Attribute, ast.Tuple, ast.BinOp}),
    "union-name": frozenset({ast.Name, ast.Attribute, ast.BinOp}),
    "annotation": frozenset({ast.Name, ast.Attribute, ast.Subscript, ast.BinOp, ast.Constant}),
    "annotation-argument": frozenset(
        {ast.Name, ast.Attribute, ast.Subscript, ast.BinOp, ast.Constant, ast.List, ast.Tuple}
    ),
}


def _type_leaves(expression: ast.AST, position: str) -> set[ast.Name | ast.Attribute] | None:
    """Parse one type position; None means the whole expression is outside its grammar."""
    if type(expression) not in TYPE_GRAMMAR[position]:
        return None
    if isinstance(expression, (ast.Name, ast.Attribute)) and _dotted_type_name(expression):
        if any(
            isinstance(part, ast.Name)
            and part.id in REFUSAL_CLASSES
            or isinstance(part, ast.Attribute)
            and part.attr in REFUSAL_CLASSES
            for part in ast.walk(expression)
            if part is not expression
        ):
            return None
        return {expression} if _last_identifier(expression) in REFUSAL_CLASSES else set()
    if position in {"except", "isinstance"} and isinstance(expression, ast.Tuple):
        parts = [_type_leaves(part, "name") for part in expression.elts]
    elif (
        position in {"isinstance", "union-name"}
        and isinstance(expression, ast.BinOp)
        and isinstance(expression.op, ast.BitOr)
    ):
        parts = [
            _type_leaves(expression.left, "union-name"),
            _type_leaves(expression.right, "union-name"),
        ]
    elif position in {"annotation", "annotation-argument"} and isinstance(
        expression, ast.Subscript
    ):
        parts = [
            _type_leaves(expression.value, "name"),
            _type_leaves(expression.slice, "annotation-argument"),
        ]
    elif position == "annotation-argument" and isinstance(expression, ast.List):
        parts = [_type_leaves(part, "annotation") for part in expression.elts]
    elif position == "annotation-argument" and isinstance(expression, ast.Tuple):
        parts = [_type_leaves(part, "annotation-argument") for part in expression.elts]
    elif (
        position in {"annotation", "annotation-argument"}
        and isinstance(expression, ast.BinOp)
        and isinstance(expression.op, ast.BitOr)
    ):
        parts = [
            _type_leaves(expression.left, "annotation"),
            _type_leaves(expression.right, "annotation"),
        ]
    elif (
        position in {"annotation", "annotation-argument"}
        and isinstance(expression, ast.Constant)
        and (expression.value is None or isinstance(expression.value, str))
    ):
        return set()
    else:
        return None
    found: set[ast.Name | ast.Attribute] = set()
    for part in parts:
        if part is None:
            return None
        found.update(part)
    return found


def _enclosing_function(
    node: ast.AST, parents: dict[ast.AST, ast.AST]
) -> ast.FunctionDef | ast.AsyncFunctionDef | None:
    current = parents.get(node)
    while current is not None:
        if isinstance(current, (ast.FunctionDef, ast.AsyncFunctionDef)):
            return current
        current = parents.get(current)
    return None


def _direct_form(call: ast.Call, parents: dict[ast.AST, ast.AST]) -> tuple[bool, bool]:
    """An awaited call or conditional branch stands where its enclosing form stands."""
    current: ast.AST = call
    while True:
        parent = parents.get(current)
        if (
            isinstance(parent, ast.Await)
            and parent.value is current
            or isinstance(parent, ast.IfExp)
            and current in (parent.body, parent.orelse)
        ):
            current = parent
        else:
            return (
                isinstance(parent, ast.Raise) and parent.exc is current,
                isinstance(parent, ast.Return) and parent.value is current,
            )


def _closed_scan(root: Path = ROOT, additions: dict[str, str] | None = None) -> ClosedScan:
    """Find refusal sites and builder words without resolving Python bindings."""
    trees: list[
        tuple[
            str,
            str,
            ast.AST,
            dict[ast.AST, ast.AST],
            dict[ast.AST, str],
            set[ast.Name | ast.Attribute],
        ]
    ] = []
    functions: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef] = {}
    definitions: dict[tuple[str, str], list[ast.FunctionDef | ast.AsyncFunctionDef]] = {}
    candidates: dict[tuple[str, str], set[str]] = {}
    type_violations: list[FormUse] = []
    binding_violations: list[FormUse] = []
    sources = {
        source.relative_to(root).as_posix(): source.read_text()
        for source in _production_python(root)
    }
    sources.update(additions or {})
    for path, source in sources.items():
        source_lines = _source_lines(source)
        tree = ast.parse(source)
        parents, scopes = _tree_locations(path, tree, functions, definitions, candidates)
        type_references: set[ast.Name | ast.Attribute] = set()
        invalid_type_references: set[ast.Name | ast.Attribute] = set()
        has_future_annotations = _has_future_annotations(tree)
        for node in ast.walk(tree):
            annotation: ast.AST | None = None
            position = "annotation"
            if isinstance(node, ast.arg):
                annotation = node.annotation
            elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                annotation = node.returns
            elif isinstance(node, ast.AnnAssign):
                annotation = node.annotation
            elif isinstance(node, ast.ExceptHandler):
                annotation = node.type
                position = "except"
            elif isinstance(node, ast.MatchClass):
                annotation = node.cls
                position = "name"
            elif (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Name)
                and node.func.id in {"isinstance", "issubclass"}
            ):
                if len(node.args) > 1:
                    annotation = node.args[1]
                position = "isinstance"
            if annotation is not None:
                tracked_nodes = [
                    part
                    for part in ast.walk(annotation)
                    if isinstance(part, (ast.Name, ast.Attribute))
                    and _last_identifier(part) in REFUSAL_CLASSES
                ]
                tracked_strings = [
                    part
                    for part in ast.walk(annotation)
                    if isinstance(part, ast.Constant)
                    and isinstance(part.value, str)
                    and any(
                        re.search(rf"\b{re.escape(name)}\b", part.value) for name in REFUSAL_CLASSES
                    )
                ]
                if not (tracked_nodes or tracked_strings):
                    continue
                leaves = _type_leaves(annotation, position)
                valid_call = not (
                    position == "isinstance"
                    and isinstance(node, ast.Call)
                    and (
                        len(node.args) != 2
                        or any(isinstance(arg, ast.Starred) for arg in node.args)
                        or bool(node.keywords)
                    )
                )
                node_line = _char_position(source_lines, node)[0]
                if leaves is None or not valid_call:
                    invalid_type_references.update(tracked_nodes)
                    type_violations.append(
                        FormUse(
                            path,
                            scopes[node],
                            "refusal class",
                            f"invalid {position} type grammar",
                            node_line,
                        )
                    )
                else:
                    type_references.update(leaves)
                if position == "annotation" and not has_future_annotations:
                    type_violations.append(
                        FormUse(
                            path,
                            scopes[node],
                            "refusal class",
                            "add from __future__ import annotations",
                            node_line,
                        )
                    )
        type_references.difference_update(invalid_type_references)
        trees.append((path, source, tree, parents, scopes, type_references))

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

    calls = [
        (path, node, parents, scopes)
        for path, _, tree, parents, scopes, _ in trees
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
    ]
    builder_nodes: set[ast.FunctionDef | ast.AsyncFunctionDef] = {
        function
        for _, call, parents, _ in calls
        if _last_identifier(call.func) in REFUSAL_CLASSES and _direct_form(call, parents)[1]
        if (function := _enclosing_function(call, parents)) is not None
    }
    builder_nodes.update(
        node
        for key in _ASSIGNED_RETURN_BUILDERS
        for node in definitions.get(key, [])
        if _assigned_return_shape(node)
    )
    while True:
        builder_names = {node.name for node in builder_nodes}
        added = {
            function
            for _, call, parents, _ in calls
            if _last_identifier(call.func) in builder_names and _direct_form(call, parents)[1]
            if (function := _enclosing_function(call, parents)) is not None
        } - builder_nodes
        if not added:
            break
        builder_nodes.update(added)

    builder_definitions = [
        (path, qualified, node)
        for (path, qualified), nodes in definitions.items()
        for node in nodes
        if node in builder_nodes
    ]
    builders = {(path, qualified) for path, qualified, _ in builder_definitions}
    for key in builders:
        candidates.setdefault(key, set()).add("builder")
    builder_names = {node.name for _, _, node in builder_definitions}
    driver_packages: dict[str, set[str]] = defaultdict(set)
    for path, _, node in builder_definitions:
        package = _driver_package(path)
        if package is not None:
            driver_packages[node.name].add(package)

    sites: list[RefusalSite] = []
    forms: Counter[tuple[str, str, str, str]] = Counter()
    word_violations: list[FormUse] = []
    driver_calls = 0

    def record_form(
        path: str, function: str, name: str, form: str, position: tuple[int, int]
    ) -> None:
        key = path, function, name, form
        forms[key] += 1

    for path, source, tree, parents, scopes, type_references in trees:
        lines = _source_lines(source)
        tokens = [
            token
            for token in tokenize.generate_tokens(StringIO(source).readline)
            if token.type == tokenize.NAME and token.string in builder_names | REFUSAL_CLASSES
        ]
        allowed_builder_tokens: set[tuple[int, int, str]] = set()
        allowed_class_tokens: set[tuple[int, int, str]] = set()
        classified_class_tokens: set[tuple[int, int, str]] = set()
        direct_without_row: set[tuple[int, int, str]] = set()
        call_words: set[tuple[int, int, str]] = set()
        aliased_words: set[tuple[int, int, str]] = set()
        import_words: set[tuple[int, int, str]] = set()
        definition_words: set[tuple[int, int, str]] = set()
        seen_class_definitions: set[tuple[str, str]] = set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                if node.name in REFUSAL_CLASSES:
                    binding_violations.append(
                        FormUse(
                            path,
                            scopes[node],
                            node.name,
                            "function definition binds class word",
                            node.lineno,
                        )
                    )
                if node.name in builder_names:
                    position = (*_definition_name_position(source, node), node.name)
                    if node in builder_nodes:
                        allowed_builder_tokens.add(position)
                    else:
                        definition_words.add(position)
            elif isinstance(node, ast.ClassDef) and node.name in REFUSAL_CLASSES:
                position = (*_definition_name_position(source, node), node.name)
                classified_class_tokens.add(position)
                key = path, scopes[node]
                if key in _REFUSAL_DEFINITIONS and key not in seen_class_definitions:
                    allowed_class_tokens.add(position)
                else:
                    record_form(
                        path, scopes[node], node.name, "extra class definition", position[:2]
                    )
                    binding_violations.append(
                        FormUse(
                            path, scopes[node], node.name, "extra class definition", node.lineno
                        )
                    )
                seen_class_definitions.add(key)
            elif (
                isinstance(node, ast.Name)
                and node.id in REFUSAL_CLASSES
                and isinstance(node.ctx, (ast.Store, ast.Del))
            ):
                binding_violations.append(
                    FormUse(path, scopes[node], node.id, "assignment binds class word", node.lineno)
                )
            elif (
                isinstance(node, ast.Attribute)
                and node.attr in REFUSAL_CLASSES
                and isinstance(node.ctx, (ast.Store, ast.Del))
            ):
                binding_violations.append(
                    FormUse(
                        path, scopes[node], node.attr, "attribute binds class word", node.lineno
                    )
                )
            elif isinstance(node, ast.arg) and node.arg in REFUSAL_CLASSES:
                binding_violations.append(
                    FormUse(path, scopes[node], node.arg, "parameter binds class word", node.lineno)
                )
            elif isinstance(node, ast.ExceptHandler) and node.name in REFUSAL_CLASSES:
                binding_violations.append(
                    FormUse(
                        path, scopes[node], node.name, "except alias binds class word", node.lineno
                    )
                )
            elif isinstance(node, ast.alias) and (
                node.asname in REFUSAL_CLASSES
                or node.name in REFUSAL_CLASSES
                and node.asname is not None
            ):
                binding_violations.append(
                    FormUse(
                        path,
                        scopes[node],
                        node.asname or node.name,
                        "import alias binds class word",
                        node.lineno,
                    )
                )
            elif isinstance(node, (ast.MatchAs, ast.MatchStar)) and node.name in REFUSAL_CLASSES:
                binding_violations.append(
                    FormUse(path, scopes[node], node.name, "pattern binds class word", node.lineno)
                )
            elif isinstance(node, ast.MatchMapping) and node.rest in REFUSAL_CLASSES:
                binding_violations.append(
                    FormUse(path, scopes[node], node.rest, "pattern binds class word", node.lineno)
                )
            elif isinstance(node, (ast.Global, ast.Nonlocal)):
                for name in set(node.names) & REFUSAL_CLASSES:
                    binding_violations.append(
                        FormUse(path, scopes[node], name, "scope declares class word", node.lineno)
                    )
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                for token in tokens:
                    position = (*token.start, token.string)
                    if not (
                        _char_position(lines, node)
                        <= token.start
                        < _char_position(lines, node, end=True)
                    ):
                        continue
                    plain_import = isinstance(node, ast.ImportFrom) and any(
                        alias.name == token.string
                        and alias.asname is None
                        and token.start == _char_position(lines, alias)
                        for alias in node.names
                    )
                    aliased = any(
                        alias.asname is not None
                        and _char_position(lines, alias)
                        <= token.start
                        < _char_position(lines, alias, end=True)
                        for alias in node.names
                    )
                    if token.string in builder_names:
                        if plain_import and (
                            token.string not in driver_packages
                            or _driver_package(path) in driver_packages[token.string]
                        ):
                            allowed_builder_tokens.add(position)
                        elif aliased:
                            aliased_words.add(position)
                        else:
                            import_words.add(position)
                    if token.string in REFUSAL_CLASSES:
                        classified_class_tokens.add(position)
                        if plain_import:
                            allowed_class_tokens.add(position)
                        else:
                            record_form(
                                path,
                                scopes[node],
                                token.string,
                                "alias" if aliased else "import path",
                                token.start,
                            )
        for node in ast.walk(tree):
            if not isinstance(node, (ast.Name, ast.Attribute)):
                continue
            name = _last_identifier(node)
            if name not in REFUSAL_CLASSES:
                continue
            line, column = _char_position(lines, node, end=isinstance(node, ast.Attribute))
            position = (
                line,
                column - len(name) if isinstance(node, ast.Attribute) else column,
                name,
            )
            classified_class_tokens.add(position)
            if node in type_references:
                allowed_class_tokens.add(position)
                continue
            function = scopes[node]
            parent = parents.get(node)
            if isinstance(parent, ast.Call) and parent.func is node:
                direct_raise, direct_return = _direct_form(parent, parents)
                refusal = _refusal_call(parent)
                reason = refusal[1] if refusal is not None else None
                nonliteral = refusal[2] if refusal is not None else False
                sites.append(
                    RefusalSite(
                        path, function, name, reason, nonliteral, direct_raise, direct_return
                    )
                )
                candidates.setdefault((path, function), set()).add("refusal")
                if not (direct_raise or direct_return):
                    record_form(path, function, name, "indirect call", position[:2])
            else:
                record_form(
                    path,
                    function,
                    name,
                    type(parent).__name__ if parent else "module",
                    position[:2],
                )

        for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
            name = _last_identifier(call.func)
            if name not in builder_names:
                continue
            func = call.func
            assert func.end_lineno is not None and func.end_col_offset is not None
            line, column = _char_position(lines, func, end=True)
            position = (line, column - len(name), name)
            call_words.add(position)
            direct_raise, direct_return = _direct_form(call, parents)
            function = scopes[call]
            if not (direct_raise or direct_return):
                sites.append(RefusalSite(path, function, name, None, False, False, False))
                candidates.setdefault((path, function), set()).add("refusal")
                continue
            if name in driver_packages and _driver_package(path) in driver_packages[name]:
                allowed_builder_tokens.add(position)
                driver_calls += 1
            elif name in driver_packages:
                continue
            elif (path, function) in PROVIDER_RULES:
                allowed_builder_tokens.add(position)
                sites.append(
                    RefusalSite(path, function, name, None, False, direct_raise, direct_return)
                )
                candidates.setdefault((path, function), set()).add("refusal")
            else:
                direct_without_row.add(position)
                sites.append(
                    RefusalSite(path, function, name, None, False, direct_raise, direct_return)
                )
                candidates.setdefault((path, function), set()).add("refusal")

        for token in tokens:
            position = (*token.start, token.string)
            name = token.string
            if name in REFUSAL_CLASSES and (
                position in allowed_class_tokens or position in classified_class_tokens
            ):
                continue
            if name not in builder_names and name in REFUSAL_CLASSES:
                form = "unrecognized refusal class word"
            elif position in allowed_builder_tokens:
                continue
            else:
                form = ""
            enclosing = [
                (qualified, node)
                for (file, qualified), nodes in definitions.items()
                if file == path
                for node in nodes
                if _char_position(lines, node)
                <= token.start
                < _char_position(lines, node, end=True)
            ]
            function = max(enclosing, key=lambda item: len(item[0]), default=("", None))[0]
            if form:
                pass
            elif position in direct_without_row:
                form = "builder call needs row"
            elif name in driver_packages and _driver_package(path) not in driver_packages[name]:
                form = "driver builder outside package"
            elif position in aliased_words:
                form = "alias"
            elif position in import_words:
                form = "builder import path"
            elif position in definition_words:
                form = "builder name reused in definition"
            elif position in call_words:
                form = "indirect call"
            else:
                form = "word outside direct form"
            record_form(path, function, name, form, token.start)
            word_violations.append(FormUse(path, function, name, form, token.start[0]))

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
    for path, _, tree, _, scopes, _ in trees:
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
        builder_definitions,
        driver_calls,
        recorded_calls,
        fixed_violations,
        word_violations,
        type_violations,
        binding_violations,
    )


def _last_identifier(node: ast.AST) -> str | None:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return None


# Existing assigned-then-return builders. The reference forms themselves are
# recorded with file, function, form, count, and reason in _KNOWN_OTHER_FORMS.
_ASSIGNED_RETURN_BUILDERS = {(CORE + "turn/output.py", "_refuse_repeated_output")}


_KNOWN_OTHER_FORMS_TEXT = """\
packages/adapters/web/daimon/adapters/web/turns.py||AdmissionDenied|Tuple|1|stores a refusal class in the existing caught-error tuple
packages/adapters/web/daimon/adapters/web/turns.py|WebTurns._admitted|AdmissionDenied|indirect call|1|passes a refusal to the card helper instead of raising it
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|AdmissionDenied|Dict|1|existing refusal class to cause mapping
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|BackendUnsupported|Dict|1|existing refusal class to cause mapping
packages/core/daimon/core/channel_backend.py|backend_refusal_causes|UnsupportedCapability|Dict|1|existing refusal class to cause mapping
packages/core/daimon/core/turn/output.py|_refuse_repeated_output|AdmissionDenied|indirect call|1|existing assign then return refusal builder
packages/core/daimon/core/turn/unattended_capabilities.py|StepSessionRefused|AdmissionDenied|ClassDef|1|a workflow step's refusal that its executor tells apart, recorded as any admission refusal
"""


def _known_other_forms() -> dict[tuple[str, str, str, str], KnownForm]:
    rows = [line.split("|", 5) for line in _KNOWN_OTHER_FORMS_TEXT.splitlines()]
    known = {
        (path, function, name, form): KnownForm(int(count), reason)
        for path, function, name, form, count, reason in rows
    }
    assert len(known) == len(rows), "duplicate known reference form"
    return known


_KNOWN_OTHER_FORMS = _known_other_forms()

_SHARED_DRIVER_BUILDER = {
    (DRIVERS + "openai/_common.py", "Context.missing_capability_error"),
    (DRIVERS + "selfhosted/context.py", "Context.missing_capability_error"),
}


def _provider_candidates(root: Path = ROOT) -> dict[tuple[str, str], set[str]]:
    return _closed_scan(root).candidates


def _missing_export_rows(
    exports: dict[tuple[str, str], tuple[str, str]],
    rows: dict[tuple[str, ...], ProviderRule],
) -> set[tuple[str, str]]:
    return exports.keys() - {(path, name) for path, name, *_ in rows}


def _assert_known_forms(
    scan: ClosedScan,
    known: dict[tuple[str, str, str, str], KnownForm],
    rows: dict[tuple[str, str], ProviderRule] | None = None,
) -> None:
    listed_rows = PROVIDER_RULES if rows is None else rows
    assert all(name in REFUSAL_CLASSES for _, _, name, _ in known), (
        "use a direct form: builder names have no listed exceptions"
    )
    expected = Counter({key: value.count for key, value in known.items()})
    assert not scan.binding_violations, (
        "use a direct form; remove the alias or remove the tracked class binding: "
        f"{scan.binding_violations[:5]}"
    )
    assert not scan.type_violations, (
        f"{'add from __future__ import annotations' if any(use.form.startswith('add from') for use in scan.type_violations) else 'use the closed type grammar'}: "
        f"{scan.type_violations[:5]}"
    )
    definitions_by_name: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for path, qualified, node in scan.builder_definitions:
        definitions_by_name[node.name].append((path, qualified))
    repeated = {
        name: entries
        for name, entries in definitions_by_name.items()
        if len(entries) > 1
        and not (
            name == "missing_capability_error"
            and len(entries) == 2
            and set(entries) == _SHARED_DRIVER_BUILDER
        )
    }
    assert not (repeated or definitions_by_name.keys() & REFUSAL_CLASSES), (
        "give this builder a name nothing else uses: "
        f"duplicates={repeated}, class names={definitions_by_name.keys() & REFUSAL_CLASSES}"
    )
    new_builders = {
        node.name
        for path, qualified, node in scan.builder_definitions
        if (path, qualified) not in listed_rows
    }
    collisions = [
        use
        for use in scan.word_violations
        if use.name in new_builders and use.form == "word outside direct form"
    ]
    assert not collisions, (
        f"give this builder a name nothing else uses: {collisions[:5]} ({len(collisions)} uses)"
    )
    new = scan.other_forms - expected
    stale = expected - scan.other_forms
    if new or stale:
        forms = {key[3] for key in new}
        if "driver builder outside package" in forms:
            fix = "keep the driver builder inside its package"
        elif "alias" in forms:
            fix = "remove the alias and use a plain import"
        elif "builder import path" in forms:
            fix = "import the builder with from module import name"
        elif "builder name reused in definition" in forms:
            fix = "give this builder a name nothing else uses"
        elif "builder call needs row" in forms:
            fix = "add a row for the direct builder call"
        elif any(form.startswith("invalid ") for form in forms):
            fix = "use the closed type grammar or list the existing form"
        else:
            fix = "use a direct form"
        raise AssertionError(f"{fix}: new={new}; stale={stale}")
    assert all(entry.reason for entry in known.values())


def _assert_site_counts(scan: ClosedScan, expected: dict[tuple[str, str], tuple[int, int]]) -> None:
    actual: dict[tuple[str, str], list[int]] = defaultdict(lambda: [0, 0])
    for site in scan.sites:
        counts = actual[site.path, site.function]
        counts[0] += 1
        counts[1] += site.nonliteral
    assert {key: tuple(value) for key, value in actual.items()} == expected, (
        "add a row or update its exact site count"
    )


def _assert_fixed_call_counts(scan: ClosedScan) -> None:
    for (_, name), row in PROVIDER_RULES.items():
        if not row.fixed_calls:
            continue
        short = name.rsplit(".", 1)[-1]
        actual = Counter(
            (call.path, call.function)
            for call in scan.calls
            if call.name == short and call.expression == short
        )
        listed: Counter[tuple[str, str]] = Counter()
        for fixed in row.fixed_calls:
            listed[fixed.path, fixed.function] += fixed.count
        assert actual == listed, f"fixed call count changed for {name}: {actual} != {listed}"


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
    """Check every named refusal, type reference, and closed type position."""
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
    _assert_known_forms(scan, _KNOWN_OTHER_FORMS)
    assert scan.functions.keys() >= _ASSIGNED_RETURN_BUILDERS
    assert all(
        any(
            (path, qualified) == key and _assigned_return_shape(node)
            for path, qualified, node in scan.builder_definitions
        )
        for key in _ASSIGNED_RETURN_BUILDERS
    )
    assert scan.candidates.keys() == PROVIDER_RULES.keys(), (
        f"unlisted: {sorted(scan.candidates.keys() - PROVIDER_RULES.keys())}; "
        f"gone: {sorted(PROVIDER_RULES.keys() - scan.candidates.keys())}"
    )
    assert SWITCH_EXPORTS.keys() <= scan.candidates.keys()
    assert not _missing_export_rows(SWITCH_EXPORTS, PROVIDER_RULES)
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
    _assert_fixed_call_counts(scan)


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
    ("packages/core/daimon/core/direct_messages.py", "private_job_refusal"),
    ("packages/core/daimon/core/direct_messages.py", "dm_turn_profile_supported"),
    ("packages/core/daimon/core/continuity/timers.py", "wake_profile_supported"),
    ("packages/core/daimon/core/routine_sandbox.py", "provider_pin_matches_provider"),
    ("packages/core/daimon/core/turn/unattended.py", "automatic_native_tools_refused"),
    ("packages/core/daimon/core/turn/unattended_capabilities.py", "session_skills_allowed"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_refusal"),
    ("packages/core/daimon/core/stores/routines.py", "private_job_save_refusal"),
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
    (CORE + "channel_backend.py", "decide_turn_backend"): (
        CORE + "channel_backend.py",
        "resolve_turn_backend",
    ),
    (CORE + "turn/admission.py", "admission_channel_pin"): (
        CORE + "turn/admission.py",
        "_admit_gates",
    ),
    (CORE + "provider_switch_rules.py", "private_job_provider_allowed"): (
        CORE + "provider_switch_rules.py",
        "provider_dm_binding_enabled",
    ),
    (CORE + "stores/routines.py", "agent_private_job_refusal"): (
        CORE + "stores/routines.py",
        "private_job_save_refusal",
    ),
    (CORE + "stores/routines.py", "private_job_save_refusal"): (
        CORE + "stores/routines.py",
        "_private_can_run",
    ),
    (CORE + "provider_switch_rules.py", "private_job_refusal"): (
        CORE + "direct_messages.py",
        "_run_dm_fire",
    ),
    (CORE + "provider_switch_rules.py", "private_jobs_hosted"): (
        CORE + "fire/run.py",
        "_fire_dm",
    ),
    (CORE + "provider_switch_rules.py", "shared_job_hint"): (
        CORE + "door_routine.py",
        "decide_private_read",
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
    (CORE + "provider_switch_rules.py", "dm_fact_signed"): (
        CORE + "mcp_auth.py",
        "mint_agent_mcp_token",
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
    (CORE + "routine_provider.py", "routine_fire_resolution"): (
        CORE + "routine_provider.py",
        "routine_fire_provider",
    ),
    (CORE + "routine_provider.py", "place_resolution"): (
        CORE + "routine_provider.py",
        "place_provider",
    ),
    (CORE + "channel_backend.py", "agent_native_choice"): (
        CORE + "channel_backend.py",
        "agent_native_provider",
    ),
    (CORE + "provider_routine.py", "routine_sandbox_profile"): (
        CORE + "provider_routine.py",
        "with_routine_sandbox",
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


def test_live_backend_selection_locks_then_decides_then_records() -> None:
    tree = ast.parse((ROOT / CORE / "channel_backend.py").read_text())
    functions = {
        node.name: node
        for node in tree.body
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    }
    live = functions["resolve_turn_backend"]
    calls = [
        (node.lineno, node.func.id)
        for node in ast.walk(live)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    ]
    sequence = [
        name for _, name in sorted(calls) if name in {"decide_turn_backend", "_record_turn_backend"}
    ]
    assert sequence == ["decide_turn_backend", "_record_turn_backend"]
    record_callers: list[str] = []
    for path in sorted([*ROOT.glob("packages/**/*.py"), *ROOT.glob("apps/**/*.py")]):
        relative = path.relative_to(ROOT).as_posix()
        if "/tests/" in relative:
            continue
        source = path.read_text()
        if "_record_turn_backend" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            if isinstance(node, ast.Call) and _last_identifier(node.func) == "_record_turn_backend":
                record_callers.append(relative)
    assert record_callers == [CORE + "channel_backend.py"]
    lock = next(
        node.lineno
        for node in ast.walk(live)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "lock_policy_writes_shared"
    )
    assert lock < next(line for line, name in calls if name == "decide_turn_backend")
    for name in ("resolve_turn_backend", "decide_turn_backend", "_record_turn_backend"):
        writes = [
            node
            for node in ast.walk(functions[name])
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "put_config_revision"
        ]
        assert len(writes) == (1 if name == "_record_turn_backend" else 0)


@pytest.mark.parametrize(
    "path,function",
    [
        ("channel_backend.py", "thread_follow"),
        ("channel_backend.py", "effective_thread_backend"),
        ("continuity/timers.py", "provider_at_fire"),
        ("routine_provider.py", "place_provider"),
        ("routine_provider.py", "place_resolution"),
        ("routine_provider.py", "routine_fire_provider"),
        ("routine_provider.py", "routine_fire_resolution"),
        ("channel_backend.py", "agent_native_choice"),
        ("provider_routine.py", "routine_sandbox_profile"),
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
    with pytest.raises(AssertionError, match="keep the driver builder inside its package"):
        _assert_known_forms(scan, {})


def test_driver_builder_attribute_outside_its_package_fails(tmp_path: Path) -> None:
    driver = tmp_path / "packages/mux/mux/drivers/planted/context.py"
    driver.parent.mkdir(parents=True)
    driver.write_text(
        "class Context:\n    def missing_capability_error(self):\n"
        "        return UnsupportedCapability('no')\n"
    )
    caller_path = CORE + "planted.py"
    caller = tmp_path / caller_path
    caller.parent.mkdir(parents=True)
    caller.write_text("def outside(context):\n    raise context.missing_capability_error()\n")
    scan = _closed_scan(tmp_path)
    assert (
        scan.other_forms[
            caller_path, "outside", "missing_capability_error", "driver builder outside package"
        ]
        == 1
    )
    with pytest.raises(AssertionError, match="keep the driver builder inside its package"):
        _assert_known_forms(scan, {})


def test_builder_word_counts_without_an_import(tmp_path: Path) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text("def refusal():\n    return AdmissionDenied(reason='backend_unsupported')\n")
    caller_path = CORE + "unbound.py"
    (tmp_path / caller_path).write_text("def other():\n    raise refusal()\n")
    scan = _closed_scan(tmp_path)
    assert (caller_path, "other") in scan.candidates
    assert scan.other_forms[caller_path, "other", "refusal", "builder call needs row"] == 1


def test_builder_word_counts_with_a_plain_import(tmp_path: Path) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text("def refusal():\n    return AdmissionDenied(reason='backend_unsupported')\n")
    caller_path = CORE + "caller.py"
    (tmp_path / caller_path).write_text(
        "from unrelated.reexport import refusal\ndef other():\n    raise refusal()\n"
    )
    scan = _closed_scan(tmp_path)
    assert (caller_path, "other") in scan.candidates


@pytest.mark.parametrize("imported", [True, False])
def test_builder_attribute_counts_with_or_without_module_import(
    tmp_path: Path, imported: bool
) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text("def refusal():\n    return AdmissionDenied(reason='backend_unsupported')\n")
    caller_path = CORE + "caller.py"
    source = "import daimon.core.builder\n" if imported else ""
    (tmp_path / caller_path).write_text(source + "def other(mod):\n    raise mod.refusal()\n")
    scan = _closed_scan(tmp_path)
    assert (caller_path, "other") in scan.candidates
    assert scan.other_forms[caller_path, "other", "refusal", "builder call needs row"] == 1


@pytest.mark.parametrize(
    "source",
    [
        "from daimon.core.builder import refusal as renamed\n",
        "from unrelated import refusal as renamed\n",
    ],
)
def test_builder_name_alias_import_fails(tmp_path: Path, source: str) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text("def refusal():\n    return AdmissionDenied(reason='backend_unsupported')\n")
    caller = tmp_path / CORE / "caller.py"
    caller.write_text(source)
    scan = _closed_scan(tmp_path)
    with pytest.raises(AssertionError, match="remove the alias"):
        _assert_known_forms(scan, {})


def test_plain_builder_import_survives_another_aliased_import(tmp_path: Path) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text(
        "def refuse_one():\n    return AdmissionDenied(reason='backend_unsupported')\n"
    )
    caller = tmp_path / CORE / "caller.py"
    caller.write_text("from elsewhere import refuse_one, other as alias\n")
    assert not _closed_scan(tmp_path).other_forms


def test_builder_word_in_string_or_comment_is_not_a_name(tmp_path: Path) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text(
        "def refuse_one():\n    return AdmissionDenied(reason='backend_unsupported')\n"
    )
    caller = tmp_path / CORE / "caller.py"
    caller.write_text("# refuse_one\ntext = 'refuse_one'\n")
    assert not _closed_scan(tmp_path).other_forms


def test_unrelated_same_name_function_violates_word_rule(tmp_path: Path) -> None:
    builder = tmp_path / CORE / "builder.py"
    builder.parent.mkdir(parents=True)
    builder.write_text("def refusal():\n    return AdmissionDenied(reason='backend_unsupported')\n")
    caller_path = CORE + "caller.py"
    (tmp_path / caller_path).write_text(
        "def refusal():\n    return None\ndef other():\n    raise refusal()\n"
    )
    scan = _closed_scan(tmp_path)
    assert (caller_path, "other") in scan.candidates
    with pytest.raises(AssertionError, match="give this builder a name nothing else uses"):
        _assert_known_forms(scan, {})


def test_method_builder_name_collision_fails(tmp_path: Path) -> None:
    driver = tmp_path / DRIVERS / "planted/context.py"
    driver.parent.mkdir(parents=True)
    driver.write_text(
        "class Context:\n"
        "    def missing_capability_error(self):\n"
        "        return UnsupportedCapability('no')\n"
    )
    caller_path = CORE + "caller.py"
    (tmp_path / caller_path).parent.mkdir(parents=True)
    (tmp_path / caller_path).write_text(
        "class Other:\n    def missing_capability_error(self):\n        return None\n"
    )
    scan = _closed_scan(tmp_path)
    with pytest.raises(AssertionError, match="keep the driver builder inside its package"):
        _assert_known_forms(scan, {})


@pytest.fixture(scope="module")
def planted_word_scan() -> ClosedScan:
    """One scan of the real tree with independent, in-memory counterexamples."""
    fixed_path = CORE + "turn/run.py"
    source = (ROOT / fixed_path).read_text()
    function = next(
        node
        for name, node in _named_functions(ast.parse(source))
        if name == "run_prepared_turn_impl.persisted"
    )
    first = function.body[0]
    lines = source.splitlines(keepends=True)
    lines.insert(
        first.lineno - 1, " " * first.col_offset + "wake_profile_supported(None, 'planted')\n"
    )
    admission_path = CORE + "turn/admission.py"
    admission_source = (ROOT / admission_path).read_text()
    return _closed_scan(
        ROOT,
        {
            DRIVERS + "selfhosted/planted_helper.py": (
                "from mux.drivers.selfhosted.events import refuse_missing_capabilities\n"
                "def wrap(parts, missing):\n"
                "    error = refuse_missing_capabilities(parts, missing)\n"
                "    return error\n"
            ),
            CORE + "planted_wrapper_caller.py": (
                "from mux.drivers.selfhosted.planted_helper import wrap\n"
                "def use():\n    raise wrap([], ['cap'])\n"
            ),
            CORE + "planted_reexport.py": (
                "from mux.drivers.selfhosted import completions\n"
                "def use():\n    raise completions.refuse_missing_capabilities([], ['cap'])\n"
            ),
            CORE + "planted_parent.py": (
                "from daimon.core import turn\n"
                "def _planted_return_backend_refusal():\n"
                "    return turn.admission._backend_refusal(None, None, None)\n"
            ),
            CORE + "planted_alias.py": (
                "from daimon.core.turn.admission import _backend_refusal as alias\n"
            ),
            CORE + "planted_value.py": "def use():\n    return consume(_backend_refusal)\n",
            CORE + "planted_await_assignment.py": (
                "from daimon.core.continuity.watch_turn import pause_for_lost_access\n"
                "async def use():\n"
                "    error = await pause_for_lost_access(None, None)\n"
                "    raise error\n"
            ),
            CORE + "planted_await_without_row.py": (
                "from daimon.core.continuity.watch_turn import pause_for_lost_access\n"
                "async def use():\n    raise await pause_for_lost_access(None, None)\n"
            ),
            CORE + "planted_conditional_without_row.py": (
                "def use(flag):\n"
                "    raise AdmissionDenied(reason='backend_unsupported') if flag else RuntimeError()\n"
            ),
            CORE + "planted_class_collection.py": (
                "PLANTED_CAUSES = {AdmissionDenied: 'planted'}\n"
            ),
            CORE + "planted_isinstance_call.py": (
                "def use(value):\n"
                "    return isinstance(value, type(AdmissionDenied(reason='backend_unsupported')))\n"
            ),
            CORE + "planted_except_call.py": (
                "def use():\n"
                "    try:\n        pass\n"
                "    except (AdmissionDenied(reason='backend_unsupported'),):\n"
                "        pass\n"
            ),
            CORE + "planted_annotation_call.py": (
                "from __future__ import annotations\nfrom typing import Annotated\n"
                "def use(value: Annotated[int, AdmissionDenied(reason='backend_unsupported')]):\n"
                "    return value\n"
            ),
            CORE + "planted_type_rebinding.py": (
                "def use(value):\n"
                "    if isinstance(value, (cls := AdmissionDenied)):\n"
                "        raise cls(reason='backend_unsupported')\n"
            ),
            CORE
            + "planted_import_module.py": "import daimon.core.turn.admission._backend_refusal\n",
            CORE + "planted_from_module.py": (
                "from daimon.core.turn.admission._backend_refusal import unrelated\n"
            ),
            CORE + "planted_class.py": (
                "class Holder:\n"
                "    if True:\n"
                "        def _refuse_branch(self):\n"
                "            return AdmissionDenied(reason='backend_unsupported')\n"
                "    def use(self):\n"
                "        raise self._refuse_branch()\n"
            ),
            CORE + "planted_collision.py": (
                "def fresh_refusal():\n"
                "    return AdmissionDenied(reason='backend_unsupported')\n"
                "def unrelated():\n"
                "    fresh_refusal = object()\n"
            ),
            CORE
            + "planted_kwargs.py": "def refuse(**kwargs):\n    raise AdmissionDenied(**kwargs)\n",
            admission_path: (
                admission_source
                + "\nif False:\n"
                + "    def _backend_refusal():\n"
                + "        return None\n"
            ),
            fixed_path: "".join(lines),
        },
    )


@pytest.mark.parametrize(
    "path,function,name,form,fix",
    [
        (
            DRIVERS + "selfhosted/planted_helper.py",
            "wrap",
            "refuse_missing_capabilities",
            "indirect call",
            "use a direct form",
        ),
        (
            CORE + "planted_reexport.py",
            "use",
            "refuse_missing_capabilities",
            "driver builder outside package",
            "keep the driver builder inside its package",
        ),
        (
            CORE + "planted_parent.py",
            "_planted_return_backend_refusal",
            "_backend_refusal",
            "builder call needs row",
            "add a row",
        ),
        (
            CORE + "planted_alias.py",
            "",
            "_backend_refusal",
            "alias",
            "remove the alias",
        ),
        (
            CORE + "planted_value.py",
            "use",
            "_backend_refusal",
            "word outside direct form",
            "use a direct form",
        ),
        (
            CORE + "planted_await_assignment.py",
            "use",
            "pause_for_lost_access",
            "indirect call",
            "use a direct form",
        ),
        (
            CORE + "planted_await_without_row.py",
            "use",
            "pause_for_lost_access",
            "builder call needs row",
            "add a row",
        ),
        (
            CORE + "planted_class_collection.py",
            "",
            "AdmissionDenied",
            "Dict",
            "use a direct form",
        ),
        (
            CORE + "planted_isinstance_call.py",
            "use",
            "AdmissionDenied",
            "indirect call",
            "use a direct form",
        ),
        (
            CORE + "planted_except_call.py",
            "use",
            "AdmissionDenied",
            "indirect call",
            "use a direct form",
        ),
        (
            CORE + "planted_annotation_call.py",
            "use",
            "AdmissionDenied",
            "indirect call",
            "use a direct form",
        ),
        (
            CORE + "planted_type_rebinding.py",
            "use",
            "AdmissionDenied",
            "NamedExpr",
            "use a direct form",
        ),
        (
            CORE + "planted_import_module.py",
            "",
            "_backend_refusal",
            "builder import path",
            "import the builder with from module import name",
        ),
        (
            CORE + "planted_from_module.py",
            "",
            "_backend_refusal",
            "builder import path",
            "import the builder with from module import name",
        ),
        (
            CORE + "turn/admission.py",
            "_backend_refusal",
            "_backend_refusal",
            "builder name reused in definition",
            "give this builder a name nothing else uses",
        ),
        (
            CORE + "planted_class.py",
            "Holder.use",
            "_refuse_branch",
            "builder call needs row",
            "add a row",
        ),
        (
            CORE + "planted_collision.py",
            "unrelated",
            "fresh_refusal",
            "word outside direct form",
            "give this builder a name nothing else uses",
        ),
    ],
)
def test_word_rule_rejects_in_memory_production_additions(
    planted_word_scan: ClosedScan, path: str, function: str, name: str, form: str, fix: str
) -> None:
    scan = planted_word_scan
    key = path, function, name, form
    assert scan.other_forms[key] == 1
    if path.endswith(
        ("planted_isinstance_call.py", "planted_except_call.py", "planted_annotation_call.py")
    ):
        assert any(
            (site.path, site.function, site.exception) == (path, function, "AdmissionDenied")
            for site in scan.sites
        )
    if path.endswith("planted_class.py"):
        assert (path, "Holder._refuse_branch") in scan.builders
    if path.endswith("planted_helper.py"):
        assert (path, "wrap") not in scan.builders
    focused = Counter({item: entry.count for item, entry in _KNOWN_OTHER_FORMS.items()})
    focused[key] = scan.other_forms[key]
    only_this_word = [
        use for use in scan.word_violations if (use.path, use.function, use.name, use.form) == key
    ]
    with pytest.raises(AssertionError, match=fix):
        _assert_known_forms(
            replace(
                scan,
                other_forms=focused,
                word_violations=only_this_word,
                type_violations=[],
            ),
            _KNOWN_OTHER_FORMS,
        )


def test_second_builder_name_fails_with_row_and_count_present() -> None:
    path = CORE + "planted_second_builder.py"
    key = path, "_backend_refusal"
    scan = _closed_scan(
        ROOT,
        {
            path: (
                "def _backend_refusal():\n"
                "    return AdmissionDenied(reason='backend_unsupported')\n"
            )
        },
    )
    rows = {
        **PROVIDER_RULES,
        key: ProviderRule(
            "runtime",
            "raises",
            "planted second builder",
            site_groups=(SiteGroup("all sites", "runtime", 1),),
        ),
    }
    counts = {**_SITE_COUNTS, key: (1, 0)}
    assert scan.candidates.keys() == rows.keys()
    _assert_site_counts(scan, counts)
    with pytest.raises(AssertionError, match="give this builder a name nothing else uses"):
        _assert_known_forms(scan, _KNOWN_OTHER_FORMS, rows)


def test_listed_class_forms_survive_blank_lines_above_each_site() -> None:
    paths = (
        {path for path, _, _, _ in _KNOWN_OTHER_FORMS}
        | {path for path, _ in _REFUSAL_DEFINITIONS}
        | {path for path, _ in _SHARED_DRIVER_BUILDER}
        | {path for path, _ in _ASSIGNED_RETURN_BUILDERS}
    )
    additions = {path: "\n\n" + (ROOT / path).read_text() for path in paths}
    scan = _closed_scan(ROOT, additions)
    _assert_known_forms(scan, _KNOWN_OTHER_FORMS)
    assert scan.builders >= _ASSIGNED_RETURN_BUILDERS


def test_fixed_call_count_rejects_a_third_call_in_memory(
    planted_word_scan: ClosedScan,
) -> None:
    with pytest.raises(AssertionError, match="fixed call count changed"):
        _assert_fixed_call_counts(planted_word_scan)


def test_unpacked_refusal_reason_is_a_nonliteral_site_in_memory(
    planted_word_scan: ClosedScan,
) -> None:
    path = CORE + "planted_kwargs.py"
    site = next(
        site for site in planted_word_scan.sites if (site.path, site.function) == (path, "refuse")
    )
    assert site.reason == "**kwargs" and site.nonliteral
    relevant = [
        site
        for site in planted_word_scan.sites
        if (site.path, site.function) in _SITE_COUNTS or site.path == path
    ]
    with pytest.raises(AssertionError, match="add a row or update its exact site count"):
        _assert_site_counts(replace(planted_word_scan, sites=relevant), _SITE_COUNTS)


def test_conditional_refusal_without_row_fails_in_memory(planted_word_scan: ClosedScan) -> None:
    path = CORE + "planted_conditional_without_row.py"
    site = next(
        site for site in planted_word_scan.sites if (site.path, site.function) == (path, "use")
    )
    assert site.raised and site.reason == "backend_unsupported"
    relevant = [
        site
        for site in planted_word_scan.sites
        if (site.path, site.function) in _SITE_COUNTS or site.path == path
    ]
    with pytest.raises(AssertionError, match="add a row or update its exact site count"):
        _assert_site_counts(replace(planted_word_scan, sites=relevant), _SITE_COUNTS)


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
        "def f(value):\n    return isinstance(value, (AdmissionDenied, BackendUnsupported))\n",
        "def f(value):\n    return isinstance(value, errors.AdmissionDenied)\n",
        "from __future__ import annotations\n"
        "def f(value: AdmissionDenied) -> AdmissionDenied:\n    return value\n",
        "from __future__ import annotations\nfrom typing import Annotated\n"
        "def f(value: Annotated[AdmissionDenied | BackendUnsupported, UnsupportedCapability]):\n"
        "    return value\n",
    ],
)
def test_plain_refusal_references_need_no_row(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    assert not scan.other_forms


@pytest.mark.parametrize(
    "source",
    [
        "def f(x):\n    return issubclass(x, AdmissionDenied | BackendUnsupported)\n",
        "def f():\n    try:\n        pass\n    except (AdmissionDenied, BackendUnsupported):\n        pass\n",
        "def f(x):\n    match x:\n        case AdmissionDenied():\n            pass\n",
        "from __future__ import annotations\nfrom typing import Callable\n"
        "def f(x: Callable[[AdmissionDenied], BackendUnsupported | None]) -> 'AdmissionDenied':\n"
        "    return x\n",
    ],
)
def test_closed_type_grammar_accepts_each_shape(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    _assert_known_forms(scan, {})


@pytest.mark.parametrize(
    "source",
    [
        "def f():\n    try:\n        pass\n    except type(AdmissionDenied(reason='x')):\n        pass\n",
        "def f():\n    try:\n        pass\n    except AdmissionDenied[int]:\n        pass\n",
        "def f(x):\n    return isinstance(x, type(AdmissionDenied(reason='x')))\n",
        "def f(x):\n    return issubclass(x, type(AdmissionDenied(reason='x')))\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied, object)\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied, classinfo=object)\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied | (BackendUnsupported,))\n",
        "from __future__ import annotations\n"
        "def f(x: list[AdmissionDenied(reason='x')]):\n    return x\n",
    ],
)
def test_closed_type_grammar_rejects_other_shapes(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    with pytest.raises(AssertionError, match="use the closed type grammar"):
        _assert_known_forms(scan, {})


def test_type_grammar_checks_every_expression_kind() -> None:
    """The scan's whitelist covers every expression kind in the running Python AST."""
    examples: dict[type[ast.expr], str] = {
        ast.Attribute: "errors.AdmissionDenied",
        ast.Await: "await AdmissionDenied",
        ast.BinOp: "AdmissionDenied | BackendUnsupported",
        ast.BoolOp: "AdmissionDenied or Other",
        ast.Call: "make(AdmissionDenied)",
        ast.Compare: "AdmissionDenied == Other",
        ast.Constant: "'AdmissionDenied'",
        ast.Dict: "{AdmissionDenied: Other}",
        ast.DictComp: "{AdmissionDenied: x for x in values}",
        ast.FormattedValue: "f'{AdmissionDenied}'",
        ast.GeneratorExp: "(AdmissionDenied for x in values)",
        ast.IfExp: "AdmissionDenied if flag else Other",
        ast.JoinedStr: "f'{AdmissionDenied}'",
        ast.Lambda: "lambda: AdmissionDenied",
        ast.List: "[AdmissionDenied]",
        ast.ListComp: "[AdmissionDenied for x in values]",
        ast.Name: "AdmissionDenied",
        ast.NamedExpr: "(name := AdmissionDenied)",
        ast.Set: "{AdmissionDenied}",
        ast.SetComp: "{AdmissionDenied for x in values}",
        ast.Slice: "values[AdmissionDenied:Other]",
        ast.Starred: "(*AdmissionDenied,)",
        ast.Subscript: "list[AdmissionDenied]",
        ast.Tuple: "(AdmissionDenied,)",
        ast.UnaryOp: "~AdmissionDenied",
        ast.Yield: "(yield AdmissionDenied)",
        ast.YieldFrom: "(yield from AdmissionDenied)",
    }
    discovered: set[type[ast.expr]] = set()
    pending = [ast.expr]
    while pending:
        parent = pending.pop()
        for child in parent.__subclasses__():
            if child not in discovered:
                discovered.add(child)
                pending.append(child)
    # Legacy constructors create Constant nodes and cannot occur as their own node kind.
    legacy = {
        kind
        for kind in discovered
        if kind.__name__ in {"Bytes", "Ellipsis", "NameConstant", "Num", "Str"}
    }
    assert discovered - legacy == examples.keys(), "add an example for the new ast.expr kind"

    # Every recursive slot in _type_leaves, plus the dotted-name value slot.
    child_slots = {
        "name": {"Attribute.value": "name"},
        "except": {"Attribute.value": "name", "Tuple.elts": "name"},
        "isinstance": {
            "Attribute.value": "name",
            "Tuple.elts": "name",
            "BinOp.left": "union-name",
            "BinOp.right": "union-name",
        },
        "union-name": {
            "Attribute.value": "name",
            "BinOp.left": "union-name",
            "BinOp.right": "union-name",
        },
        "annotation": {
            "Attribute.value": "name",
            "Subscript.value": "name",
            "Subscript.slice": "annotation-argument",
            "BinOp.left": "annotation",
            "BinOp.right": "annotation",
        },
        "annotation-argument": {
            "Attribute.value": "name",
            "Subscript.value": "name",
            "Subscript.slice": "annotation-argument",
            "List.elts": "annotation",
            "Tuple.elts": "annotation-argument",
            "BinOp.left": "annotation",
            "BinOp.right": "annotation",
        },
    }
    assert child_slots.keys() == TYPE_GRAMMAR.keys()
    grammar_tree = ast.parse(Path(__file__).read_text())
    grammar_function = next(
        node
        for node in grammar_tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_type_leaves"
    )
    recursive_calls = [
        node
        for node in ast.walk(grammar_function)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "_type_leaves"
    ]
    asserted_slots = {
        (slot, child_position)
        for slots in child_slots.values()
        for slot, child_position in slots.items()
        if slot != "Attribute.value"
    }
    assert len(recursive_calls) == len(asserted_slots), "record every recursive grammar slot"
    dotted_function = next(
        node
        for node in grammar_tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_dotted_type_name"
    )
    dotted_calls = [
        node
        for node in ast.walk(dotted_function)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "_dotted_type_name"
    ]
    assert len(dotted_calls) == len(
        {slot for slots in child_slots.values() for slot in slots if slot == "Attribute.value"}
    ), "record every dotted-name child slot"

    def name(value: str) -> ast.Name:
        return ast.Name(id=value, ctx=ast.Load())

    def wrapped(slot: str, child: ast.expr) -> ast.expr:
        if slot == "Attribute.value":
            return ast.Attribute(value=child, attr="AdmissionDenied", ctx=ast.Load())
        if slot == "Subscript.value":
            return ast.Subscript(value=child, slice=name("AdmissionDenied"), ctx=ast.Load())
        if slot == "Subscript.slice":
            return ast.Subscript(value=name("list"), slice=child, ctx=ast.Load())
        if slot == "List.elts":
            return ast.List(elts=[child], ctx=ast.Load())
        if slot == "Tuple.elts":
            return ast.Tuple(elts=[child], ctx=ast.Load())
        if slot == "BinOp.left":
            return ast.BinOp(left=child, op=ast.BitOr(), right=name("Other"))
        if slot == "BinOp.right":
            return ast.BinOp(left=name("Other"), op=ast.BitOr(), right=child)
        raise AssertionError(f"record the wrapper for {slot}")

    for kind in discovered - legacy:
        tree = ast.parse("value = " + examples[kind])
        expression = next(node for node in ast.walk(tree) if type(node) is kind)
        neutral_tree = ast.parse(
            "value = "
            + examples[kind]
            .replace("AdmissionDenied", "Other")
            .replace("BackendUnsupported", "Other")
        )
        neutral = next(node for node in ast.walk(neutral_tree) if type(node) is kind)
        for position, allowed in TYPE_GRAMMAR.items():
            result = _type_leaves(expression, position)
            assert (result is not None) == (kind in allowed), (kind.__name__, position)
            for slot, child_position in child_slots[position].items():
                # An attribute of a tracked class is intentionally outside the grammar.
                child = neutral if slot == "Attribute.value" else expression
                assert (_type_leaves(wrapped(slot, child), position) is not None) == (
                    _type_leaves(child, child_position) is not None
                ), (kind.__name__, position, slot)

    union_positions = {
        position for position, allowed in TYPE_GRAMMAR.items() if ast.BinOp in allowed
    }
    for operator_kind in ast.operator.__subclasses__():
        for position in union_positions:
            union = ast.BinOp(left=name("AdmissionDenied"), op=operator_kind(), right=name("Other"))
            assert (_type_leaves(union, position) is not None) == (operator_kind is ast.BitOr), (
                operator_kind.__name__,
                position,
            )

    for value, annotation_only in (
        (None, True),
        ("AdmissionDenied", True),
        (1, False),
        (True, False),
        (b"AdmissionDenied", False),
        (Ellipsis, False),
    ):
        for position in TYPE_GRAMMAR:
            assert (_type_leaves(ast.Constant(value=value), position) is not None) == (
                annotation_only and position in {"annotation", "annotation-argument"}
            ), (value, position)

    nested_test = ast.parse("isinstance(value, AdmissionDenied)", mode="eval").body
    for position, slots in child_slots.items():
        assert _type_leaves(nested_test, position) is None
        for slot in slots:
            assert _type_leaves(wrapped(slot, nested_test), position) is None, (position, slot)


@pytest.mark.parametrize(
    "source",
    [
        "def f(x):\n    return isinstance(*x, AdmissionDenied)\n",
        "def f(x):\n    return issubclass(*x, AdmissionDenied)\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied | [BackendUnsupported])\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied | (BackendUnsupported,))\n",
        "def f(x):\n    return isinstance(x, AdmissionDenied.base)\n",
        "from __future__ import annotations\ndef f(x: list[AdmissionDenied | ...]):\n    return x\n",
        "from .__future__ import annotations\ndef f(x: AdmissionDenied):\n    return x\n",
        "x = 1\nfrom __future__ import annotations\ndef f(x: AdmissionDenied):\n    return x\n",
        "def f(x):\n    return isinstance(x, (AdmissionDenied, isinstance(x, BackendUnsupported)))\n",
    ],
)
def test_type_position_nested_and_shape_regressions(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    with pytest.raises(AssertionError, match="closed type grammar|add from __future__"):
        _assert_known_forms(scan, {})


def test_refusal_annotation_requires_future_import(tmp_path: Path) -> None:
    for source in (
        "def f(x: AdmissionDenied):\n    return x\n",
        "def f(x: 'AdmissionDenied'):\n    return x\n",
    ):
        scan = _planted_scan(tmp_path, source)
        with pytest.raises(AssertionError, match="add from __future__ import annotations"):
            _assert_known_forms(scan, {})


def test_string_only_refusal_annotation_still_uses_closed_grammar(tmp_path: Path) -> None:
    scan = _planted_scan(
        tmp_path,
        "from __future__ import annotations\n"
        "def f(x: 'AdmissionDenied' if flag else 'Other'):\n    return x\n",
    )
    with pytest.raises(AssertionError, match="use the closed type grammar"):
        _assert_known_forms(scan, {})


def test_class_pattern_guard_does_not_exempt_a_refusal_call(tmp_path: Path) -> None:
    scan = _planted_scan(
        tmp_path,
        "def f(x):\n"
        "    match x:\n"
        "        case AdmissionDenied() if AdmissionDenied(reason='x'):\n"
        "            pass\n",
    )
    assert scan.sites[0].exception == "AdmissionDenied"
    with pytest.raises(AssertionError, match="use a direct form"):
        _assert_known_forms(scan, {})


def test_python_rejects_a_call_in_a_class_pattern_head(tmp_path: Path) -> None:
    with pytest.raises(SyntaxError, match="invalid syntax"):
        _planted_scan(
            tmp_path,
            "def f(x):\n"
            "    match x:\n"
            "        case factory().AdmissionDenied():\n"
            "            pass\n",
        )


@pytest.mark.parametrize(
    "source",
    [
        "AdmissionDenied = object\n",
        "holder.AdmissionDenied = object\n",
        "def f():\n    (AdmissionDenied := object)\n",
        "def f():\n    for AdmissionDenied in []:\n        pass\n",
        "def f():\n    with open('x') as AdmissionDenied:\n        pass\n",
        "def f(AdmissionDenied):\n    return None\n",
        "try:\n    pass\nexcept Exception as AdmissionDenied:\n    pass\n",
        "from errors import Other as AdmissionDenied\n",
        "from errors import AdmissionDenied as Other\n",
        "class AdmissionDenied:\n    pass\n",
    ],
)
def test_refusal_class_bindings_fail(tmp_path: Path, source: str) -> None:
    scan = _planted_scan(tmp_path, source)
    with pytest.raises(AssertionError, match="remove the tracked class binding"):
        _assert_known_forms(scan, {})


def test_second_pinned_class_definition_fails(tmp_path: Path) -> None:
    path = tmp_path / CORE / "turn/errors.py"
    path.parent.mkdir(parents=True)
    path.write_text("class AdmissionDenied:\n    pass\nclass AdmissionDenied:\n    pass\n")
    scan = _closed_scan(tmp_path)
    assert (
        scan.other_forms[
            CORE + "turn/errors.py", "AdmissionDenied", "AdmissionDenied", "extra class definition"
        ]
        == 1
    )
    with pytest.raises(AssertionError, match="use a direct form"):
        _assert_known_forms(scan, {})


def test_tokenizer_coordinates_survive_unicode_line_separator(tmp_path: Path) -> None:
    source = (
        "from __future__ import annotations\n"
        'label = "a\u2028b"\n'
        "def f(x: AdmissionDenied) -> AdmissionDenied:\n    return x\n"
    )
    scan = _planted_scan(tmp_path, source)
    _assert_known_forms(scan, {})


def test_continued_async_definition_finds_its_name(tmp_path: Path) -> None:
    scan = _planted_scan(
        tmp_path,
        "async \\\ndef refuse_once():\n    return AdmissionDenied(reason='backend_unsupported')\n",
    )
    assert (CORE + "planted.py", "refuse_once") in scan.builders
    assert len(scan.sites) == 1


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
    assert scan.other_forms[path, "wrap", "make", "builder call needs row"] == 1
    assert scan.other_forms[path, "use", "wrap", "builder call needs row"] == 1


def test_awaited_and_conditional_calls_are_direct(tmp_path: Path) -> None:
    path = CORE + "planted.py"
    scan = _planted_scan(
        tmp_path,
        "async def make():\n    return AdmissionDenied(reason='backend_unsupported')\n"
        "async def raise_it():\n    raise await make()\n"
        "async def return_it():\n    return await make()\n"
        "def choose(flag):\n"
        "    raise AdmissionDenied(reason='a') if flag else BackendUnsupported('b')\n"
        "def type_test(error):\n"
        "    match error:\n"
        "        case AdmissionDenied():\n"
        "            return None\n",
    )
    assert scan.builders == {(path, "make"), (path, "return_it")}
    assert {(site.function, site.exception, site.raised, site.returned) for site in scan.sites} == {
        ("make", "AdmissionDenied", False, True),
        ("raise_it", "make", True, False),
        ("return_it", "make", False, True),
        ("choose", "AdmissionDenied", True, False),
        ("choose", "BackendUnsupported", True, False),
    }
    assert not any(key[1] == "type_test" for key in scan.other_forms)
    assert not any(key[3] == "indirect call" for key in scan.other_forms)


def test_direct_builder_call_after_non_ascii_text_passes(tmp_path: Path) -> None:
    builder_path = CORE + "planted_builder.py"
    caller_path = CORE + "channel_backend.py"
    builder = tmp_path / builder_path
    caller = tmp_path / caller_path
    builder.parent.mkdir(parents=True, exist_ok=True)
    builder.write_text(
        "def planted_builder():\n    return AdmissionDenied(reason='backend_unsupported')\n"
    )
    caller.write_text(
        "def check_backend(flag):\n"
        "    raise BackendUnsupported('indisponível') if flag else planted_builder()\n"
    )
    scan = _closed_scan(tmp_path)
    assert (caller_path, "check_backend") in PROVIDER_RULES
    assert not scan.other_forms
    assert any(
        (site.path, site.function, site.exception, site.raised)
        == (caller_path, "check_backend", "planted_builder", True)
        for site in scan.sites
    )


@pytest.mark.parametrize(
    "source",
    [
        "from errors import AdmissionDenied as Denied\n",
        "import errors.AdmissionDenied\n",
        "from errors.AdmissionDenied import other\n",
        "def f(value):\n    return isinstance(value, lookup().AdmissionDenied)\n",
        "def f(value):\n    return isinstance(value, lookup()[AdmissionDenied])\n",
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
    fix = (
        "remove the alias"
        if source.startswith("from errors import")
        else "use the closed type grammar"
        if "isinstance(value, lookup" in source
        else "use a direct form"
    )
    with pytest.raises(AssertionError, match=fix):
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
