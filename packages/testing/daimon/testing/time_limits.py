"""One test policy for live production time limits in core and adapters.

The shared pytest plugin applies these after collection. A test of a particular
limit sets a small explicit value. This module is never imported by production.
"""

from __future__ import annotations

import importlib.abc
import inspect
import re
import sys
from collections.abc import Sequence
from datetime import timedelta
from importlib.machinery import ModuleSpec, PathFinder
from types import ModuleType
from typing import cast

import pytest

# A long budget is outside a loaded CI runner's ordinary test call; short intervals
# keep polls and retries fast. Existing values above these bounds are preserved.
LONG_SECONDS = 120.0
SHORT_SECONDS = 0.001

# (module, constant): long budget or short interval. Values come from source.
LIMITS = {
    ("daimon.adapters.cli.commands.notebook", "_PUBLISH_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.cli.runtime", "FACE_WAIT_S"): "long",
    ("daimon.adapters.discord.__main__", "GATEWAY_CLOSE_WAIT_S"): "long",
    ("daimon.adapters.discord.agent_setup.navigation", "PANEL_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.discord.audience_sync", "DB_WAIT_S"): "long",
    ("daimon.adapters.discord.audience_sync", "DEBOUNCE_S"): "short",
    ("daimon.adapters.discord.audience_sync", "SWITCH_WAIT_S"): "long",
    ("daimon.adapters.discord.billing_panel.read", "NAME_FETCH_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.bot", "_DRAIN_CARD_EDITS_S"): "long",
    ("daimon.adapters.discord.bot", "_DRAIN_CLEANUP_S"): "long",
    ("daimon.adapters.discord.bot", "_DRAIN_GRACE_S"): "long",
    ("daimon.adapters.discord.bot", "_DRAIN_NOTICES_S"): "long",
    ("daimon.adapters.discord.commands.model", "_PICKER_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.confirm_click", "HANDLER_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.context", "REPLY_FETCH_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.credential_button", "_PRE_FILTER_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.discord.lifecycle", "_PROGRESS_SETTLE_S"): "long",
    ("daimon.adapters.discord.lifecycle", "_REPAIR_EDIT_S"): "long",
    ("daimon.adapters.discord.lifecycle", "_TERMINAL_EDIT_S"): "long",
    ("daimon.adapters.discord.member_sync", "CHUNK_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.names", "_CHECK_GAP_S"): "short",
    ("daimon.adapters.discord.post_transport", "_CREATE_WAIT_SECONDS"): "long",
    ("daimon.adapters.discord.provider_actions", "_RETIRE_S"): "long",
    ("daimon.adapters.discord.room_write_approval", "_EDIT_BUDGET_S"): "long",
    ("daimon.adapters.discord.room_write_approval", "_EDIT_RETRY_DELAYS_S"): "short",
    ("daimon.adapters.discord.tool_confirmation", "RETIRE_TIMEOUT_S"): "long",
    ("daimon.adapters.discord.wizard", "_LOOKUP_TIMEOUT"): "long",
    ("daimon.adapters.mcp.company_data_changes", "READ_S"): "long",
    ("daimon.adapters.mcp.door_relay", "_KEEP_TEAMS_S"): "long",
    ("daimon.adapters.mcp.door_write_transport", "_IO_SECONDS"): "long",
    ("daimon.adapters.mcp.github_router", "AUDIT_TIMEOUT"): "long",
    ("daimon.adapters.mcp.hosted_artifacts", "_HOSTED_DELIVERY_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.mcp.identity_relay", "POOL_TIMEOUT"): "long",
    ("daimon.adapters.mcp.identity_relay", "POST_READ_TIMEOUT"): "long",
    ("daimon.adapters.mcp.oauth_slack", "_REVOKE_TIMEOUT_S"): "long",
    ("daimon.adapters.mcp.oauth_slack", "_WELCOME_DM_TIMEOUT_S"): "long",
    ("daimon.adapters.mcp.skill_files", "_WAIT_S"): "long",
    ("daimon.adapters.mcp.slack_http", "_SLACK_TIMEOUT_S"): "long",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "RECHECK_S"): "long",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "_CATCH_UP_GAP_S"): "short",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "_OPEN_S"): "long",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "_QUIET_S"): "long",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "_REOPEN_S"): "short",
    ("daimon.adapters.mcp.tools._agent_chat_safety", "_UNANSWERED_WAITS_S"): "long",
    ("daimon.adapters.mcp.tools._tidy", "PLATFORM_WRITE_TIMEOUT"): "long",
    ("daimon.adapters.mcp.tools.agent_chat", "AWAIT_TURN_MAX_S"): "long",
    ("daimon.adapters.mcp.tools.agent_chat", "_AWAIT_GRACE_S"): "long",
    ("daimon.adapters.mcp.tools.agent_chat", "_RESUME_WAIT_S"): "long",
    ("daimon.adapters.mcp.tools.agent_chat", "_SETTLE_GAP_S"): "short",
    ("daimon.adapters.mcp.tools.artifacts", "SOURCE_CHECK_TIMEOUT"): "long",
    ("daimon.adapters.mcp.tools.discord._post_transport", "_CREATE_WAIT_SECONDS"): "long",
    ("daimon.adapters.mcp.tools.helpers", "WAIT_S"): "long",
    ("daimon.adapters.mcp.tools.helpers", "_POLL_S"): "short",
    ("daimon.adapters.mcp.tools.teams._client", "_TIMEOUT_S"): "long",
    ("daimon.adapters.scheduler.main", "_GITHUB_TOKEN_PRUNE_INTERVAL"): "long",
    ("daimon.adapters.scheduler.main", "_RELAY_VAULT_ARCHIVE_INTERVAL"): "long",
    ("daimon.adapters.scheduler.main", "_SCHEDULER_LOCK_CHECK_BUDGET_S"): "long",
    ("daimon.adapters.scheduler.main", "_SELFHOSTED_CATALOG_SWEEP_S"): "short",
    ("daimon.adapters.scheduler.main", "_TICK_LOG_INTERVAL_S"): "long",
    ("daimon.adapters.scheduler.main", "_WORKFLOW_RESTART_S"): "long",
    ("daimon.adapters.scheduler.workflows.loops", "_LISTEN_RETRY_S"): "short",
    ("daimon.adapters.scheduler.workflows.loops", "INTERVALS_S"): "short",
    ("daimon.adapters.slack.app", "_DRAIN_CLEANUP_S"): "long",
    ("daimon.adapters.slack.app", "_DRAIN_GRACE_S"): "long",
    ("daimon.adapters.slack.app", "_HOST_CHECK_TIMEOUT_S"): "long",
    ("daimon.adapters.slack.app", "_ORPHAN_RECOVERY_MAX_RETRY_DELAY_S"): "short",
    ("daimon.adapters.slack.app", "_ORPHAN_RECOVERY_RETRY_DELAY_S"): "short",
    ("daimon.adapters.slack.billing_panel.names", "NAME_LOOKUP_TIMEOUT_S"): "long",
    ("daimon.adapters.slack.boot_sweep", "_CARD_RECOVERY_RETRY_DELAY_SECONDS"): "short",
    ("daimon.adapters.slack.boot_sweep", "_CARD_RECOVERY_WINDOW_SECONDS"): "long",
    ("daimon.adapters.slack.boot_sweep", "_SLACK_RETRY_PAUSE_SECONDS"): "short",
    ("daimon.adapters.slack.boot_sweep", "_STOP_SESSIONS_SECONDS"): "long",
    ("daimon.adapters.slack.boot_sweep", "_SWEEP_BUDGET_SECONDS"): "long",
    ("daimon.adapters.slack.card_recovery", "_CARD_READ_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.slack.card_recovery", "_PAGE_PACING_SECONDS"): "short",
    ("daimon.adapters.slack.card_recovery", "_PAGE_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.slack.channel_listing", "INFO_GAP_S"): "short",
    ("daimon.adapters.slack.channel_listing", "PAGE_GAP_S"): "short",
    ("daimon.adapters.slack.context", "CHANNEL_FETCH_TIMEOUT_S"): "long",
    ("daimon.adapters.slack.credential_submissions", "_FILE_DOWNLOAD_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.slack.lifecycle", "_DEBOUNCE_S"): "short",
    ("daimon.adapters.slack.member_sync", "_RETRY_AFTER_S"): "short",
    ("daimon.adapters.slack.member_sync", "_UNINSTALLED_RETRY_S"): "short",
    ("daimon.adapters.slack.output_delivery", "_UPLOAD_BASE_TIMEOUT_S"): "long",
    ("daimon.adapters.slack.tool_confirmation", "EDIT_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.activity_feed", "NOTICE_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.admissions", "RECLAIM_INTERVAL_S"): "long",
    ("daimon.adapters.teams.app", "CONTROLS_WAIT_S"): "long",
    ("daimon.adapters.teams.app", "DRAIN_GRACE_S"): "long",
    ("daimon.adapters.teams.app", "_OWN_POSTS_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.app", "_RECOVERY_MAX_RETRY_DELAY_S"): "short",
    ("daimon.adapters.teams.app", "_RECOVERY_RETRY_DELAY_S"): "short",
    ("daimon.adapters.teams.billing_panel", "NAME_LOOKUP_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.card_actions", "_EDIT_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.channel_listing", "TEAM_GAP_S"): "short",
    ("daimon.adapters.teams.channel_listing", "TEAM_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.channel_subscriptions", "RETRY_DELAY"): "short",
    ("daimon.adapters.teams.connection_cards", "ANSWER_S"): "long",
    ("daimon.adapters.teams.lifecycle", "SEND_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.lifecycle", "_DEBOUNCE_S"): "short",
    ("daimon.adapters.teams.member_sync", "CHAT_GAP_S"): "short",
    ("daimon.adapters.teams.member_sync", "FIRST_ROUND_S"): "short",
    ("daimon.adapters.teams.member_sync", "ROUND_S"): "long",
    ("daimon.adapters.teams.member_sync", "TEAM_GAP_S"): "short",
    ("daimon.adapters.teams.member_sync", "TEAM_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.member_sync", "WAKE_GAP_S"): "short",
    ("daimon.adapters.teams.output_delivery", "THUMBNAIL_BUDGET_S"): "long",
    ("daimon.adapters.teams.output_delivery", "THUMBNAIL_RETRY_S"): "short",
    ("daimon.adapters.teams.reactions", "CALL_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.restart_catch_up", "SERVING_WAIT_S"): "long",
    ("daimon.adapters.teams.routine_delivery", "_OWNER_LOOKUPS_S"): "long",
    ("daimon.adapters.teams.routine_delivery", "_OWNER_LOOKUP_S"): "long",
    ("daimon.adapters.teams.runtime", "OWNER_WATCH_INTERVAL_S"): "long",
    ("daimon.adapters.teams.runtime", "_OWNER_PROBE_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.runtime", "_OWNER_RELOCK_MAX_DELAY_S"): "short",
    ("daimon.adapters.teams.support", "_DELIVERY_WAIT"): "long",
    ("daimon.adapters.teams.support_settle", "_EDIT_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.tool_confirmation", "EDIT_TIMEOUT_S"): "long",
    ("daimon.adapters.teams.tool_confirmation", "_CARD_SEND_RETRY_DELAYS_S"): "short",
    ("daimon.adapters.web.__main__", "CLOSE_S"): "long",
    ("daimon.adapters.web.__main__", "DRAIN_S"): "long",
    ("daimon.adapters.web.boot_sweep", "ARTIFACT_SWEEP_EVERY_S"): "short",
    ("daimon.adapters.web.boot_sweep", "SESSION_SWEEP_EVERY_S"): "short",
    ("daimon.adapters.web.boot_sweep", "UPLOAD_SWEEP_EVERY_S"): "short",
    ("daimon.adapters.web.card_listener", "RETRY_S"): "short",
    ("daimon.adapters.web.server_skills", "CHECK_INTERVAL_S"): "short",
    ("daimon.adapters.web.single_process", "PING_SECONDS"): "short",
    ("daimon.adapters.web.single_process", "PING_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.web.stream", "KEEP_CLOSED_S"): "long",
    ("daimon.adapters.web.stream", "PING_S"): "long",
    ("daimon.adapters.web.upload_limit", "READ_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.web.watch_runner", "NOTICE_POLL_S"): "short",
    ("daimon.adapters.web.workflow_hooks", "READ_TIMEOUT_SECONDS"): "long",
    ("daimon.adapters.web.workflows", "POLL_S"): "short",
    ("daimon.core.agent_chat_turns", "HEARTBEAT_S"): "long",
    ("daimon.core.agent_identity", "_FIRST_FACE_WAIT_S"): "long",
    ("daimon.core.channel_budget_notice", "ALERT_POLL_INTERVAL_S"): "short",
    ("daimon.core.channel_budget_notice", "NOTICE_TIMEOUT_S"): "long",
    ("daimon.core.channel_listing", "FIRST_ROUND_S"): "short",
    ("daimon.core.channel_listing", "LISTING_INTERVAL_S"): "long",
    ("daimon.core.channel_tidy", "RECORD_TIMEOUT_S"): "long",
    ("daimon.core.company_data_calls", "_CLOSE_WITHIN_S"): "long",
    ("daimon.core.company_data_calls", "_GATHER_S"): "long",
    ("daimon.core.company_data_calls", "_LONGEST_PAUSE_S"): "short",
    ("daimon.core.company_data_calls", "_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.compute_sessions", "_INLINE_POLLS"): "short",
    ("daimon.core.compute_sessions", "_LAUNCH_WAIT"): "long",
    ("daimon.core.compute_sessions", "_START_CALL_SECONDS"): "long",
    ("daimon.core.compute_sessions", "_START_POLL_SECONDS"): "short",
    ("daimon.core.compute_sessions", "_STATUS_POLL_SECONDS"): "short",
    ("daimon.core.compute_sessions", "_WITHDRAW_SECONDS"): "long",
    ("daimon.core.confirmation", "CONFIRMATION_TIMEOUT"): "long",
    ("daimon.core.connections.calls", "LISTING_RETRY_S"): "short",
    ("daimon.core.connections.could_ask", "_FOR_S"): "long",
    ("daimon.core.connections.look", "_IN_ALL_S"): "long",
    ("daimon.core.connections.move_sweep", "PACE_S"): "short",
    ("daimon.core.connections.move_sweep", "_LIST_FOR_S"): "long",
    ("daimon.core.connections.move_sweep", "_OPEN_FOR_S"): "long",
    ("daimon.core.context_provider", "DETACHED_CALL_TIMEOUT_SECONDS"): "long",
    ("daimon.core.context_provider", "KEEPWARM_TIMEOUT_SECONDS"): "long",
    ("daimon.core.continuity.wakes", "WAKE_POLL_INTERVAL_S"): "short",
    ("daimon.core.continuity.wakes", "WAKE_RENEW_INTERVAL"): "long",
    ("daimon.core.credential_form_expiry", "_EDIT_TIMEOUT_S"): "long",
    ("daimon.core.credential_submit", "CREDENTIAL_CARD_DEADLINE_SECONDS"): "long",
    ("daimon.core.db", "_MIGRATED_CHECK_S"): "long",
    ("daimon.core.db", "_ROLE_TIMEOUTS"): "long",
    ("daimon.core.db", "_WRITER_TIMEOUTS"): "long",
    ("daimon.core.erasure", "PURGE_LOCK_TIMEOUT"): "long",
    ("daimon.core.delivery", "DELIVERY_POLL_INTERVAL_S"): "short",
    ("daimon.core.delivery", "RUN_CARD_INTERVAL_S"): "short",
    ("daimon.core.delivery_records", "RECORD_TIMEOUT_S"): "long",
    ("daimon.core.direct_messages", "_FENCE_CHECK_S"): "long",
    ("daimon.core.direct_messages", "_SHUTDOWN_INTERRUPT_TIMEOUT_S"): "long",
    ("daimon.core.discord_admission", "_POLL_S"): "short",
    ("daimon.core.discord_admission", "_SCAN_S"): "long",
    ("daimon.core.discord_admission", "_SEND_MARGIN_S"): "long",
    ("daimon.core.discord_rest", "REQUEST_TIMEOUT_S"): "long",
    ("daimon.core.discord_rest", "RETRY_BACKOFF_S"): "short",
    ("daimon.core.discord_rest", "SCAN_DEADLINE_S"): "long",
    ("daimon.core.dm_debounce", "MAX_WAIT_S"): "long",
    ("daimon.core.dm_debounce", "RECHECK_S"): "long",
    ("daimon.core.dm_failures", "_LOOKUP_TIMEOUT_S"): "long",
    ("daimon.core.evals.chat.script", "MAX_WAIT_MS"): "short",
    ("daimon.core.evals.runner.cli", "_GRACE_S"): "long",
    ("daimon.core.evals.runner.turns", "_LOCK_POLL_S"): "short",
    ("daimon.core.evals.sandbox.kubernetes", "_START_S"): "long",
    ("daimon.core.evals.scoring.checks", "REGEX_SECONDS"): "long",
    ("daimon.core.evals.service", "_IMPORT_SECONDS"): "long",
    ("daimon.core.evals.world.relay", "TIMEOUT_S"): "long",
    ("daimon.core.fire.failure", "FIRE_ERROR_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.github_connect_flow", "INSTALLATIONS_DEADLINE_SECONDS"): "long",
    ("daimon.core.github_installation_reconcile", "_LEASE_RENEW_INTERVAL_S"): "long",
    ("daimon.core.github_installation_reconcile", "_MAX_RETRY_DELAY"): "long",
    ("daimon.core.github_issued_token_sweep", "STATEMENT_TIMEOUT_MS"): "long",
    ("daimon.core.github_person_answers", "PERSON_WAIT"): "long",
    ("daimon.core.github_reviews.workers", "PROVIDER_CALL_TIMEOUT_S"): "long",
    ("daimon.core.github_reviews.workers", "RUN_ID_SAVE_GRACE_S"): "long",
    ("daimon.core.github_reviews.workers", "USAGE_EVENT_GAP_S"): "short",
    ("daimon.core.helpers", "IDLE_POLL_S"): "short",
    ("daimon.core.helpers", "POLL_S"): "short",
    ("daimon.core.helpers", "STOP_GRACE_S"): "long",
    ("daimon.core.host_web_fetch", "FETCH_TIMEOUT_S"): "long",
    ("daimon.core.lead_intake_notices", "POLL_INTERVAL_S"): "short",
    ("daimon.core.lead_intake_service", "DEAL_WAIT"): "long",
    ("daimon.core.ma", "ORPHAN_INTERRUPT_TIMEOUT_S"): "long",
    ("daimon.core.ma", "REPLAY_TIMEOUT_S"): "long",
    ("daimon.core.mcp_oauth.connector_tokens", "_CANCEL_REFRESH_WAIT_S"): "long",
    ("daimon.core.mcp_oauth.connector_tokens", "_WAIT_STEP_S"): "short",
    ("daimon.core.mcp_skills.install", "FETCH_DEADLINE_S"): "long",
    ("daimon.core.mcp_tool_annotations", "CATALOGUE_TIMEOUT_S"): "long",
    ("daimon.core.mcp_tool_annotations", "RELAY_CATALOGUE_TIMEOUT_S"): "long",
    ("daimon.core.mcp_tool_annotations", "STORED_CREDENTIAL_TIMEOUT_S"): "long",
    ("daimon.core.mcp_tool_call", "REQUEST_TIMEOUT_S"): "long",
    ("daimon.core.media.files", "READ_TIMEOUT_S"): "long",
    ("daimon.core.media.video", "READ_TIMEOUT_S"): "long",
    ("daimon.core.monitoring_sweep", "STATEMENT_TIMEOUT_MS"): "long",
    ("daimon.core.node_exchange", "NODE_TIMEOUT_S"): "long",
    ("daimon.core.ops_events", "COALESCE_S"): "long",
    ("daimon.core.ops_events", "_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.ops_events_sweep", "STATEMENT_TIMEOUT_MS"): "long",
    ("daimon.core.output_delivery", "_MIN_SETTLE_S"): "short",
    ("daimon.core.output_delivery", "_POLL_DELAYS_S"): "short",
    ("daimon.core.owner_notices", "_SEND_TIMEOUT_S"): "long",
    ("daimon.core.owner_notices", "_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.place_decision", "SWITCH_STATEMENT_TIMEOUT_MS"): "long",
    ("daimon.core.platform_names", "_LOOKUP_TIMEOUT_S"): "long",
    ("daimon.core.platform_names", "_TIMEOUT_RETRY_S"): "long",
    ("daimon.core.platform_sign_in", "MICROSOFT_PROFILE_TIMEOUT_S"): "long",
    ("daimon.core.posted_controls.lifecycle", "POST_WAIT_S"): "long",
    ("daimon.core.posted_controls.lifecycle", "REMIND_AFTER_S"): "long",
    ("daimon.core.provider_key_gate", "_POLL_S"): "short",
    ("daimon.core.provider_purge", "ENV_FILE_WAIT_S"): "long",
    ("daimon.core.purge", "MEMORY_WAIT_S"): "long",
    ("daimon.core.purge", "PROVIDER_DELETE_WAIT_S"): "long",
    ("daimon.core.purge", "VAULTS_WAIT_S"): "long",
    ("daimon.core.repo_instructions", "READ_TIMEOUT_S"): "long",
    ("daimon.core.reports.host_client", "_TIMEOUT_SECONDS"): "long",
    ("daimon.core.scheduler", "CUT_RECORD_TIMEOUT_S"): "long",
    ("daimon.core.scheduler", "SLOT_RELEASE_TIMEOUT_S"): "long",
    ("daimon.core.selfhosted_models", "_LIVE_READ_TIMEOUT_S"): "long",
    ("daimon.core.selfhosted_models", "_SIDE_CALL_TIMEOUT_S"): "long",
    ("daimon.core.session_fence_retry", "RETRY_CEILING_S"): "long",
    ("daimon.core.session_fence_retry", "RETRY_MAX_S"): "short",
    ("daimon.core.session_fence_retry", "RETRY_MIN_S"): "short",
    ("daimon.core.skill_loading", "NOTICE_WAIT_S"): "long",
    ("daimon.core.skill_sync.orchestrator", "_PER_SKILL_TIMEOUT_S"): "long",
    ("daimon.core.skill_sync.resync_queue", "_LEASE_RENEW_INTERVAL"): "long",
    ("daimon.core.skill_sync.resync_queue", "_MAX_RETRY_DELAY"): "short",
    ("daimon.core.smoke", "SMOKE_TIMEOUT_S"): "long",
    ("daimon.core.stores.access_policy", "POLICY_LOCK_RETRY_S"): "short",
    ("daimon.core.stores.access_policy", "POLICY_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.stores.audience_facts", "FACTS_WAIT_CALLBACK_S"): "long",
    ("daimon.core.stores.audience_facts", "FACTS_WAIT_POLL_S"): "short",
    ("daimon.core.stores.audience_facts", "FACTS_WAIT_RECENT_S"): "long",
    ("daimon.core.stores.audience_facts", "FACTS_WAIT_S"): "long",
    ("daimon.core.stores.discord_admission_kv", "_DB_STEP_S"): "long",
    ("daimon.core.stores.discord_gateway_lease", "GATEWAY_OP_TIMEOUT_S"): "long",
    ("daimon.core.stores.discord_gateway_lease", "GATEWAY_POLL_INTERVAL_S"): "short",
    ("daimon.core.stores.gemini_runtime_state", "PRE_DISPATCH_BUSY_BOUND_S"): "long",
    ("daimon.core.stores.github_router_sessions", "TOUCH_INTERVAL"): "short",
    ("daimon.core.teams_bot_framework", "_DEFAULT_RETRY_AFTER_S"): "short",
    ("daimon.core.teams_bot_framework", "_MAX_RETRY_AFTER_S"): "short",
    ("daimon.core.teams_graph", "GRAPH_TIMEOUT_S"): "long",
    ("daimon.core.teams_sharepoint", "UPLOAD_TIMEOUT_S"): "long",
    ("daimon.core.tenant_retirement", "_UPSTREAM_TIMEOUT_SECONDS"): "long",
    ("daimon.core.turn.admission", "PREVIEW_CAPTURE_BUDGET_S"): "long",
    ("daimon.core.turn.driver", "DEFAULT_STREAM_READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.driver", "USAGE_RECONCILIATION_TIMEOUT_S"): "long",
    ("daimon.core.turn.driver", "_QUIET_READ_RETRY_DELAYS_S"): "short",
    ("daimon.core.turn.driver", "_REPLAY_CEILING_MARGIN_S"): "long",
    ("daimon.core.turn.driver", "_STATUS_READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.driver", "_UNWEDGE_SETTLE_S"): "long",
    ("daimon.core.turn.driver", "_WOULD_STALL_TICK_S"): "short",
    ("daimon.core.turn.gemini", "ABANDON_TIMEOUT_S"): "long",
    ("daimon.core.turn.gemini", "IDLE_CHECK_S"): "short",
    ("daimon.core.turn.gemini", "STREAM_READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.gemini", "STREAM_RETRY_BASE_S"): "short",
    ("daimon.core.turn.gemini_prepare", "PRIOR_READ_BUDGET_S"): "long",
    ("daimon.core.turn.host_spend_cap", "POLL_INTERVAL_S"): "short",
    ("daimon.core.turn.hosted_io", "_RESEND_AFTER_S"): "short",
    ("daimon.core.turn.hosted_io", "_ROOM_POLL_S"): "short",
    ("daimon.core.turn.hosted_io", "_ROOM_WAIT_S"): "long",
    ("daimon.core.turn.lifecycle", "CLEANUP_BUDGET_S"): "long",
    ("daimon.core.turn.openai_environment", "CREATE_TIMEOUT"): "long",
    ("daimon.core.turn.openai_environment", "WAIT_FOR_OTHERS"): "long",
    ("daimon.core.turn.openai_environment", "_POLL_S"): "short",
    ("daimon.core.turn.openai_late_usage", "DELAYS_S"): "short",
    ("daimon.core.turn.openai_late_usage", "DURABLE_DELAYS_S"): "short",
    ("daimon.core.turn.openai_late_usage", "PASS_BUDGET_S"): "long",
    ("daimon.core.turn.openai_late_usage", "READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.orphan_card", "ORPHAN_RESULT_READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.outcomes", "_WRITE_LOCK_TIMEOUT_MS"): "long",
    ("daimon.core.turn.outcomes", "_WRITE_TIMEOUT_S"): "long",
    ("daimon.core.turn.output", "REPLACEABLE_WAIT_S"): "long",
    ("daimon.core.turn.persistence", "LEASE_RENEW_INTERVAL_S"): "long",
    ("daimon.core.turn.persistence", "_CLEANUP_TIMEOUT_S"): "long",
    ("daimon.core.turn.persistence", "_RENEW_RETRY_INITIAL_S"): "short",
    ("daimon.core.turn.persistence", "_RENEW_RETRY_MAX_S"): "short",
    ("daimon.core.turn.run", "_FINALIZE_TIMEOUT_S"): "long",
    ("daimon.core.turn.run", "_ORPHAN_ARCHIVE_TIMEOUT_S"): "long",
    ("daimon.core.turn.selfhosted_deployment", "READING_S"): "long",
    ("daimon.core.turn.selfhosted_late_usage", "CLOSED_WAIT"): "long",
    ("daimon.core.turn.selfhosted_late_usage", "DELAYS_S"): "short",
    ("daimon.core.turn.selfhosted_late_usage", "ESTIMATE_DELAYS_S"): "short",
    ("daimon.core.turn.selfhosted_late_usage", "FULL_DELAY_S"): "short",
    ("daimon.core.turn.selfhosted_late_usage", "READ_TIMEOUT_S"): "long",
    ("daimon.core.turn.steering", "SETTLE_S"): "long",
    ("daimon.core.turn.steering", "_ASK_GAP_S"): "short",
    ("daimon.core.turn.template_mcp", "RENEW_INTERVAL_S"): "long",
    ("daimon.core.usage_sweep", "KEEP_REPLIES_BUDGET_S"): "long",
    ("daimon.core.usage_sweep", "SETTLE_BUDGET_S"): "long",
    ("daimon.core.workflows.action_step", "DEFAULT_TIMEOUT_S"): "long",
    ("daimon.core.workflows.code_step", "DEFAULT_TIMEOUT_S"): "long",
    ("daimon.core.workflows.delivery", "PROBE_BUDGET_S"): "long",
    ("daimon.core.workspace_leave", "_TIMEOUT_S"): "long",
    ("daimon.core.workspace_transfer", "_MIN_SETTLE_S"): "short",
    ("daimon.core.workspace_transfer", "_POLL_DELAYS_S"): "short",
}

# These are stored expiry dates, accepted-value limits, derived values, or
# non-time quantities whose names match the broad scan.
# They remain in the scan so additions need an explicit classification.
EXCEPTIONS = {
    ("daimon.core.db", "_KEEPALIVES"),
    ("daimon.core.db", "_PROVIDER_LOCK_TIMEOUT_MS"),
    ("daimon.core.compute_cloud_run", "_DELETE_WAIT"),
    ("daimon.adapters.teams.reactions", "MAX_WAIT_S"),
    ("daimon.adapters.teams.reactions", "MIN_INTERVAL_S"),
    ("daimon.core.bot_access", "BOT_ACCESS_RETRY_DELAY"),
    ("daimon.core.continuity.wakes", "WAKE_RETRY_DELAY"),
    ("daimon.core.continuity.wakes", "WAKE_UNAVAILABLE_DELAY"),
    ("daimon.core.workflows.engine", "_BACKOFF_S"),
    ("daimon.adapters.mcp.tools.hub", "HUB_WAIT_S"),
    ("daimon.adapters.discord.agent_setup.budget", "LAYOUT_COMPONENT_BUDGET"),
    ("daimon.adapters.discord.agent_setup.budget", "LAYOUT_TEXT_BUDGET"),
    ("daimon.adapters.discord.agent_setup.hydrate", "WEBHOOK_CHECK_LIMIT"),
    ("daimon.adapters.discord.audience_sync", "FRESH_FOR_S"),
    ("daimon.adapters.discord.audience_sync", "RECONCILE_EVERY_S"),
    ("daimon.adapters.discord.audience_sync", "RECONCILE_LIMIT_S"),
    ("daimon.adapters.discord.audience_sync", "RENEW_EVERY_S"),
    ("daimon.adapters.discord.audience_sync", "SWITCH_RETRY_S"),
    ("daimon.adapters.discord.bot", "_PARTICIPATION_BATCH_MAX_QUIET_PERIODS"),
    ("daimon.adapters.discord.commands.cold_dm_views", "SWITCH_VIEW_SECONDS"),
    ("daimon.adapters.discord.commands.direct_messages", "DISCOVERY_REFILL_SECONDS"),
    ("daimon.adapters.discord.commands.direct_messages", "SELECTION_SECONDS"),
    ("daimon.adapters.discord.feedback_reactions", "_WEBHOOK_LOOKUP_TTL_SECONDS"),
    ("daimon.adapters.discord.file_edit_card", "_EVERY_S"),
    ("daimon.adapters.discord.lifecycle", "_DEBOUNCE_S"),
    ("daimon.adapters.discord.post_transport", "_UNAVAILABLE_SECONDS"),
    ("daimon.adapters.discord.private_answer", "OFFER_SECONDS"),
    ("daimon.adapters.discord.tool_confirmation", "INTERACTION_TOKEN_LIFETIME_S"),
    ("daimon.adapters.discord.workflow_cards", "FORM_LIMIT"),
    ("daimon.adapters.mcp.hosted_artifacts", "_UPLOAD_DEADLINE_MARGIN_SECONDS"),
    ("daimon.adapters.mcp.hub.claims", "REFRESH_EXPIRY_S"),
    ("daimon.adapters.mcp.hub.slack_provider", "_FALLBACK_EXPIRY_S"),
    ("daimon.adapters.mcp.middleware.isolated_tools", "_ORDINARY_TTL_S"),
    ("daimon.adapters.mcp.oauth_slack", "_CALLBACK_STATE_TTL_S"),
    ("daimon.adapters.mcp.oauth_slack", "_CONNECT_STATE_TTL_S"),
    ("daimon.adapters.mcp.tools._outbound", "_NAME_TTL_SECONDS"),
    ("daimon.adapters.mcp.tools.agent_chat", "_DELIVERY_CACHE_TTL_SECONDS"),
    ("daimon.adapters.mcp.tools.agent_chat", "_SETTLE_TRIES"),
    ("daimon.adapters.mcp.tools.artifacts", "SOURCE_CHECK_CALLS"),
    ("daimon.adapters.mcp.tools.artifacts", "SOURCE_TTL"),
    ("daimon.adapters.mcp.tools.discord._post_transport", "_LOOKUP_UNAVAILABLE_SECONDS"),
    ("daimon.adapters.mcp.tools.discord._send", "_ACTOR_NAME_TTL_SECONDS"),
    ("daimon.adapters.mcp.tools.hub", "HUB_FINISH_S"),
    ("daimon.adapters.mcp.tools.hub", "HUB_REQUEST_S"),
    ("daimon.adapters.mcp.tools.lead_intake", "_READ_TTL_S"),
    ("daimon.adapters.mcp.tools.microsoft.connect", "SIGN_IN_TTL"),
    ("daimon.adapters.mcp.tools.slack._leak_policy", "TURN_CONTEXT_TTL"),
    ("daimon.adapters.mcp.tools.slack._read", "_HISTORY_PAGE_CEILING"),
    ("daimon.adapters.mcp.tools.teams._client", "_CHANNELS_TTL_S"),
    ("daimon.adapters.mcp.tools.teams._client", "_REFRESH_MARGIN_S"),
    ("daimon.adapters.mcp.watch_polling", "BUSY_DEFER_S"),
    ("daimon.adapters.mcp.watch_polling", "OFF_DEFER_S"),
    ("daimon.adapters.mcp.watch_polling", "RELAY_POLL_TTL"),
    ("daimon.adapters.discord.room_write_approval", "_SETTLEMENT_WATCH_S"),
    ("daimon.adapters.scheduler.main", "_RETENTION_POLL"),
    ("daimon.adapters.slack.app", "_HOST_MEMBER_TTL_S"),
    ("daimon.adapters.slack.boot_sweep", "_FINISH_RESERVE_SECONDS"),
    ("daimon.adapters.slack.card_recovery", "_INTENT_TIME_MARGIN_SECONDS"),
    ("daimon.adapters.slack.card_recovery", "_PAGE_BUDGET"),
    ("daimon.adapters.slack.member_sync", "RELOAD_EVERY_S"),
    ("daimon.adapters.slack.names", "_LOOKUP_TTL_S"),
    ("daimon.adapters.slack.output_delivery", "_UPLOAD_MIN_BYTES_PER_S"),
    ("daimon.adapters.slack.shared_channel", "CACHE_TTL_SECONDS"),
    ("daimon.adapters.slack.workflow_cards", "FORM_LIMIT"),
    ("daimon.adapters.teams.activity_feed", "MISS_TTL_S"),
    ("daimon.adapters.teams.channel_files", "RECHECK_S"),
    ("daimon.adapters.teams.channel_subscriptions", "CATCH_UP_WINDOW"),
    ("daimon.adapters.teams.channel_subscriptions", "REFUSED_BACKOFF_S"),
    ("daimon.adapters.teams.deployment_admins", "STALE_OWNERS_S"),
    ("daimon.adapters.teams.installations", "_LIVE_CHECK_S"),
    ("daimon.adapters.teams.output_delivery", "OFFER_TTL_S"),
    ("daimon.adapters.teams.post_size", "POST_BUDGET"),
    ("daimon.adapters.teams.restart_catch_up", "CATCH_UP_WINDOW"),
    ("daimon.adapters.teams.support", "FORM_TEXT"),
    ("daimon.adapters.teams.workflow_cards", "FORM_LIMIT"),
    ("daimon.adapters.web.caller", "_RECHECK_EVERY"),
    ("daimon.adapters.web.channel_visibility", "CACHE_SECONDS"),
    ("daimon.adapters.web.cookies", "FLOW_TTL"),
    ("daimon.adapters.web.directory", "AGENTS_TTL_S"),
    ("daimon.adapters.web.files", "ATTACHMENT_TTL_S"),
    ("daimon.adapters.web.files", "UNREFERENCED_UPLOAD_TTL"),
    ("daimon.adapters.web.lifecycle", "CHECKPOINT_S"),
    ("daimon.adapters.web.pages", "CONTENT_TTL"),
    ("daimon.adapters.web.pages", "SOURCE_TTL"),
    ("daimon.adapters.web.upload_limit", "FORM_OVERHEAD_BYTES"),
    ("daimon.core.admin_authority", "AUTHORITY_TTL_S"),
    ("daimon.core.agent_github", "_VERSION_TIMES_TTL"),
    ("daimon.core.agent_view", "SPEND_WINDOW"),
    ("daimon.core.billing_panel", "CHANNEL_BUDGETS_SHOWN"),
    ("daimon.core.channel_budget", "BUDGET_WINDOWS"),
    ("daimon.core.channel_listing", "STATUS_CHECKS_PER_ROUND"),
    ("daimon.core.channel_skills", "PLATFORM_SKILL_RETRY_AFTER"),
    ("daimon.core.channel_tidy", "TURN_WINDOW"),
    ("daimon.core.channel_tidy", "WINDOW"),
    ("daimon.core.coding_key_connect", "CODE_TTL"),
    ("daimon.core.coding_key_prompts", "CODE_TTL_MINUTES"),
    ("daimon.core.compute_sessions", "_DEADLINE_GRACE"),
    ("daimon.core.compute_sessions", "_START_GRACE"),
    ("daimon.core.connections.connect", "_HELD_FOR"),
    ("daimon.core.connections.model", "RETRY_AFTER"),
    ("daimon.core.connections.move", "APPROVE_FOR"),
    ("daimon.core.connections.turn_line", "_WAITING_WIDTH"),
    ("daimon.core.connector_relay", "CACHE_TTL_S"),
    ("daimon.core.context_provider", "KEEPALIVE_EXPIRY_SECONDS"),
    ("daimon.core.context_provider", "FIRST_CALL_CEILING_SECONDS"),
    ("daimon.core.context_provider", "KEEPWARM_IDLE_SECONDS"),
    ("daimon.core.context_provider", "KEEPWARM_TICK_SECONDS"),
    ("daimon.core.context_provider", "TURN_CEILING_SECONDS"),
    ("daimon.core.continuity.page_events", "FRESHNESS_S"),
    ("daimon.core.continuity.timers", "TIMER_MAX_DELAY"),
    ("daimon.core.continuity.timers", "TIMER_MIN_DELAY"),
    ("daimon.core.continuity.wakes", "WAKE_WAIT_LIMIT"),
    ("daimon.core.continuity.wakes", "_POLL_BATCH"),
    ("daimon.core.continuity.watch_reports", "_POLL_BATCH"),
    ("daimon.core.credential_requests", "DEFAULT_TTL"),
    ("daimon.core.discord_admission", "_CLAIM_TTL"),
    ("daimon.core.discord_admission", "_WINDOW"),
    ("daimon.core.discord_card", "CARD_TEXT_BUDGET"),
    ("daimon.core.dispatch_timeout", "DISPATCH_TIMEOUT_MARGIN_S"),
    ("daimon.core.dm_debounce", "PICK_SECONDS"),
    ("daimon.core.document_versions", "FOLD_WINDOW"),
    ("daimon.core.evals.runner.tools", "_CALL_TTL"),
    ("daimon.core.evals.world.http_app", "_MAX_LATENCY_MS"),
    ("daimon.core.evals.world.simulator", "_PROMPT_BUDGET"),
    ("daimon.core.github_installation_reconcile", "_LEASE_FOR"),
    ("daimon.core.github_person_answers", "FRESH_FOR"),
    ("daimon.core.github_reviews.client", "_TOKEN_FOR_S"),
    ("daimon.core.github_reviews.runner", "_RETRY_FOR"),
    ("daimon.core.github_reviews.workers", "USAGE_UNREADABLE_S"),
    ("daimon.core.github_turn_router", "TURN_ROUTER_TTL"),
    ("daimon.core.host_calls", "CONFIRMED_CALL_TTL_S"),
    ("daimon.core.lead_intake", "_FENCE_RESERVE"),
    ("daimon.core.lead_intake", "_MAX_REOPENED_FENCE"),
    ("daimon.core.lead_intake_workflow", "STEP_BUDGET"),
    ("daimon.core.mcp_auth", "ADMIN_CODING_KEY_TTL_DAYS"),
    ("daimon.core.mcp_auth", "CHAT_TOKEN_TTL"),
    ("daimon.core.mcp_auth", "CONFIRMED_CALL_MAX_TTL_S"),
    ("daimon.core.mcp_auth", "OWNER_CODING_KEY_TTL_DAYS"),
    ("daimon.core.mcp_identity", "TOKEN_TTL"),
    ("daimon.core.mcp_oauth.handshake", "FLOW_TTL"),
    ("daimon.core.mcp_tool_listing", "FAILED_REUSE_S"),
    ("daimon.core.mcp_vault", "RELAY_READ_TTL"),
    ("daimon.core.mcp_vault_janitor", "RELAY_VAULT_GRACE"),
    ("daimon.core.monitoring", "_ANY_TTL"),
    ("daimon.core.native_admins", "GROUP_LOOKUP_FAILURE_TTL_S"),
    ("daimon.core.native_admins", "GROUP_MEMBERS_TTL_S"),
    ("daimon.core.notebooks.upload", "_DEFAULT_TTL_DAYS"),
    ("daimon.core.notebooks.upload", "_MAX_TTL_DAYS"),
    ("daimon.core.notebooks.upload", "_UPLOAD_TTL_SECONDS"),
    ("daimon.core.observability", "_EVENT_TEXT_BUDGET"),
    ("daimon.core.operator_tokens", "MAX_TTL_DAYS"),
    ("daimon.core.operator_tokens", "RENEW_WINDOW"),
    ("daimon.core.ops_alerts", "_WINDOW_S"),
    ("daimon.core.ops_overview", "ACTIVE_WINDOW"),
    ("daimon.core.outbound.reach", "CLIENT_WINDOW"),
    ("daimon.core.output_delivery", "MAX_BYTES_CEILING"),
    ("daimon.core.panel_operator_tokens", "PANEL_TTL_DAYS"),
    ("daimon.core.participation_gates", "BATCH_MAX_QUIET_PERIODS"),
    ("daimon.core.participation_gates", "RATE_LIMIT_WINDOW"),
    ("daimon.core.platform_names", "_MISS_TTL_S"),
    ("daimon.core.platform_names", "_STATUS_TTL_S"),
    ("daimon.core.platform_system", "_PLATFORMS"),
    ("daimon.core.platform_system", "_SHIPPED_FORMAT"),
    ("daimon.core.posted_controls.lifecycle", "REMIND_MIN_LEFT_S"),
    ("daimon.core.promo_credit", "REDEEM_FAILURE_WINDOW"),
    ("daimon.core.promo_settlement", "LATE_SPEND_GRACE"),
    ("daimon.core.provider_key_gate", "RENEW_EVERY_S"),
    ("daimon.core.reports.publish", "_UPLOAD_TTL_SECONDS"),
    ("daimon.core.retention", "LOGIN_GRACE"),
    ("daimon.core.retention", "RETRY_AFTER"),
    ("daimon.core.selfhosted_models", "CATALOG_TTL"),
    ("daimon.core.selfhosted_models", "_LIVE_PENDING_FOR_S"),
    ("daimon.core.selfhosted_models", "_LIVE_READ_FOR_S"),
    ("daimon.core.server_skills.node", "SERVES_TTL_S"),
    ("daimon.core.session_compat", "UNAVAILABLE_RETRY_AFTER"),
    ("daimon.core.session_preparation", "BUSY_RETRY_S"),
    ("daimon.core.skill_loading", "SKILL_FILES_TTL"),
    ("daimon.core.skill_sync.resync_queue", "_LEASE_FOR"),
    ("daimon.core.skills.latest_versions", "LATEST_VERSION_TTL_S"),
    ("daimon.core.slack_customize_scope", "_TTL_SECONDS"),
    ("daimon.core.stores.company_data_calls", "_SETTLE_WITHIN"),
    ("daimon.core.stores.company_data_changes", "MAX_WAITING"),
    ("daimon.core.stores.company_data_changes", "WAITS"),
    ("daimon.core.stores.connection_run_asks", "TELL_FOR"),
    ("daimon.core.stores.discord_admission_kv", "_TTL_S"),
    ("daimon.core.stores.file_grants", "DRAWN_FOR"),
    ("daimon.core.stores.file_grants", "OPEN_FOR"),
    ("daimon.core.stores.file_uploads", "UPLOAD_TTL"),
    ("daimon.core.stores.github_issued_tokens", "EXPIRED_GRACE"),
    ("daimon.core.stores.github_issued_tokens", "PENDING_GRACE"),
    ("daimon.core.stores.github_router_sessions", "GITHUB_ROUTER_SESSION_TTL"),
    ("daimon.core.stores.helper_asks", "FILES_TTL"),
    ("daimon.core.stores.lead_intake_notices", "SCAN_GRACE"),
    ("daimon.core.stores.pending_skill_adds", "PENDING_SKILL_ADD_TTL"),
    ("daimon.core.stores.reach_tallies", "KEEP_FOR"),
    ("daimon.core.stores.tenant_retirement", "RETRY_FIRST"),
    ("daimon.core.stores.tenant_retirement", "RETRY_MAX"),
    ("daimon.core.stores.watches", "NOTICE_RETRY_FIRST"),
    ("daimon.core.stores.watches", "NOTICE_RETRY_LONGEST"),
    ("daimon.core.stores.watches", "NOTICE_RETRY_WINDOW"),
    ("daimon.core.stores.watches", "WEB_POLL_TOOL"),
    ("daimon.core.stores.worker_ownership", "OWNER_HARD_EXIT_S"),
    ("daimon.core.stores.worker_ownership", "OWNER_LOSS_GRACE_S"),
    ("daimon.core.stores.worker_ownership", "OWNER_PROBE_INTERVAL_S"),
    ("daimon.core.stores.worker_ownership", "OWNER_PROBE_TIMEOUT_S"),
    ("daimon.core.stores.worker_ownership", "OWNER_RETRY_BUDGET_S"),
    ("daimon.core.stores.worker_ownership", "OWNER_SCHEDULING_MARGIN_S"),
    ("daimon.core.stores.workflow_publish_requests", "TELL_FOR"),
    ("daimon.core.switch_cards", "SWITCH_CARD_MAX_S"),
    ("daimon.core.teams_file_offers", "OFFER_TTL_S"),
    ("daimon.core.token_exchange", "SUBJECT_TOKEN_TTL"),
    ("daimon.core.turn.ceiling", "LONGEST_TURN_CEILING_S"),
    ("daimon.core.turn.ceiling", "PINNED_CHAT_TOKEN_MAX_TTL_S"),
    ("daimon.core.turn.ceiling", "PROVIDER_TURN_TOKEN_MAX_TTL_S"),
    ("daimon.core.turn.ceiling", "TURN_CEILING_S"),
    ("daimon.core.turn.ceiling", "_MIN_REMAINING_S"),
    ("daimon.core.turn.driver", "_WOULD_STALL_STEPS_S"),
    ("daimon.core.turn.gemini_state", "HOLD_TTL"),
    ("daimon.core.turn.mcp_context", "NO_TOOL_S"),
    ("daimon.core.turn.mcp_context", "OFFERING_S"),
    ("daimon.core.turn.mcp_context", "REST_S"),
    ("daimon.core.turn.mcp_context", "REUSE_S"),
    ("daimon.core.turn.openai_environment", "MISS_TTL"),
    ("daimon.core.turn.persistence", "LEASE_TTL"),
    ("daimon.core.turn.persistence", "_RENEW_GIVE_UP_MARGIN_S"),
    ("daimon.core.turn.replace_binding", "BUSY_RETRY_S"),
    ("daimon.core.turn.replace_binding", "REPLACEMENT_LEASE_TTL"),
    ("daimon.core.turn.run", "_NOTICE_TTL"),
    ("daimon.core.turn.selfhosted_host", "BUSY_RETRY_S"),
    ("daimon.core.turn.selfhosted_host", "REFUSAL_FORGOTTEN_AFTER"),
    ("daimon.core.turn.selfhosted_host", "REFUSED_FOR"),
    ("daimon.core.turn.selfhosted_host", "UPDATE_LEASE_TTL"),
    ("daimon.core.turn.selfhosted_late_usage", "SETTLE_GRACE"),
    ("daimon.core.turn.template_mcp", "RENEW_TTL"),
    ("daimon.core.turn.thread_queue", "QUEUE_NOTICE_AFTER_S"),
    ("daimon.core.turn.unattended", "PRINCIPAL_RECHECK_SECONDS"),
    ("daimon.core.turn_queue", "_WAIT_SAMPLE"),
    ("daimon.core.usage_outbox_drain", "DRAIN_BATCH"),
    ("daimon.core.usage_sweep", "DRAIN_MAX_PAGES"),
    ("daimon.core.usage_sweep", "SETTLE_MAX_PAGES"),
    ("daimon.core.usage_sweep", "_DRAIN_BATCH"),
    ("daimon.core.web_admin", "SIGN_IN_LINK_TTL"),
    ("daimon.core.wizard.expiry", "DEFAULT_TTL"),
    ("daimon.core.wizard.expiry", "MIN_TTL"),
    ("daimon.core.wizard.expiry", "UNKNOWN_SIGNATURE_TTL"),
    ("daimon.core.workflows.action_step", "MAX_TIMEOUT_S"),
    ("daimon.core.workflows.answers", "REFUSALS_PER_WAIT"),
    ("daimon.core.workflows.chat_cards", "FOLLOW_FOR"),
    ("daimon.core.workflows.code_step", "MAX_TIMEOUT_S"),
    ("daimon.core.workflows.runs", "BLOCKED_FOR"),
    ("daimon.core.workflows.runs", "BLOCKED_RECHECK"),
    ("daimon.core.workflows.runs", "REPLAY_WINDOW"),
    ("daimon.core.workflows.spec", "MAX_AGENT_TIMEOUT"),
    ("daimon.core.workflows.spec", "MAX_CODE_TIMEOUT"),
    ("daimon.core.workflows.tool_client", "_OWN_CALL_TTL_S"),
    ("daimon.core.workflows.validate", "DEFAULT_RUN_BUDGET_USD"),
}

# These keep their production value in tests because they are part of the value
# being validated or stored, rather than a wait that a test has to sit through.
REAL_VALUE_EXCEPTIONS = {
    ("daimon.core.db", "_KEEPALIVES"): "TCP keepalive settings do not schedule test waits",
    (
        "daimon.core.db",
        "_PROVIDER_LOCK_TIMEOUT_MS",
    ): "900-second provider lock budget already exceeds a test call",
    (
        "daimon.core.compute_cloud_run",
        "_DELETE_WAIT",
    ): "requested Google wait duration, tested as API payload",
    (
        "daimon.adapters.discord.audience_sync",
        "SWITCH_RETRY_S",
    ): "backoff tested with injected sleep",
    (
        "daimon.adapters.discord.file_edit_card",
        "_EVERY_S",
    ): "watch cadence tested with injected sleep",
    (
        "daimon.adapters.discord.lifecycle",
        "_DEBOUNCE_S",
    ): "progress cadence tested with a fixed clock",
    (
        "daimon.adapters.discord.room_write_approval",
        "_SETTLEMENT_WATCH_S",
    ): "stored settlement age, tested with a fixed clock",
    ("daimon.adapters.mcp.tools.hub", "HUB_WAIT_S"): "derived request and finish budgets",
    ("daimon.adapters.teams.reactions", "MAX_WAIT_S"): "rate limit tested with fake sleep",
    ("daimon.adapters.teams.reactions", "MIN_INTERVAL_S"): "rate limit tested with fake sleep",
    ("daimon.core.bot_access", "BOT_ACCESS_RETRY_DELAY"): "stored retry date",
    (
        "daimon.core.context_provider",
        "FIRST_CALL_CEILING_SECONDS",
    ): "turn deadline tested with a stopped clock",
    (
        "daimon.core.context_provider",
        "KEEPWARM_TICK_SECONDS",
    ): "poll cadence tested with a fake clock and sleep",
    (
        "daimon.core.context_provider",
        "TURN_CEILING_SECONDS",
    ): "turn deadline tested with a stopped clock",
    ("daimon.core.continuity.wakes", "WAKE_RETRY_DELAY"): "stored retry date",
    ("daimon.core.continuity.wakes", "WAKE_UNAVAILABLE_DELAY"): "stored retry date",
    ("daimon.core.continuity.timers", "TIMER_MIN_DELAY"): "minimum accepted timer date",
    ("daimon.core.continuity.timers", "TIMER_MAX_DELAY"): "maximum accepted timer date",
    ("daimon.core.turn.ceiling", "TURN_CEILING_S"): "accepted turn duration",
    ("daimon.core.turn.ceiling", "LONGEST_TURN_CEILING_S"): "maximum accepted turn duration",
    ("daimon.core.workflows.action_step", "MAX_TIMEOUT_S"): "maximum accepted step duration",
    ("daimon.core.workflows.code_step", "MAX_TIMEOUT_S"): "maximum accepted step duration",
    ("daimon.core.workflows.spec", "MAX_AGENT_TIMEOUT"): "validated workflow duration",
    ("daimon.core.workflows.spec", "MAX_CODE_TIMEOUT"): "validated workflow duration",
    ("daimon.core.stores.worker_ownership", "OWNER_LOSS_GRACE_S"): "derived lock safety margin",
    (
        "daimon.core.stores.worker_ownership",
        "OWNER_PROBE_INTERVAL_S",
    ): "owner phases tested with injected sleep",
    (
        "daimon.core.stores.worker_ownership",
        "OWNER_PROBE_TIMEOUT_S",
    ): "owner phases tested with injected sleep",
    (
        "daimon.core.stores.worker_ownership",
        "OWNER_RETRY_BUDGET_S",
    ): "owner phases tested with injected sleep",
    (
        "daimon.core.workflows.engine",
        "_BACKOFF_S",
    ): "stored retry schedule, tested without sleeping",
}

# Constants imported by value need their consumer binding updated too.
ALIASES = {
    ("daimon.core.purge", "PURGE_LOCK_TIMEOUT"): (
        "daimon.core.erasure",
        "PURGE_LOCK_TIMEOUT",
    ),
    ("daimon.adapters.cli.commands.agents", "FACE_WAIT_S"): (
        "daimon.adapters.cli.runtime",
        "FACE_WAIT_S",
    ),
    ("daimon.adapters.cli.commands.channels", "FACE_WAIT_S"): (
        "daimon.adapters.cli.runtime",
        "FACE_WAIT_S",
    ),
    ("daimon.adapters.cli.commands.smoke", "SMOKE_TIMEOUT_S"): (
        "daimon.core.smoke",
        "SMOKE_TIMEOUT_S",
    ),
    ("daimon.adapters.discord.bot", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.adapters.discord.bot", "ORPHAN_INTERRUPT_TIMEOUT_S"): (
        "daimon.core.ma",
        "ORPHAN_INTERRUPT_TIMEOUT_S",
    ),
    ("daimon.adapters.discord.runtime", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.adapters.mcp.connector_relay", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.adapters.mcp.door_relay", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.adapters.mcp.github_router", "POOL_TIMEOUT"): (
        "daimon.adapters.mcp.identity_relay",
        "POOL_TIMEOUT",
    ),
    ("daimon.adapters.mcp.github_router", "POST_READ_TIMEOUT"): (
        "daimon.adapters.mcp.identity_relay",
        "POST_READ_TIMEOUT",
    ),
    ("daimon.adapters.mcp.personal_decision", "FACTS_WAIT_POLL_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_POLL_S",
    ),
    ("daimon.adapters.mcp.personal_decision", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.adapters.mcp.tools.agent_chat", "RECHECK_S"): (
        "daimon.adapters.mcp.tools._agent_chat_safety",
        "RECHECK_S",
    ),
    ("daimon.adapters.mcp.tools.host_web_fetch", "FETCH_TIMEOUT_S"): (
        "daimon.core.host_web_fetch",
        "FETCH_TIMEOUT_S",
    ),
    ("daimon.adapters.slack.runtime", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.adapters.teams.app", "RECLAIM_INTERVAL_S"): (
        "daimon.adapters.teams.admissions",
        "RECLAIM_INTERVAL_S",
    ),
    ("daimon.adapters.teams.app", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.direct_chats", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.http_service", "DRAIN_GRACE_S"): (
        "daimon.adapters.teams.app",
        "DRAIN_GRACE_S",
    ),
    ("daimon.adapters.teams.installations", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.runtime", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.adapters.teams.setup_conversation", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.workflow_asks", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.workflow_cards", "SEND_TIMEOUT_S"): (
        "daimon.adapters.teams.lifecycle",
        "SEND_TIMEOUT_S",
    ),
    ("daimon.adapters.web.nodes.exchange", "NODE_TIMEOUT_S"): (
        "daimon.core.node_exchange",
        "NODE_TIMEOUT_S",
    ),
    ("daimon.adapters.web.runtime", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.core.continuity.watch_reports", "WAKE_POLL_INTERVAL_S"): (
        "daimon.core.continuity.wakes",
        "WAKE_POLL_INTERVAL_S",
    ),
    ("daimon.core.door_decision", "FACTS_WAIT_POLL_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_POLL_S",
    ),
    ("daimon.core.door_decision", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.core.door_hosted", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.core.door_issue", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.core.door_send", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.core.lead_intake_workflow", "DEFAULT_TIMEOUT_S"): (
        "daimon.core.workflows.action_step",
        "DEFAULT_TIMEOUT_S",
    ),
    ("daimon.core.provider_turn_cost", "DELAYS_S"): (
        "daimon.core.turn.openai_late_usage",
        "DELAYS_S",
    ),
    ("daimon.core.routine_delivery", "DELIVERY_POLL_INTERVAL_S"): (
        "daimon.core.delivery",
        "DELIVERY_POLL_INTERVAL_S",
    ),
    ("daimon.core.turn.admission", "FACTS_WAIT_S"): (
        "daimon.core.stores.audience_facts",
        "FACTS_WAIT_S",
    ),
    ("daimon.core.turn.driver", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.core.turn.driver", "REPLAY_TIMEOUT_S"): ("daimon.core.ma", "REPLAY_TIMEOUT_S"),
    ("daimon.core.turn.gemini", "REPLAY_TIMEOUT_S"): ("daimon.core.ma", "REPLAY_TIMEOUT_S"),
    ("daimon.core.turn.hosted_io", "REPLAY_TIMEOUT_S"): ("daimon.core.ma", "REPLAY_TIMEOUT_S"),
    ("daimon.core.turn.io", "REPLAY_TIMEOUT_S"): ("daimon.core.ma", "REPLAY_TIMEOUT_S"),
    ("daimon.core.turn.openai_host", "READ_TIMEOUT_S"): (
        "daimon.core.turn.openai_late_usage",
        "READ_TIMEOUT_S",
    ),
    ("daimon.core.turn.run", "CLEANUP_BUDGET_S"): (
        "daimon.core.turn.lifecycle",
        "CLEANUP_BUDGET_S",
    ),
    ("daimon.core.turn.run", "SETTLE_BUDGET_S"): ("daimon.core.usage_sweep", "SETTLE_BUDGET_S"),
}

# Defaults bind at import time, before a module global can be patched.
CAPTURED_DEFAULTS = (
    ("daimon.adapters.discord.audience_sync", "AudienceSync.__init__", "db_wait_s", "DB_WAIT_S"),
    ("daimon.adapters.discord.audience_sync", "AudienceSync.__init__", "debounce_s", "DEBOUNCE_S"),
    (
        "daimon.adapters.discord.audience_sync",
        "AudienceSync.__init__",
        "switch_wait_s",
        "SWITCH_WAIT_S",
    ),
    (
        "daimon.adapters.discord.billing_panel.read",
        "resolve_shown_names",
        "timeout_s",
        "NAME_FETCH_TIMEOUT_S",
    ),
    ("daimon.adapters.mcp.door_write_transport", "exchange_guarded", "io_seconds", "_IO_SECONDS"),
    ("daimon.adapters.mcp.skill_files", "build_skill_files_route", "wait_s", "_WAIT_S"),
    (
        "daimon.adapters.mcp.tools.agent_chat",
        "_await_turn_impl",
        "wait_seconds",
        "AWAIT_TURN_MAX_S",
    ),
    (
        "daimon.adapters.slack.billing_panel.names",
        "lookup_name",
        "timeout_s",
        "NAME_LOOKUP_TIMEOUT_S",
    ),
    (
        "daimon.adapters.slack.billing_panel.names",
        "name_shown_spenders",
        "timeout_s",
        "NAME_LOOKUP_TIMEOUT_S",
    ),
    (
        "daimon.adapters.slack.boot_sweep",
        "retire_orphaned_turns",
        "budget_seconds",
        "_SWEEP_BUDGET_SECONDS",
    ),
    ("daimon.adapters.slack.channel_listing", "list_all_once", "info_gap_s", "INFO_GAP_S"),
    ("daimon.adapters.slack.channel_listing", "list_all_once", "page_gap_s", "PAGE_GAP_S"),
    ("daimon.adapters.slack.channel_listing", "list_workspace", "page_gap_s", "PAGE_GAP_S"),
    (
        "daimon.adapters.teams.activity_feed",
        "ActivityFeed.__init__",
        "timeout_s",
        "NOTICE_TIMEOUT_S",
    ),
    ("daimon.adapters.teams.billing_panel", "channel_labels", "timeout_s", "NAME_LOOKUP_TIMEOUT_S"),
    ("daimon.adapters.teams.billing_panel", "roster_names", "timeout_s", "NAME_LOOKUP_TIMEOUT_S"),
    ("daimon.adapters.teams.channel_listing", "_list_team", "timeout_s", "TEAM_TIMEOUT_S"),
    ("daimon.adapters.teams.channel_listing", "list_all_once", "team_gap_s", "TEAM_GAP_S"),
    ("daimon.adapters.teams.channel_listing", "list_all_once", "team_timeout_s", "TEAM_TIMEOUT_S"),
    ("daimon.adapters.teams.lifecycle", "TimedSender.__init__", "timeout", "SEND_TIMEOUT_S"),
    ("daimon.adapters.teams.member_sync", "TeamMembers.__init__", "chat_gap_s", "CHAT_GAP_S"),
    ("daimon.adapters.teams.member_sync", "TeamMembers.__init__", "team_gap_s", "TEAM_GAP_S"),
    (
        "daimon.adapters.teams.member_sync",
        "TeamMembers.__init__",
        "team_timeout_s",
        "TEAM_TIMEOUT_S",
    ),
    (
        "daimon.adapters.teams.runtime",
        "hold_owner_key",
        "watch_interval_s",
        "OWNER_WATCH_INTERVAL_S",
    ),
    (
        "daimon.adapters.web.boot_sweep",
        "sweep_expired_artifacts_forever",
        "every_s",
        "ARTIFACT_SWEEP_EVERY_S",
    ),
    (
        "daimon.adapters.web.boot_sweep",
        "sweep_expired_web_sessions_forever",
        "every_s",
        "SESSION_SWEEP_EVERY_S",
    ),
    (
        "daimon.adapters.web.boot_sweep",
        "sweep_stale_web_uploads_forever",
        "every_s",
        "UPLOAD_SWEEP_EVERY_S",
    ),
    ("daimon.adapters.web.card_listener", "NoticeListener.__init__", "retry_s", "RETRY_S"),
    ("daimon.adapters.web.single_process", "hold_web_process_lock", "ping_seconds", "PING_SECONDS"),
    ("daimon.core.agent_chat_turns", "AgentChats.__init__", "heartbeat_s", "HEARTBEAT_S"),
    (
        "daimon.core.channel_budget_notice",
        "run_budget_alert_poller",
        "interval_s",
        "ALERT_POLL_INTERVAL_S",
    ),
    ("daimon.core.channel_listing", "run_channel_listing", "first_round_s", "FIRST_ROUND_S"),
    ("daimon.core.channel_listing", "run_channel_listing", "interval_s", "LISTING_INTERVAL_S"),
    ("daimon.core.company_data_calls", "CallLog.__init__", "gather_s", "_GATHER_S"),
    ("daimon.core.company_data_calls", "CallLog.__init__", "write_timeout_s", "_WRITE_TIMEOUT_S"),
    ("daimon.core.confirmation", "prompt_for_tool_call", "timeout", "CONFIRMATION_TIMEOUT"),
    ("daimon.core.connections.move_sweep", "sweep", "pace_s", "PACE_S"),
    ("daimon.core.continuity.wakes", "run_wake_poller", "interval_s", "WAKE_POLL_INTERVAL_S"),
    ("daimon.core.delivery", "run_poller", "interval_s", "DELIVERY_POLL_INTERVAL_S"),
    (
        "daimon.core.discord_rest",
        "DiscordRestReader.__init__",
        "request_timeout_s",
        "REQUEST_TIMEOUT_S",
    ),
    (
        "daimon.core.discord_rest",
        "DiscordRestReader.__init__",
        "retry_backoff_s",
        "RETRY_BACKOFF_S",
    ),
    (
        "daimon.core.discord_rest",
        "DiscordRestReader.__init__",
        "scan_deadline_s",
        "SCAN_DEADLINE_S",
    ),
    ("daimon.core.github_person_answers", "ensure", "wait", "PERSON_WAIT"),
    ("daimon.core.github_person_answers", "reach_for_request", "wait", "PERSON_WAIT"),
    ("daimon.core.lead_intake_notices", "run_lead_notice_poller", "interval_s", "POLL_INTERVAL_S"),
    ("daimon.core.mcp_skills.install", "fetch_server_skill", "deadline_s", "FETCH_DEADLINE_S"),
    ("daimon.core.mcp_tool_call", "pinned_http_client", "timeout", "REQUEST_TIMEOUT_S"),
    (
        "daimon.core.posted_controls.lifecycle",
        "PostedConfirmations.__init__",
        "post_wait_s",
        "POST_WAIT_S",
    ),
    ("daimon.core.skill_loading", "fetch_loadable_skills_within", "wait_s", "NOTICE_WAIT_S"),
    ("daimon.core.smoke", "run_smoke_check", "timeout_s", "SMOKE_TIMEOUT_S"),
    (
        "daimon.core.stores.discord_gateway_lease",
        "GatewayLease.__init__",
        "op_timeout_s",
        "GATEWAY_OP_TIMEOUT_S",
    ),
    (
        "daimon.core.stores.discord_gateway_lease",
        "GatewayLease.__init__",
        "poll_interval_s",
        "GATEWAY_POLL_INTERVAL_S",
    ),
    ("daimon.core.teams_graph", "GraphClient.send", "timeout", "GRAPH_TIMEOUT_S"),
    ("daimon.core.turn.gemini", "GeminiTurnIO.abandon_native", "timeout_s", "ABANDON_TIMEOUT_S"),
    ("daimon.core.turn.host_spend_cap", "SpendGuard.__init__", "interval_s", "POLL_INTERVAL_S"),
    ("daimon.core.turn.openai_late_usage", "DurableRereads.__init__", "budget_s", "PASS_BUDGET_S"),
    (
        "daimon.core.turn.openai_late_usage",
        "DurableRereads.__init__",
        "delays_s",
        "DURABLE_DELAYS_S",
    ),
    ("daimon.core.turn.openai_late_usage", "LateUsage.__init__", "delays_s", "DELAYS_S"),
    ("daimon.core.turn.openai_late_usage", "reread_turn", "read_timeout_s", "READ_TIMEOUT_S"),
    (
        "daimon.core.turn.persistence",
        "TurnPersistence.__init__",
        "renew_interval_s",
        "LEASE_RENEW_INTERVAL_S",
    ),
    (
        "daimon.core.turn.selfhosted_late_usage",
        "SelfhostedRereads.__init__",
        "delays_s",
        "DELAYS_S",
    ),
    ("daimon.core.usage_sweep", "settle_finished_turn", "budget_s", "SETTLE_BUDGET_S"),
)


def test_value(original: object, mode: str, name: str) -> object:
    """Keep live budgets generous and polling intervals almost instant in tests."""
    if isinstance(original, dict):
        return {
            key: test_value(value, mode, f"{key}_MS" if key.endswith("_timeout") else key)
            for key, value in cast("dict[str, object]", original).items()
        }
    if isinstance(original, tuple):
        items = cast("tuple[object, ...]", original)
        if mode == "short" and items and all(isinstance(item, (int, float)) for item in items):
            largest = max(cast("tuple[int | float, ...]", items))
            if largest > SHORT_SECONDS:
                return tuple(
                    item * SHORT_SECONDS / largest
                    for item in cast("tuple[int | float, ...]", items)
                )
        return tuple(test_value(item, mode, name) for item in items)
    if isinstance(original, timedelta):
        bound = timedelta(seconds=LONG_SECONDS if mode == "long" else SHORT_SECONDS)
        return max(original, bound) if mode == "long" else min(original, bound)
    if isinstance(original, str):
        match = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h)?", original)
        if match is None:
            raise TypeError(f"Unsupported time limit {name}: {original!r}")
        value = float(match[1])
        if value == 0:
            return original  # PostgreSQL uses zero for no timeout.
        unit = match[2] or ("ms" if name.endswith("_MS") else "s")
        scale = {"ms": 1_000.0, "s": 1.0, "m": 1 / 60, "h": 1 / 3_600}[unit]
        bound = (LONG_SECONDS if mode == "long" else SHORT_SECONDS) * scale
        adjusted = max(value, bound) if mode == "long" else min(value, bound)
        return original if adjusted == value else f"{adjusted:g}{match[2] or ''}"
    if isinstance(original, (int, float)):
        bound = (LONG_SECONDS if mode == "long" else SHORT_SECONDS) * (
            1_000 if name.endswith("_MS") else 1
        )
        result = max(original, bound) if mode == "long" else min(original, bound)
        return int(result) if isinstance(original, int) and mode == "long" else result
    raise TypeError(f"Unsupported time limit {name}: {original!r}")


def _function(module: ModuleType, qualname: str, parameter: str) -> object:
    target: object = module
    for part in qualname.split("."):
        target = inspect.getattr_static(target, part)
    if isinstance(target, (staticmethod, classmethod)):
        target = inspect.getattr_static(cast("object", target), "__func__")
    while (
        inspect.isfunction(target)
        and parameter not in inspect.signature(target, follow_wrapped=False).parameters
    ):
        target = getattr(target, "__wrapped__", None)
    return target


class _TimeLimitLoader(importlib.abc.Loader):
    def __init__(self, loader: importlib.abc.Loader, patcher: TimeLimitPatcher) -> None:
        self.loader = loader
        self.patcher = patcher

    def create_module(self, spec: ModuleSpec) -> ModuleType | None:
        return self.loader.create_module(spec)

    def exec_module(self, module: ModuleType) -> None:
        self.loader.exec_module(module)
        self.patcher.patch_module(module)


class _TimeLimitFinder(importlib.abc.MetaPathFinder):
    def __init__(self, patcher: TimeLimitPatcher) -> None:
        self.patcher = patcher

    def find_spec(
        self, fullname: str, path: Sequence[str] | None = None, target: ModuleType | None = None
    ) -> ModuleSpec | None:
        if fullname not in self.patcher.module_names:
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec is not None and spec.loader is not None:
            spec.loader = _TimeLimitLoader(spec.loader, self.patcher)
        return spec


class TimeLimitPatcher:
    """Apply the shared test policy to loaded and later imported source modules."""

    def __init__(self) -> None:
        self.monkeypatch = pytest.MonkeyPatch()
        self.adjusted: dict[tuple[str, str], object] = {}
        self.module_names = {module for module, _ in LIMITS} | {module for module, _ in ALIASES}
        self.finder = _TimeLimitFinder(self)

    def install(self) -> None:
        sys.meta_path.insert(0, self.finder)
        for module in tuple(sys.modules.values()):
            if module.__name__ in self.module_names:
                self.patch_module(module)

    def undo(self) -> None:
        sys.meta_path.remove(self.finder)
        self.monkeypatch.undo()

    def patch_module(self, module: ModuleType) -> None:
        module_name = module.__name__
        for (owner, name), mode in LIMITS.items():
            if owner == module_name:
                actual = getattr(module, name)
                adjusted = test_value(actual, mode, name)
                self.adjusted[owner, name] = adjusted
                self.monkeypatch.setattr(module, name, adjusted)
        for (owner, name), (source, source_name) in ALIASES.items():
            if owner == module_name:
                if (source, source_name) not in self.adjusted:
                    source_module = sys.modules.get(source)
                    if source_module is None:
                        raise RuntimeError(f"{module_name}.{name} has no loaded source")
                    self.patch_module(source_module)
                self.monkeypatch.setattr(module, name, self.adjusted[source, source_name])
        for owner, qualname, parameter, constant in CAPTURED_DEFAULTS:
            if owner != module_name:
                continue
            function = _function(module, qualname, parameter)
            if not inspect.isfunction(function):
                raise TypeError(f"Cannot patch {module_name}.{qualname}")
            signature = inspect.signature(function, follow_wrapped=False)
            param = signature.parameters[parameter]
            adjusted = self.adjusted[owner, constant]
            if param.kind is inspect.Parameter.KEYWORD_ONLY:
                keyword_defaults: dict[str, object] = dict(function.__kwdefaults__ or {})
                keyword_defaults[parameter] = adjusted
                self.monkeypatch.setattr(function, "__kwdefaults__", keyword_defaults)
            else:
                positional = [
                    item.name
                    for item in signature.parameters.values()
                    if item.kind
                    in (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
                ]
                positional_defaults = list[object](function.__defaults__ or ())
                index = positional.index(parameter) - (len(positional) - len(positional_defaults))
                if index < 0:
                    raise ValueError(f"No default on {module_name}.{qualname}:{parameter}")
                positional_defaults[index] = adjusted
                self.monkeypatch.setattr(function, "__defaults__", tuple(positional_defaults))
