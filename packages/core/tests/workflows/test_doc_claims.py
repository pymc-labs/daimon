"""Every sentence of the workflows page and the workflow-authoring skill names the test that
backs it, or is listed as guidance that claims nothing (as `GITHUB_MCP_CLAIMS` does)."""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Mapping
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
PAGES = (
    ROOT / "docs/workflows.md",
    ROOT / "docs/workflow-access.md",
    ROOT / "docs/workflows-advanced.md",
    ROOT / "defaults/skills/workflow-authoring/SKILL.md",
)
FIXTURES = ROOT / "web/src/modules/workflows/fixtures/validation.json"

_W = "packages/core/tests/workflows/"
_V = _W + "test_validate.py::test_validator_matches_shared_fixture"
_MCP = "packages/adapters/mcp/tests/tools/test_workflows.py::"
_WEB = "packages/adapters/web/tests/test_workflows_routes.py::"
_CLI = "packages/adapters/cli/tests/commands/test_workflows.py::"
_OPS = "packages/adapters/cli/tests/commands/test_workflows_ops.py::"
_LANES = "packages/adapters/scheduler/tests/test_workflow_agent_lanes.py::"
_ASKS = "packages/adapters/{}/tests/test_workflow_asks.py::"
_GAPS = "tests/parity/test_workflow_chat_gaps.py::test_the_recorded_gaps_still_hold"
_FORMAT = "tests/parity/test_workflow_post_formatting.py::"
_P = _W + "test_post_step.py::"
_MENTION = _W + "test_mentions.py::"
_MSG = "tests/integration/test_message_triggers.py::"
_AWAY_TEST = "test_a_message_tagging_someone_away_gets_one_reaction_and_costs_nothing"
_REACT = f"{_V}[a message trigger with a reaction]"
_REACT_ALONE = f"{_V}[a reaction goes to origin and carries nothing else]"
_NEEDS_TRIGGER = f"{_V}[a reaction needs a message or mention trigger]"
_STATE = _W + "test_state.py::"
_POLLS = _W + "test_polls.py::"
_BOARD = _W + "test_board.py::"
_WINDOW = "packages/adapters/mcp/tests/test_read_window.py::"
_ADMIN_STEPS = (
    "packages/core/tests/test_admin_steps.py::"
    "test_an_admin_is_allowed_a_member_refused_and_a_platform_that_cannot_answer_is_unknown",
    "packages/adapters/scheduler/tests/test_company_emails_action.py::"
    "test_a_members_run_and_a_run_that_cannot_be_checked_list_nothing",
    "packages/adapters/mcp/tests/tools/test_away_action_step.py::"
    "test_an_admins_step_saves_a_member_and_an_unreachable_platform_are_told_why",
)
_ADMIN_PUBLISH = _W + "test_publish_admin_steps.py::"
_EMAILS = "packages/core/tests/stores/test_external_ids.py::test_company_emails_"
_PUBLISH_OWN = (
    _W + "test_publish_checks.py::test_a_sealed_or_own_tool_spec_publishes_only_where_it_can_run"
)
_SEALED = (
    _W + "test_runs.py::test_a_sealed_run_shows_others_how_it_went_and_only_its_owner_what_it_made"
)
_UNATT = (
    _W + "test_unattended.py::test_a_matched_scope_writes_even_when_untrusted_data_steers_the_step"
)
_SCOPED = (
    _W + "test_actions.py::test_a_scoped_action_edits_only_what_this_run_made",
    "packages/core/tests/workflows/test_agent_step.py::"
    "test_a_scoped_call_goes_out_unwatched_only_when_its_arguments_fit",
)
_DATA = "tests/integration/test_workflow_step_data.py::"
_DATA_PUBLISH = _W + "test_data_tools.py::"
_DATA_WRITES = (
    _DATA + "test_live_step_reads_and_makes_only_its_scoped_write",
    _DATA + "test_publishing_a_step_with_a_change_allowed_is_its_approval",
    _DATA + "test_a_step_with_no_live_approval_only_reads",
)
_OTHER = _W + "test_other_tools.py::"
_OTHER_ONCE = _OTHER + "test_an_allowed_call_goes_out_once_exactly_as_it_was_shown"
_OTHER_ALWAYS = _OTHER + "test_always_allow_publishes_that_tool_for_that_step_and_nothing_else"
_OTHER_NO = _OTHER + "test_a_call_nobody_allowed_never_goes_out_and_the_step_goes_on"
_OTHER_STOP = _OTHER + "test_a_call_outside_the_approved_tools_is_refused_or_stops_the_step"
_OTHER_TEST = _OTHER + "test_a_test_run_asks_nobody_about_a_call_and_refuses_it"
_DATA_LIMITED = _DATA + "test_the_sessions_own_rules_refuse_a_write_its_step_only_allows"
_APPROVED = _DATA + "test_an_approved_tool_runs_at_ask_first_and_never_at_no_access"
_NOWHERE = _DATA + "test_a_step_that_works_nowhere_never_reads_for_someone_elses_draft"
_AUDIT = _OTHER + "test_a_run_shows_what_each_call_sent_and_who_approved_it"
_ACTION = "tests/integration/test_workflow_action_data.py::"
_ACTION_READS = _ACTION + "test_an_action_reads_through_daimons_own_server"
_ACTION_STOPS = _ACTION + "test_a_running_action_loses_the_data_server_at_once"
_ACTION_FREE = (
    "tests/integration/test_workflow_leave_list.py::"
    "test_an_admins_workflow_saves_who_is_away_and_never_loses_a_list_it_could_not_read"
)
_ACTION_WRITES = _ACTION + "test_an_action_never_changes_company_data"
_DATA_REFUSED = (
    _DATA_PUBLISH + "test_publishing_refuses_a_data_tool_that_could_not_run",
    _DATA_PUBLISH + "test_a_poll_cannot_call_a_data_tool",
    _DATA_PUBLISH + "test_data_tools_work_only_on_discord",
    _DATA_PUBLISH + "test_data_tools_refuse_a_self_hosted_step",
)
_DATA_HOSTED = (
    "tests/integration/test_workflow_step_data_providers.py::"
    "test_a_step_reads_and_makes_only_its_scoped_write",
    _DATA_PUBLISH + "test_a_step_on_another_provider_publishes_with_data_tools",
)
_DATA_AUTHOR = _DATA + "test_a_step_reads_only_what_its_author_may_read_too"
_DATA_SEEN = (
    _DATA_PUBLISH + "test_publishing_warns_once_who_sees_company_data_and_who_uses_your_access"
)
_DATA_AGAIN = _DATA + "test_a_step_sends_the_same_change_again_only_after_a_certain_failure"
_DATA_RETRY = _DATA + "test_a_step_that_changed_data_never_starts_again_by_itself"
_SKILLS = (
    _W + "test_agent_step.py::test_a_step_loads_its_skills_as_published_until_republished",
    f"{_V}[a poll wait and skills the library has]",
)
_RULES = (
    _W + "test_unattended.py::test_a_tool_takes_its_own_rule_else_the_star_rule_else_refuse",
    _W + "test_agent_step.py::test_a_rule_per_tool_sends_asks_or_refuses_each_write",
)
_ASK = (
    _W + "test_agent_step.py::"
    "test_an_ask_to_write_parks_the_step_and_its_session_hears_what_was_sent",
)
_TRIGGERS = f"{_V}[valid mention, poll and schedule triggers]"
_SHAPES = f"{_V}[mention, poll and schedule shapes]"
_ROUTINE = _W + "test_convert.py::test_converted_step_writes_as_the_server_allows"
_MOVED = (
    _W + "test_routine_translation.py::test_a_routine_works_where_it_posts_and_posts_unless_it_did"
)
_PLACE = (
    _W + "test_validate.py::test_an_agent_works_in_a_channel_or_thread_and_a_personal_one_nowhere"
)
_PRIVATE = _W + "test_validate.py::test_only_a_post_to_the_person_reads_a_personal_steps_result"
_RULES_CASES = _W + "test_validate_rules.py::test_each_rule_raises_exactly_its_problems"
_EACH = _W + "test_fan_out.py::test_each_item_asks_its_own_people_and_their_answers_are_the_output"
_LATE = _W + "test_fan_out.py::test_an_item_reminds_then_times_out_to_its_answer"
_FAIL = (
    _W + "test_fan_out.py::test_an_item_timing_out_to_fail_ends_the_run_and_closes_the_other_asks"
)
_WAIVER = (
    _W + "test_unattended.py::"
    "test_a_workflow_waiver_lifts_the_rule_of_two_for_every_step_but_not_its_write_grants",
    _W
    + "test_actions.py::test_a_workflow_waiver_sends_an_unbound_write_and_records_it_with_its_reason",
    _W + "test_actions.py::test_a_workflow_waiver_holds_only_for_the_reason_and_writers_approved",
)
_CHAT_ASK = (
    _W + "test_chat_cards.py::test_an_agents_publish_reaches_its_person_and_the_picked_admin"
)
_PC = _W + "test_publish_checks.py::"
_OWN_STEP = "test_an_editor_changing_a_step_runs_it_as_themself_with_their_own_approvals"
_DATA_EDIT = "test_an_editor_changing_only_data_keeps_the_publisher_and_their_approvals"
_ONLY_DATA = "test_only_a_schedules_data_and_input_defaults_are_not_a_step_change"
_AS_PUBLISHER = _W + "test_runs.py::test_every_live_run_acts_as_the_publisher_however_it_started"
_TO_STARTER = (
    _W + "test_delivery.py::"
    "test_a_run_by_hand_sends_its_result_to_who_started_it_unless_it_is_the_publishers_own"
)
_APPROVER = (
    _W + "test_chat_cards.py::test_an_approved_request_runs_as_who_approved_it_never_as_the_owner"
)
_KEEPS = (
    "packages/adapters/mcp/tests/test_identity_relay_workflow.py::"
    "test_a_running_step_keeps_its_version_until_the_workflow_is_paused"
)
_GOES_ON = _W + "test_runs.py::test_a_run_in_progress_goes_on_while_its_workflow_is_paused"
_THREAD_TAGS = (
    _W + "test_waits.py::test_an_approval_names_people_by_chat_user_id_and_its_thread_ask_tags_them"
)
_CHAT_IDS = (
    _THREAD_TAGS,
    _P + "test_a_post_names_people_by_chat_user_id_and_leaves_out_unlinked_ones",
    _P + "test_a_post_to_a_chat_user_id_goes_to_their_linked_account",
)
_TOO_FEW = (
    _W + "test_waits.py::test_an_approval_that_needs_more_approvals_than_there_are_approvers_fails",
    _W + "test_fan_out.py::test_too_many_failures_fail_the_for_each_and_cancel_the_rest",
)
_FORK_LIST = _W + "test_fan_out.py::test_a_fork_builds_the_list_again_and_a_redrive_does_not"
_IDENTITY = tuple(
    f"packages/adapters/{p}/tests/test_workflow_delivery.py::{t}"
    for p, t in [
        ("teams", "test_a_post_as_an_agent_carries_its_name_where_identity_is_on"),
        ("slack", "test_a_post_as_an_agent_goes_out_under_its_name_and_face_where_identity_is_on"),
        (
            "discord",
            "test_a_post_as_an_agent_goes_out_under_its_name_and_face_where_identity_is_on",
        ),
    ]
)
_SCHED = "packages/adapters/scheduler/tests/"
_PARITY = _SCHED + "test_moved_routine_parity.py::test_a_moved_routine_posts_what_its_fire_posted"
_PROVIDER = (
    _SCHED + "test_agent_place.py::test_provider_step_runs_in_its_lane_on_the_places_provider",
    _W + "test_runs.py::test_an_agent_step_on_gemini_runs_with_a_model_gemini_has",
)
_SHELL = _W + "test_runs.py::test_an_agent_step_on_openai_needs_its_built_ins_before_the_run"
_DEFAULTS = _W + "test_features.py::test_workflow_features_defaults"
_EDIT = _MCP + "test_edit_workflow_draft_when_edits_add_and_connect_nodes_then_the_revision_moves"
_INBOX = _W + "test_waits.py::test_the_inbox_lists_and_decides_for_the_addressee"
_UNTRUSTED = (
    f"{_V}[untrusted input reaches an unbound write]",
    f"{_V}[a stranger's answer reaches a write]",
    f"{_V}[a write in a lane that saw the web]",
)
_STRANGERS = (
    _ASKS.format("discord")
    + "test_ask_reviewer_in_a_thread_refuses_strangers_and_leaves_chat_alone",
    _ASKS.format("slack") + "test_ask_reviewer_in_a_thread_refuses_strangers",
    _ASKS.format("teams") + "test_ask_reviewer_in_a_thread_refuses_strangers",
)

_CONTAINED = _W + "test_contained_profiles.py::"
_AGENT_STEP = _W + "test_agent_step.py::"
_HEADLESS = "packages/core/tests/test_headless_runner.py::"
CLAIMS: Mapping[str, str | tuple[str, ...]] = {
    "the run says so": (
        _W + "test_engine.py::test_a_finish_says_when_it_leaves_listed_files_out",
        _W + "test_fan_out.py::"
        "test_a_for_each_with_too_many_files_keeps_the_most_a_step_keeps_and_says_so",
        _W + "test_waits.py::test_an_approval_attaching_too_many_files_keeps_the_most_and_says_so",
    ),
    "`output_required` does the same": _RULES_CASES,
    "unless it sits under `has()`": _RULES_CASES,
    "can be any model that provider offers, on every provider": (
        _PROVIDER[1],
        _W + "test_step_model_lane.py::test_publish_takes_a_step_model_where_its_lane_would",
        "tests/parity/test_workflow_step_model.py::"
        "test_publish_and_the_run_take_any_offered_model_and_refuse_the_rest",
    ),
    "needs an owner, its schedules, mentions and messages are skipped": (
        _W + "test_triggers.py::test_a_schedule_is_skipped_while_its_workflow_needs_an_owner",
        _MENTION + "test_a_mention_is_left_to_chat_while_its_workflow_needs_an_owner",
        _MSG + "test_a_message_is_left_alone_while_its_workflow_needs_an_owner",
    ),
    "never fires a day twice or skips it": _W + "test_triggers.py::"
    "test_a_schedule_adopting_the_workflows_zone_never_fires_a_day_twice_or_skips_it",
    "The ask never expires on its own": (
        _W + "test_agent_step.py::"
        "test_a_question_with_fields_asks_a_choice_and_a_note_and_answers_with_both",
        _W + "test_runs.py::test_deadline_and_budget_end_the_run",
    ),
    "Whole and decimal numbers mix": _W
    + "test_expressions.py::test_numeric_mixes_int_and_double_as_json_numbers",
    "a failing expression names the field and the value": (
        _W + "test_expressions.py::test_errors_name_the_function_and_value_without_a_dump",
        _W + "test_expressions.py::test_render_names_the_field_an_error_sits_in",
    ),
    "run the same checks and name each problem": _W
    + "test_publish_checks.py::test_every_entry_shows_publish_checks",
    "Errors include a disabled feature": _W
    + "test_publish_checks.py::test_every_preflight_refusal_has_a_publish_case",
    "does not block": _W + "test_publish_checks.py::test_publish_shows_each_rule_a_run_applies",
    "`required` lists the mandatory ones": _W
    + "test_spec.py::test_nested_properties_required_and_spend_cap_parse_and_are_checked",
    "A refused delivery keeps its reason": _W
    + "test_triggers.py::test_a_refused_event_keeps_its_words_is_logged_and_tells_the_owner_once",
    "answers 409": _W
    + "test_ingress.py::test_a_delivery_to_a_paused_workflow_is_a_409_the_owner_can_see",
    "that nobody can answer fails at once": _W
    + "test_waits.py::test_an_approval_whose_approvers_are_unreachable_fails_with_the_reason",
    "`timeout` is enforced": _W
    + "test_agent_step.py::test_a_turn_past_its_timeout_fails_naming_it",
    "cost counts toward its caller": _W
    + "test_fan_out.py::test_a_childs_budget_is_what_its_caller_has_left_and_its_cost_reaches_it",
    "Calls running at once share it": _W
    + "test_fan_out.py::test_children_running_at_once_share_their_callers_budget",
    "`spend_cap_usd` sets": _W
    + "test_spec.py::test_nested_properties_required_and_spend_cap_parse_and_are_checked",
    "use the workflow's `timezone`": (
        _W + "test_triggers.py::test_a_schedule_without_its_own_zone_reads_the_workflows",
        _W + "test_triggers.py::test_the_spend_cap_day_starts_at_midnight_in_the_workflows_zone",
    ),
    "is a graph of steps that runs on its own": (
        "packages/adapters/scheduler/tests/test_workflow_loops.py::"
        "test_a_manual_run_finishes_through_the_loops"
    ),
    "publish it as a numbered version": "packages/core/tests/stores/test_workflows.py::"
    "test_a_stale_draft_save_is_refused_and_publishing_numbers_versions",
    "tamper-evident record": _W + "test_engine.py::test_ledger_chain_verifies_and_detects_edits",
    "Workflows are On by default": _DEFAULTS,
    "every path refuses": (
        _WEB + "test_every_workflows_route_refuses_when_the_feature_is_off",
        "packages/adapters/mcp/tests/test_capability_gate.py::"
        "test_every_capability_tool_when_its_feature_is_off_is_refused",
        _W + "test_chat_cards.py::test_every_chat_entry_refuses_while_workflows_are_off",
        _W + "test_ingress.py::test_limits_and_switches_refuse_before_anything_is_stored",
        _CLI + "test_every_command_refuses_while_workflows_are_off",
    ),
    "Runs already started stop": "packages/adapters/scheduler/tests/test_workflow_loops.py::"
    "test_the_loops_stop_runs_without_spending_while_workflows_are_off",
    "`${{ }}` expressions": _W
    + "test_expressions.py::test_render_keeps_the_type_of_a_lone_expression_and_joins_text",
    "steps before it.": f"{_V}[reads a later step]",
    "A loop needs": f"{_V}[a loop without max visits]",
    "load skills from the workspace library": _SKILLS,
    "Each publish pins the version": _SKILLS[0],
    "gets its skills' SKILL.md, at most 40,000 characters, or fails before starting": (
        _SKILLS[0],
        _W + "test_agent_step.py::"
        "test_a_step_reads_each_skill_it_loads_from_its_files_or_its_brief",
        _W + "test_agent_step.py::test_a_step_never_starts_without_the_skills_it_reads",
    ),
    "The files a step makes stay available": _W + "test_staged_files.py::"
    "test_staged_files_when_posted_twice_then_stay_until_their_run_is_deleted",
    "Only signed deliveries count": _W + "test_ingress.py::"
    "test_unsigned_requests_cannot_use_up_the_senders_allowance",
    "A delivery over it is dropped": _W + "test_ingress.py::"
    "test_a_rate_limited_delivery_leaves_one_row_a_minute_and_one_owner_notice",
    "lists runs and": _W + "test_list_paging.py::"
    "test_runs_page_when_newer_runs_are_others_then_a_runner_pages_to_their_own",
    "Renaming an agent renames it": _W + "test_agent_rename.py::"
    "test_rename_agent_references_when_workflows_name_it_then_specs_tools_and_grants_follow",
    "A step whose named agent is gone fails": _SCHED + "test_workflow_agent_lookup.py::"
    "test_agent_id_when_agent_is_missing_then_applies_defaults_only_for_the_default_agent",
    "lists `skills` by name": _SKILLS,
    "An `action` calls its tool as `defaults.agent`": (
        _W + "test_validate.py::test_an_action_calls_its_tool_through_the_default_agent",
        "packages/adapters/scheduler/tests/test_workflow_agent_lookup.py::"
        "test_an_action_step_runs_on_the_workflows_default_agent",
    ),
    "a draft with errors cannot be published": (
        f"{_V}[unknown next step]",
        _W + "test_validate.py::test_a_draft_with_errors_cannot_be_published",
    ),
    "A workflow starts by hand": (
        _TRIGGERS,
        _W + "test_runs.py::test_a_manual_run_goes_through_branch_transform_finish",
        _W + "test_triggers.py::test_a_schedule_fires_its_slot_once_and_starts_a_run",
        _W + "test_ingress.py::test_a_signed_delivery_starts_a_run_with_mapped_inputs_once",
        _W + "test_triggers.py::test_a_finished_run_starts_the_workflow_listening_for_it",
    ),
    "call it as a step": (
        _W + "test_fan_out.py::test_a_workflow_step_waits_on_its_child_and_takes_its_output",
        _W + "test_fan_out.py::test_a_workflow_step_takes_the_files_its_childs_finish_posts",
    ),
    "fires each slot once": _W
    + "test_triggers.py::test_a_schedule_fires_its_slot_once_and_starts_a_run",
    "A missed slot is skipped": _W
    + "test_triggers.py::test_a_missed_slot_is_skipped_unless_catch_up_runs_once",
    "checks the sender's signature": (
        _W
        + "test_signatures.py::test_standard_webhooks_reference_vector_verifies_and_tampering_fails",
        _W + "test_signatures.py::test_github_documented_vector_verifies",
        _W + "test_signatures.py::test_stripe_signature_verifies_any_v1_and_refuses_stale",
        _W + "test_signatures.py::test_slack_documented_vector_verifies_within_five_minutes",
        _W + "test_signatures.py::test_bearer_compares_the_token",
    ),
    "Each delivery starts at most one run.": _W
    + "test_ingress.py::test_a_signed_delivery_starts_a_run_with_mapped_inputs_once",
    "A repeat is recognised for 30 days": _W
    + "test_ingress.py::test_a_replayed_github_body_is_a_duplicate_even_past_retention",
    "fails before any of it": _P
    + "test_a_post_none_of_which_went_retries_and_goes_on_the_next_attempt",
    "test URL": _W
    + "test_ingress.py::test_a_listening_test_url_captures_one_delivery_as_a_test_run",
    "step asks people": (
        _ASKS.format("slack") + "test_ask_a_teammate_by_dm_resolves_in_the_thread_under_it",
        *_STRANGERS,
    ),
    "The web app's inbox shows the same asks.": _INBOX,
    "A post or ask is markdown in chat": (
        _FORMAT + "test_an_asks_title_is_a_heading_everywhere",
        _W + "test_waits.py::test_a_chat_ask_heads_its_post_with_the_untitled_step_in_words",
    ),
    "A post's files go on its message": _FORMAT + "test_the_recorded_file_gaps_still_hold",
    "On Teams they follow the message": _FORMAT + "test_the_recorded_file_gaps_still_hold",
    "A file that is too big, or that Daimon cannot read or send": (
        _FORMAT + "test_the_recorded_file_gaps_still_hold",
        "packages/adapters/discord/tests/test_workflow_delivery.py::"
        "test_a_result_carries_its_files_and_names_one_too_big_for_discord",
        "packages/adapters/teams/tests/test_workflow_delivery.py::"
        "test_a_file_teams_cannot_take_is_a_line_and_the_post_still_counts_as_delivered",
    ),
    "On Discord, the person answers by reply": (
        _ASKS.format("discord") + "test_ask_a_teammate_by_dm_resolves_by_reply_and_closes_the_ask",
        _ASKS.format("slack") + "test_ask_a_teammate_by_dm_resolves_in_the_thread_under_it",
        _ASKS.format("teams")
        + "test_ask_a_teammate_by_dm_resolves_by_its_button_and_closes_the_card",
    ),
    "someone who was not asked is refused": _STRANGERS,
    "names no option goes to the step's `otherwise`": _W
    + "test_answers.py::test_a_reply_without_an_option_word_goes_to_otherwise",
    "sends a reply that names no option": _W
    + "test_answers.py::test_a_reply_without_an_option_word_goes_to_otherwise",
    "An answer can be approve or reject": (
        _W + "test_waits.py::test_reject_says_why_and_fails_without_a_reject_route",
        f"{_V}[a choice with one route]",
        _W + "test_waits.py::test_text_answers_become_the_output",
    ),
    "number and yes-or-no fields take typed text": _W
    + "test_waits.py::test_a_chat_form_answer_takes_the_forms_number_and_yes_no_types",
    "Several approvers count as distinct people": _W
    + "test_waits.py::test_n_of_m_counts_distinct_people_and_refuses_self_approval",
    "times out to its own route": _W
    + "test_waits.py::test_timers_arrive_and_approvals_time_out_to_their_route",
    "An agent step can also ask a question.": _W
    + "test_agent_step.py::test_a_question_parks_the_step_and_the_answer_resumes_its_session",
    "the answer resumes the agent's session": _W
    + "test_agent_step.py::test_a_question_parks_the_step_and_the_answer_resumes_its_session",
    "on a canvas from a blank draft or a starter": (
        _WEB + "test_a_blank_workflow_is_drafted_published_and_run_to_the_end",
        _WEB + "test_each_starter_template_creates_a_draft_that_validates",
    ),
    "Ask Daimon, beside the canvas": (
        _WEB + "test_ask_daimon_message_when_a_node_is_selected_names_the_workflow_to_the_agent",
        "packages/core/tests/test_turn_origin.py::"
        "test_render_turn_origin_when_a_workflow_is_open_names_it_and_the_selected_node",
    ),
    "A private workflow is hidden": _WEB
    + "test_a_private_workflow_is_hidden_from_a_member_until_it_is_shared",
    "opens the workflows panel": "tests/parity/test_workflow_chat_gaps.py::"
    "test_every_chat_platform_has_the_workflows_panel",
    "the agent does not publish or start a live run itself": _MCP
    + "test_in_a_chat_turn_publish_and_runs_answer_with_cards",
    "It posts a card for you to press": _MCP
    + "test_in_a_chat_turn_publish_and_runs_answer_with_cards",
    "shows on a run card that follows it": _W
    + "test_chat_cards.py::test_a_confirmed_run_starts_on_its_card_and_the_card_follows_it",
    "A Post step does the same mid-run": _P
    + "test_a_post_step_waits_for_its_post_and_outputs_where_it_landed",
    "A Finish step can post the result": (
        _W + "test_delivery.py::test_targets_name_threads_on_every_platform",
        _W + "test_delivery.py::test_post_time_rules_and_dms",
    ),
    "one card for each streak of failures": _W
    + "test_delivery.py::test_the_owner_is_told_once_per_streak_of_failures",
    "the card goes by DM to the people lead intake tells": _W
    + "test_delivery.py::test_the_owner_is_told_once_per_streak_of_failures",
    "Outside input can steer": _UNTRUSTED[0],
    "Validation warns when such a step also writes": _UNTRUSTED,
    "Outside input is": _UNTRUSTED,
    "It is a webhook body": _UNTRUSTED,
    "An Approval that binds the write": (
        f"{_V}[binds an action after an agent]",
        _UNATT,
        *_WAIVER,
    ),
    "unless an approval binds the write": (f"{_V}[binds an action after an agent]", *_UNTRUSTED),
    "sends exactly what was approved": _W
    + "test_actions.py::test_3_inbound_lead_sends_exactly_the_approved_email",
    "sets each write tool to allow, ask or refuse": _RULES,
    "map each write tool to": _RULES,
    "An ask pauses the step": _ASK,
    "An `ask` waits mid-step": (*_ASK, f"{_V}[write rules: who asks and where]"),
    "Daimon's own writes cannot ask": f"{_V}[write rules: who asks and where]",
    "propose its writes sends only": _W
    + "test_actions.py::test_approved_proposals_are_sent_and_the_rest_are_not",
    "`writes: propose`": _W
    + "test_actions.py::test_approved_proposals_are_sent_and_the_rest_are_not",
    "one they ask about is asked of the step's approvers": (
        _W
        + "test_agent_step.py::test_a_tool_the_agents_rules_ask_about_is_asked_of_the_steps_reviewers",
        _W + "test_tool_client.py::test_the_agents_tool_rules_at_the_steps_channel_decide_the_call",
    ),
    "Validation warns on a step that names a tool": _W
    + "test_validate.py::test_a_step_warns_of_agent_tool_rules_on_the_tools_it_names",
    "A test run asks only its tester": _W
    + "test_waits.py::test_a_test_run_asks_only_its_tester_who_answers_alone",
    "never writes to real systems": _W
    + "test_actions.py::test_one_rule_decides_every_unattended_call",
    "Publishing approves the scope": _UNATT,
    "Publishing approves what the version needs": f"{_V}[a waived agent that writes]",
    "Publishing approves, under your name": (
        _W + "test_validate_rules.py::test_a_seal_needs_an_admins_grant",
        f"{_V}[a waived agent that writes]",
        f"{_V}[an unverified webhook]",
        f"{_V}[a budget over the default]",
        f"{_V}[agents per item at high concurrency with built-ins]",
    ),
    "or an admin decides in the inbox or on a card": (
        _CHAT_ASK,
        _W + "test_waits.py::test_an_admin_approves_a_publish_request_from_the_inbox",
        _W + "test_chat_cards.py::"
        "test_an_admin_gets_publish_requests_only_once_picked_and_until_they_stop_them",
    ),
    "An agent key asks instead of publishing": (
        _CHAT_ASK,
        _W + "test_chat_cards.py::"
        "test_the_answer_to_an_agents_publish_reaches_its_person_with_the_comment",
        _MCP + "test_an_agent_keys_publish_waits_for_a_person_who_decides_it",
    ),
    "An agent key's publish waits for a person": _MCP
    + "test_an_agent_keys_publish_waits_for_a_person_who_decides_it",
    "Until then the live version keeps running": _CHAT_ASK,
    "An approved change runs as whoever approved it": _APPROVER,
    "Admins get these requests by private message": _W + "test_chat_cards.py::"
    "test_an_admin_gets_publish_requests_only_once_picked_and_until_they_stop_them",
    "A run nobody started, a sealed one or one with a private step": _TO_STARTER,
    "acts as whoever published the workflow's steps": _AS_PUBLISHER,
    "It uses their connections, memory and allowance": _AS_PUBLISHER,
    "Publish as the person the runs should act as": _AS_PUBLISHER,
    "A test run acts as the person testing": _AS_PUBLISHER,
    "Anyone who can run a workflow uses its publisher's access.": _AS_PUBLISHER,
    "publish warns when the owner or people it is shared with can too": _DATA_SEEN,
    "Anyone who can edit a workflow can publish it": _PC + _OWN_STEP,
    "Publishing a changed step makes the workflow run as you": _PC + _OWN_STEP,
    "So does a trigger added, removed": (_PC + _OWN_STEP, _PC + _ONLY_DATA),
    "keeps the earlier publisher and their approvals": (_PC + _DATA_EDIT, _PC + _ONLY_DATA),
    "An editor can so change the data": _PC + _DATA_EDIT,
    "A run keeps its version until it ends": _KEEPS,
    "Pausing the workflow stops new runs.": _KEEPS,
    "It cuts a running step off from company data": (_KEEPS, _ACTION_STOPS),
    "A run in progress otherwise goes on": _GOES_ON,
    "It stops at its next Agent or Action step once its publisher leaves": (
        _W + "test_runs.py::test_a_running_run_stops_at_its_next_step_once_its_publisher_left"
    ),
    "A workflow with runs in progress can't be deleted": _GOES_ON,
    "approval carries over to your later versions": (
        _W + "test_waits.py::test_an_admin_approves_a_publish_request_from_the_inbox",
        _W + "test_actions.py::test_a_write_grant_is_requested_approved_and_carried_over",
    ),
    "You can cancel a run": (
        _W + "test_runs.py::test_cancel_makes_the_running_settle_stale",
        _W + "test_runs.py::test_redrive_reruns_the_failed_step_on_the_same_run",
        _W + "test_runs.py::test_fork_copies_upstream_outputs_and_starts_at_the_node",
    ),
    "A retried For each keeps the items": _W
    + "test_fan_out.py::test_redrive_keeps_the_items_when_the_list_shifted",
    "If its list was never built": _W
    + "test_fan_out.py::test_redrive_builds_a_list_that_never_was",
    "To build the list again, start a new run": _FORK_LIST,
    "That is the For each itself when `items` reads": (
        _FORK_LIST,
        _W + "test_runs.py::test_fork_copies_upstream_outputs_and_starts_at_the_node",
    ),
    "The new run includes the items that succeeded before": _FORK_LIST,
    "active limit queue": _W + "test_runs.py::test_runs_over_the_active_limit_queue",
    "passes its deadline or spends its budget": _W
    + "test_runs.py::test_deadline_and_budget_end_the_run",
    "spends its own `budget_usd`": _W
    + "test_runs.py::test_a_step_over_its_own_budget_stops_with_the_reason",
    "cannot get past fails only that run": "packages/adapters/scheduler/tests/"
    "test_workflow_loops.py::test_a_run_whose_item_raises_fails_alone_and_closes_its_asks",
    "left for a later check": "packages/adapters/scheduler/tests/test_workflow_loops.py::"
    "test_a_run_whose_spec_no_longer_reads_is_left_and_the_others_go_on",
    "Each step's spend counts": _LANES
    + "test_step_spend_counts_against_the_run_as_persons_allowance_and_gates_them",
    "move a routine to a workflow and back": _CLI
    + "test_from_routine_previews_without_moving_then_moves_and_moves_back",
    "The web app can move one too.": _WEB + "test_an_admin_moves_a_routine_to_a_workflow_and_back",
    "takes over the routine's schedule": (
        _W + "test_convert.py::test_a_routine_moves_to_a_workflow_and_back_with_each_slot_once",
        _W + "test_convert.py::test_a_paused_routine_moves_to_a_paused_workflow",
    ),
    "posts to its owner's direct messages": _W
    + "test_convert.py::test_a_dm_routine_becomes_a_private_step_that_posts_to_the_person_it_runs_as",
    "becomes an Agent step with `writes: policy`": _ROUTINE,
    "The step works where the routine posted.": _MOVED,
    "If it did not post for itself": _MOVED,
    "the Post sends only the files it made": (_MOVED, _PARITY),
    "takes an agent in `as_agent`": _MOVED,
    "the post goes out under that agent's name and picture": _IDENTITY,
    "Otherwise it comes from Daimon.": _IDENTITY,
    "can work in a place": (_PLACE, f"{_V}[an agent works at home]"),
    "The place's access rules apply": (
        _SCHED
        + "test_agent_place.py::test_a_routine_and_an_agent_step_at_its_place_get_one_verdict",
        _SCHED
        + "test_moved_routine_parity.py::test_a_moved_routine_is_admitted_where_its_fire_was",
    ),
    "reads where it posted in `steps.<id>.posted`": f"{_V}[a personal step still shows where it posted]",
    "With personal memory, the step reads": (
        _PRIVATE,
        _W + "test_agent_step.py::test_a_step_with_personal_memory_can_read_files_but_not_the_web",
    ),
    "so only a Post to that person can use the result": (
        _PRIVATE,
        f"{_V}[only a post to the run-as person reads a personal result]",
        f"{_V}[an agent with personal memory works nowhere]",
    ),
    "It asks only that person, by DM.": (
        _W
        + "test_agent_step.py::test_a_personal_memory_step_asks_only_the_person_it_runs_as_by_dm",
        f"{_V}[write rules: who asks and where]",
    ),
    "Only they, whoever started the run or an admin can restart it": _W
    + "test_runs.py::test_only_the_run_as_person_or_an_admin_redrives_a_private_run",
    "`writes: policy` lets a step write": _ROUTINE,
    "completes with its plain reply as its": _PARITY,
    "ends the run quietly when its reply": _PARITY,
    "runs on the model provider of the place it works in": _PROVIDER,
    "a step there needs built-in tools on": _SHELL,
    "the draft step, its agent and its home are as published": (
        _SCHED
        + "test_agent_place.py::test_a_test_runs_openai_step_holds_the_live_built_ins_grant_as_granted",
        _SCHED
        + "test_agent_place.py::test_a_test_runs_managed_agents_step_holds_the_grant_by_the_same_rule",
        _SHELL,
    ),
    "ask the agent to build or change a workflow": _EDIT,
    "links the workflow's page in the web app": _W
    + "test_chat_cards.py::test_a_card_links_the_web_only_where_web_awareness_is_on_at_its_place",
    "keeps its link to its source": _W
    + "test_convert.py::test_a_cutover_copy_converts_and_keeps_its_source_link",
    "cannot move back": _W
    + "test_convert.py::test_a_workflow_on_a_multi_week_or_one_time_schedule_does_not_move_back",
    "or already moved, stays": _W + "test_convert.py::test_routines_that_cannot_move_are_refused",
    "commands act as a workspace admin": _CLI
    + "test_a_file_imports_as_a_draft_lists_shows_and_exports_the_same_spec",
    "An import arrives as a draft": (
        _CLI + "test_a_file_imports_as_a_draft_lists_shows_and_exports_the_same_spec",
        _CLI + "test_import_refuses_an_owner_who_is_not_on_the_tenant",
    ),
    "before or after the subcommand": _CLI
    + "test_tenant_parses_before_or_after_the_subcommand_and_a_file_reads_stdin",
    "reads stdin": _CLI
    + "test_tenant_parses_before_or_after_the_subcommand_and_a_file_reads_stdin",
    "checks a run's record": _CLI + "test_runs_are_listed_redriven_cancelled_and_verified",
    "`update` replaces the draft": _OPS
    + "test_a_draft_is_filled_updated_validated_and_published_from_a_file",
    "fills each `<NAME>`": _OPS
    + "test_a_draft_is_filled_updated_validated_and_published_from_a_file",
    "types each `--input`": _OPS
    + "test_a_run_starts_with_typed_inputs_is_shown_followed_and_forked",
    "`follow` prints each step change": _OPS
    + "test_a_run_starts_with_typed_inputs_is_shown_followed_and_forked",
    "acts as that member instead": _OPS + "test_an_ask_is_answered_only_as_the_member_it_is_for",
    "Only the member an ask": _OPS + "test_an_ask_is_answered_only_as_the_member_it_is_for",
    "`inbox` lists the open asks": (
        _OPS + "test_an_ask_is_answered_only_as_the_member_it_is_for",
        _OPS + "test_a_publish_request_is_approved_or_denied_with_a_comment",
    ),
    "`webhook rotate` prints": _OPS
    + "test_a_webhook_shows_rotates_lists_deliveries_and_replays_one",
    "`state show` prints": _OPS + "test_the_saved_state_is_shown_then_cleared",
    "`state clear` forgets": _OPS + "test_the_saved_state_is_shown_then_cleared",
    "only previews until": _CLI
    + "test_from_routine_previews_without_moving_then_moves_and_moves_back",
    "A run form in chat holds": _GAPS,
    "A longer form opens in the web app.": _GAPS,
    "A draft card does not refresh": _GAPS,
    "Publishing from chat records no note.": _GAPS,
    "a run confirmation card cannot start a run": _GAPS,
    "replaces the pressed card": _GAPS,
    # Advanced workflows.
    "A Post step sends a message and carries on": _P
    + "test_a_post_step_waits_for_its_post_and_outputs_where_it_landed",
    "A Finish step posts the same way": _P + "test_every_workflow_post_goes_through_queue_post",
    "`to` is `home`, `owner`": _P + "test_addresses_land_in_reach_or_are_refused",
    "`origin` is the thread a mention": (
        _P + "test_addresses_land_in_reach_or_are_refused",
        _MSG + "test_a_message_tagging_someone_away_gets_one_reaction_and_costs_nothing",
    ),
    "A templated target must be one of": _P + "test_addresses_land_in_reach_or_are_refused",
    "A templated person in `to` or": (
        _P + "test_a_templated_post_dms_a_person_the_run_asked_and_refuses_anyone_else",
        _P + "test_a_templated_also_may_dm_an_asked_person_but_a_mention_may_not",
    ),
    "Anything else is refused and": _P + "test_a_refused_post_fails_its_step",
    "A test run posts to the tester only": _P
    + "test_an_unlisted_address_with_no_channels_listed_is_refused_and_tests_dm_the_tester",
    "`thread` finds the thread with exactly": _P + "test_a_titled_thread_is_found_or_made_once",
    "A post step can run inside a For each": _P + "test_a_post_in_for_each_posts_once_per_item",
    "Its output holds": _P + "test_a_post_step_waits_for_its_post_and_outputs_where_it_landed",
    "On Discord, a titled post also finds": _GAPS,
    "Slack and Teams threads are found only": _GAPS,
    "named but never pinged": _GAPS,
    "tags Daimon in one of its": _MENTION
    + "test_a_mention_starts_one_run_as_its_author_and_a_redelivery_starts_none",
    "The run is for that person": _MENTION
    + "test_a_mention_starts_one_run_as_its_author_and_a_redelivery_starts_none",
    "A direct message never starts one": "tests/parity/test_workflow_answer_paths.py::"
    "test_the_ask_claim_returns_before_admission",
    "A redelivered message starts no second run": _MENTION
    + "test_a_mention_starts_one_run_as_its_author_and_a_redelivery_starts_none",
    "A message that starts nothing": (
        _MENTION + "test_a_mention_that_starts_nothing_stays_chat",
        _MENTION + "test_a_held_concurrency_key_leaves_the_mention_to_chat",
    ),
    "calls another service's read tool every": (
        _SHAPES,
        _POLLS + "test_polls_off_stops_polling_and_refuses_runs",
    ),
    "Each new row starts a run": (
        _POLLS + "test_the_first_poll_sets_a_baseline_and_each_new_row_starts_one_run",
        _POLLS + "test_an_added_row_that_leaves_and_returns_edited_starts_no_second_run",
    ),
    "The first check only records": _POLLS
    + "test_the_first_poll_sets_a_baseline_and_each_new_row_starts_one_run",
    "With `rule: updated` and `watch`": _POLLS
    + "test_updated_rows_start_a_run_per_change_unless_once",
    "The first poll pins the tool": _POLLS
    + "test_a_changed_tool_pauses_the_trigger_until_it_is_published_again",
    "A tool that changed since then": _POLLS
    + "test_a_changed_tool_pauses_the_trigger_until_it_is_published_again",
    "A Wait step can also `poll`": (
        _POLLS + "test_a_poll_wait_keeps_checking_until_its_condition_holds",
        _POLLS + "test_a_poll_wait_times_out_on_its_route",
    ),
    "A wait can `poll` too": _POLLS + "test_a_poll_wait_keeps_checking_until_its_condition_holds",
    "A poll wait's result is untrusted input": _SKILLS[1],
    "While `workflow_polls` is": _POLLS + "test_polls_off_stops_polling_and_refuses_runs",
    "fires on its cron every": (
        _W + "test_triggers.py::test_an_every_other_week_schedule_fires_in_its_weeks_only",
        _W + "test_clock.py::test_every_weeks_fires_in_the_anchor_week_and_every_nth_week_after",
    ),
    "A schedule with `at` fires once": _W
    + "test_triggers.py::test_a_one_time_schedule_fires_once_even_late_and_stays_fired",
    "A schedule takes a cron with": (
        _W + "test_triggers.py::test_an_every_other_week_schedule_fires_in_its_weeks_only",
        _W + "test_triggers.py::test_a_one_time_schedule_fires_once_even_late_and_stays_fired",
    ),
    "counts business days": (
        _W + "test_clock.py::test_business_days_skip_weekends_in_the_spec_timezone",
        f"{_V}[business days time waits and approvals only]",
    ),
    "Use it in waits and approvals": f"{_V}[business days time waits and approvals only]",
    "Triggers also include `mention`": _TRIGGERS,
    "`react` replaces `message` with an emoji": (_REACT, _REACT_ALONE, _NEEDS_TRIGGER),
    "A `message` trigger is Discord only, fires": (
        _MSG + _AWAY_TEST,
        "tests/parity/test_message_triggers_discord_only.py::"
        "test_publishing_either_elsewhere_is_refused",
        f"{_V}[a message trigger needs channels or a match]",
    ),
    "Its `message` has `text`": _MSG + "test_a_message_trigger_reads_the_message_it_was_given",
    "A workflow that runs no agent, code or other workflow costs nothing.": (
        _MSG + _AWAY_TEST,
        _W + "test_spec.py::test_a_spec_spends_only_through_a_step_that_costs",
        _W
        + "test_runs.py::test_a_run_of_free_steps_finishes_on_an_empty_balance_and_an_agent_step_is_held",
    ),
    "`react` goes on a Post or Finish step": (
        _REACT,
        _W + "test_validate_rules.py::test_each_rule_raises_exactly_its_problems",
    ),
    "It puts an emoji, or a template": _MSG + _AWAY_TEST,
    "It takes `to: origin` alone": (
        _REACT_ALONE,
        _NEEDS_TRIGGER,
        "tests/parity/test_message_triggers_discord_only.py::test_publishing_either_elsewhere_is_refused",
    ),
    "The reaction carries no files": _REACT_ALONE,
    "starts a run on each new message a person writes": _MSG + _AWAY_TEST,
    "It is Discord only": (
        "tests/parity/test_message_triggers_discord_only.py::"
        "test_the_feature_and_its_listener_are_discords_alone",
        "tests/parity/test_message_triggers_discord_only.py::"
        "test_publishing_either_elsewhere_is_refused",
        _MSG + "test_chat_gets_the_message_whatever_the_trigger_does",
    ),
    "A trigger takes `channels`, threads included": (
        _MSG + "test_a_trigger_with_channels_hears_them_and_their_threads_and_no_others",
        f"{_V}[a message trigger needs channels or a match]",
    ),
    "Without `channels` it listens in every channel": _MSG + _AWAY_TEST,
    "The run is for the person who published": (
        _MSG + _AWAY_TEST,
        _MSG + "test_a_message_the_publisher_cannot_read_starts_nothing",
        _MSG + "test_a_publisher_the_cache_does_not_hold_is_fetched",
    ),
    "A message that does not match is not recorded": _MSG + _AWAY_TEST,
    "A channel kept to its own agents gives no": _MSG
    + "test_a_channel_kept_to_its_own_agents_gives_the_trigger_no_words",
    "`message` holds `text`": _MSG + "test_a_message_trigger_reads_the_message_it_was_given",
    "Each mention has an `id` and `away`": _MSG
    + "test_a_message_trigger_reads_the_message_it_was_given",
    "Daimon gives `away` only in rooms": _MSG + _AWAY_TEST,
    "A trigger takes 60 messages a minute": _MSG
    + "test_a_burst_reacts_to_sixty_a_minute_and_counts_the_rest",
    "The message and webhook triggers of one workspace": _MSG
    + "test_a_workspaces_messages_and_webhooks_share_one_limit",
    "Daimon drops the rest": _MSG + "test_a_burst_reacts_to_sixty_a_minute_and_counts_the_rest",
    "costs nothing, so an empty balance": (
        _MSG + _AWAY_TEST,
        _MSG + "test_a_burst_reacts_to_sixty_a_minute_and_counts_the_rest",
        _W + "test_spec.py::test_a_spec_spends_only_through_a_step_that_costs",
    ),
    "A live run's Finish step can save": _STATE
    + "test_a_finish_merges_its_state_and_a_null_deletes_a_key",
    "The keys merge into": _STATE + "test_a_finish_merges_its_state_and_a_null_deletes_a_key",
    "Later runs read it as": _STATE + "test_a_finish_merges_its_state_and_a_null_deletes_a_key",
    "`finish.state` saves keys": _STATE + "test_a_finish_merges_its_state_and_a_null_deletes_a_key",
    "Read them as `workflow.state`": _STATE + "test_last_run_is_the_latest_succeeded_live_run",
    "is the latest succeeded live run": _STATE + "test_last_run_is_the_latest_succeeded_live_run",
    "is the day the run started": _STATE + "test_run_date_is_the_day_in_the_specs_timezone",
    "takes a list's final items": _W
    + "test_expressions.py::test_last_takes_the_final_items_of_a_list",
    "A test run or a failed run saves nothing": _STATE
    + "test_test_runs_and_failed_runs_leave_the_state_alone",
    "State over 64 KiB": _STATE + "test_a_state_over_the_cap_fails_the_run_and_changes_nothing",
    "State is untrusted input": f"{_V}[saved state from earlier runs is untrusted]",
    "Saved state is untrusted input": f"{_V}[saved state from earlier runs is untrusted]",
    "Each entry names a `tool`": f"{_V}[scoped writes need fixed where rules for their own tool]",
    "viewers see the State tab": (
        _STATE + "test_the_state_is_shown_to_viewers_and_cleared_by_editors",
        _WEB + "test_the_saved_state_is_read_and_cleared_through_the_routes",
    ),
    "lists the writes it may make with nobody watching": (
        *_SCOPED,
        f"{_V}[scoped writes need fixed where rules for their own tool]",
    ),
    "A step that must write with nobody watching lists": _SCOPED,
    "A `where` rule is": (
        _W + "test_unattended.py::test_listed_values_match_by_type",
        _W + "test_unattended.py::test_an_address_passes_only_inside_the_listed_domains",
    ),
    "A write goes out only when every argument fits": _SCOPED,
    "allows only ids this run": _W
    + "test_unattended.py::test_created_by_allows_only_ids_this_run_made",
    "A write that fits goes out even when": _UNATT,
    "A scope needs `workflow_scoped_writes`": _SCOPED[0],
    "Give steps a `stage`": _BOARD + "test_the_board_has_a_column_per_stage_then_done_and_failed",
    "The Runs tab then shows a board": (
        _BOARD + "test_the_board_has_a_column_per_stage_then_done_and_failed",
        _WEB + "test_runs_answer_as_a_board_or_a_calendar",
    ),
    "it shows a calendar of the runs": _BOARD
    + "test_the_calendar_lists_the_months_runs_by_their_card_date",
    "`stage` on a step and a `card`": _BOARD
    + "test_the_board_has_a_column_per_stage_then_done_and_failed",
    "`card.date` names the field": _BOARD
    + "test_the_calendar_lists_the_months_runs_by_their_card_date",
    "`destinations` hold fixed ids": f"{_V}[delivery targets, timezone, destinations and card]",
    "A templated `to` must": _P + "test_addresses_land_in_reach_or_are_refused",
    "A `post` step and `finish.deliver` take": _P + "test_addresses_land_in_reach_or_are_refused",
    "`thread` finds or creates": _P + "test_a_titled_thread_is_found_or_made_once",
    "asks each item's people on its own": _EACH,
    "Its templates read": _EACH,
    "Each item waits for its own answers": (_EACH, _LATE),
    "While its items only wait": (
        _W
        + "test_fan_out.py::test_a_run_whose_items_wait_on_people_reads_waiting_with_who_answered"
    ),
    "and the For each lists them": _EACH,
    "A reject or a timeout is an answer.": (_EACH, _LATE),
    "A timeout `route: fail` fails the item.": _FAIL,
    "An item has no steps to go to": _RULES_CASES,
    "A choice lists its answers in `options`.": (_RULES_CASES, _LATE),
    "may run up to 200 at once": _RULES_CASES,
    # The skill.
    "nothing goes live until someone publishes it": _EDIT,
    "passing that revision as `base_revision`": _EDIT,
    "Edits apply in order": _EDIT,
    "you are told its new revision": _MCP
    + "test_edit_workflow_draft_when_the_revision_is_stale_names_the_current_one",
    "lists errors, warnings and grants": _EDIT,
    "A test run uses the draft and cannot write": (
        _W + "test_runs.py::test_test_runs_use_the_draft_and_pinned_outputs",
        _W + "test_actions.py::test_one_rule_decides_every_unattended_call",
    ),
    "Every path ends at a `finish`.": (f"{_V}[no finish step]", f"{_V}[a step with no next step]"),
    "needs a `has()` guard": (
        f"{_V}[reads a branch arm that may be skipped]",
        f"{_V}[guards a branch arm with has()]",
    ),
    "A branch condition is one whole expression.": f"{_V}[a branch condition without markers]",
    "take no expressions": f"{_V}[instructions with an expression]",
    "can `do` an `approval` to ask each item's people": (_EACH, _LATE),
    "a choice lists `options: [yes, no]`": (_RULES_CASES, _LATE),
    "allow `concurrency` up to 200": _RULES_CASES,
    "lets every step write after reading outside": _WAIVER,
    "Publishing approves the waiver, and again": _WAIVER,
    "Without one, publishing approves each such step": _WAIVER[0],
    "Each write still needs its own grant": _WAIVER,
    "A spec-level `untrusted_waiver: <reason>` covers every step": _WAIVER,
    "A person is `person:<account id>` or a chat user id": _CHAT_IDS,
    "People in `review`, `also` and `mention` are `person:<account id>`": (*_CHAT_IDS, *_TOO_FEW),
    "An approval left unable to reach enough people fails": _TOO_FEW,
    "A code step's inputs and result hold up to 4 MiB": _W
    + "test_code_step.py::test_a_megabyte_travels_in_and_out_as_files",
    "a workspace needs an Anthropic key and at least one agent on Claude": (
        "packages/adapters/scheduler/tests/test_workflow_agent_lookup.py::"
        "test_a_code_step_runs_on_a_claude_agent_where_the_teams_default_is_a_daimon_record"
    ),
    "reads Discord as the person the run acts as": (
        _W
        + "test_tool_client.py::test_an_own_tool_runs_as_the_run_as_person_on_a_one_call_credential",
        "packages/adapters/mcp/tests/test_capability_gate.py::"
        "test_an_action_steps_own_call_runs_only_its_running_steps_listed_tool",
    ),
    "It returns permitted messages in up to 20 `channels`": (
        _WINDOW + "test_the_window_holds_since_and_leaves_out_until",
        _WINDOW + "test_every_archived_thread_page_is_read_back_to_since",
        _WINDOW + "test_a_mixed_window_withholds_only_sealed_thread_notices",
        _WINDOW + "test_a_thread_is_read_only_as_the_read_policy_allows",
    ),
    "Private threads, sealed thread notices and forwarded text are left out": (
        _WINDOW + "test_a_private_thread_is_never_read",
        _WINDOW + "test_a_mixed_window_withholds_only_sealed_thread_notices",
        _WINDOW + "test_a_forwarded_message_has_no_snapshot_text",
    ),
    "An unreadable channel or public thread fails the window": (
        _WINDOW + "test_an_empty_unreadable_room_fails_but_an_empty_readable_room_succeeds",
        _WINDOW + "test_an_empty_unreadable_public_thread_fails_the_window",
    ),
    "Over 5,000 messages or 4 MiB": (
        _WINDOW + "test_a_window_over_the_cap_returns_nothing",
        _WINDOW + "test_one_failed_page_returns_nothing",
        _WINDOW + "test_a_bot_without_message_content_reads_nothing",
    ),
    "Its result is outside input": _W
    + "test_validate_rules.py::test_an_own_write_after_an_own_read_warns_of_the_rule_of_two",
    "Others see each step's status, timings and error class": _SEALED,
    "Its `retention_days` keeps finished runs": (
        _W + "test_runs.py::test_a_sealed_version_keeps_finished_runs_for_its_own_days",
        _W + "test_validate_rules.py::test_each_rule_raises_exactly_its_problems",
    ),
    "A run's step results hold up to 64 MiB in all": _W
    + "test_runs.py::test_a_result_past_the_runs_output_cap_fails_its_step",
    "No chat sees this tool": "packages/adapters/mcp/tests/test_own_tool_set.py::"
    "test_only_a_routine_run_or_an_action_step_lists_finds_or_calls_read_window",
    "`exclude` leaves out threads, or channels with their threads": (
        _WINDOW + "test_an_excluded_thread_is_left_out",
        _WINDOW + "test_an_excluded_channel_takes_its_threads_with_it",
    ),
    "publishes only where `DAIMON_MCP__PUBLIC_URL`": _PUBLISH_OWN,
    "Two Actions are for admins": _ADMIN_STEPS,
    "lists the work emails the team has linked": (
        "packages/adapters/scheduler/tests/test_company_emails_action.py::"
        "test_an_admins_run_lists_the_linked_emails",
        _EMAILS + "list_what_personal_email_reads_for_every_account",
    ),
    "An address that more than one person holds is left out": (
        _EMAILS + "add_the_ties_an_import_holds_and_drop_an_address_two_people_hold",
        "packages/adapters/scheduler/tests/test_company_emails_action.py::"
        "test_a_team_with_no_linked_email_fails_the_step_saying_so",
    ),
    "saves the [away list]": _ADMIN_STEPS[2],
    "Both run as the person who published the workflow": _ADMIN_STEPS,
    "Publish refuses the workflow from anyone else": _ADMIN_PUBLISH
    + "test_a_member_is_refused_on_the_admin_only_step_in_plain_words",
    "Where the chat platform cannot answer, publish warns": _ADMIN_PUBLISH
    + "test_a_platform_that_cannot_answer_is_a_warning_and_each_run_asks_again",
    "Everyone who can open a shared workflow sees": _ADMIN_PUBLISH
    + "test_a_workflow_others_can_open_warns_that_they_see_the_listed_emails",
    "That list is Daimon's own data, not outside input": "packages/adapters/scheduler/tests/"
    "test_company_emails_action.py::test_the_action_reads_trusted_data_and_is_for_admins_only",
    "with `sealed: true` runs only as its owner": (_SEALED, _PUBLISH_OWN),
    "A run's inputs, outputs and messages show only to the person it ran as": _SEALED,
    "Only that person can rerun or fork a sealed run": _SEALED,
    "A sealed workflow stays private, has no `label`": (
        _SEALED,
        _W + "test_validate_rules.py::test_each_rule_raises_exactly_its_problems",
    ),
    "It may call an unsealed workflow": _W
    + "test_validate_rules.py::test_a_call_is_checked_against_the_called_workflows_spec",
    "An operator acting `--as` the person a sealed run ran as": "packages/adapters/cli/tests/"
    "commands/test_workflows_ops.py::"
    "test_a_sealed_runs_step_outputs_show_only_to_the_person_it_ran_as",
    "prints each step's input and output as JSON": "packages/adapters/cli/tests/commands/"
    "test_workflows_ops.py::test_a_sealed_runs_step_outputs_show_only_to_the_person_it_ran_as",
    "Such Actions get data back": (
        "packages/adapters/mcp/tests/test_artifact_lock_action.py::"
        "test_a_live_run_of_the_pinned_sealed_version_writes_its_locked_page",
    ),
    "can pin one sealed version": (
        "packages/adapters/mcp/tests/test_artifact_lock_action.py::"
        "test_a_live_run_of_the_pinned_sealed_version_writes_its_locked_page",
        "packages/adapters/cli/tests/commands/test_artifacts_import.py::"
        "test_a_lock_pins_only_a_sealed_private_workflow_version",
    ),
    "An Agent step's `tools` lists the tools it may use": _OTHER_STOP,
    "Publishing approves each": (_APPROVED, _AUDIT),
    "A step without `tools` has each tool approved": _W
    + "test_unattended.py::test_publishing_approves_only_a_tool_the_step_names",
    "An approved tool still does not run at No access": (
        _APPROVED,
        _DATA + "test_running_step_loses_the_data_server_at_once",
    ),
    "A test run changes nothing.": _DATA_WRITES[2],
    "`other_tools` says what a call to any other tool do": _OTHER_STOP,
    "Set it on a step, or for every step under `defaults`": _OTHER_STOP,
    "`stop` ends the step": _OTHER_STOP,
    "`ask` sends whoever published the version": _OTHER_ONCE,
    "says what a call to any other tool does": (_OTHER_STOP, _OTHER_ONCE),
    "Allow once lets that call through one time.": _OTHER_ONCE,
    "Always allow also adds the tool": _OTHER_ALWAYS,
    "If the step has changed or somebody else has published since": _OTHER_ALWAYS,
    "With no answer in a day the call is refused": _OTHER_NO,
    "Waiting does not use up the step's `timeout`.": _OTHER_ONCE,
    "A test run refuses the call instead of asking.": _OTHER_TEST,
    "`writes_to` also limits a tool that `writes` allows.": _DATA_LIMITED,
    "A run keeps what each tool call of an Action or Agent step sent": (
        _AUDIT,
        _W + "test_actions.py::test_a_run_keeps_what_an_action_sent_and_who_approved_it",
    ),
    "An Agent step can use a company data server": _DATA_WRITES[0],
    "Its agent can run on Claude, OpenAI or Gemini.": _DATA_HOSTED,
    "Self-hosted agents can't use company data.": _DATA_REFUSED[3],
    "An Action can read company data too": (
        _ACTION_READS,
        _ACTION_FREE,
    ),
    "It calls one tool, and `steps.<id>.output.result` holds": (
        _ACTION_READS,
        _ACTION + "test_the_answer_reaches_the_workflow_as_the_server_gave_it",
    ),
    "Set `defaults.agent`: the Action follows": (
        _DATA_PUBLISH + "test_an_action_reads_company_data_with_the_workflows_own_agent",
        _ACTION_STOPS,
    ),
    "It works where its run started, or with no place.": _ACTION_READS,
    "It only reads, so a change needs an Agent step.": _ACTION_WRITES,
    "An `action` reads company data only with `defaults.agent` set": (
        _DATA_PUBLISH + "test_an_action_reads_company_data_with_the_workflows_own_agent",
        _ACTION_WRITES,
    ),
    "A step on OpenAI needs its built-in tools approved": _SHELL,
    "The agent must be allowed to use connections": _DATA
    + "test_running_step_loses_the_data_server_at_once",
    "An Agent step changes company data only in a live run": _DATA_WRITES,
    "A step with no place works as the publisher's own private chat": (
        _NOWHERE,
        "tests/integration/test_workflow_step_data_providers.py::"
        "test_a_step_that_works_nowhere_reads_and_changes_in_its_persons_private_place",
    ),
    "List each tool in the step's `tools`": _DATA_REFUSED[0],
    "That stands in for the server's card.": (_DATA_WRITES[1], _APPROVED),
    "Actions that need a person, file edits and personal Google tools stay closed.": (
        _DATA_WRITES[0],
        _DATA_REFUSED[0],
    ),
    "A test run only reads.": _DATA_WRITES[2],
    "Publish again to let a step use tools added to the server": _DATA
    + "test_a_version_published_without_the_data_server_never_gets_it",
    "Publish refuses a company data tool in a poll": _DATA_REFUSED,
    "It also refuses one off Discord": _DATA_REFUSED,
    "They hold for whoever published the step": _DATA_AUTHOR,
    "In a test run they hold for the tester and": _DATA_AUTHOR,
    "In a test run it reads only when the tester": _NOWHERE,
    "A step's output shows what it read.": _DATA_SEEN,
    "Everyone who can open the workflow can see it": _DATA_SEEN,
    "In a room, only the team may be able to read it.": _DATA
    + "test_running_step_loses_only_its_changes",
    "In one try, a step cannot send the same change twice": _DATA_AGAIN,
    "If the answer is lost or unclear, the step is told": _DATA_AGAIN,
    "If a step fails after a change that may have been made": _DATA_RETRY,
    "Where it would have, the run stops at that step": _DATA_RETRY,
    "The same holds when a spending limit stops the step.": _DATA_RETRY,
    "A loop that returns to the step can send the change again.": _DATA
    + "test_a_loop_that_returns_to_a_step_sends_its_change_again",
    "An ask in a thread tags the people it asks.": (
        _THREAD_TAGS,
        _FORMAT + "test_a_thread_asks_tags_sit_on_their_own_line_above_its_heading",
    ),
    "An Agent step that reads content which must not spread": _CONTAINED
    + "test_a_declared_step_publishes",
    "It holds the tools it lists, starts fresh for each For each item": (
        _CONTAINED + "test_publish_refuses_a_contained_step_that_holds_more",
        _CONTAINED + "test_a_draft_test_run_holds_a_contained_step_to_publish_s_checks",
    ),
    "Publish accepts only tools built for the profile": _CONTAINED
    + "test_publish_refuses_a_contained_step_that_holds_more",
    "has no built-in tools and gets its skills as text": (
        _CONTAINED + "test_a_declared_closed_step_gets_closed_terms_and_content_free_records",
        _CONTAINED + "test_a_contained_step_s_brief_holds_the_text_of_only_the_skills_it_may_load",
    ),
    "It is never continued or nudged, and runs only on": (
        _AGENT_STEP + "test_a_step_that_decides_lead_mail_ends_only_with_a_decision",
        _AGENT_STEP + "test_mail_decision_refuses_other_turn_path_before_brief_or_session",
    ),
    "Its run history leaves out what it reads, says and sends.": _AGENT_STEP
    + "test_a_mail_decision_stores_a_fixed_brief_and_logs_no_exception_text",
    "Its item is stored like any For each item": _CONTAINED
    + "test_a_declared_closed_step_gets_closed_terms_and_content_free_records",
    "may use web search and web fetch its place has on": (
        _CONTAINED + "test_a_lookup_step_keeps_records_and_is_nudged",
        _HEADLESS + "test_a_lookup_step_s_session_leaves_out_its_agent_s_skills",
    ),
    "It too runs only on Managed Agents.": (
        _CONTAINED
        + "test_only_a_declared_lookup_step_is_refused_on_another_provider_before_its_brief",
        _SCHED + "test_agent_place.py::"
        "test_a_declared_lookup_step_refuses_other_provider_before_session",
    ),
    "A lookup step's turn holds its agent's instructions": (
        _HEADLESS + "test_a_lookup_step_s_session_leaves_out_its_agent_s_skills",
        _HEADLESS + "test_a_lookup_step_is_told_nothing_its_agent_s_repository_says",
    ),
    "The brief is the workflow's goal and step map": _CONTAINED
    + "test_a_lookup_step_keeps_records_and_is_nudged",
    "No skill, memory or repository instructions are added.": (
        _HEADLESS + "test_a_lookup_step_s_session_leaves_out_its_agent_s_skills",
        _HEADLESS + "test_a_lookup_step_is_told_nothing_its_agent_s_repository_says",
    ),
    "Its agent's files are there, but no tool it has": (
        _HEADLESS + "test_a_lookup_step_s_session_leaves_out_its_agent_s_skills",
        _HEADLESS + "test_a_lookup_step_is_told_nothing_its_agent_s_repository_says",
    ),
    "A web tool switched off during the step stays on": _HEADLESS
    + "test_a_lookup_step_s_follow_up_keeps_the_web_tools_it_started_with",
    "Only `closed` leaves what it reads and says out of run history.": (
        _AGENT_STEP + "test_a_mail_decision_stores_a_fixed_brief_and_logs_no_exception_text",
        _CONTAINED + "test_a_lookup_step_keeps_records_and_is_nudged",
    ),
    "A lookup step stopped by a spending limit can continue": (
        _AGENT_STEP + "test_the_nudge_stops_when_the_callers_budget_is_spent_mid_turn",
        _AGENT_STEP + "test_a_retry_takes_the_files_its_failed_attempt_made",
    ),
    "With `at: origin` on another provider, the run starts": (
        _W + "test_publish_checks.py::test_publish_shows_each_rule_a_run_applies",
        _CONTAINED
        + "test_only_a_declared_lookup_step_is_refused_on_another_provider_before_its_brief",
    ),
    "It takes an item of one field, an id": (
        _CONTAINED + "test_a_lookup_item_that_is_not_one_uuid_never_starts",
        _CONTAINED + "test_a_lookup_step_keeps_records_and_is_nudged",
    ),
    "A version published before `contained` keeps running": (
        _CONTAINED + "test_a_stored_step_without_the_field_is_read_as_published",
        _CONTAINED + "test_a_data_change_to_an_old_shape_workflow_publishes_as_before",
        _SCHED + "test_agent_place.py::"
        "test_an_old_shape_lookup_step_reaches_the_run_as_any_step_does",
    ),
    "A step unchanged from any published version": (
        _CONTAINED + "test_an_old_shape_version_can_be_restored_and_published_again",
        _CONTAINED + "test_an_edit_to_an_old_shape_step_needs_the_field",
    ),
    "previous release cannot read a stored workflow or run that has": _CONTAINED
    + "test_a_field_a_release_does_not_know_refuses_the_workflow",
}

#: Sentences that direct the reader or point elsewhere; they claim no behaviour.
GUIDANCE = (
    "See [Publishing](workflow-access.md#publishing).",
    "What publishing a workflow approves, whose access its runs use",
    "[Workflows](workflows.md) covers the rest.",
    "Post to chat, start runs from mentions",
    "Each is a field of the workflow spec",
    "covers mentions, messages, polls and schedules",
    "`writes: policy` writes only as the server allows every",
    "link the workflow page for the full canvas",
    "An agent step may work `at`",
    "With `memory: personal` it reads",
    "lists where it posted itself",
    "How workflows run, how people take part",
    "Deployment caps on steps, runs, items and webhooks are under",
    "Read it with `get_workflow`.",
    "Note `revision`.",
    "Read it again and redo the edit.",
    "Fix the problems that come back.",
    "Try it with `run_workflow` and `test: true`.",
    "Publish only when the person asks.",
    "Do not save a draft with the field, test-run one or publish one",
)


def _sentences(text: str) -> list[str]:
    """Prose only: no headings, tables, code blocks or frontmatter; list items count."""
    lines: list[str] = []
    code = False
    for line in text.splitlines():
        if line.startswith("```"):
            code = not code
        elif not code and not line.startswith(("#", "|", "---", "name:", "description:")):
            lines.append(re.sub(r"^\s*(-|\d+\.)\s+", "", line))
    flat = " ".join(" ".join(lines).split())
    return [part for part in re.split(r"(?<=[.!?])\s+", flat) if part]


def _test_exists(node_id: str) -> bool:
    path, _, name = node_id.partition("::")
    file = ROOT / path
    name, _, case = name.partition("[")
    if not file.is_file():
        return False
    tree = ast.parse(file.read_text())
    found = any(
        isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef) and node.name == name
        for node in tree.body
    )
    cases = {c["name"] for c in json.loads(FIXTURES.read_text())["cases"]}
    return found and (not case or case.removesuffix("]") in cases)


def test_every_workflows_claim_names_a_backing_test() -> None:
    sentences = [s for page in PAGES for s in _sentences(page.read_text())]
    unmapped = [s for s in sentences if not any(k in s for k in (*CLAIMS, *GUIDANCE))]
    assert not unmapped, f"map these sentences to the test that backs them: {unmapped}"
    for key in (*CLAIMS, *GUIDANCE):
        assert any(key in s for s in sentences), f"stale claim key: {key!r}"
    for key, backing in CLAIMS.items():
        for node_id in (backing,) if isinstance(backing, str) else backing:
            assert _test_exists(node_id), f"{node_id} backs {key!r} but does not exist"
