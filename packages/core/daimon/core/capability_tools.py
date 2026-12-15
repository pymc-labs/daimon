"""The `daimon-mcp` tools each capability feature offers; off, a session is not offered them."""

from __future__ import annotations

from typing import Final

from daimon.core.staged_tools.builtin_integrations import BUILTIN_INTEGRATION_TOOLS
from daimon.core.staged_tools.github_user_access import GITHUB_USER_ACCESS_TOOLS
from daimon.core.staged_tools.history_search import HISTORY_SEARCH_TOOLS
from daimon.core.staged_tools.spaces import SPACES_TOOLS

WORKFLOW_AUTHORING_TOOLS: Final = frozenset(
    {
        "list_workflows",
        "get_workflow",
        "create_workflow",
        "edit_workflow_draft",
        "validate_workflow",
        "publish_workflow",
        "run_workflow",
        "list_workflow_runs",
        "get_workflow_run",
        "cancel_workflow_run",
        "retry_workflow_run",
        "fork_workflow_run",
        "set_workflow_paused",
        "clear_workflow_state",
    }
)
"""What a person's chat uses to build and run workflows; a workflow step never calls them."""

WORKFLOW_STEP_TOOLS: Final = frozenset(
    {"complete_step", "fail_step", "finish_early", "step_context", "ask_human"}
)
"""What a running workflow step's agent finishes its step with."""

CAPABILITY_TOOLS: Final[dict[str, frozenset[str]]] = {
    "evals": frozenset(
        {
            "eval_suites_list",
            "eval_suite_get",
            "eval_suite_create",
            "eval_suite_update",
            "eval_suite_share",
            "eval_cases_list",
            "eval_case_get",
            "eval_case_put",
            "eval_case_validate",
            "eval_case_from_thread",
            "eval_cases_dedupe",
            "eval_cases_draft_estimate",
            "eval_arms_list",
            "eval_arm_create",
            "eval_items_list",
            "eval_item_get",
            "eval_compare",
            "eval_judge_run",
            "eval_run_estimate",
            "eval_run_start",
            "eval_run_status",
            "eval_run_summary",
            "eval_run_blind_export",
            "eval_run_cancel",
            "eval_review_queues",
            "eval_review_next",
            "eval_review_submit",
            "eval_comment_add",
            "eval_bundle_export",
            "eval_bundle_import",
        }
    ),
    "watches": frozenset(
        {
            "create_watch",
            "preview_watch_edit",
            "update_watch",
            "list_watches",
            "show_watch",
            "pause_watch",
            "resume_watch",
            "rotate_watch_key",
            "delete_watch",
            "request_watch_credential",
            "forget_watch_credential",
        }
    ),
    "routines": frozenset(
        {
            "create_routine",
            "list_routines",
            "get_routine",
            "update_routine",
            "delete_routine",
            "set_routine_sandbox_tools",
            "run_routine",
            "report_routine_problem",
        }
    ),
    "workflows": WORKFLOW_AUTHORING_TOOLS | WORKFLOW_STEP_TOOLS,
    "long_jobs": frozenset({"start_long_job", "get_long_job", "list_long_jobs", "cancel_long_job"}),
    "compute": frozenset(
        {
            "compute_launch_session",
            "compute_extend_session",
            "compute_stop_session",
            "compute_run_bash",
            "compute_write_file",
            "compute_read_file",
            "compute_list_files",
            "compute_list_sessions",
            "compute_get_session_status",
            "compute_task_status",
            "compute_task_result",
            "compute_list_templates",
        }
    ),
    "notebooks": frozenset(
        {
            "create_notebook_upload_url",
            "create_attachment_upload_url",
            "delete_notebook",
            "list_notebooks",
        }
    ),
    "report_publish": frozenset({"publish_report", "delete_report"}),
    "secret_sharing": frozenset({"share_secret_with"}),
    "media": frozenset({"fetch_youtube_transcript"}),
    "history_search": HISTORY_SEARCH_TOOLS,
    "microsoft_365": frozenset(
        {
            "connect_microsoft",
            "microsoft_search",
            "microsoft_get",
            "microsoft_write",
            "microsoft_send",
        }
    ),
    "builtin_integrations": BUILTIN_INTEGRATION_TOOLS,
    "github": frozenset(
        {
            "github_connect",
            "post_github_app_install_link",
            "remove_repo",
            "request_github_access",
            "set_working_repo",
        }
    ),
    "github_user_access": GITHUB_USER_ACCESS_TOOLS,
    "spaces": SPACES_TOOLS,
    "lead_intake": frozenset(
        {
            "lead_intake_submit",
            "lead_intake_resume",
            "lead_intake_read_source",
            "lead_intake_decide",
            "lead_intake_research_subject",
            "lead_intake_set_research",
            "lead_intake_resolve",
            "lead_intake_get",
            "lead_intake_list",
            "lead_intake_health",
        }
    ),
}
"""Feature key to the tools it switches. Every one binds to the session, so a tier's Off takes
the tools from the next message on; a test keeps these names equal to what the server registers.
A staged switch's tools are named in its own module under `daimon.core.staged_tools`."""

CAPABILITY_KEYS: Final[tuple[str, ...]] = tuple(CAPABILITY_TOOLS)
