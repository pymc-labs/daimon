"""The `daimon-mcp` tools each capability feature offers; off, a session is not offered them."""

from __future__ import annotations

from typing import Final

from daimon.core.staged_tools.github_user_access import GITHUB_USER_ACCESS_TOOLS
from daimon.core.staged_tools.spaces import SPACES_TOOLS

WORKFLOW_AUTHORING_TOOLS: Final = frozenset(
    {
        "list_workflows",
        "get_workflow",
        "create_workflow",
        "edit_workflow_draft",
        "validate_workflow",
        "publish_workflow",
        "list_publish_requests",
        "decide_publish_request",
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

CONNECTION_USE_TOOLS: Final = frozenset(
    {"what_can_i_use", "find_tools", "use_tool", "make_change", "read_skill", "read_knowledge"}
)
"""What an agent, or a person's coding tool, uses connections with."""

ISOLATED_AGENT_TOOLS: Final = CONNECTION_USE_TOOLS | {"use_my_connections"}
"""All of Daimon's own tools an isolated agent gets: those, and the card that asks its person."""

#: What a conversation whose skills are not attached reads them through (`skill_loading`).
SKILL_LOADER_TOOLS: Final = frozenset({"list_loadable_skills", "load_skill"})

CAPABILITY_TOOLS: Final[dict[str, frozenset[str]]] = {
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
    "artifacts": frozenset(
        {
            "artifact_upload_url",
            "artifact_publish",
            "artifact_list",
            "artifact_source",
            "artifact_db_query",
            "artifact_db_write",
            "artifact_delete",
            "artifact_transfer",
        }
    ),
    "report_publish": frozenset({"publish_report", "delete_report"}),
    "secret_sharing": frozenset({"share_secret_with"}),
    "media": frozenset({"fetch_youtube_transcript"}),
    "microsoft_365": frozenset(
        {
            "connect_microsoft",
            "microsoft_search",
            "microsoft_get",
            "microsoft_write",
            "microsoft_send",
        }
    ),
    "github": frozenset(
        {
            "github_connect",
            "post_github_app_install_link",
            "remove_repo",
            "request_github_access",
            "set_working_repo",
        }
    ),
    "connections": frozenset(
        {
            "list_connections",
            "show_connection",
            "list_connection_calls",
            "list_agent_shares",
            "add_connection",
            "change_connection",
            "remove_connection",
            "share_connection",
            "unshare_connection",
            "share_agent",
            "unshare_agent",
            "connection_messages",
            "pick_message_admins",
            "set_connection_key",
            "sign_in_to_connection",
            "what_can_i_use",
            "find_tools",
            "use_tool",
            "make_change",
            "read_skill",
            "read_knowledge",
            "use_my_connections",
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
