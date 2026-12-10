"""Today's name lists as they stood at the base, before they were computed from the table.

Frozen copies: a view is proved equal to its copy here. Never edit one to make a test pass;
a list changes when a tool's description does, and its copy changes with it in the same commit.
"""

from typing import Final

CARDED_TOOLS: Final = {
    "approve_server_skill_update": "skill_id",
    "change_setting": "origin_context_id",
    "change_workspace_settings": "origin_context_id",
    "delete_allowance": "allowance_id",
    "remove_my_data": "kind",
    "restore_library_skill_version": "skill_id",
    "revert_agent": "agent_id",
    "revoke_web_link": "kind",
    "set_agent_helpers": "agent_id",
    "set_agent_owners": "agent_id",
    "set_agent_web_access": "agent_id",
    "update_web_person": "person_id",
}

CONFIRMED_DAIMON_TOOLS: Final = {
    "add_server_skill": "skill",
    "add_skill": "content_hash",
    "approve_reach": "threads",
    "approve_server_skill_update": "skill_id",
    "change_setting": "origin_context_id",
    "change_workspace_settings": "origin_context_id",
    "compute_extend_session": "hours",
    "compute_launch_session": "template",
    "create_watch": "source",
    "delete_allowance": "allowance_id",
    "delete_post": "message",
    "lead_intake_resolve": "resolution",
    "microsoft_send": "action",
    "microsoft_write": "method",
    "remove_my_data": "kind",
    "request_agent_backend_switch": "expected_revision",
    "request_channel_pin": "preview_digest",
    "request_channel_pin_clear": "preview_digest",
    "request_provider_allowlist": "preview_digest",
    "restore_library_skill_version": "skill_id",
    "resume_watch": "watch_id",
    "revert_agent": "agent_id",
    "revoke_web_link": "kind",
    "rotate_watch_key": "watch_id",
    "set_agent_helpers": "agent_id",
    "set_agent_owners": "agent_id",
    "set_agent_web_access": "agent_id",
    "set_thread_model": "revision",
    "start_long_job": "command",
    "update_watch": "expected_revision",
    "update_web_person": "person_id",
}

WATCH_CONFIRMED_TOOLS: Final = frozenset(
    [
        "compute_extend_session",
        "compute_launch_session",
        "create_watch",
        "resume_watch",
        "rotate_watch_key",
        "start_long_job",
        "update_watch",
    ]
)

WATCH_APPROVAL_TOOLS: Final = frozenset(["create_watch", "resume_watch"])

COMPUTE_APPROVAL_TOOLS: Final = frozenset(["compute_extend_session", "compute_launch_session"])

APPROVAL_SKIPPABLE_TOOLS: Final = frozenset(
    ["compute_extend_session", "compute_launch_session", "create_watch", "resume_watch"]
)

REACH_APPROVAL_TOOLS: Final = frozenset(["approve_reach"])

DELETE_APPROVAL_TOOLS: Final = frozenset(["delete_post"])

PUBLISH_TOOLS: Final = frozenset(
    ["create_attachment_upload_url", "create_notebook_upload_url", "publish", "publish_report"]
)

APPROVAL_TOOLS: Final = frozenset(
    [
        "add_server_skill",
        "add_skill",
        "approve_reach",
        "approve_server_skill_update",
        "change_setting",
        "change_workspace_settings",
        "compute_extend_session",
        "compute_launch_session",
        "create_attachment_upload_url",
        "create_notebook_upload_url",
        "create_watch",
        "delete_allowance",
        "delete_post",
        "lead_intake_resolve",
        "microsoft_send",
        "microsoft_write",
        "publish",
        "publish_report",
        "remove_my_data",
        "request_agent_backend_switch",
        "request_channel_pin",
        "request_channel_pin_clear",
        "request_provider_allowlist",
        "restore_library_skill_version",
        "resume_watch",
        "revert_agent",
        "revoke_web_link",
        "rotate_watch_key",
        "set_agent_helpers",
        "set_agent_owners",
        "set_agent_web_access",
        "set_routine_sandbox_tools",
        "set_thread_model",
        "start_long_job",
        "update_watch",
        "update_web_person",
    ]
)

PERMISSION_SETTER_TOOLS: Final = frozenset(
    [
        "add_channel_skill",
        "attach_mcp_server",
        "change_setting",
        "clear_access_policy",
        "clear_agent_default",
        "clear_agent_tool_rule",
        "clear_channel_agent_tool_rule",
        "clear_channel_budget",
        "clear_channel_environment",
        "create_routine",
        "detach_mcp_server",
        "grant_admin",
        "remove_agent_key",
        "remove_channel_skill",
        "request_agent_key",
        "revoke_admin",
        "set_access_policy",
        "set_agent_backend",
        "set_agent_default",
        "set_agent_rule",
        "set_agent_tool_rule",
        "set_approval_gate",
        "set_channel_agent_tool_rule",
        "set_channel_budget",
        "set_channel_environment",
        "set_channel_rule",
        "set_channel_skills",
        "set_display_identity",
        "set_routine_sandbox_tools",
        "set_setup_target",
        "update_agent",
        "update_routine",
    ]
)

PROVIDER_MOVE_TOOLS: Final = frozenset(["request_agent_backend_switch", "set_thread_model"])

BACKEND_SWITCH_TOOLS: Final = frozenset(
    [
        "request_agent_backend_switch",
        "request_channel_pin",
        "request_channel_pin_clear",
        "request_provider_allowlist",
        "set_thread_model",
    ]
)

MICROSOFT_SEND_TOOLS: Final = {
    False: frozenset(["microsoft_send"]),
    True: frozenset(["microsoft_send", "microsoft_write"]),
}

CONFIRMATION_GATED_TOOLS: Final = frozenset(
    [
        "add_server_skill",
        "add_skill",
        "approve_reach",
        "approve_server_skill_update",
        "change_setting",
        "change_workspace_settings",
        "compute_extend_session",
        "compute_launch_session",
        "create_attachment_upload_url",
        "create_notebook_upload_url",
        "create_watch",
        "delete_allowance",
        "delete_post",
        "lead_intake_resolve",
        "microsoft_send",
        "microsoft_write",
        "publish",
        "publish_report",
        "remove_my_data",
        "request_agent_backend_switch",
        "request_channel_pin",
        "request_channel_pin_clear",
        "request_provider_allowlist",
        "restore_library_skill_version",
        "resume_watch",
        "revert_agent",
        "revoke_web_link",
        "rotate_watch_key",
        "set_agent_helpers",
        "set_agent_owners",
        "set_agent_web_access",
        "set_routine_sandbox_tools",
        "set_thread_model",
        "start_long_job",
        "update_watch",
        "update_web_person",
    ]
)

ALWAYS_CONFIRMED_TOOLS: Final = frozenset(
    [
        "add_server_skill",
        "add_skill",
        "approve_reach",
        "approve_server_skill_update",
        "change_setting",
        "change_workspace_settings",
        "compute_extend_session",
        "compute_launch_session",
        "create_watch",
        "delete_allowance",
        "delete_post",
        "remove_my_data",
        "restore_library_skill_version",
        "resume_watch",
        "revert_agent",
        "revoke_web_link",
        "rotate_watch_key",
        "set_agent_helpers",
        "set_agent_owners",
        "set_agent_web_access",
        "start_long_job",
        "update_watch",
        "update_web_person",
    ]
)

REPLACED_BY: Final = {
    "attach": frozenset(["create_file_upload_url"]),
    "delete_post": frozenset(["delete_message", "delete_reply", "delete_thread"]),
    "fix_post": frozenset(["archive_thread", "edit_message", "rename_thread"]),
    "post": frozenset(["create_thread", "send_message"]),
    "publish": frozenset(
        ["create_attachment_upload_url", "create_notebook_upload_url", "publish_report"]
    ),
    "schedule": frozenset(["create_routine", "create_timer"]),
    "schedules": frozenset(
        [
            "cancel_timer",
            "delete_routine",
            "get_routine",
            "list_routines",
            "list_timers",
            "list_watches",
            "pause_watch",
            "run_routine",
            "show_watch",
            "update_routine",
        ]
    ),
}

NEW_OWN_TOOLS: Final = frozenset(
    ["attach", "delete_post", "fix_post", "post", "publish", "schedule", "schedules"]
)

REPLACED_OWN_TOOLS: Final = frozenset(
    [
        "archive_thread",
        "cancel_timer",
        "create_attachment_upload_url",
        "create_file_upload_url",
        "create_notebook_upload_url",
        "create_routine",
        "create_thread",
        "create_timer",
        "delete_message",
        "delete_reply",
        "delete_routine",
        "delete_thread",
        "edit_message",
        "get_routine",
        "list_routines",
        "list_timers",
        "list_watches",
        "pause_watch",
        "publish_report",
        "rename_thread",
        "run_routine",
        "send_message",
        "show_watch",
        "update_routine",
    ]
)

ROUTINE_RUN_TOOLS: Final = frozenset(["report_routine_problem"])

LEAD_INTAKE_STEP_TOOLS: Final = frozenset(
    ["lead_intake_decide", "lead_intake_research_subject", "lead_intake_set_research"]
)

PUBLISHED_PARTS: Final = {
    "attachment": "create_attachment_upload_url",
    "notebook": "create_notebook_upload_url",
    "report": "publish_report",
}

CAPABILITY_TOOLS: Final = {
    "compute": frozenset(
        [
            "compute_extend_session",
            "compute_get_session_status",
            "compute_launch_session",
            "compute_list_files",
            "compute_list_sessions",
            "compute_list_templates",
            "compute_read_file",
            "compute_run_bash",
            "compute_stop_session",
            "compute_task_result",
            "compute_task_status",
            "compute_write_file",
        ]
    ),
    "server_history": frozenset(["search_server_history", "rename_server_history_day"]),
    "github": frozenset(
        [
            "github_connect",
            "post_github_app_install_link",
            "remove_repo",
            "request_github_access",
            "set_working_repo",
        ]
    ),
    "lead_intake": frozenset(
        [
            "lead_intake_decide",
            "lead_intake_get",
            "lead_intake_health",
            "lead_intake_list",
            "lead_intake_read_source",
            "lead_intake_research_subject",
            "lead_intake_resolve",
            "lead_intake_resume",
            "lead_intake_set_research",
            "lead_intake_submit",
        ]
    ),
    "long_jobs": frozenset(["cancel_long_job", "get_long_job", "list_long_jobs", "start_long_job"]),
    "media": frozenset(["fetch_youtube_transcript"]),
    "microsoft_365": frozenset(
        [
            "connect_microsoft",
            "microsoft_get",
            "microsoft_search",
            "microsoft_send",
            "microsoft_write",
        ]
    ),
    "notebooks": frozenset(
        [
            "create_attachment_upload_url",
            "create_notebook_upload_url",
            "delete_notebook",
            "list_notebooks",
        ]
    ),
    "report_publish": frozenset(["delete_report", "publish_report"]),
    "routines": frozenset(
        [
            "create_routine",
            "delete_routine",
            "get_routine",
            "list_routines",
            "report_routine_problem",
            "run_routine",
            "set_routine_sandbox_tools",
            "update_routine",
        ]
    ),
    "secret_sharing": frozenset(["share_secret_with"]),
    "watches": frozenset(
        [
            "create_watch",
            "delete_watch",
            "forget_watch_credential",
            "list_watches",
            "pause_watch",
            "preview_watch_edit",
            "request_watch_credential",
            "resume_watch",
            "rotate_watch_key",
            "show_watch",
            "update_watch",
        ]
    ),
    "workflows": frozenset(
        [
            "ask_human",
            "cancel_workflow_run",
            "clear_workflow_state",
            "complete_step",
            "create_workflow",
            "edit_workflow_draft",
            "fail_step",
            "finish_early",
            "fork_workflow_run",
            "get_workflow",
            "get_workflow_run",
            "list_workflow_runs",
            "list_workflows",
            "publish_workflow",
            "retry_workflow_run",
            "run_workflow",
            "set_workflow_paused",
            "step_context",
            "validate_workflow",
        ]
    ),
}

CAPABILITY_KEYS: Final = (
    "watches",
    "routines",
    "workflows",
    "long_jobs",
    "compute",
    "server_history",
    "notebooks",
    "report_publish",
    "secret_sharing",
    "media",
    "microsoft_365",
    "github",
    "lead_intake",
)

WORKFLOW_AUTHORING_TOOLS: Final = frozenset(
    [
        "cancel_workflow_run",
        "clear_workflow_state",
        "create_workflow",
        "edit_workflow_draft",
        "fork_workflow_run",
        "get_workflow",
        "get_workflow_run",
        "list_workflow_runs",
        "list_workflows",
        "publish_workflow",
        "retry_workflow_run",
        "run_workflow",
        "set_workflow_paused",
        "validate_workflow",
    ]
)

WORKFLOW_STEP_TOOLS: Final = frozenset(
    ["ask_human", "complete_step", "fail_step", "finish_early", "step_context"]
)

WEB_APP_TOOLS: Final = frozenset(
    [
        "create_web_invite",
        "issue_visitor_link",
        "list_agent_web_access",
        "list_web_invites",
        "revoke_web_link",
        "set_agent_web_access",
        "set_web_invite_files",
        "update_web_person",
    ]
)

SELF_KNOWLEDGE_TOOLS: Final = frozenset(
    ["read_daimon_docs", "read_daimon_source", "search_daimon_docs", "search_daimon_source"]
)

FEATURE_TOOLS: Final = {
    "compute": frozenset(
        [
            "compute_extend_session",
            "compute_get_session_status",
            "compute_launch_session",
            "compute_list_files",
            "compute_list_sessions",
            "compute_list_templates",
            "compute_read_file",
            "compute_run_bash",
            "compute_stop_session",
            "compute_task_result",
            "compute_task_status",
            "compute_write_file",
        ]
    ),
    "server_history": frozenset(["search_server_history", "rename_server_history_day"]),
    "github": frozenset(
        [
            "github_connect",
            "post_github_app_install_link",
            "remove_repo",
            "request_github_access",
            "set_working_repo",
        ]
    ),
    "lead_intake": frozenset(
        [
            "lead_intake_decide",
            "lead_intake_get",
            "lead_intake_health",
            "lead_intake_list",
            "lead_intake_read_source",
            "lead_intake_research_subject",
            "lead_intake_resolve",
            "lead_intake_resume",
            "lead_intake_set_research",
            "lead_intake_submit",
        ]
    ),
    "long_jobs": frozenset(["cancel_long_job", "get_long_job", "list_long_jobs", "start_long_job"]),
    "media": frozenset(["fetch_youtube_transcript"]),
    "microsoft_365": frozenset(
        [
            "connect_microsoft",
            "microsoft_get",
            "microsoft_search",
            "microsoft_send",
            "microsoft_write",
        ]
    ),
    "notebooks": frozenset(
        [
            "create_attachment_upload_url",
            "create_notebook_upload_url",
            "delete_notebook",
            "list_notebooks",
        ]
    ),
    "repo_memory": frozenset(
        ["repo_memory_delete", "repo_memory_list", "repo_memory_save", "repo_memory_view"]
    ),
    "report_publish": frozenset(["delete_report", "publish_report"]),
    "routines": frozenset(
        [
            "create_routine",
            "delete_routine",
            "get_routine",
            "list_routines",
            "report_routine_problem",
            "run_routine",
            "set_routine_sandbox_tools",
            "update_routine",
        ]
    ),
    "secret_sharing": frozenset(["share_secret_with"]),
    "self_knowledge": frozenset(
        ["read_daimon_docs", "read_daimon_source", "search_daimon_docs", "search_daimon_source"]
    ),
    "watches": frozenset(
        [
            "create_watch",
            "delete_watch",
            "forget_watch_credential",
            "list_watches",
            "pause_watch",
            "preview_watch_edit",
            "request_watch_credential",
            "resume_watch",
            "rotate_watch_key",
            "show_watch",
            "update_watch",
        ]
    ),
    "web_awareness": frozenset(
        [
            "create_web_invite",
            "issue_visitor_link",
            "list_agent_web_access",
            "list_web_invites",
            "revoke_web_link",
            "set_agent_web_access",
            "set_web_invite_files",
            "update_web_person",
        ]
    ),
    "workflows": frozenset(
        [
            "ask_human",
            "cancel_workflow_run",
            "clear_workflow_state",
            "complete_step",
            "create_workflow",
            "edit_workflow_draft",
            "fail_step",
            "finish_early",
            "fork_workflow_run",
            "get_workflow",
            "get_workflow_run",
            "list_workflow_runs",
            "list_workflows",
            "publish_workflow",
            "retry_workflow_run",
            "run_workflow",
            "set_workflow_paused",
            "step_context",
            "validate_workflow",
        ]
    ),
}

REPO_MEMORY_TOOLS: Final = frozenset(
    ["repo_memory_delete", "repo_memory_list", "repo_memory_save", "repo_memory_view"]
)

EXEMPT: Final = {
    "add_server_skill": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "approve_reach": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "approve_server_skill_update": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "archive_my_session": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "archive_thread": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "ask": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "ask_helper": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "ask_human": "a running workflow step's own result or question, held by the step's grant (its attempt id); it changes no channel's or agent's settings",
    "attach": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "await_turn": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "cancel_long_job": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "cancel_timer": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "cancel_turn": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "cancel_workflow_run": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "change_issue_state": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "change_workspace_settings": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "check_server_skill": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "clear_workflow_state": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "complete_step": "a running workflow step's own result or question, held by the step's grant (its attempt id); it changes no channel's or agent's settings",
    "compute_extend_session": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "compute_get_session_status": "reads only; changes nothing",
    "compute_launch_session": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "compute_list_files": "reads only; changes nothing",
    "compute_list_sessions": "reads only; changes nothing",
    "compute_list_templates": "reads only; changes nothing",
    "compute_read_file": "reads only; changes nothing",
    "compute_run_bash": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "compute_stop_session": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "compute_task_result": "reads only; changes nothing",
    "compute_task_status": "reads only; changes nothing",
    "compute_write_file": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "connect_microsoft": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "continue_turn": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "convert": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "create_agent": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "create_allowance": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "create_attachment_upload_url": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "create_environment": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "create_file_upload_url": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "create_notebook_upload_url": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "create_promo_code": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "create_routine": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "create_thread": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "create_timer": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "create_watch": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "create_web_invite": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "create_workflow": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "delete_allowance": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "delete_message": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_notebook": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_post": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_reply": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_report": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_routine": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "delete_skill": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "delete_thread": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "delete_watch": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "deliver_turn_charts": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "describe_agent": "reads only; changes nothing",
    "edit_message": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "edit_workflow_draft": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "explain_agent_resolution": "reads only; changes nothing",
    "fail_step": "a running workflow step's own result or question, held by the step's grant (its attempt id); it changes no channel's or agent's settings",
    "fetch_youtube_transcript": "reads only; changes nothing",
    "finish_early": "a running workflow step's own result or question, held by the step's grant (its attempt id); it changes no channel's or agent's settings",
    "fix_post": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "forget_watch_credential": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "fork_agent": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "fork_server_skill": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "fork_workflow_run": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "get_agent": "reads only; changes nothing",
    "get_channel_budget": "reads only; changes nothing",
    "get_cli_token": "reads only; changes nothing",
    "get_credits_overview": "reads only; changes nothing",
    "get_credits_spend": "reads only; changes nothing",
    "get_environment": "reads only; changes nothing",
    "get_feedback_summary": "reads only; changes nothing",
    "get_issue": "reads only; changes nothing",
    "get_long_job": "reads only; changes nothing",
    "get_message": "reads only; changes nothing",
    "get_monitored_conversation": "reads only; changes nothing",
    "get_my_credits": "reads only; changes nothing",
    "get_my_session": "reads only; changes nothing",
    "get_ops_overview": "reads only; changes nothing",
    "get_routine": "reads only; changes nothing",
    "get_session": "reads only; changes nothing",
    "get_settings": "reads only; changes nothing",
    "get_skill": "reads only; changes nothing",
    "get_tenant_summary": "reads only; changes nothing",
    "get_turn_cost": "reads only; changes nothing",
    "get_web_person": "reads only; changes nothing",
    "get_workflow": "reads only; changes nothing",
    "get_workflow_run": "reads only; changes nothing",
    "github_connect": "needs live provider (a request card posted into a channel); the agent and channel go through the isolation view and the caller's origin",
    "grant_admin": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "hand_off_task": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "issue_visitor_link": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "lead_intake_decide": "the caller's own data or preference",
    "lead_intake_get": "reads only; changes nothing",
    "lead_intake_health": "reads only; changes nothing",
    "lead_intake_list": "reads only; changes nothing",
    "lead_intake_read_source": "reads only; changes nothing",
    "lead_intake_research_subject": "the caller's own data or preference",
    "lead_intake_resolve": "the caller's own data or preference",
    "lead_intake_resume": "the caller's own data or preference",
    "lead_intake_set_research": "the caller's own data or preference",
    "lead_intake_submit": "the caller's own data or preference",
    "list_admins": "reads only; changes nothing",
    "list_agent_keys": "reads only; changes nothing",
    "list_agent_tool_rules": "reads only; changes nothing",
    "list_agent_web_access": "reads only; changes nothing",
    "list_agents": "reads only; changes nothing",
    "list_allowances": "reads only; changes nothing",
    "list_audit_kinds": "reads only; changes nothing",
    "list_audit_log": "reads only; changes nothing",
    "list_channel_budgets": "reads only; changes nothing",
    "list_channel_skills": "reads only; changes nothing",
    "list_channels": "reads only; changes nothing",
    "list_coding_keys": "reads only; changes nothing",
    "list_credentials": "reads only; changes nothing",
    "list_environments": "reads only; changes nothing",
    "list_events": "reads only; changes nothing",
    "list_helpers": "reads only; changes nothing",
    "list_issues": "reads only; changes nothing",
    "list_long_jobs": "reads only; changes nothing",
    "list_models": "reads only; changes nothing",
    "list_monitored_activity": "reads only; changes nothing",
    "list_my_data": "reads only; changes nothing",
    "list_my_sessions": "reads only; changes nothing",
    "list_notebooks": "reads only; changes nothing",
    "list_promo_codes": "reads only; changes nothing",
    "list_routines": "reads only; changes nothing",
    "list_session_events": "reads only; changes nothing",
    "list_sessions": "reads only; changes nothing",
    "list_skills": "reads only; changes nothing",
    "list_thread_overrides": "reads only; changes nothing",
    "list_threads": "reads only; changes nothing",
    "list_timers": "reads only; changes nothing",
    "list_watches": "reads only; changes nothing",
    "list_web_groups": "reads only; changes nothing",
    "list_web_invites": "reads only; changes nothing",
    "list_web_people": "reads only; changes nothing",
    "list_workflow_runs": "reads only; changes nothing",
    "list_workflows": "reads only; changes nothing",
    "memory_create": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "memory_delete": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "memory_str_replace": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "memory_view": "reads only; changes nothing",
    "microsoft_get": "reads only; changes nothing",
    "microsoft_search": "reads only; changes nothing",
    "microsoft_send": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "microsoft_write": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "now": "reads only; changes nothing",
    "parse_link": "reads only; changes nothing",
    "pause_watch": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "post": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "post_github_app_install_link": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "post_wizard": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "preview_watch_edit": "reads only; changes nothing",
    "publish": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "publish_report": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "publish_workflow": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "read_channel": "reads only; changes nothing",
    "read_daimon_docs": "reads only; changes nothing",
    "read_daimon_source": "reads only; changes nothing",
    "search_server_history": "reads only; changes nothing",
    "read_thread": "reads only; changes nothing",
    "redeem_promo_code": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "remove_my_data": "the caller's own data or preference",
    "rename_server_history_day": "a saved day's title in server history, renamed or put back for the person asking: content, not a channel's or agent's setting. Who may change it is the data store's read rule for the caller's origin",
    "rename_thread": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "renew_operator_token": "the caller's own operator token: swaps itself for a fresh one; it changes no channel's or agent's settings",
    "replace_away_statuses": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "replace_channel_file": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "repo_memory_delete": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "repo_memory_list": "reads only; changes nothing",
    "repo_memory_save": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "repo_memory_view": "reads only; changes nothing",
    "report_routine_problem": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "request_agent_key": "needs live provider (a request card posted into a channel); the agent and channel go through the isolation view and the caller's origin",
    "request_github_access": "needs live provider (a request card posted into a channel); the agent and channel go through the isolation view and the caller's origin",
    "request_mcp_oauth": "needs live provider (a request card posted into a channel); the agent and channel go through the isolation view and the caller's origin",
    "request_mcp_token": "needs live provider (a request card posted into a channel); the agent and channel go through the isolation view and the caller's origin",
    "request_provider_allowlist": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "request_watch_credential": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "restore_library_skill_version": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "resume_watch": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "retry_workflow_run": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "revoke_admin": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "revoke_promo_code": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "revoke_web_link": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "rotate_watch_key": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "run_routine": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "run_workflow": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "save_library_skill_files": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "schedule": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "schedules": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "search_daimon_docs": "reads only; changes nothing",
    "search_daimon_source": "reads only; changes nothing",
    "search_messages": "reads only; changes nothing",
    "self_delete_file": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "self_list_files": "reads only; changes nothing",
    "self_read_file": "reads only; changes nothing",
    "self_write_file": "memory or files of the caller's own session; the isolation view hides a private channel's own agent from an outside caller",
    "send_direct_message": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "send_message": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "set_allowance_amount": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "set_display_identity": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "set_never_tag": "the caller's own data or preference",
    "set_routine_sandbox_tools": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "set_web_invite_files": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "set_workflow_paused": "a workflow of the caller, held by the workflow's roles; content side, as a routine. It names channels and agents but changes no channel's or agent's settings",
    "share_secret_with": "needs live provider (a chat platform, Microsoft or compute provider call); posts or edits content, not a setting. Its channel is checked by the isolation view",
    "show_watch": "reads only; changes nothing",
    "start_fresh_task": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "start_long_job": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "start_turn": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "step_context": "a running workflow step's own result or question, held by the step's grant (its attempt id); it changes no channel's or agent's settings",
    "support_channel_get": "reads only; changes nothing",
    "support_channel_set": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "support_limit_clear": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "support_limit_list": "reads only; changes nothing",
    "support_limit_set": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "support_menu_get": "reads only; changes nothing",
    "support_menu_set": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "support_menu_use": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "support_requests_list": "reads only; changes nothing",
    "support_requests_settle": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "undo_change": "a saved day's title in server history, renamed or put back for the person asking: content, not a channel's or agent's setting. Who may change it is the data store's read rule for the caller's origin",
    "update_environment": "creates or edits a tenant library item or a new agent or environment; it changes no private channel and no agent's own setup",
    "update_plan": "the caller's own data or preference",
    "update_routine": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "update_watch": "a routine, timer, watch or long job of the caller; content side, as web SAVE_ROUTINE. The reader rule applies when it runs",
    "update_web_person": "tenant-wide: people, admins, credits, allowances, promo codes, invites, support or providers; not scoped to a channel or an agent",
    "validate_workflow": "reads only; changes nothing",
    "wait_for_helpers": "starts or ends a turn or session; not a channel or agent setting. Access is the isolation view and the turn gate",
    "web_fetch": "reads only; changes nothing",
    "where_am_i": "reads only; changes nothing",
}

HUB_EXEMPT: Final = {
    "ask": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "await_turn": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "continue_turn": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "describe_daimon": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "get_session": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "list_daimons": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "list_events": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "list_my_sessions": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
    "start_turn": "forwards a turn or reads a session of a Daimon; changes no channel or agent setting",
}
