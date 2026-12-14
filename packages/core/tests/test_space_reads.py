"""Contract suite for `daimon.core.space_reads`, the one home of reads by place.

Found from the code (AST): every use of a read keyed by the running agent is in the seam, is
today's answer of the key home, is part of a listed read, keeps its agent key with a reason,
or is in an area not yet routed, counted here. The scanner follows imports at any depth
(`import a.b`, `from a import b`, relative imports), names rebound to a read or its module,
and a read passed as a value; it scans the modules that define the reads too, and fails on
`getattr` or `import_module` reaching these modules. Every read that has no place says why,
and every place a rule read is given comes from a builder the suites below exercise.

The rule reads, against the database:

- Below On (Off, Report only, a switch that cannot be read), a read is the read by agent,
  never asks the place, and issues no statement the read by agent did not.
- Stage A: on the same rows, the read by agent and the read by place agree, on an open
  workspace and through a named Space decided from stored facts (a room, a private place, a
  routine's run).
- No restriction a read by agent finds is lost On: for each kind of place a caller builds,
  a deny and an ask on a room, a named Space and the workspace still hold, with the place
  known, unknown, or its decision failing. The one difference, a workspace rule in a named
  Space's room, is listed with its reason.
- The workspace's deny on `daimon-mcp/*` holds in a named Space's room, for the turn's
  lookup and the server's backstop.
- A turn admitted below On keeps reading by agent, as its pause list was read; the server's
  backstop reads the request's own switch, so the place's rules still decide its calls.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import json
import re
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import cache
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
import pytest_asyncio
import structlog
from daimon.core import place_audience, rule_settings, space_access, space_reads
from daimon.core._models import AgentToolRuleRecord, FeatureValue, Space
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.authz import Subject
from daimon.core.call_place import CallPlace, of_bound_key, of_personal, of_routine
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.features.resolver import ResolvedFeature
from daimon.core.features.snapshot import FeaturePlace, FeatureSnapshot
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.spaces import OPEN_WORKSPACE, WORKSPACE, Audience, from_yaml_spaces
from daimon.core.stores import agent_tool_rules, audience_facts
from daimon.core.stores import discord_raw_facts as raw_facts
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.discord_raw_facts import ROLE, Channel, Member, Overwrite, RawFacts
from daimon.core.stores.spaces import named_space_id, put_named_spaces, workspace_space_id
from daimon.core.stores.tenants import delete_tenant, get_tenant
from daimon.core.tool_safety import (
    DAIMON_SERVER_NAME,
    RENAMED_DAIMON_TOOLS,
    ResolvedAgentToolRule,
    ToolCall,
    ToolSafetyPolicy,
    decide_tool_call,
)
from daimon.core.turn.approvals import (
    SWITCH_UNREAD_STEP,
    SWITCH_UNREAD_WHAT,
    agent_rule_lookup,
    daimon_rule_tools_for,
    switch_unread_refusal,
)
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from sqlalchemy import event, select, update
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

ROOT = Path(__file__).parents[3] / "packages"
SEAM = "core/daimon/core/space_reads.py"

#: The reads keyed by the running agent, by the module that defines them.
OLD_READS: dict[str, frozenset[str]] = {
    "daimon.core.stores.agent_mcp_credentials": frozenset(
        {"list_credentials", "list_credentials_many", "list_credential_revisions"}
    ),
    # The vault mirror (`mirror_stored_credentials` and the syncs over it) reads through
    # the seam with the reach it is handed (`space_reads.key_reach`, `VAULT_CALLS`).
    "daimon.core.agent_mcp_credentials": frozenset(
        {"resolve_agent_mcp_credentials", "resolve_hidden_mcp_server_names"}
    ),
    "daimon.core.stores.agent_tool_rules": frozenset(
        {
            "list_rules",
            "get_rule",
            "get_for_call",
            "deny_rules_for_trusted_tool",
            "gate_rules_for_trusted_tool",
            "list_channel_rule_history",
            "daimon_rule_tools",
        }
    ),
    "daimon.core.stores.github_access": frozenset(
        {
            "list_agent_grants",
            "list_live_grant_repositories",
            "repo_for_agent",
            "list_agent_repos",
            "active_grant_for_repo",
        }
    ),
    "daimon.core.mcp_oauth.connector_tokens": frozenset(
        {"connector_access_token", "connector_token_for_turn"}
    ),
    # A person's own sign-ins and the sign-ins for everyone, kept beside the agent.
    "daimon.core.stores.connector_tokens": frozenset(
        {
            "get_connector_token",
            "get_connector_token_by_id",
            "list_connector_token_urls",
            "list_connector_tokens",
            "count_connector_tokens_for_account",
        }
    ),
    "daimon.core.stores.agent_files": frozenset(
        {"list_agent_files", "get_agent_file", "list_agent_file_revisions"}
    ),
}

#: Routed: the reads that decide a tool call, found only in the seam.
CALL_RULES = frozenset(
    {
        "get_for_call",
        "daimon_rule_tools",
        "deny_rules_for_trusted_tool",
        "gate_rules_for_trusted_tool",
    }
)


Site = tuple[str, str, str]
"""(file under `packages/`, enclosing function, the read it calls)."""

#: Today's answer of a port the Spaces build fills: asked only while the switch is not On.
TODAYS_ANSWER: dict[Site, str] = {
    ("core/daimon/core/key_home.py", "_AgentKeyHome.credential_urls", "list_credentials_many"): (
        "the key home's answer by agent (`key_home.AGENT_KEY_HOME`)"
    ),
    ("core/daimon/core/key_home.py", "_AgentKeyHome.tool_rules", "list_rules"): (
        "the key home's answer by agent (`key_home.AGENT_KEY_HOME`)"
    ),
    ("core/daimon/core/rule_settings.py", "listed", "list_rules"): (
        "a rule settings page's rules by agent, Off and Report only; On its Space's"
    ),
    ("core/daimon/core/rule_settings.py", "current", "get_rule"): (
        "the rule a change by agent replaces, Off and Report only; On its Space's"
    ),
    **{
        site: "today's keys by agent, Off and Report only; On through `daimon.core.key_saves`"
        for site in (
            ("adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py", "_list_agent_keys_impl", "list_agent_files"),
            ("adapters/mcp/daimon/adapters/mcp/tools/agent_removal.py", "_remove_agent_key_impl", "list_agent_files"),
            ("core/daimon/core/agent_keys.py", "list_key_names", "list_agent_file_revisions"),
            ("core/daimon/core/agent_keys.py", "remove_key", "list_agent_file_revisions"),
            ("core/daimon/core/agent_keys.py", "set_key", "list_agent_file_revisions"),
            ("adapters/mcp/daimon/adapters/mcp/tools/credential_requests.py", "_request_agent_key_impl", "get_agent_file"),
            ("core/daimon/core/agent_details.py", "load_agent_details", "list_agent_files"),
            ("core/daimon/core/credential_submit.py", "apply_env_file_submit", "list_agent_files"),
        )
    },
}  # fmt: skip

#: Reads that stay keyed by the agent, and why.
KEEPS: dict[Site, str] = {
    (
        "adapters/web/daimon/adapters/web/channels.py",
        "channels_router.history",
        "list_channel_rule_history",
    ): (
        "a room's history keeps every rule change made in that room, whichever agent or Space "
        "it was made for"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/self_edit.py",
        "_self_list_files_impl",
        "list_agent_files",
    ): ("an agent's own private notes belong to the agent, not to a place"),
    ("core/daimon/core/agent_mcp_credentials.py", "store_agent_mcp_token", "list_credentials"): (
        "a writer's check against the row its write by agent replaces; the Spaces build's "
        "triggers place that row in the agent's Space"
    ),
    ("core/daimon/core/mcp_attach.py", "decide_mcp_connect", "list_credentials"): (
        "a writer's check whether its key by agent replaces one already saved, before "
        "`store_agent_mcp_token` writes it"
    ),
    ("core/daimon/core/erasure.py", "<module>", "count_connector_tokens_for_account"): (
        "a person's erasure counts their own sign-ins to delete them, wherever they are kept"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/self_edit.py",
        "_self_read_file_impl",
        "get_agent_file",
    ): ("an agent's own private notes belong to the agent, not to a place"),
    ("core/daimon/core/turn_keys.py", "list_turn_key_names", "list_agent_files"): (
        "the agent's key names by agent, not a session's: for the agent's own notes "
        "(`self_edit`), and for the key forms below On (On they read their Space's)"
    ),
}

#: Areas not yet routed through the seam, each site counted (the plan's 71 + 11 sites less
#: the tool call rules, today's answer and the notes kept). A routed site leaves this table.
NOT_YET_AREAS: dict[str, dict[Site, int]] = {
    "repository grants": {
        (
            "core/daimon/core/stores/github_access.py",
            "repo_id_for_agent_removal",
            "list_agent_repos",
        ): 1,
        (
            "core/daimon/core/stores/github_access.py",
            "repo_id_for_agent_removal",
            "repo_for_agent",
        ): 1,
        ("core/daimon/core/stores/github_access.py", "set_working_repo", "repo_for_agent"): 1,
        ("core/daimon/core/stores/github_access.py", "stage_grant", "list_agent_grants"): 1,
        ("core/daimon/core/stores/github_access.py", "stage_grant", "repo_for_agent"): 2,
        (
            "adapters/cli/daimon/adapters/cli/commands/github.py",
            "_run_grant_command._run",
            "list_agent_grants",
        ): 1,
        (
            "adapters/discord/daimon/adapters/discord/agent_setup/github_home.py",
            "load_home",
            "list_agent_repos",
        ): 1,
        (
            "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
            "_describe_agent_impl",
            "list_live_grant_repositories",
        ): 1,
        (
            "adapters/mcp/daimon/adapters/mcp/tools/github_connect.py",
            "_agent_has_repo",
            "list_live_grant_repositories",
        ): 1,
        (
            "adapters/mcp/daimon/adapters/mcp/tools/github_connect.py",
            "_github_connect_impl",
            "list_agent_grants",
        ): 1,
        (
            "adapters/mcp/daimon/adapters/mcp/tools/github_requests.py",
            "request_github_access_impl",
            "list_agent_grants",
        ): 1,
        (
            "core/daimon/core/agent_details.py",
            "load_agent_details",
            "list_live_grant_repositories",
        ): 1,
        ("core/daimon/core/agent_github.py", "_panel", "list_agent_repos"): 1,
        ("core/daimon/core/agent_github.py", "_resync_one", "active_grant_for_repo"): 1,
        ("core/daimon/core/github_app_session.py", "_current_app_access", "list_agent_grants"): 1,
        (
            "core/daimon/core/github_app_session.py",
            "_declared_repositories",
            "list_live_grant_repositories",
        ): 1,
        (
            "core/daimon/core/github_app_session.py",
            "effective_app_grant_view",
            "list_live_grant_repositories",
        ): 1,
        (
            "core/daimon/core/github_connect_flow.py",
            "GitHubConnectFlow._confirm",
            "list_agent_repos",
        ): 1,
        (
            "core/daimon/core/github_connect_flow.py",
            "GitHubConnectFlow._confirm_agent",
            "list_agent_grants",
        ): 1,
        (
            "core/daimon/core/github_connect_flow.py",
            "GitHubConnectFlow._confirm_agent",
            "list_agent_repos",
        ): 1,
        (
            "core/daimon/core/github_connect_flow.py",
            "GitHubConnectFlow._successful_view",
            "list_agent_repos",
        ): 1,
        (
            "core/daimon/core/github_repo_auth.py",
            "mint_granted_skill_token",
            "active_grant_for_repo",
        ): 1,
        (
            "core/daimon/core/github_router_tokens.py",
            "load_grant_view",
            "list_live_grant_repositories",
        ): 1,
        (
            "core/daimon/core/skill_sync/resync.py",
            "resync_bound_repo.run",
            "active_grant_for_repo",
        ): 1,
        ("core/daimon/core/stores/github_connect.py", "_drop_stale_grants", "repo_for_agent"): 1,
        (
            "core/daimon/core/stores/github_connect.py",
            "_require_reassignment_admission",
            "list_agent_grants",
        ): 1,
        (
            "core/daimon/core/stores/github_connect.py",
            "_require_reassignment_admission",
            "repo_for_agent",
        ): 1,
        (
            "core/daimon/core/stores/github_connect.py",
            "activate_confirmed_agent",
            "repo_for_agent",
        ): 1,
        ("core/daimon/core/stores/github_connect.py", "agent_repo_snapshot", "repo_for_agent"): 1,
        ("core/daimon/core/stores/github_follow_org.py", "_follow_in_tenant", "repo_for_agent"): 1,
        (
            "core/daimon/core/stores/github_issued_tokens.py",
            "session_installations_needing_rotation",
            "list_live_grant_repositories",
        ): 1,
        (
            "core/daimon/core/stores/github_panel_grants.py",
            "load_grants_panel",
            "list_agent_grants",
        ): 1,
        (
            "core/daimon/core/stores/github_panel_grants.py",
            "stage_panel_grant",
            "repo_for_agent",
        ): 1,
    },
    "the .env keys": {},
}
AREA_COUNTS: dict[str, int] = {
    "repository grants": 34,
    "the .env keys": 0,
}

#: Every `.env` key site is routed: a key form's check and the setup panels' key names with
#: the key forms' writes by Space (`daimon.core.key_saves`), a session's `.env` by `ENV_ROUTED`.
ENV_WAITS: dict[Site, str] = {
}  # fmt: skip

#: A session's `.env`: made from the keys its vault holds (`KeyReach.env`), read once at
#: the session's own place with the vault's keys, so the two never disagree.
_SESSION_ENV = "a session's `.env`, or its key names: the keys the session's vault holds"

#: The `.env` reads routed through the seam (`space_reads.env_rows`, `env_file`,
#: `session_env_rows`, `session_env_revisions`), found from the code by caller, and why each
#: reads by place.
ENV_ROUTED: dict[tuple[str, str], str] = {
    ("adapters/mcp/daimon/adapters/mcp/tools/secret_shares.py", "share_secret_with_impl"): (
        "sends a key's value to a person: only a key the place reaches"
    ),
    ("core/daimon/core/credential_env.py", "upload_env_and_mount"): _SESSION_ENV,
    ("core/daimon/core/session_preparation_stages.py", "desired_snapshot_for"): _SESSION_ENV,
    ("core/daimon/core/session_update_ops.py", "_replace_env_file"): _SESSION_ENV,
    ("core/daimon/core/sessions.py", "project_session_resources"): _SESSION_ENV,
    ("core/daimon/core/turn/provider_env.py", "agent_env_file"): _SESSION_ENV,
    ("core/daimon/core/turn_keys.py", "list_mounted_key_names"): _SESSION_ENV,
}


#: Uses of an old read inside the module that defines it, in a helper that is part of a
#: listed read (the read's own body is never counted).
PART_OF_A_READ: dict[Site, str] = {
    (
        "core/daimon/core/agent_mcp_credentials.py",
        "_read_agent_mcp_credentials",
        "list_credentials",
    ): "the stored tokens of `resolve_agent_mcp_credentials`",
    (
        "core/daimon/core/mcp_oauth/connector_tokens.py",
        "grant_access_token",
        "get_connector_token_by_id",
    ): "the sign-in `space_reads.server_token` chose by place, opened by its id",
    (
        "core/daimon/core/mcp_oauth/connector_tokens.py",
        "refresh_connector_token",
        "get_connector_token_by_id",
    ): "a renewal reads again, by its id, the sign-in its caller already chose",
    (
        "core/daimon/core/mcp_oauth/connector_tokens.py",
        "_await_other_refresh",
        "get_connector_token_by_id",
    ): "a renewal reads again, by its id, the sign-in its caller already chose",
}

#: Every read that has no place, and why (`space_reads.nowhere`). On, it is `Unplaced`: a
#: tool rule reads the strictest rule the workspace holds anywhere.
NO_PLACE: dict[tuple[str, str], str] = {
    ("adapters/cli/daimon/adapters/cli/commands/sessions.py", "sessions_create"): (
        "an operator's session in no room"
    ),
    ("adapters/cli/daimon/adapters/cli/run/command.py", "_run_with_defaults"): (
        "an operator's run in no room"
    ),
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace"): (
        "a move's checkpoint in no room"
    ),
    ("core/daimon/core/workflows/service.py", "_catalog.rules_of"): (
        "a workflow's agent-wide rules name no room"
    ),
    ("adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py", "IdentityMiddleware._place"): (
        "a server with no runtime"
    ),
}

#: The rule and key reads that take a `place=`.
PLACED_READS = frozenset(
    {
        "agent_rule_lookup",
        "origin_rule_lookup",
        "unattended_posture",
        "dm_session_authority",
        "tool_rule_refusal",
        "needs_host_gate",
        # The tool servers' keys.
        "shared_key_urls",
        "shared_key_rows",
        "shared_keys",
        "server_token",
        "hidden_server_names",
        "session_annotations",
        "agent_mcp_token_for",
        "mcp_context_prefix",
        "poll_credential",
        "stored_credentials",
        "agent_token",
        "live_listing",
        # A session's vault.
        "key_reach",
    }
)

#: Where each rule read's place comes from, found from the code.
PLACE_SOURCES: dict[tuple[str, str, str], str] = {
    # A session's vault: where the session's turn, run or call is.
    ("adapters/cli/daimon/adapters/cli/commands/sessions.py", "sessions_create", "key_reach"): (
        "nowhere"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/_session_gate.py",
        "_recorded_as_gated_for",
        "key_reach",
    ): "place_for",
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py", "_key_reach", "key_reach"): (
        "place_for"
    ),
    ("core/daimon/core/headless_runner.py", "run_turn_impl.run_reach", "key_reach"): ("_run_place"),
    # An operator's run: the room its session's rules come from, or none (`run_in`, `nowhere`).
    ("adapters/cli/daimon/adapters/cli/run/command.py", "_run_with_defaults", "key_reach"): (
        "$run_place"
    ),
    ("core/daimon/core/session_preparation_stages.py", "turn_key_reach", "key_reach"): (
        "admitted_turn"
    ),
    (
        "adapters/cli/daimon/adapters/cli/run/command.py",
        "_run_with_defaults",
        "unattended_posture",
    ): ("$run_place"),
    (
        "adapters/mcp/daimon/adapters/mcp/connector_relay.py",
        "ConnectorRelay._call",
        "origin_rule_lookup",
    ): ("of_origin"),
    (
        "adapters/mcp/daimon/adapters/mcp/middleware/host_call_gate.py",
        "HostCallGate.ask",
        "origin_rule_lookup",
    ): ("place_of"),
    (
        "adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py",
        "IdentityMiddleware._dispatch_for_backend",
        "needs_host_gate",
    ): "_place",
    (
        "adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py",
        "IdentityMiddleware._resolve_request",
        "tool_rule_refusal",
    ): "_place",
    (
        "adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py",
        "_answer",
        "unattended_posture",
    ): ("place_for"),
    ("adapters/mcp/daimon/adapters/mcp/tools/schedules.py", "_part_off", "tool_rule_refusal"): (
        "place_for"
    ),
    # `rules_place` is `space_reads.of_watch(watch)`.
    (
        "adapters/mcp/daimon/adapters/mcp/watch_polling.py",
        "authorize_source",
        "agent_rule_lookup",
    ): ("$rules_place"),
    ("core/daimon/core/headless_runner.py", "run_turn_impl", "unattended_posture"): "_run_place",
    (
        "core/daimon/core/long_jobs_ma.py",
        "ManagedLongJobPort.drive",
        "unattended_posture",
    ): "of_long_job",
    # Handed on from the caller of each.
    ("core/daimon/core/turn/approvals.py", "origin_rule_lookup", "agent_rule_lookup"): "$place",
    ("core/daimon/core/turn/unattended.py", "dm_session_authority", "unattended_posture"): "$place",
    ("core/daimon/core/turn/unattended.py", "unattended_posture", "agent_rule_lookup"): "$place",
    # `rules_place` is `space_reads.current_turn(...)`.
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl", "agent_rule_lookup"): "$rules_place",
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl._run", "agent_rule_lookup"): (
        "$rules_place"
    ),
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl.persisted", "dm_session_authority"): (
        "$rules_place"
    ),
    ("core/daimon/core/workflows/service.py", "_catalog.rules_of", "agent_rule_lookup"): (
        "run_in or nowhere"
    ),
    # Handed in by `McpToolClient.call`, from `space_reads.workflow_home(...)`.
    (
        "core/daimon/core/workflows/tool_client.py",
        "McpToolClient._check_rule",
        "agent_rule_lookup",
    ): ("$place"),
    # ---- The tool servers' keys.
    ("adapters/mcp/daimon/adapters/mcp/connector_relay.py", "relay_token", "server_token"): (
        "of_origin"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py",
        "_annotations_for",
        "session_annotations",
    ): ("place_for"),
    ("adapters/mcp/daimon/adapters/mcp/tools/skill_uploads.py", "_load_mcp_skill", "shared_keys"): (
        "place_for"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/tools/watches.py",
        "check_edited_mcp_arguments",
        "poll_credential",
    ): ("of_watch"),
    # `place` is `space_reads.speaking_in(...)`, where the watch will report.
    (
        "adapters/mcp/daimon/adapters/mcp/tools/watches.py",
        "create_mcp_watch",
        "hidden_server_names",
    ): ("$place"),
    ("adapters/mcp/daimon/adapters/mcp/tools/watches.py", "create_mcp_watch", "poll_credential"): (
        "$place"
    ),
    (
        "adapters/mcp/daimon/adapters/mcp/watch_polling.py",
        "authorize_source",
        "hidden_server_names",
    ): ("$rules_place"),
    ("adapters/mcp/daimon/adapters/mcp/watch_polling.py", "poll_credential", "shared_key_rows"): (
        "$place"
    ),
    ("adapters/mcp/daimon/adapters/mcp/watch_polling.py", "read_mcp", "poll_credential"): (
        "of_watch"
    ),
    ("core/daimon/core/here_card.py", "load_here_card", "shared_key_urls"): "speaking_in",
    (
        "core/daimon/core/mcp_tool_annotations.py",
        "agent_mcp_token_for._token_for",
        "shared_keys",
    ): ("$place"),
    ("core/daimon/core/space_reads.py", "shared_keys", "shared_key_rows"): "$place",
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl._run", "agent_mcp_token_for"): (
        "$rules_place"
    ),
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl.briefing", "mcp_context_prefix"): (
        "$rules_place"
    ),
    ("core/daimon/core/turn/unattended.py", "session_annotations", "agent_mcp_token_for"): (
        "$place"
    ),
    ("core/daimon/core/turn/unattended.py", "unattended_posture", "session_annotations"): (
        "$place"
    ),
    # A workflow poll's place is `space_reads.of_workflow(...)` (`workflows.polls._read`).
    ("core/daimon/core/workflows/catalog.py", "live_listing", "agent_token"): "$place",
    ("core/daimon/core/workflows/service.py", "publish_checks", "live_listing"): "workflow_home",
    ("core/daimon/core/workflows/tool_client.py", "McpPollClient._credential", "agent_token"): (
        "$place"
    ),
    ("core/daimon/core/workflows/tool_client.py", "McpToolClient._token", "agent_token"): "$place",
    ("core/daimon/core/workflows/tool_client.py", "McpToolClient._stored", "stored_credentials"): (
        "$place"
    ),
    ("core/daimon/core/workflows/tool_client.py", "agent_token", "stored_credentials"): "$place",
    ("core/daimon/core/workflows/tool_client.py", "stored_credentials", "shared_key_rows"): (
        "$place"
    ),
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace", "unattended_posture"): (
        "run_in or nowhere"
    ),
}

#: Each builder a caller uses, by the place kinds the restriction suite gives it (`PLACES`).
#: The MCP server's call place (`place_for`, and the gate and middleware that call it) is a
#: chat turn's, a routine's, a bound key's, a person's own client's, or unknown.
BUILT_AS: dict[str, tuple[str, ...]] = {
    "of_origin": ("a chat room", "a DM"),
    "current_turn": ("a chat room", "a DM", "unknown in a room"),
    # A chat turn before its record is written: the record's place (`of_admitted`).
    "admitted_turn": ("a chat room", "a DM", "unknown in a room"),
    "of_watch": ("a watch in its thread", "a watch in a DM"),
    "run_in": ("a run in a room", "a run for nobody"),
    "nowhere": ("unknown in a room", "unknown with no room"),
    "_run_place": ("a routine's run", "a workflow step in its room", "unknown with no room"),
    "of_long_job": ("a long job in its room", "a long job in a DM"),
    # `of_watch` is `speaking_in` at a saved watch; a card asked in a room or DM is the same.
    "speaking_in": ("a watch in its thread", "a watch in a DM"),
    # `run_in` at the workflow's room, else `nowhere`.
    "workflow_home": ("a run in a room", "unknown with no room"),
    "place_for": (
        "a chat room",
        "a DM",
        "a routine's run",
        "a key bound to a room",
        "a person's own client",
        "unknown with no room",
    ),
}
BUILT_AS["place_of"] = BUILT_AS["_place"] = BUILT_AS["place_for"]


def _product_files() -> Iterator[Path]:
    yield from (ROOT / "core").glob("daimon/**/*.py")
    yield from (ROOT / "adapters").glob("*/daimon/**/*.py")


def _module(path: Path) -> str:
    parts = path.relative_to(ROOT).parts
    return ".".join(parts[parts.index("daimon") :])[:-3]


#: What a file must mention for the scanner to read it: a read's name or a module's own name.
_MENTIONS: tuple[str, ...] = (
    *frozenset[str]().union(*OLD_READS.values()),
    *(module.rpartition(".")[2] for module in OLD_READS),
)
_DYNAMIC_IMPORTS = frozenset({"import_module", "__import__"})


class _Uses(ast.NodeVisitor):
    """A module's names bound by import or assignment, and each call or other use of a name,
    with its enclosing function's dotted name. A call's callee is its use; a name rebound to
    a read is its binding, not a use.

    Names resolve against one table for the whole module, so every binding of each name, in
    any scope (an import, an assignment, a parameter, a loop or `with` target, a `def`), is
    kept in `bindings`: a name bound more than one way, where one way reaches a store of the
    old reads, is ambiguous (`ambiguous`), and the scan fails on it rather than guess which
    binding a use sees."""

    def __init__(self, module: str, is_package: bool) -> None:
        self.module, self.is_package = module, is_package
        self.stack: list[str] = []
        self.bound: dict[str, str] = {}
        self.aliases: dict[str, ast.expr] = {}
        self.calls: list[tuple[str, ast.Call]] = []
        self.uses: list[tuple[str, ast.expr]] = []
        #: Each binding of a name: what it was bound to (a dotted name, an aliased
        #: expression), or None for a value the scan does not follow.
        self.bindings: dict[str, list[str | ast.expr | None]] = {}
        self.in_class = False

    def _bind(self, name: str, to: str | ast.expr | None) -> None:
        # A class body's names are the class's attributes: no function sees them by name.
        if not self.in_class:
            self.bindings.setdefault(name, []).append(to)

    @property
    def where(self) -> str:
        return ".".join(self.stack) or "<module>"

    def _scope(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> None:
        if not self.stack and not isinstance(node, ast.ClassDef):
            self.bound.setdefault(node.name, f"{self.module}.{node.name}")
        self._bind(node.name, f"{self.module}.{node.name}" if not self.stack else None)
        self.stack.append(node.name)
        was, self.in_class = self.in_class, isinstance(node, ast.ClassDef)
        self.generic_visit(node)
        self.in_class = was
        self.stack.pop()

    visit_FunctionDef = visit_AsyncFunctionDef = visit_ClassDef = _scope

    def visit_Import(self, node: ast.Import) -> None:
        for alias in node.names:
            if alias.asname:
                self.bound[alias.asname] = alias.name
                self._bind(alias.asname, alias.name)
            else:
                root = alias.name.partition(".")[0]
                self.bound[root] = root
                self._bind(root, root)

    def visit_ImportFrom(self, node: ast.ImportFrom) -> None:
        base = node.module or ""
        if node.level:
            package = self.module.split(".")
            package = package if self.is_package else package[:-1]
            package = package[: len(package) - node.level + 1]
            base = ".".join([*package, *([base] if base else [])])
        for alias in node.names:
            self.bound[alias.asname or alias.name] = f"{base}.{alias.name}"
            self._bind(alias.asname or alias.name, f"{base}.{alias.name}")

    def visit_Assign(self, node: ast.Assign) -> None:
        if (
            len(node.targets) == 1
            and isinstance(node.targets[0], ast.Name)
            and isinstance(node.value, ast.Name | ast.Attribute)
        ):
            self.aliases[node.targets[0].id] = node.value
            self._bind(node.targets[0].id, node.value)
            self._base(node.value)
            return
        self.generic_visit(node)

    def visit_arg(self, node: ast.arg) -> None:
        self._bind(node.arg, None)

    def _base(self, node: ast.expr) -> None:
        """Visit what a dotted chain hangs from when it is not a name (`f().read`)."""
        while isinstance(node, ast.Attribute):
            node = node.value
        if not isinstance(node, ast.Name):
            self.visit(node)

    def visit_Call(self, node: ast.Call) -> None:
        self.calls.append((self.where, node))
        self._base(node.func)
        for child in (*node.args, *node.keywords):
            self.visit(child)

    def _use(self, node: ast.Name | ast.Attribute) -> None:
        if isinstance(node.ctx, ast.Load):
            self.uses.append((self.where, node))
            self._base(node)
        elif isinstance(node, ast.Attribute):
            self.visit(node.value)
        else:
            self._bind(node.id, None)

    visit_Name = visit_Attribute = _use

    def ambiguous(self) -> list[str]:
        """Names bound more than one way where one way reaches a store of the old reads."""
        found: list[str] = []
        for name, ways in self.bindings.items():
            targets = {
                way if isinstance(way, str | None) else self.dotted(way, frozenset({name}))
                for way in ways
            }
            if len(ways) > 1 and len(targets) > 1 and any(_touches(t) for t in targets):
                found.append(name)
        return sorted(found)

    def dotted(self, node: ast.expr, seen: frozenset[str] = frozenset()) -> str | None:
        """The dotted name `node` stands for, through imports and rebound names."""
        parts: list[str] = []
        while isinstance(node, ast.Attribute):
            parts.append(node.attr)
            node = node.value
        if not isinstance(node, ast.Name):
            return None
        if node.id in self.aliases and node.id not in seen:
            root = self.dotted(self.aliases[node.id], seen | {node.id})
        else:
            root = self.bound.get(node.id)
        return None if root is None else ".".join([root, *reversed(parts)])


#: Names in product code bound two ways where one reaches a store of the old reads, that
#: the scan reads right, and why. Keep it short: rename the name instead where you can.
REBOUND_OK: dict[tuple[str, str], str] = {
    ("adapters/mcp/daimon/adapters/mcp/tools/github_working_repo.py", "set_working_repo"): (
        "the MCP tool of that name is a function nested in `register`, which names the tool; "
        "the store read is called only from `set_working_repo_impl`, at module level, where "
        "the name is the import"
    ),
}


def _touches(dotted: str | None) -> bool:
    """`dotted` is a module of the old reads, a package on the way to one, or in one."""
    return dotted is not None and any(
        m == dotted or m.startswith(f"{dotted}.") or dotted.startswith(f"{m}.") for m in OLD_READS
    )


def _read_of(dotted: str | None) -> tuple[str, str] | None:
    if dotted is None:
        return None
    module, _, name = dotted.rpartition(".")
    return (module, name) if name in OLD_READS.get(module, ()) else None


@dataclass(frozen=True)
class _Scan:
    sites: Counter[Site]
    """Each call or other use of an old read, by file, enclosing function and read."""
    dynamic: tuple[tuple[str, str], ...]
    """Each `getattr` or `import_module` that reaches a module of the old reads."""
    rebound: tuple[tuple[str, str], ...]
    """Each name bound more than one way where one way reaches a store of the old reads."""


@cache
def _uses(path: Path) -> _Uses:
    module = _module(path)
    uses = _Uses(module, path.name == "__init__.py")
    uses.visit(ast.parse(path.read_text()))
    return uses


def _dynamic(uses: _Uses, call: ast.Call) -> bool:
    """A `getattr` on a module of the old reads, or an `import_module` of one."""
    name = uses.dotted(call.func) or ""
    bare = call.func.id if isinstance(call.func, ast.Name) else ""
    first = call.args[0] if call.args else None
    if first is None:
        return False
    if "getattr" in (bare, name):
        target = uses.dotted(first)
        return target is not None and any(
            m == target or m.startswith(f"{target}.") for m in OLD_READS
        )
    dynamic_import = bare in _DYNAMIC_IMPORTS or name.rpartition(".")[2] in _DYNAMIC_IMPORTS
    return dynamic_import and isinstance(first, ast.Constant) and first.value in OLD_READS


@cache
def _scan() -> _Scan:
    sites: Counter[Site] = Counter()
    dynamic: list[tuple[str, str]] = []
    rebound: list[tuple[str, str]] = []
    for path in _product_files():
        if not any(name in path.read_text() for name in _MENTIONS):
            continue
        uses = _uses(path)
        own = OLD_READS.get(uses.module, frozenset())
        rel = str(path.relative_to(ROOT))
        found = [(where, call.func) for where, call in uses.calls] + uses.uses
        for where, node in found:
            read = _read_of(uses.dotted(node))
            # A read's own body, in the module that defines it, is part of that read.
            if read is not None and where.partition(".")[0] not in own:
                sites[(rel, where, read[1])] += 1
        dynamic += [(rel, where) for where, call in uses.calls if _dynamic(uses, call)]
        rebound += [(rel, name) for name in uses.ambiguous()]
    return _Scan(sites, tuple(dynamic), tuple(rebound))


def _sites() -> Counter[Site]:
    return _scan().sites


def test_the_scanner_follows_imports_rebinding_and_dynamic_access(tmp_path: Path) -> None:
    """The scanner on code written to hide a read: each way is found."""
    path = tmp_path / "daimon" / "core" / "hiding.py"
    path.parent.mkdir(parents=True)
    path.write_text(
        "import daimon.core.stores.agent_tool_rules\n"
        "from daimon.core import stores\n"
        "from daimon.core.stores import agent_tool_rules as rules\n"
        "from .stores.agent_tool_rules import get_rule\n"
        "lookup = rules.get_for_call\n"
        "again = lookup\n"
        "async def nested():\n"
        "    await daimon.core.stores.agent_tool_rules.list_rules()\n"
        "    await stores.agent_tool_rules.get_for_call()\n"
        "async def rebound():\n"
        "    await again()\n"
        "    await get_rule()\n"
        "def passed():\n"
        "    return register(rules.daimon_rule_tools)\n"
        "def hidden():\n"
        "    return getattr(rules, 'get' + '_rule')\n"
    )
    uses = _Uses("daimon.core.hiding", False)
    uses.visit(ast.parse(path.read_text()))
    found = sorted(
        (where, read[1])
        for where, node in [
            *((w, c.func) for w, c in uses.calls),
            *uses.uses,
        ]
        if (read := _read_of(uses.dotted(node))) is not None
    )
    assert found == [
        ("nested", "get_for_call"),
        ("nested", "list_rules"),
        ("passed", "daimon_rule_tools"),
        ("rebound", "get_for_call"),
        ("rebound", "get_rule"),
    ]
    assert [where for where, call in uses.calls if _dynamic(uses, call)] == ["hidden"]
    assert uses.ambiguous() == [], "one binding each: nothing is ambiguous"


@pytest.mark.parametrize(
    ("source", "name"),
    [
        pytest.param(
            "from daimon.core.stores import agent_tool_rules as rules\n"
            "def shadowed(rules):\n"
            "    return rules.get_for_call()\n",
            "rules",
            id="a parameter shadows a store alias",
        ),
        pytest.param(
            "from daimon.core.stores import agent_tool_rules as rules\n"
            "def inner():\n"
            "    rules = other\n"
            "    return rules.get_for_call()\n",
            "rules",
            id="an assignment in a function shadows it",
        ),
        pytest.param(
            "from daimon.core.stores import agent_tool_rules as rules\n"
            "async def before():\n"
            "    return await rules.get_for_call()\n"
            "from daimon.core.stores import tenants as rules\n",
            "rules",
            id="a reassignment after a read",
        ),
        pytest.param(
            "from daimon.core import stores\n"
            "lookup = stores.agent_tool_rules.get_for_call\n"
            "for lookup in hooks:\n"
            "    pass\n",
            "lookup",
            id="a loop rebinds a read's alias",
        ),
    ],
)
def test_the_scanner_fails_on_a_name_bound_two_ways(source: str, name: str) -> None:
    """A name that reaches a store of the old reads and is bound another way anywhere in the
    module is ambiguous: the scan does not guess which binding a use sees, it fails."""
    uses = _Uses("daimon.core.hiding", False)
    uses.visit(ast.parse(source))
    assert uses.ambiguous() == [name]


def test_every_old_read_is_routed_or_listed() -> None:
    scan = _scan()
    assert not scan.dynamic, f"no dynamic access to the stores of the old reads: {scan.dynamic}"
    rebound = set(scan.rebound) - set(REBOUND_OK)
    assert not rebound, f"bind a name that reaches these stores one way only: {rebound}"
    assert set(REBOUND_OK) <= set(scan.rebound), "no longer bound two ways; drop it from REBOUND_OK"
    sites = scan.sites
    listed = {site: count for area in NOT_YET_AREAS.values() for site, count in area.items()}
    unlisted = {
        site: n
        for site, n in sites.items()
        if site[0] != SEAM
        and site not in TODAYS_ANSWER
        and site not in KEEPS
        and site not in PART_OF_A_READ
        and site not in listed
    }
    assert not unlisted, f"read through daimon.core.space_reads, or list the site: {unlisted}"
    moved = {site: n for site, n in listed.items() if sites.get(site) != n}
    assert not moved, f"routed or moved since listed; update NOT_YET_AREAS: {moved}"
    stale = (set(TODAYS_ANSWER) | set(KEEPS) | set(PART_OF_A_READ)) - set(sites)
    assert not stale, f"no longer reads by agent: {stale}"
    assert not any(read in CALL_RULES for _, _, read in listed), "tool call rules are routed"
    assert {read for path, _, read in sites if path == SEAM} >= CALL_RULES


#: What composes or fills a session's vault, by its defining module, and the keyword that
#: hands it the reach the seam decided (`space_reads.key_reach`). A call that leaves it out
#: would compose today's vault, read by agent, whatever the switch.
VAULT_CALLS: dict[str, dict[str, str]] = {
    "daimon.core.sessions": {
        "create_session": "key_reach",
        "project_session_resources": "key_reach",
    },
    "daimon.core.session_update_ops": {"apply_update_ops": "reach"},
    "daimon.core.session_preparation_stages": {"desired_snapshot_for": "reach"},
    "daimon.core.agent_mcp_credentials": {
        "sync_agent_mcp_credentials": "reach",
        "mirror_continued_session": "reach",
        "sync_shared_mcp_credentials": "reach",
        "resync_mounted_shared_vault": "reach",
        "mirror_stored_credentials": "reach",
    },
}


def _vault_calls() -> list[tuple[str, int, str, bool]]:
    """(file, line, callee, passes the reach) for each product call of a `VAULT_CALLS` name,
    imported from its module or made inside it."""
    found: list[tuple[str, int, str, bool]] = []
    for path in _product_files():
        text = path.read_text()
        if not any(name in text for names in VAULT_CALLS.values() for name in names):
            continue
        tree = ast.parse(text)
        names = dict(VAULT_CALLS.get(_module(path), {}))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in VAULT_CALLS:
                for alias in node.names:
                    if alias.name in VAULT_CALLS[node.module]:
                        names[alias.asname or alias.name] = VAULT_CALLS[node.module][alias.name]
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                keyword = names.get(node.func.id)
                if keyword is not None:
                    passed = any(k.arg == keyword for k in node.keywords)
                    found.append((str(path.relative_to(ROOT)), node.lineno, node.func.id, passed))
    return found


def test_every_vault_is_composed_with_the_reach_its_place_was_given() -> None:
    """One rule, every path: each call that composes or fills a session's vault is handed
    the reach the seam decided at its place, never left to today's read by agent. Found
    from the code: the turn's session, its reuse, an unattended run, an agent chat, an
    operator's session, a move's projection, and the mirror's own layers."""
    calls = _vault_calls()
    missing = [(path, line, name) for path, line, name, passed in calls if not passed]
    assert not missing, f"pass the place's reach (`space_reads.key_reach`): {missing}"
    callers = {(path.rpartition("/")[2], name) for path, _, name, _ in calls}
    assert {
        ("prepare.py", "create_session"),
        ("headless_runner.py", "create_session"),
        ("agent_chat.py", "create_session"),
        ("sessions.py", "create_session"),
        ("session_preparation.py", "apply_update_ops"),
        ("session_preparation.py", "desired_snapshot_for"),
        ("runtime_manifest.py", "project_session_resources"),
        ("session_update_ops.py", "sync_agent_mcp_credentials"),
        ("session_update_ops.py", "resync_mounted_shared_vault"),
        ("agent_mcp_credentials.py", "sync_agent_mcp_credentials"),
        ("agent_chat.py", "mirror_continued_session"),
        ("headless_runner.py", "mirror_continued_session"),
        ("command.py", "mirror_continued_session"),
    } <= callers, callers


#: What sends into a session, by its defining module: a turn's driver, an agent chat's
#: send, and a paused call's answer (`turn_io(...).send`).
SENDERS: dict[str, frozenset[str]] = {
    "daimon.core.turn.driver": frozenset({"run_turn"}),
    "daimon.core.turn": frozenset({"run_turn"}),
    "daimon.adapters.mcp.resource_ports": frozenset({"send_session_events"}),
    "daimon.core.session_ports_compat": frozenset({"send_session_events"}),
}

#: Every function that sends into a session, and how that session's vault holds what its
#: place reaches when the send happens. A session continued without being composed again
#: names the function that holds its vault to the place first (`mirror_continued_session`,
#: which refuses a session made for other keys); the rest say why none is needed.
SESSION_SENDS: dict[tuple[str, str], str | tuple[str, str]] = {
    # A chat turn's session is composed or reused by `prepare_session_for_turn`, whose
    # calls `test_every_vault_is_composed_with_the_reach_its_place_was_given` checks.
    ("core/daimon/core/turn/run.py", "run_prepared_turn_impl._run"): "prepared",
    # A routine's, fire's or smoke run's new session, or a workflow step's lane session.
    ("core/daimon/core/headless_runner.py", "run_turn_impl"): "run_turn_impl.continued",
    # An operator's `daimon run` on a session made elsewhere.
    ("adapters/cli/daimon/adapters/cli/run/command.py", "run_conversation_observed"): (
        "_run_with_defaults"
    ),
    # An agent chat's first message goes to the session it just made (`create_session`);
    # every later message and paused call's answer goes through the continue, which
    # mirrors first.
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py", "_send_billed"): (
        "_mirror_shared_mcp_tokens"
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/_agent_chat_safety.py", "_answer"): (
        "adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py",
        "_mirror_shared_mcp_tokens",
    ),
    # Sends only `user.interrupt`: nothing runs, so no tool server is reached.
    ("adapters/mcp/daimon/adapters/mcp/tools/agent_chat.py", "_cancel_turn_impl"): "interrupt",
    # A long job's worker is made with no tool server and no vault: it holds no key.
    ("core/daimon/core/long_jobs_ma.py", "ManagedLongJobPort.drive"): "no keys",
    # A move's checkpoint: never sent when the keys moved (`checkpoint`, `key_reach`).
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace"): "checkpoint",
}


def _functions(tree: ast.AST) -> Iterator[tuple[str, ast.AST]]:
    """(dotted name, node) for each function and class in `tree`, nested ones included."""

    def walk(node: ast.AST, prefix: str) -> Iterator[tuple[str, ast.AST]]:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                name = f"{prefix}{child.name}"
                yield name, child
                yield from walk(child, f"{name}.")
            else:
                yield from walk(child, prefix)

    yield from walk(tree, "")


def _calls(node: ast.AST, name: str) -> bool:
    return any(
        isinstance(call, ast.Call)
        and (
            (isinstance(call.func, ast.Name) and call.func.id == name)
            or (isinstance(call.func, ast.Attribute) and call.func.attr == name)
        )
        for call in ast.walk(node)
    )


def _session_sends() -> set[tuple[str, str]]:
    """(file, innermost function) of each product send into a session."""
    found: set[tuple[str, str]] = set()
    for path in _product_files():
        text = path.read_text()
        if not any(name in text for name in ("run_turn", "send_session_events", "turn_io(")):
            continue
        tree = ast.parse(text)
        names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module in SENDERS:
                names |= {a.asname or a.name for a in node.names if a.name in SENDERS[node.module]}
        functions = list(_functions(tree))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            sends = (isinstance(func, ast.Name) and func.id in names) or (
                isinstance(func, ast.Attribute)
                and func.attr == "send"
                and isinstance(func.value, ast.Call)
                and isinstance(func.value.func, ast.Name)
                and func.value.func.id == "turn_io"
            )
            if not sends:
                continue
            inner = [
                name
                for name, fn in functions
                if not isinstance(fn, ast.ClassDef) and any(child is node for child in ast.walk(fn))
            ]
            found.add((str(path.relative_to(ROOT)), max(inner, key=len) if inner else "<module>"))
    return found


def test_every_session_continued_without_composing_is_held_to_its_place_first() -> None:
    """One rule, every path, existing sessions included: a session continued without
    being composed again (a workflow step on its lane, an operator's run, an agent chat)
    holds only what its place reaches before anything is sent, or is refused. Found from
    the code: every send into a session is listed, and each continuation's listed
    function calls `mirror_continued_session`."""
    sends = _session_sends()
    unlisted = sends - set(SESSION_SENDS)
    assert not unlisted, f"list how this send's session holds its place's keys: {unlisted}"
    stale = set(SESSION_SENDS) - sends
    assert not stale, f"no longer sends: {stale}"
    for (file, _), holder in SESSION_SENDS.items():
        if holder in ("prepared", "interrupt", "no keys", "checkpoint"):
            continue
        if isinstance(holder, tuple):
            file, holder = holder
        tree = ast.parse((ROOT / file).read_text())
        bodies = [node for name, node in _functions(tree) if name == holder]
        assert bodies, f"{file}: no function {holder}"
        assert _calls(bodies[0], "mirror_continued_session"), (
            f"{file}:{holder} must hold the session to its place (`mirror_continued_session`)"
        )
    worker = ast.parse((ROOT / "core/daimon/core/long_jobs_ma.py").read_text())
    made = [
        node
        for node in ast.walk(worker)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "create_session_record"
    ]
    assert len(made) == 1
    keywords = {k.arg: k.value for k in made[0].keywords}
    vaults, agent = keywords["vault_ids"], keywords["agent"]
    assert isinstance(vaults, ast.List) and not vaults.elts, "a long job's worker holds no key"
    assert isinstance(agent, ast.Dict)
    fields = {cast(ast.Constant, k).value: v for k, v in zip(agent.keys, agent.values, strict=True)}
    servers = fields["mcp_servers"]
    assert isinstance(servers, ast.List) and not servers.elts, "and reaches no tool server"


#: The reads by agent the seam itself keeps, each below On only: the tool call rules
#: (`get_for_call`, `daimon_rule_tools` and the two backstop reads), and the tool servers'
#: keys (`shared_key_urls`, `shared_key_rows`, `shared_keys`, `agent_page_keys`,
#: `server_token`, `hidden_server_names`, `source_key_urls`), and the saved keys (`env_rows`,
#: `env_file`).
SEAM_READS = Counter(
    {
        "get_for_call": 1,
        "daimon_rule_tools": 1,
        "deny_rules_for_trusted_tool": 1,
        "gate_rules_for_trusted_tool": 1,
        "list_credentials": 4,
        "resolve_agent_mcp_credentials": 2,
        "connector_access_token": 1,
        "resolve_hidden_mcp_server_names": 2,
        # Below On: `env_rows`, and a session's `.env` (`session_env_rows`).
        "list_agent_files": 2,
        "list_agent_file_revisions": 1,
        "get_agent_file": 1,
        # A session's vault (`vault_contents`, `vault_key_revisions`).
        "list_credential_revisions": 1,
        "list_connector_tokens": 1,
        "get_connector_token_by_id": 1,
    }
)


def test_the_areas_left_are_counted() -> None:
    """The plan's 71 + 11 sites: the reads that decide a tool call are routed; the rest are
    known and counted by area, so the next area starts from this list."""
    counts = {area: sum(sites.values()) for area, sites in NOT_YET_AREAS.items()}
    assert counts == AREA_COUNTS
    seam = Counter(
        read for (path, _, read), n in _sites().items() if path == SEAM for _ in range(n)
    )
    assert seam == SEAM_READS, "each read by agent the seam keeps below On"


def test_every_env_key_site_is_routed_kept_or_waits_with_a_reason() -> None:
    """Found from the code: each `.env` key read not routed says what it waits on, and each
    call of the seam's `.env` reads is listed with why it reads by place."""
    waiting = NOT_YET_AREAS["the .env keys"]
    assert set(ENV_WAITS) == set(waiting)
    found: set[tuple[str, str]] = set()
    for path in _product_files():
        rel = str(path.relative_to(ROOT))
        if rel == SEAM or "space_reads" not in path.read_text():
            continue
        uses = _uses(path)
        for where, call in uses.calls:
            if uses.dotted(call.func) in (
                "daimon.core.space_reads.env_rows",
                "daimon.core.space_reads.env_file",
                "daimon.core.space_reads.session_env_rows",
                "daimon.core.space_reads.session_env_revisions",
            ):
                found.add((rel, where))
    assert found == set(ENV_ROUTED)


def test_every_read_with_no_place_says_why() -> None:
    """Found from the code: each `space_reads.nowhere` call, with its reason, is listed."""
    found: dict[tuple[str, str], str] = {}
    for path in _product_files():
        rel = str(path.relative_to(ROOT))
        if rel == SEAM or "nowhere(" not in path.read_text():
            continue
        for where, call in _uses(path).calls:
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name != "nowhere":
                continue
            why = call.args[1] if len(call.args) > 1 else None
            assert isinstance(why, ast.Constant) and isinstance(why.value, str), (rel, where)
            found[(rel, where)] = why.value
    assert found == NO_PLACE


def _source(expr: ast.expr) -> str:
    if isinstance(expr, ast.Call):
        func = expr.func
        return func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "?")
    if isinstance(expr, ast.IfExp):
        return f"{_source(expr.body)} or {_source(expr.orelse)}"
    if isinstance(expr, ast.Name):
        return f"${expr.id}"
    return "?"


def test_every_rule_read_is_given_a_place_a_suite_builds() -> None:
    """Found from the code: where each rule read's place comes from. Each builder is one the
    restriction suite below takes (`BUILT_AS`); a `$name` is a place handed on from above."""
    found: dict[tuple[str, str, str], str] = {}
    for path in _product_files():
        rel = str(path.relative_to(ROOT))
        if "place=" not in path.read_text():
            continue
        for where, call in _uses(path).calls:
            func = call.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name not in PLACED_READS:
                continue
            (place,) = [k.value for k in call.keywords if k.arg == "place"] or [None]
            found[(rel, where, name)] = "?" if place is None else _source(place)
    assert found == PLACE_SOURCES
    built = {
        part
        for source in PLACE_SOURCES.values()
        for part in source.split(" or ")
        if not part.startswith("$")
    }
    assert built <= set(BUILT_AS), built - set(BUILT_AS)
    kinds = {kind for each in BUILT_AS.values() for kind in each}
    assert kinds <= set(PLACES), "every builder's place kind is exercised"


# ---- The rule reads, against the database ------------------------------------------------------

AGENT = "agent-main"
DAIMON = "https://daimon.example.test/mcp"
LINEAR = "https://linear.example.test/mcp"
ROOM, OTHER_ROOM = "1300000000000000011", "1300000000000000012"
WILDCARD = f"{DAIMON_SERVER_NAME}/*"
_OLD, _NEW = next(iter(RENAMED_DAIMON_TOOLS.items()))
ON, OFF = "on", "off"


def _switch_of(value: str) -> space_reads.Switch:
    """The switch as a turn's features hold it."""
    place = FeaturePlace(uuid.uuid4(), "discord")
    found = {"spaces": ResolvedFeature("spaces", value, "workspace")}
    return space_reads.Switch.of(FeatureSnapshot(place, 0, found))


def _rule_row(
    tenant: uuid.UUID, space: uuid.UUID, key: str, url: str, room: str | None, rule: str
) -> AgentToolRuleRecord:
    return AgentToolRuleRecord(
        tenant_id=tenant,
        agent_id=AGENT,
        agent_name="main",
        space_id=space,
        tool_key=key,
        server_url=url,
        channel_id=room,
        rule=rule,
        scope="chat",
        revision=1,
        set_by="admin",
        set_at=datetime(2026, 12, 13, tzinfo=UTC),
    )


class _World:
    def __init__(self, tenant: uuid.UUID, person: uuid.UUID) -> None:
        self.tenant = tenant
        self.person = person

    def backstop(self, tool_keys: list[str] | None = None) -> dict[str, Any]:
        return {
            "tenant_id": self.tenant,
            "chat_agent_id": derive_agent_uuid(tenant_id=self.tenant, ma_agent_id=AGENT),
            "public_url": DAIMON,
            "tool_keys": tool_keys
            or [f"{DAIMON_SERVER_NAME}/get_session", f"{DAIMON_SERVER_NAME}/{_OLD}", WILDCARD],
        }


#: (tool key, server, room or None, rule): the agent's rules as the workspace's own Space
#: holds them once its rows are kept in Spaces.
RULES = (
    (f"{DAIMON_SERVER_NAME}/get_session", DAIMON, None, "deny"),
    (f"{DAIMON_SERVER_NAME}/{_OLD}", DAIMON, None, "deny"),
    (f"{DAIMON_SERVER_NAME}/list_agents", DAIMON, None, "ask"),
    (f"{DAIMON_SERVER_NAME}/describe_agent", DAIMON, ROOM, "ask"),
    (WILDCARD, DAIMON, ROOM, "deny"),
    ("linear/list_issues", LINEAR, None, "ask"),
    ("linear/create_issue", LINEAR, ROOM, "deny"),
    ("linear/create_issue", LINEAR, None, "allow"),
)


async def _world(db_session: AsyncSession) -> _World:
    tenant = await make_tenant(db_session)
    person = (await make_account(db_session, tenant=tenant)).id
    space = workspace_space_id(tenant.id)
    db_session.add(Space(id=space, tenant_id=tenant.id, kind="workspace", label="workspace"))
    await db_session.flush()
    db_session.add_all(_rule_row(tenant.id, space, *rule) for rule in RULES)
    await db_session.flush()
    return _World(tenant.id, person)


async def _store_switch(session: AsyncSession, tenant: uuid.UUID, value: str) -> None:
    session.add(
        FeatureValue(tenant_id=tenant, tier="workspace", key="spaces", value=value, surface="cli")
    )
    await session.flush()


def _open_workspace(monkeypatch: pytest.MonkeyPatch) -> None:
    """The open workspace's decision (`place_audience` has its own suite)."""

    async def decide(_sessions: object, place: CallPlace, **_: object) -> Audience:
        return Audience(
            "space" if place.room_id else "private", (WORKSPACE,), (), (), OPEN_WORKSPACE
        )

    monkeypatch.setattr(place_audience, "decide_place", decide)


def _places(world: _World) -> dict[str | None, CallPlace]:
    """A chat turn in `ROOM`, and one in the person's DM, by the room Off reads."""
    return {
        ROOM: CallPlace(world.tenant, "turn", "discord", "channel", world.person, None, ROOM),
        None: CallPlace(world.tenant, "turn", "discord", "dm", world.person, None, None),
    }


#: (tool key, server): every lookup the comparison makes, at each place.
LOOKUPS = (
    *((key, url) for key, url, _, _ in RULES),
    (f"{DAIMON_SERVER_NAME}/{_NEW}", DAIMON),
    ("linear/close_issue", LINEAR),
    (f"{DAIMON_SERVER_NAME}/get_session", LINEAR),
)


# ---- Below On, the read by agent ---------------------------------------------------------------


async def _never() -> CallPlace:
    raise AssertionError("the place is not read while the switch is not On")


@pytest.mark.parametrize("value", [None, "off", "shadow"])
async def test_below_on_the_seam_reads_by_agent_and_never_asks_the_place(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    value: str | None,
) -> None:
    world = await _world(db_session)
    if value is not None:
        await _store_switch(db_session, world.tenant, value)
    switch = space_reads.Switch.read(
        db_session_factory, None, tenant_id=world.tenant, platform="discord"
    )
    async with db_session_factory() as session:
        read = await space_reads.rule_reader(
            db_session_factory,
            session,
            tenant_id=world.tenant,
            agent_id=AGENT,
            switch=switch,
            place=_never,
        )
        assert await read(f"{DAIMON_SERVER_NAME}/get_session", DAIMON, None) is not None
        assert await space_reads.rule_tools(
            session, tenant_id=world.tenant, agent_id=AGENT, switch=switch
        )
    assert await space_reads.own_tool_denies(
        db_session_factory, **world.backstop(), wildcard_key=WILDCARD, switch=switch, place=_never
    )


async def test_below_on_a_lookup_issues_only_the_statements_of_the_read_by_agent(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The switch comes from the turn's features: Off adds no statement to a lookup."""
    world = await _world(db_session)
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    connection = cast("Any", db_session.bind).sync_connection
    event.listen(connection, "before_cursor_execute", count)
    try:
        async with db_session_factory() as session:
            await agent_tool_rules.get_for_call(
                session,
                tenant_id=world.tenant,
                agent_id=AGENT,
                tool_key="linear/list_issues",
                server_url=LINEAR,
                channel_id=ROOM,
            )
            today = len(statements)
            await agent_tool_rules.daimon_rule_tools(
                session, tenant_id=world.tenant, agent_id=AGENT
            )
            today_pause = len(statements) - today
        for switch in (_switch_of(OFF), _switch_of("shadow")):
            statements.clear()
            lookup = agent_rule_lookup(
                db_session_factory,
                tenant_id=world.tenant,
                agent_id=AGENT,
                server_urls={"linear": LINEAR},
                switch=switch,
                place=_never,
                channel_id=ROOM,
            )
            await lookup(ToolCall(tool_use_id="t", server_name="linear", tool_name="list_issues"))
            assert len(statements) == today, statements
            statements.clear()
            await daimon_rule_tools_for(
                db_session_factory,
                ToolSafetyPolicy(enabled=True, agent_rules=True),
                tenant_id=world.tenant,
                agent_id=AGENT,
                switch=switch,
            )
            assert len(statements) == today_pause, statements
    finally:
        event.remove(connection, "before_cursor_execute", count)


#: Statements one resolution of the `spaces` switch alone issues at Off with nothing
#: cached: the workspace's feature revision and its place rows (`spaces` needs no support
#: setup, so none is read). A path with no feature snapshot pays this once per request or
#: job, never once per rule read.
SWITCH_READ_STATEMENTS = 2


async def test_a_path_with_no_snapshot_pays_one_switch_read_and_a_headless_run_none(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """At Off: `Switch.read` costs `SWITCH_READ_STATEMENTS` once, however often it is asked,
    and a headless run's switch adds no statement to the time-limit read it already takes."""
    from daimon.core import headless_runner
    from daimon.core.features import snapshot
    from mux.profiles import MANAGED_AGENTS

    world = await _world(db_session)
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    connection = cast("Any", db_session.bind).sync_connection
    event.listen(connection, "before_cursor_execute", count)
    try:
        snapshot.CACHE.clear()
        switch = space_reads.Switch.read(
            db_session_factory, None, tenant_id=world.tenant, platform="discord"
        )
        assert statements == [], "nothing is read until a rule read asks"
        assert [await switch.on() for _ in range(3)] == [False] * 3
        assert len(statements) == SWITCH_READ_STATEMENTS, statements
        statements.clear()
        snapshot.CACHE.clear()
        place = FeaturePlace.of(
            world.tenant,
            "discord",
            ROOM,
            None,
            agent_id=AGENT,
            backend=MANAGED_AGENTS.provider,
        )
        await snapshot.resolve_features(
            db_session_factory, None, place, keys=("unattended_time_limit",)
        )
        base = list(statements)
        statements.clear()
        snapshot.CACHE.clear()
        _, run_switch = await headless_runner.unattended_limits(
            db_session_factory,
            None,
            tenant_id=world.tenant,
            agent_id=AGENT,
            platform="discord",
            channel_id=ROOM,
            thread_id=None,
        )
        assert statements == base, "the switch rides on the limit's own read"
        assert await run_switch.on() is False and statements == base
    finally:
        event.remove(connection, "before_cursor_execute", count)


#: Every place product code resolves the `spaces` switch itself (`Switch.read`), because it
#: holds no feature snapshot: the path, and the one unit it is read once for. At Off each
#: costs `SWITCH_READ_STATEMENTS` once per unit (one more, the workspace's platform, where
#: the read names none), never once per rule read. Every other path takes the switch from
#: the snapshot it already holds (`Switch.of`) and adds no statement.
SWITCH_READS: dict[tuple[str, str], str] = {
    ("adapters/cli/daimon/adapters/cli/commands/sessions.py", "sessions_create"): (
        "an operator's session"
    ),
    ("adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py",
     "IdentityMiddleware._request_switch"): "an MCP request",
    ("adapters/mcp/daimon/adapters/mcp/middleware/mcp_identity.py",
     "IdentityMiddleware._switch_for_context"): (
        "an identity dispatched with no fastmcp context (a served request has one, and reads "
        "the request's switch)"
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/_call_place.py", "switch_for"): (
        "an MCP identity built outside a request (none in a served request)"
    ),
    ("adapters/mcp/daimon/adapters/mcp/watch_polling.py", "authorize_source"): "a watch poll",
    ("adapters/mcp/daimon/adapters/mcp/connector_relay.py", "ConnectorRelay.handle"): (
        "a relayed connector call (its key and its rules)"
    ),
    ("adapters/mcp/daimon/adapters/mcp/identity_relay.py", "build_identity_relay_route.handler"): (
        "a call relayed to a signed-identity server, read only where it signs a room"
    ),
    ("adapters/mcp/daimon/adapters/mcp/watch_polling.py", "run_poll"): (
        "a watch poll run (its rules, its key and its recheck); `authorize_source` reads its own "
        "only when called without one"
    ),
    ("adapters/mcp/daimon/adapters/mcp/tools/watches.py", "check_edited_mcp_arguments"): (
        "the check of a watch's edited arguments (its access and its key)"
    ),
    ("core/daimon/core/here_card.py", "load_here_card"): "a here card",
    ("core/daimon/core/agent_details.py", "load_agent_details"): (
        "an agent's details on a setup panel (a here card hands in its own)"
    ),
    ("core/daimon/core/credential_submit.py", "_switch"): (
        "a key form's opening, or its submission (read once for the submission, `form_keys`)"
    ),
    ("core/daimon/core/agent_keys.py", "_by_place"): (
        "an agent page's key list, where a key can go, or one key change"
    ),
    ("core/daimon/core/agent_view.py", "_listed_tools"): "an agent page's tool lists",
    ("core/daimon/core/agent_view.py", "load_agent_facts"): "the agents list, once for all",
    ("core/daimon/core/rule_settings.py", "rules_switch"): (
        "a rule settings page, editor or card press that holds no switch (read once, when asked)"
    ),
    ("core/daimon/core/agent_lifecycle.py", "strip_credentialed_mcp_servers"): (
        "a fork or a conversion of one agent"
    ),
    ("core/daimon/core/workflows/catalog.py", "live_listing"): "a workflow's live tool listing",
    ("adapters/cli/daimon/adapters/cli/run/command.py", "_run_with_defaults"): "a CLI run",
    ("core/daimon/core/long_jobs_ma.py", "ManagedLongJobPort.drive"): "a long job's drive",
    ("core/daimon/core/headless_runner.py", "run_turn_impl"): (
        "a headless run handed its deadline (with none, the time-limit read carries it)"
    ),
    ("core/daimon/core/workflows/service.py", "_catalog"): "a workflow catalogue",
    ("core/daimon/core/workflows/tool_client.py", "McpToolClient.call"): (
        "a workflow step's tool call (its rules and its key)"
    ),
    ("core/daimon/core/workflows/tool_client.py", "McpPollClient._credential"): (
        "a workflow poll's key"
    ),
    ("core/daimon/core/workspace_transfer.py", "transfer_workspace"): (
        "a workspace move called directly (the move a turn starts hands in its turn's switch)"
    ),
}  # fmt: skip


def _switch_reads(path: Path) -> list[tuple[str, bool]]:
    """Each `Switch.read(...)` in `path`: its enclosing function, and whether it sits in a
    loop or comprehension inside that function (read per item, not once)."""
    found: list[tuple[str, bool]] = []

    def walk(node: ast.AST, where: list[str], looped: bool) -> None:
        for child in ast.iter_child_nodes(node):
            if isinstance(child, ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef):
                walk(child, [*where, child.name], False)
                continue
            if (
                isinstance(child, ast.Call)
                and isinstance(child.func, ast.Attribute)
                and child.func.attr == "read"
                and (
                    (isinstance(child.func.value, ast.Name) and child.func.value.id == "Switch")
                    or (
                        isinstance(child.func.value, ast.Attribute)
                        and child.func.value.attr == "Switch"
                    )
                )
            ):
                found.append((".".join(where), looped))
            loop = ast.For | ast.AsyncFor | ast.While | ast.comprehension
            walk(child, where, looped or isinstance(child, loop))

    walk(ast.parse(path.read_text()), [], False)
    return found


def test_a_path_with_no_snapshot_reads_the_switch_once_per_request_or_job() -> None:
    """Each `Switch.read` is listed with its path and unit, once per function, never in a
    loop; `Switch.read` itself resolves at most once (the test above counts it)."""
    sites: Counter[tuple[str, str]] = Counter()
    for path in _product_files():
        if "Switch" not in path.read_text() or path.name == "space_reads.py":
            continue
        for where, looped in _switch_reads(path):
            site = (str(path.relative_to(ROOT)), where)
            assert not looped, f"read the switch once, outside the loop: {site}"
            sites[site] += 1
    assert set(sites) == set(SWITCH_READS), "list each Switch.read with its path and unit"
    assert all(n == 1 for n in sites.values()), sites


def test_outside_the_seam_a_branch_on_the_switch_asks_whether_it_is_off() -> None:
    """A switch with no value is neither On nor Off. Code outside the seam that picks a rule
    read by the switch asks `state()`, so the seam decides what no value reads (the stricter
    of the agent's and any Space's). `on()` is the seam's own: a key read opens nothing on a
    switch with no value."""
    found: list[str] = []
    for path in _product_files():
        text = path.read_text()
        if path.name == "space_reads.py" or ".on()" not in text:
            continue
        found.extend(
            f"{path.relative_to(ROOT)}:{node.lineno}"
            for node in ast.walk(ast.parse(text))
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "on"
            and not node.args
            and not node.keywords
        )
    assert found == [], "branch on `await switch.state()`, not `on()`"


async def test_a_switch_that_cannot_be_read_holds_at_least_the_agent_s_rules_and_logs_once(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A request with no snapshot reads the switch once; when that fails, the driver's
    lookup, the pause list and the backstop hold every rule the agent's own rows hold (and
    any stricter one a Space holds), and it is logged once."""
    world = await _world(db_session)
    await _store_switch(db_session, world.tenant, ON)
    from daimon.core.features import snapshot

    async def broken(*_: object, **__: object) -> FeatureSnapshot:
        raise RuntimeError("the feature read failed")

    monkeypatch.setattr(snapshot, "resolve_features", broken)
    switch = space_reads.Switch.read(
        db_session_factory, None, tenant_id=world.tenant, platform="discord"
    )
    with structlog.testing.capture_logs() as logs:
        lookup = agent_rule_lookup(
            db_session_factory,
            tenant_id=world.tenant,
            agent_id=AGENT,
            server_urls={DAIMON_SERVER_NAME: DAIMON},
            switch=switch,
            place=_never,
        )
        found = await lookup(
            ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="get_session")
        )
        tools = await daimon_rule_tools_for(
            db_session_factory,
            ToolSafetyPolicy(enabled=True, agent_rules=True),
            tenant_id=world.tenant,
            agent_id=AGENT,
            switch=switch,
        )
        denied = await space_reads.own_tool_denies(
            db_session_factory,
            **world.backstop(),
            wildcard_key=WILDCARD,
            switch=switch,
            place=_never,
        )
    assert found is not None and found.rule == "deny"
    assert "get_session" in tools
    assert f"{DAIMON_SERVER_NAME}/get_session" in denied
    failed = [e for e in logs if e["event"] == "space_reads.switch_read_failed"]
    assert len(failed) == 1


# ---- A switch that cannot be read ---------------------------------------------------------------

#: Rules another agent's rows hold, kept in the workspace's own Space: restrictions written
#: for the workspace that the agent's own rows do not hold.
SPACE_ONLY = (
    (f"{DAIMON_SERVER_NAME}/list_skills", DAIMON, None, "deny"),
    (f"{DAIMON_SERVER_NAME}/list_watches", DAIMON, OTHER_ROOM, "ask"),
    ("linear/delete_issue", LINEAR, None, "deny"),
)
_RANK = {None: -1, "allow": 0, "ask": 1, "deny": 2}
#: Every switch with no value (`Switch.unknown`), by how a path comes to hold one.
UNKNOWN_SWITCHES = ("failed read", "no snapshot", "a snapshot without the switch")


def _no_value(
    kind: str,
    sessions: async_sessionmaker[AsyncSession],
    tenant: uuid.UUID,
    monkeypatch: pytest.MonkeyPatch,
) -> space_reads.Switch:
    if kind == "no snapshot":
        return space_reads.Switch.of(None)
    if kind == "a snapshot without the switch":
        return space_reads.Switch.of(FeatureSnapshot(FeaturePlace(tenant, "discord"), 0, {}))
    from daimon.core.features import snapshot

    async def failing(*_: object, **__: object) -> FeatureSnapshot:
        raise OSError("the database is away")

    monkeypatch.setattr(snapshot, "resolve_features", failing)
    return space_reads.Switch.read(sessions, None, tenant_id=tenant, platform="discord")


def _anywhere(key: str, url: str, rows: tuple[tuple[str, str, str | None, str], ...]) -> int:
    """The strictest restriction `rows` hold for the tool anywhere, as a rank: an ask or a
    deny, a wildcard only by its deny for a whole Space; -1 for none."""
    return max(
        (
            _RANK[rule]
            for k, u, room, rule in rows
            if k == key
            and u == url
            and rule != "allow"
            and (k != WILDCARD or (rule == "deny" and room is None))
        ),
        default=-1,
    )


async def _seams(
    sessions: async_sessionmaker[AsyncSession], world: _World, switch: space_reads.Switch
) -> tuple[list[ResolvedAgentToolRule | None], frozenset[str], space_reads.Denials, list[bool]]:
    """Every seam's answer for the same calls: each lookup in a room and with none, the
    pause list, the backstop's denies and whether the host call gate holds each tool."""
    async with sessions() as session:
        read = await space_reads.rule_reader(
            sessions, session, tenant_id=world.tenant, agent_id=AGENT, switch=switch,
            place=_never,
        )  # fmt: skip
        lookups = [
            await read(key, url, room)
            for key, url, *_ in (*RULES, *SPACE_ONLY)
            for room in (ROOM, None)
        ]
        pause = await space_reads.rule_tools(
            session, tenant_id=world.tenant, agent_id=AGENT, switch=switch
        )
    denied = await space_reads.own_tool_denies(
        sessions, **world.backstop(DAIMON_KEYS), wildcard_key=WILDCARD, switch=switch,
        place=_never,
    )  # fmt: skip
    gated = [
        await space_reads.own_tool_gated(
            sessions, **world.backstop([key]), switch=switch, place=_never
        )
        for key in DAIMON_KEYS
    ]
    return lookups, pause, denied, gated


#: The daimon tools of `RULES` and `SPACE_ONLY`, the wildcard included.
DAIMON_KEYS = list(
    dict.fromkeys(k for k, *_ in (*RULES, *SPACE_ONLY) if k.startswith(f"{DAIMON_SERVER_NAME}/"))
)


@pytest.mark.parametrize("kind", UNKNOWN_SWITCHES)
async def test_a_switch_with_no_value_holds_the_stricter_of_the_agent_s_rules_and_any_space_s(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
) -> None:
    """Each seam with a switch Daimon has no value for reads the agent's own rules, today's
    answer, unless a Space holds a stricter restriction anywhere: a deny or ask kept only in
    a Space, for another agent or room, holds, marked as read for that reason
    (`SwitchUnreadRule`). A rule the agent holds is never loosened. The switch is never read
    again. The final decisions: `test_a_switch_with_no_value_never_decides_...`."""
    world = await _world(db_session)
    space = workspace_space_id(world.tenant)
    for key, url, room, rule in SPACE_ONLY:
        row = _rule_row(world.tenant, space, key, url, room, rule)
        row.agent_id, row.agent_name = "agent-other", "other"
        db_session.add(row)
    await db_session.flush()

    today = await _seams(db_session_factory, world, _switch_of(OFF))
    switch = _no_value(kind, db_session_factory, world.tenant, monkeypatch)
    held = await _seams(db_session_factory, world, switch)

    every = (*RULES, *SPACE_ONLY)
    calls = [(key, url) for key, url, *_ in every for _room in (ROOM, None)]
    for (key, url), was, now in zip(calls, today[0], held[0], strict=True):
        anywhere = _anywhere(key, url, every)
        rank = max(_RANK[was and was.rule], anywhere)
        assert _RANK[now and now.rule] == rank, (key, url, was, now)
        # Where a Space's restriction is the stricter one, it is marked as such.
        stricter = anywhere > _RANK[was and was.rule]
        assert isinstance(now, space_reads.SwitchUnreadRule) == stricter, (key, was, now)
        assert not isinstance(now, space_reads.PlacelessRule), "the place is not the cause"
        if not stricter:
            assert now == was, (key, "the agent's own rule, as today")
    space_only = agent_tool_rules.daimon_rule_names((k, r, room) for k, _, room, r in SPACE_ONLY)
    assert {"list_skills", "list_watches"} <= space_only and not space_only & today[1]
    assert held[1] == today[1] | space_only
    assert set(held[2]) == {*today[2], f"{DAIMON_SERVER_NAME}/list_skills"}
    assert not held[2].placeless
    assert held[2].switch_unread == {f"{DAIMON_SERVER_NAME}/list_skills"}, (
        "the agent's own as today"
    )
    assert held[3] == [
        was or _anywhere(key, DAIMON, every) >= _RANK["ask"]
        for key, was in zip(DAIMON_KEYS, today[3], strict=True)
    ]
    assert held[3] != today[3]
    only = await space_reads.own_tool_denies(
        db_session_factory, **world.backstop([f"{DAIMON_SERVER_NAME}/list_skills"]),
        wildcard_key=WILDCARD, switch=switch, place=_never,
    )  # fmt: skip
    unread = f"{DAIMON_SERVER_NAME}/list_skills"
    assert (list(only), set(only.switch_unread), only.placeless) == ([unread], {unread}, False)
    assert await switch.state() == "unreadable"


#: Final decisions, loosest first.
_OUTCOME = {"allow": 0, "ask": 1, "deny": 2}


async def test_a_switch_with_no_value_never_decides_a_call_more_permissively_than_today(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """The final decision (`decide_tool_call`), not the rule. For each agent rule (none,
    allow, ask, deny) crossed with each rule only another agent's Space holds (allow, ask,
    deny), on another server's tool and on one of Daimon's own, in chat and in an
    unattended run: a switch with no value decides no more permissively than today's read
    by agent, nor than the Space's rule alone where that rule restricts. A Space's allow
    changes nothing: with no agent rule, the normal policy still asks in chat and refuses an
    unattended write."""
    tenant = await make_tenant(db_session)
    space = workspace_space_id(tenant.id)
    db_session.add(Space(id=space, tenant_id=tenant.id, kind="workspace", label="workspace"))
    await db_session.flush()
    combos = [
        (server, url, f"tool_{own or 'none'}_{held}", own, held)
        for server, url in (("linear", LINEAR), (DAIMON_SERVER_NAME, DAIMON))
        for own in (None, "allow", "ask", "deny")
        for held in ("allow", "ask", "deny")
    ]
    for server, url, name, own, held in combos:
        if own is not None:  # the agent's own row, kept in no Space: read by agent below On
            mine = _rule_row(tenant.id, space, f"{server}/{name}", url, None, own)
            mine.space_id = None
            db_session.add(mine)
        other = _rule_row(tenant.id, space, f"{server}/{name}", url, None, held)
        other.agent_id, other.agent_name, other.scope = "agent-other", "other", "chat_and_routines"
        db_session.add(other)
    await db_session.flush()
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)

    async def rules(switch: space_reads.Switch) -> list[ResolvedAgentToolRule | None]:
        async with db_session_factory() as session:
            read = await space_reads.rule_reader(
                db_session_factory, session, tenant_id=tenant.id, agent_id=AGENT,
                switch=switch, place=_never,
            )  # fmt: skip
            return [await read(f"{server}/{name}", url, None) for server, url, name, *_ in combos]

    def decided(server: str, name: str, rule: ResolvedAgentToolRule | None, chat: bool) -> str:
        call = ToolCall(tool_use_id="t", server_name=server, tool_name=name)
        return decide_tool_call(
            policy, call, attended=chat, trusted_servers=frozenset({DAIMON_SERVER_NAME}),
            agent_rule=rule,
        ).outcome  # fmt: skip

    today = await rules(_switch_of(OFF))
    unread = await rules(space_reads.Switch.of(None))
    for (server, _url, name, own, held), was, now in zip(combos, today, unread, strict=True):
        alone = ResolvedAgentToolRule(rule=held, scope="chat_and_routines")
        for chat in (True, False):
            before, after = decided(server, name, was, chat), decided(server, name, now, chat)
            case = (server, own, held, "chat" if chat else "unattended", before, after)
            assert _OUTCOME[after] >= _OUTCOME[before], case
            if held == "allow":
                assert after == before, case
            else:
                assert _OUTCOME[after] >= _OUTCOME[decided(server, name, alone, chat)], case
    # The loosening the fallback must never make: no agent rule, a Space's allow, a write.
    loose = combos.index(("linear", LINEAR, "tool_none_allow", None, "allow"))
    assert unread[loose] is None
    assert [decided("linear", "tool_none_allow", unread[loose], c) for c in (True, False)] == [
        "ask",
        "deny",
    ]


async def test_an_off_workspace_with_space_restrictions_reads_today_unless_its_switch_has_no_value(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A workspace stored Off whose Space holds restrictions prepared before Spaces is On:
    with no stored value, a cold cache and a stored Off, the switch reads Off (the
    registry's default) and every seam answers as today. A snapshot without the switch
    holds no value, so the Space's restrictions take part though the stored value is Off."""
    from daimon.core.features import snapshot

    world = await _world(db_session)
    space = workspace_space_id(world.tenant)
    for key, url, room, rule in SPACE_ONLY:
        row = _rule_row(world.tenant, space, key, url, room, rule)
        row.agent_id, row.agent_name = "agent-other", "other"
        db_session.add(row)
    await db_session.flush()

    def read() -> space_reads.Switch:
        snapshot.CACHE.clear()  # cold: the next read goes to the database
        return space_reads.Switch.read(
            db_session_factory, None, tenant_id=world.tenant, platform="discord"
        )

    today = await _seams(db_session_factory, world, _switch_of(OFF))
    assert await read().state() == "off", "no stored value: the registry's default"
    await _store_switch(db_session, world.tenant, OFF)
    stored = read()
    assert await stored.state() == "off"
    assert await _seams(db_session_factory, world, stored) == today
    unread = space_reads.Switch.of(FeatureSnapshot(FeaturePlace(world.tenant, "discord"), 0, {}))
    held = await _seams(db_session_factory, world, unread)
    assert await unread.state() == "unreadable"
    skills = f"{DAIMON_SERVER_NAME}/list_skills"
    assert skills not in today[2] and skills in held[2] and skills in held[2].switch_unread
    assert "list_skills" in held[1] - today[1]


#: Statements a seam adds, with a switch that has no value: one read of every Space's rules
#: (`space_access.workspace_rules`), the same a call with no place makes On: the Spaces,
#: their rooms, the access policy and the rules. The policy read may add the audience
#: mode's feature row once a session; it is not counted.
NO_VALUE_STATEMENTS = 4


async def test_a_switch_with_no_value_and_no_space_rule_rows_reads_exactly_today(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A workspace whose rule rows are kept in no Space (not prepared for Spaces) gets
    today's answer from every seam, for `NO_VALUE_STATEMENTS` more statements a seam: one
    read of the Spaces' rules for all of a seam's lookups. The host call gate pays it only
    where the agent's own rows do not already hold the tool."""
    tenant = await make_tenant(db_session)
    world = _World(tenant.id, (await make_account(db_session, tenant=tenant)).id)
    for rule in RULES:
        row = _rule_row(tenant.id, workspace_space_id(tenant.id), *rule)
        row.space_id = None
        db_session.add(row)
    await db_session.flush()
    switch = space_reads.Switch.of(None)
    statements: list[str] = []

    def count(*args: Any) -> None:
        if "feature_values" not in str(args[2]):
            statements.append(str(args[2]))

    async def measured(switch: space_reads.Switch) -> tuple[object, list[int]]:
        counts: list[int] = []
        async with db_session_factory() as session:
            statements.clear()
            read = await space_reads.rule_reader(
                db_session_factory, session, tenant_id=world.tenant, agent_id=AGENT,
                switch=switch, place=_never,
            )  # fmt: skip
            lookups = [await read(k, u, room) for k, u, *_ in RULES for room in (ROOM, None)]
            counts.append(len(statements))
            statements.clear()
            pause = await space_reads.rule_tools(
                session, tenant_id=world.tenant, agent_id=AGENT, switch=switch
            )
            counts.append(len(statements))
        statements.clear()
        denied = await space_reads.own_tool_denies(
            db_session_factory, **world.backstop(DAIMON_KEYS), wildcard_key=WILDCARD,
            switch=switch, place=_never,
        )  # fmt: skip
        counts.append(len(statements))
        statements.clear()
        unheld = f"{DAIMON_SERVER_NAME}/list_skills"
        gated = await space_reads.own_tool_gated(
            db_session_factory, **world.backstop([unheld]), switch=switch, place=_never
        )
        counts.append(len(statements))
        return (lookups, pause, list(denied), denied.placeless, gated), counts

    connection = cast("Any", db_session.bind).sync_connection
    event.listen(connection, "before_cursor_execute", count)
    try:
        today, off = await measured(_switch_of(OFF))
        held, unknown = await measured(switch)
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert held == today
    assert [n - o for n, o in zip(unknown, off, strict=True)] == [NO_VALUE_STATEMENTS] * 4

    # On, a call Daimon cannot place reads the same, and nothing else, for all its lookups.
    event.listen(connection, "before_cursor_execute", count)
    try:
        statements.clear()
        async with db_session_factory() as session:
            read = await space_reads.rule_reader(
                db_session_factory, session, tenant_id=world.tenant, agent_id=AGENT,
                switch=_switch_of(ON), place=space_reads.nowhere(world.tenant, "a test"),
            )  # fmt: skip
            for k, u, *_ in RULES:
                await read(k, u, ROOM)
    finally:
        event.remove(connection, "before_cursor_execute", count)
    assert len(statements) == NO_VALUE_STATEMENTS, statements


async def test_a_switch_with_no_value_whose_rules_cannot_be_read_fails_as_today(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The second read failing is not swallowed: each seam raises the database's error, as
    a failed read by agent does today, so each path shows what it shows for that."""
    world = await _world(db_session)

    async def broken(*_: object, **__: object) -> Any:
        raise OSError("the database is away")

    switch = space_reads.Switch.of(None)
    monkeypatch.setattr(space_access, "workspace_rules", broken)
    async with db_session_factory() as session:
        with pytest.raises(OSError):
            await space_reads.rule_reader(
                db_session_factory, session, tenant_id=world.tenant, agent_id=AGENT,
                switch=switch, place=_never,
            )  # fmt: skip
        with pytest.raises(OSError):
            await space_reads.rule_tools(
                session, tenant_id=world.tenant, agent_id=AGENT, switch=switch
            )
    with pytest.raises(OSError):
        await space_reads.own_tool_denies(
            db_session_factory, **world.backstop(), wildcard_key=WILDCARD, switch=switch,
            place=_never,
        )  # fmt: skip
    with pytest.raises(OSError):
        await space_reads.own_tool_gated(
            db_session_factory, **world.backstop([f"{DAIMON_SERVER_NAME}/list_skills"]),
            switch=switch, place=_never,
        )  # fmt: skip


# ---- Stage A on an open workspace ---------------------------------------------------------------


async def test_the_read_by_agent_and_the_read_by_place_agree_on_the_same_rows(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stage A on an open workspace: the agent's rules, kept in the workspace's own Space,
    read the same by agent and by place, in a room and in a DM."""
    world = await _world(db_session)
    _open_workspace(monkeypatch)

    async def reads(switch: str) -> tuple[object, ...]:
        found: list[object] = []
        async with db_session_factory() as session:
            for room, call in _places(world).items():
                read = await space_reads.rule_reader(
                    db_session_factory,
                    session,
                    tenant_id=world.tenant,
                    agent_id=AGENT,
                    switch=_switch_of(switch),
                    place=space_reads.at(call),
                )
                for key, url in LOOKUPS:
                    # Every caller reads the wildcard with no room: it is workspace-wide.
                    found.append(await read(key, url, None if key == WILDCARD else room))
                    found.append(await read(key, url, None))
            found.append(
                await space_reads.rule_tools(
                    session, tenant_id=world.tenant, agent_id=AGENT, switch=_switch_of(switch)
                )
            )
        for call in _places(world).values():
            denied = await space_reads.own_tool_denies(
                db_session_factory,
                **world.backstop(),
                wildcard_key=WILDCARD,
                switch=_switch_of(switch),
                place=space_reads.at(call),
            )
            found.append(sorted(denied))  # the order is the rows' order Off
            found.append(
                await space_reads.own_tool_gated(
                    db_session_factory,
                    **world.backstop(tool_keys=[f"{DAIMON_SERVER_NAME}/list_agents"]),
                    switch=_switch_of(switch),
                    place=space_reads.at(call),
                )
            )
        return tuple(found)

    by_agent = await reads(OFF)
    await _store_switch(db_session, world.tenant, ON)
    assert await reads(ON) == by_agent
    assert any(by_agent), "the comparison read some rules"


# ---- A turn admitted below On -------------------------------------------------------------------


async def test_a_turn_admitted_below_on_keeps_its_read_and_the_backstop_reads_the_place(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The switch goes On while a turn runs. The turn's lookup reads by agent, as its pause
    list was read when it was admitted, so the two agree. Each call on Daimon's own server
    also meets the backstop, which reads its request's own switch: a deny the place holds
    (here another agent's, kept in the workspace's Space) refuses the running turn's call."""
    world = await _world(db_session)
    _open_workspace(monkeypatch)
    space = workspace_space_id(world.tenant)
    other = _rule_row(
        world.tenant, space, f"{DAIMON_SERVER_NAME}/list_routines", DAIMON, None, "deny"
    )
    other.agent_id = "agent-other"
    db_session.add(other)
    await db_session.flush()
    admitted = _switch_of(OFF)
    policy = ToolSafetyPolicy(enabled=True, agent_rules=True)
    paused = await daimon_rule_tools_for(
        db_session_factory, policy, tenant_id=world.tenant, agent_id=AGENT, switch=admitted
    )
    await _store_switch(db_session, world.tenant, ON)
    lookup = agent_rule_lookup(
        db_session_factory,
        tenant_id=world.tenant,
        agent_id=AGENT,
        server_urls={DAIMON_SERVER_NAME: DAIMON},
        switch=admitted,
        place=_never,
        channel_id=ROOM,
    )
    call = ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="list_routines")
    assert "list_routines" not in paused
    assert await lookup(call) is None, "the turn reads as it was admitted"
    request = space_reads.Switch.read(
        db_session_factory, None, tenant_id=world.tenant, platform="discord"
    )
    denied = await space_reads.own_tool_denies(
        db_session_factory,
        **world.backstop(tool_keys=[f"{DAIMON_SERVER_NAME}/list_routines"]),
        wildcard_key=WILDCARD,
        switch=request,
        place=space_reads.at(_places(world)[ROOM]),
    )
    assert denied == [f"{DAIMON_SERVER_NAME}/list_routines"]
    assert await daimon_rule_tools_for(
        db_session_factory,
        policy,
        tenant_id=world.tenant,
        agent_id=AGENT,
        switch=_switch_of(ON),
    ) >= {"list_routines"}, "the next turn pauses on it"


# ---- Through a named Space decided from stored facts --------------------------------------------

GUILD = "740000000000000001"
STAFF, CORE_ROLE, OPS_ROLE = "740000000000000002", "740000000000000003", "740000000000000004"
ANA_D, BEN_D, BOT, OWNER = (
    "750000000000000001",
    "750000000000000002",
    "750000000000000009",
    "750000000000000008",
)
CORE_ROOM, GENERAL, OPS_ROOM = "760000000000000001", "760000000000000002", "760000000000000003"
_VR = DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY
FACTS = RawFacts(
    GUILD,
    OWNER,
    {GUILD: 0, STAFF: _VR, CORE_ROLE: 0, OPS_ROLE: 0},
    (
        Channel(GENERAL, 0, name="general"),
        Channel(
            CORE_ROOM,
            0,
            name="core",
            overwrites=(Overwrite(ROLE, STAFF, 0, _VR), Overwrite(ROLE, CORE_ROLE, _VR, 0)),
        ),
        Channel(
            OPS_ROOM,
            0,
            name="ops",
            overwrites=(Overwrite(ROLE, STAFF, 0, _VR), Overwrite(ROLE, OPS_ROLE, _VR, 0)),
        ),
    ),
    (
        Member(ANA_D, (GUILD, STAFF, CORE_ROLE)),
        Member(BEN_D, (GUILD, STAFF, OPS_ROLE)),
        Member(BOT, (), is_bot=True),
    ),
)

RuleKind = str
#: (Space, room or None, tool, rule, kind): one deny and one ask of each kind.
NAMED_RULES: tuple[tuple[str, str | None, str, str, RuleKind], ...] = (
    ("core", None, "get_session", "deny", "named Space"),
    ("core", None, "list_agents", "ask", "named Space"),
    ("core", CORE_ROOM, "describe_agent", "deny", "room"),
    ("core", CORE_ROOM, "list_routines", "ask", "room"),
    ("workspace", None, "list_skills", "deny", "workspace"),
    ("workspace", None, "list_files", "ask", "workspace"),
    ("workspace", CORE_ROOM, "list_watches", "deny", "workspace room"),
    ("workspace", CORE_ROOM, "get_watch", "ask", "workspace room"),
)


@dataclass(frozen=True)
class _Named:
    sessions: async_sessionmaker[AsyncSession]
    tenant: uuid.UUID
    ana: uuid.UUID
    ben: uuid.UUID


@pytest_asyncio.fixture
async def named(db_committing_engine: AsyncEngine) -> AsyncIterator[_Named]:
    """A workspace that names one Space, `core`, pinned to `CORE_ROOM` and Ana's role, with
    fresh stored facts and the switch On. The facts are read in a transaction of their own,
    so this world commits, and is deleted after."""
    sessions = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sessions.begin() as s:
        tenant = await make_tenant(s)
        ana = await make_account(s, tenant=tenant)
        ben = await make_account(s, tenant=tenant)
        for external, account in ((ANA_D, ana), (BEN_D, ben)):
            await make_platform_principal(
                s, platform="discord", external_id=external, tenant=tenant, account=account
            )
        s.add(
            Space(
                id=workspace_space_id(tenant.id),
                tenant_id=tenant.id,
                kind="workspace",
                label="workspace",
            )
        )
        policy = from_yaml_spaces(
            {
                "core": {"member_roles": [CORE_ROLE], "rooms": [CORE_ROOM]},
                "ops": {"member_roles": [OPS_ROLE], "rooms": [OPS_ROOM]},
            }
        )
        await set_access_policy(
            s, tenant_id=tenant.id, policy=TenantAccessPolicy.model_validate(policy)
        )
        await put_named_spaces(
            s, tenant_id=tenant.id, rooms={"core": (CORE_ROOM,), "ops": (OPS_ROOM,)}
        )
        now = datetime.now(UTC)
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant.id, rooms={}, now=now, fresh_until=now + timedelta(hours=1)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant.id, facts=FACTS, generation=generation, now=now
        )
        await _store_switch(s, tenant.id, ON)
    yield _Named(sessions, tenant.id, ana.id, ben.id)
    async with sessions.begin() as s:
        await delete_tenant(s, tenant_id=tenant.id)


async def _named_rules(world: _Named, rows: tuple[tuple[str, str | None, str, str], ...]) -> None:
    spaces = {
        "core": named_space_id(world.tenant, "core"),
        "ops": named_space_id(world.tenant, "ops"),
        "workspace": workspace_space_id(world.tenant),
    }
    async with world.sessions.begin() as s:
        s.add_all(
            _rule_row(
                world.tenant, spaces[space], f"{DAIMON_SERVER_NAME}/{tool}", DAIMON, room, rule
            )
            for space, room, tool, rule in rows
        )


def _origin(world: _Named, *, dm: bool, ben: bool = False) -> Any:
    return SimpleNamespace(
        tenant_id=world.tenant,
        platform="discord",
        parent_channel_id="770000000000000001" if dm else CORE_ROOM,
        thread_id=f"dm:{BEN_D if ben else ANA_D}" if dm else CORE_ROOM,
        account_id=world.ben if ben else world.ana,
        public_thread=False,
        own_dm_reach=False,
        attended=True,
    )


def _watch(world: _Named, delivery: str) -> Any:
    return SimpleNamespace(
        tenant_id=world.tenant,
        platform="discord",
        delivery=delivery,
        parent_channel_id=f"root='{CORE_ROOM}'",
        thread_id=CORE_ROOM,
        owner_account_id=world.ana,
    )


def _long_job(world: _Named, *, dm: bool) -> Any:
    return SimpleNamespace(
        tenant_id=world.tenant,
        platform="discord",
        parent_channel_id="770000000000000001" if dm else CORE_ROOM,
        thread_id=f"dm:{ANA_D}" if dm else CORE_ROOM,
        owner_account_id=world.ana,
    )


def _step_place(
    world: _Named, room: str = CORE_ROOM, person: uuid.UUID | None = None
) -> space_reads.PlaceFor:
    """A headless workflow step, placed in the room its admission gave it, as `person`."""
    from daimon.core.headless_runner import _run_place  # pyright: ignore[reportPrivateUsage]
    from daimon.core.rule_views import RoutineOrigin

    origin = RoutineOrigin(room, None, frozenset(), "dm-stamp")
    return _run_place(
        world.sessions,
        world.tenant,
        routine_id=None,
        fire=None,
        platform="discord",
        held=None,
        step_origin=origin,
        person=person or world.ana,
    )


def _routine(world: _Named) -> Any:
    return SimpleNamespace(
        id=uuid.uuid4(),
        tenant_id=world.tenant,
        created_by_user_id=ANA_D,
        destination_kind="channel",
        destination_id=CORE_ROOM,
        channel_id=CORE_ROOM,
    )


#: Each kind of place a caller builds, as the builder makes it in the named world: the place,
#: and the room the caller's read names.
PLACES: dict[str, Callable[[_Named], tuple[space_reads.PlaceFor, str | None]]] = {
    "a chat room": lambda w: (space_reads.of_origin(_origin(w, dm=False), held=None), CORE_ROOM),
    "a DM": lambda w: (space_reads.of_origin(_origin(w, dm=True), held=None), None),
    "a routine's run": lambda w: (
        space_reads.at(of_routine(_routine(w), platform="discord", owner=w.ana)),
        CORE_ROOM,
    ),
    "a watch in its thread": lambda w: (space_reads.of_watch(_watch(w, "thread")), CORE_ROOM),
    "a watch in a DM": lambda w: (space_reads.of_watch(_watch(w, "dm")), None),
    "a run in a room": lambda w: (
        space_reads.run_in(w.sessions, w.tenant, room=CORE_ROOM, person=w.ana, platform="discord"),
        CORE_ROOM,
    ),
    "a run for nobody": lambda w: (
        space_reads.run_in(w.sessions, w.tenant, room=CORE_ROOM, person=None),
        CORE_ROOM,
    ),
    "a key bound to a room": lambda w: (
        space_reads.at(
            of_bound_key(w.tenant, platform="discord", person=w.ana, room=CORE_ROOM, held=None)
        ),
        CORE_ROOM,
    ),
    "a person's own client": lambda w: (space_reads.at(of_personal(w.tenant, person=w.ana)), None),
    "a workflow step in its room": lambda w: (_step_place(w), CORE_ROOM),
    "a long job in its room": lambda w: (
        space_reads.of_long_job(_long_job(w, dm=False)),
        CORE_ROOM,
    ),
    "a long job in a DM": lambda w: (space_reads.of_long_job(_long_job(w, dm=True)), None),
    "unknown in a room": lambda w: (space_reads.nowhere(w.tenant, "a test"), CORE_ROOM),
    "unknown with no room": lambda w: (space_reads.nowhere(w.tenant, "a test"), None),
}

_STRICTNESS = {None: 0, "allow": 0, "ask": 1, "deny": 2}


def _strictness(found: ResolvedAgentToolRule | None) -> int:
    return _STRICTNESS[None if found is None else found.rule]


async def _read(
    world: _Named, switch: str, place: space_reads.PlaceFor, tool: str, room: str | None
) -> ResolvedAgentToolRule | None:
    async with world.sessions() as session:
        read = await space_reads.rule_reader(
            world.sessions,
            session,
            tenant_id=world.tenant,
            agent_id=AGENT,
            switch=_switch_of(switch),
            place=place,
        )
        return await read(f"{DAIMON_SERVER_NAME}/{tool}", DAIMON, room)


@pytest.mark.parametrize("failing", [False, True], ids=["decided", "decision fails"])
async def test_no_restriction_the_read_by_agent_finds_is_lost_on(
    named: _Named, monkeypatch: pytest.MonkeyPatch, failing: bool
) -> None:
    """For each kind of place a caller builds: a deny and an ask on a room, on the named
    Space and on the workspace, found by agent today, still hold On, whether the place is
    known, unknown, or its Spaces decision fails. The workspace's own deny and ask hold in
    a named Space's room too."""
    await _named_rules(named, tuple(row[:4] for row in NAMED_RULES))
    if failing:

        async def fail(*_: object, **__: object) -> Audience:
            raise RuntimeError("the Spaces decision failed")

        monkeypatch.setattr(place_audience, "decide_place", fail)
    lost: dict[tuple[str, str], tuple[int, int]] = {}
    for name, build in PLACES.items():
        place, room = build(named)
        for _, _, tool, _, kind in NAMED_RULES:
            today = _strictness(await _read(named, OFF, place, tool, room))
            if today == 0:
                continue
            on = _strictness(await _read(named, ON, place, tool, room))
            if on < today:
                lost[(name, f"{kind}: {tool}")] = (today, on)
    assert not lost, lost


async def test_a_named_spaces_rules_hold_only_in_its_places(named: _Named) -> None:
    """The one restriction On lifts, by design: a rule kept in a named Space holds where
    that Space is in reach, not in a place it is not. Ben is a member of `ops`, not of
    `core`, so his DM reaches `ops` only, and `core`'s rules (which the read by agent finds
    for any place) do not hold there. The workspace's own rules still do. (A person in no
    Space reaches none: that place is not established, and keeps every rule.)"""
    await _named_rules(
        named, (("core", None, "get_session", "deny"), ("workspace", None, "list_files", "ask"))
    )
    bens_dm = space_reads.of_origin(_origin(named, dm=True, ben=True), held=None)
    assert _strictness(await _read(named, OFF, bens_dm, "get_session", None)) == 2
    assert await _read(named, ON, bens_dm, "get_session", None) is None
    found = await _read(named, ON, bens_dm, "list_files", None)
    assert found is not None and found.rule == "ask"
    access = await space_reads.access_at(named.sessions, bens_dm)
    assert not isinstance(access, space_reads.Unplaced), "a place Daimon can prove"


async def test_a_named_space_reads_as_by_agent_where_the_rules_are_kept_in_it(
    named: _Named,
) -> None:
    """Stage A through a named Space, decided from stored facts: the agent's rules kept in
    `core` read the same by agent and by place, in its room, in a member's DM, and for a
    routine that posts in its room."""
    rows = tuple(row[:4] for row in NAMED_RULES if row[0] == "core")
    await _named_rules(named, rows)
    for name in ("a chat room", "a DM", "a routine's run"):
        place, room = PLACES[name](named)
        for tool in (*(row[2] for row in rows), "list_skills"):
            by_agent = await _read(named, OFF, place, tool, room)
            by_place = await _read(named, ON, place, tool, room)
            assert by_place == by_agent, (name, tool)
    access = await space_reads.access_at(named.sessions, PLACES["a chat room"](named)[0])
    assert not isinstance(access, space_reads.Unplaced)
    assert access.place.standing is not None and access.place.standing.spaces == ("core",)


async def test_the_workspace_wildcard_deny_holds_in_a_named_space_room(named: _Named) -> None:
    """A deny on `daimon-mcp/*` set for the workspace holds in `core`'s room, for the turn's
    lookup and for the server's backstop, though the room reaches only `core`."""
    await _named_rules(named, (("workspace", None, "*", "deny"),))
    place, room = PLACES["a chat room"](named)
    lookup = agent_rule_lookup(
        named.sessions,
        tenant_id=named.tenant,
        agent_id=AGENT,
        server_urls={DAIMON_SERVER_NAME: DAIMON},
        also_urls={DAIMON_SERVER_NAME: DAIMON},
        switch=_switch_of(ON),
        place=place,
        channel_id=room,
    )
    found = await lookup(
        ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="get_session")
    )
    assert found is not None and found.rule == "deny"
    denied = await space_reads.own_tool_denies(
        named.sessions,
        tenant_id=named.tenant,
        chat_agent_id=derive_agent_uuid(tenant_id=named.tenant, ma_agent_id=AGENT),
        public_url=DAIMON,
        tool_keys=[f"{DAIMON_SERVER_NAME}/get_session", WILDCARD],
        wildcard_key=WILDCARD,
        switch=_switch_of(ON),
        place=place,
    )
    assert denied == [WILDCARD]


async def test_the_lookup_the_backstop_and_the_pause_list_read_the_workspaces_rules(
    named: _Named,
) -> None:
    """In `core`'s room the workspace's own deny and ask hold for all three reads: the turn's
    lookup, the server's backstop, and the pause list a session asks on."""
    await _named_rules(
        named,
        (("workspace", None, "list_skills", "deny"), ("workspace", None, "list_files", "ask")),
    )
    place, room = PLACES["a chat room"](named)
    lookup = agent_rule_lookup(
        named.sessions,
        tenant_id=named.tenant,
        agent_id=AGENT,
        server_urls={DAIMON_SERVER_NAME: DAIMON},
        switch=_switch_of(ON),
        place=place,
        channel_id=room,
    )
    found = {
        tool: await lookup(
            ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name=tool)
        )
        for tool in ("list_skills", "list_files")
    }
    assert {tool: rule.rule if rule else None for tool, rule in found.items()} == {
        "list_skills": "deny",
        "list_files": "ask",
    }
    backstop: dict[str, Any] = {
        "tenant_id": named.tenant,
        "chat_agent_id": derive_agent_uuid(tenant_id=named.tenant, ma_agent_id=AGENT),
        "public_url": DAIMON,
        "switch": _switch_of(ON),
        "place": place,
    }
    keys = [f"{DAIMON_SERVER_NAME}/list_skills", f"{DAIMON_SERVER_NAME}/list_files"]
    denied = await space_reads.own_tool_denies(
        named.sessions, **backstop, tool_keys=keys, wildcard_key=WILDCARD
    )
    assert denied == [f"{DAIMON_SERVER_NAME}/list_skills"]
    assert await space_reads.own_tool_gated(
        named.sessions, **backstop, tool_keys=[f"{DAIMON_SERVER_NAME}/list_files"]
    )
    paused = await daimon_rule_tools_for(
        named.sessions,
        ToolSafetyPolicy(enabled=True, agent_rules=True),
        tenant_id=named.tenant,
        agent_id=AGENT,
        switch=_switch_of(ON),
    )
    assert {"list_skills", "list_files"} <= paused


async def test_each_workflow_step_meets_its_own_places_rules_not_another_spaces(
    named: _Named,
) -> None:
    """Two Spaces with conflicting rules: a step in `core`'s room meets `core`'s deny, a
    step in `ops`'s room meets `ops`'s, and both meet the workspace's ask, whether the step
    runs headless (`headless_runner._run_place`) or calls a tool directly (`workflow_home`,
    as `workflows.tool_client` builds it)."""
    await _named_rules(
        named,
        (
            ("core", None, "get_session", "deny"),
            ("ops", None, "list_skills", "deny"),
            ("workspace", None, "list_files", "ask"),
        ),
    )
    steps = {
        (way, room): place
        for room, person in ((CORE_ROOM, named.ana), (OPS_ROOM, named.ben))
        for way, place in (
            ("headless", _step_place(named, room, person)),
            (
                "direct",
                space_reads.workflow_home(named.sessions, named.tenant, room=room, person=person),
            ),
        )
    }
    found: dict[tuple[str, str, str], str | None] = {}
    for (way, room), place in steps.items():
        for tool in ("get_session", "list_skills", "list_files"):
            rule = await _read(named, ON, place, tool, room)
            found[(way, room, tool)] = rule.rule if rule else None
    for way in ("headless", "direct"):
        assert found[(way, CORE_ROOM, "get_session")] == "deny", way
        assert found[(way, CORE_ROOM, "list_skills")] is None, f"{way}: not ops's rule"
        assert found[(way, OPS_ROOM, "list_skills")] == "deny", way
        assert found[(way, OPS_ROOM, "get_session")] is None, f"{way}: not core's rule"
        assert (
            found[(way, CORE_ROOM, "list_files")] == found[(way, OPS_ROOM, "list_files")] == "ask"
        )
    for place in steps.values():
        access = await space_reads.access_at(named.sessions, place)
        assert not isinstance(access, space_reads.Unplaced), "each step's place is established"


async def test_a_refusal_by_a_rule_read_with_no_place_says_so_and_what_to_do(
    named: _Named,
) -> None:
    """A deny a call meets because Daimon couldn't place it comes back marked
    (`PlacelessRule`), and its refusal tells the person what happened and what resolves it;
    a placed call's refusal names the agent's own rule, as before. One a Space's restriction
    holds because the switch had no value (`SwitchUnreadRule`) says that instead."""
    from daimon.core.tool_safety import ToolVerdict
    from daimon.core.turn.approvals import refusal_message

    await _named_rules(named, (("core", None, "get_session", "deny"),))
    placeless = await _read(
        named, ON, space_reads.nowhere(named.tenant, "a test"), "get_session", None
    )
    placed = await _read(named, ON, PLACES["a chat room"](named)[0], "get_session", CORE_ROOM)
    assert isinstance(placeless, space_reads.PlacelessRule) and placeless.rule == "deny"
    assert placed is not None and not isinstance(placed, space_reads.PlacelessRule)
    call = ToolCall(tool_use_id="t", server_name=DAIMON_SERVER_NAME, tool_name="get_session")
    deny = ToolVerdict(outcome="deny", effect="read", reason="agent_rule_deny")
    told = refusal_message(call, deny, placeless)
    assert "couldn't tell where this request came from" in told
    assert "ask again in the channel" in told and "ask an admin" in told
    assert "this agent's tool rule" in refusal_message(call, deny, placed)
    ask = ToolVerdict(outcome="deny", effect="write", reason="agent_rule_ask")
    asked = refusal_message(call, ask, space_reads.PlacelessRule(rule="ask"))
    assert "needs a person to approve it" in asked and "ask an admin" in asked
    # A Space's restriction read because the switch had no value: its own cause and step.
    for verdict, rule in ((deny, "deny"), (ask, "ask")):
        unread = refusal_message(call, verdict, space_reads.SwitchUnreadRule(rule=rule))
        assert SWITCH_UNREAD_WHAT in unread and SWITCH_UNREAD_STEP in unread, unread
        assert "where this request came from" not in unread and "this agent's" not in unread
    assert SWITCH_UNREAD_WHAT == (
        "Daimon couldn't check your team's settings just now, so it held this back."
    )
    assert SWITCH_UNREAD_STEP == (
        "Try again in a moment. If it keeps happening, ask an admin or an owner."
    )


async def test_a_place_not_established_is_never_an_empty_place(named: _Named) -> None:
    """On, a place Daimon cannot prove, or one its decision opens no Space for, is
    `Unplaced`: a rule read keeps the strictest rule anywhere (`test_no_restriction...`)."""
    for name in ("unknown in a room", "a run for nobody"):
        found = await space_reads.access_at(named.sessions, PLACES[name](named)[0])
        assert isinstance(found, space_reads.Unplaced), name


# ---- Keys: the key home at On (`space_access.KEY_HOME`) ---------------------------------------

DUB, NOTION, MAILCHIMP, HUBSPOT = "dub", "notion", "mailchimp", "hubspot"


def _key_target(integration: str) -> str:
    from daimon.core.stores.space_keys import integration_target

    return integration_target(integration)


async def _save_keys(world: _Named, rows: tuple[tuple[str, str, str, bool], ...]) -> None:
    """(Space, integration, a value naming whose key it is, shared across Spaces)."""
    from daimon.core.stores.space_keys import save_shared_key

    spaces = {
        "core": named_space_id(world.tenant, "core"),
        "ops": named_space_id(world.tenant, "ops"),
        "workspace": workspace_space_id(world.tenant),
    }
    async with world.sessions.begin() as s:
        for space, integration, value, shared in rows:
            await save_shared_key(
                s,
                tenant_id=world.tenant,
                space_id=spaces[space],
                integration=integration,
                values={"api_key": value},
                shared_across_spaces=shared,
            )


async def _save_server_keys(
    world: _Named,
    rows: tuple[tuple[uuid.UUID | None, str], ...],
    *,
    agent_of: dict[uuid.UUID, uuid.UUID] | None = None,
) -> list[uuid.UUID]:
    """Tool servers' keys kept by Space, written as stored rows: (Space, None for the
    workspace's; the address as stored). Their agent key is the Space's agent, or the
    Space's own id. Returns the rows' ids."""
    from daimon.core._models import AgentMcpCredential

    ids: list[uuid.UUID] = []
    async with world.sessions.begin() as s:
        for space, url in rows:
            home = space or workspace_space_id(world.tenant)
            row = AgentMcpCredential(
                id=uuid.uuid4(),
                tenant_id=world.tenant,
                agent_id=(agent_of or {}).get(home, home),
                space_id=home,
                mcp_server_url=url,
                encrypted_token=b"not opened here",
            )
            s.add(row)
            ids.append(row.id)
    return ids


async def _save_sign_in(
    world: _Named,
    person: uuid.UUID,
    integration: str,
    token: str,
    *,
    agent: uuid.UUID | None = None,
    expires_at: datetime | None = None,
) -> None:
    """A person's own sign-in to `integration`, kept in the workspace's Space, beside
    `agent` (the workspace's own id when None)."""
    from daimon.core._models import ConnectorToken
    from daimon.core.github_credentials import encrypt_token
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]

    async with world.sessions.begin() as s:
        cipher = _cipher(s)
        assert cipher is not None
        now = datetime.now(UTC)
        s.add(
            ConnectorToken(
                tenant_id=world.tenant,
                account_id=person,
                # The agent key beside the Space, as the triggers fill it (a stand-in).
                agent_id=agent or workspace_space_id(world.tenant),
                space_id=workspace_space_id(world.tenant),
                server_url=_key_target(integration),
                access_token_encrypted=encrypt_token(cipher, token),
                refresh_token_encrypted=None,
                token_endpoint="https://vendor.example/token",
                client_id="client",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                refresh_owner="daimon",
                expires_at=expires_at,
                created_at=now,
                updated_at=now,
            )
        )


def _call(world: _Named, *, room: str | None, ben: bool = False) -> CallPlace:
    """A chat turn in `room`, or in the person's DM, as Ana (or Ben)."""
    person, discord = (world.ben, BEN_D) if ben else (world.ana, ANA_D)
    kind = "channel" if room else "dm"
    return CallPlace(world.tenant, "turn", "discord", kind, person, discord, room)


async def _key(world: _Named, ask: Any, integration: str) -> Any:
    from daimon.core.key_home import saved_key

    async with world.sessions() as s:
        found = await saved_key(s, ask, integration)
    return getattr(found, "values", found)


async def test_a_key_is_reached_only_through_the_spaces_its_place_reaches(named: _Named) -> None:
    """At On a key belongs to a Space, never to an agent: a room of a named Space reaches
    only that Space's keys and the workspace's shared across Spaces; a person's private
    place reaches their Spaces'; a room outside every Space and a place Daimon could not
    establish reach none. Listing the integrations agrees with each read."""
    from daimon.core.key_home import NoKey, saved_integrations

    await _save_keys(
        named,
        (
            ("core", DUB, "core-dub", False),
            ("ops", DUB, "ops-dub", False),
            ("workspace", NOTION, "workspace-notion", False),
            ("workspace", MAILCHIMP, "workspace-mailchimp", True),
        ),
    )
    core, ops = _call(named, room=CORE_ROOM), _call(named, room=OPS_ROOM, ben=True)
    assert await _key(named, core, DUB) == {"api_key": "core-dub"}
    assert await _key(named, ops, DUB) == {"api_key": "ops-dub"}
    assert await _key(named, core, NOTION) == NoKey(kept_apart=True), "a room kept apart"
    assert await _key(named, core, MAILCHIMP) == {"api_key": "workspace-mailchimp"}
    assert await _key(named, _call(named, room=None), DUB) == {"api_key": "core-dub"}
    assert await _key(named, _call(named, room=None, ben=True), DUB) == {"api_key": "ops-dub"}
    outside = _call(named, room=GENERAL)
    unknown = CallPlace.unknown(named.tenant, "discord")
    for integration in (DUB, NOTION, MAILCHIMP):
        assert await _key(named, outside, integration) == NoKey(), "a room outside every Space"
        assert await _key(named, unknown, integration) == NoKey(), "a place not established"
    async with named.sessions() as s:
        assert await saved_integrations(s, core) == {DUB, MAILCHIMP}
        assert await saved_integrations(s, ops) == {DUB, MAILCHIMP}, "shared across Spaces"
        assert await saved_integrations(s, outside) == frozenset()
        assert await saved_integrations(s, unknown) == frozenset()


async def test_a_persons_own_sign_in_is_theirs_alone_and_left_out_where_others_read(
    named: _Named,
) -> None:
    """A person's own sign-in (an integration that allows one) is used in their private
    place before the shared key; in a room others read, and for anyone else, only the
    shared key in reach is."""
    await _save_keys(named, (("core", HUBSPOT, "core-hubspot", False),))
    await _save_sign_in(named, named.ana, HUBSPOT, "ana-own-token")
    mine = await _key(named, _call(named, room=None), HUBSPOT)
    assert mine["access_token"] == "ana-own-token"
    assert await _key(named, _call(named, room=CORE_ROOM), HUBSPOT) == {"api_key": "core-hubspot"}
    bens = await _key(named, _call(named, room=None, ben=True), HUBSPOT)
    assert "access_token" not in getattr(bens, "keys", lambda: ())(), "never another's sign-in"


async def test_no_key_of_another_workspace_is_read_or_written(named: _Named) -> None:
    """A version names a row; read or written for another workspace it is not found."""
    from daimon.core.key_home import NoKey, SavedKey
    from daimon.core.stores import space_keys

    await _save_keys(named, (("core", DUB, "core-dub", False),))
    found = await _key_saved(named, _call(named, room=CORE_ROOM), DUB)
    assert isinstance(found, SavedKey)
    async with named.sessions.begin() as s:
        other = (await make_tenant(s)).id
    try:
        async with named.sessions.begin() as s:
            assert (
                await space_keys.read_values(
                    s, tenant_id=other, integration=DUB, whose="shared", version=found.version
                )
                is None
            )
            assert not await space_keys.replace_values(
                s,
                tenant_id=other,
                integration=DUB,
                whose="shared",
                version=found.version,
                values={"x": "y"},
            )
        elsewhere = CallPlace(other, "turn", "discord", "channel", named.ana, ANA_D, CORE_ROOM)
        assert await _key(named, elsewhere, DUB) == NoKey()
    finally:
        async with named.sessions.begin() as s:
            await delete_tenant(s, tenant_id=other)
    assert await _key(named, _call(named, room=CORE_ROOM), DUB) == {"api_key": "core-dub"}


async def _key_saved(world: _Named, ask: Any, integration: str) -> Any:
    from daimon.core.key_home import saved_key

    async with world.sessions() as s:
        return await saved_key(s, ask, integration)


async def _renew(
    world: _Named, ask: Any, old: Any, values: dict[str, str], started: asyncio.Event
) -> tuple[bool, Any]:
    """As `tools/integrations/linkedin/auth.py` `renew` does: write over the copy it
    renewed in a transaction, and when another wrote first, read the saved copy in the same
    transaction."""
    from daimon.core.key_home import replace_key, saved_key

    async with world.sessions() as s, s.begin():
        started.set()
        saved = await replace_key(s, ask, DUB, old, values)
        return saved, None if saved else await saved_key(s, ask, DUB)


@pytest.mark.parametrize("first", ["a", "b"])
async def test_two_renewals_of_one_copy_save_one_and_the_other_reads_it(
    named: _Named, first: str
) -> None:
    """Two renewals of the same saved copy on two connections: the one that writes first
    is saved, the other's write is refused once the first commits, and it reads the
    winner's copy, in either order."""
    from daimon.core.key_home import SavedKey, replace_key

    await _save_keys(named, (("core", DUB, "old", False),))
    ask = _call(named, room=CORE_ROOM)
    old = await _key_saved(named, ask, DUB)
    assert isinstance(old, SavedKey)
    winner, loser = ("a", "b") if first == "a" else ("b", "a")
    async with named.sessions() as s, s.begin():
        assert await replace_key(s, ask, DUB, old, {"api_key": winner})
        started = asyncio.Event()
        racing = asyncio.create_task(_renew(named, ask, old, {"api_key": loser}, started))
        await started.wait()
        await asyncio.sleep(0.05)
        assert not racing.done(), "the second write waits on the first's row"
    saved, read = await racing
    assert not saved
    assert read.values == {"api_key": winner}, "the loser reads the winner's copy"
    assert await _key(named, ask, DUB) == {"api_key": winner}


async def test_a_renewal_whose_commit_fails_leaves_the_copy_for_the_next(named: _Named) -> None:
    """A write that is rolled back saves nothing, and the waiting renewal of the same copy
    is then saved."""
    from daimon.core.key_home import SavedKey, replace_key

    await _save_keys(named, (("core", DUB, "old", False),))
    ask = _call(named, room=CORE_ROOM)
    old = await _key_saved(named, ask, DUB)
    assert isinstance(old, SavedKey)
    async with named.sessions() as s:
        await s.begin()
        assert await replace_key(s, ask, DUB, old, {"api_key": "lost"})
        started = asyncio.Event()
        racing = asyncio.create_task(_renew(named, ask, old, {"api_key": "kept"}, started))
        await started.wait()
        await asyncio.sleep(0.05)
        await s.rollback()
    saved, _ = await racing
    assert saved
    assert await _key(named, ask, DUB) == {"api_key": "kept"}
    again, _ = await _renew(named, ask, old, {"api_key": "again"}, asyncio.Event())
    assert not again, "the copy it read is gone"


async def test_a_key_never_shows_in_a_log_or_a_refusal(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An opened key shows its values in no representation, log line or error that carries
    it. A saved key that can't be opened is logged by its version alone, and the call gets
    the plain no-key refusal, which names no value."""
    import traceback

    from daimon.core import key_home
    from daimon.core._models import AgentMcpCredential
    from sqlalchemy import update

    await _save_keys(named, (("core", DUB, "secret-value-1", False),))
    ask = _call(named, room=CORE_ROOM)
    with structlog.testing.capture_logs() as logs:
        opened = await _key_saved(named, ask, DUB)
        async with named.sessions() as s, s.begin():
            await key_home.replace_key(s, ask, DUB, opened, {"api_key": "secret-value-2"})
        renewed = await _key_saved(named, ask, DUB)
    assert isinstance(opened, key_home.SavedKey)
    assert opened.values == {"api_key": "secret-value-1"}
    assert renewed.values == {"api_key": "secret-value-2"}
    try:
        raise RuntimeError(opened, renewed)
    except RuntimeError as err:
        raised = "".join(traceback.format_exception(err))
    shown = repr(opened) + str(renewed) + repr(logs) + raised
    assert "secret-value" not in shown
    async with named.sessions.begin() as s:
        await s.execute(
            update(AgentMcpCredential)
            .where(AgentMcpCredential.tenant_id == named.tenant)
            .values(encrypted_token=b"not a token")
        )
    with structlog.testing.capture_logs() as logs:
        found = await _key_saved(named, ask, DUB)
    assert found == key_home.NoKey(kept_apart=True)
    text = key_home.no_key_text("Dub", ask, found)
    assert text == (
        "This conversation is kept apart and has no Dub account of its own. Ask an "
        "admin to connect Dub here."
    )
    assert [e["event"] for e in logs] == ["space_keys.unreadable"]
    assert "secret-value-1" not in repr(logs) + text + repr(found)


def test_the_no_key_wording_is_one_set_for_every_path() -> None:
    """The integrations host words a missing key with core's helper, never its own copy."""
    from daimon.core import key_home

    unknown = CallPlace.unknown(uuid.uuid4(), "discord")
    known = CallPlace(uuid.uuid4(), "turn", "discord", "channel", None, None, "C1")
    assert key_home.no_key_text("Dub", unknown, key_home.NoKey()).startswith(
        "Daimon couldn't tell where this request comes from"
    )
    assert key_home.no_key_text("Dub", known, key_home.NoKey()) == (
        "Dub isn't connected here. Ask an admin to connect it."
    )
    host = ROOT / "adapters/mcp/daimon/adapters/mcp/tools/integrations/_host.py"
    assert "isn't connected here" not in host.read_text(), "one wording, in core"


async def test_a_persons_erasure_and_a_workspace_retirement_remove_their_keys(
    named: _Named,
) -> None:
    """A person's own integration sign-in goes with their erasure entry; a workspace's
    keys are in the tables its retirement empties."""
    from daimon.core.erasure import ERASABLE
    from daimon.core.stores.tenant_retirement import purge_tables

    await _save_sign_in(named, named.ana, HUBSPOT, "ana-own-token")
    entry = next(e for e in ERASABLE if e.key == "connector_tokens")
    assert entry is not None
    from daimon.core.stores import connector_tokens

    async with named.sessions.begin() as s:
        assert await connector_tokens.delete_connector_tokens_for_account(s, account_id=named.ana)
    mine = await _key(named, _call(named, room=None), HUBSPOT)
    assert "access_token" not in getattr(mine, "keys", lambda: ())()
    purged = {t.name for t in purge_tables()}
    assert {"agent_mcp_credentials", "connector_tokens"} <= purged


async def test_a_handle_open_before_the_switch_went_on_reads_keys_by_place_next_call(
    named: _Named,
) -> None:
    """Nothing about a key is held by a chat thread or an MCP handle: each call asks the key
    home, which reads the switch then. Off it is today's answer (no integration key); the
    next call after the switch goes On reads by place."""
    from daimon.core._models import FeatureValue
    from daimon.core.key_home import NoKey
    from sqlalchemy import update

    await _save_keys(named, (("core", DUB, "core-dub", False),))
    ask = _call(named, room=CORE_ROOM)
    async with named.sessions.begin() as s:
        await s.execute(
            update(FeatureValue)
            .where(FeatureValue.tenant_id == named.tenant, FeatureValue.key == "spaces")
            .values(value="off")
        )
    assert await _key(named, ask, DUB) == NoKey()
    async with named.sessions.begin() as s:
        await s.execute(
            update(FeatureValue)
            .where(FeatureValue.tenant_id == named.tenant, FeatureValue.key == "spaces")
            .values(value=ON)
        )
    assert await _key(named, ask, DUB) == {"api_key": "core-dub"}


async def test_an_agents_page_lists_the_servers_and_rules_of_its_own_space(named: _Named) -> None:
    """At On an agent's page shows the keys and rules of the Space its rows moved to, or the
    workspace's for an agent with none, never an integration's key as a server."""
    from daimon.core._models import SpaceAgent
    from daimon.core.space_access import KEY_HOME

    pinned, other = uuid.uuid4(), uuid.uuid4()
    core = named_space_id(named.tenant, "core")
    async with named.sessions.begin() as s:
        s.add(
            SpaceAgent(
                tenant_id=named.tenant,
                agent_uuid=pinned,
                ma_agent_id="agent_core",
                agent_name="core-agent",
                space_id=core,
            )
        )
    await _save_keys(named, (("core", DUB, "core-dub", False),))
    await _save_server_keys(
        named,
        ((core, "https://core.example/mcp"), (None, "https://all.example/mcp")),
        agent_of={core: pinned},
    )
    await _named_rules(named, (("core", None, "get_session", "deny"),))
    assert KEY_HOME is not None
    async with named.sessions() as s:
        urls = await KEY_HOME.credential_urls(s, named.tenant, {pinned: (), other: ()})
        rules = await KEY_HOME.tool_rules(s, named.tenant, {"agent_core": "core-agent"})
    assert urls == {
        pinned: frozenset({"https://core.example/mcp"}),
        other: frozenset({"https://all.example/mcp"}),
    }
    assert [(r.agent_id, r.agent_name, r.tool_key, r.rule) for r in rules] == [
        ("agent_core", "core-agent", f"{DAIMON_SERVER_NAME}/get_session", "deny")
    ]


# ---- Rule settings by Space (`daimon.core.rule_settings`) ------------------------------------

ADMIN = Subject(is_admin=True, operator=True)
UNKNOWN_ROOM_ID = "760000000000000009"


def _rules_in(rows: list[Any]) -> list[tuple[str, str | None, str | None]]:
    return [(r.tool_key.partition("/")[2], r.channel_id, r.rule) for r in rows]


async def _save(
    world: _Named, home: rule_settings.RuleHome, tool: str, room: str | None, rule: str | None,
    *, expected: int | None = None,
) -> Any:  # fmt: skip
    async with world.sessions.begin() as s:
        return await rule_settings.save(
            s, home, agent_id=AGENT, agent_name="main", tool_key=f"{DAIMON_SERVER_NAME}/{tool}",
            channel_id=room, server_url=DAIMON, rule=cast(Any, rule), set_by="admin",
            actor=ADMIN, expected_revision=expected,
        )  # fmt: skip


async def _space_of_row(world: _Named, tool: str, room: str | None) -> list[uuid.UUID | None]:
    async with world.sessions() as s:
        found = await s.scalars(
            select(AgentToolRuleRecord.space_id).where(
                AgentToolRuleRecord.tenant_id == world.tenant,
                AgentToolRuleRecord.tool_key == f"{DAIMON_SERVER_NAME}/{tool}",
                AgentToolRuleRecord.channel_id.is_not_distinct_from(room),
            )
        )
        return list(found)


async def test_at_on_a_rooms_page_shows_and_changes_its_own_spaces_rules_in_that_room(
    named: _Named,
) -> None:
    """On, a room's page is about the room's Space (`spaces.save_standing`, whoever views
    it): it lists that Space's rules in the room, never another Space's or one for the whole
    Space, and a change is saved for the Space, so it holds there for anyone and nowhere
    else. Below On the page reads by agent as before; with no switch value it refuses."""
    core = named_space_id(named.tenant, "core")
    await _named_rules(
        named,
        (
            ("core", CORE_ROOM, "describe_agent", "deny"),
            ("workspace", CORE_ROOM, "list_watches", "deny"),
            ("core", None, "get_session", "deny"),
        ),
    )
    home = await rule_settings.room_home(
        named.sessions, tenant_id=named.tenant, platform="discord", channel_id=CORE_ROOM,
        switch=_switch_of(ON),
    )  # fmt: skip
    assert (home.space_id, home.applies_to, home.held) == (core, "People in core", None)
    async with named.sessions() as s:
        shown = await rule_settings.listed(s, home, channel_id=CORE_ROOM)
    assert _rules_in(shown) == [("describe_agent", CORE_ROOM, "deny")]

    made = await _save(named, home, "list_routines", CORE_ROOM, "ask", expected=0)
    assert (made.rule, made.revision) == ("ask", 1)
    assert await _space_of_row(named, "list_routines", CORE_ROOM) == [core]
    with pytest.raises(agent_tool_rules.StaleAgentToolRule):
        await _save(named, home, "list_routines", CORE_ROOM, "deny", expected=0)
    ana_here = await _read(
        named, ON, space_reads.at(_call(named, room=CORE_ROOM)), "list_routines", CORE_ROOM
    )
    ben_in_ops = await _read(
        named, ON, space_reads.at(_call(named, room=OPS_ROOM, ben=True)), "list_routines", OPS_ROOM
    )
    assert (ana_here and ana_here.rule, ben_in_ops) == ("ask", None)

    below = await rule_settings.room_home(
        named.sessions, tenant_id=named.tenant, platform="discord", channel_id=CORE_ROOM,
        switch=_switch_of(OFF),
    )  # fmt: skip
    assert not below.by_space and below.applies_to is None
    async with named.sessions() as s:
        today = await agent_tool_rules.list_rules(s, tenant_id=named.tenant, channel_id=CORE_ROOM)
        assert await rule_settings.listed(s, below, channel_id=CORE_ROOM) == today
    with pytest.raises(rule_settings.RuleChangeRefused) as refused:
        await rule_settings.room_home(
            named.sessions, tenant_id=named.tenant, platform="discord", channel_id=CORE_ROOM,
            switch=space_reads.Switch(None),
        )  # fmt: skip
    assert (refused.value.what, refused.value.step) == (SWITCH_UNREAD_WHAT, SWITCH_UNREAD_STEP)


async def test_at_on_a_room_daimon_cannot_decide_or_in_no_space_is_read_only_and_says_why(
    named: _Named,
) -> None:
    """A room with no facts (fail closed) and a room in no Space show their rules read
    only, with one line of what happened and what to do; nothing is saved there."""
    await _named_rules(named, (("workspace", UNKNOWN_ROOM_ID, "list_files", "deny"),))
    unknown, outside = [
        await rule_settings.room_home(
            named.sessions,
            tenant_id=named.tenant,
            platform="discord",
            channel_id=room,
            switch=_switch_of(ON),
        )  # fmt: skip
        for room in (UNKNOWN_ROOM_ID, GENERAL)
    ]
    assert unknown.held is not None and outside.held is not None
    assert (unknown.held.kind, unknown.held.what, unknown.held.step) == (
        "unknown", rule_settings.ROOM_UNKNOWN_WHAT, rule_settings.ROOM_UNKNOWN_STEP
    )  # fmt: skip
    assert (outside.held.kind, outside.held.what) == ("outside", rule_settings.ROOM_OUTSIDE_WHAT)
    async with named.sessions() as s:
        shown = await rule_settings.listed(s, unknown, channel_id=UNKNOWN_ROOM_ID)
    assert _rules_in(shown) == [("list_files", UNKNOWN_ROOM_ID, "deny")], "shown, read only"
    for home, room in ((unknown, UNKNOWN_ROOM_ID), (outside, GENERAL)):
        with pytest.raises(rule_settings.RuleChangeRefused):
            await _save(named, home, "get_watch", room, "allow")
    assert await _space_of_row(named, "get_watch", GENERAL) == []


async def test_at_on_an_agents_page_changes_its_spaces_rules_for_who_the_page_says(
    named: _Named,
) -> None:
    """An agent's page is about the Space its rows moved to, or the workspace's, which every
    agent without one shares: "Everyone on the team", the key pages' words. Its change is
    the Space's, and a deny saved for everyone holds in a person's own DM."""
    from daimon.core._models import SpaceAgent

    core = named_space_id(named.tenant, "core")
    async with named.sessions.begin() as s:
        s.add(
            SpaceAgent(
                tenant_id=named.tenant, agent_uuid=uuid.uuid4(), ma_agent_id="agent_core",
                agent_name="core-agent", space_id=core,
            )
        )  # fmt: skip
    pinned, shared = [
        await rule_settings.agent_home(
            named.sessions, tenant_id=named.tenant, ma_agent_id=agent, switch=_switch_of(ON)
        )
        for agent in ("agent_core", "agent_other")
    ]
    assert (pinned.space_id, pinned.applies_to) == (core, "People in core")
    assert (shared.space_id, shared.applies_to) == (
        workspace_space_id(named.tenant), "Everyone on the team"
    )  # fmt: skip
    made = await _save(named, shared, "list_skills", None, "deny")
    assert made.agent_id == f"space:{workspace_space_id(named.tenant)}", "the Space's own row"
    in_dm = await _read(named, ON, space_reads.at(_call(named, room=None)), "list_skills", None)
    assert in_dm is not None and in_dm.rule == "deny"
    assert (await _save(named, pinned, "get_session", None, "ask")).agent_id == "agent_core"
    with pytest.raises(rule_settings.RuleChangeRefused):
        await rule_settings.agent_home(
            named.sessions, tenant_id=named.tenant, ma_agent_id="agent_core",
            switch=space_reads.Switch(None),
        )  # fmt: skip
    below = await rule_settings.agent_home(
        named.sessions, tenant_id=named.tenant, ma_agent_id="agent_core", switch=_switch_of(OFF)
    )
    assert below == rule_settings.RuleHome(named.tenant)


def _reference(world: _Named, *, space: uuid.UUID | None, room: str | None) -> Any:
    from daimon.core.confirmation import ToolRuleCardReference

    return ToolRuleCardReference(
        tenant_id=world.tenant, agent_id=AGENT, agent_name="main",
        tool_key=f"{DAIMON_SERVER_NAME}/list_agents", server_url=DAIMON, channel_id=room,
        space_id=space,
    )  # fmt: skip


async def test_always_allow_is_offered_only_where_one_space_takes_it(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A card's "Always allow" saves in the one Space its place reaches. It is not offered
    (Approve once only) where the place reaches none or two Spaces, can't be established,
    or the switch has no value; below On it saves by agent as before."""
    from daimon.core import place_audience

    core = named_space_id(named.tenant, "core")
    card = _reference(named, space=None, room=CORE_ROOM)

    async def offered(switch: str | None, place: CallPlace) -> Any:
        found = _switch_of(switch) if switch else space_reads.Switch(None)
        return await rule_settings.card_for(
            named.sessions, switch=found, place=space_reads.at(place), reference=card
        )

    in_core = await offered(ON, _call(named, room=CORE_ROOM))
    assert in_core is not None and in_core.space_id == core
    assert await offered(ON, _call(named, room=GENERAL)) is None, "a room in no Space"
    assert await offered(ON, CallPlace.unknown(named.tenant)) is None
    assert await offered(None, _call(named, room=CORE_ROOM)) is None, "no switch value"
    assert await offered(OFF, _call(named, room=CORE_ROOM)) == card, "below On, as before"

    async def two_spaces(*_: Any, **__: Any) -> Audience:
        return Audience("private", ("core", "ops"), (), (), "the person holds member roles")

    monkeypatch.setattr(place_audience, "decide_place", two_spaces)
    assert await offered(ON, _call(named, room=None)) is None, "two Spaces in reach"


async def _press(world: _Named, reference: Any, *, scope: str = "agent") -> str:
    from daimon.core.posted_controls.tool_rule_confirmation import save_always_allow

    return await save_always_allow(
        world.sessions, reference=reference, scope=cast(Any, scope), subject=ADMIN,
        clicker="admin",
    )  # fmt: skip


async def _posted_card(world: _Named, *, room: str | None) -> Any:
    """The card a turn posts for Ana's call in `room` (her DM when None), as `turn.run`
    builds it: with the Space and the place at On."""
    card = await rule_settings.card_for(
        world.sessions, switch=_switch_of(ON), place=space_reads.at(_call(world, room=room)),
        reference=_reference(world, space=None, room=room),
    )  # fmt: skip
    assert card is not None and card.space_id == named_space_id(world.tenant, "core")
    assert card.place is not None and card.place.asker_user_id == ANA_D
    return card


async def _publish(world: _Named, facts: RawFacts, *, fresh: bool = True) -> None:
    async with world.sessions.begin() as s:
        now = datetime.now(UTC)
        generation = await audience_facts.publish_facts(
            s, tenant_id=world.tenant, rooms={}, now=now,
            fresh_until=now + (timedelta(hours=1) if fresh else -timedelta(hours=1)),
        )  # fmt: skip
        await raw_facts.replace_raw_facts(
            s, tenant_id=world.tenant, facts=facts, generation=generation, now=now
        )


async def _room_moved(world: _Named, _: pytest.MonkeyPatch) -> None:
    """The core room is now the ops role's room, in the ops Space."""
    channels = tuple(
        replace(c, overwrites=(Overwrite(ROLE, STAFF, 0, _VR), Overwrite(ROLE, OPS_ROLE, _VR, 0)))
        if c.id == CORE_ROOM
        else c
        for c in FACTS.channels
    )
    policy = from_yaml_spaces(
        {
            "core": {"member_roles": [CORE_ROLE], "rooms": []},
            "ops": {"member_roles": [OPS_ROLE], "rooms": [OPS_ROOM, CORE_ROOM]},
        }
    )
    async with world.sessions.begin() as s:
        await set_access_policy(
            s, tenant_id=world.tenant, policy=TenantAccessPolicy.model_validate(policy)
        )
        await put_named_spaces(
            s, tenant_id=world.tenant, rooms={"core": (), "ops": (OPS_ROOM, CORE_ROOM)}
        )
    # Ana keeps seeing the room: she holds both roles.
    both = (Member(ANA_D, (GUILD, STAFF, CORE_ROLE, OPS_ROLE)), *FACTS.members[1:])
    await _publish(world, replace(FACTS, channels=channels, members=both))
    moved = await rule_settings.card_space(
        world.sessions, switch=_switch_of(ON), place=space_reads.at(_call(world, room=CORE_ROOM))
    )
    assert isinstance(moved, tuple) and moved[0] == named_space_id(world.tenant, "ops")


async def _ana_left_core(world: _Named, _: pytest.MonkeyPatch) -> None:
    left = replace(FACTS, members=(Member(ANA_D, (GUILD, STAFF)), *FACTS.members[1:]))
    await _publish(world, left)


async def _facts_stale(world: _Named, _: pytest.MonkeyPatch) -> None:
    await _publish(world, FACTS, fresh=False)


async def _facts_fail(_: _Named, monkeypatch: pytest.MonkeyPatch) -> None:
    from daimon.core import place_audience

    async def fails(*_: Any, **__: Any) -> Audience:
        raise RuntimeError("the facts store is down")

    monkeypatch.setattr(place_audience, "decide_place", fails)


async def _unchanged(_: _Named, __: pytest.MonkeyPatch) -> None:
    return None


@pytest.mark.parametrize(
    ("room", "change", "result"),
    [
        (CORE_ROOM, _unchanged, "saved"),
        (None, _unchanged, "saved"),
        (CORE_ROOM, _room_moved, "once"),
        (None, _ana_left_core, "once"),
        (CORE_ROOM, _facts_stale, "once"),
        (CORE_ROOM, _facts_fail, "once"),
    ],
    ids=[
        "room unchanged", "DM unchanged", "room moved to another Space",
        "presser left the Space (her DM)", "facts stale", "facts unreadable",
    ],
)  # fmt: skip
async def test_always_allow_saves_only_while_the_cards_place_still_reaches_its_space(
    named: _Named, monkeypatch: pytest.MonkeyPatch, room: str | None, change: Any, result: str
) -> None:
    """At the press (`save_always_allow`, which every chat app's Always allow calls), Daimon
    decides the card's place again from the facts then. It saves in the card's Space only
    while the place still reaches exactly that Space; a room moved to another Space, a DM
    whose person left the Space, and facts that are stale or can't be read approve this
    time only and save nothing. Unchanged, the allow is saved there and the next call in
    that place is allowed."""
    card = await _posted_card(named, room=room)
    await change(named, monkeypatch)
    assert await _press(named, card) == result
    saved = await _space_of_row(named, "list_agents", None)
    assert saved == ([named_space_id(named.tenant, "core")] if result == "saved" else [])
    if result == "saved":
        here = await _read(named, ON, space_reads.at(_call(named, room=room)), "list_agents", room)
        assert here is not None and here.rule == "allow"


async def test_an_always_allow_press_on_a_card_from_before_approves_once_at_on(
    named: _Named,
) -> None:
    """A card posted before this change carries no Space and no place: pressed at On, it
    approves this time only, says so, and saves nothing. So does one carrying a Space with
    no place."""
    from daimon.core.confirmation import ToolRuleCardReference
    from daimon.core.posted_controls.tool_rule_confirmation import (
        ONCE_ONLY_MESSAGE,
        not_saved_message,
    )

    old = _reference(named, space=None, room=CORE_ROOM).model_dump(mode="json")
    for field in ("space_id", "place"):
        old.pop(field)
    older = ToolRuleCardReference.model_validate(old)
    assert (older.space_id, older.place) == (None, None), "a card posted before still reads"
    assert await _press(named, older) == "once" and not_saved_message("once") == ONCE_ONLY_MESSAGE
    core = named_space_id(named.tenant, "core")
    assert await _press(named, _reference(named, space=core, room=CORE_ROOM)) == "once"
    assert await _space_of_row(named, "list_agents", None) == []


@pytest.mark.parametrize("scope", ["agent", "channel"])
async def test_below_on_an_always_allow_press_writes_the_row_the_store_writes_by_agent(
    named: _Named, scope: str
) -> None:
    """Below On a press saves by agent exactly as `agent_tool_rules.set_rule` does (the write
    before Spaces): every column of the saved row matches the store's own write of the same
    rule, but for the tool and the time. A card carrying a Space and place (posted at On)
    saves by agent too, without deciding its place."""
    from daimon.core.features.snapshot import CACHE

    async with named.sessions.begin() as s:
        await s.execute(
            update(FeatureValue)
            .where(FeatureValue.tenant_id == named.tenant, FeatureValue.key == "spaces")
            .values(value=OFF)
        )
    CACHE.clear()  # as `change_feature` does
    card = _reference(named, space=None, room=CORE_ROOM)
    posted_at_on = card.model_copy(
        update={
            "tool_key": f"{DAIMON_SERVER_NAME}/get_watch",
            "space_id": named_space_id(named.tenant, "ops"),
            "place": None,
        }
    )
    assert await _press(named, card, scope=scope) == "saved"
    assert await _press(named, posted_at_on, scope=scope) == "saved"
    room = CORE_ROOM if scope == "channel" else None
    async with named.sessions.begin() as s:
        await agent_tool_rules.set_rule(
            s, tenant_id=named.tenant, agent_id=AGENT, agent_name="main",
            tool_key=f"{DAIMON_SERVER_NAME}/list_files", channel_id=room, server_url=DAIMON,
            rule="allow", scope="chat", set_by="admin", actor=ADMIN, expected_revision=0,
        )  # fmt: skip

    async def row(tool: str) -> dict[str, Any]:
        async with named.sessions() as s:
            found = await s.scalar(
                select(AgentToolRuleRecord).where(
                    AgentToolRuleRecord.tenant_id == named.tenant,
                    AgentToolRuleRecord.tool_key == f"{DAIMON_SERVER_NAME}/{tool}",
                )
            )
        assert found is not None
        columns = AgentToolRuleRecord.__table__.columns
        return {
            c.key: getattr(found, c.key)
            for c in columns
            if c.key not in ("id", "tool_key", "set_at")
        }

    store = await row("list_files")
    assert await row("list_agents") == store and await row("get_watch") == store
    assert store["agent_id"] == AGENT and store["channel_id"] == room


async def test_a_copy_of_an_agent_takes_no_rules_at_on_and_its_sources_below(
    named: _Named,
) -> None:
    await _named_rules(named, (("core", None, "get_session", "deny"),))

    async def copied(switch: str) -> int:
        async with named.sessions.begin() as s:
            return await rule_settings.copy_rules(
                s, tenant_id=named.tenant, source_agent_id=AGENT, agent_id=f"copy-{switch}",
                agent_name=f"copy-{switch}", set_by="copy", switch=_switch_of(switch),
            )  # fmt: skip

    assert (await copied(ON), await copied(OFF)) == (0, 1)


async def test_a_panels_reader_is_looked_up_only_when_the_place_is_asked(named: _Named) -> None:
    """A setup panel names its reader by chat-app user id (`speaking_as`): building the place
    reads nothing, so a panel below On, which never asks it, adds no statement; asked, it is
    that person's place, and nobody's for a user Daimon does not know."""

    def unread() -> Any:
        raise AssertionError("the reader was looked up before the place was asked")

    lazy = space_reads.speaking_as(
        cast(Any, unread), named.tenant, platform="discord", user_id=ANA_D,
        room=CORE_ROOM, thread=None, dm=False,
    )  # fmt: skip
    assert callable(lazy)
    ana = space_reads.speaking_as(
        named.sessions, named.tenant, platform="discord", user_id=ANA_D,
        room=CORE_ROOM, thread=None, dm=False,
    )  # fmt: skip
    stranger = space_reads.speaking_as(
        named.sessions, named.tenant, platform="discord", user_id="799999999999999999",
        room=CORE_ROOM, thread=None, dm=False,
    )  # fmt: skip
    found = await ana()
    assert (found.person, found.room_id) == (named.ana, CORE_ROOM)
    assert (await stranger()).person is None


# ---- The tool servers' keys, read by place ----------------------------------------------------

CORE_MCP, OPS_MCP = "https://core.example/mcp", "https://ops.example/mcp"
ALL_MCP, KEPT_MCP = "https://all.example/mcp", "https://kept.example/mcp"


async def _save_server_tokens(
    world: _Named,
    fernet: Any,
    rows: tuple[tuple[str, str, str, bool], ...],
    *,
    agent: uuid.UUID | None = None,
) -> None:
    """Tool servers' keys a read can open: (Space, address, token, shared across Spaces),
    beside `agent` (the agent key the Spaces build's triggers fill) or the Space's own id."""
    from daimon.core._models import AgentMcpCredential
    from daimon.core.github_credentials import encrypt_token

    spaces = {
        "core": named_space_id(world.tenant, "core"),
        "ops": named_space_id(world.tenant, "ops"),
        "workspace": workspace_space_id(world.tenant),
    }
    async with world.sessions.begin() as s:
        for space, url, token, shared in rows:
            s.add(
                AgentMcpCredential(
                    tenant_id=world.tenant,
                    agent_id=agent or spaces[space],
                    space_id=spaces[space],
                    mcp_server_url=url,
                    encrypted_token=encrypt_token(fernet, token),
                    shared_across_spaces=shared,
                )
            )


def _grants_for(monkeypatch: pytest.MonkeyPatch, *urls: str) -> None:
    """Someone else signed in to each of `urls`: a server nobody shares a key for is left
    off the caller's session (`resolve_hidden_mcp_server_names`)."""
    from daimon.core import agent_mcp_credentials as mirror

    async def grants(*_: object, **__: object) -> list[Any]:
        return [
            SimpleNamespace(mcp_server_url=url, agent_id=uuid.uuid4(), account_id=uuid.uuid4())
            for url in urls
        ]

    monkeypatch.setattr(mirror.flows_store, "list_completed_grants", grants)


@dataclass(frozen=True)
class _KeyReads:
    """Every key read of the seam, for one agent, switch and place."""

    world: _Named
    fernet: Any
    agent: uuid.UUID
    switch: space_reads.Switch
    place: space_reads.PlaceFor
    person: uuid.UUID

    async def keys(self) -> set[tuple[str, str]]:
        found = await space_reads.shared_keys(self.world.sessions, self.fernet, **self._at())
        return {(k.mcp_server_url, k.token) for k in found}

    async def rows(self) -> set[uuid.UUID]:
        found = await space_reads.shared_key_rows(self.world.sessions, **self._at())
        return {row.id for row in found}

    async def urls(self) -> frozenset[str]:
        async with self.world.sessions() as session:
            return await space_reads.shared_key_urls(session, self.world.sessions, **self._at())

    async def token(self, url: str, *, hide_personal: bool = False) -> str | None:
        return await space_reads.server_token(
            self.world.sessions,
            self.fernet,
            server_url=url,
            requester=self.person,
            hide_personal=hide_personal,
            **self._at(),
        )

    async def hidden(self, servers: dict[str, str]) -> frozenset[str]:
        return await space_reads.hidden_server_names(
            self.world.sessions, account_id=self.person, server_urls=servers, **self._at()
        )

    def _at(self) -> dict[str, Any]:
        return {
            "tenant_id": self.world.tenant,
            "agent_id": self.agent,
            "switch": self.switch,
            "place": self.place,
        }


async def _never_placed() -> CallPlace:
    raise AssertionError("a key read below On never asks the place")


@pytest.mark.parametrize("resolved", ["held", "by the request"])
@pytest.mark.parametrize("value", [OFF, "shadow"])
async def test_below_on_each_key_read_is_the_read_by_agent_and_adds_no_statement(
    named: _Named, monkeypatch: pytest.MonkeyPatch, value: str, resolved: str
) -> None:
    """Off and Report only: every key read gives what the read by agent gives, in the same
    order, never asks the place, and issues no statement the read by agent did not, but the
    switch read of a request or job that holds none (`Switch.read`). The three callers that
    read the switch themselves (the agent page, the agents list, a fork) are run whole, and
    each issues the statements it issued before Spaces, with the read it made then in place
    of the seam's, one for one: the same results, the same SQL in the same order."""
    from decimal import Decimal

    from daimon.core import agent_mcp_credentials as mirror
    from daimon.core import agent_view
    from daimon.core.agent_lifecycle import strip_credentialed_mcp_servers
    from daimon.core.mcp_oauth.connector_tokens import connector_access_token
    from daimon.core.stores import agent_mcp_credentials as credential_store
    from daimon.testing.crypto import make_fernet
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
    from sqlalchemy import update

    fernet = make_fernet()
    agent = derive_agent_uuid(tenant_id=named.tenant, ma_agent_id="ag_parity")
    await _save_server_tokens(
        named,
        fernet,
        (("core", LINEAR, "agent-linear", False), ("core", CORE_MCP, "agent-core", False)),
        agent=agent,
    )
    await _save_server_tokens(named, fernet, (("ops", OPS_MCP, "another-agent", False),))
    async with named.sessions.begin() as s:
        await s.execute(
            update(FeatureValue)
            .where(FeatureValue.tenant_id == named.tenant, FeatureValue.key == "spaces")
            .values(value=value)
        )
    _grants_for(monkeypatch, KEPT_MCP, CORE_MCP)
    servers = {"core": CORE_MCP, "kept": KEPT_MCP, "linear": LINEAR}
    common = {"tenant_id": named.tenant, "agent_id": agent}
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    async def counted(read: Callable[[], Awaitable[Any]]) -> tuple[Any, list[str]]:
        statements.clear()
        found = await read()
        return found, list(statements)

    def switch_read(sql: str) -> bool:
        return "FROM tenants" in sql or "feature_values" in sql

    def switch(*, platform: str | None = "discord") -> space_reads.Switch:
        if resolved == "held":
            return _switch_of(value)
        return space_reads.Switch.read(
            named.sessions, None, tenant_id=named.tenant, platform=platform
        )

    def reads() -> _KeyReads:
        return _KeyReads(named, fernet, agent, switch(), _never_placed, named.ana)

    async def stored_urls() -> frozenset[str]:
        async with named.sessions() as s:
            rows = await credential_store.list_credentials(s, **common)
        return frozenset(r.mcp_server_url for r in rows)

    async def stored_rows() -> list[uuid.UUID]:
        async with named.sessions() as s:
            return [r.id for r in await credential_store.list_credentials(s, **common)]

    async def opened() -> list[tuple[str, str]]:
        found = await mirror.resolve_agent_mcp_credentials(
            sessionmaker=named.sessions, fernet=fernet, **common
        )
        return [(k.mcp_server_url, k.token) for k in found]

    async def bearer() -> str | None:
        return await connector_access_token(
            named.sessions,
            server_url=CORE_MCP,
            requester_account_id=named.ana,
            hide_personal=False,
            fernet=fernet,
            **common,
        )

    async def hidden() -> frozenset[str]:
        return await mirror.resolve_hidden_mcp_server_names(
            named.sessions, account_id=named.ana, server_urls=servers, **common
        )

    async def seam_keys() -> list[tuple[str, str]]:
        found = await space_reads.shared_keys(
            named.sessions, fernet, switch=switch(), place=_never_placed, **common
        )
        return [(k.mcp_server_url, k.token) for k in found]

    async def seam_rows() -> list[uuid.UUID]:
        found = await space_reads.shared_key_rows(
            named.sessions, switch=switch(), place=_never_placed, **common
        )
        return [row.id for row in found]

    forked = [{"name": name, "url": url} for name, url in servers.items()]
    parity = ma_agent(
        id="ag_parity",
        name="parity",
        tenant_id=named.tenant,
        mcp_servers=[{"name": n, "type": "url", "url": u} for n, u in servers.items()],
    )

    class Lister:
        """The page's tool lister: records each server it is asked to list, and its key."""

        def __init__(self) -> None:
            self.seen: list[tuple[str, str]] = []

        async def list_tools(self, server: Any, *, cache_as: Any = None) -> tuple[()]:
            self.seen.append((server.name, server.token))
            return ()

    lister = Lister()
    deps = agent_view.AgentViewDeps(
        client=build_fake_anthropic(MARouter().dispatch),
        session_factory=named.sessions,
        markup=Decimal(1),
        mcp_tools=cast(Any, lister),
        fernet=fernet,
    )

    async def page() -> list[tuple[str, str]]:
        lister.seen.clear()
        await agent_view._listed_tools(  # pyright: ignore[reportPrivateUsage]
            deps, tenant_id=named.tenant, agent=parity, account_id=named.ana
        )
        return list(lister.seen)

    async def agents_list() -> frozenset[str]:
        (facts,) = await agent_view.load_agent_facts(
            deps,
            tenant_id=named.tenant,
            agents=[parity],
            spend_since=datetime(2000, 1, 1, tzinfo=UTC),
        )
        return facts.credential_urls

    # The read each caller made before Spaces, verbatim, in the seam read's place.
    async def page_before(
        sessions: Any, opened_with: Any, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, switch: Any
    ) -> Any:
        return await mirror.resolve_agent_mcp_credentials(
            sessionmaker=sessions, fernet=opened_with, tenant_id=tenant_id, agent_id=agent_id
        )

    async def list_before(
        session: AsyncSession, *, tenant_id: uuid.UUID, agents: Any, switch: Any
    ) -> dict[uuid.UUID, frozenset[str]]:
        rows = await credential_store.list_credentials_many(
            session, tenant_id=tenant_id, agent_ids=list(agents)
        )
        return {a: frozenset(r.mcp_server_url for r in rows.get(a, ())) for a in agents}

    async def fork_before(
        session: AsyncSession, *, tenant_id: uuid.UUID, agent_id: uuid.UUID, urls: Any, switch: Any
    ) -> frozenset[str]:
        rows = await credential_store.list_credentials(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        return frozenset(r.mcp_server_url for r in rows)

    async def fork() -> list[str]:
        found, _ = await strip_credentialed_mcp_servers(
            sessionmaker=named.sessions,
            tenant_id=named.tenant,
            source_agent_uuid=agent,
            mcp_servers=[dict(f) for f in forked],
            tools=None,
        )
        return [str(f["name"]) for f in found or ()]

    engine = cast("AsyncEngine", named.sessions.kw["bind"]).sync_engine
    event.listen(engine, "before_cursor_execute", count)
    try:
        # What a switch held by no caller costs, read once: by the request's platform, and
        # by the workspace's own (the agents list, a fork).
        _, first = await counted(lambda: switch().state())
        at_platform = len(first)
        assert (at_platform == 0) == (resolved == "held")
        assert all(map(switch_read, first)), first
        # A fork holds no switch at all: it reads the workspace's own.
        _, first = await counted(
            lambda: space_reads.Switch.read(
                named.sessions, None, tenant_id=named.tenant, platform=None
            ).state()
        )
        at_workspace = len(first)
        for name, by_agent, by_seam, switch_cost in (
            ("a call's keys", opened, seam_keys, at_platform),
            ("their rows", stored_rows, seam_rows, at_platform),
            ("the here card", stored_urls, lambda: reads().urls(), at_platform),
            ("the relay", bearer, lambda: reads().token(CORE_MCP), at_platform),
            ("hidden servers", hidden, lambda: reads().hidden(servers), at_platform),
        ):
            today, today_sql = await counted(by_agent)
            seam, seam_sql = await counted(by_seam)
            assert seam == today, (name, seam, today)
            # The read's own statements are today's, in order; besides them, at most one
            # switch read (fewer once the feature values are cached), and none when held.
            assert [q for q in seam_sql if not switch_read(q)] == today_sql, name
            assert 0 < len(seam_sql) - len(today_sql) <= switch_cost or switch_cost == 0, name
            assert len(seam_sql) == len(today_sql) or switch_cost > 0, name
        for name, caller, seam_read, before in (
            ("the agent page", page, "agent_page_keys", page_before),
            ("the agents list", agents_list, "saved_key_urls", list_before),
            ("a fork", fork, "source_key_urls", fork_before),
        ):
            await caller()  # warm the caches the caller fills, so both runs start alike
            made: list[str] = []

            async def made_before(
                *args: Any,
                _before: Any = before,
                _made: list[str] = made,
                _read: str = seam_read,
                **kwargs: Any,
            ) -> Any:
                _made.append(_read)
                return await _before(*args, **kwargs)

            with monkeypatch.context() as patched:
                patched.setattr(space_reads, seam_read, made_before)
                today, today_sql = await counted(caller)
            assert made == [seam_read], f"{name} reads its keys through {seam_read} alone"
            seam, seam_sql = await counted(caller)
            assert seam == today, (name, seam, today)
            # Statement for statement, in order, but the switch read the caller now makes.
            kept = [q for q in seam_sql if not switch_read(q)]
            assert kept == [q for q in today_sql if not switch_read(q)], name
            added = len(seam_sql) - len(kept) - sum(map(switch_read, today_sql))
            assert 0 <= added <= at_workspace, (name, added)
    finally:
        event.remove(engine, "before_cursor_execute", count)
    assert {k for k, _ in await seam_keys()} == {CORE_MCP, LINEAR}, "the agent's own"
    assert await reads().hidden(servers) == {"kept"}
    assert await fork() == ["kept"], "a fork keeps only the server with no saved key"
    assert await agents_list() == {CORE_MCP, LINEAR}, "the page lists the agent's saved keys"
    assert {n for n, _ in await page()} >= {"core", "linear"}, "listed with the agent's keys"


async def test_by_agent_and_by_place_reach_the_same_keys_where_the_places_space_keeps_them(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Stage A: an agent's keys kept in the Space of the room it answers in read the same
    by agent (Off) and by place (On), for every key read."""
    from daimon.testing.crypto import make_fernet

    fernet, agent = make_fernet(), uuid.uuid4()
    await _save_server_tokens(
        named,
        fernet,
        (("core", CORE_MCP, "core-token", False), ("core", LINEAR, "linear-token", False)),
        agent=agent,
    )
    _grants_for(monkeypatch, KEPT_MCP, CORE_MCP)
    servers = {"core": CORE_MCP, "kept": KEPT_MCP, "linear": LINEAR}
    room = space_reads.at(_call(named, room=CORE_ROOM))
    off = _KeyReads(named, fernet, agent, _switch_of(OFF), _never_placed, named.ana)
    on = _KeyReads(named, fernet, agent, _switch_of(ON), room, named.ana)
    for read in ("keys", "rows", "urls"):
        assert await getattr(on, read)() == await getattr(off, read)(), read
    for url in (CORE_MCP, LINEAR, KEPT_MCP):
        assert await on.token(url) == await off.token(url), url
    assert await on.hidden(servers) == await off.hidden(servers) == {"kept"}
    assert await on.keys() == {(CORE_MCP, "core-token"), (LINEAR, "linear-token")}


async def test_at_on_a_tool_servers_key_is_reached_only_through_its_places_spaces(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On, keys are the opposite of rules: a room of a named Space reaches its own Space's
    keys and those an admin shared across Spaces; a room outside every Space, a place Daimon
    could not establish, a run for nobody and a run with no room reach none. A server whose key is out of
    reach is left off for a person not signed in. No key is ever logged."""
    from daimon.testing.crypto import make_fernet

    fernet, agent = make_fernet(), uuid.uuid4()
    await _save_server_tokens(
        named,
        fernet,
        (
            ("core", CORE_MCP, "core-token", False),
            ("ops", OPS_MCP, "ops-token", False),
            ("workspace", ALL_MCP, "all-token", True),
            ("workspace", KEPT_MCP, "kept-token", False),
        ),
    )
    _grants_for(monkeypatch, CORE_MCP, OPS_MCP, ALL_MCP, KEPT_MCP)
    servers = {"core": CORE_MCP, "ops": OPS_MCP, "all": ALL_MCP, "kept": KEPT_MCP}
    places: dict[str, tuple[space_reads.PlaceFor, uuid.UUID, set[str]]] = {
        "core's room": (
            space_reads.at(_call(named, room=CORE_ROOM)),
            named.ana,
            {CORE_MCP, ALL_MCP},
        ),
        "ops's room": (
            space_reads.at(_call(named, room=OPS_ROOM, ben=True)),
            named.ben,
            {OPS_MCP, ALL_MCP},
        ),
        "a watch in core's room": (
            space_reads.of_watch(_watch(named, "thread")),
            named.ana,
            {CORE_MCP, ALL_MCP},
        ),
        "a run as Ana in core's room": (
            space_reads.workflow_home(
                named.sessions, named.tenant, room=CORE_ROOM, person=named.ana
            ),
            named.ana,
            {CORE_MCP, ALL_MCP},
        ),
        "a run for nobody in core's room": (
            space_reads.workflow_home(named.sessions, named.tenant, room=CORE_ROOM, person=None),
            named.ana,
            set(),
        ),
        "a room outside every Space": (
            space_reads.at(_call(named, room=GENERAL)),
            named.ana,
            set(),
        ),
        "unknown": (space_reads.nowhere(named.tenant, "a test"), named.ana, set()),
        "a run with no room": (
            space_reads.workflow_home(named.sessions, named.tenant, room=None, person=None),
            named.ana,
            set(),
        ),
    }
    tokens = {
        CORE_MCP: "core-token",
        OPS_MCP: "ops-token",
        ALL_MCP: "all-token",
        KEPT_MCP: "kept-token",
    }
    with structlog.testing.capture_logs() as logs:
        for name, (place, person, reached) in places.items():
            on = _KeyReads(named, fernet, agent, _switch_of(ON), place, person)
            assert await on.keys() == {(url, tokens[url]) for url in reached}, name
            assert await on.urls() == reached, name
            assert len(await on.rows()) == len(reached), name
            for url, token in tokens.items():
                assert await on.token(url) == (token if url in reached else None), (name, url)
            hidden = await on.hidden(servers)
            assert hidden == {n for n, url in servers.items() if url not in reached}, name
    logged = json.dumps([dict(e) for e in logs], default=str)
    assert not any(token in logged for token in tokens.values()), "a key is never logged"
    assert "space_reads.keys_unplaced" in logged, "a place not established says why"


async def _save_shared_sign_in(
    world: _Named, space: str, url: str, token: str, *, person: uuid.UUID | None = None
) -> None:
    """A sign-in for everyone to the tool server at `url`, kept in `space`; `person`'s own
    sign-in when one is given."""
    from daimon.core._models import ConnectorToken
    from daimon.core.github_credentials import encrypt_token
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]

    home = named_space_id(world.tenant, space)
    async with world.sessions.begin() as s:
        cipher = _cipher(s)
        assert cipher is not None
        now = datetime.now(UTC)
        s.add(
            ConnectorToken(
                tenant_id=world.tenant,
                account_id=person,
                agent_id=home,
                space_id=home,
                server_url=url,
                access_token_encrypted=encrypt_token(cipher, token),
                refresh_token_encrypted=None,
                token_endpoint="https://vendor.example/token",
                client_id="client",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                refresh_owner="daimon",
                expires_at=None,
                created_at=now,
                updated_at=now,
            )
        )


async def _ana_in_both(world: _Named) -> None:
    """Ana holds both named Spaces' member roles: her DM reaches `core` and `ops`."""
    both = replace(
        FACTS, members=(Member(ANA_D, (GUILD, STAFF, CORE_ROLE, OPS_ROLE)), *FACTS.members[1:])
    )
    async with world.sessions.begin() as s:
        now = datetime.now(UTC)
        generation = await audience_facts.publish_facts(
            s, tenant_id=world.tenant, rooms={}, now=now, fresh_until=now + timedelta(hours=1)
        )
        await raw_facts.replace_raw_facts(
            s, tenant_id=world.tenant, facts=both, generation=generation, now=now
        )


@pytest.mark.parametrize("sign_in_in", ["core", "ops"])
async def test_a_saved_key_and_a_sign_in_for_everyone_that_collide_reach_nothing_anywhere(
    named: _Named, monkeypatch: pytest.MonkeyPatch, sign_in_in: str
) -> None:
    """On, at a place with no room that reaches two Spaces, a saved key in one and a sign-in
    for everyone in the other for the same server collide: every reader (a call's key, its
    rows, the here card's servers, the relay's bearer, the hidden servers) finds no
    credential, as the relay does. Before the sign-in is saved, each reaches the key."""
    from daimon.testing.crypto import make_fernet

    fernet, agent = make_fernet(), uuid.uuid4()
    await _ana_in_both(named)
    key_in = "ops" if sign_in_in == "core" else "core"
    await _save_server_tokens(named, fernet, ((key_in, CORE_MCP, "core-token", False),))
    _grants_for(monkeypatch, CORE_MCP)
    dm = _KeyReads(
        named, fernet, agent, _switch_of(ON), space_reads.at(_call(named, room=None)), named.ana
    )
    assert await dm.keys() == {(CORE_MCP, "core-token")}, "alone, the saved key is reached"
    assert await dm.token(CORE_MCP) == "core-token"
    await _save_shared_sign_in(named, sign_in_in, CORE_MCP, "everyone-token")
    assert await dm.keys() == set(), "a call's key"
    assert await dm.rows() == set()
    assert await dm.urls() == frozenset(), "the here card's servers with a key"
    assert await dm.token(CORE_MCP) is None, "the relay's bearer"
    assert await dm.hidden({"core": CORE_MCP}) == {"core"}, "no shared credential opens it"


def test_a_vaults_name_covers_what_the_resolver_reads_besides_the_keys() -> None:
    """A vault's name (`reach_key`) tells apart every place the resolver answers differently
    for the same keys: the Spaces in reach and their order, a room kept apart, a place with
    no room that reaches more than its room would, the person's own sign-ins. A place that
    reaches only the workspace's own Space, where others read, keeps today's vault (None),
    with or without a room; one that reaches no Space has the empty vault. No names."""
    from daimon.core.space_access import WORKSPACE, NoRoom, Place, Room, Spaces, Standing

    tenant, workspace, a, b = (uuid.uuid4() for _ in range(4))
    spaces = Spaces(workspace, pinned={"kept": a}, named={"a": a, "b": b})

    def key(room: Room | NoRoom, standing: tuple[str, ...], *, hide: bool = True) -> str | None:
        place = Place(tenant, "discord", room, uuid.uuid4(), hide, Standing(standing), known=True)
        return space_reads.reach_key(place, spaces, hide_personal=hide)

    dm = NoRoom("a private chat")
    assert key(Room("r"), (WORKSPACE,)) is None, "a room of the workspace keeps today's vault"
    assert key(dm, (WORKSPACE,)) is None, "the resolver answers it as the room above"
    assert key(Room("r"), ()) == key(dm, ()) == space_reads.NOTHING
    distinct = {
        "a then b": key(dm, ("a", "b")),
        "b then a": key(dm, ("b", "a")),
        "a room of a": key(Room("r"), ("a",)),
        "a room kept apart in a": key(Room("kept"), (WORKSPACE,)),
        "a with no room": key(dm, ("a",)),
        "own sign-ins in a room of a": key(Room("r"), ("a",), hide=False),
        "own sign-ins in the workspace": key(Room("r"), (WORKSPACE,), hide=False),
        "own sign-ins and no Space": key(dm, (), hide=False),
    }
    assert len(set(distinct.values())) == len(distinct), distinct
    assert None not in distinct.values() and space_reads.NOTHING not in distinct.values()
    assert all(re.fullmatch(r"[0-9a-f]{20}", str(k)) for k in distinct.values())
    assert key(dm, ("a", "b")) == distinct["a then b"], "the same reach, the same vault"


async def _vault_holds(
    world: _Named, fernet: Any, reach: space_reads.KeyReach, agent: uuid.UUID, person: Any
) -> dict[str, str]:
    """What a vault filled at `reach` holds, per tool server: a saved key or a sign-in."""
    from daimon.core.github_credentials import decrypt_token
    from daimon.core.mcp_server_url import canonical_mcp_url

    async with world.sessions() as s:
        saved, sign_ins = await space_reads.vault_contents(
            s, fernet, reach=reach, tenant_id=world.tenant, agent_id=agent, account_id=person
        )
    held = {canonical_mcp_url(k.mcp_server_url): k.token for k in saved}
    for row in sign_ins:
        assert canonical_mcp_url(row.server_url) not in held, "one credential per server"
        held[canonical_mcp_url(row.server_url)] = decrypt_token(fernet, row.access_token_encrypted)
    return held


async def _random_keys(world: _Named, fernet: Any, rng: Any) -> set[str]:
    """Replace every key and sign-in with a random set over the four tool servers: saved
    keys (shared across Spaces or not), sign-ins for everyone and Ana's own, in any Space.
    The servers with a key saved in the workspace's Space: an agent's own (it moved to no
    Space, `space_access.agent_space_keys`)."""
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from sqlalchemy import delete

    async with world.sessions.begin() as s:
        for model in (AgentMcpCredential, ConnectorToken):
            await s.execute(delete(model).where(model.tenant_id == world.tenant))
    spaces = ("core", "ops", "workspace")
    agents: set[str] = set()
    for url in (CORE_MCP, OPS_MCP, ALL_MCP, KEPT_MCP):
        keys = rng.sample(spaces, rng.randint(0, 2))
        if "workspace" in keys:
            agents.add(url)
        await _save_server_tokens(
            world,
            fernet,
            tuple((space, url, f"key-{space}-{url}", rng.random() < 0.3) for space in keys),
        )
        for space in rng.sample(spaces, rng.choice((0, 0, 1))):
            await _save_shared_sign_in(world, space, url, f"everyone-{space}-{url}")
        if rng.random() < 0.4:
            space = rng.choice(spaces)
            await _save_shared_sign_in(world, space, url, f"ana-{space}-{url}", person=world.ana)
    return agents


@pytest.mark.parametrize("ana_in_both", [False, True])
async def test_a_vault_holds_exactly_the_keys_a_call_at_its_place_reads(
    named: _Named, monkeypatch: pytest.MonkeyPatch, ana_in_both: bool
) -> None:
    """For generated keys and places, a session's vault (`key_reach`, `vault_contents`)
    holds, per tool server, the credential a call there sends (`server_token`), save a
    sign-in for everyone, which the relay sends and no vault holds; its servers with a
    shared key are the call's; and its name (`KeyReach.key`) never moves with the keys."""
    import random

    from daimon.core.mcp_server_url import canonical_mcp_url
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]

    async with named.sessions() as s:
        fernet = _cipher(s)  # the one the sign-ins are kept with, so a call opens them
    agent, rng = uuid.uuid4(), random.Random(ana_in_both)
    if ana_in_both:
        await _ana_in_both(named)
    urls = (CORE_MCP, OPS_MCP, ALL_MCP, KEPT_MCP)
    servers = {"core": CORE_MCP, "ops": OPS_MCP, "all": ALL_MCP, "kept": KEPT_MCP}
    _grants_for(monkeypatch, *urls)
    calls = {
        "core's room": (_call(named, room=CORE_ROOM), False),
        "ops's room": (_call(named, room=OPS_ROOM, ben=True), False),
        "a room outside every Space": (_call(named, room=GENERAL), False),
        "Ana's private chat": (_call(named, room=None), False),
        "Ben's private chat": (_call(named, room=None, ben=True), False),
        "a thread shared in core's room": (_call(named, room=CORE_ROOM), True),
        "unknown": (CallPlace.unknown(named.tenant, "discord"), False),
    }
    names: dict[str, str | None] = {}
    seen = {"lost": False, "a sign-in": False, "a saved key": False}
    for _ in range(4):
        agents = await _random_keys(named, fernet, rng)
        for name, (call, shared_only) in calls.items():
            place, person = space_reads.at(call), call.person or named.ana
            reach = await space_reads.key_reach(
                named.sessions,
                tenant_id=named.tenant,
                agent_id=agent,
                servers=servers,
                switch=_switch_of(ON),
                place=place,
                shared_only=shared_only,
            )
            assert names.setdefault(name, reach.key) == reach.key, f"{name}: keys moved its name"
            held = await _vault_holds(named, fernet, reach, agent, None if shared_only else person)
            on = _KeyReads(named, fernet, agent, _switch_of(ON), place, person)
            reached: set[str] = set()
            for url in urls:
                sent = await on.token(url, hide_personal=shared_only or call.hide_personal)
                kept = None if sent is None or sent.startswith("everyone-") else sent
                assert held.get(canonical_mcp_url(url)) == kept, (name, url)
                reached |= {url} if sent is not None else set()
            lost = {n for n, url in servers.items() if url in agents and url not in reached}
            assert set(reach.lost) == lost, name
            seen["lost"] |= bool(lost)
            seen["a sign-in"] |= bool(reach.sign_ins)
            seen["a saved key"] |= bool(reach.saved)
            assert reach.shared_urls == await on.urls(), name
            hidden = await space_reads.vault_hidden_names(
                named.sessions,
                reach=reach,
                tenant_id=named.tenant,
                agent_id=agent,
                account_id=person,
                server_urls=servers,
            )
            assert hidden == await on.hidden(servers) | set(reach.lost), name
    assert all(seen.values()), f"the generated keys reached no case: {seen}"
    assert names["unknown"] == names["a room outside every Space"] == space_reads.NOTHING
    # A thread shared in a room reads as the room does (others read both); its vault is the
    # owner's shared one (`mcp_vault.shared_vault_name`), never a person's.
    assert names["a thread shared in core's room"] == names["core's room"]
    assert len(set(names.values()) - {space_reads.NOTHING}) == 4, names


async def test_a_reused_vault_loses_a_key_its_place_no_longer_reaches(named: _Named) -> None:
    """At the provider (the fake vault): a session kept across a key's removal keeps its
    vault, whose name (`KeyReach.key`) does not move with the keys. Filled again at the
    same place before its next turn, it no longer holds the removed key, and keeps the
    rest. This is the vault a continued session mounts (`mirror_continued_session`)."""
    from daimon.core._models import AgentMcpCredential
    from daimon.core.agent_mcp_credentials import mirror_stored_credentials
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]
    from mux.contracts.ids import Scope
    from sqlalchemy import delete

    from .mcp_oauth.test_vault_races import FakeVault

    async with named.sessions() as s:
        fernet = _cipher(s)
    agent, vault = uuid.uuid4(), FakeVault([])
    await _save_server_tokens(
        named,
        fernet,
        (("core", CORE_MCP, "core-token", False), ("core", ALL_MCP, "all-token", False)),
    )
    servers = {"core": CORE_MCP, "all": ALL_MCP}

    async def fill() -> space_reads.KeyReach:
        reach = await space_reads.key_reach(
            named.sessions,
            tenant_id=named.tenant,
            agent_id=agent,
            servers=servers,
            switch=_switch_of(ON),
            place=space_reads.at(_call(named, room=CORE_ROOM)),
        )
        await mirror_stored_credentials(
            vault.client(),
            sessionmaker=named.sessions,
            fernet=fernet,
            tenant_id=named.tenant,
            agent_id=agent,
            lock_account_id=named.ana,
            vault_id="vlt_1",
            scope=Scope.legacy_host_authorized(call_site="test"),
            reach=reach,
        )
        return reach

    def held() -> set[str]:
        return {cred["auth"]["mcp_server_url"] for cred in vault.creds.values()}

    before = await fill()
    assert held() == {CORE_MCP, ALL_MCP}
    async with named.sessions.begin() as s:
        await s.execute(
            delete(AgentMcpCredential).where(
                AgentMcpCredential.tenant_id == named.tenant,
                AgentMcpCredential.mcp_server_url == CORE_MCP,
            )
        )
    after = await fill()
    assert after.key == before.key, "the same vault: the session is kept"
    assert held() == {ALL_MCP}, "the removed key left the reused vault; the other stayed"


@pytest.mark.parametrize(
    ("case", "still_reached"),
    [
        ("a private chat at the flip, no named Space", True),
        ("a thread in core's room, its keys moved into core", True),
        ("a room outside every Space", False),
        ("a key removed since", False),
        ("a copy Daimon did not stamp", False),
        ("a copy stamped before its row was", False),
        ("the provider won't list the vault", False),
        ("no value for the switch", False),
        # Its keys file, by the stamp its record holds against the place's file now.
        ("a keys file the same as the place's", True),
        ("a keys file holding a key out of reach", False),
        ("a keys file the record does not stamp", False),
        ("no record of its keys file", False),
    ],
)
async def test_a_checkpoint_runs_only_where_every_key_the_old_vault_holds_is_still_reached(
    named: _Named, case: str, still_reached: bool
) -> None:
    """A replaced session's checkpoint turn sends with the keys its vault and its keys file
    hold. Read from what the mirror reads (the provider's vault against the resolver's
    answer here, `held_keys_still_reached`), per server and key: at Spaces' flip a private
    chat in a workspace that names no Space, and a room whose keys moved with its agent into
    its Space, still reach every key (the working files carry); a room outside every Space,
    a removed key, or old contents Daimon can't know do not (the conversation alone). The
    keys file counts by its stamp: the place's file now, or none mounted; a file that
    differs, or one its record does not stamp, does not."""
    import httpx
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from daimon.core.agent_mcp_credentials import (
        METADATA_ROW_KEY,
        NO_KEYS_FILE,
        KeysFileHeld,
        held_keys_still_reached,
        mirror_stored_credentials,
    )
    from daimon.core.github_credentials import encrypt_token
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]
    from daimon.testing.ma_models import ma_agent
    from mux.contracts.ids import Scope
    from mux.testing.drivers.anthropic.ma import build_fake_anthropic
    from mux.testing.drivers.anthropic.ma_models import ma_session
    from sqlalchemy import delete

    from .mcp_oauth.test_vault_races import FakeVault

    async with named.sessions() as s:
        fernet = _cipher(s)
    agent, vault = uuid.uuid4(), FakeVault([])
    no_named = case.startswith("a private chat")
    if no_named:
        async with named.sessions.begin() as s:
            await set_access_policy(s, tenant_id=named.tenant, policy=TenantAccessPolicy())
            await put_named_spaces(s, tenant_id=named.tenant, rooms={})
    # The agent's own keys, which the Spaces build moved beside it into a Space.
    home = "workspace" if no_named else "core"
    await _save_server_tokens(named, fernet, ((home, CORE_MCP, "core-token", False),), agent=agent)
    if no_named:
        now = datetime.now(UTC)
        async with named.sessions.begin() as s:
            s.add(
                ConnectorToken(
                    tenant_id=named.tenant,
                    account_id=named.ana,
                    agent_id=agent,
                    space_id=workspace_space_id(named.tenant),
                    server_url=ALL_MCP,
                    access_token_encrypted=encrypt_token(fernet, "ana-all"),
                    refresh_token_encrypted=None,
                    token_endpoint="https://vendor.example/token",
                    client_id="client",
                    client_secret_encrypted=None,
                    token_endpoint_auth_method="none",
                    refresh_owner="daimon",
                    expires_at=None,
                    created_at=now,
                    updated_at=now,
                )
            )
    scope = Scope.legacy_host_authorized(call_site="test")
    # The old session's vault, as Spaces Off filled it: the agent's keys and Ana's sign-ins.
    await mirror_stored_credentials(
        vault.client(),
        sessionmaker=named.sessions,
        fernet=fernet,
        tenant_id=named.tenant,
        agent_id=agent,
        lock_account_id=named.ana,
        vault_id="vlt_1",
        scope=scope,
        reach=space_reads.BY_AGENT,
    )
    held = {cred["auth"]["type"] for cred in vault.creds.values()}
    assert held == ({"static_bearer", "mcp_oauth"} if no_named else {"static_bearer"})
    if case == "a key removed since":
        async with named.sessions.begin() as s:
            await s.execute(
                delete(AgentMcpCredential).where(AgentMcpCredential.tenant_id == named.tenant)
            )
    if case == "a copy Daimon did not stamp":
        for cred in vault.creds.values():
            cred["metadata"] = {}
    if case == "a copy stamped before its row was":
        for cred in vault.creds.values():
            cred["metadata"].pop(METADATA_ROW_KEY, None)
    room = {"a room outside every Space": GENERAL}.get(case, None if no_named else CORE_ROOM)
    reach = await space_reads.key_reach(
        named.sessions,
        tenant_id=named.tenant,
        agent_id=agent,
        servers={"core": CORE_MCP, "all": ALL_MCP},
        switch=_switch_of(ON),
        place=space_reads.at(_call(named, room=room)),
    )
    if no_named:
        assert reach.key is not None, "the own-sign-ins flag alone names another vault"
    if case == "no value for the switch":
        reach = space_reads.KeyReach("none", space_reads.NOTHING)
    client = vault.client()
    if case == "the provider won't list the vault":
        client = build_fake_anthropic(
            lambda _request: httpx.Response(
                403, json={"type": "error", "error": {"type": "permission_error", "message": "no"}}
            )
        )
    old = ma_session(
        id="ses_old",
        agent=ma_agent(
            id="agent_x",
            mcp_servers=[
                {"name": "core", "type": "url", "url": CORE_MCP},
                {"name": "all", "type": "url", "url": ALL_MCP},
            ],
        ),
        vault_ids=["vlt_1"],
    )

    keys_file, reached = {
        "a keys file the same as the place's": (KeysFileHeld(True, "stamp-a"), "stamp-a"),
        "a keys file holding a key out of reach": (KeysFileHeld(True, "stamp-a"), "stamp-b"),
        "a keys file the record does not stamp": (KeysFileHeld(True), "stamp-a"),
        "no record of its keys file": (None, None),
    }.get(case, (NO_KEYS_FILE, None))
    decided = await held_keys_still_reached(
        client,
        session=old,
        reach=reach,
        keys_file=keys_file,
        reached_keys_file=reached,
        sessionmaker=named.sessions,
        tenant_id=named.tenant,
        agent_id=agent,
        account_id=named.ana,
        scope=scope,
    )

    assert decided is still_reached


@pytest.mark.parametrize(
    ("case", "still_reached"),
    [
        ("another Space's key for the server, at the same version", False),
        ("the same key, where it is kept", True),
        ("a saved key at GitHub's address, out of reach", False),
        ("GitHub's credential Daimon made, beside a key still reached", True),
    ],
)
async def test_a_checkpoint_tells_saved_keys_by_their_row_and_github_s_by_its_maker(
    named: _Named, case: str, still_reached: bool
) -> None:
    """Which saved key a copy is, is its row (`METADATA_ROW_KEY`), never its server and
    version: two Spaces' keys for one server saved at the same moment are told apart. A
    saved key at GitHub's address is compared like any other; only the GitHub credential
    Daimon made for the session is left out, by its mark (`mcp_vault.GITHUB_SOURCE`)."""
    from daimon.core._models import AgentMcpCredential
    from daimon.core.agent_mcp_credentials import (
        NO_KEYS_FILE,
        held_keys_still_reached,
        mirror_stored_credentials,
    )
    from daimon.core.mcp_vault import GITHUB_COPILOT_MCP_URL, add_github_copilot_credential
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]
    from daimon.testing.ma_models import ma_agent
    from mux.contracts.ids import Scope
    from mux.testing.drivers.anthropic.ma_models import ma_session
    from sqlalchemy import update

    from .mcp_oauth.test_vault_races import FakeVault

    async with named.sessions() as s:
        fernet = _cipher(s)
    agent, vault = uuid.uuid4(), FakeVault([])
    github = "GitHub" in case
    url = GITHUB_COPILOT_MCP_URL if case.startswith("a saved key at GitHub") else CORE_MCP
    await _save_server_tokens(
        named, fernet, (("core", CORE_MCP, "core-token", False), ("ops", url, "ops-token", False))
    )
    async with named.sessions.begin() as s:
        # Saved at the same moment: the version alone can't tell the two keys apart.
        await s.execute(
            update(AgentMcpCredential)
            .where(AgentMcpCredential.tenant_id == named.tenant)
            .values(updated_at=datetime(2026, 12, 1, tzinfo=UTC))
        )
    scope = Scope.legacy_host_authorized(call_site="test")
    servers = {"core": CORE_MCP, "github": GITHUB_COPILOT_MCP_URL}

    async def reach_in(room: str) -> space_reads.KeyReach:
        return await space_reads.key_reach(
            named.sessions,
            tenant_id=named.tenant,
            agent_id=agent,
            servers=servers,
            switch=_switch_of(ON),
            place=space_reads.at(_call(named, room=room, ben=room == OPS_ROOM)),
        )

    # The old session's vault, filled where it was made.
    made_in = CORE_ROOM if case.startswith("GitHub's") else OPS_ROOM
    await mirror_stored_credentials(
        vault.client(),
        sessionmaker=named.sessions,
        fernet=fernet,
        tenant_id=named.tenant,
        agent_id=agent,
        lock_account_id=named.ana,
        vault_id="vlt_1",
        scope=scope,
        reach=await reach_in(made_in),
    )
    if case.startswith("GitHub's"):
        await add_github_copilot_credential(
            vault.client(), vault_id="vlt_1", token="made-token", scope=scope
        )
    held = {cred["auth"]["mcp_server_url"] for cred in vault.creds.values()}
    assert (GITHUB_COPILOT_MCP_URL in held) is github
    old = ma_session(
        id="ses_old",
        agent=ma_agent(
            id="agent_x",
            mcp_servers=[{"name": n, "type": "url", "url": u} for n, u in servers.items()],
        ),
        vault_ids=["vlt_1"],
    )

    decided = await held_keys_still_reached(
        vault.client(),
        session=old,
        reach=await reach_in(OPS_ROOM if case.startswith("the same key") else CORE_ROOM),
        keys_file=NO_KEYS_FILE,
        reached_keys_file=None,
        sessionmaker=named.sessions,
        tenant_id=named.tenant,
        agent_id=agent,
        account_id=named.ana,
        scope=scope,
    )

    assert decided is still_reached


class _Vaults:
    """Several provider vaults, each a `FakeVault` (one credential per server) under its
    own id and name; the session mounts some of them."""

    def __init__(self, named: dict[str, str]) -> None:
        from .mcp_oauth.test_vault_races import FakeVault

        self.names = named
        self.vaults = {vault_id: FakeVault([]) for vault_id in named}

    async def handler(self, request: Any) -> Any:
        import httpx
        from daimon.testing.shared_helpers import vault_obj

        parts = request.url.path.split("/")
        if parts[:3] != ["", "v1", "vaults"] or len(parts) < 4:
            raise AssertionError(f"unexpected call: {request.method} {request.url.path}")
        vault_id = parts[3]
        if len(parts) == 4 and request.method == "GET":
            stamp = f"2026-12-0{sorted(self.names).index(vault_id) + 1}T00:00:00Z"
            return httpx.Response(200, json=vault_obj(vault_id, self.names[vault_id], stamp))
        # The fake answers for its own id: the path is read as that vault's.
        path = "/".join(["", "v1", "vaults", "vlt_1", *parts[4:]])
        forwarded = httpx.Request(
            request.method, request.url.copy_with(path=path), content=request.content
        )
        return await self.vaults[vault_id].handler(forwarded)

    def client(self) -> Any:
        import httpx
        from anthropic import AsyncAnthropic

        http_client = httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler), base_url="https://api.anthropic.com"
        )
        return AsyncAnthropic(api_key="test", http_client=http_client, max_retries=0)

    def held(self, vault_id: str) -> set[str]:
        return {c["auth"]["mcp_server_url"] for c in self.vaults[vault_id].creds.values()}


async def _continued(
    named: _Named, vaults: _Vaults, mounted: list[str], *, account: uuid.UUID | None, **kw: Any
) -> tuple[Any, Any]:
    """Core's two keys saved, a session of an agent at core's room mounting `mounted`, and
    a call that continues it (`mirror_continued_session`)."""
    from daimon.core.agent_mcp_credentials import mirror_continued_session
    from daimon.core.defaults.metadata import MA_METADATA_KEY_ACCOUNT
    from daimon.core.mcp_vault import KEY_REACH_METADATA_KEY
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]
    from daimon.testing.ma_models import ma_agent
    from mux.testing.drivers.anthropic.ma_models import ma_session

    async with named.sessions() as s:
        fernet = _cipher(s)
    agent: uuid.UUID = kw["agent"]
    servers = {"core": CORE_MCP, "all": ALL_MCP}
    reach = await space_reads.key_reach(
        named.sessions,
        tenant_id=named.tenant,
        agent_id=agent,
        servers=servers,
        switch=_switch_of(ON),
        place=space_reads.at(_call(named, room=CORE_ROOM)),
    )
    metadata = {KEY_REACH_METADATA_KEY: reach.key} if reach.key is not None else {}
    if account is not None:
        metadata[MA_METADATA_KEY_ACCOUNT] = str(account)
    session = ma_session(
        id="ses_continued",
        agent=ma_agent(
            id="agent_x",
            mcp_servers=[{"name": n, "type": "url", "url": u} for n, u in servers.items()],
        ),
        vault_ids=mounted,
        metadata=metadata,
    )

    async def go_on() -> None:
        await mirror_continued_session(
            vaults.client(),
            session=session,
            reach=reach,
            sessionmaker=named.sessions,
            fernet=fernet,
            mcp=kw.get("mcp"),
            tenant_id=named.tenant,
            agent_id=agent,
            account_id=account,
            now=lambda: datetime.now(UTC),
        )

    return reach, go_on


async def _remove_core_key(named: _Named) -> None:
    from daimon.core._models import AgentMcpCredential
    from sqlalchemy import delete

    async with named.sessions.begin() as s:
        await s.execute(
            delete(AgentMcpCredential).where(
                AgentMcpCredential.tenant_id == named.tenant,
                AgentMcpCredential.mcp_server_url == CORE_MCP,
            )
        )


async def _save_core_keys(named: _Named) -> None:
    from daimon.core.stores.agent_files import _cipher  # pyright: ignore[reportPrivateUsage]

    async with named.sessions() as s:
        fernet = _cipher(s)
    await _save_server_tokens(
        named,
        fernet,
        (("core", CORE_MCP, "core-token", False), ("core", ALL_MCP, "all-token", False)),
    )


async def test_a_shared_room_s_continued_session_loses_a_removed_key_before_it_sends(
    named: _Named,
) -> None:
    """A shared room's session carries no account (`turn.prepare`), and its vault is the
    thread's own, whose owner Daimon's binding record confirms
    (`shared_threads.bound_shared_owners`). Continued without being composed again
    (`daimon run`, a workflow step), the vault it mounts is filled again as its owner's
    before anything is sent: a key removed since is gone from it, and the rest stay."""
    from daimon.core._models import ProviderBindingSlot
    from daimon.core.mcp_vault import shared_vault_name
    from daimon.core.shared_threads import shared_owner, shared_slot

    await _save_core_keys(named)
    thread = ("discord", CORE_ROOM, "760000000000000099")
    async with named.sessions.begin() as s:
        s.add(
            ProviderBindingSlot(
                binding_id="b-shared",
                tenant_id=named.tenant,
                platform=thread[0],
                channel_id=thread[1],
                thread_id=thread[2],
                account_id=None,
                generation=1,
            )
        )
    owner, agent = shared_owner(shared_slot(named.tenant, *thread)), uuid.uuid4()
    vaults = _Vaults({"vlt_1": ""})
    reach, go_on = await _continued(named, vaults, ["vlt_1"], account=None, agent=agent)
    vaults.names["vlt_1"] = shared_vault_name(owner, agent, reach.key)

    await go_on()
    assert vaults.held("vlt_1") == {CORE_MCP, ALL_MCP}, "filled as the thread's, no account"
    await _remove_core_key(named)
    await go_on()
    assert vaults.held("vlt_1") == {ALL_MCP}, "the removed key left before anything was sent"


async def test_a_continued_session_s_own_vault_is_filled_not_another_of_its_name(
    named: _Named, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two vaults can share a name (`mcp_vault._find_vault_by_name` picks the oldest). A
    continued session's vault is filled by the id it mounts, its Daimon credential renewed
    there: a key removed since leaves the vault the session sends with."""
    from daimon.core import agent_mcp_credentials
    from daimon.core.config import McpSettings
    from pydantic import SecretStr

    await _save_core_keys(named)
    renewed: list[str] = []

    async def renew(*_: object, **kwargs: Any) -> None:
        renewed.append(kwargs["vault_id"])

    monkeypatch.setattr(agent_mcp_credentials, "refresh_agent_mcp_vault", renew)
    agent = uuid.uuid4()
    vaults = _Vaults({"vlt_a_older": "", "vlt_b_mounted": ""})
    mcp = McpSettings(public_url="https://daimon.example/mcp", jwt_secret=SecretStr("s" * 32))
    reach, go_on = await _continued(
        named, vaults, ["vlt_b_mounted"], account=named.ana, agent=agent, mcp=mcp
    )
    name = f"daimon-mcp:{named.ana}:{agent}:reach:{reach.key}"
    vaults.names.update({"vlt_a_older": name, "vlt_b_mounted": name})

    await go_on()
    assert vaults.held("vlt_b_mounted") == {CORE_MCP, ALL_MCP}
    await _remove_core_key(named)
    await go_on()
    assert vaults.held("vlt_b_mounted") == {ALL_MCP}, "the mounted one lost the removed key"
    assert vaults.held("vlt_a_older") == set(), "the other of its name is never touched"
    assert renewed == ["vlt_b_mounted", "vlt_b_mounted"], "its own Daimon credential renewed"


@pytest.mark.parametrize(
    ("beside", "refused"),
    [
        ("the session's GitHub vault", False),
        ("a vault of no kind Daimon makes, holding a saved key's copy", True),
        ("a person's vault no record of Daimon's confirms", True),
        ("a shared thread's vault for no thread still bound", True),
    ],
)
async def test_a_continued_session_is_refused_beside_a_vault_daimon_can_t_classify(
    named: _Named, beside: str, refused: bool
) -> None:
    """Every vault a continued session mounts is one of the kinds Daimon makes, its owner
    confirmed by Daimon's own records, or the session is refused before anything is
    written to a vault or sent. The GitHub vault a session gets holds no saved key (a
    repository token, GitHub's credential and Daimon's, each by what it is) and needs no
    refill."""
    from daimon.core.agent_mcp_credentials import METADATA_VERSION_KEY
    from daimon.core.mcp_vault import GITHUB_SOURCE, SOURCE_METADATA_KEY, shared_vault_name

    await _save_core_keys(named)
    agent = uuid.uuid4()
    vaults = _Vaults({"vlt_mine": "", "vlt_beside": ""})
    reach, go_on = await _continued(
        named, vaults, ["vlt_mine", "vlt_beside"], account=named.ana, agent=agent
    )
    vaults.names["vlt_mine"] = f"daimon-mcp:{named.ana}:{agent}:reach:{reach.key}"
    other = vaults.vaults["vlt_beside"].creds

    def put(cred_id: str, auth: dict[str, Any], metadata: dict[str, str]) -> None:
        other[cred_id] = {
            "id": cred_id,
            "type": "vault_credential",
            "vault_id": "vlt_1",
            "auth": auth,
            "metadata": metadata,
            "display_name": None,
            "created_at": "2026-12-01T00:00:00Z",
            "updated_at": "2026-12-01T00:00:00Z",
            "archived_at": None,
        }

    static = {"type": "static_bearer", "mcp_server_url": CORE_MCP}
    if beside == "the session's GitHub vault":
        vaults.names["vlt_beside"] = f"github-session:{uuid.uuid4()}"
        put(
            "c_repo",
            {
                "type": "environment_variable",
                "secret_name": "GH_TOKEN",
                "networking": {"type": "limited", "allowed_hosts": ["github.com"]},
                "injection_location": {"header": True, "body": False},
            },
            {},
        )
        put(
            "c_github",
            {"type": "static_bearer", "mcp_server_url": "https://api.githubcopilot.com/mcp"},
            {SOURCE_METADATA_KEY: GITHUB_SOURCE},
        )
        put(
            "c_daimon",
            {"type": "static_bearer", "mcp_server_url": "https://daimon.example/mcp"},
            {"daimon_chat_identity": str(agent)},
        )
    elif beside.startswith("a vault of no kind"):
        vaults.names["vlt_beside"] = "kept-by-someone"
        put("c_copy", static, {METADATA_VERSION_KEY: "2026-12-01T00:00:00+00:00"})
    elif beside.startswith("a person's vault"):
        vaults.names["vlt_beside"] = f"daimon-mcp:{uuid.uuid4()}:{agent}:reach:{reach.key}"
    else:
        vaults.names["vlt_beside"] = shared_vault_name(uuid.uuid4(), agent, reach.key)

    if refused:
        with pytest.raises(space_reads.KeysNotRefreshed):
            await go_on()
        assert all(not v.writes for v in vaults.vaults.values()), "nothing written to a vault"
        return
    await go_on()
    assert vaults.held("vlt_mine") == {CORE_MCP, ALL_MCP}
    assert not vaults.vaults["vlt_beside"].writes, "the GitHub vault is left as it is"


@pytest.mark.parametrize(
    "unknown",
    ["unknown", "no snapshot", "a snapshot without the switch", "a failed read", "no workspace"],
)
async def test_a_switch_with_no_value_reaches_no_key_and_never_asks_the_place(
    named: _Named, monkeypatch: pytest.MonkeyPatch, unknown: str
) -> None:
    """A switch whose value Daimon does not have is never Off for a key: every key read
    reaches no shared key (not the agent's, which the read by agent would hand out), asks
    no place and reads no key row. Covers a call's key, the tool-list read (annotations)
    and the here card's servers."""
    from daimon.core.features import snapshot
    from daimon.core.mcp_tool_annotations import agent_mcp_token_for
    from daimon.testing.crypto import make_fernet

    fernet, agent = make_fernet(), uuid.uuid4()
    await _save_server_tokens(
        named, fernet, (("core", CORE_MCP, "core-token", False),), agent=agent
    )
    _grants_for(monkeypatch, CORE_MCP)

    async def broken(*_: object, **__: object) -> FeatureSnapshot:
        raise RuntimeError("the feature read failed")

    if unknown == "a failed read":
        monkeypatch.setattr(snapshot, "resolve_features", broken)
    place = FeaturePlace(named.tenant, "discord")
    switch = {
        "unknown": lambda: space_reads.Switch.unknown("a test"),
        "no snapshot": lambda: space_reads.Switch.of(None),
        "a snapshot without the switch": lambda: space_reads.Switch.of(
            FeatureSnapshot(place, 0, {})
        ),
        "a failed read": lambda: space_reads.Switch.read(
            named.sessions, None, tenant_id=named.tenant, platform="discord"
        ),
        "no workspace": lambda: space_reads.Switch.read(
            named.sessions, None, tenant_id=uuid.uuid4(), platform=None
        ),
    }[unknown]()
    assert await switch.state() == "unreadable" and not await switch.on()
    reads = _KeyReads(named, fernet, agent, switch, _never_placed, named.ana)
    statements: list[str] = []

    def count(*args: Any) -> None:
        statements.append(str(args[2]))

    engine = cast("AsyncEngine", named.sessions.kw["bind"]).sync_engine
    event.listen(engine, "before_cursor_execute", count)
    try:
        assert await reads.keys() == set(), "a call's key"
        assert await reads.rows() == set()
        assert await reads.urls() == frozenset(), "the here card's servers with a key"
        assert await reads.token(CORE_MCP) is None, "the relay's bearer"
        token_for = agent_mcp_token_for(
            named.sessions,
            fernet=fernet,
            tenant_id=named.tenant,
            agent_id=agent,
            switch=switch,
            place=_never_placed,
        )
        assert await token_for(CORE_MCP) is None, "a tool-list read sends no key"
        assert await space_reads.key_mode(switch) == "none"
        keyed = [s for s in statements if "agent_mcp_credentials" in s or "connector_tokens" in s]
        assert keyed == [], "no key row is read"
        assert await reads.hidden({"core": CORE_MCP}) == {"core"}, "no shared key opens it"
    finally:
        event.remove(engine, "before_cursor_execute", count)
    text = space_reads.unknown_key_text("linear")
    assert text == switch_unread_refusal("linear"), "one wording with a held tool rule"
    assert SWITCH_UNREAD_WHAT in text and SWITCH_UNREAD_STEP in text and "linear" in text
    assert str(space_reads.KeysUnknown("linear")) == text


async def test_resaving_a_key_changes_whether_other_spaces_reach_it(named: _Named) -> None:
    """A key re-saved as shared across Spaces, or as not, takes its new sharing with its
    new value: a room of another Space starts, or stops, reaching it."""
    elsewhere = _call(named, room=OPS_ROOM, ben=True)
    await _save_keys(named, (("workspace", MAILCHIMP, "first", True),))
    assert await _key(named, elsewhere, MAILCHIMP) == {"api_key": "first"}
    await _save_keys(named, (("workspace", MAILCHIMP, "second", False),))
    assert await _key(named, elsewhere, MAILCHIMP) == _no_key(kept_apart=True)
    await _save_keys(named, (("workspace", MAILCHIMP, "third", True),))
    assert await _key(named, elsewhere, MAILCHIMP) == {"api_key": "third"}


def _no_key(*, kept_apart: bool) -> Any:
    from daimon.core.key_home import NoKey

    return NoKey(kept_apart=kept_apart)


def _changed_at(version: str) -> datetime:
    return datetime.fromisoformat(version.removeprefix("oauth:").partition("@")[2])


async def test_each_write_leaves_a_new_version_when_the_clock_reads_no_later(
    named: _Named,
) -> None:
    """A saved copy whose change time is ahead of the clock (as two writes in one clock
    tick would leave) still gets a new, later version from each write: a renewal, a
    person's renewal and a re-save."""
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from daimon.core.key_home import replace_key
    from sqlalchemy import update

    await _save_keys(named, (("core", DUB, "one", False),))
    await _save_sign_in(named, named.ana, HUBSPOT, "ana-one")
    ahead = datetime.now(UTC) + timedelta(days=1)
    async with named.sessions.begin() as s:
        for table in (AgentMcpCredential, ConnectorToken):
            await s.execute(
                update(table).where(table.tenant_id == named.tenant).values(updated_at=ahead)
            )
    for ask, integration, values in (
        (_call(named, room=CORE_ROOM), DUB, {"api_key": "two"}),
        (_call(named, room=None), HUBSPOT, {"access_token": "ana-two"}),
    ):
        old = await _key_saved(named, ask, integration)
        async with named.sessions() as s, s.begin():
            assert await replace_key(s, ask, integration, old, values)
        new = await _key_saved(named, ask, integration)
        assert _changed_at(old.version) == ahead
        assert _changed_at(new.version) == ahead + timedelta(microseconds=1)
    await _save_keys(named, (("core", DUB, "three", False),))
    third = await _key_saved(named, _call(named, room=CORE_ROOM), DUB)
    assert _changed_at(third.version) == ahead + timedelta(microseconds=2)


# ---- The .env keys (`space_reads.env_rows`, `env_file`) ----------------------------------------


async def _save_env(
    sessions: async_sessionmaker[AsyncSession],
    tenant: uuid.UUID,
    rows: tuple[tuple[uuid.UUID, uuid.UUID | None, str, str, bool], ...],
) -> None:
    """(agent, Space or None, name, value, shared across Spaces): stored `.env` keys."""
    from daimon.core._models import AgentFile
    from daimon.core.stores.agent_files import put_agent_file
    from sqlalchemy import update

    async with sessions.begin() as s:
        for agent, space, key, value, shared in rows:
            await put_agent_file(
                s, tenant_id=tenant, agent_id=agent, key=key, content=value, set_by_account_id=None
            )
            await s.execute(
                update(AgentFile)
                .where(AgentFile.tenant_id == tenant, AgentFile.agent_id == agent)
                .where(AgentFile.key == key)
                .values(space_id=space, shared_across_spaces=shared)
            )


def _env(rows: list[Any]) -> list[tuple[str, str]]:
    return [(row.key, row.content) for row in rows]


async def test_below_on_the_env_is_the_agents_own_and_none_with_no_switch_value(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Off and Report only read today's rows by agent: the same rows in the same order with
    the same statements, and the place never asked. With no value for the switch the `.env`
    is empty and nothing is read: a key opens access, so it is never the read by agent."""
    from daimon.core.stores.agent_files import get_agent_file, list_agent_files

    tenant = (await make_tenant(db_session)).id
    agent, other = uuid.uuid4(), uuid.uuid4()
    await _save_env(
        db_session_factory,
        tenant,
        (
            (agent, None, "mid", "m", False),
            (agent, None, "ZED", "z", False),
            (agent, None, "API_KEY", "a", False),
            (other, None, "OTHER", "o", False),
        ),
    )
    statements: list[str] = []
    connection = cast("Any", db_session.bind).sync_connection
    event.listen(connection, "before_cursor_execute", lambda *a: statements.append(str(a[2])))  # pyright: ignore[reportUnknownLambdaType, reportUnknownArgumentType]
    ids = {"tenant_id": tenant, "agent_id": agent}
    async with db_session_factory() as session:
        statements.clear()
        today = await list_agent_files(session, **ids)
        today_file = await get_agent_file(session, **ids, key="ZED")
        today_count = len(statements)
        for value in (OFF, "shadow"):
            switch = _switch_of(value)
            assert await space_reads.key_mode(switch) == "by agent"
            statements.clear()
            rows = await space_reads.env_rows(
                db_session_factory, session, **ids, switch=switch, place=_never
            )
            found = await space_reads.env_file(
                db_session_factory, session, **ids, key="ZED", switch=switch, place=_never
            )
            assert len(statements) == today_count, statements
            assert _env(rows) == _env(today) == [("API_KEY", "a"), ("ZED", "z"), ("mid", "m")]
            assert found == today_file
        unread = space_reads.Switch.unknown("a test")
        assert await space_reads.key_mode(unread) == "none"
        statements.clear()
        assert await space_reads.env_rows(
            db_session_factory, session, **ids, switch=unread, place=_never
        ) == []  # fmt: skip
        assert await space_reads.env_file(
            db_session_factory, session, **ids, key="ZED", switch=unread, place=_never
        ) is None  # fmt: skip
        assert statements == []
    assert await space_reads.key_mode(_switch_of(ON)) == "by place"


CAL_D = "750000000000000003"


async def test_on_the_env_is_what_the_place_reaches_whatever_agent_runs(named: _Named) -> None:
    """On, a named Space's room gets that Space's keys and the workspace's shared across
    Spaces; a private place gets the Spaces of its person, and a name two of them hold is
    left out, that name only; a room outside every Space, a place not established and a run
    for nobody on a workspace that tells people apart get none. One key reads the same.
    A session's `.env` there holds those rows, and its agent is told their names."""
    from daimon.core.credential_env import assemble_env_bytes
    from daimon.core.session_snapshot import hash_env_bytes
    from daimon.core.turn_keys import list_mounted_key_names

    tenant = named.tenant
    core, ops = named_space_id(tenant, "core"), named_space_id(tenant, "ops")
    workspace = workspace_space_id(tenant)
    async with named.sessions.begin() as s:
        row = await get_tenant(s, tenant)
        assert row is not None
        cal = await make_account(s, tenant=row)
        await make_platform_principal(
            s, platform="discord", external_id=CAL_D, tenant=row, account=cal
        )
        now = datetime.now(UTC)
        generation = await audience_facts.publish_facts(
            s, tenant_id=tenant, rooms={}, now=now, fresh_until=now + timedelta(hours=1)
        )
        both = Member(CAL_D, (GUILD, STAFF, CORE_ROLE, OPS_ROLE))
        facts = RawFacts(GUILD, OWNER, FACTS.roles, FACTS.channels, (*FACTS.members, both))
        await raw_facts.replace_raw_facts(
            s, tenant_id=tenant, facts=facts, generation=generation, now=now
        )
    runs, elsewhere = uuid.uuid4(), uuid.uuid4()
    await _save_env(
        named.sessions,
        tenant,
        (
            (core, core, "CORE_KEY", "core", False),
            (core, core, "SAME", "core-same", False),
            (ops, ops, "OPS_KEY", "ops", False),
            (ops, ops, "SAME", "ops-same", False),
            (workspace, workspace, "SHARED", "shared", True),
            (workspace, workspace, "TEAM_ONLY", "team", False),
            (runs, None, "AGENT_OWN", "not in any Space", False),
        ),
    )

    def dm(person: uuid.UUID, external: str) -> CallPlace:
        return CallPlace(tenant, "turn", "discord", "dm", person, external, None)

    places: dict[str, tuple[space_reads.PlaceFor, list[tuple[str, str]]]] = {
        "core's room": (
            space_reads.at(_call(named, room=CORE_ROOM)),
            [("CORE_KEY", "core"), ("SAME", "core-same"), ("SHARED", "shared")],
        ),
        "ops's room": (
            space_reads.at(_call(named, room=OPS_ROOM, ben=True)),
            [("OPS_KEY", "ops"), ("SAME", "ops-same"), ("SHARED", "shared")],
        ),
        "a member of core, privately": (
            space_reads.at(dm(named.ana, ANA_D)),
            [("CORE_KEY", "core"), ("SAME", "core-same")],
        ),
        "a member of both, privately": (
            space_reads.at(dm(cal.id, CAL_D)),
            [("CORE_KEY", "core"), ("OPS_KEY", "ops")],
        ),
        "a room outside every Space": (space_reads.at(_call(named, room=GENERAL)), []),
        "a place not established": (space_reads.nowhere(tenant, "a test"), []),
        "a run for nobody": (
            space_reads.run_in(named.sessions, tenant, room=CORE_ROOM, person=None),
            [],
        ),
    }
    found: dict[str, list[tuple[str, str]]] = {}
    for name, (place, _) in places.items():
        async with named.sessions() as s:
            for agent in (runs, elsewhere):
                rows = await space_reads.env_rows(
                    named.sessions, s, tenant_id=tenant, agent_id=agent,
                    switch=_switch_of(ON), place=place,
                )  # fmt: skip
                found.setdefault(name, _env(rows))
                assert _env(rows) == found[name], f"{name}: the agent that runs is no input"
            for key, value in found[name]:
                one = await space_reads.env_file(
                    named.sessions, s, tenant_id=tenant, agent_id=runs, key=key,
                    switch=_switch_of(ON), place=place,
                )  # fmt: skip
                assert one is not None and one.content == value, (name, key)
            assert await space_reads.env_file(
                named.sessions, s, tenant_id=tenant, agent_id=runs, key="AGENT_OWN",
                switch=_switch_of(ON), place=place,
            ) is None  # fmt: skip
            # A session's `.env` at this place is the same rows (one rule with the calls),
            # its stamp names them, and the agent is told exactly their names. Its own
            # Space's keys the place can't reach are counted for the notice, never named.
            reach = await space_reads.key_reach(
                named.sessions, tenant_id=tenant, agent_id=runs, servers={},
                switch=_switch_of(ON), place=place, shared_only=False,
            )  # fmt: skip
            ids = {"reach": reach, "tenant_id": tenant, "agent_id": runs}
            mounted = await space_reads.session_env_rows(s, **ids)
            assert _env(mounted) == found[name], name
            revisions = await space_reads.session_env_revisions(s, **ids)
            assert [key for key, _ in revisions] == [key for key, _ in found[name]], name
            told = await list_mounted_key_names(
                s, tenant_id=tenant, agent_id=runs, reach=reach,
                env_sha256=hash_env_bytes(assemble_env_bytes(mounted)) if mounted else None,
            )  # fmt: skip
            assert told == tuple(key for key, _ in found[name]), name
            own = {"SHARED", "TEAM_ONLY"}  # an agent with no Space of its own: the workspace's
            assert reach.env_lost == tuple(sorted(own - {k for k, _ in found[name]})), name
    assert found == {name: want for name, (_, want) in places.items()}


#: Each unit (a function, a method, or a module's own body) that reads or writes a key table
#: in a statement that does not leave an integration's key out (`stores.key_targets`), or
#: names a key table outside any statement, and why. Found from the code by
#: `test_every_query_of_the_key_tables_leaves_integration_keys_out_or_says_why`.
READS_INTEGRATION_KEYS: dict[tuple[str, str], str] = {
    ("daimon.core.erasure", "<module>"): (
        "names its erasure entry; the purge it runs removes every sign-in of a person's"
    ),
    ("daimon.core.stores.agent_rekey", "<module>"): (
        "an agent's new key moves its rows, so an integration key the Space's agent holds "
        "stays with that Space"
    ),
    ("daimon.core.agent_mcp_credentials", "_lock_agent_credentials"): (
        "the table's name keys an advisory lock; no row is read"
    ),
    ("daimon.core.stores.agent_mcp_credentials", "upsert_credential"): (
        "a tool server's writer: refuses an integration's address before it writes"
    ),
    ("daimon.core.stores.agent_mcp_credentials", "replace_token_by_id"): (
        "by primary key, from a read that leaves integration keys out; skips one in Python"
    ),
    ("daimon.core.stores.agent_mcp_credentials", "delete_credential_by_id"): (
        "by primary key, from a read that leaves integration keys out; skips one in Python"
    ),
    ("daimon.core.stores.connector_tokens", "_owner"): (
        "a condition on whose row it is; every query that uses it leaves integration keys out"
    ),
    ("daimon.core.stores.connector_tokens", "upsert_connector_token"): (
        "a tool server's writer: refuses an integration's address before it writes"
    ),
    ("daimon.core.stores.connector_tokens", "delete_connector_tokens_for_account"): (
        "a person's erasure removes every sign-in of theirs"
    ),
    ("daimon.core.stores.connector_tokens", "delete_connector_tokens_for_agent"): (
        "a deleted agent's rows go with it"
    ),
    ("daimon.core.stores.connector_tokens", "count_connector_tokens_for_account"): (
        "counts what the erasure above removes"
    ),
    ("daimon.core.stores.space_keys", "read_values"): (
        "the key home's read of one copy, only at its integration's exact target"
    ),
    ("daimon.core.stores.space_keys", "_sign_in_values"): "opens that copy's sign-in",
    ("daimon.core.stores.space_keys", "read_shared_keys"): (
        "the posts copy's read of the workspace's one company page key, by Space, only at "
        "LinkedIn's exact target and only from `key_home.workspace_page_key`"
    ),
    ("daimon.core.stores.space_keys", "replace_values"): (
        "the key home's write over one copy, only at its integration's exact target"
    ),
    ("daimon.core.stores.space_keys", "save_shared_key"): (
        "saves an integration's key at the target it builds itself"
    ),
    ("daimon.core.stores.space_keys", "save_own_sign_in"): (
        "saves a person's own sign-in at the target it builds itself"
    ),
    ("daimon.core.stores.space_keys", "_copy_row"): (
        "the workspace's own row of a key the history copy holds (`COPY_KEYS`), beside no "
        "Space, at the exact target `copy_key_target` builds"
    ),
    ("daimon.core.stores.space_keys", "read_copy_key"): (
        "the history copy's read of its own key, only at that exact row"
    ),
    ("daimon.core.stores.space_keys", "replace_copy_key"): (
        "the history copy's compare-and-swap over its own key, only at that exact row"
    ),
    ("daimon.core.stores.space_keys", "save_copy_key"): (
        "saves a key the history copy holds at the target it builds itself"
    ),
    ("daimon.core.stores.space_keys", "_person_copy_row"): (
        "a person's own row of a key the history copy holds, in the workspace's own Space, at "
        "the exact target `copy_key_target` builds"
    ),
    ("daimon.core.stores.space_keys", "_person_copy_version"): (
        "that row, by the exact copy a write read"
    ),
    ("daimon.core.stores.space_keys", "read_person_copy_key"): (
        "the recorder sign-in rule's read of a person's own copy key, only at that exact row"
    ),
    ("daimon.core.stores.space_keys", "person_copy_keys"): (
        "the copy worker's list of who has their own copy key, at that exact target"
    ),
    ("daimon.core.stores.space_keys", "claim_person_copy_key"): (
        "the renewal's claim over a person's own copy key, only at that exact copy"
    ),
    ("daimon.core.stores.space_keys", "renew_person_copy_key"): (
        "the renewal's save over a person's own copy key, only at that exact copy"
    ),
    ("daimon.core.stores.space_keys", "release_person_copy_key"): (
        "the renewal's release of a person's own copy key, only at that exact copy"
    ),
    ("daimon.core.stores.space_keys", "delete_person_copy_key"): (
        "removes a person's own copy key the recorder refused, only at that exact copy"
    ),
    ("daimon.core.stores.space_keys", "save_person_copy_key"): (
        "saves a person's own copy key at the target it builds itself"
    ),
    ("daimon.core.stores.spaces", "space_rows"): (
        "reads by Space for the key home and for tool servers; `space_access.resolve_place` "
        "and `credential_urls` leave integration keys out of a tool server's answer"
    ),
}

#: Migrations that name a key table, and why: each runs once, before any release reads.
MIGRATIONS_NAMING_KEY_TABLES: dict[str, str] = {
    "0010_agent_mcp_credentials.py": "creates the table",
    "0196_connector_tokens.py": "creates the table",
    "0258_spaces_stage_a.py": "adds the Space column, its backfill and triggers",
}

#: Scripts that name a key table, and why. None does.
SCRIPTS_NAMING_KEY_TABLES: dict[str, str] = {}


@dataclass(frozen=True)
class _Tables:
    """Tables a query scan looks for: their models, their names in raw SQL, and what
    leaves the rows the scan is about out within one statement (none: every statement
    counts)."""

    models: frozenset[str]
    names: tuple[str, ...]
    leaves_out: frozenset[str] = frozenset()

    @property
    def in_text(self) -> re.Pattern[str]:
        return re.compile(rf"\b({'|'.join(self.names)})\b")


#: The two key tables an integration's key shares with tool servers' keys; what leaves an
#: integration's key out inside one statement.
INTEGRATION_KEYS = _Tables(
    frozenset({"AgentMcpCredential", "ConnectorToken"}),
    ("agent_mcp_credentials", "connector_tokens"),
    frozenset({"tool_servers_only", "_TOOL_SERVER"}),
)
#: An agent's saved keys (the `.env`): nothing leaves a row out, every statement counts.
SAVED_KEYS = _Tables(frozenset({"AgentFile"}), ("agent_files",))
_MODULE_PATH = re.compile(r"\bdaimon(\.\w+)+")
_STATEMENTS = frozenset({"select", "update", "delete", "insert", "text", "exists"})


def _key_query_problems(source: str, tables: _Tables = INTEGRATION_KEYS) -> dict[str, list[int]]:
    """Per unit of `source`, the lines of each statement that reads or writes one of
    `tables` without leaving its rows out in that statement (`tables.leaves_out`), and of
    each mention of a table outside any statement (a raw table name, a model handed on).
    Follows import aliases, the models module under any name, and names rebound to a
    model."""
    tree = ast.parse(source)
    parents: dict[ast.AST, ast.AST] = {}
    docstrings: set[int] = set()
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
        if isinstance(node, ast.Module | ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            first = node.body[0] if node.body else None
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant):
                docstrings.add(id(first.value))
    models: set[str] = set()
    builders: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                local = alias.asname or alias.name
                if alias.name in tables.models:
                    models.add(local)
                elif (node.module or "").startswith("sqlalchemy") and alias.name in _STATEMENTS:
                    builders.add(local)

    def mentions(node: ast.AST) -> bool:
        if isinstance(node, ast.Name):
            return node.id in models
        if isinstance(node, ast.Attribute):
            return node.attr in tables.models
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            if id(node) in docstrings:
                return False
            # A module's dotted path (`daimon.core.agent_mcp_credentials`) names no table.
            plain = _MODULE_PATH.sub("", node.value)
            return node.value in tables.models or bool(tables.in_text.search(plain))
        return False

    changed = True
    while changed:  # names rebound to a model, at any depth
        changed = False
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign | ast.AnnAssign) and node.value and mentions(node.value):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                for target in targets:
                    if isinstance(target, ast.Name) and target.id not in models:
                        models.add(target.id)
                        changed = True

    def is_statement(call: ast.Call) -> bool:
        func = call.func
        if isinstance(func, ast.Name):
            return func.id in builders
        if isinstance(func, ast.Attribute):
            if func.attr == "get":  # a read by primary key: `session.get(Model, id)`
                return bool(call.args) and mentions(call.args[0])
            return func.attr in _STATEMENTS and isinstance(func.value, ast.Name)
        return False

    def top(node: ast.AST) -> ast.AST:
        while True:
            up = parents.get(node)
            if (
                isinstance(up, ast.Attribute)
                and up.value is node
                or isinstance(up, ast.Call)
                and up.func is node
            ):
                node = up
            else:
                return node

    def leaves_out(node: ast.AST) -> bool:
        return any(
            (isinstance(n, ast.Name) and n.id in tables.leaves_out)
            or (isinstance(n, ast.Attribute) and n.attr in tables.leaves_out)
            for n in ast.walk(node)
        )

    units: list[tuple[str, list[ast.AST]]] = [("<module>", [])]
    for node in tree.body:
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            units.append((node.name, [node]))
        elif isinstance(node, ast.ClassDef):
            for item in node.body:
                if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef):
                    units.append((f"{node.name}.{item.name}", [item]))
                elif not isinstance(item, ast.Expr):
                    units[0][1].append(item)
        elif not isinstance(node, ast.Import | ast.ImportFrom):
            units[0][1].append(node)
    problems: dict[str, list[int]] = {}
    for name, roots in units:
        nodes = [n for root in roots for n in ast.walk(root)]
        statements = {
            id(t): t for t in (top(n) for n in nodes if isinstance(n, ast.Call) and is_statement(n))
        }
        covered: set[int] = set()
        lines: list[int] = []
        for statement in statements.values():
            inside = list(ast.walk(statement))
            covered.update(id(n) for n in inside)
            if any(mentions(n) for n in inside) and not leaves_out(statement):
                lines.append(cast(Any, statement).lineno)
        for node in nodes:
            if isinstance(node, ast.Call) and leaves_out(node.func):
                covered.update(id(n) for n in ast.walk(node))
        lines.extend(cast(Any, n).lineno for n in nodes if id(n) not in covered and mentions(n))
        if lines:
            problems[name] = sorted(set(lines))
    return problems


def _key_query_files() -> Iterator[tuple[str, Path]]:
    """Every product, app, script and migration file, as (kind, path)."""
    for path in _product_files():
        yield "product", path
    yield from (("product", p) for p in (ROOT / "mux").glob("**/*.py"))
    yield from (("product", p) for p in (ROOT.parent / "apps").glob("*/src/**/*.py"))
    yield from (("script", p) for p in (ROOT.parent / "scripts").glob("**/*.py"))
    yield from (("migration", p) for p in (ROOT / "core/alembic").glob("**/*.py"))


@cache
def _table_queries(
    tables: _Tables, *skip: str
) -> tuple[dict[tuple[str, str], list[int]], dict[str, set[str]]]:
    """Each product unit (module, unit) that `_key_query_problems` flags for `tables`, with
    its lines, and each script and migration that names one, by kind. The models module and
    `skip` define the tables and are not read."""
    found: dict[tuple[str, str], list[int]] = {}
    files: dict[str, set[str]] = {"script": set(), "migration": set()}
    for kind, path in _key_query_files():
        text = path.read_text()
        if not any(n in text for n in (*tables.models, *tables.names)):
            continue
        problems = _key_query_problems(text, tables)
        if kind != "product":
            if problems:
                files[kind].add(path.name)
            continue
        name = (
            _module(path)
            if "daimon" in path.parts
            else ".".join(path.relative_to(ROOT.parent).parts)[:-3]
        )
        if name in ("daimon.core._models", *skip):
            continue
        found.update(((name, unit), lines) for unit, lines in problems.items())
    return found, files


def test_every_query_of_the_key_tables_leaves_integration_keys_out_or_says_why() -> None:
    """An integration's key shares the two key tables with tool servers' keys. In product
    code, every statement (`select`, `update`, `delete`, `insert`, `text`, `exists`, a read
    by primary key) that touches either table leaves those rows out within that statement,
    and no table is named outside a statement; otherwise its unit is listed with its reason
    (the key home itself, the guarded writers, erasure and retirement, which must still
    remove them, an agent's re-key, which moves them). Every script and migration that names
    a table is listed by file. A listing that no longer applies fails."""
    found, files = _table_queries(INTEGRATION_KEYS, "daimon.core.stores.key_targets")
    assert {
        site: lines for site, lines in found.items() if site not in READS_INTEGRATION_KEYS
    } == {}
    assert [site for site in READS_INTEGRATION_KEYS if site not in found] == [], "stale"
    assert files["migration"] == set(MIGRATIONS_NAMING_KEY_TABLES)
    assert files["script"] == set(SCRIPTS_NAMING_KEY_TABLES)


_FIXTURE_HEAD = """
from daimon.core import _models as models
from daimon.core._models import AgentMcpCredential
from daimon.core._models import ConnectorToken as CT
from daimon.core.stores.key_targets import tool_servers_only
from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
"""


@pytest.mark.parametrize(
    ("body", "flagged"),
    [
        ("async def f(s):\n    return await s.scalars(select(CT))", {"f": [9]}),
        ("def f():\n    return select(models.AgentMcpCredential.id)", {"f": [9]}),
        ('def f(s):\n    return s.execute(text("SELECT * FROM connector_tokens"))', {"f": [9]}),
        ('def f(c):\n    c.exec_driver_sql("delete from agent_mcp_credentials")', {"f": [9]}),
        ('def f():\n    return text("select 1 from public.connector_tokens")', {"f": [9]}),
        (
            "def f():\n    a = select(CT).where(tool_servers_only(CT.server_url))\n"
            "    b = select(CT.id)\n    return a, b",
            {"f": [10]},
        ),
        ("async def f(s, i):\n    return await s.get(AgentMcpCredential, i)", {"f": [9]}),
        ("Table = CT\n\ndef f():\n    return select(Table)", {"<module>": [8], "f": [11]}),
        ("def f():\n    return pg_insert(CT).values(x=1)", {"f": [9]}),
        (
            'def f():\n    """Reads agent_mcp_credentials, filtered."""\n'
            "    return select(CT).where(tool_servers_only(CT.server_url))",
            {},
        ),
    ],
    ids=[
        "aliased import",
        "module alias",
        "raw sql text",
        "raw sql string",
        "schema-qualified sql",
        "second unfiltered query",
        "by primary key",
        "rebound name",
        "dialect insert",
        "filtered, docstring",
    ],
)
def test_the_key_query_scanner_flags_each_unfiltered_form(
    body: str, flagged: dict[str, list[int]]
) -> None:
    """The scanner finds a key table through an aliased import, the models module under
    another name, a rebound name and raw SQL, flags each statement on its own (a second
    unfiltered query beside a filtered one) and a read by primary key, and passes a
    filtered query and a docstring."""
    assert _key_query_problems(_FIXTURE_HEAD + body) == flagged


_STORE = "daimon.core.stores.agent_files"
_BY_AGENT_WRITER = "a writer by agent: today's, Off and Report only, and an agent's own notes"
_BY_SPACE_WRITER = "a writer by Space, at one exact (Space, key) and version: `key_saves` alone"
_NO_VALUE = "releases no value"

#: The store's reads by place, by the units that alone call them: the seam's `.env` reads,
#: the Space rule they apply (`space_access.env_files`), and saving keys by Space
#: (`key_saves`: a list of what the place reaches, and a save's check of its own Space).
SEAM_STORE_READS: dict[str, frozenset[tuple[str, str]]] = {
    "list_space_files": frozenset(
        {
            ("core/daimon/core/space_access.py", "env_files"),
            # The agent's own Space's key names, for the notice of those left out.
            ("core/daimon/core/space_access.py", "agent_space_files"),
            ("core/daimon/core/key_saves.py", "_reached"),
            ("core/daimon/core/key_saves.py", "held_in"),
            ("core/daimon/core/key_saves.py", "asked_version"),
        }
    ),
    "files_of": frozenset({(SEAM, "env_rows"), (SEAM, "env_file"), (SEAM, "session_env_rows")}),
    "file_revisions_of": frozenset({(SEAM, "session_env_revisions")}),
}

#: Each unit that reads or writes an agent's saved keys (`agent_files`) in a statement, or
#: names the table outside one, other than the store's reads tracked above (`OLD_READS`,
#: `SEAM_STORE_READS`), and why. Found from the code by
#: `test_every_query_of_the_saved_keys_is_a_tracked_read_or_says_why`.
SAVED_KEY_QUERIES: dict[tuple[str, str], str] = {
    (_STORE, "_row"): "decodes a row one of the store's listed reads or writers returned",
    (_STORE, "put_agent_file"): _BY_AGENT_WRITER,
    (_STORE, "put_agent_file_if_unchanged"): _BY_AGENT_WRITER,
    (_STORE, "delete_agent_file"): _BY_AGENT_WRITER,
    (_STORE, "put_space_file"): _BY_SPACE_WRITER,
    (_STORE, "delete_space_file"): _BY_SPACE_WRITER,
    (_STORE, "_next_stamp"): "a writer by Space's change time; reads no row",
    (_STORE, "count_plaintext_agent_files"): (
        f"an operator's encryption check counts plain rows per workspace; {_NO_VALUE}"
    ),
    (_STORE, "count_undecryptable_agent_files"): (
        f"an operator's encryption check counts values the keys cannot open; {_NO_VALUE}"
    ),
    (_STORE, "encrypt_plaintext_agent_files"): (
        f"an operator's encryption pass rewrites each plain value in place; {_NO_VALUE}"
    ),
    ("daimon.core.stores.agent_rekey", "<module>"): (
        f"an agent's new key moves its rows (an update); {_NO_VALUE}"
    ),
    ("daimon.core.stores.tenants", "get_tenant_dependent_counts"): (
        f"counts a workspace's rows before it is deleted; {_NO_VALUE}"
    ),
    ("daimon.core.github_retirement", "<module>"): (
        "reads which agents hold a legacy GitHub key (agent identities), not secret values"
    ),
    ("daimon.adapters.cli.commands.github", "preview_legacy_retirement"): (
        "an operator's preview of the retirement above: whether an agent holds a legacy "
        "GitHub key, not its value"
    ),
    ("daimon.adapters.cli.commands.tenants", "tenants_delete"): (
        "labels the count above in an operator's output; no statement"
    ),
}

#: Migrations that name the saved keys' table, and why: each runs once, before any release
#: reads.
MIGRATIONS_NAMING_SAVED_KEYS: dict[str, str] = {
    "0001_initial_schema.py": "creates the table",
    "0018_posted_controls_requests.py": "adds who created and last set a key",
    "0028_sys051_agent_env_encryption.py": "adds the encoding column and its guard",
    "0105_github_app_only.py": "removes the legacy GitHub keys",
    "0258_spaces_stage_a.py": "adds the Space column, its backfill and triggers",
}


def _unlisted_saved_key_queries(
    found: dict[tuple[str, str], list[int]],
) -> dict[tuple[str, str], list[int]]:
    """The flagged units that are neither a store read the inventory tracks nor listed."""
    tracked = {(_STORE, read) for read in (*OLD_READS[_STORE], *SEAM_STORE_READS)}
    return {
        site: lines
        for site, lines in found.items()
        if site not in tracked and site not in SAVED_KEY_QUERIES
    }


def test_every_query_of_the_saved_keys_is_a_tracked_read_or_says_why() -> None:
    """Every statement in product code that touches an agent's saved keys (the model or the
    table in raw SQL, a read by primary key) is in a store read the inventory tracks (a read
    by agent in `OLD_READS`, a read by place only the seam calls), or its unit is listed with
    why it releases no value a place should decide. Every script and migration that names
    the table is listed. A listing that no longer applies fails."""
    found, files = _table_queries(SAVED_KEYS)
    assert _unlisted_saved_key_queries(found) == {}, (
        "read saved keys through daimon.core.space_reads, or list the unit with why"
    )
    tracked = {(_STORE, read) for read in (*OLD_READS[_STORE], *SEAM_STORE_READS)}
    assert [site for site in (*SAVED_KEY_QUERIES, *tracked) if site not in found] == [], "stale"
    assert files["migration"] == set(MIGRATIONS_NAMING_SAVED_KEYS)
    assert files["script"] == set()


def test_the_store_reads_by_place_are_called_only_by_the_seam() -> None:
    """A read by place hands back whichever rows it is asked for: only the seam, the Space
    rule it applies and saving keys by Space call one."""
    found: dict[str, set[tuple[str, str]]] = {read: set() for read in SEAM_STORE_READS}
    for path in _product_files():
        if not any(read in path.read_text() for read in SEAM_STORE_READS):
            continue
        uses, rel = _uses(path), str(path.relative_to(ROOT))
        for where, node in [*((w, c.func) for w, c in uses.calls), *uses.uses]:
            module, _, name = (uses.dotted(node) or "").rpartition(".")
            if module == _STORE and name in SEAM_STORE_READS and uses.module != _STORE:
                found[name].add((rel, where))
    assert found == SEAM_STORE_READS


_SAVED_FIXTURE_HEAD = """
from daimon.core import _models as models
from daimon.core._models import AgentFile as AF
from daimon.core.stores.key_targets import tool_servers_only
from sqlalchemy import select, text
"""


@pytest.mark.parametrize(
    ("body", "flagged"),
    [
        pytest.param(
            "async def f(s):\n    return await s.scalars(select(AF.content))",
            {"f": [7]},
            id="aliased model",
        ),
        pytest.param(
            "def f():\n    return select(models.AgentFile.key)", {"f": [7]}, id="module alias"
        ),
        pytest.param(
            'def f(s):\n    return s.execute(text("SELECT content FROM agent_files"))',
            {"f": [7]},
            id="raw sql text",
        ),
        pytest.param(
            "async def f(s, k):\n    return await s.get(AF, k)", {"f": [7]}, id="by primary key"
        ),
        pytest.param(
            "def f():\n    return select(AF).where(tool_servers_only(AF.key))",
            {"f": [7]},
            id="no filter leaves a saved key out",
        ),
        pytest.param(
            'SQL = "SELECT agent_id FROM agent_files"\n\ndef f(s):\n'
            "    return s.execute(text(SQL))",
            {"<module>": [6], "f": [9]},
            id="raw sql in a constant",
        ),
        pytest.param('def f():\n    """Reads agent_files."""\n    return 1', {}, id="docstring"),
    ],
)
def test_the_saved_key_scanner_flags_each_form_and_an_unlisted_one_fails(
    body: str, flagged: dict[str, list[int]]
) -> None:
    """The scanner finds the saved keys' table through an aliased import, the models module,
    raw SQL (inline or in a constant), a read by primary key, and past an integration-key
    filter; it passes a docstring. Each flagged unit fails the inventory, in a new module
    and as a new read in the store itself that the inventory does not track."""
    problems = _key_query_problems(_SAVED_FIXTURE_HEAD + body, SAVED_KEYS)
    assert problems == flagged
    for module in ("daimon.core.peek", _STORE):
        found = {(module, unit): lines for unit, lines in problems.items()}
        assert _unlisted_saved_key_queries(found) == found


class _RecordingVault:
    """A provider's vault that records each call and holds nothing at first."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def handler(self, request: Any) -> Any:
        import httpx

        self.calls.append(f"{request.method} {request.url.path} {request.content.decode()}")
        if request.method == "GET":
            return httpx.Response(
                200, json={"data": [], "has_more": False, "first_id": None, "last_id": None}
            )
        body = json.loads(request.content or b"{}")
        auth = body.get("auth", {})
        return httpx.Response(
            200,
            json={
                "id": f"vcrd_{len(self.calls)}",
                "type": "vault_credential",
                "vault_id": "vlt_1",
                "auth": {"type": auth.get("type"), "mcp_server_url": auth.get("mcp_server_url")},
                "metadata": body.get("metadata"),
                "display_name": None,
                "created_at": "2026-12-01T00:00:00Z",
                "updated_at": "2026-12-01T00:00:00Z",
                "archived_at": None,
            },
        )

    def client(self) -> Any:
        import httpx
        from anthropic import AsyncAnthropic

        http = httpx.AsyncClient(
            transport=httpx.MockTransport(self.handler), base_url="https://api.anthropic.com"
        )
        return AsyncAnthropic(api_key="test", http_client=http, max_retries=0)


@pytest.mark.parametrize("switch", ["off", "shadow", "on"])
async def test_integration_keys_reach_no_tool_server_read_or_mirror_at_any_switch_value(
    named: _Named, monkeypatch: pytest.MonkeyPatch, switch: str
) -> None:
    """With a Space's integration key, a person's integration sign-in held beside the
    Space's agent, and the history copy's own key (`COPY_KEYS`), at Off, Report only and On:
    no vault mirror, grant mirror or renewal sends them to the provider or touches them, no
    tool server's listing or read shows them, and a tool server's key is refused their
    target. The copy's key is never a call's: no place's read or listing reaches it. The
    agent's own tool server key is mirrored as before, and the key home still reads its key
    at On."""
    from daimon.core import agent_mcp_credentials as mirror
    from daimon.core._models import ConnectorToken, FeatureValue, SpaceAgent
    from daimon.core.key_home import NoKey, SavedKey, copy_key, saved_integrations, saved_key
    from daimon.core.mux_backend import resource_scope
    from daimon.core.stores import agent_mcp_credentials as credential_store
    from daimon.core.stores import connector_tokens as tokens_store
    from daimon.core.stores import space_keys
    from daimon.core.stores.integration_reads import list_shared_credentials
    from daimon.core.stores.key_targets import IntegrationTargetRefused
    from daimon.testing.crypto import make_fernet
    from sqlalchemy import select, update

    agent = derive_agent_uuid(tenant_id=named.tenant, ma_agent_id="agent_core")
    core = named_space_id(named.tenant, "core")
    async with named.sessions.begin() as s:
        s.add(
            SpaceAgent(
                tenant_id=named.tenant,
                agent_uuid=agent,
                ma_agent_id="agent_core",
                agent_name="core-agent",
                space_id=core,
            )
        )
        await s.execute(
            update(FeatureValue)
            .where(FeatureValue.tenant_id == named.tenant, FeatureValue.key == "spaces")
            .values(value=switch)
        )
    await _save_keys(named, (("core", DUB, "dub-secret", False),))
    async with named.sessions.begin() as s:
        await space_keys.save_copy_key(
            s, tenant_id=named.tenant, name="meetings", values={"webhook_secret": "copy-secret"}
        )
    due = datetime.now(UTC) - timedelta(hours=1)
    await _save_sign_in(named, named.ana, HUBSPOT, "hubspot-secret", agent=agent, expires_at=due)
    fernet = make_fernet()
    await mirror.save_agent_mcp_credential(
        sessionmaker=named.sessions,
        fernet=fernet,
        tenant_id=named.tenant,
        agent_id=agent,
        mcp_server_url=LINEAR,
        plaintext_token="linear-token",
    )
    async with named.sessions() as s:
        held = await s.scalar(
            select(ConnectorToken).where(ConnectorToken.tenant_id == named.tenant)
        )
    assert held is not None and held.agent_id == agent

    async def vault_id(*_args: Any, **_kwargs: Any) -> str:
        return "vlt_1"

    monkeypatch.setattr(mirror, "ensure_agent_mcp_vault", vault_id)
    monkeypatch.setattr(mirror, "ensure_shared_mcp_vault", vault_id)
    vault = _RecordingVault()
    client = vault.client()
    common: dict[str, Any] = {
        "sessionmaker": named.sessions,
        "fernet": fernet,
        "tenant_id": named.tenant,
        "agent_id": agent,
    }
    await mirror.sync_agent_mcp_credentials(
        client,
        **common,
        account_id=named.ana,
        jwt_secret=b"x" * 32,
        public_url=DAIMON,
        now=datetime.now(UTC),
    )
    await mirror.sync_shared_mcp_credentials(client, **common, owner=uuid.uuid4())
    await mirror.mirror_stored_credentials(
        client,
        **common,
        lock_account_id=named.ana,
        vault_id="vlt_1",
        scope=resource_scope(tenant_id=str(named.tenant), account_id=str(named.ana)),
    )
    sent = "\n".join(vault.calls)
    assert "linear.example.test" in sent, "the tool server's own key is mirrored as before"
    for secret in ("daimon:integration", "dub-secret", "hubspot-secret", "copy-secret"):
        assert secret not in sent

    async with named.sessions() as s:
        after = await s.get(ConnectorToken, held.id)
        assert after is not None
        assert (after.updated_at, after.refresh_started_at) == (held.updated_at, None), (
            "no renewal claimed the integration's sign-in"
        )
        listed = [
            *(r.mcp_server_url for r in await credential_store.list_credentials(
                s, tenant_id=named.tenant, agent_id=agent
            )),
            *(r.mcp_server_url for rows in (await credential_store.list_credentials_many(
                s, tenant_id=named.tenant, agent_ids=[agent]
            )).values() for r in rows),
            *(url for _, url, _ in await credential_store.list_credential_revisions(
                s, tenant_id=named.tenant, agent_id=agent
            )),
            *(r.server_url for r in await list_shared_credentials(
                s, tenant_id=named.tenant, agent_ids=[agent]
            )),
            *await tokens_store.list_connector_token_urls(
                s, tenant_id=named.tenant, agent_id=agent, account_id=named.ana
            ),
            *(r.server_url for r in await tokens_store.list_connector_tokens(
                s, tenant_id=named.tenant, agent_id=agent, account_id=named.ana
            )),
            # The copy's key sits where an agent's would, under the workspace's own id.
            *(r.mcp_server_url for r in await credential_store.list_credentials(
                s, tenant_id=named.tenant, agent_id=named.tenant
            )),
        ]  # fmt: skip
        assert set(listed) == {LINEAR}
        for ask in (_call(named, room=CORE_ROOM), _call(named, room=None)):
            assert "meetings" not in await saved_integrations(s, ask)
            assert isinstance(await saved_key(s, ask, "meetings"), NoKey)
        copy = await copy_key(s, named.tenant, "meetings")
        assert isinstance(copy, SavedKey) and copy.values == {"webhook_secret": "copy-secret"}
        assert (
            await tokens_store.get_connector_token_by_id(
                s, tenant_id=named.tenant, token_id=held.id
            )
            is None
        )
        access = await space_reads.access_at(
            named.sessions, space_reads.at(_call(named, room=CORE_ROOM))
        )
        assert not isinstance(access, space_reads.Unplaced)
        assert not any("daimon:integration" in url for url in access.credentials)
    with pytest.raises(IntegrationTargetRefused):
        await mirror.save_agent_mcp_credential(
            **{**common, "sessionmaker": named.sessions},
            mcp_server_url=" DAIMON:integration/dub",
            plaintext_token="x",
        )
    async with named.sessions() as s:
        with pytest.raises(IntegrationTargetRefused):
            await tokens_store.upsert_connector_token(
                s,
                tenant_id=named.tenant,
                account_id=named.ana,
                agent_id=agent,
                server_url="daimon:integration/hubspot",
                access_token_encrypted=b"x",
                refresh_token_encrypted=None,
                token_endpoint="https://vendor.example/token",
                client_id="client",
                client_secret_encrypted=None,
                token_endpoint_auth_method="none",
                scope=None,
                resource=None,
                expires_at=None,
                refresh_owner="daimon",
                now=datetime.now(UTC),
            )
    expected = {"api_key": "dub-secret"} if switch == "on" else _no_key(kept_apart=False)
    assert await _key(named, _call(named, room=CORE_ROOM), DUB) == expected


#: Who may read or write a key the history copy holds (`integration_registry.COPY_KEYS`):
#: the key home's two entry points only from the copy worker, the meetings webhook, the
#: Drive copy's reader (`history_copy.drive_access`, which the worker alone calls) and the
#: switch's hand-over of the recorder sign-ins, the store's only from the key home; only that
#: hand-over saves the workspace's. A person's own is read, renewed and saved only by the
#: recorder sign-in rule, and read for the history search only by its person seam.
COPY_KEY_CALLERS: dict[str, set[str]] = {
    "copy_key": {
        "daimon.adapters.history_sync.recorder",
        "daimon.adapters.mcp.tools.history.meetings_webhook",
        "daimon.core.history_copy",
        "daimon.core.recorder_handover",
    },
    "replace_copy_key": {
        "daimon.adapters.history_sync.recorder",
        "daimon.core.key_home",
        "daimon.core.recorder_handover",
    },
    "read_copy_key": {"daimon.core.key_home"},
    "save_copy_key": {"daimon.core.recorder_handover"},
    "read_person_copy_key": {"daimon.core.recorder_sign_in", "daimon.core.history_copy"},
    "person_copy_keys": {"daimon.core.recorder_sign_in"},
    "claim_person_copy_key": {"daimon.core.recorder_sign_in"},
    "renew_person_copy_key": {"daimon.core.recorder_sign_in"},
    "release_person_copy_key": {"daimon.core.recorder_sign_in"},
    "delete_person_copy_key": {"daimon.core.recorder_sign_in"},
    "save_person_copy_key": {"daimon.core.recorder_sign_in"},
}


def test_only_the_history_copy_reads_or_writes_its_own_keys() -> None:
    """Found from the code: every product module that names one of the copy key's entry
    points, other than where it is defined."""
    found: dict[str, set[str]] = {name: set() for name in COPY_KEY_CALLERS}
    for path in sorted(ROOT.rglob("daimon/**/*.py")):
        parts = path.relative_to(ROOT).with_suffix("").parts
        if "tests" in parts:
            continue
        module = ".".join(parts[parts.index("daimon") :])
        source = path.read_text()
        if "copy_key" not in source:
            continue
        for node in ast.walk(ast.parse(source)):
            names = (
                [node.attr] if isinstance(node, ast.Attribute)
                else [node.id] if isinstance(node, ast.Name)
                else [a.name for a in node.names] if isinstance(node, ast.ImportFrom)
                else []
            )  # fmt: skip
            for name in names:
                if name in found:
                    found[name].add(module)
    assert found == COPY_KEY_CALLERS


async def test_the_copy_key_path_takes_only_the_copy_s_own_keys() -> None:
    """A copy's key is no integration, so a call's key read, the integrations host and the
    Space key writers never take its name; its own reader and writers take nothing else."""
    from daimon.core.integration_registry import BY_KEY, COPY_KEYS, REGISTRY
    from daimon.core.stores import space_keys

    assert {"meetings", "drive"} == COPY_KEYS
    assert not COPY_KEYS & {i.key for i in REGISTRY} and not COPY_KEYS & BY_KEY.keys()
    assert space_keys.copy_key_target("meetings") == "daimon:integration/meetings"
    with pytest.raises(space_keys.UnknownIntegration):
        space_keys.integration_target("meetings")
    nobody = cast(AsyncSession, None)
    tenant = uuid.uuid4()
    for name in (*BY_KEY, "", "other", "meetings/x", " meetings"):
        with pytest.raises(space_keys.UnknownIntegration):
            space_keys.copy_key_target(name)
        with pytest.raises(space_keys.UnknownIntegration):
            await space_keys.read_copy_key(nobody, tenant_id=tenant, name=name)
        with pytest.raises(space_keys.UnknownIntegration):
            await space_keys.replace_copy_key(
                nobody, tenant_id=tenant, name=name, version="x@y", values={}
            )
        with pytest.raises(space_keys.UnknownIntegration):
            await space_keys.save_copy_key(nobody, tenant_id=tenant, name=name, values={})


#: Addresses a stored row may hold from before, each with whether a tool server's read
#: leaves it out (`key_targets.is_integration_target`).
AWKWARD_ADDRESSES: tuple[tuple[str, str, bool], ...] = (
    ("registered key", "daimon:integration/dub", True),
    ("unregistered key", "daimon:integration/not_a_key", True),
    ("bare prefix", "daimon:integration/", True),
    ("no slash", "daimon:integration", False),
    ("leading tab", "\tdaimon:integration/dub", True),
    ("trailing newline", "daimon:integration/dub\n", True),
    ("carriage return, form feed, vertical tab", "\r\x0c\x0bdaimon:integration/dub ", True),
    ("leading non-breaking space", " daimon:integration/dub", False),
    ("trailing em space", "daimon:integration/dub ", True),
    ("leading ideographic space", "　daimon:integration/dub", False),
    ("leading zero-width space", "​daimon:integration/dub", False),
    ("mixed case", "DAIMON:Integration/dub", True),
    ("Turkish dotless i", "daımon:integration/dub", False),
    ("Turkish dotted capital I", "DAİMON:integration/dub", False),
    ("full-width letters", "ｄａｉｍｏｎ:integration/dub", False),
    ("doubled slash", "daimon:integration//dub", True),
    ("trailing slash", "daimon:integration/dub/", True),
    ("percent-encoded colon", "daimon%3Aintegration/dub", False),
    ("percent-encoded slash", "daimon:integration%2Fdub", False),
    ("a tool server", "https://tools.example/mcp", False),
)


async def test_python_and_sql_leave_out_the_same_rows_and_every_recognized_one(
    named: _Named,
) -> None:
    """Each awkward address, stored directly as an old row in both key tables: Python's
    answer equals SQL's, a row the key home recognizes (its exact target) is left out of
    every tool server's read, and a tool server's writer refuses the address whenever any
    rule (normalized, `canonical_mcp_url`, exact) reads it as an integration's target. So
    every row a writer can make is exactly an integration's target, or none under any rule."""
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from daimon.core.integration_registry import REGISTRY
    from daimon.core.mcp_server_url import canonical_mcp_url
    from daimon.core.stores import agent_mcp_credentials as credential_store
    from daimon.core.stores import connector_tokens as tokens_store
    from daimon.core.stores import key_targets
    from daimon.core.stores.space_keys import integration_target
    from sqlalchemy import select

    exact = {integration_target(i.key) for i in REGISTRY}
    assert all(key_targets.is_integration_target(t) for t in exact)
    agent = uuid.uuid4()
    now = datetime.now(UTC)
    async with named.sessions.begin() as s:
        for _, address, _ in AWKWARD_ADDRESSES:
            s.add(
                AgentMcpCredential(
                    id=uuid.uuid4(),
                    tenant_id=named.tenant,
                    agent_id=agent,
                    mcp_server_url=address,
                    encrypted_token=b"k",
                )
            )
            s.add(
                ConnectorToken(
                    tenant_id=named.tenant,
                    account_id=named.ana,
                    agent_id=agent,
                    server_url=address,
                    access_token_encrypted=b"k",
                    token_endpoint="https://vendor.example/token",
                    client_id="client",
                    token_endpoint_auth_method="none",
                    refresh_owner="daimon",
                    created_at=now,
                    updated_at=now,
                )
            )
    async with named.sessions() as s:
        sql: dict[str, bool] = {}
        sql_tokens: dict[str, bool] = {}
        for table, column, into in (
            (AgentMcpCredential, AgentMcpCredential.mcp_server_url, sql),
            (ConnectorToken, ConnectorToken.server_url, sql_tokens),
        ):
            found = await s.execute(
                select(column, key_targets.tool_servers_only(column)).where(table.agent_id == agent)
            )
            into.update((url, bool(kept)) for url, kept in found.all())
        read = {
            r.mcp_server_url
            for r in await credential_store.list_credentials(
                s, tenant_id=named.tenant, agent_id=agent
            )
        }
        read_tokens = await tokens_store.list_connector_token_urls(
            s, tenant_id=named.tenant, agent_id=agent, account_id=named.ana
        )
    for label, address, left_out in AWKWARD_ADDRESSES:
        python = key_targets.is_integration_target(address)
        assert (python, not sql[address], not sql_tokens[address]) == (left_out,) * 3, label
        assert (address in read, address in read_tokens) == (not left_out,) * 2, label
        if address in exact:
            assert left_out, f"{label}: the key home reads it, so no tool server may"
        reads_as_target = python or canonical_mcp_url(address).startswith(
            key_targets.INTEGRATION_TARGET
        )
        assert key_targets.reserved_address(address) == reads_as_target, label
        with contextlib.suppress(key_targets.IntegrationTargetRefused):
            key_targets.refuse_integration_target(address)
            assert not reads_as_target and address not in exact, label


async def test_the_integration_writers_write_only_a_registered_integrations_exact_target(
    named: _Named,
) -> None:
    """A shared key and a person's own sign-in are saved only for a name the registry
    holds, at the target the writer builds; any other name is refused before a write, and a
    person's sign-in only where the integration has one. The key home reads both back."""
    from daimon.core._models import AgentMcpCredential, ConnectorToken
    from daimon.core.stores import space_keys
    from sqlalchemy import select

    space = workspace_space_id(named.tenant)
    async with named.sessions.begin() as s:
        for name in ("DUB", " dub", "dub/", "daimon:integration/dub", "unknown"):
            with pytest.raises(space_keys.UnknownIntegration):
                await space_keys.save_shared_key(
                    s, tenant_id=named.tenant, space_id=space, integration=name, values={}
                )
        with pytest.raises(space_keys.UnknownIntegration):
            await space_keys.save_own_sign_in(
                s,
                tenant_id=named.tenant,
                space_id=space,
                account_id=named.ana,
                integration=DUB,
                values={"access_token": "a", "client_id": "c", "token_endpoint": "e"},
            )
        await space_keys.save_shared_key(
            s,
            tenant_id=named.tenant,
            space_id=named_space_id(named.tenant, "core"),
            integration=DUB,
            values={"api_key": "k"},
        )
        await space_keys.save_own_sign_in(
            s,
            tenant_id=named.tenant,
            space_id=space,
            account_id=named.ana,
            integration=HUBSPOT,
            values={
                "access_token": "ana-token",
                "client_id": "client",
                "token_endpoint": "https://vendor.example/token",
                "expires_at": 4_000_000_000,
            },
        )
    async with named.sessions() as s:
        stored = {
            *await s.scalars(select(AgentMcpCredential.mcp_server_url)),
            *await s.scalars(select(ConnectorToken.server_url)),
        }
    assert stored == {"daimon:integration/dub", "daimon:integration/hubspot"}
    assert await _key(named, _call(named, room=CORE_ROOM), DUB) == {"api_key": "k"}
    mine = await _key(named, _call(named, room=None), HUBSPOT)
    assert (mine["access_token"], mine["expires_at"]) == ("ana-token", 4_000_000_000)
