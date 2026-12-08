"""The descriptions, one family per module that registers tools.

A family module is named after the module under `daimon.adapters.mcp.tools` that
registers its tools, and holds three names: `NAMES`, every tool of the family; `DESCRIPTIONS`,
one description per name; and `DONE`, true once every name is described.

`LANES` splits the families among the builders who describe them. A lane edits only its
own family modules.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal

from daimon.core.described.families import (
    admins,
    agent_chat,
    agent_coding_keys,
    agent_edits,
    agent_memory,
    agent_removal,
    agent_tool_rules,
    agents,
    allowances,
    audit_log,
    away,
    channel_budgets,
    channel_copies,
    channel_environments,
    channel_rules,
    channel_skills,
    channels,
    cli_token,
    compute,
    credential_requests,
    credit_reports,
    environments,
    github_app,
    github_connect,
    github_remove_repo,
    github_requests,
    github_working_repo,
    helpers,
    here,
    host_web_fetch,
    hub,
    lead_intake,
    long_jobs,
    media,
    microsoft,
    models,
    monitored_activity,
    my_data,
    never_tag,
    notebook,
    operator_token_renew,
    ops_issues,
    own_tidy,
    progress_plans,
    promo_codes,
    promo_issuing,
    propagation,
    provider_config,
    publish,
    repo_memory,
    routine_run,
    routines,
    schedules,
    scope_settings,
    secret_shares,
    self_edit,
    self_knowledge,
    server_skills,
    sessions,
    setup_target,
    skill_library_edits,
    skill_uploads,
    skills,
    support,
    task_continuity,
    tenant_summary,
    thread_model,
    thread_overrides,
    tidy,
    time,
    timers,
    vault,
    watches,
    web_invites,
    web_people,
    web_workspace_settings,
    wizard,
    workflow_step,
    workflows,
)
from daimon.core.described.shape import Described

Lane = Literal["conversation", "setup", "runs", "people"]
"""A builder's share of the families: conversation and posting; agents and setup; skills,
workflows and runs; people, money and publishing."""


@dataclass(frozen=True, slots=True)
class Family:
    """One family module's three names."""

    names: frozenset[str]
    descriptions: tuple[Described, ...]
    done: bool


LANES: Final[Mapping[Lane, tuple[str, ...]]] = MappingProxyType(
    {
        "conversation": (
            "channels",
            "tidy",
            "own_tidy",
            "wizard",
            "never_tag",
            "progress_plans",
            "thread_overrides",
            "here",
            "time",
            "away",
            "helpers",
            "task_continuity",
            "timers",
            "schedules",
            "sessions",
            "agent_chat",
            "hub",
            "media",
            "host_web_fetch",
            "models",
            "self_knowledge",
        ),
        "setup": (
            "agents",
            "agent_edits",
            "agent_removal",
            "agent_tool_rules",
            "agent_memory",
            "agent_coding_keys",
            "admins",
            "channel_budgets",
            "channel_environments",
            "channel_rules",
            "channel_skills",
            "channel_copies",
            "environments",
            "provider_config",
            "thread_model",
            "scope_settings",
            "setup_target",
            "web_workspace_settings",
            "propagation",
            "credential_requests",
            "vault",
            "self_edit",
            "cli_token",
            "operator_token_renew",
        ),
        "runs": (
            "skills",
            "skill_library_edits",
            "skill_uploads",
            "server_skills",
            "workflows",
            "workflow_step",
            "routines",
            "routine_run",
            "watches",
            "long_jobs",
            "compute",
            "lead_intake",
            "repo_memory",
            "github_app",
            "github_connect",
            "github_requests",
            "github_remove_repo",
            "github_working_repo",
        ),
        "people": (
            "web_people",
            "web_invites",
            "my_data",
            "allowances",
            "credit_reports",
            "promo_codes",
            "promo_issuing",
            "support",
            "ops_issues",
            "audit_log",
            "monitored_activity",
            "tenant_summary",
            "notebook",
            "publish",
            "secret_shares",
            "microsoft",
        ),
    }
)
"""The family modules of each lane. Every family is in one lane."""

FAMILIES: Final[Mapping[str, Family]] = MappingProxyType(
    {
        "admins": Family(admins.NAMES, admins.DESCRIPTIONS, admins.DONE),
        "agent_chat": Family(agent_chat.NAMES, agent_chat.DESCRIPTIONS, agent_chat.DONE),
        "agent_coding_keys": Family(
            agent_coding_keys.NAMES, agent_coding_keys.DESCRIPTIONS, agent_coding_keys.DONE
        ),
        "agent_edits": Family(agent_edits.NAMES, agent_edits.DESCRIPTIONS, agent_edits.DONE),
        "agent_memory": Family(agent_memory.NAMES, agent_memory.DESCRIPTIONS, agent_memory.DONE),
        "agent_removal": Family(
            agent_removal.NAMES, agent_removal.DESCRIPTIONS, agent_removal.DONE
        ),
        "agent_tool_rules": Family(
            agent_tool_rules.NAMES, agent_tool_rules.DESCRIPTIONS, agent_tool_rules.DONE
        ),
        "agents": Family(agents.NAMES, agents.DESCRIPTIONS, agents.DONE),
        "allowances": Family(allowances.NAMES, allowances.DESCRIPTIONS, allowances.DONE),
        "audit_log": Family(audit_log.NAMES, audit_log.DESCRIPTIONS, audit_log.DONE),
        "away": Family(away.NAMES, away.DESCRIPTIONS, away.DONE),
        "channel_budgets": Family(
            channel_budgets.NAMES, channel_budgets.DESCRIPTIONS, channel_budgets.DONE
        ),
        "channel_copies": Family(
            channel_copies.NAMES, channel_copies.DESCRIPTIONS, channel_copies.DONE
        ),
        "channel_environments": Family(
            channel_environments.NAMES, channel_environments.DESCRIPTIONS, channel_environments.DONE
        ),
        "channel_rules": Family(
            channel_rules.NAMES, channel_rules.DESCRIPTIONS, channel_rules.DONE
        ),
        "channel_skills": Family(
            channel_skills.NAMES, channel_skills.DESCRIPTIONS, channel_skills.DONE
        ),
        "channels": Family(channels.NAMES, channels.DESCRIPTIONS, channels.DONE),
        "cli_token": Family(cli_token.NAMES, cli_token.DESCRIPTIONS, cli_token.DONE),
        "compute": Family(compute.NAMES, compute.DESCRIPTIONS, compute.DONE),
        "credential_requests": Family(
            credential_requests.NAMES, credential_requests.DESCRIPTIONS, credential_requests.DONE
        ),
        "credit_reports": Family(
            credit_reports.NAMES, credit_reports.DESCRIPTIONS, credit_reports.DONE
        ),
        "environments": Family(environments.NAMES, environments.DESCRIPTIONS, environments.DONE),
        "github_app": Family(github_app.NAMES, github_app.DESCRIPTIONS, github_app.DONE),
        "github_connect": Family(
            github_connect.NAMES, github_connect.DESCRIPTIONS, github_connect.DONE
        ),
        "github_remove_repo": Family(
            github_remove_repo.NAMES, github_remove_repo.DESCRIPTIONS, github_remove_repo.DONE
        ),
        "github_requests": Family(
            github_requests.NAMES, github_requests.DESCRIPTIONS, github_requests.DONE
        ),
        "github_working_repo": Family(
            github_working_repo.NAMES, github_working_repo.DESCRIPTIONS, github_working_repo.DONE
        ),
        "helpers": Family(helpers.NAMES, helpers.DESCRIPTIONS, helpers.DONE),
        "here": Family(here.NAMES, here.DESCRIPTIONS, here.DONE),
        "host_web_fetch": Family(
            host_web_fetch.NAMES, host_web_fetch.DESCRIPTIONS, host_web_fetch.DONE
        ),
        "hub": Family(hub.NAMES, hub.DESCRIPTIONS, hub.DONE),
        "lead_intake": Family(lead_intake.NAMES, lead_intake.DESCRIPTIONS, lead_intake.DONE),
        "long_jobs": Family(long_jobs.NAMES, long_jobs.DESCRIPTIONS, long_jobs.DONE),
        "media": Family(media.NAMES, media.DESCRIPTIONS, media.DONE),
        "microsoft": Family(microsoft.NAMES, microsoft.DESCRIPTIONS, microsoft.DONE),
        "models": Family(models.NAMES, models.DESCRIPTIONS, models.DONE),
        "monitored_activity": Family(
            monitored_activity.NAMES, monitored_activity.DESCRIPTIONS, monitored_activity.DONE
        ),
        "my_data": Family(my_data.NAMES, my_data.DESCRIPTIONS, my_data.DONE),
        "never_tag": Family(never_tag.NAMES, never_tag.DESCRIPTIONS, never_tag.DONE),
        "notebook": Family(notebook.NAMES, notebook.DESCRIPTIONS, notebook.DONE),
        "operator_token_renew": Family(
            operator_token_renew.NAMES, operator_token_renew.DESCRIPTIONS, operator_token_renew.DONE
        ),
        "ops_issues": Family(ops_issues.NAMES, ops_issues.DESCRIPTIONS, ops_issues.DONE),
        "own_tidy": Family(own_tidy.NAMES, own_tidy.DESCRIPTIONS, own_tidy.DONE),
        "progress_plans": Family(
            progress_plans.NAMES, progress_plans.DESCRIPTIONS, progress_plans.DONE
        ),
        "promo_codes": Family(promo_codes.NAMES, promo_codes.DESCRIPTIONS, promo_codes.DONE),
        "promo_issuing": Family(
            promo_issuing.NAMES, promo_issuing.DESCRIPTIONS, promo_issuing.DONE
        ),
        "propagation": Family(propagation.NAMES, propagation.DESCRIPTIONS, propagation.DONE),
        "provider_config": Family(
            provider_config.NAMES, provider_config.DESCRIPTIONS, provider_config.DONE
        ),
        "publish": Family(publish.NAMES, publish.DESCRIPTIONS, publish.DONE),
        "repo_memory": Family(repo_memory.NAMES, repo_memory.DESCRIPTIONS, repo_memory.DONE),
        "routine_run": Family(routine_run.NAMES, routine_run.DESCRIPTIONS, routine_run.DONE),
        "routines": Family(routines.NAMES, routines.DESCRIPTIONS, routines.DONE),
        "schedules": Family(schedules.NAMES, schedules.DESCRIPTIONS, schedules.DONE),
        "scope_settings": Family(
            scope_settings.NAMES, scope_settings.DESCRIPTIONS, scope_settings.DONE
        ),
        "secret_shares": Family(
            secret_shares.NAMES, secret_shares.DESCRIPTIONS, secret_shares.DONE
        ),
        "self_edit": Family(self_edit.NAMES, self_edit.DESCRIPTIONS, self_edit.DONE),
        "self_knowledge": Family(
            self_knowledge.NAMES, self_knowledge.DESCRIPTIONS, self_knowledge.DONE
        ),
        "server_skills": Family(
            server_skills.NAMES, server_skills.DESCRIPTIONS, server_skills.DONE
        ),
        "sessions": Family(sessions.NAMES, sessions.DESCRIPTIONS, sessions.DONE),
        "setup_target": Family(setup_target.NAMES, setup_target.DESCRIPTIONS, setup_target.DONE),
        "skill_library_edits": Family(
            skill_library_edits.NAMES, skill_library_edits.DESCRIPTIONS, skill_library_edits.DONE
        ),
        "skill_uploads": Family(
            skill_uploads.NAMES, skill_uploads.DESCRIPTIONS, skill_uploads.DONE
        ),
        "skills": Family(skills.NAMES, skills.DESCRIPTIONS, skills.DONE),
        "support": Family(support.NAMES, support.DESCRIPTIONS, support.DONE),
        "task_continuity": Family(
            task_continuity.NAMES, task_continuity.DESCRIPTIONS, task_continuity.DONE
        ),
        "tenant_summary": Family(
            tenant_summary.NAMES, tenant_summary.DESCRIPTIONS, tenant_summary.DONE
        ),
        "thread_model": Family(thread_model.NAMES, thread_model.DESCRIPTIONS, thread_model.DONE),
        "thread_overrides": Family(
            thread_overrides.NAMES, thread_overrides.DESCRIPTIONS, thread_overrides.DONE
        ),
        "tidy": Family(tidy.NAMES, tidy.DESCRIPTIONS, tidy.DONE),
        "time": Family(time.NAMES, time.DESCRIPTIONS, time.DONE),
        "timers": Family(timers.NAMES, timers.DESCRIPTIONS, timers.DONE),
        "vault": Family(vault.NAMES, vault.DESCRIPTIONS, vault.DONE),
        "watches": Family(watches.NAMES, watches.DESCRIPTIONS, watches.DONE),
        "web_invites": Family(web_invites.NAMES, web_invites.DESCRIPTIONS, web_invites.DONE),
        "web_people": Family(web_people.NAMES, web_people.DESCRIPTIONS, web_people.DONE),
        "web_workspace_settings": Family(
            web_workspace_settings.NAMES,
            web_workspace_settings.DESCRIPTIONS,
            web_workspace_settings.DONE,
        ),
        "wizard": Family(wizard.NAMES, wizard.DESCRIPTIONS, wizard.DONE),
        "workflow_step": Family(
            workflow_step.NAMES, workflow_step.DESCRIPTIONS, workflow_step.DONE
        ),
        "workflows": Family(workflows.NAMES, workflows.DESCRIPTIONS, workflows.DONE),
    }
)
"""Every family, by its module's name."""
