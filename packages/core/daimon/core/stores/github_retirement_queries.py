"""Store-owned SQL for the GitHub retirement inventory."""

from __future__ import annotations

from daimon.core.stores.github_installation_coverage import installation_covers_repo_sql

# Select the confirmation before testing its status, as repo_for_agent does.
# The installation checks mirror list_live_grant_repositories. Keep this CTE
# shared by the guard, the working-repo carry, and preview diagnostics.
RETIREMENT_LIVE_GRANTS_SQL = f"""
    SELECT g.tenant_id, g.agent_id, g.repo_id, g.is_working_repo,
           lower(r.repo_full_name) AS repo_name, r.repo_full_name
    FROM agent_github_grants g
    JOIN LATERAL (
        SELECT r.repo_full_name, r.status, r.installation_id
        FROM tenant_github_repos r
        WHERE r.tenant_id = g.tenant_id AND r.repo_id = g.repo_id
          AND (r.scope_agent_id = g.agent_id OR r.scope_agent_id IS NULL)
        ORDER BY r.scope_agent_id IS NULL
        LIMIT 1
    ) r ON true
    JOIN github_app_installations i ON i.installation_id = r.installation_id
    WHERE NOT g.staged AND r.status = 'active'
      AND {installation_covers_repo_sql("r.repo_full_name", "i")}
"""

# Use the same credential inventory for the loss guard and the sessions that
# must stop carrying retired credentials. A binding has no tenant column; its
# owner is resolved only from a scoped row or an exact known live session.
RETIREMENT_AFFECTED_AGENTS_SQL = """
    SELECT tenant_id, agent_id FROM agent_files
      WHERE key IN ('GH_TOKEN', 'GITHUB_TOKEN')
    UNION SELECT tenant_id, agent_id FROM agent_repo_binding
    UNION SELECT tenant_id, agent_id FROM agent_skill_repo_credentials
    UNION SELECT m.tenant_id, b.agent_id FROM agent_github_binding b
      LEFT JOIN agent_github_mode m ON m.agent_id=b.agent_id
"""

# Each tenant-scoped source contributes independently for an affected agent.
# In particular, mode and grant rows must be considered even without a legacy
# binding; a disagreement is unsafe to resolve by choosing either tenant.
RETIREMENT_TENANT_EVIDENCE_SQL = f"""
    WITH scoped AS (
        SELECT tenant_id, agent_id FROM agent_github_mode
        UNION SELECT tenant_id, agent_id FROM agent_files
          WHERE key IN ('GH_TOKEN', 'GITHUB_TOKEN')
        UNION SELECT tenant_id, agent_id FROM agent_repo_binding
        UNION SELECT tenant_id, agent_id FROM agent_skill_repo_credentials
        UNION SELECT tenant_id, agent_id FROM agent_github_grants
    ), affected_agents AS (
        SELECT DISTINCT agent_id FROM ({RETIREMENT_AFFECTED_AGENTS_SQL}) a
    )
    SELECT scoped.tenant_id, scoped.agent_id
    FROM scoped JOIN affected_agents USING (agent_id)
"""
