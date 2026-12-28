"""Operator report of the repositories each person would reach on an agent."""

from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.credential_env import withheld_keys
from daimon.core.github_person_answers import ensure, reach_for_request
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.github_access import agent_repository_inventory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _levels(rows: tuple[Any, ...]) -> dict[str, str]:
    return {repo.repo_full_name: level for _, repo, level in rows}


def _counts(levels: dict[str, str]) -> dict[str, int]:
    return {
        "read": sum(level == "read" for level in levels.values()),
        "write": sum(level == "write" for level in levels.values()),
    }


def _losses(today: dict[str, str], on: dict[str, str]) -> list[str]:
    losses: list[str] = []
    for name, level in sorted(today.items()):
        next_level = on.get(name, "none")
        if next_level == "none" or level == "write" and next_level == "read":
            losses.append(f"{name}: {level} to {next_level}")
    return losses


async def report_agent(
    sessions: async_sessionmaker[AsyncSession],
    config: Settings,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    agent_name: str,
    agent_ref: str | None = None,
) -> dict[str, Any]:
    """Use the request reader for each person; never put key values in the result."""
    now = datetime.now(UTC)
    native_agent_id = agent_ref or agent_name
    async with sessions() as session:
        inventory = await agent_repository_inventory(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        accounts = list(
            await session.scalars(
                text("SELECT id FROM accounts WHERE tenant_id = :tenant ORDER BY id"),
                {"tenant": tenant_id},
            )
        )
        routines = (
            await session.execute(
                text("""
            SELECT r.id, r.name, r.created_by_user_id, p.account_id
            FROM routines r
            LEFT JOIN tenants t ON t.id = r.tenant_id
            LEFT JOIN platform_principals p ON p.tenant_id = r.tenant_id
                AND p.platform = t.platform AND p.external_id = r.created_by_user_id
            WHERE r.tenant_id = :tenant AND r.agent_id = :agent
            ORDER BY r.id
        """),
                {"tenant": tenant_id, "agent": native_agent_id},
            )
        ).all()
        keys = (
            await session.execute(
                text("""
            SELECT jti, account_id FROM mcp_tokens
            WHERE tenant_id = :tenant AND agent_id = :agent AND kind = 'agent'
                AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > :now)
            ORDER BY created_at
        """),
                {"tenant": tenant_id, "agent": str(agent_id), "now": now},
            )
        ).all()
        workflows = (
            (
                await session.execute(
                    text("""
            SELECT DISTINCT run_as_account_id FROM workflow_runs
            WHERE tenant_id = :tenant AND run_as_account_id IS NOT NULL
        """),
                    {"tenant": tenant_id},
                )
            )
            .scalars()
            .all()
        )
        shared_threads = int(
            (
                await session.scalar(
                    text("""
            SELECT count(*) FROM thread_sessions
            WHERE tenant_id = :tenant AND ma_agent_id = :agent
                AND account_id IS NULL AND last_turn_at >= :since
        """),
                    {
                        "tenant": tenant_id,
                        "agent": native_agent_id,
                        "since": now - timedelta(days=30),
                    },
                )
            )
            or 0
        )
        active_people = int(
            (
                await session.scalar(
                    text("""
            SELECT count(DISTINCT account_id) FROM thread_sessions
            WHERE tenant_id = :tenant AND ma_agent_id = :agent
                AND account_id IS NOT NULL AND last_turn_at >= :since
        """),
                    {
                        "tenant": tenant_id,
                        "agent": native_agent_id,
                        "since": now - timedelta(days=1),
                    },
                )
            )
            or 0
        )
        saved = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
        private_skills = list(
            await session.scalars(
                text("""
            SELECT DISTINCT source_repo_url FROM user_skills
            WHERE tenant_id = :tenant AND agent_name = :agent
                AND source = 'repo' AND source_repo_url <> ''
                AND EXISTS (
                    SELECT 1 FROM tenant_github_repos r
                    JOIN github_repo_facts f ON f.tenant_id = r.tenant_id AND f.repo_id = r.repo_id
                    WHERE r.tenant_id = user_skills.tenant_id
                        AND lower(regexp_replace(source_repo_url, '\\.git/?$', '')) =
                            lower('https://github.com/' || r.repo_full_name)
                        AND f.visibility = 'private'
                )
        """),
                {"tenant": tenant_id, "agent": agent_name},
            )
        )
        installation_ids = sorted({repo.installation_id for _, repo in inventory})
        budgets = (
            (
                await session.execute(
                    text("""
            SELECT installation_id, hour_limit FROM github_installation_budget
            WHERE installation_id = ANY(:ids)
        """),
                    {"ids": installation_ids},
                )
            ).all()
            if installation_ids
            else ()
        )

    people: list[dict[str, Any]] = []
    not_checked: list[str] = []
    no_account: list[str] = []
    cold_started = time.monotonic()
    for account_id in accounts:
        await ensure(
            sessions,
            config,
            fernet,
            tenant_id,
            agent_id,
            account_id,
            mode="on",
            wait=None,
            background=True,
        )
        on_reach = await reach_for_request(
            sessions,
            config,
            fernet,
            tenant_id,
            agent_id,
            account_id,
            wait=0,
            evaluate="on",
        )
        live_reach = await reach_for_request(
            sessions,
            config,
            fernet,
            tenant_id,
            agent_id,
            account_id,
            wait=0,
        )
        account = str(account_id)
        if on_reach.state == "no_tie":
            no_account.append(account)
        if not on_reach.settled:
            not_checked.append(account)
        today = _levels(live_reach.rows)
        on = _levels(on_reach.rows)
        people.append(
            {
                "account_id": account,
                "github_account": on_reach.identity.login if on_reach.identity else None,
                "state": on_reach.state,
                "today": _counts(today),
                "on": _counts(on) if on_reach.settled else None,
                "losses": _losses(today, on) if on_reach.settled else [],
            }
        )
    cold_fill_seconds = round(time.monotonic() - cold_started, 3)
    limits: dict[int, int | None] = {
        int(row[0]): int(row[1]) if row[1] is not None else None for row in budgets
    }
    answers_to_keep_warm = active_people * len(inventory)
    cold_capacity = {
        installation_id: limit // 2 if limit is not None else None
        for installation_id, limit in limits.items()
    }
    return {
        "agent": agent_name,
        "agent_id": str(agent_id),
        "people": people,
        "not_checked_yet": not_checked,
        "no_github_account": no_account,
        "routines": [
            {
                "id": str(row.id),
                "name": row.name,
                "owner": str(row.account_id) if row.account_id else None,
            }
            for row in routines
        ],
        "agent_keys": [{"id": str(row.jti), "maker": str(row.account_id)} for row in keys],
        "workspace_workflow_run_as_accounts": sorted(str(account) for account in workflows),
        "workflow_run_as_scope": (
            "Workflow run-as accounts cover the workspace because runs do not record "
            "which agent answered."
        ),
        "shared_threads_last_30_days": shared_threads,
        "withheld_keys": sorted(withheld_keys(saved, "person")),
        "private_repository_skills": sorted(private_skills),
        "multiple_installations": len(installation_ids) > 1,
        "installation_hour_limits": limits,
        "load": {
            "active_people_last_day": active_people,
            "answers_to_keep_warm": answers_to_keep_warm,
            "warm_capacity_45_minutes": 13500,
            "over_warm_capacity": answers_to_keep_warm > 13500,
            "cold_capacity_per_hour": cold_capacity,
            "cold_fill_seconds": cold_fill_seconds,
        },
    }
