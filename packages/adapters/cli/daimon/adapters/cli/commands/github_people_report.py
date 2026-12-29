"""Operator report of the repositories each person would reach on an agent."""

from __future__ import annotations

import time
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
from cryptography.fernet import MultiFernet
from daimon.core.config import Settings
from daimon.core.credential_env import withheld_keys
from daimon.core.db import read_only_snapshot
from daimon.core.features.staged import github_person_mode
from daimon.core.github_person_answers import FillMeasurement, ensure
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.shared_threads import count_recent_shared_threads
from daimon.core.stores import github_person_identity, github_user_access, user_skills
from daimon.core.stores.agent_files import list_agent_files
from daimon.core.stores.github_access import (
    admissible_grant_rows,
    agent_repository_inventory,
    installation_tenants,
    request_repositories,
    warm_answer_candidates,
    warm_session_candidates,
)
from daimon.core.stores.github_installation_budget import hour_limits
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


async def _fill_report_answers(
    sessions: async_sessionmaker[AsyncSession],
    config: Settings,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    accounts: list[uuid.UUID],
    http: httpx.AsyncClient | None,
) -> list[FillMeasurement]:
    """The report's one allowed write phase: warm GitHub answers within its budget."""
    measurements: list[FillMeasurement] = []
    for account_id in accounts:
        fill = await ensure(
            sessions,
            config,
            fernet,
            tenant_id,
            agent_id,
            account_id,
            mode="on",
            wait=None,
            background=True,
            http=http,
        )
        if fill is not None:
            measurements.append(fill)
    return measurements


async def _warm_people(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    now: datetime,
    accounts: set[uuid.UUID] | None = None,
) -> dict[uuid.UUID, set[uuid.UUID]]:
    """Use the scheduler's candidate readers, counting only real accounts."""
    if accounts is None:
        accounts = set(
            await session.scalars(
                text("SELECT id FROM accounts WHERE tenant_id = :tenant"),
                {"tenant": tenant_id},
            )
        )
    eligible, _ = await warm_answer_candidates(session, tenant_id=tenant_id)
    recent, routers, requests = await warm_session_candidates(
        session, tenant_id=tenant_id, since=now - timedelta(days=1), now=now
    )
    active: dict[uuid.UUID, set[uuid.UUID]] = {}
    for ma_agent_id, account_id, _ in recent:
        candidate = derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=ma_agent_id)
        if candidate in eligible and account_id is not None and account_id in accounts:
            active.setdefault(candidate, set()).add(account_id)
    for candidate, account_id, _ in routers:
        if candidate in eligible and account_id is not None and account_id in accounts:
            active.setdefault(candidate, set()).add(account_id)
    for candidate, account_id in requests:
        if candidate in eligible and account_id is not None and account_id in accounts:
            active.setdefault(candidate, set()).add(account_id)
    return active


async def report_agent(
    sessions: async_sessionmaker[AsyncSession],
    config: Settings,
    fernet: MultiFernet | None,
    tenant_id: uuid.UUID,
    agent_id: uuid.UUID,
    agent_name: str,
    agent_ref: str | None = None,
    *,
    http: httpx.AsyncClient | None = None,
) -> dict[str, Any]:
    """Fill answers, then read the report through read-only database snapshots."""
    report_started = time.monotonic()
    now = datetime.now(UTC)
    native_agent_id = agent_ref or agent_name
    async with read_only_snapshot(sessions) as session:
        accounts = list(
            await session.scalars(
                text("SELECT id FROM accounts WHERE tenant_id = :tenant ORDER BY id"),
                {"tenant": tenant_id},
            )
        )
    fills = await _fill_report_answers(
        sessions, config, fernet, tenant_id, agent_id, accounts, http
    )
    cold_fill_seconds = sum(fill.elapsed_seconds for fill in fills if fill.answers_fetched)
    cold_fill_answers = sum(fill.answers_fetched for fill in fills)
    warm_refreshes = sum(fill.answers_refreshed for fill in fills)
    incomplete_fill = any(not fill.complete for fill in fills)

    async with read_only_snapshot(sessions) as session:
        accounts = list(
            await session.scalars(
                text("SELECT id FROM accounts WHERE tenant_id = :tenant ORDER BY id"),
                {"tenant": tenant_id},
            )
        )
        inventory = await agent_repository_inventory(
            session, tenant_id=tenant_id, agent_id=agent_id
        )
        account_set = set(accounts)
        pairings = await github_person_identity.list_pairings(session, tenant_id=tenant_id)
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
                AND surface IS NULL AND (purpose IS NULL OR purpose = 'coding')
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
        shared_threads = await count_recent_shared_threads(
            session,
            tenant_id=tenant_id,
            agent_id=native_agent_id,
            since=now - timedelta(days=30),
        )
        active = await _warm_people(session, tenant_id=tenant_id, now=now, accounts=account_set)
        active_people = len(active.get(agent_id, set()))
        saved = await list_agent_files(session, tenant_id=tenant_id, agent_id=agent_id)
        skill_rows = await user_skills.list_user_skills_for_agent_name(
            session, tenant_id=tenant_id, agent_name=agent_name
        )
        installation_ids = sorted({repo.installation_id for _, repo in inventory})

        people: list[dict[str, Any]] = []
        not_checked: list[str] = []
        no_account: list[str] = []
        for account_id in accounts:
            on_reach = await request_repositories(
                session, tenant_id=tenant_id, agent_id=agent_id, asker=account_id, evaluate="on"
            )
            live_reach = await request_repositories(
                session, tenant_id=tenant_id, agent_id=agent_id, asker=account_id
            )
            account = str(account_id)
            if on_reach.state == "no_tie":
                no_account.append(account)
            if not on_reach.settled:
                not_checked.append(account)
            today = _levels(admissible_grant_rows(live_reach.rows)[0])
            on = _levels(admissible_grant_rows(on_reach.rows)[0])
            people.append(
                {
                    "account_id": account,
                    "person_ref": account,
                    "github_account": on_reach.identity.login if on_reach.identity else None,
                    "state": on_reach.state,
                    "today": _counts(today),
                    "on": _counts(on) if on_reach.settled else None,
                    "losses": _losses(today, on) if on_reach.settled else [],
                }
            )
        for pairing in pairings:
            if pairing.account_id is not None:
                continue
            ref = f"{pairing.platform}:{pairing.platform_user_id}"
            if ref in not_checked:
                continue
            not_checked.append(ref)
            people.append(
                {
                    "account_id": None,
                    "person_ref": ref,
                    "github_account": pairing.login,
                    "state": "pending_account",
                    "today": None,
                    "on": None,
                    "losses": [],
                }
            )
        limits = await hour_limits(session, installation_ids)
        _, facts = await github_user_access.load(
            session,
            tenant_id=tenant_id,
            accounts={},
            repo_ids={repo.repo_id for _, repo in inventory},
        )
        warm_answers: dict[int, set[tuple[uuid.UUID, uuid.UUID, int]]] = {}
        for workspace in await installation_tenants(
            session, installation_ids=set(installation_ids)
        ):
            workspace_active = (
                active
                if workspace == tenant_id
                else await _warm_people(session, tenant_id=workspace, now=now)
            )
            for candidate, people_for_agent in workspace_active.items():
                if (workspace != tenant_id or candidate != agent_id) and await github_person_mode(
                    session, workspace, candidate
                ) not in (
                    "shadow",
                    "on",
                ):
                    continue
                for _, repo in await agent_repository_inventory(
                    session, tenant_id=workspace, agent_id=candidate
                ):
                    if repo.installation_id in installation_ids:
                        warm_answers.setdefault(repo.installation_id, set()).update(
                            (workspace, person, repo.repo_id) for person in people_for_agent
                        )
    answers_by_installation = {
        installation_id: len(warm_answers.get(installation_id, set()))
        for installation_id in installation_ids
    }
    answers_to_keep_warm = sum(answers_by_installation.values())
    repo_ids = {repo.repo_full_name.casefold(): repo.repo_id for _, repo in inventory}
    private_skills: set[str] = set()
    unknown_skills: set[str] = set()
    for skill in skill_rows:
        if skill.source != "repo" or not skill.source_repo_url:
            continue
        url = skill.source_repo_url.rstrip("/")
        if url.endswith(".git"):
            url = url[:-4]
        name = url.removeprefix("https://github.com/").casefold()
        repo_id = repo_ids.get(name) if url.startswith("https://github.com/") else None
        fact = facts.get(repo_id) if repo_id is not None else None
        if fact is None or fact.fresh_until <= datetime.now(UTC):
            unknown_skills.add(skill.source_repo_url)
        elif not github_user_access.is_public(fact.visibility):
            private_skills.add(skill.source_repo_url)
    cold_capacity = {
        installation_id: limit // 2 if limit is not None else None
        for installation_id, limit in limits.items()
    }
    measured_fill = cold_fill_answers > 0 and not incomplete_fill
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
        "private_repository_skills_not_checked": sorted(unknown_skills),
        "multiple_installations": len(installation_ids) > 1,
        "github_reported_hour_limits": limits,
        "report_elapsed_seconds": round(time.monotonic() - report_started, 3),
        "load": {
            "active_people_last_day": active_people,
            "answers_to_keep_warm": answers_to_keep_warm,
            "answers_to_keep_warm_by_installation": answers_by_installation,
            "warm_arithmetic_ceiling_45_minutes": 13500,
            "measured_warm_capacity_45_minutes": "not measured",
            "over_warm_capacity": "not measured",
            "cold_arithmetic_ceiling_per_hour": cold_capacity,
            "measured_cold_fill_seconds": round(cold_fill_seconds, 3)
            if measured_fill
            else "not measured",
            "measured_cold_fill_answers_fetched": cold_fill_answers
            if measured_fill
            else "not measured",
            "measured_warm_answer_refreshes": warm_refreshes
            if warm_refreshes and not incomplete_fill
            else "not measured",
        },
    }
