"""A claim that leads to a new post or a new run skips an archived workspace.

For every shared claim query: an archived workspace's row is not claimed and does not
block another workspace's; once the workspace is restored, it is claimed. The claims that
have a test of their own (request expiry, connect notices, budget alerts) are in
`test_github_access_requests.py`, `test_github_connect.py` and `test_channel_budget_notice.py`.
"""

from __future__ import annotations

import ast
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from daimon.core._models import LeadIntakeConfig
from daimon.core.stores import connection_requests as requests
from daimon.core.stores import connection_run_asks as run_asks
from daimon.core.stores import connections as connection_store
from daimon.core.stores import lead_intake_notices, workflow_runs
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.workflows import NOW, make_world
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Claim = Callable[[AsyncSession], Awaitable[set[uuid.UUID]]]
Setup = Callable[[AsyncSession], Awaitable[tuple[uuid.UUID, Claim]]]

_AGENT: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
    "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
}


async def _connection_request(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    tenant = await make_tenant(session)
    connection = await _docs_connection(session, tenant.id)
    await requests.open_request(
        session, tenant_id=tenant.id, kind="tools", connection_id=connection.id,
        payload={"tools": ["find"]}, requested_by=None,  # type: ignore[arg-type]
    )  # fmt: skip
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        # The claim marks its rows, so a fresh `now` past the lapse reads them again.
        rows = await requests.claim_uncarded(
            s, platform="discord", now=NOW + timedelta(minutes=1) * _Later.next()
        )
        return {r.tenant_id for r in rows}

    return tenant.id, claim


async def _share_notice(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    tenant = await make_tenant(session)
    asker = await make_account(session, tenant=tenant)
    admin = await make_account(session, tenant=tenant)
    person = await make_account(session, tenant=tenant)
    connection = await _docs_connection(session, tenant.id)
    await connection_store.add_share(
        session, tenant_id=tenant.id, connection_id=connection.id, audience="person",
        person_id=person.id, state="approved", requested_by=asker.id, decided_by=admin.id,
        now=NOW,
    )  # fmt: skip
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        rows = await connection_store.claim_untold_shares(
            s, platform="discord", now=NOW + timedelta(minutes=1) * _Later.next()
        )
        return {r.tenant_id for r in rows}

    return tenant.id, claim


async def _run_ask(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    tenant = await make_tenant(session)
    owner = await make_account(session, tenant=tenant)
    connection = await _docs_connection(session, tenant.id)
    await run_asks.open_ask(
        session, tenant_id=tenant.id, account_id=owner.id, agent_id="ag", kind="routine",
        place_id="p", connection_id=connection.id,
    )  # fmt: skip
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        rows = await run_asks.claim_uncarded(
            s, platform="discord", now=NOW + timedelta(minutes=1) * _Later.next()
        )
        return {r.tenant_id for r in rows}

    return tenant.id, claim


async def _publish_request(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    world = await make_world(session, {"f": {"kind": "finish"}}, "f")
    await publish_requests.open_request(
        session, tenant_id=world.tenant_id, workflow_id=world.workflow_id, revision=1,
        spec={"name": "T"}, note="", grants=[], requested_by=world.owner,
    )  # fmt: skip
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        rows = await publish_requests.claim_uncarded(s, platform="discord")
        # Hand the card back, so the next look sees the row again.
        for row in rows:
            await publish_requests.unclaim(s, row.id, "cards")
        return {r.tenant_id for r in rows}

    return world.tenant_id, claim


async def _lead_intake(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    tenant = await make_tenant(session)
    session.add(LeadIntakeConfig(tenant_id=tenant.id, config={}, encrypted_credentials=b"x"))
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        return set(await lead_intake_notices.configured_tenants(async_sessionmaker(bind=s.bind)))

    return tenant.id, claim


async def _ready_step(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    world = await make_world(session, _AGENT, "a")
    await world.run()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        return {t for _, t, _, _ in await workflow_runs.ready_steps(s, now=NOW, limit=20)}

    return world.tenant_id, claim


class _Later:
    """Each look is later than the last, past the lapse of a claim the one before made."""

    count = 0

    @classmethod
    def next(cls) -> int:
        cls.count += 15
        return cls.count


async def _docs_connection(session: AsyncSession, tenant_id: uuid.UUID) -> Any:
    return await connection_store.create_connection(
        session, tenant_id=tenant_id, key="docs", name="Docs", url="https://docs.example.com/mcp",
        sign_in="none", signed_server=None, added_by=None,
    )  # fmt: skip


CASES: dict[str, Setup] = {
    "connection request card": _connection_request,
    "connection share notice": _share_notice,
    "connection run ask": _run_ask,
    "publish request card": _publish_request,
    "lead intake notices": _lead_intake,
    "ready workflow step": _ready_step,
}


@pytest.mark.parametrize("case", list(CASES))
async def test_an_archived_workspace_is_not_claimed_and_blocks_no_one(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession], case: str
) -> None:
    archived, claim = await CASES[case](db_session)
    live, _ = await CASES[case](db_session)
    await set_provision_status(db_session_factory, tenant_id=archived, archive=True)
    db_session.expire_all()
    assert live in await claim(db_session), "the live workspace is claimed"
    assert archived not in await claim(db_session), "the archived one is skipped"
    await set_provision_status(db_session_factory, tenant_id=archived, clear_archive=True)
    db_session.expire_all()
    assert archived in await claim(db_session), "restored, it is claimed"


_CORE = Path(__file__).parents[1] / "daimon" / "core"

# Claim queries behind a post or a run: each names the archived filter. A new claim query
# whose name looks like one of these must be added here, or to _EXEMPT with its reason.
_FILTERED = {
    "stores/github_access_requests.py": ["claim_due_expiry_group"],
    "stores/github_connect_notices.py": ["claim_next"],
    "stores/channel_budgets.py": ["list_alert_budgets"],
    "channel_budget_notice.py": ["claim_budget_alert_post"],
    "stores/workflow_publish_requests.py": ["_on", "claim_uncarded", "claim_untold"],
    "stores/connection_requests.py": ["_on", "claim_uncarded", "claim_untold"],
    "stores/connection_run_asks.py": ["claim_uncarded"],
    "stores/connection_moves.py": ["claim_untold"],
    "stores/connections.py": ["claim_untold_shares"],
    "stores/lead_intake_notices.py": ["configured_tenants"],
    "stores/workflow_triggers.py": [
        "claim_accepted_events",
        "claim_due_schedules",
        "claim_due_polls",
    ],
    "stores/workflow_runs.py": ["ready_steps", "claim_step", "due_waits", "due_poll_waits"],
    "stores/workflow_deliveries.py": ["claim_deliveries"],
    "stores/routines.py": ["claim_routine_deliveries", "take_owner_notices", "claim_due_fireable"],
    "stores/watches.py": ["claim_import_notice"],
}
_EXEMPT = {
    (
        "stores/agent_notices.py",
        "take_agent_notices",
    ): "inside an admitted turn, for its own thread",
    (
        "stores/channel_budgets.py",
        "claim_exhausted_notice",
    ): "called only by claim_budget_notice, inside an admitted turn",
    (
        "stores/channel_budgets.py",
        "claim_budget_alert",
    ): "called only by claim_budget_alert_post, which refuses an archived workspace",
    ("stores/connector_tokens.py", "claim_refresh"): "refreshes a token; posts nothing",
    ("stores/delivered_files.py", "claim_fold"): "bookkeeping of files already delivered",
    ("stores/direct_messages.py", "claim_message"): "deduplicates an inbound message",
    ("stores/discord_message_admissions.py", "claim_message"): "deduplicates an inbound message",
    (
        "stores/teams_message_admissions.py",
        "claim_teams_message",
    ): "deduplicates an inbound message",
    (
        "stores/web_invites.py",
        "claim_invite",
    ): "redeems an invite a person opened; an inbound request",
    ("stores/dm_carry_overs.py", "take_carry_over"): "read inside an admitted turn",
    ("stores/thread_agent_bindings.py", "take_handoff_summary"): "read inside an admitted turn",
    (
        "stores/thread_provider_releases.py",
        "take_request",
    ): "state of a thread, read inside an admitted turn",
    ("stores/workflow_waits.py", "take_event"): "an inbound answer to a wait",
    (
        "stores/eval_runs.py",
        "claim_item",
    ): "evaluation runs in the hidden eval tenant; no chat post",
    ("stores/github_installation_reconciliation.py", "claim_due"): "reads GitHub; posts nothing",
    ("stores/github_push_resync.py", "claim_due"): "reads GitHub; posts nothing",
    (
        "stores/github_user_access.py",
        "due_answers",
    ): "asks GitHub for access answers; posts nothing",
    ("stores/github_user_access.py", "due_repos"): "asks GitHub for repositories; posts nothing",
    (
        "stores/mux_state.py",
        "claim_send",
    ): "an operation inside an admitted turn, fenced by its lease",
    (
        "stores/pending_file_deletes.py",
        "list_due_pending_file_deletes",
    ): "deletes files; posts nothing",
    ("stores/retention.py", "claim_rule"): "deletes old data; posts nothing",
    (
        "stores/task_continuations.py",
        "claim_continuation",
    ): "claims a row its caller already chose; the wake hooks refuse an archived workspace first",
    (
        "stores/task_continuations.py",
        "claim_wake_row",
    ): "claims a row its caller already chose; the wake hooks refuse an archived workspace first",
    (
        "stores/watches.py",
        "claim_poll_watches",
    ): "the SQL function claim_watch_polls skips archived tenants",
    (
        "stores/github_new_repo_notices.py",
        "claim_next_notice",
    ): "an admin opening the setup panel; an interaction, which the way-in gate admits or refuses",
    (
        "stores/github_new_repo_notices.py",
        "claim_notice_group",
    ): "same: sent when an admin opens the setup panel",
    (
        "stores/github_removal_notices.py",
        "claim_notice",
    ): "same: sent when an admin opens the setup panel",
    (
        "stores/task_continuations.py",
        "list_due_wake_rows",
    ): "read by the wake poller, whose adapter hook refuses an archived workspace and pushes the thread back",
    (
        "stores/task_continuations.py",
        "list_due_watch_report_rows",
    ): "read by the watch report poller, whose adapter hook refuses an archived workspace",
    (
        "stores/lead_intake_notices.py",
        "claim_delivery",
    ): "records one delivery of a tenant that configured_tenants already named",
    ("stores/host_call_cards.py", "claim"): "finishes a card of a call that is already running",
    (
        "stores/helper_asks.py",
        "claim_queued",
    ): "a question inside a running turn; no post of its own",
    ("stores/workflow_proposals.py", "claim_send"): "sent inside an admitted turn",
    (
        "stores/credential_requests.py",
        "claim_held_presses",
    ): "answers a press, an interaction the way-in gate admits",
}


def _functions(relative: str) -> dict[str, str]:
    source = (_CORE / relative).read_text()
    return {
        node.name: ast.get_source_segment(source, node) or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef)
    }


def _filters_archived(source: str, name: str) -> bool:
    """`claim_uncarded` and `claim_untold` filter through their module's `_on`."""
    return (
        "archived_at" in source
        or "background_tenant_ids" in source
        or ("_on(platform)" in source and name != "_on")
    )


def test_every_claim_behind_a_post_names_the_archived_filter() -> None:
    missing = [
        f"{path}:{name}"
        for path, names in _FILTERED.items()
        for name in names
        if not _filters_archived(_functions(path).get(name, ""), name)
    ]
    assert missing == [], f"these claims must skip archived workspaces: {missing}"


def test_a_new_claim_query_is_filtered_or_exempt_with_a_reason() -> None:
    known = {(path, name) for path, names in _FILTERED.items() for name in names} | set(_EXEMPT)
    pattern = re.compile(r"^(claim_|due_|list_due_|take_)")
    unknown = [
        f"{path.relative_to(_CORE)}:{name}"
        for path in sorted((_CORE / "stores").glob("*.py"))
        for name in _functions(str(path.relative_to(_CORE)))
        if pattern.match(name) and (str(path.relative_to(_CORE)), name) not in known
    ]
    assert unknown == [], (
        "name the archived filter of each claim query for a post or a run in _FILTERED, or "
        f"give the reason it needs none in _EXEMPT: {unknown}"
    )
