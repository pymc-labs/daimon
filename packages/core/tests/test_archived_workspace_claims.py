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
from daimon.core._models import LeadIntakeConfig, WorkflowRun, WorkflowWait
from daimon.core.stores import connection_run_asks as run_asks
from daimon.core.stores import connections as connection_store
from daimon.core.stores import github_asks, lead_intake_notices, workflow_runs, workflow_waits
from daimon.core.stores import workflow_publish_requests as publish_requests
from daimon.core.stores.tenants import set_provision_status
from daimon.testing.factories import make_account, make_tenant
from daimon.testing.workflows import NOW, make_world
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

Claim = Callable[[AsyncSession], Awaitable[set[uuid.UUID]]]
Setup = Callable[[AsyncSession], Awaitable[tuple[uuid.UUID, Claim]]]

_AGENT: dict[str, Any] = {
    "a": {"kind": "agent", "instructions": "Do it", "next": "f"},
    "f": {"kind": "finish", "output": "${{ steps.a.output }}"},
}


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


async def _github_ask(session: AsyncSession, *, delivering: bool) -> tuple[uuid.UUID, Claim]:
    tenant = await make_tenant(session)
    await github_asks.add(
        session,
        tenant_id=tenant.id,
        values={
            "comment_key": f"issue_comment:{uuid.uuid4()}",
            "installation_id": 9,
            "repo_id": 3,
            "repo_full_name": "acme/model",
            "pr_number": 12,
            "asker_id": 5,
            "asker_login": "ana",
            "kind": "review",
            "question": "review",
            "comment_path": "issues/comments/1",
            "reply_to": None,
            "state": "delivering" if delivering else "queued",
            "delivery_payload": {"body": "Done."} if delivering else None,
            "delivery_kind": "notice" if delivering else None,
        },
    )
    await session.commit()

    async def claim(s: AsyncSession) -> set[uuid.UUID]:
        rows = await (
            github_asks.deliveries(s, limit=20) if delivering else github_asks.queued(s, limit=20)
        )
        return {r.tenant_id for r in rows}

    return tenant.id, claim


async def _github_queued(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    return await _github_ask(session, delivering=False)


async def _github_delivery(session: AsyncSession) -> tuple[uuid.UUID, Claim]:
    return await _github_ask(session, delivering=True)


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
    "github queued ask": _github_queued,
    "connection run ask": _run_ask,
    "publish request card": _publish_request,
    "lead intake notices": _lead_intake,
    "ready workflow step": _ready_step,
}


async def test_archived_github_delivery_is_taken_only_for_terminal_resolution(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    archived, claim = await _github_delivery(db_session)
    await set_provision_status(db_session_factory, tenant_id=archived, archive=True)
    db_session.expire_all()
    assert archived in await claim(db_session), "the resolver must discard the saved post"
    # The real-row runner table checks that this claim stops the ask without a GitHub read or post.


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


async def _queued_world(session: AsyncSession, *, age: int) -> tuple[uuid.UUID, uuid.UUID]:
    """A workflow's tenant and its run, set back to queued as `age` hours old."""
    world = await make_world(session, _AGENT, "a")
    run = await world.run()
    await session.execute(
        update(WorkflowRun)
        .where(WorkflowRun.id == run.id)
        .values(
            status="queued",
            created_at=NOW - timedelta(hours=age),
            deadline_at=NOW - timedelta(hours=age),
        )
    )
    await session.commit()
    return world.tenant_id, run.id


async def test_archived_runs_do_not_starve_a_live_workspace_or_time_out_while_archived(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """Older queued or overdue runs of an archived workspace fill no slot of the batch, are not
    promoted, and a deadline that passes while archived does not time the run out."""
    archived, old_run = await _queued_world(db_session, age=5)
    _, other_old = await _queued_world(db_session, age=4)
    await set_provision_status(db_session_factory, tenant_id=archived, archive=True)
    live, live_run = await _queued_world(db_session, age=1)
    async with db_session_factory() as s:
        queued = await workflow_runs.queued_runs(s, limit=2)
        await s.execute(update(WorkflowRun).values(status="running"))
        overdue = await workflow_runs.overdue_runs(s, now=NOW, limit=2)
    assert old_run not in queued and old_run not in overdue
    assert live_run in queued and other_old in queued
    assert overdue == [other_old, live_run]
    await set_provision_status(db_session_factory, tenant_id=archived, clear_archive=True)
    async with db_session_factory() as s:
        assert (await workflow_runs.overdue_runs(s, now=NOW, limit=1)) == [old_run]
    assert live != archived


async def test_archived_event_waits_do_not_fill_the_batch(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    waits: dict[str, uuid.UUID] = {}
    for name in ("archived", "live"):
        world = await make_world(db_session, _AGENT, "a")
        run = await world.run()
        step = (await world.steps(run.id))["a"]
        wait = WorkflowWait(
            tenant_id=world.tenant_id, run_id=run.id, step_id=step.id, kind="event", addressees=[],
            event_source="s", event_key=name,
            opened_at=NOW - timedelta(hours=2 if name == "archived" else 1),
        )  # fmt: skip
        db_session.add(wait)
        await db_session.commit()
        waits[name] = wait.id
        if name == "archived":
            await set_provision_status(db_session_factory, tenant_id=world.tenant_id, archive=True)
            archived = world.tenant_id
    async with db_session_factory() as s:
        found = [w.id for w in await workflow_waits.open_event_waits(s, limit=1)]
    assert found == [waits["live"]], "the older wait of an archived workspace takes no place"
    await set_provision_status(db_session_factory, tenant_id=archived, clear_archive=True)
    async with db_session_factory() as s:
        found = [w.id for w in await workflow_waits.open_event_waits(s, limit=1)]
    assert found == [waits["archived"]]


_CORE = Path(__file__).parents[1] / "daimon" / "core"

# Chosen: a scan by what matters, with a reason for every exception. It finds every function in
# the stores that reads or locks rows of a tenant-keyed table and is given no workspace, row or
# person to narrow it, only a clock, a platform or a limit: the shape of a query that a loop calls
# and that reads across all workspaces. Each such function is named in _FILTERED (and must name
# the archived filter) or in _EXEMPT with its reason, so a new one fails here until someone
# decides. A query that is given an argument to narrow it is not found; the explicit names in
# _FILTERED cover the claims whose arguments still let them reach across workspaces.
_FILTERED = {
    "stores/github_asks.py": ["queued"],
    "stores/github_access_requests.py": ["claim_due_expiry_group", "tenants_with_open_requests"],
    "stores/github_request_actions.py": ["go_on_with_granted_dms"],
    "stores/github_connect_notices.py": ["claim_next"],
    "stores/channel_budgets.py": ["list_alert_budgets"],
    "channel_budget_notice.py": ["claim_budget_alert_post"],
    "stores/workflow_publish_requests.py": ["_on", "claim_uncarded", "claim_untold"],
    "stores/connection_run_asks.py": ["claim_uncarded"],
    "stores/lead_intake_notices.py": ["configured_tenants"],
    "stores/lead_named_holds.py": ["due"],
    "stores/workflow_triggers.py": [
        "claim_accepted_events",
        "claim_due_schedules",
        "claim_due_polls",
    ],
    "stores/workflow_runs.py": [
        "ready_steps",
        "claim_step",
        "due_waits",
        "due_poll_waits",
        "queued_runs",
        "overdue_runs",
    ],
    "stores/workflow_waits.py": ["open_event_waits"],
    "stores/workflow_deliveries.py": ["claim_deliveries"],
    "stores/selfhosted_catalog.py": ["list_own_setups"],
    "stores/routines.py": ["claim_routine_deliveries", "take_owner_notices", "claim_due_fireable"],
    "stores/watches.py": ["claim_import_notice"],
}

_NO_POST = "closes, counts or deletes old rows; posts and runs nothing"
_FINISHES = "finishes work already running or posted (a lease, a budget, a child run); a run that is not advanced stays as it is, and a finished one leaves the batch"
_EXEMPT: dict[tuple[str, str], str] = {
    ("stores/memory_purge.py", "pointer_rows"): (
        "inventory and verification include archived workspace pointers; their provider stores remain"
    ),
    ("stores/memory_purge.py", "workspace_ids"): (
        "verification checks fresh provider stores against live and archived local workspaces"
    ),
    ("stores/memory_purge.py", "memory_table_counts"): (
        "verification counts archived self-hosted stores and files until they are deleted"
    ),
    ("stores/memory_purge.py", "selfhosted_entries"): (
        "inventory counts files in archived self-hosted stores for the selected workspaces"
    ),
    ("stores/memory_purge.py", "delete_selfhosted_entry"): (
        "operator deletion includes inventoried archived self-hosted stores and files"
    ),
    ("stores/memory_purge.py", "pending_work"): (
        "archived workspaces may still owe erasure or retirement work; deletion waits for it"
    ),
    ("stores/memory_purge.py", "pending_work_in_session"): (
        "archived workspaces may still owe erasure or retirement work; deletion checks it inside the lock"
    ),
    ("stores/memory_purge.py", "known_in_use_counts"): (
        "the dry-run count includes known work in archived workspaces; it never blocks deletion"
    ),
    (
        "stores/github_asks.py",
        "has_unfinished",
    ): "checks unfinished asks and cleanup across workspaces before recovery; starts and posts nothing",
    (
        "stores/github_asks.py",
        "archived_queued",
    ): "the leased resolver stops archived queued asks without a GitHub read or post",
    (
        "stores/github_asks.py",
        "deliveries",
    ): "the leased resolver discards archived saved posts before any GitHub read or post",
    (
        "stores/github_asks.py",
        "take_lost",
    ): "recovers existing work into the leased resolver, which stops archived asks without a post",
    (
        "stores/github_asks.py",
        "pending_cleanup",
    ): "deletes provider resources already created; starts and posts nothing",
    (
        "stores/github_asks.py",
        "month_spent",
    ): "counts recorded and reserved money across workspaces; starts and posts nothing",
    (
        "stores/task_continuations.py",
        "list_due_wake_rows",
    ): "read by the wake poller; every adapter's hook refuses an archived workspace and pushes the thread back",
    (
        "stores/task_continuations.py",
        "list_due_watch_report_rows",
    ): "read by the watch report poller; the adapter hook refuses an archived workspace",
    (
        "stores/task_continuations.py",
        "abandon_interrupted_wake_rows",
    ): "settles rows an old process left; sends nothing",
    (
        "stores/credential_requests.py",
        "expire_unclicked_credential_requests",
    ): "edits a card already posted to say it expired",
    (
        "stores/file_grants.py",
        "cards_due",
    ): "ends or redraws a card already posted, for the workspaces this bot serves",
    ("stores/host_call_cards.py", "list_unbegun"): (
        "closes calls a stopped process left; an open approval must not outlive the workspace's archive"
    ),
    ("stores/file_grants.py", "sweep"): _NO_POST,
    ("stores/file_grants.py", "_end_for_access_loss"): _NO_POST,
    (
        "stores/connection_moves.py",
        "unlisted",
    ): "asks a connected tool server for its tools; no chat post",
    ("stores/connection_moves.py", "unopened"): "opens tool servers; no chat post",
    ("stores/mux_state.py", "link_legacy_thread_sessions"): "a one-time link of old rows",
    (
        "stores/thread_sessions.py",
        "list_orphaned_turns",
    ): "recovery edits an existing card; Slack checks workspace liveness before any overflow post",
    ("stores/turn_outcomes.py", "session_ids_for_platform"): "a read for cleaning up sessions",
    (
        "stores/tenant_retirement.py",
        "list_work",
    ): "the retirement of archived workspaces: it must read them",
    ("stores/workflow_runs.py", "costly_running_steps"): _FINISHES,
    ("stores/workflow_runs.py", "expired_leases"): _FINISHES,
    ("stores/workflow_runs.py", "parents_of_ended_children"): _FINISHES,
    ("stores/workflow_runs.py", "orphaned_children"): _FINISHES,
    ("stores/workflow_runs.py", "over_budget_runs"): _FINISHES,
    ("stores/workflow_runs.py", "running_counts"): "counts running steps for the caps",
    (
        "stores/workflow_runs.py",
        "tenants_with_finished_runs",
    ): "names workspaces whose finished runs are pruned",
    ("stores/workflow_deliveries.py", "settled_post_steps"): _FINISHES,
    ("stores/workflow_triggers.py", "adopt_workflow_zones"): "fills a time zone on a row",
    ("stores/workflow_waits.py", "drop_expired_events"): _NO_POST,
    (
        "stores/write_proofs.py",
        "recent_posted_cards",
    ): "reads approval cards already posted, at start-up",
    (
        "stores/github_installation_reconciliation.py",
        "enqueue_following_refreshes",
    ): "queues a GitHub read; posts nothing",
    (
        "stores/eval_runs.py",
        "claim_item",
    ): "evaluation runs in the hidden eval tenant; no chat post",
    (
        "stores/helper_asks.py",
        "claim_queued",
    ): "a question inside a running turn; no post of its own",
    ("stores/audience_facts.py", "mark_all_unknown"): "forgets what was known about audiences",
    ("stores/coding_key_claims.py", "lock_batch"): "claims coding keys; posts nothing",
    ("stores/context_providers.py", "warmup_configs"): "warms a cache",
    ("stores/user_skills.py", "list_repo_skill_sources"): "reads skill sources",
    ("stores/accounts.py", "load_live_account_ids"): "a read",
    ("stores/agent_memory_stores.py", "list_erased_accounts_with_personal_memory"): "erasure",
    ("stores/company_data_changes.py", "_changes"): "a read for the sweep that prunes",
    ("stores/company_data_changes.py", "sweep"): _NO_POST,
    (
        "stores/gemini_pending_deletes.py",
        "due",
    ): "deletes provider copies already owed, including for archived workspaces",
    ("stores/compute_sessions.py", "save"): "stores a session of a turn already admitted",
    ("stores/mux_state.py", "pending_outbox"): "operations of turns admitted, fenced by a lease",
    ("stores/usage_events.py", "count_all"): "a count",
    ("stores/usage_events.py", "_turns_by_agent"): "a count",
    (
        "stores/web_chat.py",
        "mark_running_interrupted",
    ): "marks web chat turns interrupted at start-up",
    ("stores/workspace_members.py", "clear_platform_lists"): "forgets member lists",
    ("stores/payment_events.py", "get"): "one payment event, by its id",
    ("stores/payment_events.py", "try_claim_credit"): "one payment event, by its id",
    ("stores/workflow_runs.py", "run_of_event"): "the run one trigger event started, by its id",
    ("stores/workflow_waits.py", "take_event"): "one inbound event matched to its wait",
    ("stores/agent_files.py", "count_plaintext_agent_files"): "a count",
    ("stores/agent_files.py", "count_undecryptable_agent_files"): "a count",
    ("stores/agent_files.py", "encrypt_plaintext_agent_files"): "re-encrypts stored files",
}
for _module, _names in {
    "stores/agent_chat_conversations.py": ["delete_expired_bundles"],
    "stores/company_data_calls.py": ["prune_calls"],
    "stores/door_offers.py": ["delete_expired"],
    "stores/github_connect.py": ["sweep_expired_click_intents"],
    "stores/github_connect_notices.py": ["expire_old"],
    "stores/github_issued_tokens.py": [
        "prune_closed_tokens",
        "close_expired_tokens",
        "select_due_superseded_tokens",
        "select_abandoned_pending_tokens",
        "list_live_app_session_ids",
        "list_closed_app_sessions",
    ],
    "stores/helper_asks.py": ["delete_expired_reply_uploads"],
    "stores/lead_intake_notices.py": ["purge_deliveries"],
    "stores/monitoring.py": ["prune_before"],
    "stores/ops_events.py": ["prune_ops_events", "prune_issue_states"],
    "stores/secret_shares.py": ["clear_lapsed_shares"],
    "stores/selfhosted_resources.py": ["cleanup_expired_receipts"],
    "stores/watches.py": ["prune_notice_receipts"],
    "stores/web_sessions.py": ["delete_expired"],
    "stores/wizard_session.py": ["abandon_expired_wizard_sessions"],
}.items():
    for _name in _names:
        _EXEMPT[(_module, _name)] = _NO_POST

# What no query can show: how a name is not a loop's. These take rows, not workspaces.
_WITHOUT_WORKSPACE = frozenset(
    {
        "session", "db", "s", "sessions", "sm", "sessionmaker", "now", "limit", "platform", "clock",
        "settings", "process", "offered", "workspace_ids", "guild_ids", "after", "before",
        "max_age", "older_than", "cutoff", "batch", "kind", "event_id",
    }
)  # fmt: skip


def _functions(relative: str) -> dict[str, str]:
    source = (_CORE / relative).read_text()
    return {
        node.name: ast.get_source_segment(source, node) or ""
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.AsyncFunctionDef | ast.FunctionDef)
    }


def _tenant_tables() -> set[str]:
    models = (_CORE / "_models.py").read_text()
    return {
        match.group(1)
        for match in re.finditer(r"^class (\w+)\(.*?(?=^class |\Z)", models, re.S | re.M)
        if re.search(r"^    tenant_id\b", match.group(0), re.M)
    }


def _readers_across_workspaces() -> set[tuple[str, str]]:
    tables = _tenant_tables()
    found: set[tuple[str, str]] = set()
    for path in sorted((_CORE / "stores").glob("*.py")):
        relative = str(path.relative_to(_CORE))
        source = path.read_text()
        for node in ast.parse(source).body:
            if not isinstance(node, ast.AsyncFunctionDef):
                continue
            names = {a.arg for a in node.args.args + node.args.kwonlyargs}
            body = ast.get_source_segment(source, node) or ""
            if (
                names <= _WITHOUT_WORKSPACE
                and re.search(r"\b(select|update|delete)\(", body)
                and any(re.search(rf"\b{table}\b", body) for table in tables)
            ):
                found.add((relative, node.name))
    return found


def _filters_archived(source: str, name: str) -> bool:
    """`claim_uncarded` and `claim_untold` filter through their module's `_on`."""
    return (
        "archived_at" in source
        or "live_tenant_ids" in source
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


def test_orphan_recovery_exemption_guards_slack_overflow_posts() -> None:
    source = (
        Path(__file__).parents[2] / "adapters/slack/daimon/adapters/slack/boot_sweep.py"
    ).read_text()
    functions = {
        node.name: ast.get_source_segment(source, node) or ""
        for node in ast.parse(source).body
        if isinstance(node, ast.AsyncFunctionDef)
    }
    delivery = functions["_put_answer_on_card"]
    assert source.count("chat_postMessage") == delivery.count("chat_postMessage") == 1
    client_attributes = {
        node.attr
        for node in ast.walk(ast.parse(source))
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Name)
        and node.value.id == "client"
    }
    assert client_attributes - {"retry_handlers", "session"} <= {
        "chat_update",
        "chat_postMessage",
    }
    assert "if not await _may_post_recovered_overflow(runtime, row):" in delivery
    assert delivery.index(
        "if not await _may_post_recovered_overflow(runtime, row):"
    ) < delivery.index("client.chat_postMessage")
    liveness = functions["_may_post_recovered_overflow"]
    assert "get_tenant_liveness(" in liveness
    assert "tenant.archived_at is None" in liveness
    assert "tenant.retired_at is None" in liveness
    assert "refuses_row" not in liveness


def test_other_orphan_recovery_paths_only_edit_existing_cards() -> None:
    adapters = Path(__file__).parents[2] / "adapters"
    discord_source = (adapters / "discord/daimon/adapters/discord/bot.py").read_text()
    bot = next(
        node
        for node in ast.parse(discord_source).body
        if isinstance(node, ast.ClassDef) and node.name == "DaimonBot"
    )
    recovery = next(
        node
        for node in bot.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_retire_orphaned_turns_once"
    )
    discord_recovery = ast.get_source_segment(discord_source, recovery) or ""
    assert "edit_recovered_card(" in discord_recovery
    assert "transport.edit(" in discord_recovery
    assert "_allow_replacement=False" in discord_recovery
    assert ".send(" not in discord_recovery

    teams_source = (adapters / "teams/daimon/adapters/teams/boot_sweep.py").read_text()
    teams_functions = {
        node.name: ast.get_source_segment(teams_source, node) or ""
        for node in ast.parse(teams_source).body
        if isinstance(node, ast.AsyncFunctionDef)
    }
    edit = teams_functions["_interrupt_card"]
    assert teams_source.count("sender.send(") == edit.count("sender.send(") == 1
    assert edit.index("notice.id = message_id") < edit.index("sender.send(")

    expiry_source = (
        adapters / "discord/daimon/adapters/discord/posted_controls/edit.py"
    ).read_text()
    expiry = next(
        node
        for node in ast.parse(expiry_source).body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "edit_posted_card"
    )
    expiry_edit = ast.get_source_segment(expiry_source, expiry) or ""
    assert '_allow_replacement=state != "expired"' in expiry_edit


def test_a_query_that_reads_across_workspaces_is_filtered_or_exempt_with_a_reason() -> None:
    known = {(path, name) for path, names in _FILTERED.items() for name in names} | set(_EXEMPT)
    unknown = sorted(f"{path}:{name}" for path, name in _readers_across_workspaces() - known)
    assert unknown == [], (
        "a store query that reads across workspaces must skip archived ones and be named in "
        f"_FILTERED, or be named in _EXEMPT with the reason it needs no filter: {unknown}"
    )
    gone = sorted(f"{path}:{name}" for path, name in set(_EXEMPT) if name not in _functions(path))
    assert gone == [], f"_EXEMPT names a function that no longer exists: {gone}"
