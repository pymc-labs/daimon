"""The operator query validates filters and emits typed measurements."""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from daimon.adapters.cli.commands import usage
from daimon.adapters.cli.main import app
from daimon.core.stores import github_asks
from daimon.core.stores.company_data_calls import Call, add_calls
from daimon.core.stores.turn_usage import ChannelUsageRow, TurnUsageRow
from daimon.core.usage_sweep import BacklogReceipt, BacklogTotal
from daimon.testing.db import preflight_test_database
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from typer.testing import CliRunner

pytestmark = pytest.mark.no_cli_local_seed


async def test_usage_tools_prints_calls_per_tool(
    monkeypatch: pytest.MonkeyPatch,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_schema: str,
) -> None:
    # The command opens its own connection. Pass the worker schema to asyncpg
    # through its DSN so the command reads the same isolated tables as the seed.
    url = make_url(preflight_test_database(db_schema).url).update_query_dict(
        {"dsn": f"postgresql:///?search_path={db_schema},public"}
    )
    monkeypatch.setenv("DAIMON_DATABASE__URL", url.render_as_string(hide_password=False))
    note = "Calls made while the database was unavailable may be missing."
    empty = await asyncio.to_thread(
        CliRunner().invoke, app, ["usage", "tools", str(uuid4()), "--json"]
    )
    assert empty.exit_code == 0, empty.output
    assert json.loads(empty.stdout) == {"days": 30, "tools": [], "total_tools": 0, "note": note}

    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session)
        other = await make_tenant(session)
        stored: dict[str, Call] = {}
        for workspace, tool in [(tenant, "search"), (other, "other_workspace_tool")]:
            account = await make_account(session, tenant=workspace)
            stored[tool] = Call(
                id=uuid4(),
                at=datetime.now(UTC),
                tenant_id=workspace.id,
                account_id=account.id,
                agent_id=None,
                server="data",
                tool=tool,
                place="room",
                entry="chat",
                routine_id=None,
                platform="slack",
                outcome="answered",
                reason=None,
                sitting_id=None,
                ms=40,
                server_ms=25,
            )
        await add_calls(session, list(stored.values()))

    result = await asyncio.to_thread(
        CliRunner().invoke, app, ["usage", "tools", str(tenant.id), "--days", "30", "--json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "days": 30,
        "tools": [
            {
                "tool": "search",
                "calls": 1,
                "people": 1,
                "former_member_calls": 0,
                "by_place": {"room": 1},
                "by_entry": {"chat": 1},
                "outcomes": [["answered", None, 1]],
                "p50_ms": 40,
                "p95_ms": 40,
                "server_p50_ms": 25,
                "server_p95_ms": 25,
            }
        ],
        "total_tools": 1,
        "note": note,
    }

    table = await asyncio.to_thread(CliRunner().invoke, app, ["usage", "tools", str(tenant.id)])
    assert table.exit_code == 0, table.output
    assert "search" in table.stdout
    assert note in table.stdout
    assert "Showing" not in table.stdout

    async with committing_sessionmaker.begin() as session:
        await add_calls(session, [replace(stored["search"], id=uuid4(), tool="another")])
    cut = await asyncio.to_thread(
        CliRunner().invoke, app, ["usage", "tools", str(tenant.id), "--limit", "1"]
    )
    assert "Showing 1 of 2 tools." in cut.stdout


@pytest.mark.parametrize("summary", [False, True])
def test_usage_command_is_read_only_and_scoped(
    monkeypatch: pytest.MonkeyPatch, summary: bool
) -> None:
    tenant_id = uuid4()
    row = TurnUsageRow(
        id=uuid4(),
        tenant_id=tenant_id,
        account_id=None,
        platform="slack",
        channel_id="channel",
        thread_id="thread",
        origin="routine",
        agent_id="agent",
        session_id="session",
        reason="completed",
        started_at=datetime.now(UTC),
        duration_ms=10,
        input_tokens=10,
        output_tokens=20,
        cache_read_input_tokens=30,
        cache_creation_input_tokens=40,
        model_calls=1,
        model_ids=["unknown"],
        cost_usd=None,
        unpriced_calls=1,
        billing_posture="exempt",
        estimated_calls=1,
        capped_calls=0,
    )
    group = ChannelUsageRow(
        platform="slack",
        channel_id="channel",
        origin="routine",
        turns=1,
        measured_turns=1,
        input_tokens=10,
        output_tokens=20,
        cache_read_input_tokens=30,
        cache_creation_input_tokens=40,
        model_calls=1,
        cost_usd=None,
        known_cost_usd=Decimal(0),
        unpriced_calls=1,
        estimated_calls=1,
        capped_calls=0,
    )
    query = AsyncMock(return_value=[group] if summary else [row])
    session = object()

    @asynccontextmanager
    async def sessionmaker():
        yield session

    engine = SimpleNamespace(dispose=AsyncMock())
    monkeypatch.setattr(
        usage,
        "load_settings",
        lambda: SimpleNamespace(
            database=SimpleNamespace(
                url="unused",
                pool_size=5,
                max_overflow=10,
                pool_timeout=30.0,
                apply_role_timeouts=False,
            )
        ),
    )
    monkeypatch.setattr(usage, "build_engine", lambda url, **kwargs: engine)
    monkeypatch.setattr(usage, "build_session_factory", lambda engine: sessionmaker)
    monkeypatch.setattr(usage, "usage_by_channel" if summary else "list_turn_usage", query)
    args = [
        "usage",
        "turns",
        str(tenant_id),
        "--channel",
        "channel",
        "--origin",
        "routine",
        "--json",
    ]
    if summary:
        args.append("--summary")
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload[0]["channel_id"] == "channel"
    if summary:
        assert payload[0]["turns"] == 1
    else:
        assert payload[0]["tenant_id"] == str(tenant_id)
    assert payload[0]["cost_usd"] is None
    assert payload[0]["estimated_calls"] == 1
    assert query.await_args is not None
    assert query.await_args.args == (session,)
    assert query.await_args.kwargs["tenant_id"] == tenant_id
    assert query.await_args.kwargs["channel_id"] == "channel"
    assert query.await_args.kwargs["origin"] == "routine"
    engine.dispose.assert_awaited_once()


def test_usage_command_rejects_unknown_origin_before_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden():
        pytest.fail("configuration must not be read for an invalid origin")

    monkeypatch.setattr(usage, "load_settings", forbidden)
    result = CliRunner().invoke(app, ["usage", "turns", str(uuid4()), "--origin", "invalid"])
    assert result.exit_code == 2
    assert "origin must be" in result.output


@pytest.mark.parametrize("apply", [False, True], ids=["dry-run", "apply"])
def test_settle_backlog_is_a_dry_run_unless_applied(
    monkeypatch: pytest.MonkeyPatch, apply: bool
) -> None:
    internal = [uuid4(), uuid4()]
    external = uuid4()
    receipt = BacklogReceipt(
        cutoff=datetime(2026, 10, 12, 12, 0, tzinfo=UTC),
        mode="apply" if apply else "dry_run",
        tenants=[
            BacklogTotal(
                tenant_id=internal[0],
                kind="internal",
                sessions=1,
                calls=2,
                would_debit_usd=Decimal("0.5"),
                debited_usd=Decimal("0.5") if apply else None,
            ),
            BacklogTotal(
                tenant_id=external,
                kind="external",
                sessions=3,
                calls=4,
                would_debit_usd=Decimal("0.25"),
                waived_usd=Decimal("0.25"),
            ),
        ],
    )
    settle = AsyncMock(return_value=receipt)
    engine = SimpleNamespace(dispose=AsyncMock())
    monkeypatch.setattr(
        usage,
        "load_settings",
        lambda: SimpleNamespace(
            database=SimpleNamespace(
                url="unused",
                pool_size=5,
                max_overflow=10,
                pool_timeout=30.0,
                apply_role_timeouts=False,
            ),
            anthropic=SimpleNamespace(
                api_key=SimpleNamespace(get_secret_value=lambda: "key"),
                legacy_api_key=None,
                base_url="https://api.anthropic.com",
                resolved_api_key=lambda: "key",
            ),
            billing=SimpleNamespace(markup=Decimal("1.1")),
        ),
    )
    monkeypatch.setattr(usage, "build_engine", lambda url, **kwargs: engine)
    monkeypatch.setattr(usage, "build_session_factory", lambda engine: "sessionmaker")
    monkeypatch.setattr(usage, "settle_backlog", settle)
    args = ["usage", "settle-backlog", "--internal", str(internal[0])]
    args += ["--internal", str(internal[1]), "--json"]

    result = CliRunner().invoke(app, [*args, "--apply"] if apply else args)

    assert result.exit_code == 0, result.output
    printed = json.loads(result.output)
    assert printed == {
        "cutoff": "2026-10-12T12:00:00Z",
        "mode": "apply" if apply else "dry_run",
        "tenants": [
            {
                "tenant_id": str(internal[0]),
                "kind": "internal",
                "sessions": 1,
                "calls": 2,
                "cost_usd": "0",
                "would_debit_usd": "0.5",
                "debited_usd": "0.5" if apply else None,
                "waived_usd": None,
            },
            {
                "tenant_id": str(external),
                "kind": "external",
                "sessions": 3,
                "calls": 4,
                "cost_usd": "0",
                "would_debit_usd": "0.25",
                "debited_usd": None,
                "waived_usd": "0.25",
            },
        ],
    }, "one machine-readable receipt"
    assert settle.await_args is not None
    assert settle.await_args.kwargs["internal"] == frozenset(internal)
    assert settle.await_args.kwargs["apply"] is apply
    assert settle.await_args.kwargs["markup"] == Decimal("1.1")
    assert settle.await_args.kwargs["legacy_anthropic"] is None, "no previous workspace key set"
    engine.dispose.assert_awaited_once()


@pytest.mark.parametrize("as_json", [False, True])
def test_pending_billing_command_exposes_unknown_usage_without_anthropic(monkeypatch, as_json):
    from daimon.core.stores.accounting_outbox import PendingUsagePage, PendingUsageRow

    tenant = uuid4()
    row = PendingUsageRow(
        binding_id="binding",
        session_id="session",
        observation_id="selfhosted:request:request-1",
        revision=1,
        model=None,
        completeness="unknown",
        reason="usage_unknown",
        observed_at=datetime(2026, 10, 20, tzinfo=UTC),
    )
    page = PendingUsagePage(rows=[row], next_cursor="next-page", truncated=True)
    query = AsyncMock(return_value=page)
    session = object()

    @asynccontextmanager
    async def sessionmaker():
        yield session

    engine = SimpleNamespace(dispose=AsyncMock())
    monkeypatch.setattr(
        usage,
        "load_settings",
        lambda: SimpleNamespace(
            database=SimpleNamespace(
                url="unused",
                pool_size=5,
                max_overflow=10,
                pool_timeout=30.0,
                apply_role_timeouts=False,
            )
        ),
    )
    monkeypatch.setattr(usage, "build_engine", lambda url, **kwargs: engine)
    monkeypatch.setattr(usage, "build_session_factory", lambda engine: sessionmaker)
    monkeypatch.setattr(usage, "list_pending_usage", query)
    args = ["usage", "pending", str(tenant), "--limit", "10", "--cursor", "previous-page"]
    if as_json:
        args.append("--json")
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    if as_json:
        assert json.loads(result.output) == page.model_dump(mode="json")
    else:
        assert "truncated: true" in result.output
        assert "next_cursor: next-page" in result.output
    query.assert_awaited_once_with(session, tenant_id=tenant, limit=10, cursor="previous-page")
    engine.dispose.assert_awaited_once()


async def test_github_spend_adds_up_by_person(
    monkeypatch: pytest.MonkeyPatch,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    db_schema: str,
) -> None:
    url = make_url(preflight_test_database(db_schema).url).update_query_dict(
        {"dsn": f"postgresql:///?search_path={db_schema},public"}
    )
    monkeypatch.setenv("DAIMON_DATABASE__URL", url.render_as_string(hide_password=False))
    monkeypatch.delenv("DAIMON_GITHUB_REVIEWS__WORKSPACE_ID", raising=False)
    off = await asyncio.to_thread(CliRunner().invoke, app, ["github", "spend"])
    assert off.exit_code == 1 and "GitHub reviews are off" in off.output, off.output

    async with committing_sessionmaker.begin() as session:
        tenant, other = await make_tenant(session), await make_tenant(session)
        for number, (workspace, login) in enumerate([(tenant, "ana"), (other, "eve")]):
            await github_asks.add(
                session,
                tenant_id=workspace.id,
                values={
                    "kind": "review",
                    "comment_key": f"issue_comment:{number}",
                    "installation_id": 9,
                    "repo_id": 3,
                    "repo_full_name": "acme/model",
                    "pr_number": 12,
                    "asker_id": 5,
                    "asker_login": login,
                    "question": "",
                    "comment_path": "issues/comments/1",
                    "reply_to": None,
                },
            )
        await session.execute(text("UPDATE github_asks SET cost_usd = 1.25, started_at = now()"))
    monkeypatch.setenv("DAIMON_GITHUB_REVIEWS__WORKSPACE_ID", str(tenant.id))
    result = await asyncio.to_thread(
        CliRunner().invoke, app, ["github", "spend", "--by", "person", "--json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == [
        {"name": "ana", "asks": 1, "cost_usd": "1.25", "estimated": False}
    ], "the paying workspace's asks only"
