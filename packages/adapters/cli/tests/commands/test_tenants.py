from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from io import StringIO
from typing import cast
from unittest.mock import AsyncMock

import pytest
import typer
from anthropic import AsyncAnthropic
from click import Group, Option
from daimon.adapters.cli import main as main_mod
from daimon.adapters.cli.commands import tenants as tenants_mod
from daimon.adapters.cli.commands.tenants import (
    tenants_access_policy_get,
    tenants_access_policy_rules,
    tenants_access_policy_set,
    tenants_cap,
    tenants_credit,
    tenants_delete,
    tenants_list,
    tenants_retire,
    tenants_turn_cap,
)
from daimon.core import allowance_limits, erasure
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    AgentRule,
    ChannelRule,
    TenantAccessPolicy,
)
from daimon.core.config import McpIdentitySettings, NotebookSettings, ReportHostSettings
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import SettlePending, StoreError
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.scope import TenantScopeRef
from daimon.core.stores import (
    accounts,
    erasure_work,
    scoped_config_write,
    session_settle_state,
    spend_allowances,
    tenant_ledger,
)
from daimon.core.stores.access_policy import (
    AccessPolicyUnreadable,
    load_access_policy,
    set_access_policy,
)
from daimon.core.stores.tenants import get_tenant, get_turn_cap, set_provision_status
from daimon.testing.builders import provision_workspace
from daimon.testing.db import limit_retirement_phase_tables
from daimon.testing.factories import (
    make_account,
    make_erasure_receiver,
    make_tenant,
    make_usage_event,
)
from rich.console import Console
from sqlalchemy import event, text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from typer.main import get_command
from typer.testing import CliRunner

from ..harness import build_cli_runtime

pytestmark = pytest.mark.no_cli_local_seed


class _FakeCli:
    local_user = "testuser"


class _FakeSettings:
    cli = _FakeCli()
    report_host = ReportHostSettings()
    notebook = NotebookSettings()

    def __init__(self, *, enrolled: bool = False) -> None:
        self.mcp_identity = McpIdentitySettings(
            servers=[make_erasure_receiver()] if enrolled else [],
        )


def _make_console() -> Console:
    """Console that writes to a StringIO for test output capture."""
    return Console(file=StringIO(), force_terminal=False, highlight=False, width=120)


def test_credit_uses_note_option() -> None:
    command = get_command(tenants_mod.tenants_app)
    assert isinstance(command, Group)
    flags = {
        flag
        for param in command.commands["credit"].params
        if isinstance(param, Option)
        for flag in param.opts
    }
    assert "--note" in flags
    assert "--reason" not in flags


@pytest.mark.asyncio
async def test_credit_is_positive_and_idempotent(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    rt = build_cli_runtime(db_session_factory)
    console = _make_console()
    result = await provision_workspace(db_session_factory, "credit-guild")
    async with db_session_factory() as s:
        before = await tenant_ledger.get_balance(s, tenant_id=result.tenant_id)
    for _ in range(2):
        await tenants_credit(
            rt=rt,
            console=console,
            platform="discord",
            workspace_id="credit-guild",
            usd="25.00",
            note="Hackathon grant: team #3",
            request_id="grant-1",
        )
    async with db_session_factory() as s:
        after = await tenant_ledger.get_balance(s, tenant_id=result.tenant_id)
        rows = await tenant_ledger.list_for_tenant(s, tenant_id=result.tenant_id)
    assert after == before + Decimal("25.00")
    credits = [row for row in rows if row.reason == "manual_credit"]
    assert len(credits) == 1
    assert credits[0].idempotency_key == (
        f"manual:credit:{result.tenant_id}:hackathon-grant-team-3:usd25.00:grant-1"
    )
    assert "already credited" in cast(StringIO, console.file).getvalue()
    assert "credit id: grant-1" in cast(StringIO, console.file).getvalue()
    with pytest.raises(typer.BadParameter, match="positive"):
        await tenants_credit(
            rt=rt,
            console=console,
            platform="discord",
            workspace_id="credit-guild",
            usd="-1",
            note="invalid",
            request_id=None,
        )
    with pytest.raises(typer.BadParameter, match="note"):
        await tenants_credit(
            rt=rt,
            console=console,
            platform="discord",
            workspace_id="credit-guild",
            usd="1",
            note="!!!",
            request_id=None,
        )


@pytest.mark.asyncio
async def test_cap_sets_default_and_user_limit_as_caps(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    rt = build_cli_runtime(db_session_factory)
    console = _make_console()
    result = await provision_tenant(db_session_factory, platform="slack", workspace_id="cap-team")
    await tenants_cap(
        rt=rt,
        console=console,
        platform="slack",
        workspace_id="cap-team",
        usd="10.00",
        user=None,
    )
    await tenants_cap(
        rt=rt,
        console=console,
        platform="slack",
        workspace_id="cap-team",
        usd="5.00",
        user="U123",
    )
    await tenants_cap(
        rt=rt,
        console=console,
        platform="slack",
        workspace_id="cap-team",
        usd="7.00",
        user=None,
    )
    now = datetime.now(UTC)
    async with db_session_factory() as s:
        rows = await spend_allowances.list_for_tenant(s, tenant_id=result.tenant_id)
        assert sorted(
            (r.subject_kind, r.subject_id, r.amount_usd, r.window, r.is_cap) for r in rows
        ) == [
            ("group", "everyone", Decimal("7.00"), "month", True),
            ("person", "U123", Decimal("5.00"), "month", True),
        ], "the default is one monthly cap for everyone, reset in place; U123 has their own"
        for user, amount in (("other", "7.00"), ("U123", "5.00")):
            assert await allowance_limits.monthly_limit(
                s, tenant_id=result.tenant_id, platform_user_id=user, now=now
            ) == Decimal(amount)


@pytest.mark.asyncio
async def test_tenants_delete_removes_tenant_when_no_dependents(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-123")

    await tenants_delete(
        rt=rt,
        console=console,
        platform="discord",
        external_id="guild-123",
        cascade=False,
        yes=True,
    )

    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="guild-123")
    async with db_session_factory() as s, s.begin():
        row = await get_tenant(s, tenant_id)
    assert row is None, "tenant should be deleted when no dependents exist"


@pytest.mark.asyncio
async def test_tenants_delete_refuses_when_dependents_exist_without_cascade(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    result = await provision_workspace(db_session_factory, "guild-456")
    tenant_id = result.tenant_id

    async with db_session_factory() as s, s.begin():
        await scoped_config_write.set_fields(
            s,
            scope=TenantScopeRef(tenant_id=tenant_id),
            tenant_id=tenant_id,
            agent_name="a1",
        )

    with pytest.raises(StoreError, match="dependents"):
        await tenants_delete(
            rt=rt,
            console=console,
            platform="discord",
            external_id="guild-456",
            cascade=False,
            yes=True,
        )

    async with db_session_factory() as s, s.begin():
        row = await get_tenant(s, tenant_id)
    assert row is not None, "tenant should still exist after refused delete"


@pytest.mark.asyncio
async def test_tenants_delete_cascade_deletes_tenant_when_dependents_exist(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(
        db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings(enrolled=True)
    )
    console = _make_console()

    result = await provision_workspace(db_session_factory, "1")
    tenant_id = result.tenant_id

    async with db_session_factory() as s, s.begin():
        tenant = await get_tenant(s, tenant_id)
        assert tenant is not None
        await make_account(s, tenant=tenant, id=uuid.UUID(int=1))
        await scoped_config_write.set_fields(
            s,
            scope=TenantScopeRef(tenant_id=tenant_id),
            tenant_id=tenant_id,
            agent_name="a1",
        )

    await tenants_delete(
        rt=rt,
        console=console,
        platform="discord",
        external_id="1",
        cascade=True,
        yes=True,
    )

    async with db_session_factory() as s, s.begin():
        row = await get_tenant(s, tenant_id)
        saved = await erasure_work.pending_ids(s)
    assert row is None, "tenant should be deleted (DB cascade removes dependents)"
    assert saved == (uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),)
    output = " ".join(_output(console).split())
    consequence = "This deletes the tenant and its data, including billing records and the balance."
    receiver = "Connected servers may also delete records belonging to the accounts removed."
    pending = "Connected servers still owe account deletions. Run `daimon mcp identity-erasure-pending` to review them."
    assert (
        output.index(consequence)
        < output.index(receiver)
        < output.index("✓ deleted tenant discord:1")
        < output.index(pending)
    )


async def _settling_tenant(sm: async_sessionmaker[AsyncSession], workspace: str) -> uuid.UUID:
    tenant_id = (await provision_tenant(sm, platform="discord", workspace_id=workspace)).tenant_id
    async with sm() as s, s.begin():
        tenant = await get_tenant(s, tenant_id)
        assert tenant is not None
        await make_usage_event(s, tenant=tenant, managed_session_id="sesn_settling")
        await session_settle_state.request_settle(s, managed_session_id="sesn_settling")
        await tenant_ledger.insert_entry(
            s, tenant_id=tenant_id, delta_usd=Decimal("7.50"), reason="manual", idempotency_key="k"
        )
    return tenant_id


@pytest.mark.parametrize("command", ["retire", "delete"])
async def test_retiring_waits_for_settling_usage_unless_forced(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
    command: str,
) -> None:
    rt = build_cli_runtime(
        db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings(enrolled=True)
    )
    console = _make_console()
    tenant_id = await _settling_tenant(db_session_factory, "1")

    account_id = uuid.UUID(int=1)
    async with db_session_factory.begin() as writer:
        row = await get_tenant(writer, tenant_id)
        assert row is not None
        await make_account(writer, id=account_id, tenant=row)

    async def run(*, force: bool) -> None:
        if command == "retire":
            await tenants_retire(
                rt=rt,
                console=console,
                platform="discord",
                external_id="1",
                yes=True,
                force=force,
            )
        else:
            await tenants_delete(
                rt=rt,
                console=console,
                platform="discord",
                external_id="1",
                cascade=True,
                yes=True,
                force=force,
            )

    with pytest.raises(SettlePending, match="--force"):
        await run(force=False)
    async with db_session_factory() as s:
        row = await get_tenant(s, tenant_id)
        assert await erasure_work.for_account(s, account_id=account_id) == ()
    assert row is not None and row.retired_at is None, "a refused run changes nothing"

    await run(force=True)
    out = cast(StringIO, console.file).getvalue()
    assert "unbilled" in out, f"forcing says the settling usage goes unbilled: {out}"
    fate = "kept" if command == "retire" else "lost"
    assert f"balance $7.50 is {fate}" in out, f"the balance at stake is shown: {out}"
    async with db_session_factory() as s:
        row = await get_tenant(s, tenant_id)
        assert await erasure_work.pending_ids(s) == (
            uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
        ), "force retains the recording requirement"
    if command == "retire":
        assert row is not None and row.retired_at is not None, "forced retire goes ahead"
    else:
        assert row is None, "forced delete goes ahead"


@pytest.mark.asyncio
async def test_tenants_delete_raises_when_tenant_not_found(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    with pytest.raises(StoreError, match="not found"):
        await tenants_delete(
            rt=rt,
            console=console,
            platform="discord",
            external_id="nonexistent-guild",
            cascade=False,
            yes=True,
        )


@pytest.mark.asyncio
async def test_tenants_list_returns_all_tenants(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    async with db_session_factory() as s, s.begin():
        await make_tenant(s, platform="discord", workspace_id="list-guild-1")
        await make_tenant(s, platform="cli", workspace_id="local")

    await tenants_list(rt=rt, console=console, platform=None, as_json=True)

    out = cast(StringIO, console.file).getvalue()
    data = json.loads(out)
    assert len(data) >= 2, "should return at least 2 tenants"
    external_ids = {d["external_id"] for d in data}
    assert "list-guild-1" in external_ids, "should contain discord tenant"
    assert "local" in external_ids, "should contain cli tenant"
    # Verify 5-column shape
    for row in data:
        assert "platform" in row, "row should have platform column"
        assert "external_id" in row, "row should have external_id column"
        assert "provision_status" in row, "row should have provision_status column"
        assert "registered_at" in row, "row should have registered_at column"
        assert "archived_at" in row, "row should have archived_at column"


@pytest.mark.asyncio
async def test_tenants_list_filters_by_platform(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    async with db_session_factory() as s, s.begin():
        await make_tenant(s, platform="discord", workspace_id="filter-guild-1")
        await make_tenant(s, platform="cli", workspace_id="filter-local")

    await tenants_list(rt=rt, console=console, platform="discord", as_json=True)

    out = cast(StringIO, console.file).getvalue()
    data = json.loads(out)
    platforms = {d["platform"] for d in data}
    assert platforms == {"discord"}, "should only return discord tenants when filtered"
    cli_ids = [d["external_id"] for d in data if d["platform"] == "cli"]
    assert len(cli_ids) == 0, "cli tenants should be excluded when filtered to discord"


@pytest.mark.asyncio
async def test_tenants_list_filters_by_slack_platform(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    """`--platform slack` must be accepted — slack is a real Platform value.

    The validator previously allowed only discord and cli, so every Slack
    install was unreachable from `daimon tenants list` and `tenants delete`.
    """
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    async with db_session_factory() as s, s.begin():
        await make_tenant(s, platform="slack", workspace_id="T_FILTER_SLACK")
        await make_tenant(s, platform="discord", workspace_id="filter-guild-2")

    await tenants_list(rt=rt, console=console, platform="slack", as_json=True)

    out = cast(StringIO, console.file).getvalue()
    data = json.loads(out)
    assert {d["platform"] for d in data} == {"slack"}, (
        "should only return slack tenants when filtered to slack"
    )
    assert "T_FILTER_SLACK" in {d["external_id"] for d in data}, (
        "the seeded slack tenant must be listed"
    )


@pytest.mark.asyncio
async def test_tenants_list_rejects_unknown_platform(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    """An unrecognized platform still fails loudly rather than deriving a wrong UUID."""
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()

    with pytest.raises(typer.BadParameter, match="discord, cli, slack, teams"):
        await tenants_list(rt=rt, console=console, platform="matrix", as_json=True)


async def test_tenants_funding_mode_changes_only_the_selected_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    from daimon.adapters.cli.commands.tenants import tenants_funding_mode

    tenant = await make_tenant(db_session, platform="discord", workspace_id="funded")
    other = await make_tenant(db_session, platform="slack", workspace_id="other")
    await db_session.commit()
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await tenants_funding_mode(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="funded",
        mode="operator_funded",
    )
    async with db_session_factory() as session:
        row = await get_tenant(session, tenant.id)
        untouched = await get_tenant(session, other.id)
    assert row is not None and row.funding_mode == "operator_funded"
    assert untouched is not None and untouched.funding_mode == "prepaid"
    with pytest.raises(typer.BadParameter):
        await tenants_funding_mode(
            rt=rt, console=_make_console(), platform="discord", external_id="funded", mode="invalid"
        )


async def test_tenants_turn_cap_sets_and_clears_one_tenant(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="shared-guild")
    other = await make_tenant(db_session, platform="discord", workspace_id="other-guild")
    await db_session.commit()
    rt = build_cli_runtime(db_session_factory)
    console = _make_console()
    await tenants_turn_cap(
        rt=rt, console=console, platform="discord", workspace_id="shared-guild", value="30"
    )
    assert await get_turn_cap(db_session_factory, tenant_id=tenant.id, default=3) == 30
    assert await get_turn_cap(db_session_factory, tenant_id=other.id, default=3) == 3
    assert "turn cap: 30" in cast(StringIO, console.file).getvalue()
    await tenants_turn_cap(
        rt=rt, console=console, platform="discord", workspace_id="shared-guild", value="default"
    )
    assert await get_turn_cap(db_session_factory, tenant_id=tenant.id, default=3) == 3
    for bad in ("0", "-1", "1.5", "nope"):
        with pytest.raises(typer.BadParameter):
            await tenants_turn_cap(
                rt=rt,
                console=console,
                platform="discord",
                workspace_id="shared-guild",
                value=bad,
            )


# --- access-policy -------------------------------------------------------------


async def _policy(
    sessionmaker: async_sessionmaker[AsyncSession], *, workspace_id: str
) -> TenantAccessPolicy:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=workspace_id)
    async with sessionmaker() as s:
        return await load_access_policy(s, tenant_id=tenant_id)


def _output(console: Console) -> str:
    return cast(StringIO, console.file).getvalue()


@pytest.mark.asyncio
async def test_access_policy_get_reports_a_tenant_without_a_policy_as_open(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    console = _make_console()
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-ap1")

    await tenants_access_policy_get(
        rt=rt, console=console, platform="discord", external_id="guild-ap1", as_json=False
    )

    assert "access policy: open" in _output(console), _output(console)


_RULES = TenantAccessPolicy(
    channel_rules={"444444444444444444": ChannelRule(writers="none")},
    category_rules={"666666666666666666": ChannelRule(writers="none")},
)


async def _store(
    sessionmaker: async_sessionmaker[AsyncSession], workspace_id: str, policy: TenantAccessPolicy
) -> None:
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id=workspace_id)
    async with sessionmaker.begin() as session:
        await set_access_policy(session, tenant_id=tenant_id, policy=policy)


@pytest.mark.asyncio
async def test_access_policy_set_writes_given_fields_and_keeps_the_rest(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-ap2")
    await _store(db_session_factory, "guild-ap2", _RULES)

    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="guild-ap2",
        invoker=["111111111111111111", "222222222222222222", "111111111111111111"],
    )
    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="guild-ap2",
        invoker=["333333333333333333"],
        invoker_admin_bypass=False,
    )

    assert await _policy(db_session_factory, workspace_id="guild-ap2") == _RULES.model_copy(
        update={"invoker_user_ids": ("333333333333333333",), "invoker_admin_bypass": False}
    ), "a given flag replaces its field; untouched fields and every rule keep their value"

    console = _make_console()
    await tenants_access_policy_get(
        rt=rt, console=console, platform="discord", external_id="guild-ap2", as_json=True
    )
    assert json.loads(_output(console))["channel_rules"] == {
        "444444444444444444": {"readers": "any", "writers": "none"}
    }


@pytest.mark.asyncio
async def test_access_policy_rules_lists_channel_category_and_agent_rules(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-rules")
    args = {"rt": rt, "platform": "discord", "external_id": "guild-rules"}
    console = _make_console()
    await tenants_access_policy_rules(**args, console=console, as_json=False)  # type: ignore[arg-type]
    assert "no rules" in _output(console)
    own = ChannelRule(readers="own", writers="own")
    await _store(
        db_session_factory,
        "guild-rules",
        _RULES.model_copy(
            update={
                "channel_rules": {**_RULES.channel_rules, "555555555555555555": own},
                "agent_rules": {"acme": AgentRule(runs_in=("555555555555555555",))},
            }
        ),
    )

    console = _make_console()
    await tenants_access_policy_rules(**args, console=console, as_json=True)  # type: ignore[arg-type]
    rows = {(row["kind"], row["id"]): row for row in json.loads(_output(console))}
    assert rows[("channel", "555555555555555555")]["readers"] == "own"
    assert rows[("category", "666666666666666666")]["writers"] == "none"
    assert rows[("agent", "acme")] == {
        "kind": "agent",
        "id": "acme",
        "readers": None,
        "writers": None,
        "runs_in": ["555555555555555555"],
        "home": "555555555555555555",
    }, "an agent whose rule names a channel kept to its own agents alone has it as home"


@pytest.mark.asyncio
async def test_access_policy_set_clear_returns_the_tenant_to_open(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-ap3")
    await _store(db_session_factory, "guild-ap3", _RULES)

    await tenants_access_policy_set(
        rt=rt, console=_make_console(), platform="discord", external_id="guild-ap3", clear=True
    )

    assert await _policy(db_session_factory, workspace_id="guild-ap3") == OPEN_ACCESS_POLICY


@pytest.mark.asyncio
async def test_clear_drops_the_selfhosted_model_allowlist_only_when_asked(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    from daimon.core.stores.access_policy import selfhosted_allowlist, set_selfhosted_models

    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    tenant = await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-sh")
    async with db_session_factory() as session, session.begin():
        await set_selfhosted_models(session, tenant_id=tenant.tenant_id, patterns=("qwen-*",))
    args = {"rt": rt, "platform": "discord", "external_id": "guild-sh", "clear": True}

    with pytest.raises(typer.BadParameter, match=r"allowlist \(qwen-\*\) and allow every model"):
        await tenants_access_policy_set(**args, console=_make_console())  # type: ignore[arg-type]
    async with db_session_factory() as session:
        assert await selfhosted_allowlist(session, tenant_id=tenant.tenant_id) == ("qwen-*",)
    await tenants_access_policy_set(**args, console=_make_console(), drop_selfhosted_models=True)  # type: ignore[arg-type]
    async with db_session_factory() as session:
        assert await selfhosted_allowlist(session, tenant_id=tenant.tenant_id) is None


@pytest.mark.asyncio
async def test_clear_drops_agent_rules_only_when_asked_and_says_so(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-ap6")
    ruled = TenantAccessPolicy(agent_rules={"acme": AgentRule(runs_in=("444444444444444444",))})
    await _store(db_session_factory, "guild-ap6", ruled)
    args = {"rt": rt, "platform": "discord", "external_id": "guild-ap6"}

    with pytest.raises(typer.BadParameter, match="leave acme running anywhere"):
        await tenants_access_policy_set(**args, console=_make_console(), clear=True)  # type: ignore[arg-type]
    assert await _policy(db_session_factory, workspace_id="guild-ap6") == ruled
    # A team room is cleared by its own command, which records it; never with the policy.
    marked = ruled.model_copy(update={"team_room_ids": ("555555555555555555",)})
    await _store(db_session_factory, "guild-ap6", marked)
    with pytest.raises(typer.BadParameter, match="team-room clear guild-ap6 --all"):
        await tenants_access_policy_set(
            **args,  # type: ignore[arg-type]
            console=_make_console(),
            clear=True,
            drop_agent_rules=True,
        )
    assert await _policy(db_session_factory, workspace_id="guild-ap6") == marked
    await _store(db_session_factory, "guild-ap6", ruled)
    console = _make_console()
    await tenants_access_policy_set(
        **args,  # type: ignore[arg-type]
        console=console,
        clear=True,
        drop_agent_rules=True,
    )
    assert await _policy(db_session_factory, workspace_id="guild-ap6") == OPEN_ACCESS_POLICY
    assert "acme has no rule now (runs anywhere)" in _output(console)


@pytest.mark.asyncio
async def test_access_policy_set_refuses_to_overwrite_an_unreadable_row_until_cleared(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    result = await provision_workspace(db_session_factory, "guild-ap4")
    async with db_session_factory() as s, s.begin():
        await s.execute(
            text("INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, 'null')"),
            {"t": result.tenant_id},
        )
    args = {"rt": rt, "platform": "discord", "external_id": "guild-ap4"}

    with pytest.raises(AccessPolicyUnreadable):
        await tenants_access_policy_set(
            **args,  # type: ignore[arg-type]
            console=_make_console(),
            invoker=["111111111111111111"],
        )
    with pytest.raises(typer.BadParameter, match="can't be read"):
        await tenants_access_policy_set(**args, console=_make_console(), clear=True)  # type: ignore[arg-type]

    await tenants_access_policy_set(
        **args,  # type: ignore[arg-type]
        console=_make_console(),
        clear=True,
        drop_agent_rules=True,
    )
    await tenants_access_policy_set(
        **args,  # type: ignore[arg-type]
        console=_make_console(),
        invoker=["111111111111111111"],
    )
    policy = await _policy(db_session_factory, workspace_id="guild-ap4")
    assert policy.invoker_user_ids == ("111111111111111111",), (
        "after --clear the policy can be set again"
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"clear": True, "invoker": ["111111111111111111"]},
        {"invoker": [" ", ""]},
        {"drop_agent_rules": True, "invoker": ["111111111111111111"]},
    ],
    ids=["nothing-to-set", "clear-with-flags", "blank-ids", "stray-drop-agent-rules"],
)
@pytest.mark.asyncio
async def test_access_policy_set_rejects_ambiguous_input_and_writes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
    kwargs: dict[str, object],
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="guild-ap5")

    with pytest.raises(typer.BadParameter):
        await tenants_access_policy_set(
            rt=rt,
            console=_make_console(),
            platform="discord",
            external_id="guild-ap5",
            **kwargs,  # type: ignore[arg-type]
        )

    assert await _policy(db_session_factory, workspace_id="guild-ap5") == OPEN_ACCESS_POLICY


@pytest.mark.asyncio
async def test_access_policy_commands_refuse_an_unknown_tenant(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())

    with pytest.raises(StoreError, match="no tenant"):
        await tenants_access_policy_set(
            rt=rt,
            console=_make_console(),
            platform="discord",
            external_id="guild-missing",
            invoker=["111111111111111111"],
        )


def test_access_policy_set_is_registered_with_its_flags() -> None:
    command = get_command(main_mod.app)
    for name in ("tenants", "access-policy", "set"):
        assert isinstance(command, Group)
        command = command.commands[name]
    flags = {
        flag
        for param in command.params
        if isinstance(param, Option)
        for flag in (*param.opts, *param.secondary_opts)
    }
    assert flags >= {
        "--invoker-admin-bypass",
        "--no-invoker-admin-bypass",
        "--invoker",
        "--drop-agent-rules",
        "--drop-selfhosted-models",
        "--clear",
    }, flags


@pytest.mark.parametrize("as_json", [False, True])
async def test_access_policy_get_refuses_null_row(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
    as_json: bool,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    tenant = await provision_tenant(db_session_factory, platform="discord", workspace_id="null-get")
    async with db_session_factory() as session, session.begin():
        await session.execute(
            text("INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, 'null')"),
            {"t": tenant.tenant_id},
        )
    console = _make_console()
    with pytest.raises(AccessPolicyUnreadable):
        await tenants_access_policy_get(
            rt=rt, console=console, platform="discord", external_id="null-get", as_json=as_json
        )
    assert _output(console) == ""


@pytest.mark.parametrize(
    "platform,value",
    [
        ("discord", "<@111111111111111111>"),
        ("discord", "alice"),
        ("slack", "u123ABC"),
        ("slack", "C123ABC"),
        ("teams", "U123ABC"),
        ("teams", str(uuid.UUID(int=0xABCDEF)).upper()),
        ("cli", " "),
        ("discord", ""),
    ],
)
async def test_access_policy_rejects_each_bad_id_without_writing(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
    platform: str,
    value: str,
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    tenant_id = derive_tenant_uuid(platform=platform, workspace_id="invalid-ids")  # type: ignore[arg-type]
    async with db_session_factory() as session, session.begin():
        await make_tenant(session, platform=platform, workspace_id="invalid-ids")  # type: ignore[arg-type]
    valid = (
        "111111111111111111"
        if platform == "discord"
        else str(uuid.UUID(int=7))
        if platform == "teams"
        else "U123ABC"
    )
    with pytest.raises(typer.BadParameter) as error:
        await tenants_access_policy_set(
            rt=rt,
            console=_make_console(),
            platform=platform,
            external_id="invalid-ids",
            invoker=[valid, value],
        )
    assert "invoker" in str(error.value)
    assert repr(value) in str(error.value)
    async with db_session_factory() as session:
        count = await session.scalar(
            text("SELECT count(*) FROM tenant_access_policies WHERE tenant_id=:t"), {"t": tenant_id}
        )
    assert count == 0


@pytest.mark.usefixtures("db_clean")
@pytest.mark.parametrize("existing", [False, True])
async def test_concurrent_policy_edits_preserve_both_fields(
    db_nullpool_engine: AsyncEngine,
    stub_anthropic: AsyncAnthropic,
    monkeypatch: pytest.MonkeyPatch,
    existing: bool,
) -> None:
    factory = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    rt = build_cli_runtime(factory, anthropic=stub_anthropic, settings=_FakeSettings())
    async with factory() as session, session.begin():
        await make_tenant(session, platform="discord", workspace_id="race-policy")
        await make_tenant(session, platform="discord", workspace_id="untouched-policy")
    if existing:
        await _store(factory, "race-policy", _RULES)
    loaded = asyncio.Event()
    release = asyncio.Event()
    second_lock_started = asyncio.Event()
    original_load = tenants_mod.load_access_policy
    original_transaction = tenants_mod.policy_write_transaction
    calls = 0

    async def held_load(session: AsyncSession, *, tenant_id: uuid.UUID) -> TenantAccessPolicy:
        nonlocal calls
        policy = await original_load(session, tenant_id=tenant_id)
        calls += 1
        if calls == 1:
            loaded.set()
            await release.wait()
        return policy

    @asynccontextmanager
    async def observed_transaction(factory, *, tenant_id):
        if loaded.is_set():
            second_lock_started.set()
        async with original_transaction(factory, tenant_id=tenant_id) as session:
            yield session

    monkeypatch.setattr(tenants_mod, "load_access_policy", held_load)
    monkeypatch.setattr(tenants_mod, "policy_write_transaction", observed_transaction)
    first = asyncio.create_task(
        tenants_access_policy_set(
            rt=rt,
            console=_make_console(),
            platform="discord",
            external_id="race-policy",
            invoker=["444444444444444444"],
        )
    )
    second = None
    try:
        await asyncio.wait_for(loaded.wait(), 5)
        second = asyncio.create_task(
            tenants_access_policy_set(
                rt=rt,
                console=_make_console(),
                platform="discord",
                external_id="race-policy",
                invoker_admin_bypass=False,
            )
        )
        await asyncio.wait_for(second_lock_started.wait(), 5)
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(second), 0.1)
        assert calls == 1, "the second connection must not read stale policy"
    finally:
        release.set()
        await asyncio.wait_for(asyncio.gather(first, *([second] if second else [])), 5)
    policy = await _policy(factory, workspace_id="race-policy")
    assert policy.invoker_user_ids == ("444444444444444444",)
    assert not policy.invoker_admin_bypass
    assert policy.channel_rules == (_RULES.channel_rules if existing else {})
    assert await _policy(factory, workspace_id="untouched-policy") == OPEN_ACCESS_POLICY
    await tenants_access_policy_set(
        rt=rt, console=_make_console(), platform="discord", external_id="race-policy", clear=True
    )
    assert await _policy(factory, workspace_id="untouched-policy") == OPEN_ACCESS_POLICY


@pytest.mark.parametrize(
    "platform,users",
    [
        ("discord", ["1" * 15, "2" * 21]),
        ("slack", ["U123ABC", "W456DEF"]),
        ("cli", ["local-user"]),
        ("teams", [str(uuid.UUID(int=7))]),
    ],
)
async def test_access_policy_accepts_platform_ids(
    db_session_factory: async_sessionmaker[AsyncSession],
    stub_anthropic: AsyncAnthropic,
    platform: str,
    users: list[str],
) -> None:
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    async with db_session_factory() as session, session.begin():
        tenant = await make_tenant(session, platform=platform, workspace_id="valid-ids")  # type: ignore[arg-type]
    await tenants_access_policy_set(
        rt=rt, console=_make_console(), platform=platform, external_id="valid-ids", invoker=users
    )
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.invoker_user_ids == tuple(users)


@pytest.mark.parametrize("enabled", [("anthropic",), ("anthropic", "openai")])
def test_policy_json_keeps_legacy_shape_until_backends_are_configured(enabled):
    policy = TenantAccessPolicy(enabled_backends=enabled)
    console = _make_console()
    tenants_mod._print_policy(console, label="tenant", policy=policy, as_json=True)
    payload = json.loads(_output(console))
    assert payload["channel_rules"] == {}
    assert payload["agent_rules"] == {}
    if enabled == ("anthropic",):
        assert "enabled_backends" not in payload
    else:
        assert payload["enabled_backends"] == ["anthropic", "openai"]


@pytest.mark.asyncio
async def test_invoker_roles_set_show_and_clear(db_session_factory, stub_anthropic):  # type: ignore[no-untyped-def]
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="111")
    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="111",
        invoker_role=["222", "333", "222"],
    )
    assert (await _policy(db_session_factory, workspace_id="111")).invoker_role_ids == (
        "222",
        "333",
    )
    console = _make_console()
    await tenants_access_policy_get(
        rt=rt, console=console, platform="discord", external_id="111", as_json=True
    )
    assert json.loads(_output(console))["invoker_role_ids"] == ["222", "333"]
    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="111",
        clear_invoker_roles=True,
    )
    assert not (await _policy(db_session_factory, workspace_id="111")).invoker_role_ids
    with pytest.raises(typer.BadParameter, match="@everyone"):
        await tenants_access_policy_set(
            rt=rt, console=console, platform="discord", external_id="111", invoker_role=["111"]
        )


@pytest.mark.parametrize("platform", ["slack", "teams"])
@pytest.mark.asyncio
async def test_invoker_roles_refuse_unsupported_platform(
    db_session_factory, stub_anthropic, platform: str
):  # type: ignore[no-untyped-def]
    with pytest.raises(typer.BadParameter, match="only for Discord"):
        await tenants_access_policy_set(
            rt=build_cli_runtime(
                db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings()
            ),
            console=_make_console(),
            platform=platform,
            external_id="workspace",
            invoker_role=["222"],
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["discord", "slack", "teams"])
async def test_invoker_admin_bypass_set_get(db_session_factory, stub_anthropic, platform):  # type: ignore[no-untyped-def]
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform=platform, workspace_id="111")
    for bypass in (False, True):
        await tenants_access_policy_set(
            rt=rt,
            console=_make_console(),
            platform=platform,
            external_id="111",
            invoker_admin_bypass=bypass,
        )
        for as_json in (False, True):
            console = _make_console()
            await tenants_access_policy_get(
                rt=rt,
                console=console,
                platform=platform,
                external_id="111",
                as_json=as_json,
            )
            output = _output(console)
            if as_json:
                assert json.loads(output)["invoker_admin_bypass"] is bypass
            else:
                assert f"invoker_admin_bypass: {str(bypass).lower()}" in output


@pytest.mark.asyncio
@pytest.mark.parametrize("clear_flag", ["clear_internal_roles", "clear"])
async def test_internal_roles_set_show_and_clear(db_session_factory, stub_anthropic, clear_flag):  # type: ignore[no-untyped-def]
    # Deployment DB/config access is the operator boundary, without Discord attestation.
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="111")
    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="111",
        internal_role=["222", "333", "222"],
    )
    assert (await _policy(db_session_factory, workspace_id="111")).internal_role_ids == (
        "222",
        "333",
    )
    console = _make_console()
    await tenants_access_policy_get(
        rt=rt, console=console, platform="discord", external_id="111", as_json=True
    )
    assert json.loads(_output(console))["internal_role_ids"] == ["222", "333"]
    await tenants_access_policy_set(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="111",
        **{clear_flag: True},
    )
    assert not (await _policy(db_session_factory, workspace_id="111")).internal_role_ids
    with pytest.raises(typer.BadParameter, match="@everyone"):
        await tenants_access_policy_set(
            rt=rt, console=console, platform="discord", external_id="111", internal_role=["111"]
        )


@pytest.mark.parametrize("flag", ["--internal-role", "--clear-internal-roles", "--clear"])
def test_access_policy_help_states_operator_boundary_for_all_role_mutations(flag: str) -> None:
    command = get_command(main_mod.app)
    for name in ("tenants", "access-policy", "set"):
        assert isinstance(command, Group)
        command = command.commands[name]
    assert "Deployment-operator command" in (command.help or "")
    assert "Permissions panel" in (command.help or "")
    option = next(
        param for param in command.params if isinstance(param, Option) and flag in param.opts
    )
    assert isinstance(option, Option)
    assert "Operator-only" in (option.help or "")


def test_policy_rule_display_includes_agent_invoker_roles() -> None:
    from daimon.adapters.cli.commands.tenants import permission_rule_rows

    policy = TenantAccessPolicy(agent_rules={"restricted": AgentRule(invoker_role_ids=("123",))})
    [row] = permission_rule_rows(policy)
    assert row.model_dump()["invoker_role_ids"] == ["123"]
    assert row.runs_in is None


@pytest.mark.asyncio
async def test_team_roles_are_set_inside_the_internal_roles_and_cleared(  # type: ignore[no-untyped-def]
    db_session_factory, stub_anthropic
):
    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="111")
    set_policy = tenants_access_policy_set
    with pytest.raises(typer.BadParameter, match="internal"):
        await set_policy(
            rt=rt, console=_make_console(), platform="discord", external_id="111", team_role=["222"]
        )
    await set_policy(
        rt=rt,
        console=_make_console(),
        platform="discord",
        external_id="111",
        internal_role=["222", "333"],
        team_role=["333"],
    )
    console = _make_console()
    await tenants_access_policy_get(
        rt=rt, console=console, platform="discord", external_id="111", as_json=False
    )
    assert "team_role_ids: 333" in _output(console)
    await set_policy(
        rt=rt, console=_make_console(), platform="discord", external_id="111", clear_team_roles=True
    )
    assert (await _policy(db_session_factory, workspace_id="111")).team_role_ids == ()
    with pytest.raises(typer.BadParameter, match="--team-role"):
        await set_policy(
            rt=rt,
            console=_make_console(),
            platform="discord",
            external_id="111",
            team_role=["333"],
            clear_team_roles=True,
        )


@pytest.mark.asyncio
async def test_audience_report_counts_rooms_and_calls_a_lapsed_server_unknown(  # type: ignore[no-untyped-def]
    db_session_factory, stub_anthropic
):
    from datetime import timedelta

    from daimon.adapters.cli.commands.tenants import tenants_audience_report
    from daimon.core.audience_facts import RoomFacts
    from daimon.core.stores import audience_facts as facts_store

    rt = build_cli_runtime(db_session_factory, anthropic=stub_anthropic, settings=_FakeSettings())
    await provision_tenant(db_session_factory, platform="discord", workspace_id="111")
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="111")
    now = datetime(2026, 5, 1, tzinfo=UTC)

    async def report(at: datetime, *, as_json: bool = True) -> str:
        console = _make_console()
        await tenants_audience_report(
            rt=rt,
            console=console,
            platform="discord",
            external_id="111",
            as_json=as_json,
            now=at,
        )
        return _output(console)

    assert json.loads(await report(now))["unknown"] is True, "no facts yet"
    rooms = {
        "1": facts_store.StoredRoom(RoomFacts(False, False, 0, 0)),
        "2": facts_store.StoredRoom(RoomFacts(True, False, 3, 0)),
        "3": facts_store.StoredRoom(RoomFacts(True, True, 1, 5)),
        "4": facts_store.StoredRoom(RoomFacts(False, True, 0, 4)),
        "5": facts_store.StoredRoom(RoomFacts(False, False, 2, 0, team_by_mark=True)),
    }
    async with db_session_factory.begin() as session:
        await facts_store.publish_facts(
            session,
            tenant_id=tenant_id,
            rooms=rooms,
            now=now,
            fresh_until=now + timedelta(seconds=180),
        )

    data = json.loads(await report(now))
    assert (data["contained"], data["narrow_only"], data["open"], data["unknown"]) == (
        2,
        1,
        2,
        False,
    )
    assert [room["channel_id"] for room in data["rooms"]] == ["1", "2", "3", "4", "5"]
    assert data["team_by_mark"] == 1
    assert [room["team_by_mark"] for room in data["rooms"]] == [False] * 4 + [True]
    text_report = await report(now, as_json=False)
    assert "contained: 2" in text_report and "narrow only: 1" in text_report
    assert "team by mark: 1" in text_report
    lapsed = await report(now + timedelta(seconds=181), as_json=False)
    assert "every room is unknown: contained and narrow" in lapsed


@pytest.mark.parametrize("command", ["retire", "delete"])
@pytest.mark.parametrize(
    ("declarations", "consent"),
    [
        ("enrolled", "decline"),
        ("history_only", "decline"),
        ("none", "decline"),
        ("enrolled", "accept"),
        ("enrolled", "yes"),
        ("history_only", "accept"),
        ("history_only", "yes"),
        ("none", "accept"),
        ("none", "yes"),
    ],
)
def test_tenant_commands_explain_the_consequences_before_confirmation(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    stub_anthropic: AsyncAnthropic,
    monkeypatch: pytest.MonkeyPatch,
    command: str,
    declarations: str,
    consent: str,
) -> None:
    limit_retirement_phase_tables(monkeypatch)
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = _FakeSettings(enrolled=declarations == "enrolled")

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield build_cli_runtime(sm, anthropic=stub_anthropic, settings=settings)

    async def seed():
        async with sm.begin() as session:
            target = await make_tenant(session, workspace_id="1")
            account = await make_account(session, id=uuid.UUID(int=1), tenant=target)
            if declarations == "history_only":
                await erasure_work.ensure_work(
                    session,
                    account_id=account.id,
                    workspace="discord:1",
                    server="records",
                    issuer="daimon",
                    origin="https://records.example:443",
                )
        return target.id

    target_id = asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "load_settings", lambda: settings)
    monkeypatch.setattr(tenants_mod, "build_runtime", runtime)

    arguments = ["tenants", command, "discord", "1"]
    if consent == "yes":
        arguments.append("--yes")
    result = CliRunner().invoke(
        main_mod.app, arguments, input="y\n" if consent == "accept" else "\n"
    )
    output = " ".join(result.output.split())
    consequence = (
        "This deletes the tenant's data in steps. Billing records and the balance stay."
        if command == "retire"
        else "This deletes the tenant and its data, including billing records and the balance."
    )
    receiver = "Connected servers may also delete records belonging to the accounts removed."
    prompt = f"{command.title()} tenant discord:1? [y/N]:"
    assert consequence in output, "explain the destructive consequence before asking"
    assert (receiver in output) == (declarations != "none")
    if receiver in output:
        assert output.index(consequence) < output.index(receiver)
    if consent != "yes":
        assert output.index(receiver if declarations != "none" else consequence) < output.index(
            prompt
        )
    else:
        assert prompt not in output
    assert result.exit_code == (1 if consent == "decline" else 0), output

    if consent == "decline":

        async def unchanged():
            async with sm() as session:
                target = await get_tenant(session, target_id)
                assert (
                    target is not None and target.archived_at is None and target.retired_at is None
                )
                assert await accounts.account_exists(session, account_id=uuid.UUID(int=1))
                assert await erasure_work.pending_ids(session) == ()

        assert "aborted" in output
        asyncio.run(unchanged())


@pytest.mark.parametrize(
    "change",
    [
        "archive_only_valid",
        "completion_only_valid",
        "clear",
        "archive_cleared",
        "restore",
        "reinstall",
        "second_retirement",
        "recreated",
        "recreated_same_pair",
        "missing",
        "provider_window",
        "blocked_replacement",
        "blocked_restore",
        "blocked_archive",
        "blocked_completion",
        "unchanged",
    ],
)
def test_reinstall_between_retirement_and_delete_preserves_new_tenant(
    db_clean: None,
    db_nullpool_engine: AsyncEngine,
    stub_anthropic: AsyncAnthropic,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    from daimon.core.stores import tenant_erasure
    from daimon.core.stores import tenants as tenant_store
    from daimon.testing.factories import make_web_person
    from sqlalchemy import event

    limit_retirement_phase_tables(monkeypatch)
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = _FakeSettings(enrolled=True)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)
    replacement_id = uuid.UUID(int=2)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield build_cli_runtime(sm, anthropic=stub_anthropic, settings=settings)

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=row)

    retirement = tenants_mod.tenant_retirement
    final = retirement.delete_after_retirement
    clean = retirement.clean_upstream
    real_lock = tenant_erasure.lock_lifecycle_tenant
    real_preserve = tenant_erasure.preserve_tenant_receivers
    replacement_pairs = []
    locked_pairs = []
    final_mutations = []
    final_connection = None
    final_pid = None
    attempting_lock = asyncio.Event()
    final_task = None
    blocked = change.startswith("blocked_")

    async def reinstall(sessions):
        await provision_tenant(sessions, platform="discord", workspace_id="1")
        await set_provision_status(sessions, tenant_id=tenant_id, clear_archive=True)

    async def change_during_provider_cleanup(*args, **kwargs):
        if change == "provider_window":
            await reinstall(sm)
        return await clean(*args, **kwargs)

    timestamp_changes = {
        "archive_only_valid": "archived_at = archived_at - interval '1 second'",
        "blocked_archive": "archived_at = archived_at - interval '1 second'",
        "completion_only_valid": "retired_at = retired_at + interval '1 second'",
        "blocked_completion": "retired_at = retired_at + interval '1 second'",
        "clear": "retired_at = NULL",
        "archive_cleared": "archived_at = NULL",
    }

    async def replacement(writer, reviewed):
        if change == "missing":
            await writer.execute(text("DELETE FROM tenants WHERE id = :id"), {"id": tenant_id})
        elif change in timestamp_changes:
            await writer.execute(
                text(f"UPDATE tenants SET {timestamp_changes[change]} WHERE id = :id"),
                {"id": tenant_id},
            )
        elif change == "recreated_same_pair":
            await writer.execute(
                text(
                    "UPDATE tenants SET archived_at = :archive, retired_at = :completion WHERE id = :id"
                ),
                {
                    "id": tenant_id,
                    "archive": reviewed.archived_at,
                    "completion": reviewed.retired_at,
                },
            )
        row = await get_tenant(writer, tenant_id)
        replacement_pairs.append(row)
        if change == "blocked_restore":
            assert row is not None
            assert (row.archived_at, row.retired_at) == (None, None)
            assert not await tenant_erasure.has_local_identities(writer, tenant_id=tenant_id)
        elif row is not None and change != "unchanged":
            account = await make_account(writer, id=replacement_id, tenant=row)
            if change in ("reinstall", "blocked_replacement", "provider_window"):
                await make_web_person(writer, tenant=row, account=account)

    async def lock(session, **kwargs):
        nonlocal final_connection, final_pid
        if asyncio.current_task() is final_task:
            final_connection = (await session.connection()).sync_connection
            final_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            attempting_lock.set()
            refreshed = await real_lock(session, **kwargs)
            locked_pairs.append(refreshed)
            return refreshed
        return await real_lock(session, **kwargs)

    async def preserve(session, **kwargs):
        if asyncio.current_task() is final_task:
            final_mutations.append("capture")
        return await real_preserve(session, **kwargs)

    def observe_sql(conn, cursor, statement, params, context, executemany):
        if conn is final_connection and locked_pairs and change == "blocked_restore":
            final_mutations.append("SQL after the refreshed restore")
        if conn is final_connection and statement.startswith(("DELETE ", "UPDATE ", "INSERT ")):
            final_mutations.append(statement.split(None, 2)[1])

    async def deletes_after_replacement(*args, **kwargs):
        nonlocal final_task
        reviewed = kwargs["retirement"]
        if blocked:
            async with sm.begin() as writer:
                writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                await writer.execute(
                    text("SELECT id FROM tenants WHERE id = :id FOR UPDATE"), {"id": tenant_id}
                )
                if change in ("blocked_replacement", "blocked_restore"):
                    bound = async_sessionmaker(await writer.connection(), expire_on_commit=False)
                    if change == "blocked_replacement":
                        await reinstall(bound)
                    else:
                        assert await set_provision_status(
                            bound, tenant_id=tenant_id, clear_archive=True
                        )
                await replacement(writer, reviewed)
                final_task = asyncio.create_task(final(*args, **kwargs))
                try:
                    async with asyncio.timeout(4):
                        await attempting_lock.wait()
                        async with sm() as observer:
                            assert (
                                len(
                                    {
                                        writer_pid,
                                        final_pid,
                                        await observer.scalar(text("SELECT pg_backend_pid()")),
                                    }
                                )
                                == 3
                            )
                            for _ in range(80):
                                blockers = await observer.scalar(
                                    text("SELECT pg_blocking_pids(:pid)"), {"pid": final_pid}
                                )
                                if writer_pid in blockers:
                                    break
                            else:
                                pytest.fail(
                                    "the old command never blocked on the uncommitted replacement"
                                )
                    assert locked_pairs == [] and final_mutations == []
                except BaseException:
                    final_task.cancel()
                    await asyncio.gather(final_task, return_exceptions=True)
                    raise
            return await final_task
        if change in ("reinstall", "second_retirement"):
            await reinstall(sm)
            if change == "second_retirement":
                second = await retirement.retire_with_result(sm, tenant_id=tenant_id, doors=())
                assert second is not None and second.archived_at != reviewed.archived_at
        elif change == "restore":
            assert await set_provision_status(sm, tenant_id=tenant_id, clear_archive=True)
        elif change in ("recreated", "recreated_same_pair"):
            async with sm.begin() as writer:
                await tenant_store.delete_tenant(writer, tenant_id=tenant_id, doors=())
            await reinstall(sm)
        async with sm.begin() as writer:
            await replacement(writer, reviewed)
        final_task = asyncio.current_task()
        return await final(*args, **kwargs)

    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "load_settings", lambda: settings)
    monkeypatch.setattr(tenants_mod, "build_runtime", runtime)
    monkeypatch.setattr(retirement, "delete_after_retirement", deletes_after_replacement)
    monkeypatch.setattr(retirement, "clean_upstream", change_during_provider_cleanup)
    monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", lock)
    monkeypatch.setattr(tenant_erasure, "preserve_tenant_receivers", preserve)
    engine = db_nullpool_engine.sync_engine
    event.listen(engine, "before_cursor_execute", observe_sql)
    try:
        result = CliRunner().invoke(
            main_mod.app, ["tenants", "delete", "discord", "1", "--cascade", "--yes"]
        )
    finally:
        event.remove(engine, "before_cursor_execute", observe_sql)
    output = " ".join(result.output.split())
    if change == "unchanged":
        assert result.exit_code == 0 and "✓ deleted tenant discord:1" in output
    else:
        expected = (
            f"tenant {tenant_id} not found"
            if change == "missing"
            else "The reviewed retirement no longer matches. This command did not delete the tenant."
        )
        assert result.exit_code == 1, "an older retirement cannot authorize this final deletion"
        assert (
            f"Retirement finished. The tenant was not deleted by this step. ✗ {expected}" in output
        )
        assert "✓ deleted" not in output
        assert final_mutations == [], "refusal follows refreshed tenant U before capture or cleanup"
        [refreshed] = locked_pairs
        [replacement_row] = replacement_pairs
        if replacement_row is None:
            assert refreshed is None
        else:
            assert refreshed is not None
            assert (refreshed.archived_at, refreshed.retired_at, refreshed.created_at) == (
                replacement_row.archived_at,
                replacement_row.retired_at,
                replacement_row.created_at,
            )

    async def observe():
        async with sm() as session:
            if change in ("unchanged", "missing"):
                assert await get_tenant(session, tenant_id) is None
            else:
                [replacement] = replacement_pairs
                assert await get_tenant(session, tenant_id) == replacement
                if change == "blocked_restore":
                    assert (replacement.archived_at, replacement.retired_at) == (None, None)
                    assert not await tenant_erasure.has_local_identities(
                        session, tenant_id=tenant_id
                    )
                    assert (
                        await tenants_mod.tenant_retirement_store.get_work(
                            session, tenant_id=tenant_id
                        )
                        is None
                    )
                else:
                    assert await accounts.account_exists(session, account_id=replacement_id)
                    assert await erasure_work.for_account(session, account_id=replacement_id) == ()
            assert await erasure_work.pending_ids(session) == (request_id,)

    asyncio.run(observe())


@pytest.fixture
def reviewed_cli(db_clean, db_nullpool_engine, stub_anthropic, monkeypatch):
    limit_retirement_phase_tables(monkeypatch)
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = _FakeSettings(enrolled=True)

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield build_cli_runtime(sm, anthropic=stub_anthropic, settings=settings)

    monkeypatch.setattr(tenants_mod, "load_settings", lambda: settings)
    monkeypatch.setattr(tenants_mod, "build_runtime", runtime)
    return sm, settings


@pytest.mark.parametrize("dependency", ["counted", "settlement"])
@pytest.mark.parametrize("override", [False, True])
def test_final_delete_rechecks_command_protections(reviewed_cli, monkeypatch, dependency, override):
    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=row)

    cleanup = tenants_mod._retire_and_clean

    async def add_after_cleanup(*args, **kwargs):
        result = await cleanup(*args, **kwargs)
        async with sm.begin() as writer:
            if dependency == "counted":
                await scoped_config_write.set_fields(
                    writer,
                    scope=TenantScopeRef(tenant_id=tenant_id),
                    tenant_id=tenant_id,
                    agent_name="item-1",
                )
            else:
                tenant = await get_tenant(writer, tenant_id)
                assert tenant is not None
                await make_usage_event(writer, tenant=tenant, managed_session_id="sesn_late")
                await session_settle_state.request_settle(writer, managed_session_id="sesn_late")
        return result

    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "_retire_and_clean", add_after_cleanup)
    flags = ["--cascade"] if dependency == "settlement" else []
    if override:
        flags.append("--cascade" if dependency == "counted" else "--force")
    result = CliRunner().invoke(
        main_mod.app, ["tenants", "delete", "discord", "1", "--yes", *flags]
    )
    output = " ".join(result.output.split())
    if override:
        assert result.exit_code == 0 and "✓ deleted tenant discord:1" in output
    else:
        assert result.exit_code == 1, "final deletion repeats the applicable protection"
        assert "Retirement finished. The tenant was not deleted by this step." in output
        if dependency == "counted":
            assert "✗ tenant has dependents (use --cascade to force):" in output
            assert "tenant_config=1" in output
        else:
            assert f"✗ tenant {tenant_id} has usage waiting to settle" in output
        assert "✓ deleted" not in output

    async def observe():
        async with sm() as session:
            tenant = await get_tenant(session, tenant_id)
            if override:
                assert tenant is None
            else:
                assert tenant is not None and tenant.retired_at is not None
            assert await erasure_work.pending_ids(session) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )

    asyncio.run(observe())


@pytest.mark.parametrize(
    "change",
    [
        "live_to_live",
        "balance",
        "counts",
        "counts_no_cascade",
        "blocked_creation",
        "missing",
        "identity",
        "creation",
        "archive",
        "completion",
        "settlement",
        "force_creation",
    ],
)
def test_tenant_review_is_rechecked_under_lock(reviewed_cli, monkeypatch, change):
    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=row)
            if change == "completion":
                await writer.execute(
                    text(
                        "UPDATE tenants SET archived_at = now(), retired_at = now() WHERE id = :id"
                    ),
                    {"id": tenant_id},
                )
            elif change not in ("live_to_live", "missing", "settlement"):
                await writer.execute(
                    text(
                        "UPDATE tenants SET archived_at = TIMESTAMPTZ '2026-01-01 00:00:00+00' "
                        "WHERE id = :id"
                    ),
                    {"id": tenant_id},
                )

    call = tenants_mod._retire_and_clean
    expected_rows = []

    async def change_since_review(*args, **kwargs):
        if change == "blocked_creation":
            from daimon.core.stores import tenant_erasure

            real_lock = tenant_erasure.lock_lifecycle_tenant

            async def block_start(session, **options):
                if expected_rows:
                    return await real_lock(session, **options)
                reader_pid = await session.scalar(text("SELECT pg_backend_pid()"))
                async with sm.begin() as writer:
                    writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
                    assert reader_pid != writer_pid
                    await writer.execute(
                        text(
                            "UPDATE tenants SET created_at = created_at + interval '1 second' "
                            "WHERE id = :id"
                        ),
                        {"id": tenant_id},
                    )
                    expected_rows.append(await get_tenant(writer, tenant_id))
                    locking = asyncio.create_task(real_lock(session, **options))
                    try:
                        async with asyncio.timeout(4):
                            for _ in range(80):
                                blockers = await writer.scalar(
                                    text("SELECT pg_blocking_pids(:pid)"), {"pid": reader_pid}
                                )
                                if writer_pid in blockers:
                                    break
                            else:
                                pytest.fail("the reviewed start never blocked on the writer")
                    except BaseException:
                        locking.cancel()
                        await asyncio.gather(locking, return_exceptions=True)
                        raise
                return await locking

            monkeypatch.setattr(tenant_erasure, "lock_lifecycle_tenant", block_start)
            return await call(*args, **kwargs)
        if change == "live_to_live":
            await set_provision_status(sm, tenant_id=tenant_id, archive=True)
            await set_provision_status(sm, tenant_id=tenant_id, clear_archive=True)
        else:
            async with sm.begin() as writer:
                if change == "balance":
                    await tenant_ledger.insert_entry(
                        writer,
                        tenant_id=tenant_id,
                        delta_usd=Decimal("1.00"),
                        reason="manual",
                        idempotency_key="review-change",
                    )
                elif change in ("counts", "counts_no_cascade"):
                    await scoped_config_write.set_fields(
                        writer,
                        scope=TenantScopeRef(tenant_id=tenant_id),
                        tenant_id=tenant_id,
                        agent_name="item-1",
                    )
                elif change == "missing":
                    await writer.execute(
                        text("DELETE FROM tenants WHERE id = :id"), {"id": tenant_id}
                    )
                elif change == "settlement":
                    row = await get_tenant(writer, tenant_id)
                    assert row is not None
                    await make_usage_event(writer, tenant=row, managed_session_id="item-late")
                    await session_settle_state.request_settle(
                        writer, managed_session_id="item-late"
                    )
                else:
                    changes = {
                        "identity": "external_id = '2'",
                        "creation": "created_at = created_at + interval '1 second'",
                        "force_creation": "created_at = created_at + interval '1 second'",
                        "archive": "archived_at = now()",
                        "completion": "retired_at = retired_at + interval '1 second'",
                    }
                    await writer.execute(
                        text(f"UPDATE tenants SET {changes[change]} WHERE id = :id"),
                        {"id": tenant_id},
                    )
        async with sm() as observer:
            expected_rows.append(await get_tenant(observer, tenant_id))
        return await call(*args, **kwargs)

    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "_retire_and_clean", change_since_review)
    arguments = {
        "counts": ["delete", "--cascade"],
        "counts_no_cascade": ["delete"],
        "force_creation": ["retire", "--force"],
    }.get(change, ["retire"])
    command, *flags = arguments
    result = CliRunner().invoke(main_mod.app, ["tenants", command, "discord", "1", "--yes", *flags])
    output = " ".join(result.output.split())
    assert result.exit_code == 1, "a review does not authorize an intervening change"
    expected = {
        "missing": f"tenant {tenant_id} not found",
        "settlement": f"tenant {tenant_id} has usage waiting to settle",
        "counts_no_cascade": "tenant has dependents (use --cascade to force):",
    }.get(change, "This tenant changed after you reviewed it. Check it before trying again.")
    assert f"✗ {expected}" in output
    assert "✓ retired" not in output and "✓ deleted" not in output

    async def observe():
        async with sm() as session:
            row = await get_tenant(session, tenant_id)
            if change == "missing":
                assert row is None
            else:
                assert row is not None and expected_rows == [row]
                assert await accounts.account_exists(session, account_id=account_id)
            assert await erasure_work.for_account(session, account_id=account_id) == ()

    asyncio.run(observe())


@pytest.mark.parametrize("query", ["history", "target"])
def test_historical_warning_failure_is_advisory(reviewed_cli, monkeypatch, query):
    sm, settings = reviewed_cli
    settings.mcp_identity = McpIdentitySettings()
    target_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")

    async def seed():
        async with sm.begin() as writer:
            tenant = await make_tenant(writer, id=target_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=tenant)
            await erasure_work.ensure_work(
                writer,
                account_id=account_id,
                workspace="discord:1",
                server="records",
                issuer="daimon",
                origin="https://records.example:443",
            )

    async def unavailable(session, **_kwargs):
        await session.execute(text("SELECT 1 / 0"))

    name = "has_preserved_receiver_work" if query == "history" else "read_tenant_target"
    monkeypatch.setattr(tenants_mod, name, unavailable, raising=False)
    asyncio.run(seed())
    result = CliRunner().invoke(main_mod.app, ["tenants", "retire", "discord", "1"], input="y\n")
    output = " ".join(result.output.split())
    if query == "history":
        assert (
            "Connected servers may also delete records belonging to the accounts removed." in output
        )
        assert output.index("Connected servers may also delete records") < output.index("[y/N]")
        assert result.exit_code == 0 and "✓ retired tenant discord:1" in output
    else:
        assert (
            result.exit_code == 1
            and "✗ I couldn't verify this tenant. Nothing was changed." in output
        )
        assert "[y/N]" not in output

    async def observe():
        async with sm() as session:
            tenant = await get_tenant(session, target_id)
            assert tenant is not None
            assert (tenant.retired_at is not None) is (query == "history")
            assert await accounts.account_exists(session, account_id=account_id) is (
                query == "target"
            )
            assert await erasure_work.pending_ids(session) == (
                (request_id,) if query == "history" else ()
            )

    asyncio.run(observe())


@pytest.mark.parametrize(
    "failure",
    [
        "provider_count",
        "clean_upstream",
        "replaced_queue",
        "inserted_queue",
        "initial_read",
        "selection_commit",
        "selection_close",
        "count_close",
        "matching_queue",
        "matching_absent",
    ],
)
def test_provider_warning_failure_preserves_local_success(reviewed_cli, monkeypatch, failure):
    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    retirement = tenants_mod.tenant_retirement
    store = tenants_mod.tenant_retirement_store
    original_batch = store.read_provider_batch
    original_cleanup = retirement.clean_upstream
    original_count = store.provider_count
    reads, provider_calls, counts = [], [], []
    initial = datetime(2026, 1, 1, tzinfo=UTC)
    replacement = datetime(2026, 1, 2, tzinfo=UTC)
    provider_case = failure not in ("provider_count", "clean_upstream")
    selection_failed = failure in ("initial_read", "selection_commit", "selection_close")
    cleanups: list[uuid.UUID] = []
    exits: list[str] = []

    def reject_commit(_session: object) -> None:
        exits.append("selection_commit")
        raise OSError("provider selection commit failed")

    def fail_close(session: AsyncSession, point: str) -> None:
        close = session.close

        async def close_then_fail() -> None:
            await close()
            exits.append(point)
            raise OSError("provider session close failed")

        monkeypatch.setattr(session, "close", close_then_fail)

    async def insert_queue(session, created):
        await session.execute(
            text(
                "INSERT INTO tenant_retirements (tenant_id, pending, created_at) "
                "VALUES (:id, CAST(:pending AS jsonb), :created)"
            ),
            {"id": tenant_id, "created": created, "pending": json.dumps({"sessions": ["item-1"]})},
        )

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=uuid.UUID(int=1), tenant=row)
        if provider_case:
            completed = await retirement.retire_with_result(
                sm, tenant_id=tenant_id, doors=(make_erasure_receiver(),)
            )
            assert completed is not None
            async with sm.begin() as writer:
                await writer.execute(
                    text("DELETE FROM tenant_retirements WHERE tenant_id = :id"), {"id": tenant_id}
                )
                if selection_failed or failure in (
                    "replaced_queue",
                    "matching_queue",
                    "count_close",
                ):
                    await insert_queue(writer, initial)

    async def unavailable(*args, **kwargs):
        raise OSError("unavailable")

    asyncio.run(seed())
    if not provider_case:
        module = store if failure == "provider_count" else retirement
        monkeypatch.setattr(module, failure, unavailable)
    else:

        async def read(session, **kwargs):
            reads.append(kwargs["tenant_id"])
            if failure == "initial_read":
                await session.execute(text("SELECT 1 / 0"))
            batch = await original_batch(session, **kwargs)
            if failure in ("selection_commit", "selection_close"):
                assert batch is not None and batch.pending["sessions"] == ("item-1",)
                if failure == "selection_commit":
                    event.listen(session.sync_session, "before_commit", reject_commit)
                else:
                    fail_close(session, "selection_close")
            return batch

        async def clean(*args, **kwargs):
            cleanups.append(kwargs["tenant_id"])
            if failure in ("replaced_queue", "inserted_queue"):
                async with sm.begin() as writer:
                    if failure == "replaced_queue":
                        await writer.execute(
                            text("DELETE FROM tenant_retirements WHERE tenant_id = :id"),
                            {"id": tenant_id},
                        )
                    await insert_queue(writer, replacement)
            return await original_cleanup(*args, **kwargs)

        async def record_count(*args, **kwargs):
            left = await original_count(*args, **kwargs)
            counts.append(left)
            if failure == "count_close":
                fail_close(args[0], "count_close")
            return left

        async def delete_item(item):
            provider_calls.append(item)

        monkeypatch.setattr(store, "read_provider_batch", read)
        monkeypatch.setattr(retirement, "clean_upstream", clean)
        monkeypatch.setattr(store, "provider_count", record_count)
        monkeypatch.setattr(
            retirement,
            "deleters",
            lambda *args, **kwargs: dict.fromkeys(store.PENDING_KINDS, delete_item),
        )
    result = CliRunner().invoke(main_mod.app, ["tenants", "delete", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert result.exit_code == 0, "provider status cannot undo the local result"
    success = "✓ deleted tenant discord:1"
    warning = "I couldn't check provider cleanup. Check the tenant's cleanup queue."
    receiver = "Connected servers still owe account deletions."
    assert success in output and receiver in output
    if provider_case:
        assert reads == [tenant_id], "manual cleanup selects only one provider batch"
        if failure in ("selection_commit", "selection_close", "count_close"):
            assert exits == [failure], "the failure must occur after the real query"
        expected_calls = ["item-1"] if failure in ("matching_queue", "count_close") else []
        assert provider_calls == expected_calls, "only an accepted batch permits provider I/O"
        assert cleanups == ([] if selection_failed else [tenant_id]), "skip failed selection"
        if selection_failed:
            assert counts == []
        if failure == "count_close":
            assert counts == [0], "the count was available inside the failed transaction"
    if failure in ("matching_queue", "matching_absent"):
        assert warning not in output and counts == [0]
    else:
        assert output.count(warning) == 1, "failed provider status must be reported once"
        assert output.index(success) < output.index(warning) < output.index(receiver)

    async def observe():
        async with sm() as session:
            assert await get_tenant(session, tenant_id) is None
            assert await erasure_work.pending_ids(session) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )
            if provider_case:
                queue = (
                    await session.execute(
                        text(
                            "SELECT created_at, pending, tries, failures, next_attempt_at "
                            "FROM tenant_retirements WHERE tenant_id = :id"
                        ),
                        {"id": tenant_id},
                    )
                ).one_or_none()
                if selection_failed or failure in ("replaced_queue", "inserted_queue"):
                    assert queue is not None
                    assert queue.created_at == (initial if selection_failed else replacement)
                    assert queue.pending == {"sessions": ["item-1"]}
                    assert (queue.tries, queue.failures, queue.next_attempt_at) == ({}, 0, None)
                else:
                    assert queue is None

    asyncio.run(observe())


@pytest.mark.parametrize("case", ["empty", "live", "acknowledged", "unrelated", "preview", "erase"])
def test_tenant_commands_report_only_outstanding_workspace_work(reviewed_cli, case):
    sm, settings = reviewed_cli
    settings.mcp_identity = McpIdentitySettings()
    target_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)

    async def seed():
        async with sm.begin() as writer:
            await make_tenant(writer, id=target_id, workspace_id="1")
            if case == "empty":
                return
            neighbor = await make_tenant(writer, workspace_id="2")
            account = await make_account(writer, id=account_id, tenant=neighbor)
            work = await erasure_work.ensure_work(
                writer,
                account_id=account.id,
                workspace="discord:2" if case == "unrelated" else "discord:1",
                server="records",
                issuer="daimon",
                origin="https://records.example:443",
            )
            if case != "live":
                await accounts.delete_account(writer, account_id=account.id)
            if case == "acknowledged":
                assert (
                    await erasure_work.acknowledge(writer, work=work, local_user="example")
                    == "recorded"
                )
            if case == "erase":
                assert await erasure_work.apply_answer(
                    writer,
                    work=work,
                    body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
                )

    asyncio.run(seed())
    result = CliRunner().invoke(main_mod.app, ["tenants", "delete", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert result.exit_code == 0 and "✓ deleted tenant discord:1" in output
    warning = "Connected servers still owe account deletions. Run `daimon mcp identity-erasure-pending` to review them."
    assert (warning in output) is (case in ("preview", "erase")), (
        "only outstanding requests in this workspace warrant the status warning"
    )


@pytest.mark.parametrize("failure", ["exists", "snapshot_close"])
def test_tenant_command_reports_unreadable_receiver_status_after_commit(
    reviewed_cli, monkeypatch, failure
):
    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    workspaces = []
    closes = []
    real_status = erasure_work.has_pending_for_workspace

    async def seed():
        async with sm.begin() as writer:
            tenant = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=uuid.UUID(int=1), tenant=tenant)

    async def fail_query(session, *, workspace):
        workspaces.append(workspace)
        async with sm() as observer:
            assert await get_tenant(observer, tenant_id) is None
            assert await erasure_work.pending_ids(observer) == (request_id,)
        if failure == "exists":
            await session.execute(text("SELECT 1 / 0"))
        pending = await real_status(session, workspace=workspace)
        assert pending is True
        real_close = session.close

        async def fail_close():
            await real_close()
            closes.append(workspace)
            raise OSError("snapshot close failed")

        monkeypatch.setattr(session, "close", fail_close)
        return pending

    asyncio.run(seed())
    monkeypatch.setattr(erasure_work, "has_pending_for_workspace", fail_query)
    result = CliRunner().invoke(main_mod.app, ["tenants", "delete", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert result.exit_code == 0 and "✓ deleted tenant discord:1" in output
    assert workspaces == ["discord:1"], "one fresh status query runs after the committed deletion"
    assert closes == (["discord:1"] if failure == "snapshot_close" else [])
    assert (
        "I couldn't check connected-server deletions. Run `daimon mcp identity-erasure-pending` to review them."
        in output
    )


@pytest.mark.parametrize("outcome", ["known_rejection", "lost_response"])
def test_final_delete_retry_does_not_repeat_provider_cleanup(
    db_clean,
    db_nullpool_engine,
    stub_anthropic,
    monkeypatch,
    outcome,
):
    limit_retirement_phase_tables(monkeypatch)
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    settings = _FakeSettings(enrolled=True)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    calls = {"cleanup": 0, "delete_commits": 0}
    original_clean = tenants_mod.tenant_retirement.clean_upstream

    class FinalCommit(AsyncSession):
        async def commit(self):
            if not self.info.get("final_delete"):
                await super().commit()
                return
            calls["delete_commits"] += 1
            if calls["delete_commits"] == 1 and outcome == "known_rejection":
                await self.execute(
                    text("DO $$ BEGIN RAISE EXCEPTION 'injected' USING ERRCODE='55P03'; END $$")
                )
            await super().commit()
            if outcome == "lost_response":
                raise OSError("commit response lost")

        async def close(self):
            await super().close()
            if self.info.get("final_delete") and outcome == "lost_response":
                raise OSError("close failed")

    command_sessions = async_sessionmaker(
        db_nullpool_engine, class_=FinalCommit, expire_on_commit=False
    )

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield build_cli_runtime(command_sessions, anthropic=stub_anthropic, settings=settings)

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=uuid.UUID(int=1), tenant=row)

    async def clean(*args, **kwargs):
        calls["cleanup"] += 1
        return await original_clean(*args, **kwargs)

    application = tenants_mod.tenant_retirement
    if hasattr(application, "delete_retired_tenant"):
        owner = application
        name = "delete_retired_tenant"
    else:
        owner = tenants_mod
        name = "delete_tenant"
    original_delete = getattr(owner, name)

    async def tag_final_delete(session, **kwargs):
        session.info["final_delete"] = True
        return await original_delete(session, **kwargs)

    pause = AsyncMock()
    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "load_settings", lambda: settings)
    monkeypatch.setattr(tenants_mod, "build_runtime", runtime)
    monkeypatch.setattr(application, "clean_upstream", clean)
    monkeypatch.setattr(owner, name, tag_final_delete)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    result = CliRunner().invoke(main_mod.app, ["tenants", "delete", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert calls["cleanup"] == 1, "final attempts never replay provider deletion"
    if outcome == "known_rejection":
        assert calls["delete_commits"] == 2, "known rejection retries only the final step"
        pause.assert_awaited_once_with(1)
        assert result.exit_code == 0 and "✓ deleted tenant discord:1" in output
    else:
        assert calls["delete_commits"] == 1, "a lost acknowledgement never replays deletion"
        pause.assert_not_awaited()
        assert result.exit_code == 1
        assert (
            output.count(
                "✗ I couldn't confirm whether this cleanup step finished. "
                "Check the tenant and outstanding requests before retrying."
            )
            == 1
        )
        assert all(
            text not in output for text in ("was rolled back", "Retirement finished.", "✓ deleted")
        )

    async def observe():
        async with sm() as session:
            assert await get_tenant(session, tenant_id) is None
            assert await erasure_work.pending_ids(session) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )

    asyncio.run(observe())


@pytest.mark.parametrize(
    "phase",
    [
        "start_lost_response",
        "identity_lost_response",
        "finish_lost_response",
        "delete_lost_response",
    ],
)
def test_tenant_command_never_retries_an_unknown_commit(
    db_clean, db_nullpool_engine, stub_anthropic, monkeypatch, phase
):
    limit_retirement_phase_tables(monkeypatch)
    sm = async_sessionmaker(db_nullpool_engine, expire_on_commit=False)
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)
    settings = _FakeSettings(enrolled=True)
    application = tenants_mod.tenant_retirement
    store = application.store
    events = []
    pause = AsyncMock()

    class LostCommitResponse(AsyncSession):
        async def commit(self):
            step = self.info.get("step")
            if step == phase:
                events.append("commit")
            await super().commit()
            if step == phase:
                raise OSError("commit response lost")

        async def close(self):
            await super().close()
            if phase == "delete_lost_response" and self.info.get("step") == phase:
                raise OSError("close failed")

    command_sessions = async_sessionmaker(
        db_nullpool_engine, class_=LostCommitResponse, expire_on_commit=False
    )

    @asynccontextmanager
    async def runtime(_settings, *, role="app"):
        yield build_cli_runtime(command_sessions, anthropic=stub_anthropic, settings=settings)

    original_begin = store.begin_retirement
    original_batch = store.purge_batch
    original_finish = store.finish_retirement
    original_cleanup = application.clean_upstream
    original_delete = application.delete_retired_tenant

    async def start(session, **kwargs):
        events.append("start_lost_response")
        session.info["step"] = "start_lost_response"
        return await original_begin(session, **kwargs)

    async def batch(session, **kwargs):
        step = "identity_lost_response" if kwargs["table"].name == "accounts" else "other_batch"
        events.append(step)
        session.info["step"] = step
        return await original_batch(session, **kwargs)

    async def finish(session, **kwargs):
        events.append("finish_lost_response")
        session.info["step"] = "finish_lost_response"
        return await original_finish(session, **kwargs)

    async def cleanup(*args, **kwargs):
        events.append("provider_cleanup")
        return await original_cleanup(*args, **kwargs)

    async def final_delete(session, **kwargs):
        events.append("delete_lost_response")
        session.info["step"] = "delete_lost_response"
        return await original_delete(session, **kwargs)

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=row)

    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "load_settings", lambda: settings)
    monkeypatch.setattr(tenants_mod, "build_runtime", runtime)
    monkeypatch.setattr(store, "begin_retirement", start)
    monkeypatch.setattr(store, "purge_batch", batch)
    monkeypatch.setattr(store, "finish_retirement", finish)
    monkeypatch.setattr(application, "clean_upstream", cleanup)
    monkeypatch.setattr(application, "delete_retired_tenant", final_delete)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", pause)
    result = CliRunner().invoke(main_mod.app, ["tenants", "delete", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert events.count("commit") == 1, "an ambiguous commit cannot be replayed"
    assert events[-2:] == [phase, "commit"], (
        "no destructive action follows the lost acknowledgement"
    )
    assert events.count("provider_cleanup") == (1 if phase == "delete_lost_response" else 0)
    pause.assert_not_awaited()
    assert result.exit_code == 1
    assert (
        output.count(
            "✗ I couldn't confirm whether this cleanup step finished. "
            "Check the tenant and outstanding requests before retrying."
        )
        == 1
    ), "the unacknowledged commit renders exactly one uncertainty diagnostic"
    assert all(phrase not in output for phrase in ("was rolled back", "Retirement finished.", "✓"))

    async def observe():
        async with sm() as reader:
            row = await get_tenant(reader, tenant_id)
            if phase == "delete_lost_response":
                assert row is None, "the final delete committed before its response was lost"
            else:
                assert row is not None and row.archived_at is not None
                assert (row.retired_at is not None) is (phase == "finish_lost_response")
            assert (await accounts.get_account(reader, account_id=account_id) is not None) is (
                phase == "start_lost_response"
            )
            work = await erasure_work.for_account(reader, account_id=account_id)
            assert tuple(item.request_id for item in work) == (
                uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b"),
            )
            assert await erasure_work.pending_ids(reader) == (
                () if phase == "start_lost_response" else (work[0].request_id,)
            )

    asyncio.run(observe())


@pytest.mark.parametrize(
    ("failure", "message"),
    [
        (
            "recording",
            "Could not save connected-server deletion requests. The current step was rolled back.",
        ),
        (
            "membership",
            "Account links kept changing. The current step was rolled back. Run the command again.",
        ),
        (
            "movement",
            "Accounts kept arriving during cleanup. Check the tenant before trying again.",
        ),
        ("busy", "The tenant is busy. The current step was rolled back. Run the command again."),
        (
            "fk_23001",
            "Other records still depend on this tenant's data. The current step was rolled back.",
        ),
        (
            "fk_23503",
            "Other records still depend on this tenant's data. The current step was rolled back.",
        ),
        ("bare_23001", "Could not finish cleanup. The current step was rolled back."),
        ("ledger_23001", "Could not finish cleanup. The current step was rolled back."),
        ("23502", "Could not finish cleanup. The current step was rolled back."),
        ("23505", "Could not finish cleanup. The current step was rolled back."),
        ("23514", "Could not finish cleanup. The current step was rolled back."),
        ("23P01", "Could not finish cleanup. The current step was rolled back."),
        (
            "different_review",
            "This tenant changed after you reviewed it. Check it before trying again.",
        ),
        ("different_archive", "This tenant changed during cleanup. This command stopped."),
        (
            "different_completion",
            "The reviewed retirement no longer matches. This command did not delete the tenant.",
        ),
        ("missing", "tenant {tenant_id} not found"),
        ("invalid_identity", "I couldn't verify this tenant. Nothing was changed."),
        (
            "unknown",
            "I couldn't confirm whether this cleanup step finished. Check the tenant and outstanding requests before retrying.",
        ),
        ("provider_status", "I couldn't check provider cleanup. Check the tenant's cleanup queue."),
        (
            "receiver_status",
            "I couldn't check connected-server deletions. Run `daimon mcp identity-erasure-pending` to review them.",
        ),
    ],
)
def test_tenant_errors_survive_cli_redaction(reviewed_cli, monkeypatch, failure, message):
    from daimon.core.stores import tenant_erasure
    from daimon.testing.factories import make_platform_principal
    from daimon.testing.workflows import make_world

    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    retirement = tenants_mod.tenant_retirement
    store = retirement.store
    ledger_run_id = None

    async def seed():
        nonlocal ledger_run_id
        if failure != "missing":
            async with sm.begin() as writer:
                target = await make_tenant(
                    writer,
                    id=tenant_id,
                    workspace_id="1 " if failure == "invalid_identity" else "1",
                )
                account = await make_account(writer, id=uuid.UUID(int=1), tenant=target)
                if failure == "fk_23001":
                    foreign = await make_tenant(writer, workspace_id="2")
                    await make_platform_principal(
                        writer,
                        tenant=foreign,
                        account=account,
                        platform=foreign.platform,
                        external_id="user-1",
                    )
        if failure == "ledger_23001":
            async with sm() as writer:
                world = await make_world(
                    writer, {"finish": {"kind": "finish"}}, "finish", workspace_id="2"
                )
            ledger_run_id = (await world.run()).id

    async def refuse_recording(*args, **kwargs):
        raise ValueError("[private] receiver credential")

    async def retry_membership(*args, **kwargs):
        raise erasure.ErasureMembershipChanged()

    async def repeat_movement(*args, **kwargs):
        raise tenant_erasure.RetirementNeedsPass()

    async def refuse_database(session, **kwargs):
        if failure == "fk_23503":
            await session.execute(
                text("UPDATE accounts SET tenant_id = :missing WHERE id = :account"),
                {"missing": uuid.UUID(int=9), "account": uuid.UUID(int=1)},
            )
        if failure == "ledger_23001":
            await session.execute(
                text("UPDATE workflow_run_events SET type = 'item' WHERE run_id = :id"),
                {"id": ledger_run_id},
            )
        state = {"busy": "55P03", "bare_23001": "23001"}.get(failure, failure)
        await session.execute(
            text(f"DO $$ BEGIN RAISE EXCEPTION '[private]' USING ERRCODE='{state}'; END $$")
        )

    original_reviewed = tenants_mod._retire_and_clean
    original_batch = store.purge_batch
    original_delete = retirement.delete_after_retirement
    archive_changed = False

    async def changed_review(*args, **kwargs):
        async with sm.begin() as writer:
            await writer.execute(
                text(
                    "UPDATE tenants SET created_at = created_at + interval '1 second' WHERE id = :id"
                ),
                {"id": tenant_id},
            )
        return await original_reviewed(*args, **kwargs)

    async def changed_traversal(session, **kwargs):
        nonlocal archive_changed
        if not archive_changed:
            async with sm.begin() as writer:
                await writer.execute(
                    text(
                        "UPDATE tenants SET archived_at = archived_at + interval '1 second' WHERE id = :id"
                    ),
                    {"id": tenant_id},
                )
            archive_changed = True
        return await original_batch(session, **kwargs)

    async def changed_completion(*args, **kwargs):
        async with sm.begin() as writer:
            await writer.execute(
                text(
                    "UPDATE tenants SET retired_at = retired_at + interval '1 second' WHERE id = :id"
                ),
                {"id": tenant_id},
            )
        return await original_delete(*args, **kwargs)

    async def fail_status(session, **kwargs):
        await session.execute(text("SELECT 1 / 0"))

    original_start = store.begin_retirement

    async def lose_commit_response(session, **kwargs):
        outcome = await original_start(session, **kwargs)
        real_commit = session.commit

        async def commit():
            await real_commit()
            raise ConnectionResetError("[private] acknowledgement lost")

        monkeypatch.setattr(session, "commit", commit)
        return outcome

    asyncio.run(seed())
    monkeypatch.setattr(erasure, "PURGE_ATTEMPTS", 2)
    monkeypatch.setattr(erasure, "pause_before_purge_retry", AsyncMock())
    hooks = {
        "recording": (erasure_work, "ensure_work", refuse_recording),
        "membership": (tenant_erasure, "verify_tenant_capture", retry_membership),
        "movement": (store, "finish_retirement", repeat_movement),
        "different_review": (tenants_mod, "_retire_and_clean", changed_review),
        "different_archive": (store, "purge_batch", changed_traversal),
        "different_completion": (retirement, "delete_after_retirement", changed_completion),
        "unknown": (store, "begin_retirement", lose_commit_response),
        "provider_status": (store, "read_provider_batch", fail_status),
        "receiver_status": (erasure_work, "has_pending_for_workspace", fail_status),
    }
    if failure in hooks:
        monkeypatch.setattr(*hooks[failure])
    elif failure not in ("missing", "invalid_identity", "fk_23001"):
        monkeypatch.setattr(store, "collect_upstream", refuse_database)
    command = "delete" if failure == "different_completion" else "retire"
    result = CliRunner().invoke(
        main_mod.app,
        ["tenants", command, "discord", "1", "--yes"],
        env={"COLUMNS": "50"},
    )
    output = " ".join(result.output.split())
    warning = failure in ("provider_status", "receiver_status")
    assert result.exit_code == (0 if warning else 1), (
        "the actual command renders the authored outcome"
    )
    if warning:
        assert output.count(message) == 1
        assert "✓ retired tenant discord:1" in output
    else:
        assert output.count("✗ " + message.format(tenant_id=tenant_id)) == 1, (
            "the exact diagnostic survives the actual CLI error renderer"
        )
        assert "✓" not in output
    assert "Traceback" not in output and "[private]" not in output and "SELECT 1 / 0" not in output
    if failure == "different_completion":
        assert output.index(
            "Retirement finished. The tenant was not deleted by this step."
        ) < output.index("✗")
    if failure == "unknown":
        assert "rolled back" not in output and "Retirement finished." not in output


def test_tenant_command_does_not_report_completed_receiver_work(reviewed_cli, monkeypatch):
    sm, _ = reviewed_cli
    tenant_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    account_id = uuid.UUID(int=1)
    request_id = uuid.UUID("3732b570-4f02-562a-86b0-cf1b31cef65b")
    application = tenants_mod.tenant_retirement
    outstanding = getattr(application, "outstanding_erasure", None)
    status = []

    async def seed():
        async with sm.begin() as writer:
            row = await make_tenant(writer, id=tenant_id, workspace_id="1")
            await make_account(writer, id=account_id, tenant=row)

    async def finish_before_read(factory, *, workspace):
        async with sm.begin() as writer:
            saved = await erasure_work.get_pending(writer, request_id=request_id)
            assert isinstance(saved, erasure_work.ErasureWorkRow) and saved.op == "preview"
            assert await erasure_work.apply_answer(
                writer,
                work=saved,
                body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
            )
            advanced = await erasure_work.get_pending(writer, request_id=request_id)
            assert isinstance(advanced, erasure_work.ErasureWorkRow) and advanced.op == "erase"
            assert await erasure_work.apply_answer(
                writer,
                work=advanced,
                body=b'{"v":1,"op":"erase","erased":true,"counts":{"records":0}}',
            )
        found = await outstanding(factory, workspace=workspace)
        status.append((workspace, found))
        return found

    asyncio.run(seed())
    monkeypatch.setattr(application, "outstanding_erasure", finish_before_read, raising=False)
    result = CliRunner().invoke(main_mod.app, ["tenants", "retire", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert result.exit_code == 0 and "✓ retired tenant discord:1" in output
    assert status == [("discord:1", False)], "the fresh check observes completed receiver work"
    assert "Connected servers still owe account deletions." not in output


@pytest.mark.parametrize("kind", ["mismatched", "malformed", "valid"])
def test_tenant_status_uses_persisted_identity(reviewed_cli, monkeypatch, kind):
    sm, settings = reviewed_cli
    settings.mcp_identity = McpIdentitySettings()
    external_id = "item one" if kind == "malformed" else "item[red]"
    stored_id = "other" if kind == "mismatched" else external_id
    target_id = derive_tenant_uuid(platform="discord", workspace_id=external_id)
    workspaces = []
    application = tenants_mod.tenant_retirement
    original = getattr(application, "outstanding_erasure", None)

    async def seed():
        async with sm.begin() as writer:
            await make_tenant(writer, id=target_id, workspace_id=stored_id)

    async def observe_status(factory, *, workspace):
        workspaces.append(workspace)
        return await original(factory, workspace=workspace)

    asyncio.run(seed())
    monkeypatch.setattr(application, "outstanding_erasure", observe_status, raising=False)
    result = CliRunner().invoke(
        main_mod.app,
        ["tenants", "delete", "discord", external_id, "--yes"],
        env={"COLUMNS": "45"},
    )
    output = " ".join(result.output.split())
    if kind == "valid":
        assert result.exit_code == 0 and "✓ deleted tenant discord:item[red]" in output
        assert workspaces == ["discord:item[red]"]
    else:
        assert (
            result.exit_code == 1
            and "✗ I couldn't verify this tenant. Nothing was changed." in output
        )
        assert workspaces == []

    async def observe():
        async with sm() as session:
            assert (await get_tenant(session, target_id) is None) is (kind == "valid")

    asyncio.run(observe())


@pytest.mark.parametrize(
    "kind",
    [
        "already_completed",
        "concurrent_completion",
        "generic_completion",
        "identity_completion",
        "fresh",
        "legacy_restored",
        "legacy_rearchive",
    ],
)
def test_retire_success_describes_the_reviewed_generation(reviewed_cli, monkeypatch, kind):
    sm, _ = reviewed_cli
    target_id = derive_tenant_uuid(platform="discord", workspace_id="1")
    retirement = tenants_mod.tenant_retirement
    store = retirement.store
    status_read = erasure_work.has_pending_for_workspace

    async def seed():
        async with sm.begin() as writer:
            await make_tenant(writer, id=target_id, workspace_id="1")
        if kind != "fresh":
            await set_provision_status(sm, tenant_id=target_id, archive=True)
        if kind == "already_completed":
            async with sm.begin() as writer:
                await writer.execute(
                    text("UPDATE tenants SET retired_at = archived_at WHERE id = :id"),
                    {"id": target_id},
                )
        elif kind in ("legacy_restored", "legacy_rearchive"):
            async with sm.begin() as writer:
                await writer.execute(
                    text(
                        "UPDATE tenants SET retired_at = archived_at - interval '1 second', "
                        "archived_at = CASE WHEN :restored THEN NULL ELSE archived_at END WHERE id = :id"
                    ),
                    {"id": target_id, "restored": kind == "legacy_restored"},
                )

    original = tenants_mod._retire_and_clean
    clean = retirement.clean_upstream
    batch = store.purge_batch
    queue = store._queue
    provider_calls = []
    queues = []
    status_reads = []
    winning = []

    async def complete_since_review(*args, **kwargs):
        if kind == "concurrent_completion":
            completed = await retirement.retire_with_result(sm, tenant_id=target_id, doors=())
            assert completed is not None
            winning.append(completed)
        return await original(*args, **kwargs)

    async def record_clean(*args, **kwargs):
        provider_calls.append(kwargs["tenant_id"])
        return await clean(*args, **kwargs)

    async def hold_batch(session, **kwargs):
        table = kwargs["table"]
        if (
            kind in ("generic_completion", "identity_completion")
            and not winning
            and (
                (kind == "generic_completion" and not store.is_identity_table(table))
                or (kind == "identity_completion" and table.name == "accounts")
            )
        ):
            winning.append(None)
            waiting_pid = await session.scalar(text("SELECT pg_backend_pid()"))
            async with sm() as observer:
                assert await observer.scalar(text("SELECT pg_backend_pid()")) != waiting_pid
            completed = await retirement.retire_with_result(sm, tenant_id=target_id, doors=())
            assert completed is not None
            winning[0] = completed
            stopped = await batch(session, **kwargs)
            assert stopped is None, "the later original batch observes the committed completion"
            return stopped
        return await batch(session, **kwargs)

    async def observe_queue(session, tenant_id, work):
        queues.append(tenant_id)
        return await queue(session, tenant_id, work)

    async def observe_status(session, *, workspace):
        status_reads.append(workspace)
        return await status_read(session, workspace=workspace)

    asyncio.run(seed())
    monkeypatch.setattr(tenants_mod, "_retire_and_clean", complete_since_review)
    monkeypatch.setattr(retirement, "clean_upstream", record_clean)
    monkeypatch.setattr(store, "purge_batch", hold_batch)
    monkeypatch.setattr(store, "_queue", observe_queue)
    monkeypatch.setattr(erasure_work, "has_pending_for_workspace", observe_status)
    result = CliRunner().invoke(main_mod.app, ["tenants", "retire", "discord", "1", "--yes"])
    output = " ".join(result.output.split())
    assert result.exit_code == 0
    success = (
        "✓ tenant discord:1 is already retired"
        if kind == "already_completed"
        else "✓ retired tenant discord:1"
    )
    assert output.count(success) == 1 and output.count("✓") == 1
    assert provider_calls == [target_id]
    assert status_reads == ["discord:1"], "one fresh advisory read follows local completion"
    if kind == "already_completed":
        assert queues == [], "an already completed generation is not requeued"
    elif kind == "concurrent_completion":
        assert len(winning) == 1 and queues == [target_id], (
            "the reviewed command does not requeue the winner's retirement"
        )
    elif kind in ("generic_completion", "identity_completion"):
        assert len(winning) == 1 and winning[0] is not None
    else:
        assert queues == [target_id]
