"""Operator routine switches use the existing store rules on real rows."""

from __future__ import annotations

import ast
import json
import uuid
from datetime import UTC, datetime, timedelta
from io import StringIO
from pathlib import Path

import pytest
from daimon.adapters.cli.commands.routines import run_enabled_change, run_private_change
from daimon.adapters.cli.main import app
from daimon.core.errors import StoreError, UserFacingError
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.private_job_words import PRIVATE_PROVIDER_REFUSAL, private_destination_refusal
from daimon.core.routine_move import routine_rollback_document
from daimon.core.stores import agent_backends
from daimon.core.stores.routine_move import pause_for_handback
from daimon.core.stores.routines import PrivateRequester, get_routine, record_result, update_routine
from daimon.core.stores.security_audit import list_events
from daimon.testing.builders import new_routine
from daimon.testing.factories import make_tenant
from rich.console import Console
from typer.testing import CliRunner

from ..harness import build_cli_runtime

OWNER = "123456789012345678"


async def _row(db_session_factory, *, destination_kind="dm", tenant=None, source_routine_id=None):
    async with db_session_factory.begin() as session:
        if tenant is None:
            tenant = await make_tenant(session, platform="discord")
        row = await new_routine(
            session,
            tenant,
            created_by_user_id=OWNER,
            destination_kind=destination_kind,
            source_routine_id=source_routine_id,
            **({"destination_id": "456789012345678901"} if destination_kind == "channel" else {}),
        )
    return tenant, row


async def _switch(
    db_session_factory, row, *, private, apply=True, json_output=False, tenant_id=None, width=200
):
    output = StringIO()
    await run_private_change(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=output, width=width),
        tenant_id=tenant_id or row.tenant_id,
        routine_id=row.id,
        private=private,
        apply=apply,
        json_output=json_output,
    )
    return output.getvalue()


@pytest.mark.parametrize("private", [True, False])
async def test_operator_switches_on_and_off_and_audits_each_change(db_session_factory, private):
    tenant, row = await _row(db_session_factory)
    if not private:
        await _switch(db_session_factory, row, private=True)
    before = row
    async with db_session_factory() as session:
        before = await get_routine(session, row.id, tenant_id=tenant.id)
    assert before is not None
    output = await _switch(db_session_factory, row, private=private)
    assert "Applied" in output
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
        audits = [
            event
            for event in await list_events(session, tenant_id=tenant.id, tool_name="routines")
            if event.operation == "operator_private"
        ]
    assert after is not None and after.private is private
    assert after.created_by_user_id == before.created_by_user_id == OWNER
    assert after.trigger_message == before.trigger_message
    assert after.cron_expr == before.cron_expr
    assert after.destination_kind == before.destination_kind == "dm"
    assert after.destination_id == before.destination_id == OWNER
    assert after.enabled == before.enabled
    assert after.updated_at > before.updated_at
    assert audits[-1].platform_user_id == "operator:testuser"
    assert audits[-1].reason == ("on" if private else "off")
    assert audits[-1].turn_ref == f"routine:{row.id}"
    assert isinstance(audits[-1].occurred_at, datetime)


async def test_private_dry_run_writes_nothing_and_json_reports_preview(db_session_factory):
    tenant, row = await _row(db_session_factory)
    output = await _switch(db_session_factory, row, private=True, apply=False, json_output=True)
    preview = json.loads(output)
    assert preview == {
        "routine": str(row.id),
        "tenant": str(tenant.id),
        "private_before": False,
        "private_after": True,
        "changed": True,
        "applied": False,
    }
    async with db_session_factory() as session:
        after = await get_routine(session, row.id, tenant_id=tenant.id)
        audits = [
            event
            for event in await list_events(session, tenant_id=tenant.id, tool_name="routines")
            if event.operation == "operator_private"
        ]
    assert after is not None and after.model_dump() == row.model_dump()
    assert audits == []


async def test_private_json_is_one_line_at_phone_width(db_session_factory):
    tenant, row = await _row(db_session_factory)
    output = await _switch(
        db_session_factory, row, private=True, apply=False, json_output=True, width=24
    )
    assert len(output.splitlines()) == 1
    assert json.loads(output)["tenant"] == str(tenant.id)


@pytest.mark.parametrize(
    "other_edit",
    [
        {"trigger_message": "different"},
        {"cron_expr": "0 1 * * *"},
        {"agent_id": "other"},
        {"destination_kind": "channel"},
        {"enabled": False},
        {"clear_destination": True},
        {"next_fire_at": datetime(2030, 1, 1, tzinfo=UTC)},
        {"edited_by": "987654321098765432"},
    ],
)
async def test_operator_store_request_changes_only_private(db_session_factory, other_edit):
    tenant, row = await _row(db_session_factory)
    with pytest.raises(StoreError, match="operator can change only private delivery"):
        async with db_session_factory.begin() as session:
            await update_routine(
                session,
                row.id,
                tenant_id=tenant.id,
                private=True,
                private_asking=PrivateRequester("operator", "testuser"),
                **other_edit,
            )
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
        events = await list_events(session, tenant_id=tenant.id, tool_name="routines")
    assert saved is not None and saved.model_dump() == row.model_dump()
    assert not [event for event in events if event.operation == "operator_private"]


async def test_operator_cannot_audit_on_after_a_mixed_edit_demotes_private(db_session_factory):
    tenant, row = await _row(db_session_factory)
    await _switch(db_session_factory, row, private=True)
    with pytest.raises(StoreError, match="operator can change only private delivery"):
        async with db_session_factory.begin() as session:
            await update_routine(
                session,
                row.id,
                tenant_id=tenant.id,
                private=True,
                trigger_message="different",
                edited_by="987654321098765432",
                private_asking=PrivateRequester("operator", "testuser"),
            )
    async with db_session_factory() as session:
        saved = await get_routine(session, row.id, tenant_id=tenant.id)
        events = await list_events(session, tenant_id=tenant.id, tool_name="routines")
    assert saved is not None and saved.private
    assert [
        (event.operation, event.reason) for event in events if event.operation == "operator_private"
    ] == [("operator_private", "on")]


@pytest.mark.parametrize("kind", ["channel", "missing", "foreign"])
async def test_private_refuses_room_and_unselected_jobs(db_session_factory, kind):
    tenant, row = await _row(
        db_session_factory, destination_kind="channel" if kind == "channel" else "dm"
    )
    selected = tenant.id
    if kind == "foreign":
        async with db_session_factory.begin() as session:
            selected = (await make_tenant(session, platform="discord", workspace_id="other")).id
    if kind == "missing":
        row = row.model_copy(update={"id": uuid.uuid4()})
    with pytest.raises(
        UserFacingError,
        match=(
            "A private job reports to your private chat"
            if kind == "channel"
            else "routine does not exist in the selected team"
        ),
    ) as refused:
        await _switch(db_session_factory, row, private=True, tenant_id=selected)
    if kind == "channel":
        assert str(refused.value) == private_destination_refusal(row.destination_id)


async def test_private_refuses_agent_on_another_provider(db_session_factory):
    tenant, row = await _row(db_session_factory)
    async with db_session_factory.begin() as session:
        await agent_backends.put_revision(
            session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=row.agent_id),
            local=1,
            backend="openai",
            model="gpt-5.5",
            profile="openai.persistent_workspace",
            digest="openai",
            previous_local=None,
            agent_name=row.agent_name,
            preview_digest="openai",
        )
    with pytest.raises(UserFacingError, match="A private job needs an agent on Claude") as refused:
        await _switch(db_session_factory, row, private=True)
    assert str(refused.value) == PRIVATE_PROVIDER_REFUSAL


async def test_operator_and_owner_store_edits_change_the_same_fields(db_session_factory):
    tenant, operator_row = await _row(db_session_factory)
    _, owner_row = await _row(db_session_factory, tenant=tenant)
    async with db_session_factory.begin() as session:
        for row in (operator_row, owner_row):
            await record_result(
                session, row.id, tail="prior output", error=None, delivery="pending"
            )
        for row in (operator_row, owner_row):
            saved = await get_routine(session, row.id, tenant_id=tenant.id)
            assert saved is not None and saved.last_result_tail == "prior output"
    await _switch(db_session_factory, operator_row, private=True)
    async with db_session_factory.begin() as session:
        changed = await update_routine(
            session,
            owner_row.id,
            tenant_id=tenant.id,
            private=True,
            private_asking=PrivateRequester("owner", OWNER, attended_owner=True),
        )
    assert changed is not None
    async with db_session_factory() as session:
        operator_changed = await get_routine(session, operator_row.id, tenant_id=tenant.id)
    assert operator_changed is not None
    assert operator_changed.last_result_tail is None
    assert operator_changed.delivery_status == "skipped"
    assert operator_changed.delivery_note == "private_revision_changed"
    excluded = {"id", "created_at", "updated_at", "next_fire_at", "last_finished_at"}
    assert operator_changed.model_dump(exclude=excluded) == changed.model_dump(exclude=excluded)


async def test_enable_disable_use_the_web_store_switch_and_preview(db_session_factory):
    tenant, row = await _row(db_session_factory)
    rt = build_cli_runtime(db_session_factory)
    output = StringIO()
    for enabled in (False, True):
        await run_enabled_change(
            rt=rt,
            console=Console(file=output),
            tenant_id=tenant.id,
            routine_id=row.id,
            enabled=enabled,
            apply=False,
        )
        async with db_session_factory() as session:
            current = await get_routine(session, row.id, tenant_id=tenant.id)
        assert current is not None and current.enabled is (not enabled)
        await run_enabled_change(
            rt=rt,
            console=Console(file=output),
            tenant_id=tenant.id,
            routine_id=row.id,
            enabled=enabled,
            apply=True,
        )
        async with db_session_factory() as session:
            current = await get_routine(session, row.id, tenant_id=tenant.id)
        assert current is not None and current.enabled is enabled
        if not enabled:
            assert current.next_fire_at is None
        else:
            assert current.next_fire_at is not None
    assert "Dry run: nothing written." in output.getvalue()


async def test_disable_clears_an_existing_handback_before_rollback(db_session_factory):
    source_id = uuid.uuid4()
    tenant, row = await _row(db_session_factory, source_routine_id=source_id)
    now = datetime.now(UTC)
    async with db_session_factory.begin() as session:
        await pause_for_handback(
            session, tenant_id=tenant.id, source_routine_ids=[source_id], now=now, apply=True
        )
    async with db_session_factory() as session:
        paused = await get_routine(session, row.id, tenant_id=tenant.id)
    assert paused is not None and not paused.enabled and paused.handback_enabled
    assert routine_rollback_document([paused], exported_at=now)["routines"][0]["enabled"]
    await run_enabled_change(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=StringIO()),
        tenant_id=tenant.id,
        routine_id=row.id,
        enabled=False,
        apply=True,
    )
    async with db_session_factory() as session:
        disabled = await get_routine(session, row.id, tenant_id=tenant.id)
    assert disabled is not None and disabled.handback_paused_at is None
    assert (
        routine_rollback_document([disabled], exported_at=now + timedelta(seconds=1))["routines"][
            0
        ]["enabled"]
        is False
    )


async def test_enable_clears_an_existing_handback_before_rollback(db_session_factory):
    source_id = uuid.uuid4()
    tenant, row = await _row(db_session_factory, source_routine_id=source_id)
    now = datetime.now(UTC)
    async with db_session_factory.begin() as session:
        await pause_for_handback(
            session, tenant_id=tenant.id, source_routine_ids=[source_id], now=now, apply=True
        )
    await run_enabled_change(
        rt=build_cli_runtime(db_session_factory),
        console=Console(file=StringIO()),
        tenant_id=tenant.id,
        routine_id=row.id,
        enabled=True,
        apply=True,
    )
    async with db_session_factory() as session:
        enabled = await get_routine(session, row.id, tenant_id=tenant.id)
    assert enabled is not None and enabled.enabled and enabled.handback_paused_at is None
    assert (
        routine_rollback_document([enabled], exported_at=now + timedelta(seconds=1))["routines"][0][
            "enabled"
        ]
        is True
    )


async def test_enable_an_already_enabled_job_uses_the_web_refusal(db_session_factory):
    tenant, row = await _row(db_session_factory)
    with pytest.raises(UserFacingError, match="already on"):
        await run_enabled_change(
            rt=build_cli_runtime(db_session_factory),
            console=Console(file=StringIO()),
            tenant_id=tenant.id,
            routine_id=row.id,
            enabled=True,
            apply=True,
        )


def test_private_cli_requires_one_direction_and_exposes_job_switches():
    runner = CliRunner()
    for command in ("private", "enable", "disable"):
        result = runner.invoke(app, ["routines", command, "--help"])
        assert result.exit_code == 0
        assert "--routine" in result.output and "--apply" in result.output
    result = runner.invoke(
        app, ["routines", "private", "--tenant", str(uuid.uuid4()), "--routine", str(uuid.uuid4())]
    )
    assert result.exit_code != 0
    assert "Choose exactly one" in result.output


def test_private_switch_has_one_store_write_site():
    source = Path(__file__).parents[4] / "core" / "daimon" / "core" / "stores" / "routines.py"
    tree = ast.parse(source.read_text())
    writes = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if (
                    isinstance(target, ast.Subscript)
                    and isinstance(target.slice, ast.Constant)
                    and target.slice.value == "private"
                    and isinstance(node.value, ast.Name)
                    and node.value.id == "private"
                ):
                    writes.append(node.lineno)
    assert len(writes) == 1
    assert any(
        isinstance(node, ast.AsyncFunctionDef)
        and node.name == "update_routine"
        and node.lineno < writes[0] < node.end_lineno
        for node in tree.body
    )
