"""Routine behavior edits adopt their authenticated author atomically.

The one exception is the operator's prompt replacement (`operator_reword_routine`),
which keeps the owner and is reached only from the CLI.
"""

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from daimon.core._models import Routine
from daimon.core.errors import StoreError
from daimon.core.stores import routines
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.security_audit import list_events
from daimon.testing.factories import make_tenant
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

_PACKAGES = Path(__file__).resolve().parents[3]


@pytest.mark.parametrize(
    "change",
    [
        {"trigger_message": "new task"},
        {"agent_id": "new-agent"},
        {"agent_name": "new-name"},
        {"destination_kind": "channel", "destination_id": "other", "channel_id": "other"},
        {"clear_destination": True},
    ],
)
async def test_behavior_edit_transfers_authority_and_audits(
    db_session: AsyncSession, change: dict[str, object]
) -> None:
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="old task",
        destination_kind="channel",
        destination_id="channel",
        channel_id="channel",
    )
    updated = await routines.update_routine(
        db_session,
        row.id,
        tenant_id=tenant.id,
        edited_by="delegate",
        expected_updated_at=row.updated_at,
        **change,
    )
    assert updated is not None and updated.created_by_user_id == "delegate"
    audit = await list_events(db_session, tenant_id=tenant.id, tool_name="routines")
    assert len(audit) == 1
    assert audit[0].operation == "transfer_authority"
    assert audit[0].platform_user_id == "delegate"
    assert audit[0].admin_subject_id == "owner"
    assert audit[0].turn_ref == f"routine:{row.id}"
    assert audit[0].occurred_at.tzinfo is not None
    with pytest.raises(StoreError, match="changed while"):
        await routines.update_routine(
            db_session,
            row.id,
            tenant_id=tenant.id,
            edited_by="owner",
            expected_updated_at=row.updated_at,
            trigger_message="stale attempt",
        )
    assert len(await list_events(db_session, tenant_id=tenant.id, tool_name="routines")) == 1


async def test_missing_editor_fails_closed_and_pause_resume_never_transfer(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="old task",
    )
    with pytest.raises(StoreError, match="platform user id"):
        await routines.update_routine(
            db_session, row.id, tenant_id=tenant.id, trigger_message="bad"
        )
    paused = await routines.pause_routine(db_session, row.id, tenant_id=tenant.id)
    assert paused is not None and paused.created_by_user_id == "owner"
    resumed = await routines.resume_routine(
        db_session, row.id, tenant_id=tenant.id, now=datetime.now(UTC)
    )
    assert resumed is not None and resumed.created_by_user_id == "owner"
    assert not await list_events(db_session, tenant_id=tenant.id, tool_name="routines")


async def test_private_transfer_redirects_to_editor_and_erases_prior_output(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="111111111111111111",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="old task",
        destination_kind="dm",
        destination_id="111111111111111111",
        source_provenance_known=True,
    )
    await routines.record_result(
        db_session,
        row.id,
        tail="private result",
        error="private error",
        delivery="pending",
        delivery_payload="private delivery",
    )
    before = await routines.get_routine(db_session, row.id, tenant_id=tenant.id)
    assert before is not None and before.last_result_tail == "private result"
    changed = await routines.update_routine(
        db_session,
        row.id,
        tenant_id=tenant.id,
        edited_by="222222222222222222",
        trigger_message="new task",
    )
    assert changed is not None
    assert changed.created_by_user_id == changed.destination_id == "222222222222222222"
    assert changed.last_result_tail is None and changed.delivery_payload is None
    assert changed.delivery_lease_owner is None


async def test_resume_after_a_lapsed_role_pause_clears_the_pause_error(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="task",
    )
    assert await routines.pause_for_lapsed_role(db_session, row, error="owner_lacks_agent_role")
    resumed = await routines.resume_routine(
        db_session, row.id, tenant_id=tenant.id, now=datetime.now(UTC)
    )
    assert resumed is not None and resumed.enabled
    assert resumed.last_error is None


async def _fired_routine(db_session: AsyncSession, *, fired_at: datetime):
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="task",
    )
    await db_session.execute(
        update(Routine).where(Routine.id == row.id).values(last_fired_at=fired_at)
    )
    claimed = await routines.get_routine(db_session, row.id, tenant_id=tenant.id)
    assert claimed is not None
    return tenant, claimed


async def test_a_role_pause_finishes_the_fire_it_was_claimed_for(db_session: AsyncSession) -> None:
    fired = datetime(2026, 1, 1, 9, tzinfo=UTC)
    tenant, claimed = await _fired_routine(db_session, fired_at=fired)
    assert await routines.pause_for_lapsed_role(db_session, claimed, error="owner_lacks_agent_role")
    after = await routines.get_routine(db_session, claimed.id, tenant_id=tenant.id)
    assert after is not None and not after.enabled
    assert after.last_finished_at is not None and after.last_finished_claim_at == fired


async def test_a_lost_pause_fence_still_finishes_the_fire(db_session: AsyncSession) -> None:
    fired = datetime(2026, 1, 1, 9, tzinfo=UTC)
    tenant, claimed = await _fired_routine(db_session, fired_at=fired)
    await routines.update_routine(
        db_session, claimed.id, tenant_id=tenant.id, edited_by="owner", trigger_message="edited"
    )
    assert not await routines.pause_for_lapsed_role(db_session, claimed, error="again")
    after = await routines.get_routine(db_session, claimed.id, tenant_id=tenant.id)
    assert after is not None and after.enabled
    assert after.last_finished_claim_at == fired


async def test_resume_keeps_an_error_that_is_not_the_role_pause(db_session: AsyncSession) -> None:
    tenant, row = await _fired_routine(db_session, fired_at=datetime(2026, 1, 1, tzinfo=UTC))
    await db_session.execute(
        update(Routine).where(Routine.id == row.id).values(enabled=False, last_error="boom")
    )
    resumed = await routines.resume_routine(
        db_session, row.id, tenant_id=tenant.id, now=datetime.now(UTC)
    )
    assert resumed is not None and resumed.enabled and resumed.last_error == "boom"


async def _channel_routine(db_session: AsyncSession, workspace_id: str = "guild-1") -> RoutineRow:
    tenant = await make_tenant(db_session, workspace_id=workspace_id)
    return await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="owner",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="old task, with read_messages",
        next_fire_at=datetime(2026, 12, 3, 9, tzinfo=UTC),
        destination_kind="channel",
        destination_id="channel",
        channel_id="channel",
    )


async def _reword(db_session: AsyncSession, row: RoutineRow, **change: Any) -> RoutineRow:
    """Reword `row` as previewed; `change` overrides one argument."""
    args: dict[str, Any] = {
        "tenant_id": row.tenant_id,
        "trigger_message": "new task, with read_channel",
        "expected_sha256": routines.prompt_sha256(row.trigger_message),
        "expected_updated_at": row.updated_at,
        "operator": "ops",
        "reason": "old Discord tool",
        **change,
    }
    return await routines.operator_reword_routine(db_session, row.id, **args)


async def test_operator_reword_changes_only_the_prompt_and_audits_hashes(
    db_session: AsyncSession,
) -> None:
    row = await _channel_routine(db_session)
    changed = await _reword(db_session, row)
    kept = {"trigger_message", "updated_at"}
    assert changed.model_dump(exclude=kept) == row.model_dump(exclude=kept), (
        "owner, destination, enabled, next_fire_at, cron and delivery all stay"
    )
    assert changed.trigger_message == "new task, with read_channel"
    assert changed.updated_at > row.updated_at
    [event] = await list_events(db_session, tenant_id=row.tenant_id, tool_name="routines")
    assert (event.operation, event.outcome) == ("operator_reword", "allowed")
    assert (event.platform_user_id, event.admin_subject_id) == ("operator:ops", "owner")
    assert event.turn_ref == f"routine:{row.id}"
    before = routines.prompt_sha256(row.trigger_message)[:12]
    after = routines.prompt_sha256(changed.trigger_message)[:12]
    assert event.reason == f"old Discord tool [before={before} after={after}]"
    stored = " ".join(str(value) for value in event.model_dump().values())
    assert "task" not in stored and "read_" not in stored, "no prompt text in the audit row"


async def test_operator_reword_refusals_change_nothing(db_session: AsyncSession) -> None:
    row = await _channel_routine(db_session)
    other = await make_tenant(db_session, workspace_id="guild-2")
    refusals: list[tuple[dict[str, Any], str]] = [
        ({"expected_sha256": "0" * 64}, "SHA-256"),
        ({"expected_updated_at": row.updated_at - timedelta(microseconds=1)}, "changed after"),
        ({"trigger_message": row.trigger_message}, "is the current one"),
        ({"trigger_message": " \n"}, "empty"),
        ({"reason": " "}, "reason"),
        ({"tenant_id": other.id}, "daimon workflows"),
    ]
    for change, match in refusals:
        with pytest.raises(StoreError, match=match):
            await _reword(db_session, row, **change)
    assert await routines.get_routine(db_session, row.id, tenant_id=row.tenant_id) == row
    assert not await list_events(db_session, tenant_id=row.tenant_id, tool_name="routines")


async def test_operator_reword_binds_the_previewed_owner_and_destination(
    db_session: AsyncSession,
) -> None:
    """Another member's destination change keeps the text but refuses the previewed reword."""
    previewed = await _channel_routine(db_session)
    moved = await routines.update_routine(
        db_session, previewed.id, tenant_id=previewed.tenant_id, edited_by="delegate",
        destination_kind="channel", destination_id="other", channel_id="other",
    )  # fmt: skip
    assert moved is not None and moved.trigger_message == previewed.trigger_message
    with pytest.raises(StoreError, match="changed after the preview"):
        await _reword(db_session, previewed)
    assert await routines.get_routine(db_session, moved.id, tenant_id=moved.tenant_id) == moved


async def test_operator_reword_waits_for_a_claimed_fire_and_its_delivery(
    db_session: AsyncSession,
) -> None:
    """Refused while a fire or a post is in flight; once both end, the result is kept."""
    tenant, claimed = await _fired_routine(db_session, fired_at=datetime(2026, 1, 1, 9, tzinfo=UTC))

    async def current() -> RoutineRow:
        found = await routines.get_routine(db_session, claimed.id, tenant_id=tenant.id)
        assert found is not None
        return found

    # A claim months old with no finish reads as running or crashed: refused, and the
    # refusal names what clears it instead of telling the operator to wait.
    with pytest.raises(StoreError, match="no recorded finish.*next finished run clears this"):
        await _reword(db_session, claimed)
    # The abandoned claim never finishes. A later run claims its own slot and finishes:
    # that is what clears the refusal.
    await db_session.execute(
        update(Routine)
        .where(Routine.id == claimed.id)
        .values(last_fired_at=datetime(2026, 6, 1, 9, tzinfo=UTC))
    )
    later = await current()
    with pytest.raises(StoreError, match="no recorded finish"):
        await _reword(db_session, later)
    await routines.record_result(
        db_session, later.id, tail="the result", error=None, expected_row=later
    )
    for status in ("pending", "claimed"):
        await db_session.execute(
            update(Routine).where(Routine.id == claimed.id).values(delivery_status=status)
        )
        with pytest.raises(
            StoreError, match="result post is waiting or being posted.*posted or skipped"
        ):
            await _reword(db_session, await current())
    await db_session.execute(
        update(Routine).where(Routine.id == claimed.id).values(delivery_status="delivered")
    )
    changed = await _reword(db_session, await current())
    assert changed.trigger_message == "new task, with read_channel"
    assert (changed.last_result_tail, changed.delivery_status) == ("the result", "delivered")


async def test_operator_reword_keeps_a_dm_owner_and_erases_its_stored_output(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session)
    row = await routines.create_routine(
        db_session,
        tenant_id=tenant.id,
        created_by_user_id="111111111111111111",
        agent_id="agent",
        agent_name="Helper",
        cron_expr="0 9 * * *",
        timezone_="UTC",
        trigger_message="old task",
        destination_kind="dm",
        destination_id="111111111111111111",
        source_provenance_known=True,
    )
    await routines.record_result(db_session, row.id, tail="private result", error=None)
    stored = await routines.get_routine(db_session, row.id, tenant_id=tenant.id)
    assert stored is not None and stored.last_result_tail == "private result"
    changed = await _reword(db_session, stored)
    assert changed.created_by_user_id == changed.destination_id == "111111111111111111"
    assert changed.last_result_tail is None
    assert (changed.delivery_status, changed.delivery_note) == (
        "skipped",
        "private_revision_changed",
    )


@pytest.mark.parametrize(
    "values",
    [
        {"trigger_message": "x", "enabled": True},
        {"trigger_message": "x", "created_by_user_id": "ops"},
        {"trigger_message": "x", "destination_id": "other"},
        {"name": "x"},
    ],
)
async def test_keep_owner_takes_the_prompt_and_nothing_else(
    db_session: AsyncSession, values: dict[str, Any]
) -> None:
    row = await _channel_routine(db_session)
    with pytest.raises(ValueError, match="nothing else"):
        await routines._save_routine_edit(  # pyright: ignore[reportPrivateUsage]
            db_session, row, values, edited_by="operator:ops", keep_owner=True
        )


def _calls(name: str, predicate: Any) -> set[str]:
    """`<path>:<innermost function>` of every call matching `predicate` in packages/, tests
    aside. Only files whose text has `name` can hold one, so only they are parsed."""
    found: set[str] = set()

    class Finder(ast.NodeVisitor):
        def __init__(self, where: str) -> None:
            self.where, self.stack = where, ["<module>"]

        def visit_FunctionDef(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
            self.stack.append(node.name)
            self.generic_visit(node)
            self.stack.pop()

        visit_AsyncFunctionDef = visit_FunctionDef

        def visit_Call(self, node: ast.Call) -> None:
            if predicate(node):
                found.add(f"{self.where}:{self.stack[-1]}")
            self.generic_visit(node)

    for path in _PACKAGES.rglob("*.py"):
        if "tests" not in path.parts and name in (source := path.read_text()):
            Finder(path.relative_to(_PACKAGES).as_posix()).visit(ast.parse(source))
    return found


def test_only_the_operator_cli_rewords_and_only_the_reword_keeps_the_owner() -> None:
    """Regression cover for one path, not isolation: the boundary is the CLI's database."""

    def keeps_owner(call: ast.Call) -> bool:
        return any(
            k.arg == "keep_owner"
            and not (isinstance(k.value, ast.Constant) and k.value.value is False)
            for k in call.keywords
        )

    def rewords(call: ast.Call) -> bool:
        func = call.func
        name = func.id if isinstance(func, ast.Name) else getattr(func, "attr", None)
        return name == "operator_reword_routine"

    assert _calls("keep_owner", keeps_owner) == {
        "core/daimon/core/stores/routines.py:operator_reword_routine"
    }
    assert _calls("operator_reword_routine", rewords) == {
        "adapters/cli/daimon/adapters/cli/commands/cutover/reword.py:_reword_routine",
        "adapters/cli/daimon/adapters/cli/commands/routines.py:run_reword",
    }
