"""DB-backed unit tests for `daimon.core.stores.routines`.

Covers CRUD, `record_result`, `claim_due_fireable`, `advance_stale`. Each
test inlines its `create_routine(...)` call (per `guideline:testing`) so
required-field changes break every site that uses them.
"""

from __future__ import annotations

import re
import uuid
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest
import pytest_asyncio
from daimon.core._models import Routine, Tenant
from daimon.core.channel_backend import agent_native_provider
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import StoreError
from daimon.core.features.deployment import env_features
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.private_job_words import PRIVATE_JOB_REFUSALS
from daimon.core.provider_switch_rules import private_job_provider_allowed, private_job_refusal
from daimon.core.stores.agent_backends import put_revision, revision_view
from daimon.core.stores.domain import AgentBackendRevision, RoutineRow
from daimon.core.stores.routines import (
    advance_stale,
    agent_private_job_refusal,
    claim_due_fireable,
    count_routines_for_principal,
    delete_for_principal,
    delete_routine,
    get_first_routine_for_principal,
    get_routine,
    list_routines_for_tenant,
    mark_due,
    pause_routine,
    private_job_save_refusal,
    record_result,
    release_claimed_slot,
    resume_routine,
    update_routine,
)
from daimon.testing.builders import new_routine
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from mux.profiles import backend_profile
from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs


@pytest_asyncio.fixture
async def tenant_id(db_session: AsyncSession) -> uuid.UUID:
    tenant = await make_tenant(db_session)
    return tenant.id


async def test_create_routine_persists_tenant_id(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    result = await provision_tenant(db_session_factory, platform="discord", workspace_id="g1")
    row = await new_routine(
        db_session,
        result.tenant_id,
        created_by_user_id="u1",
        cron_expr="*/5 * * * *",
        trigger_message="hi",
    )
    assert row.tenant_id == result.tenant_id, "create_routine must persist the supplied tenant_id"

    fetched = await get_routine(db_session, row.id, tenant_id=result.tenant_id)
    assert fetched is not None
    assert fetched.tenant_id == result.tenant_id, "RoutineRow must carry tenant_id on read"


async def test_create_round_trip(db_session: AsyncSession, tenant_id: uuid.UUID) -> None:
    row = await new_routine(
        db_session,
        tenant_id,
        created_by_user_id="u1",
        cron_expr="*/5 * * * *",
        trigger_message="hi",
    )
    assert row.cron_expr == "*/5 * * * *", "cron_expr must be persisted"
    assert row.enabled is True, "default enabled=True"

    fetched = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert fetched is not None, "newly created routine must be fetchable by id"
    assert fetched.id == row.id, "fetched row id must match created row id"


async def test_private_destination_is_checked_at_every_store_save(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    with pytest.raises(StoreError, match="A private job reports to your private chat"):
        await new_routine(
            db_session, tenant, created_by_user_id="123", destination_kind="channel",
            destination_id="room", private=True,
        )  # fmt: skip
    private = await new_routine(
        db_session, tenant, created_by_user_id="123", destination_kind="dm", private=True
    )
    saved = await get_routine(db_session, private.id, tenant_id=tenant.id)
    assert saved is not None and (saved.private, saved.destination_kind, saved.destination_id) == (
        True,
        "dm",
        "123",
    )
    cleared = await update_routine(
        db_session, private.id, tenant_id=tenant.id, clear_destination=True, edited_by="123"
    )
    assert cleared is not None and not cleared.private and cleared.destination_kind is None
    stored = await get_routine(db_session, private.id, tenant_id=tenant.id)
    assert stored is not None and not stored.private and stored.destination_kind is None

    private = await new_routine(
        db_session, tenant, created_by_user_id="123", destination_kind="dm", private=True
    )
    await db_session.execute(
        text("UPDATE routines SET destination_kind = NULL, destination_id = NULL WHERE id = :id"),
        {"id": private.id},
    )
    paused = await update_routine(
        db_session, private.id, tenant_id=tenant.id, edited_by="123", enabled=False
    )
    assert paused is not None and not paused.enabled
    for fields in (
        {"enabled": True},
        {"name": "renamed"},
        {"cron_expr": "0 10 * * *"},
        {"trigger_message": "new prompt"},
    ):
        with pytest.raises(StoreError, match="A private job reports to your private chat"):
            await update_routine(
                db_session, private.id, tenant_id=tenant.id, edited_by="123", **fields
            )
    with pytest.raises(StoreError, match="A private job reports to your private chat"):
        await update_routine(
            db_session, private.id, tenant_id=tenant.id,
            agent_name="another", edited_by="123",
        )  # fmt: skip


async def test_private_job_save_reader_matches_the_inline_provider_check(
    db_session: AsyncSession,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    stored = await new_routine(db_session, tenant, agent_id="agent_plain", agent_name="Plain")
    for agent_id, agent_name, backend in (
        ("agent_first", "Selected", "anthropic"),
        ("agent_cleared", "Selected", None),
        ("agent_openai", "Selected", "openai"),
    ):
        await put_revision(
            db_session,
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            local=1,
            backend=backend,
            digest="0" * 64,
            previous_local=None,
            agent_name=agent_name,
            preview_digest="0" * 64,
        )

    async def inline_answer(row: Routine | RoutineRow) -> bool:
        provider = await agent_native_provider(
            db_session,
            tenant_id=row.tenant_id,
            agent_id=row.agent_id,
            agent_name=row.agent_name,
        )
        return private_job_provider_allowed(provider, None)

    # Current verdict, proposed backend, and proposed verdict. An explicit first-provider
    # or cleared id wins over the same name's OpenAI revision; a stale id falls back to name.
    cases = (
        ("agent_plain", "Plain", True, None, True),
        ("agent_first", "Selected", True, "openai", False),
        ("agent_cleared", "Selected", True, "openai", False),
        ("agent_openai", "Selected", False, "anthropic", True),
        ("agent_stale", "Selected", False, None, True),
    )
    for agent_id, agent_name, before, proposal_backend, after in cases:
        rows: tuple[Routine | RoutineRow, ...] = (
            Routine(tenant_id=tenant.id, agent_id=agent_id, agent_name=agent_name),
            stored.model_copy(update={"agent_id": agent_id, "agent_name": agent_name}),
        )
        proposed = AgentBackendRevision(
            tenant_id=tenant.id,
            agent_id=derive_agent_uuid(tenant_id=tenant.id, ma_agent_id=agent_id),
            local=1 if agent_id in ("agent_plain", "agent_stale") else 2,
            backend=proposal_backend,
            agent_name=agent_name,
            digest="1" * 64,
            previous_local=None if agent_id in ("agent_plain", "agent_stale") else 1,
            preview_digest="1" * 64,
            created_at=datetime.now(UTC),
        )
        for row in rows:
            assert await inline_answer(row) is before
            assert (await private_job_save_refusal(db_session, row) is None) is before
            assert (
                await agent_private_job_refusal(
                    db_session,
                    tenant_id=row.tenant_id,
                    agent_id=row.agent_id,
                    agent_name=row.agent_name,
                )
                is None
            ) is before
            async with revision_view(db_session, proposed):
                assert await inline_answer(row) is after
                assert (await private_job_save_refusal(db_session, row) is None) is after
                assert (
                    await agent_private_job_refusal(
                        db_session,
                        tenant_id=row.tenant_id,
                        agent_id=row.agent_id,
                        agent_name=row.agent_name,
                    )
                    is None
                ) is after


ELSEWHERE, UNCHECKED = "private_job_agent_elsewhere", "private_job_calls_unchecked"
UNSUPPORTED = "private_job_provider_unsupported"
_JOBS, _SIGNED = {"provider_private_jobs": "on"}, {"provider_dm_signing": "on"}


@pytest.mark.parametrize(
    ("backend", "features", "refused"),
    [
        ("anthropic", {}, None),
        ("anthropic", {"host_call_gate": "off"}, None),
        ("gemini", {}, ELSEWHERE),
        ("gemini", _JOBS, None),
        ("gemini", {**_JOBS, "host_call_gate": "off"}, UNCHECKED),
        ("gemini", {"host_call_gate": "off"}, ELSEWHERE),
        ("gemini", _SIGNED, ELSEWHERE),
        ("gemini", {**_SIGNED, **_JOBS}, None),
        ("openai", _SIGNED, ELSEWHERE),
        ("openai", {**_SIGNED, **_JOBS}, UNSUPPORTED),
        ("selfhosted", {**_SIGNED, **_JOBS}, UNSUPPORTED),
    ],
)
async def test_a_private_job_is_saved_where_its_fire_would_run(
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
    backend: Any,
    features: dict[str, str],
    refused: str | None,
) -> None:
    """Saving it, the check before the agent is switched there, and the fire give one reason."""
    for key, value in features.items():
        monkeypatch.setenv(f"DAIMON_FEATURES__{key.upper()}", value)
    env_features.cache_clear()  # a process reads its env once
    request.addfinalizer(env_features.cache_clear)
    tenant = await make_tenant(db_session, platform="discord")
    agent_id = derive_agent_uuid(tenant_id=tenant.id, ma_agent_id="agent_selected")
    row = Routine(
        tenant_id=tenant.id, agent_id="agent_selected", agent_name="Selected",
        destination_kind="dm", destination_id="123", created_by_user_id="123",
    )  # fmt: skip
    switched = AgentBackendRevision(
        tenant_id=tenant.id, agent_id=agent_id, local=1, backend=backend, agent_name="Selected",
        digest="0" * 64, previous_local=None, preview_digest="0" * 64, created_at=datetime.now(UTC),
    )  # fmt: skip
    async with revision_view(db_session, switched):
        assert await private_job_save_refusal(db_session, row) == refused, "before the switch"
    await put_revision(
        db_session, tenant_id=tenant.id, local=1, backend=backend, agent_name="Selected",
        agent_id=agent_id, digest="0" * 64, previous_local=None, preview_digest="0" * 64,
    )  # fmt: skip
    words = None if refused is None else re.escape(PRIVATE_JOB_REFUSALS[refused])
    with nullcontext() if words is None else pytest.raises(StoreError, match=f"^{words}$"):
        await new_routine(
            db_session, tenant, created_by_user_id="123", destination_kind="dm",
            destination_id="123", agent_id="agent_selected", agent_name="Selected", private=True,
        )  # fmt: skip
    settings = bare_settings().model_copy(update={"features": features})
    profile = backend_profile(backend)
    assert private_job_refusal(backend, settings, profile=profile) == refused, "at the fire"


@pytest.mark.parametrize("platform", ["slack", "teams"])
async def test_store_refuses_private_job_on_app_without_private_delivery(
    db_session: AsyncSession, platform: str
) -> None:
    tenant = await make_tenant(db_session, platform=platform)
    with pytest.raises(StoreError, match="This chat app cannot deliver a private job"):
        await new_routine(
            db_session, tenant, created_by_user_id="123", destination_kind="dm", private=True
        )


async def test_archived_tenant_routine_is_not_claimed(db_session: AsyncSession) -> None:
    now = datetime(2026, 10, 9, 12, tzinfo=UTC)
    tenant = await make_tenant(db_session)
    archived = await new_routine(
        db_session, tenant, created_by_user_id="u1", next_fire_at=now - timedelta(minutes=1)
    )
    await db_session.execute(update(Tenant).where(Tenant.id == tenant.id).values(archived_at=now))
    live_tenant = await make_tenant(db_session, workspace_id="live-routine-claim")
    live = await new_routine(db_session, live_tenant, created_by_user_id="u2", next_fire_at=now)
    claimed = await claim_due_fireable(db_session, now=now, limit=1)
    assert [row.id for row in claimed] == [live.id], (
        "archived rows must not consume the claim limit"
    )
    saved = await get_routine(db_session, archived.id, tenant_id=tenant.id)
    assert saved is not None and saved.next_fire_at == now - timedelta(minutes=1)
    assert saved.last_fired_at is None, "archived rows stay due for a possible restore"


async def test_list_for_tenant_filters(db_session: AsyncSession) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    await new_routine(db_session, tenant_a, trigger_message="m1")
    await new_routine(db_session, tenant_b, trigger_message="m2")

    tenant_a_rows = await list_routines_for_tenant(db_session, tenant_id=tenant_a.id)
    assert len(tenant_a_rows) == 1, "list must return only tenant_a's routines"
    assert tenant_a_rows[0].trigger_message == "m1", "must return the correct routine"


async def test_update_modifies_fields(db_session: AsyncSession, tenant_id: uuid.UUID) -> None:
    row = await new_routine(db_session, tenant_id, trigger_message="orig")
    updated = await update_routine(
        db_session,
        row.id,
        tenant_id=tenant_id,
        cron_expr="0 9 * * *",
        timezone_="Asia/Tokyo",
        trigger_message="changed",
        edited_by="editor",
        enabled=False,
    )
    assert updated is not None, "update must return the new row"
    assert updated.cron_expr == "0 9 * * *", "cron_expr must be updated"
    assert updated.timezone == "Asia/Tokyo", "timezone must be updated"
    assert updated.trigger_message == "changed", "trigger_message must be updated"
    assert updated.enabled is False, "enabled must be updated to False"


@pytest.mark.parametrize(
    ("change", "new_owner"),
    [
        ({"trigger_message": "new words"}, True),
        ({"agent_id": "another-agent"}, True),
        ({"destination_kind": "channel", "destination_id": "456", "channel_id": "456"}, True),
        ({"destination_kind": "channel", "destination_id": "456", "channel_id": "456"}, False),
    ],
    ids=["prompt-owner", "agent-owner", "delivery-owner", "dm-recipient"],
)
async def test_a_writer_reclassifies_a_private_job_when_its_owner_or_dm_recipient_changes(
    db_session: AsyncSession, change: dict[str, object], new_owner: bool
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="123",
        destination_kind="dm",
        destination_id="123",
        source_provenance_known=True,
    )
    # A newer server can save this before an older writer takes the edit.
    await db_session.execute(
        text("UPDATE routines SET private = true WHERE id = :id"), {"id": row.id}
    )
    db_session.expire_all()

    saved = await update_routine(
        db_session,
        row.id,
        tenant_id=tenant.id,
        edited_by="456" if new_owner else "123",
        **change,
    )
    assert saved is not None
    assert saved.private is False
    assert saved.created_by_user_id == ("456" if new_owner else "123")
    assert saved.became_shared_because_owner_changed is new_owner
    stored = await get_routine(db_session, row.id, tenant_id=tenant.id)
    assert stored is not None and stored.private is False


async def test_same_owner_edit_keeps_a_private_job_private(db_session: AsyncSession) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    row = await new_routine(
        db_session,
        tenant,
        created_by_user_id="123",
        destination_kind="dm",
        destination_id="123",
        source_provenance_known=True,
    )
    await db_session.execute(
        text("UPDATE routines SET private = true WHERE id = :id"), {"id": row.id}
    )
    db_session.expire_all()

    saved = await update_routine(
        db_session, row.id, tenant_id=tenant.id, edited_by="123", trigger_message="new words"
    )
    assert saved is not None and saved.private is True
    assert saved.became_shared_because_owner_changed is False


async def test_update_agent_id_and_next_fire_at(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    row = await new_routine(db_session, tenant_id, trigger_message="orig")
    new_fire_at = datetime(2026, 6, 1, 0, 0, tzinfo=UTC)
    updated = await update_routine(
        db_session,
        row.id,
        tenant_id=tenant_id,
        agent_id="agent_b",
        edited_by="editor",
        next_fire_at=new_fire_at,
    )
    assert updated is not None, "update must return the new row"
    assert updated.agent_id == "agent_b", "agent_id must be updated to agent_b"
    assert updated.next_fire_at == new_fire_at, (
        "next_fire_at must be updated to the supplied datetime"
    )
    assert updated.cron_expr == row.cron_expr, "cron_expr must remain unchanged"
    assert updated.trigger_message == row.trigger_message, "trigger_message must remain unchanged"


async def test_update_with_no_kwargs_returns_unchanged_row(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    row = await new_routine(db_session, tenant_id, trigger_message="orig")
    returned = await update_routine(
        db_session, row.id, edited_by=row.created_by_user_id, tenant_id=tenant_id
    )
    assert returned is not None, "update with no kwargs must return the existing row"
    assert returned.id == row.id, "returned row must be the same row"
    assert returned.agent_id == "agent_a", "agent_id must remain unchanged"
    assert returned.cron_expr == "* * * * *", "cron_expr must remain unchanged"


async def test_delete_removes_row(db_session: AsyncSession, tenant_id: uuid.UUID) -> None:
    row = await new_routine(db_session, tenant_id, trigger_message="m")
    deleted = await delete_routine(db_session, row.id, tenant_id=tenant_id)
    assert deleted is True, "delete returns True when a row was removed"

    missing = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert missing is None, "deleted routine should not be fetchable"

    deleted_again = await delete_routine(db_session, row.id, tenant_id=tenant_id)
    assert deleted_again is False, "delete on a missing id returns False, not an exception"


async def test_record_result_clears_last_error_on_success(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    row = await new_routine(db_session, tenant_id, trigger_message="m")
    # First, set an error.
    await record_result(db_session, row.id, tail=None, error="boom")
    err_row = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert err_row is not None
    assert err_row.last_error == "boom", "record_result with error= sets last_error"

    # Then a success: error=None should NULL last_error and set tail.
    await record_result(db_session, row.id, tail="all good", error=None)
    ok_row = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert ok_row is not None
    assert ok_row.last_error is None, "record_result with error=None must clear last_error"
    assert ok_row.last_result_tail == "all good", "tail must be persisted"


async def test_a_pending_result_stores_its_fires_hold_and_a_newer_one_replaces_it(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    row = await new_routine(
        db_session, tenant_id, trigger_message="m", destination_kind="channel", destination_id="c1"
    )
    held = {"held": True, "channel_id": "c1", "client": False, "relay": False}
    await record_result(
        db_session, row.id, tail="a", error=None, delivery="pending", delivery_hold=held
    )
    stored = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert stored is not None and stored.delivery_hold == held

    # The unheld case is stored explicitly, and replaces the earlier fire's hold.
    await record_result(
        db_session,
        row.id,
        tail="b",
        error=None,
        delivery="pending",
        delivery_hold={"held": False},
    )
    stored = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert stored is not None and stored.delivery_hold == {"held": False}

    # A write that names no hold is a legacy value (SQL NULL), never an earlier fire's hold.
    await record_result(db_session, row.id, tail="c", error=None, delivery="pending")
    stored = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert stored is not None and stored.delivery_hold is None

    # A write with no delivery leaves the outbox, hold included, as it was.
    await record_result(
        db_session, row.id, tail="d", error=None, delivery="pending", delivery_hold=held
    )
    await record_result(db_session, row.id, tail="e", error=None)
    stored = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert stored is not None and stored.delivery_hold == held


@pytest.mark.parametrize(
    "change", ["run_now", "edited", "paused", "returned", "replaced", "future", "null", "bad_zone"]
)
async def test_success_only_advances_elapsed_slots_for_its_current_claim(
    db_session: AsyncSession, tenant_id: uuid.UUID, change: str
) -> None:
    now = datetime(2026, 5, 8, 12, 0, tzinfo=UTC)
    finish = now + timedelta(minutes=2)
    row = await new_routine(
        db_session, tenant_id, next_fire_at=now, destination_kind="channel", destination_id="c1"
    )
    [claimed] = await claim_due_fireable(db_session, now=now)
    assert claimed.next_fire_at is None
    if change == "run_now":
        await mark_due(db_session, row.id, tenant_id=tenant_id, now=now + timedelta(seconds=10))
    elif change == "edited":
        await update_routine(
            db_session, row.id, tenant_id=tenant_id, cron_expr="0 9 * * *", next_fire_at=finish
        )
    elif change == "paused":
        await pause_routine(db_session, row.id, tenant_id=tenant_id)
    elif change == "returned":
        assert await release_claimed_slot(db_session, claimed)
    elif change == "replaced":
        await claim_due_fireable(db_session, now=now + timedelta(minutes=1))
    elif change == "future":
        finish = now + timedelta(seconds=59)
    elif change in {"null", "bad_zone"}:
        values = {"next_fire_at": None} if change == "null" else {"timezone": "missing/zone"}
        await db_session.execute(update(Routine).where(Routine.id == row.id).values(**values))

    before = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert before is not None
    with capture_logs() as logs:
        first_problem = await record_result(
            db_session,
            row.id,
            tail="ready",
            error=None,
            problem="missing_input",
            delivery="pending",
            expected_row=claimed,
            finished_at=finish,
        )
    saved = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert saved is not None
    assert saved.updated_at == before.updated_at
    assert saved.cron_expr == before.cron_expr
    assert saved.enabled is before.enabled
    accepted = change in {"run_now", "future", "null", "bad_zone"}
    assert first_problem is accepted
    if accepted:
        assert saved.last_result_tail == "ready"
        assert saved.delivery_status == "pending"
        assert saved.last_problem == "missing_input"
        problem_claim = await db_session.scalar(
            select(Routine.last_problem_claim_at).where(Routine.id == row.id)
        )
        assert problem_claim == now
        assert saved.last_finished_at == finish
        assert saved.last_finished_claim_at == now
    else:
        assert saved.last_result_tail is None
        assert saved.delivery_status is None
        assert saved.last_problem is None
        expected_completion = now if change in {"edited", "paused"} else None
        assert saved.last_finished_claim_at == expected_completion
    if change == "run_now":
        assert saved.next_fire_at == finish + timedelta(minutes=1)
        assert saved.last_skipped_from == now + timedelta(seconds=10)
        assert saved.last_skipped_until == finish
        assert saved.last_skip_reason == "in_flight"
    else:
        assert saved.next_fire_at == before.next_fire_at
        assert saved.last_skipped_from is None
    assert [entry["event"] for entry in logs] == {
        "bad_zone": ["scheduler.completion_schedule_failed"],
        "run_now": ["scheduler.slots_skipped"],
    }.get(change, [])


async def test_routine_persists_across_session_reopen(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    """Commit + close session + new session reading from same connection sees the row.

    Per the plan's note: schema-per-test fixture binds the session to a single
    connection; we simulate a "new session" by closing this one and opening a
    fresh AsyncSession bound to the same connection. Proves persistence past
    session lifecycle.
    """
    row = await new_routine(db_session, tenant_id, trigger_message="durable")
    await db_session.commit()
    bind = db_session.bind
    await db_session.close()

    new_session = AsyncSession(bind=bind, expire_on_commit=False)
    try:
        fetched = await get_routine(new_session, row.id, tenant_id=tenant_id)
        assert fetched is not None, "row must survive session.close + reopen"
        assert fetched.trigger_message == "durable", "trigger_message must be preserved"
    finally:
        await new_session.close()


async def test_claim_due_fireable_picks_routine_in_window(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    now = datetime(2026, 5, 8, 11, 59, 59, 500_000, tzinfo=UTC)
    due = datetime(2026, 5, 8, 11, 59, tzinfo=UTC)
    row = await new_routine(db_session, tenant_id, trigger_message="m", next_fire_at=due)
    claimed = await claim_due_fireable(db_session, now=now, max_age=timedelta(minutes=15), limit=20)
    assert len(claimed) == 1, "routine due within window must be claimed"
    assert claimed[0].id == row.id, "claimed routine id must match"

    # After claim, step 2 must have recomputed next_fire_at to a future slot.
    after_claim = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert after_claim is not None
    assert after_claim.next_fire_at == datetime(2026, 5, 8, 12, tzinfo=UTC)
    assert after_claim.last_fired_at == now, "claim must stamp last_fired_at"
    assert claimed[0].last_fired_slot == due
    assert after_claim.last_fired_slot == due


@pytest.mark.fresh_schema
async def test_claim_limit_holds_when_postgres_expects_one_routine(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    now = datetime(2026, 5, 8, 12, tzinfo=UTC)
    first = await new_routine(db_session, tenant_id, next_fire_at=now - timedelta(minutes=1))
    # With one row in the statistics, Postgres can rescan the locking SELECT
    # for each row of the UPDATE. The first update must not free a place for the second.
    await db_session.execute(text("ANALYZE routines, tenants"))
    second = await new_routine(db_session, tenant_id, next_fire_at=now)

    claimed = await claim_due_fireable(db_session, now=now, limit=1)
    assert [row.id for row in claimed] == [first.id]
    assert await get_routine(db_session, second.id, tenant_id=tenant_id) == second


@pytest.mark.parametrize(
    "change",
    [
        "none",
        "run_now",
        "schedule_edited",
        "next_run_edited",
        "paused",
        "paused_and_resumed",
        "deleted",
    ],
)
async def test_a_slot_given_back_never_undoes_a_change_made_since_its_claim(
    db_session: AsyncSession, tenant_id: uuid.UUID, change: str
) -> None:
    """A run stopped before its agent got anything gives its slot back, unless the routine
    was changed while the run waited: that change wins and a paused routine stays paused."""
    now = datetime(2026, 5, 8, 12, 0, 0, tzinfo=UTC)
    slot = now - timedelta(minutes=1)
    row = await new_routine(db_session, tenant_id, trigger_message="m", next_fire_at=slot)
    [claimed] = await claim_due_fireable(db_session, now=now, limit=1)
    if change == "run_now":
        await mark_due(db_session, row.id, tenant_id=tenant_id, now=now)
    elif change == "schedule_edited":
        await update_routine(db_session, row.id, tenant_id=tenant_id, cron_expr="0 9 * * 1")
    elif change == "next_run_edited":
        await update_routine(
            db_session, row.id, tenant_id=tenant_id, next_fire_at=now + timedelta(days=1)
        )
    elif change.startswith("paused"):
        await pause_routine(db_session, row.id, tenant_id=tenant_id)
        if change == "paused_and_resumed":
            await resume_routine(db_session, row.id, tenant_id=tenant_id, now=now)
    elif change == "deleted":
        await delete_routine(db_session, row.id, tenant_id=tenant_id)
    before = await get_routine(db_session, row.id, tenant_id=tenant_id)

    restored = await release_claimed_slot(db_session, claimed)

    after = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert restored is (change in ("none", "run_now")), "only an unchanged routine runs again"
    if restored:
        assert after is not None and after.next_fire_at == slot
    else:
        assert after == before, "the change made while the run waited stands"


async def test_claim_excludes_too_old_or_future(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    now = datetime(2026, 5, 8, 12, 0, 0, tzinfo=UTC)
    await new_routine(
        db_session, tenant_id, trigger_message="too-old", next_fire_at=now - timedelta(minutes=30)
    )
    await new_routine(
        db_session, tenant_id, trigger_message="future", next_fire_at=now + timedelta(minutes=30)
    )
    claimed = await claim_due_fireable(db_session, now=now, max_age=timedelta(minutes=15), limit=20)
    assert claimed == [], "claim window [now-15m, now] must exclude older and future rows"


async def test_advance_stale_recovers_orphans(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    now = datetime(2026, 5, 8, 11, 59, 59, 500_000, tzinfo=UTC)
    orphan = await new_routine(db_session, tenant_id, trigger_message="orphan", next_fire_at=None)
    touched = await advance_stale(db_session, now=now, max_age=timedelta(minutes=15), limit=200)
    assert touched == 1, "advance_stale must touch the one orphan"

    after = await get_routine(db_session, orphan.id, tenant_id=tenant_id)
    assert after is not None
    assert after.next_fire_at == datetime(2026, 5, 8, 12, tzinfo=UTC)


# ---------------------------------------------------------------------------
# delete_for_principal — purge orchestrator primitive
# ---------------------------------------------------------------------------


async def test_delete_for_principal_removes_routines_matching_tenant_id_and_external_id(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    # principal A: two routines in the tenant
    await new_routine(db_session, tenant_id, created_by_user_id="ext_a", trigger_message="A1")
    await new_routine(db_session, tenant_id, created_by_user_id="ext_a", trigger_message="A2")
    # principal B: one routine in same tenant — must survive
    await new_routine(db_session, tenant_id, created_by_user_id="ext_b", trigger_message="B1")

    rowcount = await delete_for_principal(db_session, tenant_id=tenant_id, external_id="ext_a")
    assert rowcount == 2, "must delete only A's two routines"

    surviving = await list_routines_for_tenant(db_session, tenant_id=tenant_id)
    assert len(surviving) == 1, "B's routine must survive"
    assert surviving[0].trigger_message == "B1", "surviving routine must be B's"


async def test_delete_for_principal_returns_zero_when_no_routines_match(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    rowcount = await delete_for_principal(db_session, tenant_id=tenant_id, external_id="nobody")
    assert rowcount == 0, "no matching rows must return 0, not raise"


async def test_delete_for_principal_does_not_match_when_tenant_id_differs(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    other_tenant = await make_tenant(db_session)
    await new_routine(
        db_session, tenant_id, created_by_user_id="ext_a", trigger_message="tenant-only"
    )
    rowcount = await delete_for_principal(
        db_session, tenant_id=other_tenant.id, external_id="ext_a"
    )
    assert rowcount == 0, "wrong tenant_id must not match"
    surviving = await list_routines_for_tenant(db_session, tenant_id=tenant_id)
    assert len(surviving) == 1, "routine must survive a different-tenant-targeted purge"


# ---------------------------------------------------------------------------
# count_routines_for_principal / get_first_routine_for_principal — read-only
# mirrors used by the /privacy cascade preview (daimon.core.privacy).
# ---------------------------------------------------------------------------


async def test_count_routines_for_principal_returns_zero_when_no_routines(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    count = await count_routines_for_principal(
        db_session, tenant_id=tenant_id, external_id="nobody"
    )
    assert count == 0, "no rows match -> count must be 0"


async def test_count_routines_for_principal_counts_rows_when_present(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    await new_routine(db_session, tenant_id, created_by_user_id="ext_c", trigger_message="c1")
    await new_routine(db_session, tenant_id, created_by_user_id="ext_c", trigger_message="c2")
    count = await count_routines_for_principal(db_session, tenant_id=tenant_id, external_id="ext_c")
    assert count == 2, "both seeded routines for ext_c must be counted"


async def test_get_first_routine_for_principal_returns_none_when_no_routines(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    row = await get_first_routine_for_principal(
        db_session, tenant_id=tenant_id, external_id="nobody"
    )
    assert row is None, "no routine match -> must return None, not raise"


async def test_get_first_routine_for_principal_returns_row_when_present(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
) -> None:
    await new_routine(db_session, tenant_id, created_by_user_id="ext_d", trigger_message="first")
    row = await get_first_routine_for_principal(
        db_session, tenant_id=tenant_id, external_id="ext_d"
    )
    assert row is not None, "seeded routine must be returned"
    assert row.trigger_message == "first", "must return the row matching the principal"


# ---------------------------------------------------------------------------
# pause_routine / resume_routine + scheduler claim-skip
# ---------------------------------------------------------------------------


async def test_pause_routine_clears_next_fire_at(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    future = datetime(2026, 6, 1, 12, 0, 0, tzinfo=UTC)
    row = await new_routine(
        db_session, tenant_id, cron_expr="*/5 * * * *", trigger_message="m", next_fire_at=future
    )
    paused = await pause_routine(db_session, row.id, tenant_id=tenant_id)
    assert paused is not None, "pause_routine must return the updated row"
    assert paused.enabled is False, "pause_routine must set enabled=False"
    assert paused.next_fire_at is None, "pause_routine must clear next_fire_at to NULL"

    refetched = await get_routine(db_session, row.id, tenant_id=tenant_id)
    assert refetched is not None
    assert refetched.enabled is False, "DB row must reflect enabled=False"
    assert refetched.next_fire_at is None, "DB row must reflect next_fire_at IS NULL"


async def test_pause_routine_unknown_id_returns_none(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    result = await pause_routine(db_session, uuid.uuid4(), tenant_id=tenant_id)
    assert result is None, "pause_routine on missing id must return None, not raise"


async def test_pause_routine_idempotent_on_already_paused(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    row = await new_routine(
        db_session,
        tenant_id,
        cron_expr="*/5 * * * *",
        trigger_message="m",
        enabled=False,
        next_fire_at=None,
    )
    paused = await pause_routine(db_session, row.id, tenant_id=tenant_id)
    assert paused is not None, "pause_routine on already-paused row must still return the row"
    assert paused.enabled is False, "no-op must keep enabled=False"
    assert paused.next_fire_at is None, "no-op must keep next_fire_at NULL"


@pytest.mark.parametrize(
    ("time", "next_minute"),
    [("11:59:59.500000", 0), ("12:00:00", 5), ("12:00:00.500000", 5)],
    ids=["before", "on", "after"],
)
async def test_resume_routine_recomputes_next_fire_at(
    db_session: AsyncSession,
    tenant_id: uuid.UUID,
    time: str,
    next_minute: int,
) -> None:
    row = await new_routine(
        db_session,
        tenant_id,
        cron_expr="*/5 * * * *",
        trigger_message="m",
        enabled=False,
        next_fire_at=None,
    )
    now = datetime.fromisoformat(f"2026-05-14T{time}+00:00")
    resumed = await resume_routine(db_session, row.id, tenant_id=tenant_id, now=now)
    assert resumed is not None, "resume_routine must return the updated row"
    assert resumed.enabled is True, "resume_routine must set enabled=True"
    assert resumed.next_fire_at == datetime(2026, 5, 14, 12, next_minute, tzinfo=UTC)


async def test_resume_routine_unknown_id_returns_none(
    db_session: AsyncSession, tenant_id: uuid.UUID
) -> None:
    now = datetime(2026, 5, 14, 12, 0, 0, tzinfo=UTC)
    result = await resume_routine(db_session, uuid.uuid4(), tenant_id=tenant_id, now=now)
    assert result is None, "resume_routine on missing id must return None, not raise"


async def test_paused_routine_not_claimed(db_session: AsyncSession, tenant_id: uuid.UUID) -> None:
    now = datetime(2026, 5, 14, 12, 0, 0, tzinfo=UTC)
    row = await new_routine(
        db_session, tenant_id, trigger_message="claim-me", next_fire_at=now - timedelta(minutes=1)
    )
    claimed_before = await claim_due_fireable(
        db_session, now=now, max_age=timedelta(minutes=15), limit=20
    )
    assert any(c.id == row.id for c in claimed_before), (
        "baseline: the enabled routine must be claimable in its window"
    )

    # Re-arm next_fire_at so a second claim window applies, then pause.
    await update_routine(
        db_session,
        row.id,
        edited_by=row.created_by_user_id,
        tenant_id=tenant_id,
        next_fire_at=now - timedelta(minutes=1),
    )
    paused = await pause_routine(db_session, row.id, tenant_id=tenant_id)
    assert paused is not None, "pause must succeed"

    claimed_after = await claim_due_fireable(
        db_session, now=now, max_age=timedelta(minutes=15), limit=20
    )
    assert not any(c.id == row.id for c in claimed_after), (
        "claim_due_fireable must skip a paused routine (enabled=False AND next_fire_at IS NULL)"
    )


# ---------------------------------------------------------------------------
# Cross-tenant isolation test (R-8)
# ---------------------------------------------------------------------------


async def test_routines_tenant_isolation(db_session: AsyncSession) -> None:
    # Seed two tenants inline (no shared state between tests)
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)

    # Write under tenant_a
    await new_routine(
        db_session, tenant_a, created_by_user_id="u1", cron_expr="*/5 * * * *", trigger_message="hi"
    )

    # Read under tenant_a — sees own row
    rows_a = await list_routines_for_tenant(db_session, tenant_id=tenant_a.id)
    assert len(rows_a) == 1, "tenant_a read should return its own routine"

    # Read under tenant_b — sees nothing (the isolation boundary)
    rows_b = await list_routines_for_tenant(db_session, tenant_id=tenant_b.id)
    assert len(rows_b) == 0, "tenant_b read must not return tenant_a's routine"

    # Write under tenant_b, re-read tenant_a — still sees only its own
    await new_routine(
        db_session,
        tenant_b,
        created_by_user_id="u2",
        agent_id="agent_b",
        cron_expr="*/5 * * * *",
        trigger_message="hi",
    )
    rows_a_after = await list_routines_for_tenant(db_session, tenant_id=tenant_a.id)
    assert len(rows_a_after) == 1, "tenant_b write must not affect tenant_a reads"


# ---------------------------------------------------------------------------
# Cross-tenant rejection at the CRUD-function level (tenant_id kwarg required)
# ---------------------------------------------------------------------------


async def test_get_routine_cross_tenant_returns_none(db_session: AsyncSession) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    row = await new_routine(db_session, tenant_a, trigger_message="m")

    wrong_tenant = await get_routine(db_session, row.id, tenant_id=tenant_b.id)
    assert wrong_tenant is None, "get_routine with the wrong tenant_id must return None"

    right_tenant = await get_routine(db_session, row.id, tenant_id=tenant_a.id)
    assert right_tenant is not None, "get_routine with the owning tenant_id must return the row"
    assert right_tenant.id == row.id


async def test_update_routine_cross_tenant_returns_none_and_leaves_row_unchanged(
    db_session: AsyncSession,
) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    row = await new_routine(db_session, tenant_a, trigger_message="m")

    result = await update_routine(
        db_session, row.id, edited_by=row.created_by_user_id, tenant_id=tenant_b.id, enabled=False
    )
    assert result is None, "update_routine with the wrong tenant_id must return None"

    unchanged = await get_routine(db_session, row.id, tenant_id=tenant_a.id)
    assert unchanged is not None
    assert unchanged.enabled is True, "cross-tenant update must not mutate the row"

    updated = await update_routine(
        db_session, row.id, edited_by=row.created_by_user_id, tenant_id=tenant_a.id, enabled=False
    )
    assert updated is not None, "update_routine with the owning tenant_id must succeed"
    assert updated.enabled is False


async def test_delete_routine_cross_tenant_returns_false_and_row_survives(
    db_session: AsyncSession,
) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    row = await new_routine(db_session, tenant_a, trigger_message="m")

    deleted = await delete_routine(db_session, row.id, tenant_id=tenant_b.id)
    assert deleted is False, "delete_routine with the wrong tenant_id must return False"

    survives = await get_routine(db_session, row.id, tenant_id=tenant_a.id)
    assert survives is not None, "cross-tenant delete must not remove the row"


async def test_pause_and_resume_routine_cross_tenant_return_none(
    db_session: AsyncSession,
) -> None:
    tenant_a = await make_tenant(db_session)
    tenant_b = await make_tenant(db_session)
    row = await new_routine(db_session, tenant_a, cron_expr="*/5 * * * *", trigger_message="m")

    paused_wrong = await pause_routine(db_session, row.id, tenant_id=tenant_b.id)
    assert paused_wrong is None, "pause_routine with the wrong tenant_id must return None"

    now = datetime(2026, 5, 14, 12, 0, 0, tzinfo=UTC)
    resumed_wrong = await resume_routine(db_session, row.id, tenant_id=tenant_b.id, now=now)
    assert resumed_wrong is None, "resume_routine with the wrong tenant_id must return None"

    paused_right = await pause_routine(db_session, row.id, tenant_id=tenant_a.id)
    assert paused_right is not None, "pause_routine with the owning tenant_id must succeed"
