"""Retention of idle Gemini conversations: the decision table and one real sweep."""

import asyncio
import gc
import json
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

import pytest
from daimon.core import ops_events
from daimon.core._models import (
    GeminiPendingDelete,
    GeminiRecord,
    OpsEvent,
    ProviderBinding,
    ProviderBindingSlot,
    UsageObservation,
)
from daimon.core.ops_events import drain_ops_events
from daimon.core.stores import gemini_pending_deletes as pending_store
from daimon.core.stores.tenants import set_provision_status
from daimon.core.turn import gemini_retention
from daimon.core.turn.gemini_retention import (
    Facts,
    prune_idle_records,
    retention,
    retry_pending_deletes,
    stubbed,
)
from daimon.core.turn.gemini_state import PostgresGeminiStorage
from daimon.core.turn.runtime_defaults import template_rows
from daimon.testing.hang_limit import hang_limit
from mux.drivers.clients import key_digest
from mux.errors import ContinuityLost, ProviderError, ProviderErrorCategory
from mux.testing.drivers.gemini.fake import FakeTransport, MemoryStorage
from pydantic import JsonValue
from sqlalchemy import delete, func, select, update
from structlog.testing import capture_logs

from .test_gemini_postgres_state import (  # noqa: F401  # fixture
    _gemini_session,  # pyright: ignore[reportPrivateUsage]  # shared driver setup
    postgres_state,
)

NOW = datetime(2026, 11, 19, tzinfo=UTC)
WINDOW = timedelta(days=30)
IDLE = NOW - timedelta(days=31)


class Ordered(FakeTransport):
    def __init__(self) -> None:
        super().__init__()
        self.calls: list[tuple[str, str]] = []
        self.cancel_error: ProviderError | None = None

    async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
        self.calls.append(("cancel", interaction_id))
        if self.cancel_error is not None:
            raise self.cancel_error
        return await super().cancel(interaction_id)

    async def delete_interaction(self, interaction_id: str) -> None:
        self.calls.append(("delete_interaction", interaction_id))
        await super().delete_interaction(interaction_id)

    async def see_environment(self, environment_id: str) -> None:
        self.calls.append(("see_environment", environment_id))
        await super().see_environment(environment_id)

    async def delete_environment(self, environment_id: str) -> None:
        # Observed: the provider answers 200 for an environment this key does not hold.
        self.calls.append(("delete_environment", environment_id))
        self.environment_files.pop(environment_id, None)


async def _queue(
    sessions,
    scope,
    id_,
    *,
    kind="interaction",
    attempts=0,
    due=NOW,
    project="daimon-deployment",
    stored_key="offline-fixture",
    created=NOW,
    session_id=None,
):
    async with sessions.begin() as db:
        db.add(
            GeminiPendingDelete(
                tenant_id=UUID(scope.tenant_id),
                account_id=UUID(scope.account_id),
                project=project,
                kind=kind,
                provider_id=id_,
                key_digest=key_digest(stored_key),
                session_id=session_id,
                created_at=created,
                attempts=attempts,
                next_attempt_at=due,
            )
        )


async def _pending(sessions):
    async with sessions() as db:
        return list(
            await db.scalars(select(GeminiPendingDelete).order_by(GeminiPendingDelete.provider_id))
        )


def _manifest_row(
    scope, *, project="daimon-deployment", key="DAIMON_CHANNEL_GEMINI_KEY", account="*"
):
    row = next(
        row for row in template_rows(scope.tenant_id) if row.get("profile") == "gemini.inline_reuse"
    )
    return {**row, "project": project, "api_key_env": key, "account_id": account}


async def test_a_due_stored_run_is_deleted_and_removed(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one")
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}
    assert await prune_idle_records(
        sessions, now=NOW, window=WINDOW, transport_factory=lambda _: fake
    ) == {"pending_deleted": 1}
    assert fake.deleted_interactions == ["run-one"]
    assert fake.cancelled == []
    assert await _pending(sessions) == []


@pytest.mark.parametrize("cancel_category", [None, "not_found", "invalid_request", "permission"])
async def test_a_session_run_is_cancelled_before_deletion(
    postgres_state,  # noqa: F811
    monkeypatch,
    cancel_category: ProviderErrorCategory | None,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    fake = Ordered()
    fake.saved["run-one"] = {"id": "run-one"}
    if cancel_category is not None:
        fake.cancel_error = ProviderError(cancel_category, retryable=False)

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.calls == [("cancel", "run-one"), ("delete_interaction", "run-one")]
    assert await _pending(sessions) == []


async def test_a_refused_session_run_delete_is_reported_and_deferred(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    fake = Ordered()
    fake.saved["run-one"] = {"id": "run-one"}
    fake.delete_errors[("interaction", "run-one")] = [ProviderError("permission", retryable=False)]

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 1
    }
    assert fake.calls == [("cancel", "run-one"), ("delete_interaction", "run-one")]
    await drain_ops_events()
    async with sessions() as db:
        events = list(
            await db.scalars(select(OpsEvent).where(OpsEvent.code == "provider.delete_refused"))
        )
    assert len(events) == 1
    assert events[0].reason == "403" and events[0].count == 1
    (row,) = await _pending(sessions)
    assert row.attempts == 1 and row.next_attempt_at == NOW + timedelta(hours=1)


async def test_a_row_not_yet_due_is_not_touched(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "later", due=NOW + timedelta(minutes=1))
    fake = FakeTransport()
    fake.saved["later"] = {"id": "later"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {}
    assert fake.deleted_interactions == []
    assert (await _pending(sessions))[0].attempts == 0


async def test_an_archived_workspace_still_finishes_a_pending_delete(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one")
    await set_provision_status(sessions, tenant_id=UUID(scope.tenant_id), archive=True)
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.deleted_interactions == ["run-one"] and await _pending(sessions) == []


async def test_already_gone_on_the_owners_transport_counts_as_done(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "gone")
    fake = FakeTransport()
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.deleted_interactions == ["gone"]
    assert await _pending(sessions) == []


async def test_a_404_from_another_project_is_not_done(postgres_state, monkeypatch, tmp_path):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    rows = [
        row for row in template_rows(scope.tenant_id) if row.get("profile") == "gemini.inline_reuse"
    ]
    manifest = tmp_path / "provider-runtime.json"
    manifest.write_text(json.dumps([{**rows[0], "project": "another-project"}]))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "other-project-key")
    called: list[str] = []
    fake = FakeTransport()  # A call to this project's transport would answer 404.

    def open_(key):
        called.append(key)
        return fake

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=open_) == {
        "pending_waiting": 1
    }
    assert called == [] and fake.deleted_interactions == []
    assert (await _pending(sessions))[0].attempts == 1


async def test_a_success_through_a_key_named_in_another_tenants_project_finishes(
    postgres_state,  # noqa: F811
    monkeypatch,
    tmp_path,
):
    sessions, scope, _, foreign = postgres_state
    await _queue(sessions, scope, "run-one")
    manifest = tmp_path / "provider-runtime.json"
    manifest.write_text(
        json.dumps(
            [
                _manifest_row(scope),
                _manifest_row(foreign, project="another-project"),
            ]
        )
    )
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "shared-key")
    called: list[str] = []
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}

    def open_(key):
        called.append(key)
        return fake

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=open_) == {
        "pending_deleted": 1
    }
    assert called == ["shared-key"] and await _pending(sessions) == []


async def test_a_404_through_a_changed_default_key_leaves_the_row(
    postgres_state,  # noqa: F811
    monkeypatch,
    tmp_path,
):
    sessions, scope, _, foreign = postgres_state
    await _queue(sessions, scope, "run-one")
    manifest = tmp_path / "provider-runtime.json"
    manifest.write_text(json.dumps([_manifest_row(foreign, project="another-project")]))
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "default-key")
    called: list[str] = []
    fake = FakeTransport()

    def open_(key):
        called.append(key)
        return fake

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=open_) == {
        "pending_waiting": 1
    }
    assert called == ["default-key"] and (await _pending(sessions))[0].attempts == 1
    await drain_ops_events()


async def test_a_404_while_opening_a_transport_does_not_finish_the_row(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")

    def open_(_key):
        raise ProviderError("not_found", retryable=False)

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=open_) == {
        "pending_waiting": 1
    }
    assert (await _pending(sessions))[0].attempts == 1


async def test_missing_project_credentials_make_no_call(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    called: list[str] = []

    def open_(key):
        called.append(key)
        raise AssertionError("the missing key opened a transport")

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=open_) == {
        "pending_waiting": 1
    }
    assert called == []
    row = (await _pending(sessions))[0]
    assert row.attempts == 1 and row.next_attempt_at == NOW + timedelta(hours=1)


async def test_a_rotated_key_for_the_same_project_retries_the_saved_id(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    assert await retry_pending_deletes(sessions, now=NOW) == {"pending_waiting": 1}
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "rotated-key")
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}

    def open_(key):
        assert key == "rotated-key"
        return fake

    assert await retry_pending_deletes(
        sessions, now=NOW + timedelta(hours=1), transport_factory=open_
    ) == {"pending_deleted": 1}
    assert fake.deleted_interactions == ["run-one"] and await _pending(sessions) == []


async def test_enqueue_saves_the_storing_keys_digest(postgres_state):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    owner = (UUID(scope.tenant_id), UUID(scope.account_id), "daimon-deployment")
    async with sessions.begin() as db:
        await pending_store.enqueue(
            db,
            owner=owner,
            kind="interaction",
            provider_id="run-one",
            key_digest=key_digest("created-key"),
        )
        await pending_store.enqueue(
            db,
            owner=owner,
            kind="interaction",
            provider_id="run-one",
            key_digest=key_digest("current-key"),
        )
    (row,) = await _pending(sessions)
    assert row.key_digest == key_digest("created-key") and row.created_at is not None
    assert row.next_attempt_at == row.created_at


@pytest.mark.parametrize("session_id", ["", "   "], ids=["empty", "whitespace"])
async def test_enqueue_rejects_a_blank_session_id(postgres_state, session_id: str):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    async with sessions.begin() as db:
        with pytest.raises(ValueError, match="session_id must be non-empty when set"):
            await pending_store.enqueue(
                db,
                owner=(UUID(scope.tenant_id), UUID(scope.account_id), "daimon-deployment"),
                kind="environment",
                provider_id="environment-one",
                key_digest=key_digest("offline-fixture"),
                session_id=session_id,
            )
    assert await _pending(sessions) == []


async def test_enqueue_can_schedule_a_session_delete_for_later(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    async with sessions.begin() as db:
        await pending_store.enqueue(
            db,
            owner=(UUID(scope.tenant_id), UUID(scope.account_id), "daimon-deployment"),
            kind="interaction",
            provider_id="run-one",
            key_digest=key_digest("offline-fixture"),
            session_id="s1",
            first_due=NOW + timedelta(seconds=4000),
        )
    (row,) = await _pending(sessions)
    assert row.session_id == "s1"
    assert row.next_attempt_at == NOW + timedelta(seconds=4000)
    fake = Ordered()
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {}
    assert fake.calls == []


async def test_changed_key_404s_wait_in_one_issue_with_the_count(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "current-key")
    for number in range(12):
        await _queue(sessions, scope, f"run-{number}", stored_key="storing-key")
    fake = FakeTransport()
    with capture_logs() as logs:
        assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
            "pending_waiting": 12
        }
    await drain_ops_events()
    async with sessions() as db:
        events = list(
            await db.scalars(select(OpsEvent).where(OpsEvent.code == "provider.delete_key_changed"))
        )
    assert len(events) == 1
    assert events[0].count == 12 and events[0].subject_key == "daimon-deployment:interaction"
    assert all(row.attempts == 1 for row in await _pending(sessions))
    assert next(log for log in logs if log.get("event") == "provider.delete_key_changed")["causes"]


async def test_changed_key_counts_survive_an_aborted_scan_past_the_queue_limit(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "current-key")
    monkeypatch.setattr(ops_events, "_MAX_PENDING", 1)
    await _queue(sessions, scope, "run-one", stored_key="storing-key")
    await _queue(
        sessions,
        scope,
        "environment-one",
        kind="environment",
        session_id="s1",
        stored_key="storing-key",
    )
    await _queue(
        sessions, scope, "run-two", stored_key="storing-key", due=NOW + timedelta(seconds=1)
    )
    fake = FakeTransport()
    defer = pending_store.defer
    calls = 0

    async def defer_until_third_call(sessions, row, *, until):
        nonlocal calls
        calls += 1
        if calls == 3:
            raise RuntimeError("could not defer third row")
        return await defer(sessions, row, until=until)

    monkeypatch.setattr(pending_store, "defer", defer_until_third_call)
    with pytest.raises(RuntimeError, match="could not defer third row"):
        await retry_pending_deletes(
            sessions, now=NOW + timedelta(seconds=1), transport_factory=lambda _: fake
        )
    await drain_ops_events()
    async with sessions() as db:
        events = list(
            await db.scalars(
                select(OpsEvent)
                .where(OpsEvent.code == "provider.delete_key_changed")
                .order_by(OpsEvent.subject_key)
            )
        )
    assert [(event.count, event.subject_key) for event in events] == [
        (1, "daimon-deployment:environment"),
        (1, "daimon-deployment:interaction"),
    ]


async def test_aged_delete_is_closed_as_left_not_done(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    await _queue(sessions, scope, "run-one", created=NOW - timedelta(days=61))
    fake = FakeTransport()
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_left_to_retention": 1
    }
    (row,) = await _pending(sessions)
    assert row.left_to_retention_at == NOW and row.attempts == 0
    assert await retry_pending_deletes(sessions, now=NOW + timedelta(days=1)) == {}
    assert fake.deleted_interactions == []


async def test_delete_pass_budget_leaves_later_rows_for_the_next_sweep(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "first", due=NOW - timedelta(minutes=1))
    await _queue(sessions, scope, "second")
    fake = FakeTransport()
    fake.saved.update({"first": {"id": "first"}, "second": {"id": "second"}})
    ticks = iter((0.0, 0.0, 2.0))
    assert await prune_idle_records(
        sessions,
        now=NOW,
        window=WINDOW,
        transport_factory=lambda _: fake,
        pass_budget_s=1.0,
        clock=lambda: next(ticks),
    ) == {"pending_deleted": 1, "pending_budget_exhausted": 1}
    assert fake.deleted_interactions == ["first"]
    assert [(row.provider_id, row.attempts) for row in await _pending(sessions)] == [("second", 0)]


async def test_a_bad_credential_reference_waits_while_another_owner_runs(
    postgres_state,  # noqa: F811
    monkeypatch,
    tmp_path,
):
    sessions, scope, other, _ = postgres_state
    await _queue(sessions, scope, "bad", due=NOW - timedelta(minutes=1))
    await _queue(sessions, other, "good")
    manifest = tmp_path / "provider-runtime.json"
    manifest.write_text(
        json.dumps(
            [
                _manifest_row(scope, key="GEMINI_API_KEY", account=scope.account_id),
                _manifest_row(other, account=other.account_id),
            ]
        )
    )
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "good-key")
    fake = FakeTransport()
    fake.saved["good"] = {"id": "good"}
    assert await prune_idle_records(
        sessions, now=NOW, window=WINDOW, transport_factory=lambda _: fake
    ) == {"pending_waiting": 1, "pending_deleted": 1}
    assert fake.deleted_interactions == ["good"]
    assert [(row.provider_id, row.attempts) for row in await _pending(sessions)] == [("bad", 1)]


async def test_a_bad_entry_for_another_project_does_not_block_this_owner(
    postgres_state,  # noqa: F811
    monkeypatch,
    tmp_path,
):
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    manifest = tmp_path / "provider-runtime.json"
    manifest.write_text(
        json.dumps(
            [
                _manifest_row(scope),
                _manifest_row(scope, project="another-project", key="GEMINI_API_KEY"),
            ]
        )
    )
    monkeypatch.setenv("DAIMON_TURN__PROVIDER_RUNTIME_FILE", str(manifest))
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.deleted_interactions == ["run-one"]


async def test_an_unanswered_delete_expires_and_the_next_row_runs(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "hung", due=NOW - timedelta(minutes=1))
    await _queue(sessions, scope, "good")
    never = asyncio.Event()

    class HungTransport(FakeTransport):
        async def delete_interaction(self, interaction_id):
            if interaction_id == "hung":
                await never.wait()
            else:
                await super().delete_interaction(interaction_id)

    fake = HungTransport()
    fake.saved["good"] = {"id": "good"}
    assert await prune_idle_records(
        sessions,
        now=NOW,
        window=WINDOW,
        transport_factory=lambda _: fake,
        delete_deadline_s=0.001,
    ) == {"pending_waiting": 1, "pending_deleted": 1}
    assert fake.deleted_interactions == ["good"]
    assert [(row.provider_id, row.attempts) for row in await _pending(sessions)] == [("hung", 1)]


@pytest.mark.parametrize(("category", "status"), [("auth", "401"), ("permission", "403")])
async def test_refused_delete_reports_an_ops_event_and_backs_off(
    postgres_state,  # noqa: F811
    monkeypatch,
    category,
    status,
):
    sessions, scope, _, _ = postgres_state
    await _queue(sessions, scope, "run-one")
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    fake = FakeTransport()
    fake.delete_errors[("interaction", "run-one")] = [ProviderError(category, retryable=False)]
    with capture_logs() as logs:
        assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
            "pending_waiting": 1
        }
    await drain_ops_events()
    assert any(
        log.get("event") == "provider.delete_refused_row" and log.get("status") == status
        for log in logs
    )
    async with sessions() as db:
        event = (
            await db.scalars(select(OpsEvent).where(OpsEvent.code == "provider.delete_refused"))
        ).one()
    assert event.reason == status and event.count == 1
    row = (await _pending(sessions))[0]
    assert row.attempts == 1 and row.next_attempt_at == NOW + timedelta(hours=1)


async def test_refusals_for_an_owner_without_an_account_coalesce_without_object_ids(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    missing = scope.model_copy(update={"account_id": str(uuid4())})
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    count = 300
    async with sessions.begin() as db:
        db.add_all(
            [
                GeminiPendingDelete(
                    tenant_id=UUID(missing.tenant_id),
                    account_id=UUID(missing.account_id),
                    project="daimon-deployment",
                    kind="interaction",
                    provider_id=f"run-{number}",
                    key_digest=key_digest("offline-fixture"),
                    created_at=NOW,
                    attempts=0,
                    next_attempt_at=NOW,
                )
                for number in range(count)
            ]
        )
    fake = FakeTransport()
    for number in range(count):
        fake.delete_errors[("interaction", f"run-{number}")] = [
            ProviderError("permission", retryable=False)
        ]
    with capture_logs() as logs:
        assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
            "pending_waiting": count
        }
    await drain_ops_events()
    async with sessions() as db:
        events = list(
            await db.scalars(select(OpsEvent).where(OpsEvent.code == "provider.delete_refused"))
        )
    assert len(events) == 1
    assert events[0].count == count and events[0].account_id is None
    assert events[0].subject_key == "daimon-deployment:interaction"
    assert sum(log.get("event") == "provider.delete_refused_row" for log in logs) == count


async def test_a_failing_row_backs_off_and_the_next_one_runs(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "failed", due=NOW - timedelta(minutes=1))
    await _queue(sessions, scope, "works")
    fake = FakeTransport()
    fake.delete_errors[("interaction", "failed")] = [ProviderError("upstream", retryable=True)]
    fake.saved["works"] = {"id": "works"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 1,
        "pending_deleted": 1,
    }
    assert fake.deleted_interactions == ["failed", "works"]
    row = (await _pending(sessions))[0]
    assert row.provider_id == "failed" and row.attempts == 1


@pytest.mark.parametrize(("attempts", "hours"), [(0, 1), (1, 2), (5, 24), (10, 24)])
async def test_pending_delete_backoff_uses_the_old_attempt_count(
    postgres_state,  # noqa: F811
    monkeypatch,
    attempts,
    hours,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.delenv("DAIMON_CHANNEL_GEMINI_KEY", raising=False)
    await _queue(sessions, scope, "run-one", attempts=attempts)
    assert await retry_pending_deletes(sessions, now=NOW) == {"pending_waiting": 1}
    row = (await _pending(sessions))[0]
    assert row.attempts == attempts + 1 and row.next_attempt_at == NOW + timedelta(hours=hours)


async def test_an_environment_waits_until_exclusivity_can_be_proven(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment")
    fake = FakeTransport()
    fake.environment_files["environment-one"] = {}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 1
    }
    assert fake.deleted_environments == []
    row = (await _pending(sessions))[0]
    assert row.attempts == 1 and row.next_attempt_at == NOW + timedelta(hours=1)


async def test_a_session_environment_is_deleted_and_removed(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment", session_id="s1")
    fake = Ordered()
    fake.environment_files["environment-one"] = {}

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.calls == [
        ("see_environment", "environment-one"),
        ("delete_environment", "environment-one"),
    ]
    assert await _pending(sessions) == []


async def test_a_session_environment_a_changed_key_cannot_see_is_left(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "current-key")
    await _queue(
        sessions,
        scope,
        "environment-one",
        kind="environment",
        session_id="s1",
        stored_key="storing-key",
    )
    fake = Ordered()

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 1
    }
    assert fake.calls == [("see_environment", "environment-one")]
    assert [(row.provider_id, row.attempts) for row in await _pending(sessions)] == [
        ("environment-one", 1)
    ]
    async with sessions() as db:
        events = list(
            await db.scalars(select(OpsEvent).where(OpsEvent.code == "provider.delete_key_changed"))
        )
    assert [(event.count, event.subject_key) for event in events] == [
        (1, "daimon-deployment:environment")
    ]


async def test_a_session_environment_a_rotated_key_still_sees_is_deleted(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "rotated-key")
    await _queue(
        sessions,
        scope,
        "environment-one",
        kind="environment",
        session_id="s1",
        stored_key="storing-key",
    )
    fake = Ordered()
    fake.environment_files["environment-one"] = {}

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.calls == [
        ("see_environment", "environment-one"),
        ("delete_environment", "environment-one"),
    ]
    assert await _pending(sessions) == []


async def test_a_session_environment_already_gone_for_the_storing_key_is_done_without_a_delete(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment", session_id="s1")
    fake = Ordered()

    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 1
    }
    assert fake.calls == [("see_environment", "environment-one")]
    assert await _pending(sessions) == []


async def test_a_cancel_that_does_not_answer_gives_way_to_the_delete(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    never = asyncio.Event()

    class Stalled(Ordered):
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            self.calls.append(("cancel", interaction_id))
            await never.wait()
            raise AssertionError("unreachable")

    fake = Stalled()
    fake.saved["run-one"] = {"id": "run-one"}

    # sleep-ok: the cancel must time out; it gets a third of this and the delete the rest
    assert await retry_pending_deletes(
        sessions, now=NOW, transport_factory=lambda _: fake, delete_deadline_s=0.3
    ) == {"pending_deleted": 1}
    assert fake.calls == [("cancel", "run-one"), ("delete_interaction", "run-one")]
    assert await _pending(sessions) == []


class Stubborn(Ordered):
    """A call that, once cancelled, stalls while closing its client until released."""

    def __init__(self, stalled: str) -> None:
        super().__init__()
        self.stalled = stalled
        self.release = asyncio.Event()
        self.left: asyncio.Task[object] | None = None

    async def _stall(self) -> None:
        self.left = asyncio.current_task()
        try:
            await asyncio.Event().wait()
        finally:
            await self.release.wait()

    async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
        if self.stalled != "cancel":
            return await super().cancel(interaction_id)
        self.calls.append(("cancel", interaction_id))
        await self._stall()
        raise AssertionError("unreachable")

    async def delete_interaction(self, interaction_id: str) -> None:
        if self.stalled != "delete":
            return await super().delete_interaction(interaction_id)
        self.calls.append(("delete_interaction", interaction_id))
        await self._stall()

    async def finish(self) -> None:
        self.release.set()
        assert self.left is not None
        with suppress(asyncio.CancelledError):
            await self.left


@pytest.mark.parametrize(
    ("stalled", "counts", "calls", "left"),
    [
        (
            "cancel",
            {"pending_deleted": 1},
            [("cancel", "run-one"), ("delete_interaction", "run-one")],
            [],
        ),
        (
            "delete",
            {"pending_waiting": 1},
            [("cancel", "run-one"), ("delete_interaction", "run-one")],
            ["run-one"],
        ),
    ],
    ids=["cancel", "delete"],
)
async def test_a_call_that_stalls_while_closing_never_holds_the_scan(
    postgres_state,  # noqa: F811
    monkeypatch,
    stalled: str,
    counts: dict[str, int],
    calls: list[tuple[str, str]],
    left: list[str],
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    fake = Stubborn(stalled)
    fake.saved["run-one"] = {"id": "run-one"}

    async with hang_limit("the scan to pass a call that does not unwind"):
        # sleep-ok: the stalled call must run out of time; the scan gives it this and no more
        found = await retry_pending_deletes(
            sessions, now=NOW, transport_factory=lambda _: fake, delete_deadline_s=0.3
        )
    assert found == counts
    assert fake.calls == calls
    assert [row.provider_id for row in await _pending(sessions)] == left
    await fake.finish()


@pytest.mark.parametrize(
    "raised", [ValueError("not JSON"), RuntimeError("closed")], ids=["undecodable", "closed"]
)
async def test_whatever_a_cancel_raises_the_delete_still_runs(
    postgres_state,  # noqa: F811
    monkeypatch,
    raised: Exception,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")

    class Broken(Ordered):
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            self.calls.append(("cancel", interaction_id))
            raise raised

    fake = Broken()
    fake.saved["run-one"] = {"id": "run-one"}

    with capture_logs() as logs:
        assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
            "pending_deleted": 1
        }
    assert fake.calls == [("cancel", "run-one"), ("delete_interaction", "run-one")]
    assert [
        (entry["provider_id"], entry["error_class"])
        for entry in logs
        if entry["event"] == "provider.cancel_unsettled"
    ] == [("run-one", type(raised).__name__)]
    assert await _pending(sessions) == []


async def test_stopping_the_scan_stops_the_call_it_waits_for(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    started = asyncio.Event()
    stopped = asyncio.Event()

    class Waiting(Ordered):
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                stopped.set()
            raise AssertionError("unreachable")

    fake = Waiting()
    scan = asyncio.create_task(
        retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake)
    )
    async with hang_limit("the cancel to start and then to be stopped"):
        await started.wait()
        scan.cancel()
        with pytest.raises(asyncio.CancelledError):
            await scan
        await stopped.wait()
    assert fake.calls == []
    assert [row.provider_id for row in await _pending(sessions)] == ["run-one"]


async def test_a_stopped_scan_starts_no_write_of_what_it_counted(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "current-key")
    await _queue(
        sessions, scope, "run-old", stored_key="storing-key", due=NOW - timedelta(minutes=1)
    )
    await _queue(sessions, scope, "run-one", stored_key="current-key", session_id="s1")
    started = asyncio.Event()

    class Waiting(Ordered):
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            started.set()
            await asyncio.Event().wait()
            raise AssertionError("unreachable")

    fake = Waiting()
    with capture_logs() as logs:
        scan = asyncio.create_task(
            retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake)
        )
        async with hang_limit("the scan to reach the call it is stopped in"):
            await started.wait()
            scan.cancel()
            with pytest.raises(asyncio.CancelledError):
                await scan
    await drain_ops_events()

    assert [
        (entry["event"], entry.get("count"), entry.get("error_class"), entry.get("events"))
        for entry in logs
        if entry["event"] in ("provider.delete_key_changed", "ops.event_unrecorded")
    ] == [
        ("provider.delete_key_changed", 1, None, None),
        ("ops.event_unrecorded", None, "CancelledError", 1),
    ]
    async with sessions() as db:
        assert (
            list(
                await db.scalars(
                    select(OpsEvent).where(OpsEvent.code == "provider.delete_key_changed")
                )
            )
            == []
        )


async def test_a_call_that_fails_as_the_scan_is_stopped_is_still_collected(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "run-one", session_id="s1")
    started = asyncio.Event()
    fail = asyncio.Event()

    class Failing(Ordered):
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            started.set()
            await fail.wait()
            raise RuntimeError("closed")

    unretrieved: list[str] = []
    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda _, context: unretrieved.append(str(context["message"])))
    fake = Failing()
    scan = asyncio.create_task(
        retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake)
    )
    async with hang_limit("the cancel to start"):
        await started.wait()
    # Same moment: the call wakes and fails first, then the scan's own cancellation lands.
    fail.set()
    scan.cancel()
    with pytest.raises(asyncio.CancelledError):
        await scan
    del scan
    gc.collect()
    await asyncio.sleep(0)
    loop.set_exception_handler(None)
    assert unretrieved == []
    assert fake.calls == []


async def test_a_call_cancelled_by_something_else_is_a_failed_call_and_the_scan_goes_on(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    for hours, run in ((3, "run-one"), (2, "run-two"), (1, "run-three")):
        await _queue(sessions, scope, run, session_id="s1", due=NOW - timedelta(hours=hours))

    class Dropped(Ordered):
        # A cancelled request: the call ends cancelled though nobody cancelled the scan.
        async def cancel(self, interaction_id: str) -> dict[str, JsonValue]:
            if interaction_id == "run-one":
                self.calls.append(("cancel", interaction_id))
                raise asyncio.CancelledError
            return await super().cancel(interaction_id)

        async def delete_interaction(self, interaction_id: str) -> None:
            if interaction_id == "run-two":
                self.calls.append(("delete_interaction", interaction_id))
                raise asyncio.CancelledError
            await super().delete_interaction(interaction_id)

    fake = Dropped()
    for run in ("run-one", "run-two", "run-three"):
        fake.saved[run] = {"id": run}

    with capture_logs() as logs:
        assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
            "pending_deleted": 2,
            "pending_waiting": 1,
        }
    assert fake.calls == [
        ("cancel", "run-one"),
        ("delete_interaction", "run-one"),
        ("cancel", "run-two"),
        ("delete_interaction", "run-two"),
        ("cancel", "run-three"),
        ("delete_interaction", "run-three"),
    ]
    assert [
        (entry["event"], entry["provider_id"])
        for entry in logs
        if entry["event"] in ("provider.cancel_unsettled", "provider.delete_failed")
    ] == [("provider.cancel_unsettled", "run-one"), ("provider.delete_failed", "run-two")]
    assert [row.provider_id for row in await _pending(sessions)] == ["run-two"]


async def test_a_read_that_answers_after_its_time_starts_no_delete(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment", session_id="s1")
    release = asyncio.Event()
    left: list[asyncio.Task[object]] = []

    class Late(Ordered):
        async def see_environment(self, environment_id: str) -> None:
            # Swallows its cancellation, then answers 200 after the scan has gone.
            self.calls.append(("see_environment", environment_id))
            task = asyncio.current_task()
            assert task is not None
            left.append(task)
            with suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await release.wait()

    fake = Late()
    fake.environment_files["environment-one"] = {}

    async with hang_limit("the scan to pass a read that does not answer"):
        # sleep-ok: the read must run out of time; the scan gives it this and no more
        found = await retry_pending_deletes(
            sessions, now=NOW, transport_factory=lambda _: fake, delete_deadline_s=0.3
        )
    assert found == {"pending_waiting": 1}
    release.set()
    await left[0]
    assert left[0].exception() is None, "the read answered, late"
    assert fake.calls == [("see_environment", "environment-one")]
    assert fake.deleted_environments == []
    assert [row.provider_id for row in await _pending(sessions)] == ["environment-one"]


async def test_a_call_that_would_start_after_the_rows_time_is_not_made(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment", session_id="s1")
    (row,) = await pending_store.due(sessions, now=NOW, limit=10)
    fake = Ordered()
    fake.environment_files["environment-one"] = {}
    # The clock a busy loop would show: in time when the read is asked for and when it
    # starts, in time when the delete is asked for, late when the delete starts.
    readings = iter((0.0, 0.0, 0.0, 0.0, 6.0))

    with pytest.raises(TimeoutError):
        await gemini_retention._remove(  # pyright: ignore[reportPrivateUsage]
            fake, row, deadline_s=5.0, now=lambda: next(readings)
        )
    assert fake.calls == [("see_environment", "environment-one")]
    assert fake.deleted_environments == []
    assert list(readings) == []


async def test_a_scan_stopped_before_a_call_starts_does_not_make_it(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(sessions, scope, "environment-one", kind="environment", session_id="s1")
    (row,) = await pending_store.due(sessions, now=NOW, limit=10)
    fake = Ordered()
    fake.environment_files["environment-one"] = {}
    readings = 0

    def clock() -> float:
        nonlocal readings
        readings += 1
        if readings == 4:
            # The read has answered and the delete is being asked for: the scan is stopped
            # here, before the delete's own task has started.
            scan.cancel()
        return 0.0

    scan = asyncio.create_task(
        gemini_retention._remove(  # pyright: ignore[reportPrivateUsage]
            fake, row, deadline_s=5.0, now=clock
        )
    )
    with pytest.raises(asyncio.CancelledError):
        await scan
    assert fake.calls == [("see_environment", "environment-one")]
    assert fake.deleted_environments == []
    # The delete's task did not get as far as reading the clock.
    assert readings == 4


async def test_a_due_environment_never_precedes_its_stored_runs(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    await _queue(
        sessions, scope, "environment-one", kind="environment", due=NOW - timedelta(hours=2)
    )
    await _queue(sessions, scope, "run-one", due=NOW - timedelta(hours=1))
    fake = FakeTransport()
    fake.environment_files["environment-one"] = {}
    fake.saved["run-one"] = {"id": "run-one"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 1,
        "pending_deleted": 1,
    }
    assert fake.deleted_interactions == ["run-one"]
    assert fake.deleted_environments == []
    assert [row.kind for row in await _pending(sessions)] == ["environment"]


async def test_oldest_first_and_only_the_first_500_due_rows(postgres_state, monkeypatch):  # noqa: F811
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    fake = FakeTransport()
    async with sessions.begin() as db:
        db.add_all(
            [
                GeminiPendingDelete(
                    tenant_id=UUID(scope.tenant_id),
                    account_id=UUID(scope.account_id),
                    project="daimon-deployment",
                    kind="interaction",
                    provider_id=f"run-{number:03}",
                    key_digest=key_digest("offline-fixture"),
                    created_at=NOW,
                    attempts=0,
                    next_attempt_at=NOW - timedelta(seconds=number),
                )
                for number in range(501)
            ]
        )
    fake.saved.update({f"run-{number:03}": {"id": f"run-{number:03}"} for number in range(501)})
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_deleted": 500
    }
    assert fake.deleted_interactions[0] == "run-500" and fake.deleted_interactions[-1] == "run-001"
    assert [(row.provider_id, row.attempts) for row in await _pending(sessions)] == [("run-000", 0)]


async def test_stored_runs_precede_waiting_environments_with_the_same_due_time(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    sessions, scope, _, _ = postgres_state
    monkeypatch.setenv("DAIMON_CHANNEL_GEMINI_KEY", "offline-fixture")
    async with sessions.begin() as db:
        db.add_all(
            [
                GeminiPendingDelete(
                    tenant_id=UUID(scope.tenant_id),
                    account_id=UUID(scope.account_id),
                    project="daimon-deployment",
                    kind="environment",
                    provider_id=f"env-{number:03}",
                    key_digest=key_digest("offline-fixture"),
                    created_at=NOW,
                    attempts=0,
                    next_attempt_at=NOW,
                )
                for number in range(500)
            ]
        )
        db.add(
            GeminiPendingDelete(
                tenant_id=UUID(scope.tenant_id),
                account_id=UUID(scope.account_id),
                project="daimon-deployment",
                kind="interaction",
                provider_id="run-one",
                key_digest=key_digest("offline-fixture"),
                created_at=NOW,
                attempts=0,
                next_attempt_at=NOW,
            )
        )
    fake = FakeTransport()
    fake.saved["run-one"] = {"id": "run-one"}
    assert await retry_pending_deletes(sessions, now=NOW, transport_factory=lambda _: fake) == {
        "pending_waiting": 499,
        "pending_deleted": 1,
    }
    assert fake.deleted_interactions == ["run-one"]
    assert len(await _pending(sessions)) == 500


@pytest.mark.parametrize(
    ("change", "named", "settled", "held", "expected"),
    [
        ({}, True, True, False, "stub"),
        ({}, False, True, False, "delete"),
        ({"pruned": True}, True, True, False, "keep"),
        ({"touched": NOW - timedelta(days=29)}, False, True, False, "keep"),
        ({"state": "running"}, False, True, False, "keep"),
        ({"state": "requires_action"}, False, True, False, "keep"),
        ({"unknown_delivery": True}, False, True, False, "keep"),
        ({"uploading": ("skill",)}, False, True, False, "keep"),
        ({}, False, False, False, "keep"),
        ({"final": False}, False, True, False, "keep"),
        ({}, False, True, True, "keep"),
    ],
)
async def test_retention_keeps_anything_open_and_stubs_only_what_a_binding_names(
    change, named, settled, held, expected
):
    storage = MemoryStorage()
    _, _, session = await _gemini_session(storage, _scope())
    async with storage.read() as records:
        record = records.sessions[session.ref.id]
    observation = next(iter(record.observations.values()))
    observation = observation.model_copy(update={"final": change.get("final", True)})
    record = replace(
        record,
        session=record.session.model_copy(update={"state": change.get("state", "idle")}),
        observations={next(iter(record.interactions)): observation},
        **{k: v for k, v in change.items() if k in ("pruned", "unknown_delivery", "uploading")},
    )
    facts = Facts(
        touched_at=change.get("touched", IDLE),
        named=named,
        settled={observation.id: observation.revision} if settled else {},
        held=frozenset(record.interactions) if held else frozenset(),
    )
    assert retention(record, facts, NOW, WINDOW) == expected


def _scope():
    from mux.contracts.ids import Scope

    return Scope(
        tenant_id="00000000-0000-0000-0000-000000000001",
        account_id="00000000-0000-0000-0000-000000000002",
        principal_id="caller",
        authorization_id="admitted",
    )


async def test_sweep_deletes_an_unbound_session_and_stubs_a_bound_one(
    postgres_state,  # noqa: F811
    monkeypatch,
):
    """The unbound session goes with its account records; the agent and environment
    stay while another session uses them; the bound one reads as lost after."""
    sessions, scope, _, _ = postgres_state
    storage = PostgresGeminiStorage(sessions, scope=scope, project="project")
    _, _, first = await _gemini_session(storage, scope, key="first")
    driver, _, second = await _gemini_session(storage, scope, key="second")
    tenant = UUID(scope.tenant_id)
    async with storage.read() as records:
        kept = [records.sessions[first.ref.id], records.sessions[second.ref.id]]
        agent, environment = kept[0].refs[:2]
    async with sessions.begin() as db:
        # Both sessions ran the fake's i1 on binding "b": one settled observation.
        for id_, revision in {(o.id, o.revision) for r in kept for o in r.observations.values()}:
            db.add(
                UsageObservation(
                    binding_id="b",
                    observation_id=id_,
                    revision=revision,
                    tenant_id=tenant,
                    applied={},
                )
            )
        await db.execute(
            update(GeminiRecord)
            .where(GeminiRecord.kind != "account", GeminiRecord.id != second.ref.id)
            .values(touched_at=func.now() - timedelta(days=40))
        )

    now = datetime.now(UTC)
    assert await prune_idle_records(sessions, now=now, window=WINDOW) == {"deleted": 1}
    async with sessions() as db:
        left = set((await db.execute(select(GeminiRecord.kind, GeminiRecord.id))).tuples())
    assert ("session", first.ref.id) not in left and ("session", second.ref.id) in left
    assert {agent, environment} <= left, "the other session still uses them"
    async with storage.read() as records:
        named = {creation[2] for creation in records.creations.values()}
    assert first.ref.id not in named and second.ref.id in named

    binding = kept[1].session.binding
    async with sessions.begin() as db:
        db.add(
            ProviderBindingSlot(
                binding_id="b",
                tenant_id=tenant,
                platform="discord",
                channel_id="c",
                thread_id="th",
                generation=binding.generation,
            )
        )
        await db.flush()
        db.add(
            ProviderBinding(
                binding_id="b",
                generation=binding.generation,
                tenant_id=tenant,
                provider="gemini",
                profile=binding.profile,
                binding=binding.model_dump(mode="json"),
            )
        )
        await db.execute(update(GeminiRecord).values(touched_at=func.now() - timedelta(days=40)))
    assert await prune_idle_records(sessions, now=now, window=WINDOW) == {"stubbed": 1}
    async with storage.read() as records:
        assert records.sessions[second.ref.id] == stubbed(kept[1])
    with pytest.raises(ContinuityLost):
        await driver.sessions.retrieve(scope, second.ref)

    async def idle() -> None:
        async with sessions.begin() as db:
            await db.execute(
                update(GeminiRecord).values(touched_at=func.now() - timedelta(days=40))
            )

    await idle()
    assert await prune_idle_records(sessions, now=now, window=WINDOW) == {"kept": 1}

    def undecodable(*_: object) -> None:
        raise AssertionError("an unchanged kept row is decoded again")

    with monkeypatch.context() as patch:
        patch.setattr(gemini_retention, "load_row", undecodable)
        assert await prune_idle_records(sessions, now=now, window=WINDOW) == {"kept": 1}
    async with sessions.begin() as db:
        await db.execute(delete(ProviderBinding))
        await db.execute(delete(ProviderBindingSlot))
    assert await prune_idle_records(sessions, now=now, window=WINDOW) == {"deleted": 1}, (
        "a kept row whose binding went is decided again"
    )
