from __future__ import annotations

import asyncio
import re
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from anthropic import APIStatusError, AsyncAnthropic
from anthropic.types.beta import (
    BetaManagedAgentsAgent,
    BetaManagedAgentsSession,
)
from anthropic.types.beta.sessions import (
    BetaManagedAgentsAgentMessageEvent,
    BetaManagedAgentsSessionEndTurn,
    BetaManagedAgentsSessionRequiresAction,
    BetaManagedAgentsSessionRetriesExhausted,
    BetaManagedAgentsSessionStatusIdleEvent,
    BetaManagedAgentsTextBlock,
    BetaManagedAgentsUserMessageEvent,
)
from daimon.core.defaults.metadata import (
    MA_METADATA_KEY_WORKSPACE,
    MA_METADATA_VALUE_WORKSPACE_DISPOSABLE,
)
from daimon.core.errors import DaimonError
from daimon.core.ma import (
    WORKSPACE_SENTINEL_AGENT_NAME,
    delete_entire_workspace_for_testing,
    delete_sessions_for_account,
    find_workspace_disposable_sentinel,
    interrupt_orphaned_session,
    terminal_stop_reason,
    update_agent_with_version_retry,
)
from daimon.testing.ma_models import ma_agent
from mux.contracts.ids import Scope
from mux.testing.drivers.anthropic.ma import (
    MARouter,
    build_fake_anthropic,
    build_no_retry_anthropic,
    list_response,
)
from mux.testing.drivers.anthropic.ma_models import ma_session


def _user_message(event_id: str, text: str) -> BetaManagedAgentsUserMessageEvent:
    return BetaManagedAgentsUserMessageEvent(
        id=event_id,
        type="user.message",
        processed_at=datetime(2026, 4, 21, tzinfo=UTC),
        content=[BetaManagedAgentsTextBlock(type="text", text=text)],
    )


def _agent_message(event_id: str, text: str) -> BetaManagedAgentsAgentMessageEvent:
    return BetaManagedAgentsAgentMessageEvent(
        id=event_id,
        type="agent.message",
        processed_at=datetime(2026, 4, 21, tzinfo=UTC),
        content=[BetaManagedAgentsTextBlock(type="text", text=text)],
    )


def _idle(event_id: str, stop: str = "end_turn") -> BetaManagedAgentsSessionStatusIdleEvent:
    stop_reason: (
        BetaManagedAgentsSessionEndTurn
        | BetaManagedAgentsSessionRequiresAction
        | BetaManagedAgentsSessionRetriesExhausted
    )
    if stop == "end_turn":
        stop_reason = BetaManagedAgentsSessionEndTurn(type="end_turn")
    elif stop == "retries_exhausted":
        stop_reason = BetaManagedAgentsSessionRetriesExhausted(type="retries_exhausted")
    elif stop == "requires_action":
        stop_reason = BetaManagedAgentsSessionRequiresAction(type="requires_action", event_ids=[])
    else:
        raise ValueError(f"unknown stop reason: {stop!r}")
    return BetaManagedAgentsSessionStatusIdleEvent(
        id=event_id,
        type="session.status_idle",
        processed_at=datetime(2026, 4, 21, tzinfo=UTC),
        stop_reason=stop_reason,
    )


def test_terminal_stop_reason_returns_end_turn_on_idle_end_turn() -> None:
    event = _idle("sevt_1", stop="end_turn")
    assert terminal_stop_reason(event) == "end_turn"


def test_terminal_stop_reason_returns_requires_action_on_idle_paused() -> None:
    event = _idle("sevt_2", stop="requires_action")
    # requires_action is reported; callers decide whether to treat it as terminal
    assert terminal_stop_reason(event) == "requires_action"


def test_terminal_stop_reason_returns_none_on_non_idle_event() -> None:
    event = _user_message("sevt_3", "hi")
    assert terminal_stop_reason(event) is None


# ---------------------------------------------------------------------------
# delete_sessions_for_account tests
# ---------------------------------------------------------------------------


def _make_session(
    session_id: str,
    agent_id: str,
    account_id: uuid.UUID | None,
    extra_meta: dict[str, str] | None = None,
) -> BetaManagedAgentsSession:
    """Build a minimal BetaManagedAgentsSession for transport-level fakes."""
    meta: dict[str, str] = {}
    if account_id is not None:
        meta["daimon_account"] = str(account_id)
    if extra_meta:
        meta.update(extra_meta)
    return ma_session(
        id=session_id,
        agent_id=agent_id,
        environment_id="env_test123",
        metadata=meta,
        created_at=datetime.now(UTC),
    )


def _make_agent(agent_id: str, tenant_id: uuid.UUID) -> BetaManagedAgentsAgent:
    """Build a minimal BetaManagedAgentsAgent for transport-level fakes."""
    return ma_agent(id=agent_id, name="test-agent", metadata={"daimon_tenant": str(tenant_id)})


def _build_delete_sessions_client(
    tenant_id: uuid.UUID,
    agents: list[BetaManagedAgentsAgent],
    sessions_by_agent: dict[str, list[BetaManagedAgentsSession]],
    delete_status_by_session: dict[str, int] | None = None,
    deleted: list[str] | None = None,
) -> Any:
    """Build a transport-level client for delete_sessions_for_account tests.

    delete_status_by_session maps session_id -> HTTP status for DELETE responses.
    Absent entries default to 200 (success). `deleted` collects the session ids
    a DELETE succeeded for.
    """
    delete_statuses = delete_status_by_session or {}

    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([a.model_dump(mode="json") for a in agents])

    def handle_sessions_list(request: httpx.Request, match: Any) -> httpx.Response:
        agent_id = request.url.params.get("agent_id", "")
        sessions = sessions_by_agent.get(agent_id, [])
        return list_response([s.model_dump(mode="json") for s in sessions])

    def handle_session_delete(request: httpx.Request, match: Any) -> httpx.Response:
        session_id = match.group(1)
        status = delete_statuses.get(session_id, 200)
        if status == 200:
            if deleted is not None:
                deleted.append(session_id)
            return httpx.Response(200, json={"id": session_id, "type": "session_deleted"})
        return httpx.Response(
            status,
            json={"type": "error", "error": {"type": "api_error", "message": "server error"}},
        )

    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/sessions", handle_sessions_list)
    router.add("DELETE", r"/v1/sessions/([^/]+)", handle_session_delete)
    return build_fake_anthropic(router.dispatch)


async def test_delete_sessions_for_account_deletes_exactly_target_sessions_across_two_agents() -> (
    None
):
    """3 sessions tagged for target account across 2 agents; 2 for a different account are skipped."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    other_account_id = uuid.uuid4()

    agent1 = _make_agent("agent_1", tenant_id)
    agent2 = _make_agent("agent_2", tenant_id)

    sessions_by_agent: dict[str, list[BetaManagedAgentsSession]] = {
        "agent_1": [
            _make_session("sesn_t1", "agent_1", account_id),
            _make_session("sesn_t2", "agent_1", account_id),
            _make_session("sesn_other1", "agent_1", other_account_id),
        ],
        "agent_2": [
            _make_session("sesn_t3", "agent_2", account_id),
            _make_session("sesn_other2", "agent_2", other_account_id),
        ],
    }

    deleted_ids: list[str] = []

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([agent1.model_dump(mode="json"), agent2.model_dump(mode="json")])

    def handle_sessions_list(request: httpx.Request, match: Any) -> httpx.Response:
        agent_id = request.url.params.get("agent_id", "")
        sessions = sessions_by_agent.get(agent_id, [])
        return list_response([s.model_dump(mode="json") for s in sessions])

    def handle_session_delete(request: httpx.Request, match: Any) -> httpx.Response:
        session_id = match.group(1)
        deleted_ids.append(session_id)
        return httpx.Response(200, json={"id": session_id, "type": "session_deleted"})

    router = MARouter()
    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/sessions", handle_sessions_list)
    router.add("DELETE", r"/v1/sessions/([^/]+)", handle_session_delete)
    client = build_fake_anthropic(router.dispatch)

    from daimon.core.ma import SessionDeletionReport

    result = await delete_sessions_for_account(client, tenant_id=tenant_id, account_id=account_id)

    assert isinstance(result, SessionDeletionReport), "must return SessionDeletionReport"
    assert result.deleted == 3, "should delete exactly 3 sessions tagged for target account"
    assert result.failed == 0, "no failures expected"
    assert sorted(deleted_ids) == ["sesn_t1", "sesn_t2", "sesn_t3"], (
        "only the 3 target sessions must be deleted; different-account sessions must survive"
    )


async def test_delete_sessions_for_account_counts_failed_session_without_aborting_others() -> None:
    """One session whose DELETE returns 500 is counted as failed; other sessions are still deleted."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()

    agent = _make_agent("agent_1", tenant_id)
    sessions: list[BetaManagedAgentsSession] = [
        _make_session("sesn_ok1", "agent_1", account_id),
        _make_session("sesn_fail", "agent_1", account_id),
        _make_session("sesn_ok2", "agent_1", account_id),
    ]
    client = _build_delete_sessions_client(
        tenant_id,
        [agent],
        {"agent_1": sessions},
        delete_status_by_session={"sesn_fail": 500},
    )

    result = await delete_sessions_for_account(client, tenant_id=tenant_id, account_id=account_id)

    assert result.deleted == 2, "2 successful deletes (ok1 + ok2)"
    assert result.failed == 1, "1 failed delete (sesn_fail with 500)"


async def test_delete_sessions_for_account_treats_404_delete_as_deleted_not_failed() -> None:
    """A session whose DELETE returns 404 (already gone) is counted as deleted (idempotent re-run)."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()

    agent = _make_agent("agent_1", tenant_id)
    sessions: list[BetaManagedAgentsSession] = [
        _make_session("sesn_gone", "agent_1", account_id),
        _make_session("sesn_present", "agent_1", account_id),
    ]
    client = _build_delete_sessions_client(
        tenant_id,
        [agent],
        {"agent_1": sessions},
        delete_status_by_session={"sesn_gone": 404},
    )

    result = await delete_sessions_for_account(client, tenant_id=tenant_id, account_id=account_id)

    assert result.deleted == 2, "404 is treated as already-gone, so both sessions count as deleted"
    assert result.failed == 0, "404 is not a failure"


async def test_delete_sessions_for_account_reaches_sessions_left_in_the_previous_workspace() -> (
    None
):
    """After a deployment moves Anthropic workspaces, older sessions exist only in
    the previous one: they are found there, a 404 from the current key is retried
    there, and only a 404 from both counts as already gone."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    gone_from_both = {"sesn_old": 404, "sesn_pending": 404, "sesn_gone": 404}
    current_deleted: list[str] = []
    previous_deleted: list[str] = []
    current = _build_delete_sessions_client(
        tenant_id,
        [_make_agent("agent_new", tenant_id)],
        {"agent_new": [_make_session("sesn_new", "agent_new", account_id)]},
        delete_status_by_session=gone_from_both,
        deleted=current_deleted,
    )
    previous = _build_delete_sessions_client(
        tenant_id,
        [_make_agent("agent_old", tenant_id)],
        {"agent_old": [_make_session("sesn_old", "agent_old", account_id)]},
        delete_status_by_session={"sesn_new": 404, "sesn_gone": 404},
        deleted=previous_deleted,
    )

    result = await delete_sessions_for_account(
        current,
        tenant_id=tenant_id,
        account_id=account_id,
        pending_session_ids={"sesn_pending", "sesn_gone"},
        legacy_anthropic=previous,
    )

    assert current_deleted == ["sesn_new"], "a current session is deleted with the current key"
    assert sorted(previous_deleted) == ["sesn_old", "sesn_pending"], (
        "a session listed only in, or known only to, the previous workspace is deleted there"
    )
    assert (result.deleted, result.failed) == (4, 0), "a 404 from both is already gone"


async def test_delete_sessions_for_account_returns_zero_counts_when_no_matching_sessions() -> None:
    """With no sessions tagged for the target account, returns SessionDeletionReport(deleted=0, failed=0)."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    other_account_id = uuid.uuid4()

    agent = _make_agent("agent_1", tenant_id)
    sessions: list[BetaManagedAgentsSession] = [
        _make_session("sesn_other", "agent_1", other_account_id),
    ]
    client = _build_delete_sessions_client(tenant_id, [agent], {"agent_1": sessions})

    result = await delete_sessions_for_account(client, tenant_id=tenant_id, account_id=account_id)

    assert result.deleted == 0, "no matching sessions means deleted=0"
    assert result.failed == 0, "no matching sessions means failed=0"


async def test_privacy_delete_includes_sessions_of_archived_tenant_agents() -> None:
    """A removed agent's old transcripts still belong to the person requesting deletion."""
    tenant_id = uuid.uuid4()
    account_id = uuid.uuid4()
    archived_agent = _make_agent("agent_archived", tenant_id)
    old_session = _make_session("sesn_archived", archived_agent.id, account_id)
    deleted_ids: list[str] = []
    router = MARouter()

    def agents(request: httpx.Request, match: Any) -> httpx.Response:
        # MA excludes archived agents unless include_archived=true is requested.
        included = request.url.params.get("include_archived") == "true"
        return list_response([archived_agent.model_dump(mode="json")] if included else [])

    def sessions(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([old_session.model_dump(mode="json")])

    def delete_session(request: httpx.Request, match: Any) -> httpx.Response:
        deleted_ids.append(match.group(1))
        return httpx.Response(200, json={"id": match.group(1), "type": "session_deleted"})

    router.add("GET", r"/v1/agents", agents)
    router.add("GET", r"/v1/sessions", sessions)
    router.add("DELETE", r"/v1/sessions/([^/]+)", delete_session)
    client = build_fake_anthropic(router.dispatch)

    result = await delete_sessions_for_account(client, tenant_id=tenant_id, account_id=account_id)

    assert result.deleted == 1
    assert deleted_ids == ["sesn_archived"]


# ---------------------------------------------------------------------------
# update_agent_with_version_retry tests
# ---------------------------------------------------------------------------


def _conflict_response() -> httpx.Response:
    """Return an httpx.Response shaped like MA's 409 stale-version conflict."""
    return httpx.Response(
        409,
        json={
            "type": "error",
            "error": {
                "type": "invalid_request_error",
                "message": "Concurrent modification detected. Please fetch the latest version and retry.",
            },
        },
    )


async def test_update_agent_with_version_retry_refetches_once_when_first_update_conflicts() -> None:
    """On first update returning 409, helper retrieves fresh agent and retries exactly once.

    Router: GET /v1/agents/{id} returns the agent (tracked for retrieve count);
    POST /v1/agents/{id} returns 409 on call 1, 200 on call 2.
    Assert: result is the updated agent, retrieve called twice, update called twice.
    """
    now = datetime.now(UTC)
    agent_id = "agent_test123"
    agent_payload = ma_agent(
        id=agent_id, name="test-agent", system="original", created_at=now
    ).model_dump(mode="json")
    updated_payload = {**agent_payload, "system": "updated", "version": 2}

    retrieve_count = 0
    update_count = 0

    def handle_retrieve(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        nonlocal retrieve_count
        retrieve_count += 1
        return httpx.Response(200, json=agent_payload)

    def handle_update(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        nonlocal update_count
        update_count += 1
        if update_count == 1:
            return _conflict_response()
        return httpx.Response(200, json=updated_payload)

    router = MARouter()
    router.add("GET", r"/v1/agents/[^/]+", handle_retrieve)
    router.add("POST", r"/v1/agents/[^/]+", handle_update)
    client = build_no_retry_anthropic(router)

    async def apply_update(agent: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        return await client.beta.agents.update(agent.id, version=agent.version, system="updated")

    result = await update_agent_with_version_retry(client, agent_id, apply_update)

    assert result.system == "updated", "result must be the updated agent from the second attempt"
    assert retrieve_count == 2, "must retrieve the agent twice (initial + after conflict)"
    assert update_count == 2, "must attempt the update twice (first conflict + successful retry)"


async def test_update_agent_with_version_retry_reraises_when_error_is_not_conflict() -> None:
    """Non-conflict APIStatusError (e.g. 400) propagates immediately without retry.

    Update returns 400 once; assert the SDK error propagates and only one update attempted.
    """
    now = datetime.now(UTC)
    agent_id = "agent_test456"
    agent_payload = ma_agent(
        id=agent_id, name="test-agent", system="original", created_at=now
    ).model_dump(mode="json")

    update_count = 0

    def handle_retrieve(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=agent_payload)

    def handle_update(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        nonlocal update_count
        update_count += 1
        return httpx.Response(
            400,
            json={
                "type": "error",
                "error": {"type": "invalid_request_error", "message": "bad request"},
            },
        )

    router = MARouter()
    router.add("GET", r"/v1/agents/[^/]+", handle_retrieve)
    router.add("POST", r"/v1/agents/[^/]+", handle_update)
    client = build_no_retry_anthropic(router)

    async def apply_update(agent: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        return await client.beta.agents.update(agent.id, version=agent.version, system="bad")

    with pytest.raises(APIStatusError) as exc_info:
        await update_agent_with_version_retry(client, agent_id, apply_update)

    assert exc_info.value.status_code == 400, (
        "non-conflict error must propagate with original status"
    )
    assert update_count == 1, "must not retry on non-conflict errors"


async def test_update_agent_with_version_retry_propagates_second_conflict() -> None:
    """When both update attempts return 409, the second conflict propagates.

    Router returns conflict on both calls; assert ConflictError propagates
    after exactly two update attempts.
    """
    now = datetime.now(UTC)
    agent_id = "agent_test789"
    agent_payload = ma_agent(
        id=agent_id, name="test-agent", system="original", created_at=now
    ).model_dump(mode="json")

    update_count = 0

    def handle_retrieve(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json=agent_payload)

    def handle_update(request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        nonlocal update_count
        update_count += 1
        return _conflict_response()

    router = MARouter()
    router.add("GET", r"/v1/agents/[^/]+", handle_retrieve)
    router.add("POST", r"/v1/agents/[^/]+", handle_update)
    client = build_no_retry_anthropic(router)

    async def apply_update(agent: BetaManagedAgentsAgent) -> BetaManagedAgentsAgent:
        return await client.beta.agents.update(agent.id, version=agent.version, system="retry")

    with pytest.raises(APIStatusError) as exc_info:
        await update_agent_with_version_retry(client, agent_id, apply_update)

    assert exc_info.value.status_code == 409, "second conflict must propagate as 409"
    assert update_count == 2, "must attempt exactly two updates before propagating"


# ---------------------------------------------------------------------------
# delete_entire_workspace_for_testing sentinel guard tests
# ---------------------------------------------------------------------------


def _build_workspace_nuke_client(
    agents: list[BetaManagedAgentsAgent],
    seen: list[tuple[str, str]],
) -> AsyncAnthropic:
    """Transport-level client covering every endpoint the nuke can touch.

    Appends `(method, path)` to `seen` for every request so a test can assert
    that NOTHING mutating was issued. Every mutating route is registered so an
    unwanted call shows up in `seen` rather than as an unrouted-request error.
    """
    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([a.model_dump(mode="json") for a in agents])

    def handle_empty_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([])

    def handle_agent_archive(request: httpx.Request, match: Any) -> httpx.Response:
        archived = next(a for a in agents if a.id == match.group(1))
        return httpx.Response(200, json=archived.model_dump(mode="json"))

    def handle_environment_delete(request: httpx.Request, match: Any) -> httpx.Response:
        return httpx.Response(200, json={"id": match.group(1), "type": "environment_deleted"})

    router.add("GET", r"/v1/agents", handle_agents_list)
    router.add("GET", r"/v1/skills", handle_empty_list)
    router.add("GET", r"/v1/environments", handle_empty_list)
    router.add("POST", r"/v1/agents/([^/]+)/archive", handle_agent_archive)
    router.add("DELETE", r"/v1/environments/([^/]+)", handle_environment_delete)

    def record_then_dispatch(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        return router.dispatch(request)

    return build_fake_anthropic(record_then_dispatch)


async def test_delete_entire_workspace_raises_and_touches_nothing_when_sentinel_is_absent() -> None:
    tenant_agent = ma_agent(
        id="agent_tenant", name="someone-elses-agent", metadata={"daimon_tenant": str(uuid.uuid4())}
    )
    seen: list[tuple[str, str]] = []
    client = _build_workspace_nuke_client([tenant_agent], seen)

    with pytest.raises(DaimonError) as exc_info:
        await delete_entire_workspace_for_testing(
            client, i_understand_this_destroys_all_tenants=True
        )

    assert "not marked disposable" in str(exc_info.value), (
        "the refusal must say why it refused, not just that it failed"
    )
    assert "daimon.testing.mark_disposable" in str(exc_info.value), (
        "the refusal must name the command that marks a workspace disposable"
    )
    assert [m for m, _ in seen] == ["GET"], f"an unmarked workspace must see reads only, got {seen}"


async def test_delete_entire_workspace_archives_other_agents_but_spares_sentinel() -> None:
    sentinel = ma_agent(
        id="agent_sentinel",
        name=WORKSPACE_SENTINEL_AGENT_NAME,
        metadata={MA_METADATA_KEY_WORKSPACE: MA_METADATA_VALUE_WORKSPACE_DISPOSABLE},
    )
    disposable_agent = ma_agent(
        id="agent_disposable", name="scratch-agent", metadata={"daimon_tenant": str(uuid.uuid4())}
    )
    seen: list[tuple[str, str]] = []
    client = _build_workspace_nuke_client([sentinel, disposable_agent], seen)

    await delete_entire_workspace_for_testing(client, i_understand_this_destroys_all_tenants=True)

    archived_paths = [path for method, path in seen if method == "POST"]
    assert archived_paths == ["/v1/agents/agent_disposable/archive"], (
        f"only the non-sentinel agent may be archived, got {archived_paths}"
    )


async def test_find_workspace_disposable_sentinel_returns_none_when_no_agent_carries_the_marker() -> (
    None
):
    plain_agent = ma_agent(
        id="agent_plain", name="plain-agent", metadata={"daimon_tenant": str(uuid.uuid4())}
    )
    seen: list[tuple[str, str]] = []
    client = _build_workspace_nuke_client([plain_agent], seen)

    assert await find_workspace_disposable_sentinel(client) is None, (
        "a tenant agent without the workspace marker must not count as a sentinel"
    )


async def test_interrupt_orphaned_session_gives_up_after_its_timeout() -> None:
    """The boot sweeps hold turn admission while this runs; an MA endpoint
    that never answers must be cut off by the call's own bound, retries
    included, and reported as not interrupted rather than raised."""

    async def _never_answers(_request: httpx.Request) -> httpx.Response:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")  # pragma: no cover

    anthropic = AsyncAnthropic(
        api_key="test",
        max_retries=8,
        http_client=httpx.AsyncClient(
            transport=httpx.MockTransport(_never_answers), base_url="https://api.anthropic.com"
        ),
    )

    async with asyncio.timeout(5):
        interrupted = await interrupt_orphaned_session(
            anthropic,
            session_id="sesn_hung",
            scope=Scope(
                tenant_id=str(uuid.uuid4()),
                account_id=str(uuid.uuid4()),
                principal_id="daimon",
                authorization_id="test-orphan-sweep",
            ),
            timeout_s=0.05,
        )

    assert interrupted is False
