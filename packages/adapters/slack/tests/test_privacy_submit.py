"""Tests for privacy_panel/submit.py.

Covers:
- evaluate_delete_submission with mismatched username: proceed=False, errors response,
  DB rows remain intact (no purge triggered)
- evaluate_delete_submission with matching username: proceed=True, update response,
  account_id and view_id populated
- run_purge_and_update: account rows deleted from DB; views.update called with the
  post-delete counts view
"""

from __future__ import annotations

import asyncio
import json
import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiohttp
import anthropic
import httpx
import pytest
import yarl
from daimon.adapters.slack.privacy_panel import submit as submit_module
from daimon.adapters.slack.privacy_panel import views
from daimon.adapters.slack.privacy_panel.submit import (
    evaluate_delete_submission,
    run_purge_and_update,
)
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.config import DoorServer
from daimon.core.errors import DaimonError, StoreError
from daimon.core.ma import SessionDeletionReport
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeResult,
    AccountPurgeUncertain,
    ErasureRecordingFailed,
    PurgeReport,
    StalePurgeConfirmation,
    purge_account,
)
from daimon.core.stores import erasure_work
from daimon.core.stores.accounts import get_account
from daimon.core.stores.identity import find_platform_principal
from daimon.testing.factories import (
    make_account,
    make_platform_principal,
    make_tenant,
    relink_platform_principal,
)
from daimon.testing.turn_fakes import deps_for
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic, list_response
from pydantic import SecretStr
from slack_sdk.errors import SlackApiError
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker


def test_paused_delete_submission_does_not_proceed() -> None:
    decision = evaluate_delete_submission({}, delete_enabled=False)
    assert not decision.proceed
    assert decision.account_id is None
    assert decision.response_payload["view"]["blocks"][0]["text"]["text"] == (
        "Deleting your account is paused during the event.\n\n"
        "Ask the team running Daimon if you need it deleted now."
    )


async def test_paused_background_handler_does_not_purge(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = MagicMock()
    runtime.settings.mcp_identity.doors = ()
    runtime.settings.privacy.delete_enabled = False
    web_client = MagicMock()
    web_client.views_update = AsyncMock()
    purge = AsyncMock()
    monkeypatch.setattr("daimon.adapters.slack.privacy_panel.submit.purge_account", purge)
    await run_purge_and_update(
        runtime,
        web_client,
        account_id=uuid.uuid4(),
        tenant_id=uuid.uuid4(),
        platform_user_id="U1",
        view_id="V1",
    )
    purge.assert_not_awaited()
    assert web_client.views_update.await_args.kwargs["view"]["blocks"][0]["text"]["text"] == (
        "Deleting your account is paused during the event.\n\n"
        "Ask the team running Daimon if you need it deleted now."
    )


_GENERIC_READ_FAILURE = (
    "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
)
_STALE_FAILURE = "Could not verify your account — nothing was deleted. Please re-open `/privacy`."
_OUTCOME_UNKNOWN = (
    "I couldn't get the result of this deletion. "
    "Please check with the person who runs this service before trying again."
)


@pytest.mark.parametrize(
    ("stage", "value", "message", "propagates"),
    [
        (
            "purge",
            ErasureRecordingFailed(
                "I couldn't save the deletion requests, so nothing was deleted. Please try again."
            ),
            "I couldn't save the deletion requests, so nothing was deleted. Please try again.",
            False,
        ),
        (
            "purge",
            AccountPurgeUncertain(
                "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again."
            ),
            "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again.",
            False,
        ),
        (
            "purge",
            AccountPurgeFailed(
                "Deleting your account didn't finish, so nothing was deleted. Try again in a minute."
            ),
            "Deleting your account didn't finish, so nothing was deleted. Try again in a minute.",
            False,
        ),
        pytest.param("account", uuid.UUID(int=2), _STALE_FAILURE, False, id="preflight-mismatch"),
        pytest.param("account", None, _STALE_FAILURE, False, id="preflight-absent"),
        pytest.param(
            "purge",
            StalePurgeConfirmation(_STALE_FAILURE),
            _STALE_FAILURE,
            False,
            id="locked-stale",
        ),
        *(
            pytest.param(
                "account", error, _GENERIC_READ_FAILURE, False, id=f"account-{type(error).__name__}"
            )
            for error in (
                ConnectionRefusedError("private database detail"),
                PoolTimeoutError("private pool detail"),
                StoreError("private store detail"),
            )
        ),
        *(
            pytest.param(
                "purge", error, _OUTCOME_UNKNOWN, False, id=f"purge-{type(error).__name__}"
            )
            for error in (
                DaimonError("private diagnostic"),
                StoreError("private diagnostic"),
                anthropic.APIConnectionError(request=httpx.Request("GET", "https://example.test")),
                SlackApiError("down", {"ok": False, "error": "ratelimited"}),
            )
        ),
        *(
            pytest.param("purge", error, _OUTCOME_UNKNOWN, True, id=f"purge-{type(error).__name__}")
            for error in (
                ConnectionRefusedError("private database detail"),
                RuntimeError("programming fault"),
                MultipleResultsFound("programming fault"),
                ExceptionGroup(
                    "mixed", [ConnectionRefusedError("private detail"), RuntimeError("bug")]
                ),
            )
        ),
        pytest.param("purge", asyncio.CancelledError(), None, True, id="purge-cancelled"),
        pytest.param(
            "receipt", aiohttp.ClientConnectionError("unavailable"), None, False, id="lost-receipt"
        ),
        pytest.param(
            "pause", aiohttp.ClientConnectionError("unavailable"), None, False, id="lost-pause"
        ),
    ],
)
async def test_slack_deletion_outcome_replaces_deleting_view(
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    value: object,
    message: str | None,
    propagates: bool,
) -> None:
    account_id = uuid.UUID(int=1)
    runtime = MagicMock()
    runtime.settings.mcp_identity.doors = ()
    runtime.settings.privacy.delete_enabled = stage != "pause"
    runtime.settings.slack = None
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)
    runtime.sessionmaker = MagicMock(return_value=session)
    web_client = MagicMock()
    web_client.views_update = AsyncMock()
    monkeypatch.setattr(views, "generate_request_id", lambda: "example-123456")
    resolve = AsyncMock(return_value=account_id)
    purge = AsyncMock(return_value=AccountPurgeResult(db=PurgeReport(accounts=1)))
    monkeypatch.setattr(submit_module, "resolve_privacy_account", resolve)
    monkeypatch.setattr(submit_module, "purge_account", purge)
    if stage == "account":
        if isinstance(value, Exception):
            resolve.side_effect = value
        else:
            resolve.return_value = value
    elif stage == "purge":
        purge.side_effect = value
    else:
        web_client.views_update.side_effect = value

    async def invoke() -> None:
        await run_purge_and_update(
            runtime,
            web_client,
            account_id=account_id,
            tenant_id=uuid.UUID(int=3),
            platform_user_id="U1",
            view_id="V1",
        )

    if propagates:
        with pytest.raises(type(value)) as caught:
            await invoke()
        assert caught.value is value
    else:
        await invoke()

    assert resolve.await_count == int(stage != "pause")
    assert purge.await_count == int(stage in ("purge", "receipt"))
    if isinstance(value, asyncio.CancelledError):
        web_client.views_update.assert_not_awaited()
        return
    web_client.views_update.assert_awaited_once()
    (edit,) = web_client.views_update.await_args_list
    assert edit.kwargs["view_id"] == "V1"
    view = edit.kwargs["view"]
    if message is not None:
        assert view["blocks"][0]["text"]["text"] == message
        assert view["blocks"][1]["type"] == "context"
        assert view["blocks"][1]["elements"][0]["text"] == "Ref 123456"
        assert view["close"]["text"] == "Close"
        assert "submit" not in view
    elif stage == "receipt":
        assert view["title"]["text"] == "✅ Account deleted"
    else:
        assert view["blocks"][0]["text"]["text"] == (
            "Deleting your account is paused during the event.\n\n"
            "Ask the team running Daimon if you need it deleted now."
        )


# ---------------------------------------------------------------------------
# Payload helpers
# ---------------------------------------------------------------------------


def _make_view_submission_payload(
    *,
    account_id: uuid.UUID,
    expected_name: str,
    typed_name: str,
    view_id: str = "V_TEST",
) -> dict[str, Any]:
    """Build a minimal view_submission payload for the privacy delete modal."""
    private_metadata = json.dumps(
        {
            "account_id": str(account_id),
            "user_name": expected_name,
            "view_id": view_id,
        },
        separators=(",", ":"),
    )
    return {
        "type": "view_submission",
        "view": {
            "id": view_id,
            "callback_id": "privacy_delete",
            "private_metadata": private_metadata,
            "state": {
                "values": {
                    "confirm_name_block": {
                        "confirm_name": {
                            "type": "plain_text_input",
                            "value": typed_name,
                        }
                    }
                }
            },
        },
        "user": {"id": "U_TEST_SUBMIT", "username": expected_name},
        "team": {"id": "T_TEST_SUBMIT"},
    }


# ---------------------------------------------------------------------------
# Tests for evaluate_delete_submission (pure)
# ---------------------------------------------------------------------------


async def test_evaluate_delete_submission_mismatch_returns_errors_and_proceed_false(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Mismatched typed name → errors response, proceed=False, no purge (rows intact)."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_SUB_01")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SUB_01",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    payload = _make_view_submission_payload(
        account_id=account.id,
        expected_name="alice",
        typed_name="bob",  # mismatch
        view_id="V_SUB_01",
    )

    decision = evaluate_delete_submission(payload)

    assert decision.proceed is False, "mismatch should return proceed=False"
    assert decision.account_id is None, "mismatch should return account_id=None"
    assert decision.view_id is None, "mismatch should return view_id=None"
    assert decision.response_payload.get("response_action") == "errors", (
        "mismatch should return response_action=errors"
    )
    assert "confirm_name_block" in (decision.response_payload.get("errors") or {}), (
        "errors dict should contain the input block_id"
    )

    # Verify DB rows are intact — evaluate_delete_submission is pure, so no purge.
    principal = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U_SUB_01"
    )
    assert principal is not None, "platform principal must still exist after a mismatch (no purge)"

    account_row = await get_account(db_session, account.id)
    assert account_row is not None, "account row must still exist after a mismatch (no purge)"


async def test_evaluate_delete_submission_match_returns_update_and_proceed_true() -> None:
    """Matching typed name → update response, proceed=True, account_id + view_id set."""
    account_id = uuid.uuid4()
    payload = _make_view_submission_payload(
        account_id=account_id,
        expected_name="alice",
        typed_name="alice",  # match
        view_id="V_SUB_MATCH",
    )

    decision = evaluate_delete_submission(payload)

    assert decision.proceed is True, "match should return proceed=True"
    assert decision.account_id == account_id, "match should return the parsed account_id"
    assert decision.view_id is not None, "match should return a view_id"
    assert decision.response_payload.get("response_action") == "update", (
        "match should return response_action=update"
    )
    # The update payload should contain a 'view' (the "Deleting..." view).
    assert "view" in decision.response_payload, (
        "update response must include a view dict (the Deleting… view)"
    )


async def test_evaluate_delete_submission_empty_typed_name_returns_errors() -> None:
    """Empty typed name is always a mismatch → errors response."""
    account_id = uuid.uuid4()
    payload = _make_view_submission_payload(
        account_id=account_id,
        expected_name="alice",
        typed_name="",  # empty
        view_id="V_EMPTY",
    )

    decision = evaluate_delete_submission(payload)

    assert decision.proceed is False, "empty typed name should return proceed=False"
    assert decision.response_payload.get("response_action") == "errors", (
        "empty typed name should return errors response"
    )


# ---------------------------------------------------------------------------
# Tests for run_purge_and_update (async, I/O)
# ---------------------------------------------------------------------------


async def test_run_purge_and_update_deletes_account_rows_and_calls_views_update(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """run_purge_and_update purges the account from DB and calls views.update."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_SUB_02")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SUB_02",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    # Fake Anthropic that returns an empty agents list (no MA sessions to delete).
    router = MARouter()

    def handle_agents_list(request: httpx.Request, match: Any) -> httpx.Response:
        return list_response([])

    router.add("GET", r"/v1/agents", handle_agents_list)
    fake_anthropic = build_fake_anthropic(router.dispatch)

    settings = MagicMock()
    settings.mcp_identity.doors = ()
    settings.slack = None
    settings.crypto.keys = (SecretStr("placeholder"),)
    runtime = SlackRuntime(
        settings=settings,
        anthropic=fake_anthropic,
        sessionmaker=db_session_factory,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub, turn path not exercised
        turn_deps=deps_for(),
    )

    await run_purge_and_update(
        runtime,
        fake_slack_web_client.client,
        account_id=account.id,
        tenant_id=tenant.id,
        platform_user_id="U_SUB_02",
        view_id="V_SUB_02_PURGE",
    )

    # DB: platform principal and account should be gone after purge.
    principal = await find_platform_principal(
        db_session, tenant_id=tenant.id, platform="slack", external_id="U_SUB_02"
    )
    assert principal is None, "run_purge_and_update must delete the platform principal row"

    account_row = await get_account(db_session, account.id)
    assert account_row is None, "run_purge_and_update must delete the account row"

    # views.update must have been called (post-delete status view).
    views_update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    assert views_update_key in fake_slack_web_client.mock.requests, (
        "run_purge_and_update must call views.update with the post-delete view"
    )


async def test_run_purge_and_update_aborts_when_account_does_not_match_submitter(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The account_id in private_metadata must be re-verified against the
    authenticated submitter. A mismatch (metadata pointing at someone else's
    account) must NOT purge — the destructive key is anchored to identity."""
    tenant = await make_tenant(db_session, platform="slack", workspace_id="T_SUB_03")
    account = await make_account(db_session, tenant=tenant)
    await make_platform_principal(
        db_session,
        platform="slack",
        external_id="U_SUB_03",
        tenant=tenant,
        account=account,
    )
    await db_session.commit()

    settings = MagicMock()
    settings.mcp_identity.doors = ()
    settings.slack = None
    settings.crypto.keys = (SecretStr("placeholder"),)
    runtime = SlackRuntime(
        settings=settings,
        anthropic=build_fake_anthropic(MARouter().dispatch),
        sessionmaker=db_session_factory,
        billing_config=None,
        http_client=MagicMock(spec=httpx.AsyncClient),
        resolver_cache=MagicMock(),  # pyright: ignore[reportArgumentType]  # stub, turn path not exercised
        turn_deps=deps_for(),
    )

    # Submitter U_SUB_03 resolves to `account`, but metadata claims a foreign id.
    foreign_account_id = uuid.uuid4()
    await run_purge_and_update(
        runtime,
        fake_slack_web_client.client,
        account_id=foreign_account_id,
        tenant_id=tenant.id,
        platform_user_id="U_SUB_03",
        view_id="V_SUB_03_ABORT",
    )

    account_row = await get_account(db_session, account.id)
    assert account_row is not None, (
        "purge must be refused when the metadata account_id does not match the "
        "account resolved from the authenticated submitter"
    )


@pytest.mark.parametrize("incomplete", [False, True])
async def test_receiver_completion_before_render_keeps_the_committed_receipt(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    incomplete: bool,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T1")
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant, account=account
        )
    runtime = MagicMock()
    runtime.sessionmaker = sm
    runtime.settings.slack = None
    runtime.settings.mcp_identity.doors = (
        DoorServer.model_validate(
            {
                "name": "records",
                "url": "https://records.example/mcp",
                "issuer": "example",
                "audience": "records",
                "workspaces": ["slack:T1"],
                "door": {"tools": [], "erasure": True},
            }
        ),
    )
    paused = asyncio.Event()
    release = asyncio.Event()

    async def provider(_sessions):
        paused.set()
        await release.wait()

    async def real_purge(**kwargs):
        return await purge_account(**kwargs, delete_provider=provider)

    monkeypatch.setattr(submit_module, "purge_account", real_purge)
    monkeypatch.setattr("daimon.core.purge.anthropic_configured", lambda _: True)
    monkeypatch.setattr(
        "daimon.core.purge.retry_account_session_delete",
        AsyncMock(
            return_value=SessionDeletionReport(failed=int(incomplete)),
        ),
    )
    monkeypatch.setattr(
        "daimon.core.purge.delete_personal_memory_stores_for_account", AsyncMock(return_value=True)
    )
    web = MagicMock(views_update=AsyncMock())
    purge = asyncio.create_task(
        run_purge_and_update(
            runtime,
            web,
            account_id=account.id,
            tenant_id=tenant.id,
            platform_user_id="U1",
            view_id="V1",
        )
    )
    try:
        async with asyncio.timeout(5):
            await paused.wait()
            async with sm.begin() as session:
                assert await get_account(session, account.id) is None
                (request_id,) = await erasure_work.pending_ids(session)
                work = await erasure_work.get_pending(session, request_id=request_id)
                assert isinstance(work, erasure_work.ErasureWorkRow)
                assert await erasure_work.apply_answer(
                    session,
                    work=work,
                    body=b'{"v":1,"op":"preview","erased":false,"counts":{"records":3}}',
                )
            async with sm.begin() as session:
                work = await erasure_work.get_pending(session, request_id=request_id)
                assert isinstance(work, erasure_work.ErasureWorkRow)
                assert await erasure_work.apply_answer(
                    session,
                    work=work,
                    body=b'{"v":1,"op":"erase","erased":true,"counts":{"records":2}}',
                )
            async with sm() as session:
                assert await erasure_work.get_pending(session, request_id=request_id) == "missing"
                assert await erasure_work.pending_ids(session) == ()
    finally:
        release.set()
        await purge
    (edit,) = web.views_update.await_args_list
    assert edit.kwargs["view_id"] == "V1"
    rendered = edit.kwargs["view"]["blocks"][2]["text"]["text"]
    assert (
        rendered.count(
            "Requests to delete your account records on connected servers were saved. "
            "This receipt confirms local deletion only. You don't need to submit the request again."
        )
        == 1
    )
    assert ("could not delete 1 chat transcript" in rendered) is incomplete
    async with sm() as session:
        assert await erasure_work.pending_ids(session) == ()


async def test_binding_changes_after_slack_preflight(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, platform="slack", workspace_id="T1")
        target = await make_account(session, tenant=tenant)
        current = await make_account(session, tenant=tenant)
        principal = await make_platform_principal(
            session, platform="slack", external_id="U1", tenant=tenant, account=target
        )
    runtime = MagicMock()
    runtime.sessionmaker = sm
    runtime.settings.mcp_identity.doors = ()
    web = MagicMock(views_update=AsyncMock())

    async def relink_then_purge(**kwargs):
        async with sm.begin() as session:
            await relink_platform_principal(session, principal=principal, account_id=current.id)
        return await purge_account(**kwargs)

    monkeypatch.setattr(submit_module, "purge_account", relink_then_purge)
    await run_purge_and_update(
        runtime,
        web,
        account_id=target.id,
        tenant_id=tenant.id,
        platform_user_id="U1",
        view_id="V1",
    )
    (edit,) = web.views_update.await_args_list
    assert edit.kwargs["view_id"] == "V1"
    assert edit.kwargs["view"]["blocks"][0]["text"]["text"] == (
        "Could not verify your account — nothing was deleted. Please re-open `/privacy`."
    )
    async with sm() as session:
        assert await get_account(session, target.id) is not None
        assert await get_account(session, current.id) is not None
        bound = await find_platform_principal(
            session, tenant_id=tenant.id, platform="slack", external_id="U1"
        )
        assert bound is not None
        assert (bound.id, bound.account_id) == (principal.id, current.id)
