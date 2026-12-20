"""The `privacy` panel, driven through the real SDK route: command, export, confirmed delete.

Only the outbound Bot Framework transport and MA are faked.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import anthropic
import httpx
import pytest
from daimon.adapters.teams import privacy_panel as panel_module
from daimon.adapters.teams.http_service import TeamsHttpService
from daimon.adapters.teams.identity import DENIED
from daimon.adapters.teams.privacy_card import (
    no_data_card,
    panel_card,
    post_delete_card,
)
from daimon.adapters.teams.privacy_panel import DELETE_PAUSED, DELETING, NAME_MISMATCH
from daimon.core.config import DoorServer, MicrosoftAccountsSettings
from daimon.core.errors import DaimonError, StoreError
from daimon.core.ma import SessionDeletionReport
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeResult,
    AccountPurgeUncertain,
    AccountPurgeWithPendingMemory,
    ChatConfirmation,
    ErasureRecordingFailed,
    PurgeReport,
    StalePurgeConfirmation,
    purge_account,
)
from daimon.core.stores import accounts, erasure_work
from daimon.core.stores import microsoft_user_tokens as microsoft_tokens
from daimon.core.stores.identity import find_platform_principal, get_or_create_platform_principal
from daimon.testing.factories import relink_platform_principal
from mux.testing.drivers.anthropic.ma import build_fake_anthropic, make_fake_ma_handler
from pydantic import HttpUrl, SecretStr
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker
from structlog.testing import capture_logs
from structlog.typing import EventDict

from .conftest import (
    AAD_OBJECT_ID,
    CONVERSATION_ID,
    ENTRA_TENANT_ID,
    OTHER_AAD_OBJECT_ID,
    USER_NAME,
    TeamsApiFake,
    assert_card_renders,
    assert_teams_accepts,
    build_teams_runtime,
    make_card_action,
    make_message_activity,
    post_activity,
    running_service,
    settle,
)

pytestmark = pytest.mark.usefixtures("entra_env", "stub_bot_token", "provisioned_tenant")
TENANT = derive_tenant_uuid(platform="teams", workspace_id=ENTRA_TENANT_ID)
POLICY_URL = "https://example.com/privacy"
NAME = USER_NAME


def test_terms_button_follows_the_policy_only_when_given() -> None:
    """Terms is an open-url action after Policy; without a terms page the card is unchanged."""
    with_terms = panel_card(bot="daimon", policy_url=POLICY_URL, terms_url="https://example.com/t")
    bare = panel_card(bot="daimon", policy_url=POLICY_URL)

    def urls(card: object) -> list[tuple[str, str]]:
        actions = card.model_dump(by_alias=True)["body"][-1]["actions"]  # pyright: ignore[reportAttributeAccessIssue]
        return [(a["title"], a["url"]) for a in actions if a["type"] == "Action.OpenUrl"]

    assert urls(with_terms) == [
        ("📄 Policy", POLICY_URL),
        ("📜 Terms", "https://example.com/t"),
    ], "Policy then Terms"
    assert urls(bare) == [("📄 Policy", POLICY_URL)], "no Terms while unset"


def test_paused_panel_keeps_policy_and_export() -> None:
    rendered = json.dumps(
        panel_card(bot="daimon", policy_url=POLICY_URL, delete_enabled=False).model_dump(),
        ensure_ascii=False,
    )
    assert "📄 Policy" in rendered
    assert "📤 Export" in rendered
    assert "🗑 Delete" not in rendered


async def test_paused_delete_action_preserves_account(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    account_id = str(await _account(db_session_factory, AAD_OBJECT_ID))
    runtime = build_teams_runtime(db_session_factory)
    runtime.settings.privacy.delete_enabled = False
    async with running_service(runtime, teams_api_fake) as service:
        response = await post_activity(
            service, _click("confirm_delete", account=account_id, confirm_name=NAME)
        )
    assert response["value"] == DELETE_PAUSED
    assert await _has_principal(db_session_factory, AAD_OBJECT_ID)


_MEMORY_WARNING = (
    "We could not confirm deletion of all your personal memories "
    "from Anthropic. Ask the person who runs research-bot to check."
)


@pytest.mark.parametrize(
    ("failed", "upstream_error", "expected"),
    [
        (0, False, "Your research-bot account has been deleted."),
        (1, False, "We could not delete 1 chat transcript from Anthropic."),
        (3, False, "We could not delete 3 chat transcripts from Anthropic."),
        (0, True, "We could not confirm deletion of all chat transcripts from Anthropic."),
        (3, True, "We could not confirm deletion of all chat transcripts from Anthropic."),
    ],
)
@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("memory_pending", [False, True])
def test_post_delete_card_copy(
    failed: int, upstream_error: bool, expected: str, queued: bool, memory_pending: bool
) -> None:
    result_type = AccountPurgeWithPendingMemory if memory_pending else AccountPurgeResult
    card = post_delete_card(
        result_type(
            db=PurgeReport(accounts=1),
            receiver_cleanup_queued=queued,
            sessions=SessionDeletionReport(deleted=2, failed=failed, upstream_error=upstream_error),
        ),
        bot="research-bot",
    )
    lines = [item["text"] for item in card.model_dump()["body"] if item.get("text")]
    rendered = "\n".join(lines)
    assert lines[0] == (
        "⚠ Deletion incomplete"
        if failed or upstream_error or memory_pending
        else "✅ Account deleted"
    )
    assert lines.count("✓ 2 conversation transcript(s) deleted from Anthropic") == 1
    assert lines.count(_MEMORY_WARNING) == int(memory_pending)
    assert rendered.count(expected) == 1
    if failed or upstream_error:
        assert (
            "Your research-bot account was deleted, but chat transcript deletion is incomplete."
            in rendered
        )
        assert (
            "Ask the person who runs research-bot to check and help remove them."
            if upstream_error
            else "You do not need to retry while research-bot keeps trying."
        ) in rendered
        if memory_pending:
            assert rendered.index(expected) < rendered.index(_MEMORY_WARNING)
    else:
        assert "chat transcript deletion is incomplete" not in rendered
        assert "We could not confirm deletion of all chat transcripts" not in rendered
        assert "You can start again by using research-bot." in rendered
    assert "Usage records are retained" in rendered
    assert "send privacy to retry" not in rendered
    if upstream_error:
        assert "We could not delete 3 chat transcripts" not in rendered
    receipt = (
        "Requests to delete your account records on connected servers were saved. "
        "This receipt confirms local deletion only. You don't need to submit the request again."
    )
    assert rendered.count(receipt) == int(queued)
    if queued:
        assert rendered.index(receipt) < rendered.index("Usage records are retained")

    if memory_pending:
        assert rendered.index(_MEMORY_WARNING) < rendered.index("Usage records are retained")
        if queued:
            assert rendered.index(_MEMORY_WARNING) < rendered.index(receipt)


def test_no_account_card_copy() -> None:
    assert "You have no research-bot account." in json.dumps(
        no_data_card("research-bot").model_dump()
    )


def _running(
    db_factory: async_sessionmaker[AsyncSession],
    fake: TeamsApiFake,
    *,
    doors: tuple[DoorServer, ...] = (),
) -> AbstractAsyncContextManager[TeamsHttpService]:
    runtime = build_teams_runtime(
        db_factory,
        anthropic=build_fake_anthropic(make_fake_ma_handler()).with_options(max_retries=0),
    )
    runtime.settings.privacy_policy_url = HttpUrl(POLICY_URL)
    runtime.settings.mcp_identity.doors = doors
    return running_service(runtime, fake)


def _click(op: str, *, user: str = AAD_OBJECT_ID, **extra: str) -> dict[str, object]:
    return make_card_action("privacy", op, user=user, **extra)


async def _account(db_factory: async_sessionmaker[AsyncSession], user: str) -> uuid.UUID:
    async with db_factory.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=user
        )
    return principal.account_id


async def _has_principal(db_factory: async_sessionmaker[AsyncSession], user: str) -> bool:
    async with db_factory() as session:
        principal = await find_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=user
        )
    return principal is not None


async def test_command_without_data_says_so_and_creates_nothing(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    async with _running(db_session_factory, teams_api_fake) as service:
        await post_activity(service, make_message_activity(text="privacy"))
        await service.turns.drain(timeout=30)
        export = await post_activity(service, _click("export"))

    assert "You have no daimon account." in json.dumps(teams_api_fake.activity_requests[-1].body)
    assert "You have no daimon account." in json.dumps(export)
    assert not await _has_principal(db_session_factory, AAD_OBJECT_ID), "the read is read-only"


async def test_command_shows_holdings_and_export_summarises_them(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    await _account(db_session_factory, AAD_OBJECT_ID)
    async with _running(db_session_factory, teams_api_fake) as service:
        await post_activity(service, make_message_activity(text="privacy"))
        await service.turns.drain(timeout=30)
        export = await post_activity(service, _click("export"))

    panel = json.dumps(teams_api_fake.activity_requests[-1].body, ensure_ascii=False)
    assert "🔒 Your data" in panel and "Anthropic stores your agents" in panel, (
        "the panel says who stores what; the categories are the policy's"
    )
    assert POLICY_URL in panel and "Action.OpenUrl" in panel, "the policy opens as a link"
    assert "holds: 1 linked account" in json.dumps(export), "export shows the summary"


_SCOPE_FAILURE = (
    "I couldn't check which connected servers would receive deletion requests. Please try again."
)
_STALE_FAILURE = "Could not verify your account, so nothing was deleted. Please send privacy again."
_OUTCOME_UNKNOWN = (
    "I couldn't get the result of this deletion. "
    "Please check with the person who runs this service before trying again."
)


def _privacy_invoke(
    op: str,
    *,
    user: str = AAD_OBJECT_ID,
    variant: str = "ordinary",
    action: dict[str, Any] | None = None,
    **data: str,
) -> dict[str, Any]:
    payload = _click(op, user=user, **data)
    payload["from"]["name"] = "user-1"
    if variant == "no-reply":
        del payload["replyToId"]
    elif variant == "old":
        payload["timestamp"] = "2020-01-01T00:00:00Z"
    if action is not None:
        payload["value"]["action"] = action
    return payload


def _card_text(card: dict[str, Any]) -> list[str]:
    return [item["text"] for item in card["body"] if item.get("type") == "TextBlock"]


type FailureTrace = tuple[MagicMock, list[EventDict]]


@pytest.fixture
def failure_trace(monkeypatch: pytest.MonkeyPatch) -> Iterator[FailureTrace]:
    request_id = MagicMock(side_effect=["example-ab12cd", "other-654321"])
    monkeypatch.setattr(panel_module, "bound_request_id", request_id)
    with capture_logs() as logs:
        yield request_id, logs


def _assert_failure(
    card: dict[str, Any],
    message: str,
    trace: FailureTrace,
    *,
    phase: str,
    error_type: str,
) -> None:
    request_id, logs = trace
    lines = _card_text(card)
    assert lines == ["🔒 Privacy", message, "Ref AB12CD"]
    request_id.assert_called_once_with()
    rendered = [entry for entry in logs if entry["event"] == "error.rendered"]
    assert len(rendered) == 1
    assert rendered[0] == {
        "event": "error.rendered",
        "log_level": "warning",
        "rid": "example-ab12cd",
        "ref": lines[2].removeprefix("Ref "),
        "phase": phase,
        "error_type": error_type,
    }


def _card_actions(card: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {
        action["title"]: action
        for item in card["body"]
        if item.get("type") == "ActionSet"
        for action in item["actions"]
    }


def _assert_back_only(card: dict[str, Any]) -> dict[str, Any]:
    actions = [action for item in card["body"] for action in item.get("actions", ())]
    assert len(actions) == 1
    (action,) = actions
    assert action["title"] == "Back"
    assert action["verb"] == "privacy"
    assert action["data"] == {"action": "privacy", "op": "refresh"}
    return action


@pytest.mark.parametrize(
    ("variant", "case", "error"),
    [
        *(
            pytest.param(variant, branch, error, id=f"{variant}-{branch}-{type(error).__name__}")
            for variant in ("ordinary", "no-reply", "old")
            for branch, error in (
                ("working", None),
                ("delete", StoreError("private store detail")),
                ("delete", ConnectionRefusedError("private database detail")),
                ("confirm_delete", StoreError("private store detail")),
                ("confirm_delete", ConnectionRefusedError("private database detail")),
            )
        ),
        *(
            pytest.param(denial, action, None, id=f"{denial}-{action}")
            for denial in ("other-tenant", "no-sender", "foreign-sender", "no-actor")
            for action in ("delete", "confirm_delete", "refresh")
        ),
    ],
)
async def test_delete_asks_for_the_typed_name_and_refuses_a_mismatch(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    failure_trace: FailureTrace,
    variant: str,
    case: str,
    error: Exception | None,
) -> None:
    account_id = str(await _account(db_session_factory, AAD_OBJECT_ID))
    await _connect_microsoft(db_session_factory)
    purge = AsyncMock(side_effect=AssertionError("inline control invoked purge"))
    monkeypatch.setattr(panel_module, "purge_account", purge)
    if variant == "old":
        send = teams_api_fake.send

        async def reject_old_edit(context: Any, next_call: Any) -> httpx.Response:
            if context.method == "PUT":
                pytest.fail("an inline control attempted to edit an old activity")
            return await send(context, next_call)

        monkeypatch.setattr(teams_api_fake, "send", reject_old_edit)

    async with _running(db_session_factory, teams_api_fake) as service:

        async def invoke(op: str, action: dict[str, Any] | None = None, **data: str) -> Any:
            activity = _privacy_invoke(op, variant=variant, action=action, **data)
            if variant == "other-tenant":
                activity["conversation"]["tenantId"] = str(uuid.UUID(int=42))
            elif variant == "no-sender":
                del activity["from"]["aadObjectId"]
            elif variant == "foreign-sender":
                activity["from"]["tenantId"] = str(uuid.UUID(int=42))
            response = await post_activity(service, activity)
            assert not [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
            purge.assert_not_awaited()
            return response["value"]

        async def inline_card(op: str, action: dict[str, Any] | None = None, **data: str) -> Any:
            card = await invoke(op, action, **data)
            assert_card_renders(card)
            return card

        if variant in ("other-tenant", "no-sender", "foreign-sender", "no-actor"):
            if variant == "no-actor":
                monkeypatch.setattr(panel_module, "card_actor", AsyncMock(return_value=None))
            value = await invoke(case, account=account_id, confirm_name="user-1")
            assert value == DENIED
            return

        if case == "working":
            confirm = await inline_card("delete")
            assert "Type 'user-1' to confirm" in json.dumps(confirm)
            assert set(_card_actions(confirm)) == {"Delete", "Cancel"}
            typo_action = _card_actions(confirm)["Delete"]
            typo_action["data"]["confirm_name"] = "wrong-user"
            wrong = await inline_card("confirm_delete", typo_action)
            assert NAME_MISMATCH in _card_text(wrong)
            assert set(_card_actions(wrong)) == {"Delete", "Cancel"}
        else:
            if case == "confirm_delete":
                confirm = await inline_card("delete")
                typo_action = _card_actions(confirm)["Delete"]
                typo_action["data"]["confirm_name"] = "wrong-user"
            else:
                typo_action = None
            with monkeypatch.context() as inject:
                inject.setattr(panel_module, "deletion_scope", AsyncMock(side_effect=error))
                failed = await inline_card(case, typo_action)
                _assert_failure(
                    failed,
                    _SCOPE_FAILURE,
                    failure_trace,
                    phase="teams.privacy.preview",
                    error_type=type(error).__name__,
                )
                back = _assert_back_only(failed)
                panel = await inline_card("refresh", back)
                assert {
                    "📄 Policy",
                    "📤 Export",
                    "🔌 Disconnect Microsoft",
                    "🗑 Delete…",
                } <= _card_actions(panel).keys()
                exported = await inline_card("export", _card_actions(panel)["📤 Export"])
                assert "daimon holds: 1 linked account, 1 saved Microsoft account" in _card_text(
                    exported
                )
                panel = await inline_card("refresh", _assert_back_only(exported))
            wrong = await inline_card("delete", _card_actions(panel)["🗑 Delete…"])
            assert "Type 'user-1' to confirm" in json.dumps(wrong)

        restored = await inline_card("refresh", _card_actions(wrong)["Cancel"])
        assert {
            "📄 Policy",
            "📤 Export",
            "🔌 Disconnect Microsoft",
            "🗑 Delete…",
        } <= _card_actions(restored).keys()

    assert await _has_principal(db_session_factory, AAD_OBJECT_ID)


@pytest.mark.parametrize("confirm_name", ["user-1", "wrong-user"])
async def test_a_forwarded_confirmation_deletes_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    failure_trace: FailureTrace,
    confirm_name: str,
) -> None:
    victim = str(await _account(db_session_factory, AAD_OBJECT_ID))
    clicker = str(await _account(db_session_factory, OTHER_AAD_OBJECT_ID))
    preview = AsyncMock(side_effect=AssertionError("stale confirmation read the preview"))
    purge = AsyncMock(side_effect=AssertionError("stale confirmation invoked purge"))
    monkeypatch.setattr(panel_module, "purge_account", purge)
    async with _running(db_session_factory, teams_api_fake) as service:
        with monkeypatch.context() as inject:
            inject.setattr(panel_module, "collect_purge_preview", preview)
            response = await post_activity(
                service,
                _privacy_invoke(
                    "confirm_delete",
                    user=OTHER_AAD_OBJECT_ID,
                    account=victim,
                    confirm_name=confirm_name,
                ),
            )
        preview.assert_not_awaited()
        stale = response["value"]
        assert_card_renders(stale)
        _assert_failure(
            stale,
            _STALE_FAILURE,
            failure_trace,
            phase="teams.privacy.confirm",
            error_type="StalePurgeConfirmation",
        )
        response = await post_activity(
            service,
            _privacy_invoke("refresh", user=OTHER_AAD_OBJECT_ID, action=_assert_back_only(stale)),
        )
        panel = response["value"]
        assert_card_renders(panel)
        response = await post_activity(
            service,
            _privacy_invoke(
                "delete", user=OTHER_AAD_OBJECT_ID, action=_card_actions(panel)["🗑 Delete…"]
            ),
        )
        confirmation = response["value"]
        assert_card_renders(confirmation)
        assert _card_actions(confirmation)["Delete"]["data"]["account"] == clicker

    assert not [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    purge.assert_not_awaited()
    assert await _has_principal(db_session_factory, AAD_OBJECT_ID), "the owner keeps their data"
    assert await _has_principal(db_session_factory, OTHER_AAD_OBJECT_ID), "so does the clicker"


async def test_a_confirmed_delete_purges_and_edits_the_card_in_place(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    account_id = await _account(sm, AAD_OBJECT_ID)
    doors = (
        DoorServer.model_validate(
            {
                "name": "records",
                "url": "https://records.example/mcp",
                "issuer": "example",
                "audience": "records",
                "workspaces": [f"teams:{ENTRA_TENANT_ID}"],
                "door": {"tools": [], "erasure": True},
            }
        ),
    )
    async with _running(sm, teams_api_fake, doors=doors) as service:
        preview = await post_activity(service, _click("delete"))
        assert (
            json.dumps(preview).count(
                "Connected servers may also have records about your account, such as sign-ins, links "
                "and search receipts. Deletion requests to those servers may finish later. "
                "Copied messages and files follow their original sources."
            )
            == 1
        )
        response = await post_activity(
            service, _click("confirm_delete", account=str(account_id), confirm_name=NAME)
        )
        await service.turns.drain(timeout=10)

    assert DELETING in json.dumps(response, ensure_ascii=False), "the click answers at once"
    [edit] = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    assert edit.url.endswith("/activities/m-7"), "the outcome replaces the confirmation card"
    body = json.dumps(edit.body)
    assert "account removed" in body, "the outcome lists what went"
    assert (
        body.count(
            "Requests to delete your account records on connected servers were saved. "
            "This receipt confirms local deletion only. You don't need to submit the request again."
        )
        == 1
    )
    assert not await _has_principal(sm, AAD_OBJECT_ID), "the account is purged"
    async with sm() as session:
        assert len(await erasure_work.for_account(session, account_id=account_id)) == 1


async def test_teams_binding_changes_before_background_purge(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        principal = await get_or_create_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=AAD_OBJECT_ID
        )
    target = principal.account_id
    current = await _account(sm, OTHER_AAD_OBJECT_ID)

    async def relink_before_purge(**kwargs):
        async with sm.begin() as writer:
            await relink_platform_principal(writer, principal=principal, account_id=current)
        return await purge_account(**kwargs)

    monkeypatch.setattr(panel_module, "purge_account", relink_before_purge)
    async with _running(sm, teams_api_fake) as service:
        await post_activity(
            service, _click("confirm_delete", account=str(target), confirm_name=NAME)
        )
        await service.turns.drain(timeout=10)
    [edit] = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    assert edit.url.endswith("/activities/m-7")
    assert (
        "Could not verify your account, so nothing was deleted. Please send privacy again."
        in json.dumps(edit.body)
    )
    async with sm() as session:
        assert await accounts.account_exists(session, account_id=target)
        assert await accounts.account_exists(session, account_id=current)
        bound = await find_platform_principal(
            session, tenant_id=TENANT, platform="teams", external_id=AAD_OBJECT_ID
        )
        assert bound is not None
        assert (bound.id, bound.account_id) == (principal.id, current)


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (
            ErasureRecordingFailed(
                "I couldn't save the deletion requests, so nothing was deleted. Please try again."
            ),
            "I couldn't save the deletion requests, so nothing was deleted. Please try again.",
        ),
        (
            AccountPurgeUncertain(
                "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again."
            ),
            "I couldn't confirm whether your account was deleted. Please check with the person who runs this service before trying again.",
        ),
        (
            AccountPurgeFailed(
                "Deleting your account didn't finish, so nothing was deleted. Try again in a minute."
            ),
            "Deleting your account didn't finish, so nothing was deleted. Try again in a minute.",
        ),
        (StalePurgeConfirmation(_STALE_FAILURE), _STALE_FAILURE),
        (DaimonError("private diagnostic"), _OUTCOME_UNKNOWN),
        (
            anthropic.APIConnectionError(request=httpx.Request("GET", "https://example.test")),
            _OUTCOME_UNKNOWN,
        ),
    ],
    ids=["recording", "uncertain", "exhausted", "stale", "domain", "provider"],
)
async def test_teams_deletion_outcome_edits_original_activity(
    db_session_factory: async_sessionmaker[AsyncSession],
    teams_api_fake: TeamsApiFake,
    monkeypatch: pytest.MonkeyPatch,
    failure_trace: FailureTrace,
    error: Exception,
    message: str,
) -> None:
    account = await _account(db_session_factory, AAD_OBJECT_ID)
    purge = AsyncMock(side_effect=error)
    monkeypatch.setattr(panel_module, "purge_account", purge)
    async with _running(db_session_factory, teams_api_fake) as service:
        response = await post_activity(
            service, _privacy_invoke("confirm_delete", account=str(account), confirm_name="user-1")
        )
        deleting = response["value"]
        assert_card_renders(deleting)
        assert "Deleting…" in "\n".join(_card_text(deleting))
        await settle(service.turns)
        [edit] = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
        assert edit.url.endswith("/activities/m-7")
        assert_teams_accepts(edit)
        card = edit.body["attachments"][0]["content"]
        _assert_failure(
            card,
            message,
            failure_trace,
            phase="teams.privacy.purge",
            error_type=type(error).__name__,
        )
        back = _assert_back_only(card)
        if isinstance(error, AccountPurgeUncertain):
            refreshed = await post_activity(service, _privacy_invoke("refresh", action=back))
            assert_card_renders(refreshed["value"])
            assert "🗑 Delete…" in _card_actions(refreshed["value"])
    [restored_edit] = [r for r in teams_api_fake.activity_requests if r.method == "PUT"]
    assert restored_edit is edit
    purge.assert_awaited_once()
    assert await _has_principal(db_session_factory, AAD_OBJECT_ID)


@pytest.mark.parametrize(
    ("case", "error"),
    [
        pytest.param("pause", None, id="paused"),
        pytest.param("purge", ConnectionRefusedError("private database detail"), id="raw"),
        pytest.param("purge", RuntimeError("programming fault"), id="programming"),
        pytest.param("purge", MultipleResultsFound("programming fault"), id="multiple-results"),
        pytest.param(
            "purge",
            ExceptionGroup(
                "mixed", [ConnectionRefusedError("private detail"), RuntimeError("bug")]
            ),
            id="mixed",
        ),
        pytest.param("purge", asyncio.CancelledError(), id="cancelled"),
        pytest.param("delivery", httpx.ConnectError("unavailable"), id="delivery"),
    ],
)
async def test_background_delete_preserves_pause_faults_and_delivery(
    db_session_factory: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
    failure_trace: FailureTrace,
    case: str,
    error: BaseException | None,
) -> None:
    runtime = build_teams_runtime(
        db_session_factory,
        anthropic=build_fake_anthropic(make_fake_ma_handler()).with_options(max_retries=0),
    )
    runtime.settings.privacy.delete_enabled = case != "pause"
    panel = panel_module.PrivacyPanel(runtime, spawn=MagicMock())
    ctx = MagicMock()
    ctx.activity.reply_to_id = "m-7"
    ctx.activity.conversation.conversation_type = "personal"
    ctx.send = AsyncMock(side_effect=error if case == "delivery" else None)
    purge = AsyncMock(
        return_value=AccountPurgeResult(db=PurgeReport(accounts=1)),
        side_effect=error if case == "purge" else None,
    )
    monkeypatch.setattr(panel_module, "purge_account", purge)
    confirmation = ChatConfirmation(TENANT, "teams", AAD_OBJECT_ID)

    async def invoke() -> None:
        await panel._purge(ctx, uuid.UUID(int=1), "research-bot", confirmation)

    if case == "purge":
        with pytest.raises(type(error)) as caught:
            await invoke()
        assert caught.value is error
    else:
        await invoke()

    assert purge.await_count == int(case != "pause")
    if case != "purge" or isinstance(error, asyncio.CancelledError):
        request_id, logs = failure_trace
        request_id.assert_not_called()
        assert not [entry for entry in logs if entry["event"] == "error.rendered"]
    if isinstance(error, asyncio.CancelledError):
        ctx.send.assert_not_awaited()
        return
    ctx.send.assert_awaited_once()
    edit = ctx.send.await_args.args[0].model_dump(by_alias=True, exclude_none=True)
    assert edit["id"] == "m-7"
    card = edit["attachments"][0]["content"]
    assert_card_renders(card)
    if case == "delivery":
        assert _card_text(card)[0] == "✅ Account deleted"
        return
    if case == "pause":
        assert _card_text(card) == [
            "🔒 Privacy",
            "Deleting your account is paused during the event.\n\n"
            "Ask the team running Daimon if you need it deleted now.",
        ]
    else:
        _assert_failure(
            card,
            _OUTCOME_UNKNOWN,
            failure_trace,
            phase="teams.privacy.purge",
            error_type=type(error).__name__,
        )
    _assert_back_only(card)


async def _connect_microsoft(db_factory: async_sessionmaker[AsyncSession]) -> None:
    async with db_factory.begin() as session:
        await microsoft_tokens.upsert_microsoft_user_token(
            session,
            tenant_id=TENANT,
            user_id=AAD_OBJECT_ID,
            encrypted_refresh_token=b"ct",
            scopes="User.Read",
            now=datetime.now(UTC),
        )


async def test_disconnect_microsoft_shows_when_connected_and_deletes_the_token(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    await _account(db_session_factory, AAD_OBJECT_ID)
    await _connect_microsoft(db_session_factory)
    runtime = build_teams_runtime(
        db_session_factory, anthropic=build_fake_anthropic(make_fake_ma_handler())
    )
    runtime.settings.microsoft_accounts = MicrosoftAccountsSettings(
        client_id="app-1", client_secret=SecretStr("s"), tenant_id=ENTRA_TENANT_ID
    )
    async with running_service(runtime, teams_api_fake) as service:
        panel = await post_activity(service, _click("refresh"))
        other = await post_activity(
            service, _click("disconnect_microsoft", user=OTHER_AAD_OBJECT_ID)
        )
        async with db_session_factory() as session:
            kept = await microsoft_tokens.count_microsoft_user_tokens(
                session, tenant_id=TENANT, user_id=AAD_OBJECT_ID
            )
        done = await post_activity(service, _click("disconnect_microsoft"))
        after = await post_activity(service, _click("refresh"))

    assert "Disconnect Microsoft" in json.dumps(panel, ensure_ascii=False), (
        "a connected person must see Disconnect Microsoft"
    )
    assert "Microsoft disconnected" in json.dumps(other, ensure_ascii=False) and kept == 1, (
        "another person's click must only ever touch their own connection"
    )
    assert "Microsoft disconnected" in json.dumps(done, ensure_ascii=False), "say it is done"
    async with db_session_factory() as session:
        left = await microsoft_tokens.count_microsoft_user_tokens(
            session, tenant_id=TENANT, user_id=AAD_OBJECT_ID
        )
    assert left == 0, "disconnecting must delete the stored refresh token"
    assert "Disconnect Microsoft" not in json.dumps(after, ensure_ascii=False), (
        "the button goes once nothing is connected"
    )


async def test_disconnect_microsoft_follows_the_saved_account_not_the_settings(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    """Without the settings the card is unchanged, unless an account is still saved."""
    await _account(db_session_factory, AAD_OBJECT_ID)
    runtime = build_teams_runtime(
        db_session_factory, anthropic=build_fake_anthropic(make_fake_ma_handler())
    )
    runtime.settings.microsoft_accounts = MicrosoftAccountsSettings()
    async with running_service(runtime, teams_api_fake) as service:
        plain = await post_activity(service, _click("refresh"))
        await _connect_microsoft(db_session_factory)
        saved = await post_activity(service, _click("refresh"))

    assert "Microsoft" not in json.dumps(plain, ensure_ascii=False), (
        "the panel must not mention Microsoft when nothing is saved"
    )
    assert "Disconnect Microsoft" in json.dumps(saved, ensure_ascii=False), (
        "an account saved before the settings were removed must stay removable"
    )


async def test_a_click_from_another_organisation_is_refused(
    db_session_factory: async_sessionmaker[AsyncSession], teams_api_fake: TeamsApiFake
) -> None:
    await _account(db_session_factory, AAD_OBJECT_ID)
    click = _click("export")
    click["conversation"] = {"id": CONVERSATION_ID, "tenantId": str(uuid.UUID(int=99))}
    async with _running(db_session_factory, teams_api_fake) as service:
        response = await post_activity(service, click)

    assert response["value"] == DENIED, "an unverified clicker sees nothing"


def test_the_panel_and_the_confirm_put_a_blank_line_between_lines() -> None:
    from daimon.adapters.teams.privacy_card import confirm_card, panel_card
    from daimon.core.privacy import PurgePreview, PurgePreviewRow

    panel = panel_card(bot="Daimon", policy_url=POLICY_URL).model_dump(by_alias=True)
    title, *lines, actions = panel["body"]
    assert title["text"] == "🔒 Your data"
    assert [(b["text"], b.get("spacing")) for b in lines] == [
        (
            "Daimon stores your linked accounts, routines and settings. "
            "Saved GitHub keys are encrypted.",
            "Medium",
        ),
        ("Anthropic stores your agents and their conversations.", "Medium"),
    ], "two lines, each a blank line's gap below the one before"
    assert actions.get("spacing") == "Medium", "the buttons get their own gap too"

    zero = PurgePreviewRow(count=0, example=None)
    preview = PurgePreview.model_validate(dict.fromkeys(PurgePreview.model_fields, zero))
    confirm = confirm_card(preview, account_id=uuid.uuid4(), name="Ada", bot="Daimon").model_dump(
        by_alias=True
    )
    assert [b.get("text") for b in confirm["body"][1:3]] == [
        "This deletes Daimon's records about you and tries to delete your conversations "
        "stored at Anthropic.",
        "Shared agents and their memory stay, and other people may keep using them.",
    ], "the confirm opens on what Delete removes and what stays"
    assert "Session transcripts" not in json.dumps(confirm), "transcripts do not stay"
