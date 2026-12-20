"""Tests for privacy_panel/actions.py — the "Disconnect Slack" block action.

Covers handle_privacy_block_action's privacy_slack_disconnect branch
ordering: delete the slack_user_tokens row first, then best-effort revoke,
then views.update either way):

- Connected user: row deleted, auth.revoke attempted.
- Connected user whose auth.revoke fails: row still deleted, views.update
  still called (best-effort revoke never blocks the delete).
- No stored token: views.update reports nothing was connected.
"""

from __future__ import annotations

import asyncio
import json
import re
import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
import yarl
from cryptography.fernet import Fernet
from daimon.adapters.slack.privacy_panel import actions, views
from daimon.adapters.slack.privacy_panel.actions import (
    handle_privacy_block_action,
    handle_privacy_command,
)
from daimon.adapters.slack.runtime import SlackRuntime
from daimon.core.config import DoorServer
from daimon.core.defaults.provisioning import provision_tenant
from daimon.core.errors import StoreError
from daimon.core.github_credentials import build_multifernet, encrypt_token
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.privacy import PurgePreview, PurgePreviewRow
from daimon.core.stores.identity import find_platform_principal, get_or_create_platform_principal
from daimon.core.stores.slack_bot_tokens import upsert_slack_bot_token
from daimon.core.stores.slack_user_tokens import get_slack_user_token, upsert_slack_user_token
from daimon.core.stores.tenants import get_tenant
from daimon.testing.factories import make_tenant
from pydantic import SecretStr
from slack_sdk.errors import SlackApiError
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .harness import build_slack_runtime

_AUTH_REVOKE_PATTERN = re.compile(r"https://slack\.com/api/auth\.revoke.*")


def _build_runtime(
    fernet_key: str, db_factory: async_sessionmaker[AsyncSession], *, mintable: bool = False
) -> SlackRuntime:
    settings = MagicMock()
    settings.mcp_identity.doors = ()
    settings.features = {}  # the privacy panel reads the monitoring features
    if mintable:
        settings.slack.signing_secret = SecretStr("shh-secret")
        settings.slack.bot_display_name = "research-bot"
        settings.mcp.app_root_url = "https://mcp.example.com"
    else:
        settings.slack = None
        settings.mcp.app_root_url = None
    return build_slack_runtime(fernet_key, db_factory, anthropic=MagicMock(), settings=settings)


def _disconnect_payload(*, team_id: str, user_id: str, view_id: str) -> dict[str, Any]:
    return {
        "team": {"id": team_id},
        "user": {"id": user_id, "username": "tester"},
        "trigger_id": "TRIGGER_TEST",
        "view": {"id": view_id},
        "actions": [{"action_id": "privacy_slack_disconnect"}],
    }


async def _seed_tenant_principal_and_bot_token(
    db_factory: async_sessionmaker[AsyncSession], *, team_id: str, user_id: str, fernet_key: str
) -> None:
    fernet = build_multifernet((fernet_key,))
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    await provision_tenant(db_factory, platform="slack", workspace_id=team_id)
    async with db_factory() as s:
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        await get_or_create_platform_principal(
            s, tenant_id=tenant_id, platform="slack", external_id=user_id
        )
        await s.commit()


def _modal_action_payload(*, team_id: str, user_id: str, action_id: str) -> dict[str, Any]:
    """block_actions payload as sent from inside a modal — no top-level channel."""
    return {
        "team": {"id": team_id},
        "user": {"id": user_id, "username": "tester"},
        "trigger_id": "TRIGGER_TEST",
        "view": {"id": "V_PRIVACY_MAIN"},
        "actions": [{"action_id": action_id}],
    }


async def test_privacy_command_offers_connect_button_when_not_connected(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """/privacy for a caller with no user token must render a Connect Slack
    url button (signed connect link) — the panel is the way back after a
    disconnect, not just JIT denial hints."""
    team_id = "T_CONNECT_BTN_01"
    user_id = "U_CONNECT_BTN_01"
    fernet_key = Fernet.generate_key().decode()
    await _seed_tenant_principal_and_bot_token(
        db_session_factory, team_id=team_id, user_id=user_id, fernet_key=fernet_key
    )

    runtime = _build_runtime(fernet_key, db_session_factory, mintable=True)
    payload: dict[str, Any] = {
        "team_id": team_id,
        "user_id": user_id,
        "trigger_id": "TRIGGER_TEST",
    }

    await handle_privacy_command(runtime, payload)

    update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    update_calls = fake_slack_web_client.mock.requests.get(update_key)
    assert update_calls, "/privacy must update the loading modal with the main view"
    body: dict[str, Any] = update_calls[-1].kwargs["json"]
    buttons = [
        el
        for block in body["view"]["blocks"]
        if block["type"] == "actions"
        for el in block["elements"]
    ]
    connect_buttons = [el for el in buttons if el["action_id"] == "privacy_slack_connect"]
    assert connect_buttons, "disconnected caller must get a Connect Slack button"
    assert "/oauth/slack/connect?state=" in str(connect_buttons[0]["url"]), (
        "Connect Slack must link to the signed connect URL"
    )
    assert not any(el["action_id"] == "privacy_slack_disconnect" for el in buttons), (
        "disconnected caller must not get a Disconnect button"
    )


async def test_disconnect_result_offers_reconnect_link_when_mintable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """The post-disconnect view must offer the signed reconnect link so the
    user isn't stranded until they next hit an unreadable channel."""
    team_id = "T_RECONNECT_01"
    user_id = "U_RECONNECT_01"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))
    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        await upsert_slack_user_token(
            s,
            team_id=team_id,
            slack_user_id=user_id,
            encrypted_token=encrypt_token(fernet, "xoxp-user-test"),
            scopes="channels:history",
        )
    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        _AUTH_REVOKE_PATTERN,
        payload={"ok": True, "revoked": True},
    )

    runtime = _build_runtime(fernet_key, db_session_factory, mintable=True)
    payload = _disconnect_payload(team_id=team_id, user_id=user_id, view_id="V_RECONNECT_01")

    await handle_privacy_block_action(runtime, payload)

    update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    update_calls = fake_slack_web_client.mock.requests.get(update_key)
    assert update_calls, "disconnect must update the modal with the result view"
    body: dict[str, Any] = update_calls[-1].kwargs["json"]
    buttons = [
        el
        for block in body["view"]["blocks"]
        if block["type"] == "actions"
        for el in block["elements"]
    ]
    reconnect = [el for el in buttons if el["action_id"] == "privacy_slack_connect"]
    assert reconnect, "post-disconnect view must offer a Reconnect Slack button"
    assert "/oauth/slack/connect?state=" in str(reconnect[0]["url"]), (
        "reconnect button must link to the signed connect URL"
    )


_GENERIC_READ_FAILURE = (
    "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
)
_SCOPE_FAILURE = (
    "I couldn't check which connected servers would receive deletion requests. Please try again."
)
_STALE_FAILURE = "Could not verify your account — nothing was deleted. Please re-open `/privacy`."


def _assert_delete_failure(view: dict[str, Any], message: str) -> None:
    assert view["blocks"][0]["text"]["text"] == message
    assert [block for block in view["blocks"] if block["type"] == "context"] == [
        {"type": "context", "elements": [{"type": "mrkdwn", "text": "Ref 123456"}]}
    ]
    assert view["close"]["text"] == "Close"
    assert "submit" not in view
    assert "private_metadata" not in view


@pytest.mark.parametrize(
    ("read", "unreadable"),
    [
        ("resolve_privacy_account", False),
        ("load_purge_preview", False),
        ("account_other_providers", False),
        ("deletion_scope", False),
        (None, True),
    ],
)
async def test_delete_open_pushes_confirm_modal_onto_stack(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
    monkeypatch: pytest.MonkeyPatch,
    read: str | None,
    unreadable: bool,
) -> None:
    """Delete… is clicked inside the open privacy modal, so the confirm modal
    must be stacked with views.push — Slack answers ok to views.open from a
    modal trigger but renders nothing (observed on staging)."""
    team_id = "T_DELETE_OPEN_01"
    user_id = "U_DELETE_OPEN_01"
    fernet_key = Fernet.generate_key().decode()
    tenant_id = derive_tenant_uuid(platform="slack", workspace_id=team_id)
    if unreadable:
        async with db_session_factory.begin() as db:
            await make_tenant(db, platform="slack", workspace_id=" bad", id=tenant_id)

    await _seed_tenant_principal_and_bot_token(
        db_session_factory, team_id=team_id, user_id=user_id, fernet_key=fernet_key
    )

    async with db_session_factory.begin() as db:
        principal = await find_platform_principal(
            db, tenant_id=tenant_id, platform="slack", external_id=user_id
        )
        assert principal is not None
        if unreadable:
            stored = await get_tenant(db, tenant_id)
            assert stored is not None
            assert stored.external_id == " bad"
    runtime = _build_runtime(fernet_key, db_session_factory)
    runtime.settings.mcp_identity.doors = (
        DoorServer.model_validate(
            {
                "name": "records",
                "url": "https://records.example/mcp",
                "issuer": "example",
                "audience": "records",
                "workspaces": [f"slack:{team_id}"],
                "door": {"tools": [], "erasure": True},
            }
        ),
    )
    payload = _modal_action_payload(
        team_id=team_id, user_id=user_id, action_id="privacy_delete_open"
    )

    monkeypatch.setattr(views, "generate_request_id", lambda: "example-123456")
    push_key = ("POST", yarl.URL("https://slack.com/api/views.push"))
    open_key = ("POST", yarl.URL("https://slack.com/api/views.open"))
    update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    requests = fake_slack_web_client.mock.requests
    if read is None:
        await handle_privacy_block_action(runtime, payload)
    else:
        original = getattr(actions, read)
        entered, release = asyncio.Event(), asyncio.Event()

        async def hold_read(*args: Any, **kwargs: Any) -> Any:
            entered.set()
            await release.wait()
            return await original(*args, **kwargs)

        with monkeypatch.context() as inject:
            inject.setattr(actions, read, hold_read)
            task = asyncio.create_task(handle_privacy_block_action(runtime, payload))
            observer = asyncio.create_task(entered.wait())
            try:
                done, _ = await asyncio.wait({task, observer}, return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    await task
                    pytest.fail("handler finished before the protected read")
                assert entered.is_set()
                assert len(requests.get(push_key, ())) == 1
                assert not requests.get(open_key)
                assert not requests.get(update_key)
                loading = requests[push_key][0].kwargs["json"]
                assert loading["trigger_id"] == "TRIGGER_TEST"
                assert loading["view"]["blocks"][0]["text"]["text"] == "Loading…"
                assert "submit" not in loading["view"]
            finally:
                release.set()
                observer.cancel()
                await asyncio.gather(observer, return_exceptions=True)
                await task

    assert not requests.get(open_key)
    assert len(requests.get(push_key, ())) == 1
    assert len(requests.get(update_key, ())) == 1
    body = requests[update_key][0].kwargs["json"]
    assert body["view_id"] == "V_TEST"
    view = body["view"]
    if unreadable:
        _assert_delete_failure(view, _SCOPE_FAILURE)
        return
    assert view["callback_id"] == "privacy_delete"
    assert view["submit"]["text"] == "Delete"
    assert any(
        block["block_id"] == "confirm_name_block"
        for block in view["blocks"]
        if block["type"] == "input"
    )
    assert json.loads(view["private_metadata"]) == {
        "account_id": str(principal.account_id),
        "user_name": "tester",
        "view_id": "V_PRIVACY_MAIN",
    }
    assert (
        view["blocks"][0]["text"]["text"].count(
            "Connected servers may also have records about your account, such as sign-ins, links "
            "and search receipts. Deletion requests to those servers may finish later. "
            "Copied messages and files follow their original sources."
        )
        == 1
    )

    # Closing the child is client-side. A retry uses the parent and a new trigger.
    await handle_privacy_block_action(runtime, payload | {"trigger_id": "TRIGGER_RETRY"})
    assert len(requests[push_key]) == len(requests[update_key]) == 2
    assert requests[push_key][1].kwargs["json"]["trigger_id"] == "TRIGGER_RETRY"
    assert requests[update_key][1].kwargs["json"]["view_id"] == "V_TEST"
    assert requests[update_key][1].kwargs["json"]["view"]["callback_id"] == "privacy_delete"


@pytest.mark.parametrize(
    ("stage", "value", "message"),
    [
        pytest.param("paused", None, None, id="paused"),
        pytest.param("token", None, None, id="no-token"),
        pytest.param(
            "push",
            SlackApiError("down", {"ok": False, "error": "ratelimited"}),
            None,
            id="push-api",
        ),
        pytest.param(
            "push", aiohttp.ClientConnectionError("unavailable"), None, id="push-transport"
        ),
        pytest.param("child", {}, None, id="missing-child"),
        pytest.param("child", {"view": {"id": "V_PRIVACY_MAIN"}}, None, id="parent-as-child"),
        pytest.param("account", None, _STALE_FAILURE, id="no-account"),
        *(
            pytest.param(
                "account", error, _GENERIC_READ_FAILURE, id=f"account-{type(error).__name__}"
            )
            for error in (
                ConnectionRefusedError("private database detail"),
                PoolTimeoutError("private pool detail"),
                StoreError("private store detail"),
                RuntimeError("programming fault"),
                MultipleResultsFound("programming fault"),
                ExceptionGroup(
                    "mixed", [ConnectionRefusedError("private detail"), RuntimeError("bug")]
                ),
            )
        ),
        pytest.param("account", asyncio.CancelledError(), None, id="account-cancelled"),
        pytest.param(
            "counts",
            ConnectionRefusedError("private database detail"),
            _GENERIC_READ_FAILURE,
            id="counts",
        ),
        pytest.param(
            "providers",
            PoolTimeoutError("private pool detail"),
            _GENERIC_READ_FAILURE,
            id="providers",
        ),
        pytest.param(
            "scope",
            ConnectionRefusedError("private database detail"),
            _SCOPE_FAILURE,
            id="scope-connection",
        ),
        pytest.param("scope", StoreError("private store detail"), _SCOPE_FAILURE, id="scope-store"),
        pytest.param(
            "update",
            SlackApiError("down", {"ok": False, "error": "ratelimited"}),
            None,
            id="update-api",
        ),
        pytest.param(
            "update", aiohttp.ClientConnectionError("unavailable"), None, id="update-transport"
        ),
    ],
)
async def test_delete_open_finishes_only_the_pushed_view(
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    value: object,
    message: str | None,
) -> None:
    runtime = MagicMock()
    runtime.settings.privacy.delete_enabled = stage != "paused"
    runtime.settings.slack = None
    runtime.settings.mcp_identity.doors = ()
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=session)
    session.__aexit__ = AsyncMock(return_value=None)
    runtime.sessionmaker = MagicMock(return_value=session)
    client = MagicMock()
    client.views_push = AsyncMock(return_value={"view": {"id": "V_CHILD"}})
    client.views_update = AsyncMock()
    client.views_open = AsyncMock()
    client.chat_postEphemeral = AsyncMock()
    monkeypatch.setattr(
        actions, "resolve_web_client", AsyncMock(return_value=None if stage == "token" else client)
    )
    monkeypatch.setattr(views, "generate_request_id", lambda: "example-123456")
    empty = PurgePreviewRow(count=0, example=None)
    preview = PurgePreview(
        linked_principals=empty,
        principal_links=empty,
        routines=empty,
        user_configs=empty,
        account=PurgePreviewRow(count=1, example=None),
        user_skills=empty,
        github_user_links=empty,
        mcp_tokens=empty,
        slack_user_tokens=empty,
        slack_turn_contexts=empty,
        credential_requests=empty,
        wizard_sessions=empty,
        message_feedback=empty,
        support_escalations=empty,
    )
    reads = {
        "account": AsyncMock(return_value=uuid.UUID(int=1)),
        "counts": AsyncMock(return_value=preview),
        "providers": AsyncMock(return_value=()),
        "scope": AsyncMock(return_value=("Connected server records may take longer.",)),
    }
    for name, read in zip(
        (
            "resolve_privacy_account",
            "load_purge_preview",
            "account_other_providers",
            "deletion_scope",
        ),
        reads.values(),
        strict=True,
    ):
        monkeypatch.setattr(actions, name, read)
    if stage == "push":
        client.views_push.side_effect = value
    elif stage == "child":
        client.views_push.return_value = value
    elif stage == "update":
        client.views_update.side_effect = value
    elif stage in reads:
        if isinstance(value, BaseException):
            reads[stage].side_effect = value
        else:
            reads[stage].return_value = value

    payload = _modal_action_payload(
        team_id="T_TEST", user_id="U_TEST", action_id="privacy_delete_open"
    )
    if isinstance(
        value, (RuntimeError, MultipleResultsFound, ExceptionGroup, asyncio.CancelledError)
    ):
        with pytest.raises(type(value)) as caught:
            await handle_privacy_block_action(runtime, payload)
        assert caught.value is value
    else:
        await handle_privacy_block_action(runtime, payload)

    client.views_open.assert_not_awaited()
    client.chat_postEphemeral.assert_not_awaited()
    if stage == "token":
        client.views_push.assert_not_awaited()
    else:
        client.views_push.assert_awaited_once()
        loading = client.views_push.await_args.kwargs["view"]
        assert loading["blocks"][0]["text"]["text"] == (
            "Deleting your account is paused during the event.\n\n"
            "Ask the team running Daimon if you need it deleted now."
            if stage == "paused"
            else "Loading…"
        )
        assert "submit" not in loading

    if stage in ("paused", "token", "push", "child"):
        assert not any(read.await_count for read in reads.values())
        client.views_update.assert_not_awaited()
        return
    reached = list(reads) if stage == "update" else list(reads)[: list(reads).index(stage) + 1]
    assert [name for name, read in reads.items() if read.await_count] == reached
    if isinstance(value, asyncio.CancelledError):
        client.views_update.assert_not_awaited()
        return
    client.views_update.assert_awaited_once()
    assert client.views_update.await_args.kwargs["view_id"] == "V_CHILD"
    if message is not None:
        _assert_delete_failure(client.views_update.await_args.kwargs["view"], message)


async def test_export_pushes_summary_modal_not_ephemeral(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """Export is clicked inside the privacy modal, which carries no channel —
    the summary must be pushed as a modal, not chat.postEphemeral into a
    channel id the payload doesn't have."""
    team_id = "T_EXPORT_01"
    user_id = "U_EXPORT_01"
    fernet_key = Fernet.generate_key().decode()
    await _seed_tenant_principal_and_bot_token(
        db_session_factory, team_id=team_id, user_id=user_id, fernet_key=fernet_key
    )

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _modal_action_payload(team_id=team_id, user_id=user_id, action_id="privacy_export")

    await handle_privacy_block_action(runtime, payload)

    push_key = ("POST", yarl.URL("https://slack.com/api/views.push"))
    ephemeral_key = ("POST", yarl.URL("https://slack.com/api/chat.postEphemeral"))
    push_calls = fake_slack_web_client.mock.requests.get(push_key)
    assert push_calls, "export summary must be pushed as a modal"
    assert ephemeral_key not in fake_slack_web_client.mock.requests, (
        "modal payloads have no channel — chat.postEphemeral cannot work here"
    )
    body: dict[str, Any] = push_calls[0].kwargs["json"]
    view_text = str(body["view"]["blocks"][0]["text"]["text"])
    assert "Privacy export" in view_text, "pushed modal must carry the export summary"


async def test_export_with_no_account_pushes_no_data_modal(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A caller with no daimon account still gets a pushed result modal."""
    team_id = "T_EXPORT_02"
    user_id = "U_EXPORT_02"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))
    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        # Intentionally no principal/account.

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _modal_action_payload(team_id=team_id, user_id=user_id, action_id="privacy_export")

    await handle_privacy_block_action(runtime, payload)

    push_key = ("POST", yarl.URL("https://slack.com/api/views.push"))
    push_calls = fake_slack_web_client.mock.requests.get(push_key)
    assert push_calls, "no-account export must still push a result modal"
    body: dict[str, Any] = push_calls[0].kwargs["json"]
    view_text = str(body["view"]["blocks"][0]["text"]["text"])
    assert "You have no daimon account." in view_text


async def test_disconnect_deletes_row_and_revokes(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A connected user's token row is deleted and auth.revoke is attempted."""
    team_id = "T_DISCONNECT_01"
    user_id = "U_DISCONNECT_01"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        await upsert_slack_user_token(
            s,
            team_id=team_id,
            slack_user_id=user_id,
            encrypted_token=encrypt_token(fernet, "xoxp-user-test"),
            scopes="channels:history",
        )

    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        _AUTH_REVOKE_PATTERN,
        payload={"ok": True, "revoked": True},
    )

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _disconnect_payload(team_id=team_id, user_id=user_id, view_id="V_DISCONNECT_01")

    await handle_privacy_block_action(runtime, payload)

    async with db_session_factory() as s:
        assert await get_slack_user_token(s, team_id=team_id, slack_user_id=user_id) is None, (
            "disconnect must delete the stored token row"
        )

    revoke_calls = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "GET" and url.path == "/api/auth.revoke"
        for req in reqs
    ]
    assert len(revoke_calls) == 1, "revoke is attempted exactly once"

    views_update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    assert views_update_key in fake_slack_web_client.mock.requests, (
        "disconnect must update the modal view with the result"
    )


async def test_disconnect_deletes_row_even_when_revoke_fails(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """A failing auth.revoke must not block the row delete or the views.update."""
    team_id = "T_DISCONNECT_02"
    user_id = "U_DISCONNECT_02"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        await upsert_slack_user_token(
            s,
            team_id=team_id,
            slack_user_id=user_id,
            encrypted_token=encrypt_token(fernet, "xoxp-user-test"),
            scopes="channels:history",
        )

    fake_slack_web_client.mock.get(  # pyright: ignore[reportUnknownMemberType]
        _AUTH_REVOKE_PATTERN,
        payload={"ok": False, "error": "invalid_auth"},
    )

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _disconnect_payload(team_id=team_id, user_id=user_id, view_id="V_DISCONNECT_02")

    await handle_privacy_block_action(runtime, payload)

    async with db_session_factory() as s:
        assert await get_slack_user_token(s, team_id=team_id, slack_user_id=user_id) is None, (
            "row must be deleted even when the best-effort revoke fails"
        )

    views_update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    assert views_update_key in fake_slack_web_client.mock.requests, (
        "views.update must still be called when revoke fails"
    )


async def test_disconnect_fernet_build_failure_still_updates_view(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """build_multifernet can raise ValueError (e.g. a misconfigured empty key
    set) for the best-effort revoke's own fernet build — that must be caught
    by the same suppress as a failed auth.revoke, not escape and skip the
    delete's views.update."""
    team_id = "T_DISCONNECT_04"
    user_id = "U_DISCONNECT_04"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        await upsert_slack_user_token(
            s,
            team_id=team_id,
            slack_user_id=user_id,
            encrypted_token=encrypt_token(fernet, "xoxp-user-test"),
            scopes="channels:history",
        )

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _disconnect_payload(team_id=team_id, user_id=user_id, view_id="V_DISCONNECT_04")

    with patch(
        "daimon.adapters.slack.privacy_panel.actions.build_multifernet",
        side_effect=ValueError("settings.crypto.keys is empty"),
    ):
        await handle_privacy_block_action(runtime, payload)

    async with db_session_factory() as s:
        assert await get_slack_user_token(s, team_id=team_id, slack_user_id=user_id) is None, (
            "row must be deleted even when the fernet build for revoke fails"
        )

    revoke_calls = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "GET" and url.path == "/api/auth.revoke"
        for req in reqs
    ]
    assert revoke_calls == [], "revoke is never attempted when the fernet build fails first"

    views_update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    assert views_update_key in fake_slack_web_client.mock.requests, (
        "views.update must still be called when the fernet build raises ValueError"
    )


async def test_disconnect_with_no_row_reports_nothing_connected(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    fake_slack_web_client: Any,
) -> None:
    """With no stored token, views.update reports nothing was connected and no
    revoke is attempted."""
    team_id = "T_DISCONNECT_03"
    user_id = "U_DISCONNECT_03"
    fernet_key = Fernet.generate_key().decode()
    fernet = build_multifernet((fernet_key,))

    async with db_session_factory() as s, s.begin():
        await upsert_slack_bot_token(
            s, team_id=team_id, encrypted_token=encrypt_token(fernet, "xoxb-test")
        )
        # Intentionally no slack_user_tokens row.

    runtime = _build_runtime(fernet_key, db_session_factory)
    payload = _disconnect_payload(team_id=team_id, user_id=user_id, view_id="V_DISCONNECT_03")

    await handle_privacy_block_action(runtime, payload)

    revoke_calls = [
        req
        for (method, url), reqs in fake_slack_web_client.mock.requests.items()
        if method == "GET" and url.path == "/api/auth.revoke"
        for req in reqs
    ]
    assert revoke_calls == [], "no token means no revoke attempt"

    views_update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    update_calls = fake_slack_web_client.mock.requests.get(views_update_key)
    assert update_calls, "disconnect must still update the modal view"
    body: dict[str, Any] = update_calls[0].kwargs["json"]
    view_text = str(body["view"]["blocks"][0]["text"]["text"])
    assert "Nothing to disconnect" in view_text, (
        "views.update body must report that nothing was connected"
    )


async def test_privacy_command_replaces_loading_modal_with_error_on_failure(
    fake_slack_web_client: Any,
) -> None:
    """A DaimonError from account resolution must reach the boundary and
    replace the Loading… modal, not escape to the background-task logger."""
    from unittest.mock import AsyncMock

    from daimon.core.errors import DaimonError

    runtime = MagicMock()
    runtime.settings.mcp_identity.doors = ()
    payload: dict[str, Any] = {
        "team_id": "T_PRIVACY_ERR",
        "user_id": "U_PRIVACY_ERR",
        "channel_id": "C_PRIVACY_ERR",
        "trigger_id": "TRIGGER_TEST",
    }

    with (
        patch(
            "daimon.adapters.slack.privacy_panel.actions.resolve_web_client",
            new_callable=AsyncMock,
            return_value=fake_slack_web_client.client,
        ),
        patch(
            "daimon.adapters.slack.privacy_panel.actions.resolve_privacy_account",
            new_callable=AsyncMock,
            side_effect=DaimonError("identity store unavailable"),
        ),
    ):
        await handle_privacy_command(runtime, payload)

    update_key = ("POST", yarl.URL("https://slack.com/api/views.update"))
    update_calls = fake_slack_web_client.mock.requests.get(update_key)
    assert update_calls, "the Loading… modal must be replaced after account resolution fails"
    body: dict[str, Any] = update_calls[-1].kwargs["json"]
    assert body["view"]["title"]["text"] == "Privacy"
    blocks = body["view"]["blocks"]
    assert blocks[0]["text"]["text"] == (
        "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
    )
    assert blocks[1]["type"] == "context", "the ref is drawn small"
    assert blocks[1]["elements"][0]["text"].startswith("Ref ")
    assert len(blocks[1]["elements"][0]["text"]) == len("Ref ") + 6
    assert "identity store unavailable" not in str(body["view"]), "exception text stays in the logs"
