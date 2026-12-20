"""DeleteConfirmModal tests: typed-username branching, purge call, log shape."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.checks import resolve_tenant_for_interaction
from daimon.adapters.discord.privacy_panel import modal as modal_module
from daimon.adapters.discord.privacy_panel.modal import DeleteConfirmModal
from daimon.adapters.discord.privacy_panel.read import resolve_privacy_account
from daimon.core.config import DoorServer
from daimon.core.discord_card import component_text
from daimon.core.errors import DaimonError, StoreError
from daimon.core.ma import SessionDeletionReport
from daimon.core.purge import (
    AccountPurgeFailed,
    AccountPurgeResult,
    AccountPurgeUncertain,
    ChatConfirmation,
    ErasureRecordingFailed,
    PurgeReport,
    StalePurgeConfirmation,
    purge_account,
)
from daimon.core.stores import accounts, erasure_work
from daimon.testing.factories import make_account, make_platform_principal, make_tenant
from discord.ext import commands
from sqlalchemy.exc import MultipleResultsFound
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .conftest import GUILD_ID, TENANT_ID, USER_ID, _make_runtime


def _assert_notice_sent(send: Any, text: str) -> None:
    """The one call to `send` was a private card with exactly `text` and no embed."""
    (call,) = send.call_args_list
    assert "embed" not in call.kwargs and call.kwargs["ephemeral"] is True
    assert "\n".join(component_text(call.kwargs["view"].to_components())) == text


_ACCOUNT_ID = uuid.UUID(int=301)


def _make_modal(
    *, user_name: str = "user-1", account_id: uuid.UUID = _ACCOUNT_ID
) -> DeleteConfirmModal:
    return DeleteConfirmModal(
        runtime=_make_runtime(),
        tenant_id=TENANT_ID,
        allowed_user_id=USER_ID,
        account_id=account_id,
        user_name=user_name,
    )


async def test_paused_modal_does_not_purge(monkeypatch: pytest.MonkeyPatch) -> None:
    modal = _make_modal()
    modal.runtime.settings.privacy.delete_enabled = False
    purge = AsyncMock()
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.purge_account", purge)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    _assert_notice_sent(
        interaction.response.send_message,
        "Deleting your account is paused during the event.\n\n"
        "Ask the team running Daimon if you need it deleted now.",
    )
    purge.assert_not_awaited()


def _make_interaction_with_response() -> MagicMock:
    interaction = MagicMock()
    interaction.client = MagicMock(spec=commands.Bot)
    interaction.user.id = USER_ID
    interaction.guild_id = GUILD_ID
    interaction.response.send_message = AsyncMock()
    interaction.response.defer = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    return interaction


def _set_typed(modal: DeleteConfirmModal, value: str) -> None:
    """Bypass discord.py's TextInput.value read-only property in tests.

    `discord.ui.TextInput.value` is property-only (no setter); the underlying
    `_value` attribute is the test-harness handle when no real Discord
    interaction is firing.
    """
    modal.name_in._value = value  # type: ignore[attr-defined]


@pytest.fixture(autouse=True)
def _matching_account(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.resolve_tenant_for_interaction",
        AsyncMock(return_value=TENANT_ID),
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.resolve_privacy_account",
        AsyncMock(return_value=_ACCOUNT_ID),
    )


def _make_purge_result(
    *,
    accounts: int = 1,
    platform_principals: int = 0,
    cli_principals: int = 0,
    routines: int = 0,
    principal_links: int = 0,
    user_configs: int = 0,
    sessions_deleted: int = 0,
    sessions_failed: int = 0,
) -> AccountPurgeResult:
    return AccountPurgeResult(
        db=PurgeReport(
            accounts=accounts,
            platform_principals=platform_principals,
            cli_principals=cli_principals,
            routines=routines,
            principal_links=principal_links,
            user_configs=user_configs,
        ),
        sessions=SessionDeletionReport(deleted=sessions_deleted, failed=sessions_failed),
    )


def test_modal_label_and_placeholder_both_show_expected_username() -> None:
    modal = _make_modal()
    assert modal.name_in.label == "Type 'user-1' to confirm"
    assert modal.name_in.placeholder == "user-1"


@pytest.mark.parametrize(
    "typed_value",
    [
        "Carlos",  # case-different
        "someone_else",  # clearly different
        "",  # empty
        "carlos extra",  # extra content
    ],
    ids=["case_mismatch", "different_name", "empty", "trailing_content"],
)
async def test_on_submit_with_mismatched_username_does_not_call_purge(
    typed_value: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-29-12: mismatch MUST NOT call purge_account."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, typed_value)
    purge_mock = AsyncMock()
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.purge_account", purge_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    assert purge_mock.await_count == 0, (
        f"purge_account MUST NOT be called when typed value {typed_value!r} != user_name 'carlos'"
    )
    interaction.response.send_message.assert_awaited_once()
    assert interaction.response.send_message.call_args.kwargs.get("ephemeral") is True, (
        "Mismatch error message must be ephemeral"
    )
    interaction.response.defer.assert_not_awaited()


async def test_on_submit_with_matching_username_calls_purge_account_with_anthropic_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Match branch: purge_account called with account_id AND anthropic=runtime.anthropic."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "carlos")
    purge_mock = AsyncMock(return_value=_make_purge_result(accounts=1))
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.purge_account", purge_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    purge_mock.assert_awaited_once()
    kwargs = purge_mock.call_args.kwargs
    assert kwargs["sm"] is modal.runtime.sessionmaker, (
        "purge_account must be called with the runtime's sessionmaker"
    )
    assert kwargs["account_id"] == modal.account_id, (
        "purge_account must be called with the modal's account_id "
        f"({modal.account_id}); got {kwargs['account_id']}"
    )
    assert "anthropic" in kwargs, (
        "purge_account must be called with the 'anthropic' kwarg so upstream deletion runs"
    )
    assert kwargs["anthropic"] is modal.runtime.anthropic, (
        "purge_account must receive the runtime's AsyncAnthropic client"
    )


async def test_on_submit_matching_username_with_leading_trailing_whitespace_still_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Input is stripped before comparison; surrounding whitespace still matches."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "  carlos  ")
    purge_mock = AsyncMock(return_value=_make_purge_result(accounts=1))
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.purge_account", purge_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    purge_mock.assert_awaited_once()


async def test_confirmed_delete_records_work_and_edits_private_receipt(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, id=TENANT_ID, workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
        await make_platform_principal(
            session, platform="discord", external_id=str(USER_ID), tenant=tenant, account=account
        )
    modal = _make_modal(user_name="user-1", account_id=account.id)
    modal.name_in = SimpleNamespace(value="user-1")
    modal.runtime.sessionmaker = sm
    modal.runtime.anthropic = None
    modal.runtime.settings.discord = None
    modal.runtime.settings.mcp_identity.doors = (
        DoorServer.model_validate(
            {
                "name": "records",
                "url": "https://records.example/mcp",
                "issuer": "example",
                "audience": "records",
                "workspaces": [f"discord:{GUILD_ID}"],
                "door": {"tools": [], "erasure": True},
            }
        ),
    )
    interaction = _make_interaction_with_response()
    interaction.client.runtime = modal.runtime
    trace = []

    async def defer():
        trace.append("defer")

    async def tenant_lookup(*args):
        trace.append("tenant")
        return await resolve_tenant_for_interaction(*args)

    async def account_lookup(*args, **kwargs):
        trace.append("principal")
        return await resolve_privacy_account(*args, **kwargs)

    async def purge(**kwargs):
        trace.append("purge")
        return await purge_account(**kwargs)

    interaction.response.defer.side_effect = defer
    monkeypatch.setattr(modal_module, "resolve_tenant_for_interaction", tenant_lookup)
    monkeypatch.setattr(modal_module, "resolve_privacy_account", account_lookup)
    monkeypatch.setattr(modal_module, "purge_account", purge)
    await modal.on_submit(interaction)
    assert trace == ["defer", "tenant", "principal", "purge"]
    async with sm() as session:
        assert not await accounts.account_exists(session, account_id=account.id)
        assert [
            row.workspace for row in await erasure_work.for_account(session, account_id=account.id)
        ] == [f"discord:{GUILD_ID}"]
    (edit,) = interaction.edit_original_response.call_args_list
    rendered = "\n".join(component_text(edit.kwargs["view"].to_components()))
    assert (
        rendered.count(
            "Requests to delete your account records on connected servers were saved. "
            "This receipt confirms local deletion only. You don't need to submit the request again."
        )
        == 1
    )
    interaction.followup.send.assert_not_awaited()


@pytest.mark.parametrize(
    "stale", ["user", "dm", "guild", "client", "tenant", "missing", "account", "relink"]
)
async def test_stale_modal_never_purges_another_account(
    monkeypatch: pytest.MonkeyPatch,
    stale: str,
) -> None:
    modal = _make_modal(user_name="user-1")
    modal.name_in = SimpleNamespace(value="user-1")
    interaction = _make_interaction_with_response()
    tenant = AsyncMock(return_value=None if stale == "tenant" else TENANT_ID)
    account = AsyncMock(
        return_value={
            "missing": None,
            "account": uuid.UUID(int=302),
        }.get(stale, modal.account_id)
    )
    purge = AsyncMock(
        side_effect=StalePurgeConfirmation(
            "I couldn't verify that this is still your account. "
            "Nothing was deleted by this request. Open Privacy again."
        )
    )
    monkeypatch.setattr(modal_module, "resolve_tenant_for_interaction", tenant)
    monkeypatch.setattr(modal_module, "resolve_privacy_account", account)
    monkeypatch.setattr(modal_module, "purge_account", purge)
    if stale == "user":
        interaction.user.id = USER_ID + 1
    elif stale == "dm":
        interaction.guild_id = None
    elif stale == "guild":
        interaction.guild_id = GUILD_ID + 1
    elif stale == "client":
        interaction.client = MagicMock(spec=discord.Client)

    await modal.on_submit(interaction)
    expected = (
        "I couldn't verify that this is still your account. "
        "Nothing was deleted by this request. Open Privacy again."
    )
    if stale in ("user", "dm", "guild", "client"):
        tenant.assert_not_awaited()
        account.assert_not_awaited()
        _assert_notice_sent(interaction.response.send_message, expected)
    else:
        sent = interaction.followup.send.await_args.kwargs
        assert sent["ephemeral"] is True
        assert component_text(sent["view"].to_components())[0].startswith(expected)
    if stale == "relink":
        (call,) = purge.await_args_list
        assert call.kwargs["account_id"] == modal.account_id
        assert call.kwargs["confirmation"] == ChatConfirmation(TENANT_ID, "discord", str(USER_ID))
    else:
        purge.assert_not_awaited()
    interaction.edit_original_response.assert_not_awaited()


async def test_on_submit_purge_failure_sends_ephemeral_followup_and_no_completion_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Error branch after defer: ephemeral followup, no edit, no completed log."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "carlos")
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.purge_account",
        AsyncMock(side_effect=DaimonError("db exploded")),
    )
    log_mock = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.log", log_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    interaction.followup.send.assert_awaited_once()
    assert interaction.followup.send.call_args.kwargs.get("ephemeral") is True, (
        "Post-defer error message must be an ephemeral followup"
    )
    interaction.edit_original_response.assert_not_awaited()
    info_calls = [
        c
        for c in log_mock.info.call_args_list
        if c.args and c.args[0] == "privacy.delete.completed"
    ]
    assert info_calls == [], "Failed purge must NOT emit privacy.delete.completed"


async def test_on_submit_success_edits_message_into_controls_less_post_delete_view(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Success branch re-renders a controls-less LayoutView (never view=None on V2)."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "carlos")
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.purge_account",
        AsyncMock(
            return_value=_make_purge_result(accounts=1, platform_principals=1, sessions_deleted=2)
        ),
    )
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    interaction.edit_original_response.assert_awaited_once()
    edit_kwargs = interaction.edit_original_response.call_args.kwargs
    view = edit_kwargs.get("view")
    assert isinstance(view, discord.ui.LayoutView), (
        f"Success branch must re-render a controls-less LayoutView; got {view!r}"
    )
    controls = [
        c for c in view.walk_children() if isinstance(c, (discord.ui.Button, discord.ui.Select))
    ]
    assert controls == [], f"Post-delete view must carry no controls; got {controls}"
    assert "embed" not in edit_kwargs, "V2 edit must not carry an embed kwarg"


async def test_on_submit_success_view_reflects_upstream_session_deletion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The post-delete view passed to edit_message includes session deletion counts."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "carlos")
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.purge_account",
        AsyncMock(return_value=_make_purge_result(accounts=1, sessions_deleted=3)),
    )
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    edit_kwargs = interaction.edit_original_response.call_args.kwargs
    view = edit_kwargs["view"]
    view_text = "\n".join(
        item.content for item in view.walk_children() if isinstance(item, discord.ui.TextDisplay)
    )
    assert "3 conversation transcript(s) deleted" in view_text, (
        f"Post-delete view must report session transcript deletion count; got {view_text!r}"
    )


async def test_on_submit_logs_purge_completion_with_upstream_counts_and_without_pii(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """T-29-13 / D-AUDIT-02: log.info('privacy.delete.completed', ...) has counts + upstream, no PII."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "carlos")
    monkeypatch.setattr(
        "daimon.adapters.discord.privacy_panel.modal.purge_account",
        AsyncMock(
            return_value=_make_purge_result(
                accounts=1,
                platform_principals=1,
                cli_principals=0,
                routines=2,
                principal_links=1,
                user_configs=1,
                sessions_deleted=3,
                sessions_failed=1,
            )
        ),
    )
    log_mock = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.log", log_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    # Find the .info('privacy.delete.completed', ...) call among log_mock's calls.
    info_calls = [
        c
        for c in log_mock.info.call_args_list
        if c.args and c.args[0] == "privacy.delete.completed"
    ]
    assert len(info_calls) == 1, (
        "Expected exactly one log.info('privacy.delete.completed', ...) call; "
        f"got {len(info_calls)} from calls {log_mock.info.call_args_list!r}"
    )
    log_kwargs = info_calls[0].kwargs
    log_keys = set(log_kwargs.keys())
    assert log_keys == {
        "account_id",
        "principals",
        "routines",
        "links",
        "user_skills",
        "mcp_tokens",
        "sessions_deleted",
        "sessions_failed",
    }, (
        "D-AUDIT-02: log kwargs must be EXACTLY "
        "{account_id, principals, routines, links, user_skills, "
        "mcp_tokens, sessions_deleted, sessions_failed}; "
        f"got {log_keys}. Extra/missing keys break the no-PII contract."
    )
    # Explicit PII-key absence checks:
    for forbidden_key in ("platform_user_id", "user_name", "guild_id"):
        assert forbidden_key not in log_kwargs, (
            f"D-AUDIT-02 violation: log kwargs MUST NOT contain {forbidden_key!r}; "
            f"got {log_kwargs!r}"
        )
    assert log_kwargs["account_id"] == str(modal.account_id), (
        "log account_id must be the str(uuid) of the deleted account"
    )
    assert log_kwargs["principals"] == 1, "log principals = cli_principals + platform_principals"
    assert log_kwargs["routines"] == 2
    assert log_kwargs["links"] == 1
    assert log_kwargs["sessions_deleted"] == 3, "log sessions_deleted must be the upstream count"
    assert log_kwargs["sessions_failed"] == 1, "log sessions_failed must be the upstream count"


async def test_on_submit_mismatch_does_not_emit_completion_log(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Mismatch path: no purge, and crucially no privacy.delete.completed log line."""
    modal = _make_modal(user_name="carlos")
    _set_typed(modal, "wrong")
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.purge_account", AsyncMock())
    log_mock = MagicMock()
    monkeypatch.setattr("daimon.adapters.discord.privacy_panel.modal.log", log_mock)
    interaction = _make_interaction_with_response()
    await modal.on_submit(interaction)
    info_calls = [
        c
        for c in log_mock.info.call_args_list
        if c.args and c.args[0] == "privacy.delete.completed"
    ]
    assert len(info_calls) == 0, (
        "Mismatch branch must NOT emit privacy.delete.completed — the user did not delete anything"
    )


_GENERIC_READ_FAILURE = (
    "Something went wrong on our side.\n\nTry again. If it keeps happening, tell an admin."
)
_OUTCOME_UNKNOWN = (
    "I couldn't get the result of this deletion. "
    "Please check with the person who runs this service before trying again."
)


@pytest.mark.parametrize(
    ("phase", "error", "message", "propagates"),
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
            StalePurgeConfirmation(
                "I couldn't verify that this is still your account. Nothing was deleted by this request. Open Privacy again."
            ),
            "I couldn't verify that this is still your account. Nothing was deleted by this request. Open Privacy again.",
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
        *(
            pytest.param(
                phase, error, _GENERIC_READ_FAILURE, False, id=f"{phase}-{type(error).__name__}"
            )
            for phase in ("tenant", "principal")
            for error in (
                ConnectionRefusedError("private database detail"),
                PoolTimeoutError("private pool detail"),
                StoreError("private store detail"),
            )
        ),
        *(
            pytest.param("principal", error, None, True, id=f"principal-{type(error).__name__}")
            for error in (
                RuntimeError("programming fault"),
                MultipleResultsFound("programming fault"),
                ExceptionGroup(
                    "mixed", [ConnectionRefusedError("private detail"), RuntimeError("bug")]
                ),
                asyncio.CancelledError(),
            )
        ),
        pytest.param(
            "purge",
            ConnectionRefusedError("private database detail"),
            _OUTCOME_UNKNOWN,
            True,
            id="purge-raw",
        ),
    ],
)
async def test_delete_failure_uses_private_followup(
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
    error: BaseException,
    message: str | None,
    propagates: bool,
) -> None:
    modal = _make_modal(user_name="user-1")
    modal.name_in = SimpleNamespace(value="user-1")
    monkeypatch.setattr(modal_module, "generate_request_id", lambda: "example-123456")
    tenant = AsyncMock(return_value=TENANT_ID)
    principal = AsyncMock(return_value=_ACCOUNT_ID)
    purge = AsyncMock()
    {"tenant": tenant, "principal": principal, "purge": purge}[phase].side_effect = error
    monkeypatch.setattr(modal_module, "resolve_tenant_for_interaction", tenant)
    monkeypatch.setattr(modal_module, "resolve_privacy_account", principal)
    monkeypatch.setattr(modal_module, "purge_account", purge)
    log = MagicMock()
    monkeypatch.setattr(modal_module, "log", log)
    interaction = _make_interaction_with_response()
    if propagates:
        with pytest.raises(type(error)) as caught:
            await modal.on_submit(interaction)
        assert caught.value is error
    else:
        await modal.on_submit(interaction)

    interaction.response.defer.assert_awaited_once_with()
    tenant.assert_awaited_once()
    if phase == "tenant":
        principal.assert_not_awaited()
    else:
        principal.assert_awaited_once()
    if phase == "purge":
        purge.assert_awaited_once()
    else:
        purge.assert_not_awaited()
    if message is None:
        interaction.followup.send.assert_not_awaited()
    else:
        _assert_notice_sent(interaction.followup.send, f"{message}\n\n-# Ref 123456")
    interaction.edit_original_response.assert_not_awaited()
    assert all(call.args[0] != "privacy.delete.completed" for call in log.info.call_args_list)
