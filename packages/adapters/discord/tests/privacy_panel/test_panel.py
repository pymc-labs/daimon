"""PrivacyPanelView + build_privacy_main_container tests."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import uuid
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.privacy_panel import panel as panel_module
from daimon.adapters.discord.privacy_panel import read as read_module
from daimon.adapters.discord.privacy_panel.panel import (
    PrivacyPanelView,
    build_privacy_main_container,
)
from daimon.core.config import DoorServer
from daimon.core.discord_card import component_text
from daimon.core.errors import StoreError
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from .conftest import GUILD_ID, TENANT_ID, USER_ID, _make_runtime


def _assert_notice_sent(send: Any, text: str) -> None:
    """The one call to `send` was a private card with exactly `text` and no embed."""
    (call,) = send.call_args_list
    assert "embed" not in call.kwargs and call.kwargs["ephemeral"] is True
    assert "\n".join(component_text(call.kwargs["view"].to_components())) == text


def _find_button(view: discord.ui.LayoutView, label: str) -> discord.ui.Button[Any]:
    """Walk all children of a LayoutView to find a button by label."""
    for child in view.walk_children():
        if isinstance(child, discord.ui.Button) and child.label == label:
            return child
    raise AssertionError(f"No button labeled {label!r} found in view {type(view).__name__}")


def _text_displays(container: discord.ui.Container[discord.ui.LayoutView]) -> list[str]:
    """Collect content from all TextDisplay children in the container."""
    return [item.content for item in container.children if isinstance(item, discord.ui.TextDisplay)]


def _make_view(**overrides: Any) -> PrivacyPanelView:
    base: dict[str, Any] = {
        "runtime": _make_runtime(),
        "tenant_id": TENANT_ID,
        "account_id": uuid.uuid4(),
        "allowed_user_id": 999_999_999_111,
        "user_name": "carlos",
    }
    base.update(overrides)
    return PrivacyPanelView(**base)


def test_main_view_has_policy_export_delete_and_done_buttons() -> None:
    view = _make_view()
    labels = {c.label for c in view.walk_children() if isinstance(c, discord.ui.Button)}
    assert labels == {"📄 Policy", "📤 Export", "🗑 Delete…", "✓ Done"}, (
        f"PrivacyPanelView should have exactly 4 buttons (D-LAYOUT-01); got labels {labels}"
    )


def test_main_view_hides_delete_when_paused() -> None:
    runtime = _make_runtime()
    runtime.settings.privacy.delete_enabled = False
    view = _make_view(runtime=runtime)
    labels = {c.label for c in view.walk_children() if isinstance(c, discord.ui.Button)}
    assert labels == {"📄 Policy", "📤 Export", "✓ Done"}


async def test_old_delete_button_answers_pause_without_loading_preview() -> None:
    runtime = _make_runtime()
    runtime.settings.privacy.delete_enabled = False
    view = _make_view(runtime=runtime)
    interaction = MagicMock()
    interaction.response.send_message = AsyncMock()
    await view._on_delete(interaction)
    _assert_notice_sent(
        interaction.response.send_message,
        "Deleting your account is paused during the event.\n\n"
        "Ask the team running Daimon if you need it deleted now.",
    )


def test_main_view_policy_button_is_link_style_pointing_to_policy_url() -> None:
    view = _make_view()
    policy = _find_button(view, "📄 Policy")
    assert policy.style == discord.ButtonStyle.link, (
        "Policy button must be link style (opens browser, no callback)"
    )
    assert policy.url == "https://github.com/pymc-labs/daimon/blob/main/PRIVACY.md", (
        "Policy URL must point to the in-repo daimon privacy policy page"
    )


def test_main_view_policy_button_uses_operator_overridden_url() -> None:
    view = _make_view(runtime=_make_runtime(privacy_policy_url="https://example.com/privacy"))
    policy = _find_button(view, "📄 Policy")
    assert policy.url == "https://example.com/privacy", (
        "Policy button must render the operator-overridden privacy_policy_url from settings"
    )


def test_main_view_terms_button_appears_only_when_terms_url_is_set() -> None:
    """Terms is a link button beside Policy once the operator sets a terms page."""
    view = _make_view(runtime=_make_runtime(terms_url="https://example.com/terms"))
    terms = _find_button(view, "📜 Terms")
    assert terms.style == discord.ButtonStyle.link, "Terms opens the browser like Policy"
    assert terms.url == "https://example.com/terms", "Terms must link the operator's terms page"
    labels = [c.label for c in _make_view().walk_children() if isinstance(c, discord.ui.Button)]
    assert "📜 Terms" not in labels, "no Terms button while terms_url is unset"
    assert "📄 Policy" in labels, "Policy is always there"


def test_main_view_export_button_is_secondary_style() -> None:
    view = _make_view()
    export = _find_button(view, "📤 Export")
    assert export.style == discord.ButtonStyle.secondary, (
        "Export button must be secondary style (stubbed day-1, non-destructive)"
    )


def test_main_view_delete_button_is_danger_style() -> None:
    view = _make_view()
    delete = _find_button(view, "🗑 Delete…")
    assert delete.style == discord.ButtonStyle.danger, (
        "Delete button must be danger style (red — destructive action signal)"
    )


def test_main_view_done_button_is_secondary_style() -> None:
    view = _make_view()
    done = _find_button(view, "✓ Done")
    assert done.style == discord.ButtonStyle.secondary, (
        "Done button must be secondary style (close-panel, no payload)"
    )


async def test_interaction_check_rejects_non_invoker() -> None:
    """T-29-05: other users' clicks must be rejected with ephemeral message."""
    view = _make_view(allowed_user_id=111)
    interaction = MagicMock()
    interaction.user.id = 222  # different from allowed_user_id
    interaction.response.send_message = AsyncMock()
    result = await view.interaction_check(interaction)
    assert result is False, "interaction_check must reject non-invoker (return False)"
    interaction.response.send_message.assert_awaited_once()
    sent_text = "\n".join(
        component_text(interaction.response.send_message.call_args.kwargs["view"].to_components())
    )
    assert "command invoker" in sent_text, (
        f"Rejection message should mention 'command invoker'; got {sent_text!r}"
    )
    assert interaction.response.send_message.call_args.kwargs.get("ephemeral") is True, (
        "Rejection message must be ephemeral"
    )


async def test_interaction_check_accepts_invoker() -> None:
    view = _make_view(allowed_user_id=111)
    interaction = MagicMock()
    interaction.user.id = 111
    interaction.response.send_message = AsyncMock()
    result = await view.interaction_check(interaction)
    assert result is True, "interaction_check must accept the invoker (return True)"
    interaction.response.send_message.assert_not_awaited()


def test_main_container_is_the_title_and_two_lines_on_who_stores_what() -> None:
    """The detail categories live behind Policy; the panel says who stores what."""
    container = build_privacy_main_container(bot_display_name="Daimon")
    assert _text_displays(container) == [
        "## 🔒 Your data",
        "Daimon stores your linked accounts, routines and settings. "
        "Saved GitHub keys are encrypted.\n\n"
        "Anthropic stores your agents and their conversations.",
    ], "a title, then two lines a blank line apart"


@pytest.mark.parametrize(
    ("read_first", "error"),
    [
        pytest.param("counts", None, id="counts-barrier"),
        pytest.param("scope", None, id="scope-barrier"),
        *(
            (read, error)
            for read in ("counts", "scope")
            for error in (
                ConnectionRefusedError("private database detail"),
                PoolTimeoutError("private pool detail"),
                StoreError("private store detail"),
            )
        ),
    ],
)
async def test_delete_preview_carries_original_tenant_through_cancel(
    db_clean: None,
    db_committing_engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    read_first: str,
    error: Exception | None,
) -> None:
    sm = async_sessionmaker(db_committing_engine, expire_on_commit=False)
    async with sm.begin() as session:
        tenant = await make_tenant(session, id=TENANT_ID, workspace_id=str(GUILD_ID))
        account = await make_account(session, tenant=tenant)
    runtime = _make_runtime()
    runtime.sessionmaker = sm
    runtime.settings.discord = None
    runtime.settings.mcp_identity.doors = (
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
    panel = _make_view(
        runtime=runtime, account_id=account.id, allowed_user_id=USER_ID, user_name="user-1"
    )

    def new_interaction() -> MagicMock:
        interaction = MagicMock()
        interaction.response.defer = AsyncMock()
        interaction.response.send_message = AsyncMock()
        interaction.response.edit_message = AsyncMock()
        interaction.response.send_modal = AsyncMock()
        interaction.followup.send = AsyncMock()
        interaction.edit_original_response = AsyncMock()
        return interaction

    monkeypatch.setattr(panel_module, "generate_request_id", lambda: "example-123456")
    read_points = {
        "counts": (read_module, "load_purge_preview"),
        "scope": (panel_module, "deletion_scope"),
    }

    if error is not None:
        count = AsyncMock(wraps=read_module.load_purge_preview)
        scope = AsyncMock(wraps=panel_module.deletion_scope)
        {"counts": count, "scope": scope}[read_first].side_effect = error
        with monkeypatch.context() as inject:
            inject.setattr(read_module, "load_purge_preview", count)
            inject.setattr(panel_module, "deletion_scope", scope)
            interaction = new_interaction()
            await _find_button(panel, "🗑 Delete…").callback(interaction)
            message = (
                "Something went wrong on our side.\n\n"
                "Try again. If it keeps happening, tell an admin."
                if read_first == "counts"
                else "I couldn't check which connected servers would receive deletion requests. Please try again."
            )
            _assert_notice_sent(interaction.followup.send, message + "\n\n-# Ref 123456")
            interaction.edit_original_response.assert_not_awaited()
            interaction.response.send_message.assert_not_awaited()
            if read_first == "counts":
                scope.assert_not_awaited()

        export = new_interaction()
        await _find_button(panel, "📤 Export").callback(export)
        export.response.send_message.assert_awaited_once()
        retry = new_interaction()
        await _find_button(panel, "🗑 Delete…").callback(retry)
        retry.edit_original_response.assert_awaited_once()
        retry.followup.send.assert_not_awaited()
        return

    for cycle, read_point in enumerate(
        (read_first, "scope" if read_first == "counts" else "counts")
    ):
        module, name = read_points[read_point]
        original = getattr(module, name)
        entered, release = asyncio.Event(), asyncio.Event()

        async def hold_read(
            *args: Any,
            entered: asyncio.Event = entered,
            release: asyncio.Event = release,
            original: Any = original,
            **kwargs: Any,
        ) -> Any:
            entered.set()
            await release.wait()
            return await original(*args, **kwargs)

        interaction = new_interaction()
        with monkeypatch.context() as inject:
            inject.setattr(module, name, hold_read)
            task = asyncio.create_task(_find_button(panel, "🗑 Delete…").callback(interaction))
            observer = asyncio.create_task(entered.wait())
            try:
                done, _ = await asyncio.wait({task, observer}, return_when=asyncio.FIRST_COMPLETED)
                if task in done:
                    await task
                    pytest.fail("handler finished before the protected read")
                assert entered.is_set()
                interaction.response.defer.assert_awaited_once_with()
                interaction.edit_original_response.assert_not_awaited()
                interaction.followup.send.assert_not_awaited()
            finally:
                release.set()
                observer.cancel()
                await asyncio.gather(observer, return_exceptions=True)
                await task
        interaction.edit_original_response.assert_awaited_once()
        interaction.response.edit_message.assert_not_awaited()
        interaction.followup.send.assert_not_awaited()
        opened = interaction.edit_original_response.await_args.kwargs["view"]
        assert (opened.tenant_id, opened.account_id, opened.allowed_user_id) == (
            TENANT_ID,
            account.id,
            USER_ID,
        )
        text = "\n".join(component_text(opened.to_components()))
        assert (
            text.count(
                "Connected servers may also have records about your account, such as sign-ins, links "
                "and search receipts. Deletion requests to those servers may finish later. "
                "Copied messages and files follow their original sources."
            )
            == 1
        )
        if cycle == 1:
            confirm = new_interaction()
            await _find_button(opened, "🗑 I understand — confirm").callback(confirm)
            confirm.response.send_modal.assert_awaited_once()
            modal = confirm.response.send_modal.await_args.args[0]
            assert (modal.tenant_id, modal.account_id, modal.allowed_user_id) == (
                TENANT_ID,
                account.id,
                USER_ID,
            )
        cancel = new_interaction()
        await _find_button(opened, "◀ Cancel").callback(cancel)
        cancel.response.edit_message.assert_awaited_once()
        panel = cancel.response.edit_message.await_args.kwargs["view"]
        assert {
            item.label for item in panel.walk_children() if isinstance(item, discord.ui.Button)
        } == {"📄 Policy", "📤 Export", "🗑 Delete…", "✓ Done"}
