"""Private GitHub cards use native Discord and Slack layouts."""

from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.mcp.tools import github_request_delivery as delivery_module
from daimon.adapters.mcp.tools import github_requests as requests_module
from daimon.adapters.mcp.tools.github_request_delivery import (
    _discord_card,
    _slack_blocks,
)
from daimon.core.discord_card import component_text
from daimon.core.github_request_cards import RequestCard
from daimon.core.stores.github_access_requests import request_access
from daimon.testing.factories import make_account, make_tenant
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


def _card_words(kwargs: dict[str, Any]) -> str:
    """What a sent card shows: its words and its components; never an embed."""
    assert "embed" not in kwargs and "content" not in kwargs
    components = kwargs["view"].to_components()
    return "\n".join(component_text(components)) + str(components)


def _buttons(view: discord.ui.LayoutView) -> list[discord.ui.Button[Any]]:
    return [item for item in view.walk_children() if isinstance(item, discord.ui.Button)]


def test_request_card_has_state_edge_fields_and_separate_actions() -> None:
    card = RequestCard(
        "Let ResearchBot use a repo that isn't connected yet?\nCan: read only.",
        "Connect and add",
        ("Decline", "Hide for me"),
    )
    view = _discord_card(card, request_id=uuid.uuid4(), link_url=None)
    (container,) = view.to_components()
    assert container.get("accent_color") is None, "a card draws no stripe"
    assert [b.label for b in _buttons(view)] == ["Connect and add", "Decline", "Hide for me"]

    blocks = _slack_blocks(card, request_id=uuid.uuid4(), link_url=None)
    assert [block["type"] for block in blocks] == [
        "section",
        "section",
        "divider",
        "actions",
    ]
    assert "repo that isn't connected yet" in str(blocks)
    assert "not connected yet)" not in str(blocks)


def test_personal_link_is_private_on_discord_and_keeps_its_label() -> None:
    request_id = uuid.uuid4()
    card = RequestCard("Your GitHub link expired.", "Get a new link", ())
    view = _discord_card(card, request_id=request_id, link_url="https://private.example/link")
    button = _buttons(view)[0]
    assert button.label == "Get a new link"
    assert button.url is None
    assert button.custom_id == f"github_request:{request_id}:link"
    blocks = _slack_blocks(card, request_id=request_id, link_url="https://private.example/link")
    action = next(block for block in blocks if block["type"] == "actions")
    assert action["elements"][0]["text"]["text"] == "Get a new link"
    assert action["elements"][0]["url"] == "https://private.example/link"


def test_known_denial_card_keeps_the_link_private_without_a_saved_request() -> None:
    account_id = uuid.uuid4()
    view = delivery_module._discord_person_denial_card(account_id=account_id)
    (button,) = _buttons(view)
    assert button.label == "Use another GitHub account"
    assert button.url is None
    assert button.custom_id == f"github_person_link:{account_id}"
    card = delivery_module.person_denial_card()
    blocks = _slack_blocks(
        card, request_id=uuid.UUID(int=0), link_url="https://private.example/link"
    )
    action = next(block for block in blocks if block["type"] == "actions")
    assert action["elements"][0]["url"] == "https://private.example/link"


@pytest.mark.asyncio
async def test_person_wait_never_posts_an_admin_card(
    committing_sessionmaker: async_sessionmaker[AsyncSession],
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="slack")
        account = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="slack",
            parent_channel_id="channel",
            thread_id="thread",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent",
            agent_name="Helper",
            repo_name="sample/repo",
            requested_work="Continue task",
            is_admin=False,
            waits_for="person",
        )
    runtime = SimpleNamespace(session_factory=committing_sessionmaker)
    assert not await delivery_module.deliver_shared_admin_card(
        runtime,  # type: ignore[arg-type]
        tenant_id=tenant.id,
        request_id=request.id,
        platform="slack",
        workspace_id="workspace",
        admin_user_ids=["admin"],
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_known_denial_delivers_without_a_request(
    platform: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = SimpleNamespace(
        settings=SimpleNamespace(discord=SimpleNamespace(bot_token=SecretStr("token")))
    )
    if platform == "discord":

        class Thread:
            send = AsyncMock()

        client = SimpleNamespace(fetch_channel=AsyncMock(return_value=Thread()))

        @asynccontextmanager
        async def rest_client(_token: str):  # type: ignore[no-untyped-def]
            yield client

        monkeypatch.setattr(delivery_module.discord, "Thread", Thread)
        monkeypatch.setattr(delivery_module, "rest_client", rest_client)
    else:
        client = SimpleNamespace(chat_postEphemeral=AsyncMock())
        monkeypatch.setattr(delivery_module, "slack_web_client", AsyncMock(return_value=client))
    assert await delivery_module.deliver_personal_denial_card(
        runtime,  # type: ignore[arg-type]
        platform=platform,
        workspace_id="workspace",
        parent_channel_id="100",
        thread_id="200",
        platform_user_id="person",
        account_id=uuid.uuid4(),
        link_url="https://private.example/link" if platform == "slack" else None,
    )
    if platform == "discord":
        sent = Thread.send.await_args.kwargs
        assert "private.example" not in str(sent["view"].to_components())
    else:
        sent = client.chat_postEphemeral.await_args.kwargs
        assert sent["user"] == "person"
        assert "https://private.example/link" in str(sent["blocks"])
        assert await delivery_module.deliver_personal_denial_card(
            runtime,  # type: ignore[arg-type]
            platform="slack",
            workspace_id="workspace",
            parent_channel_id="100",
            thread_id="200",
            platform_user_id="person",
            account_id=uuid.uuid4(),
            link_url=None,
        )
        assert client.chat_postEphemeral.await_count == 2
        assert client.chat_postEphemeral.await_args.kwargs["text"] == (
            delivery_module.person_denial_card().text
        )


@pytest.mark.asyncio
async def test_slack_admin_visibility_requires_private_channel_membership(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = SimpleNamespace(
        conversations_info=AsyncMock(return_value={"channel": {"is_private": True}}),
        conversations_members=AsyncMock(return_value={"members": ["U-visible"]}),
    )
    monkeypatch.setattr(requests_module, "slack_web_client", AsyncMock(return_value=client))
    runtime = SimpleNamespace()
    kwargs = dict(
        platform="slack",
        workspace_id="T1",
        channel_id="G1",
    )
    assert await requests_module._can_see_origin(  # type: ignore[attr-defined]
        runtime, platform_user_id="U-visible", **kwargs
    )
    assert not await requests_module._can_see_origin(  # type: ignore[attr-defined]
        runtime, platform_user_id="U-hidden", **kwargs
    )
    assert not await requests_module._can_see_origin(  # type: ignore[attr-defined]
        runtime,
        platform_user_id="U-visible",
        platform="slack",
        workspace_id="T1",
        channel_id="D1",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["discord", "slack"])
@pytest.mark.parametrize("card_kind", ["repo", "link"])
async def test_request_card_stays_at_origin_without_dm(
    platform: str,
    card_kind: str,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id="workspace")
        account = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform=platform,
            parent_channel_id="100" if platform == "discord" else "C1",
            thread_id="200" if platform == "discord" else "123.456",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent_1",
            agent_name="ResearchBot",
            requested_work="Continue the task",
            repo_name="example/repo",
            required_ability="read",
            is_admin=False,
            now=datetime.now(UTC),
        )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker,
        settings=SimpleNamespace(discord=SimpleNamespace(bot_token=SecretStr("token"))),
    )
    repo_card = RequestCard(
        "Let ResearchBot use private/repo?\nCan: Read and write.",
        "Connect and add",
        (),
        names_repos=True,
    )
    card = requests_module.person_wait_card("no_tie") if card_kind == "link" else repo_card
    if platform == "discord":

        class Thread:
            send = AsyncMock(return_value=SimpleNamespace(id=42))
            get_partial_message = AsyncMock()

        client = SimpleNamespace(
            fetch_channel=AsyncMock(return_value=Thread()), fetch_user=AsyncMock()
        )

        @asynccontextmanager
        async def rest_client(_token: str):  # type: ignore[no-untyped-def]
            yield client

        monkeypatch.setattr(delivery_module.discord, "Thread", Thread)
        monkeypatch.setattr(delivery_module, "rest_client", rest_client)
    else:
        client = SimpleNamespace(
            chat_postEphemeral=AsyncMock(return_value={"message_ts": "124.567"}),
            conversations_open=AsyncMock(),
            chat_postMessage=AsyncMock(),
        )
        monkeypatch.setattr(delivery_module, "slack_web_client", AsyncMock(return_value=client))
    assert await delivery_module.deliver_private_request_card(
        runtime,  # type: ignore[arg-type]
        tenant_id=tenant.id,
        platform=platform,
        workspace_id="workspace",
        request_id=request.id,
        recipient_account_id=account.id,
        platform_user_id="person",
        card=card,
        link_url="https://private.example/link" if card_kind == "link" else None,
    )
    if platform == "discord":
        client.fetch_user.assert_not_awaited()
        assert "private/repo" not in _card_words(Thread.send.await_args.kwargs)
        if card_kind == "link":
            assert "Link GitHub" in _card_words(Thread.send.await_args.kwargs)
    else:
        client.chat_postEphemeral.assert_awaited_once()
        client.conversations_open.assert_not_awaited()
        client.chat_postMessage.assert_not_awaited()
        if card_kind == "link":
            assert "https://private.example/link" in str(
                client.chat_postEphemeral.await_args.kwargs
            )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("card_text", "names_repos", "expected"),
    [
        ("An admin has been asked to allow GitHub access.", False, "An admin has been asked"),
        ("✓ Linked as @person", False, "✓ Linked as @person"),
        ("No admin is available. Ask an admin to run /github.", False, "No admin is available"),
        ("Let Bot use private/repo?", True, "GitHub request"),
        ("Let Bot use private/repo?", False, "Let Bot use private/repo?"),
    ],
)
async def test_discord_requester_status_only_neutralizes_repo_names(
    card_text: str,
    names_repos: bool,
    expected: str,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id="workspace")
        account = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform="discord",
            parent_channel_id="100",
            thread_id="200",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent_1",
            agent_name="Bot",
            requested_work="Continue task",
            repo_name="private/repo",
            required_ability="read",
            is_admin=False,
        )

    class Thread:
        send = AsyncMock(return_value=SimpleNamespace(id=42))

    client = SimpleNamespace(fetch_channel=AsyncMock(return_value=Thread()))

    @asynccontextmanager
    async def rest_client(_token: str):  # type: ignore[no-untyped-def]
        yield client

    monkeypatch.setattr(delivery_module.discord, "Thread", Thread)
    monkeypatch.setattr(delivery_module, "rest_client", rest_client)
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker,
        settings=SimpleNamespace(discord=SimpleNamespace(bot_token=SecretStr("token"))),
    )
    assert await delivery_module.deliver_private_request_card(
        runtime,
        tenant_id=tenant.id,
        platform="discord",
        workspace_id="workspace",
        request_id=request.id,
        recipient_account_id=account.id,
        platform_user_id="person",
        card=RequestCard(card_text, None, names_repos=names_repos),
    )
    words = _card_words(Thread.send.await_args.kwargs)
    assert f"### {expected}" in words, "the card's title"
    if names_repos:
        assert "private/repo" not in words


@pytest.mark.asyncio
@pytest.mark.parametrize("platform", ["discord", "slack"])
async def test_shared_admin_card_is_neutral_and_updates_once(
    platform: str,
    committing_sessionmaker: async_sessionmaker[AsyncSession],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with committing_sessionmaker.begin() as session:
        tenant = await make_tenant(session, platform=platform, workspace_id="workspace")
        account = await make_account(session, tenant=tenant)
        request = await request_access(
            session,
            tenant_id=tenant.id,
            requester_account_id=account.id,
            requester_platform_user_id="person",
            platform=platform,
            parent_channel_id="100" if platform == "discord" else "C1",
            thread_id="200" if platform == "discord" else "123.456",
            agent_id=uuid.uuid4(),
            ma_agent_id="agent_1",
            agent_name="ResearchBot",
            requested_work="Continue the task",
            repo_name="private/secret",
            required_ability="write",
            is_admin=False,
        )
    runtime = SimpleNamespace(
        session_factory=committing_sessionmaker,
        settings=SimpleNamespace(discord=SimpleNamespace(bot_token=SecretStr("token"))),
    )
    if platform == "discord":

        class Thread:
            send = AsyncMock(return_value=SimpleNamespace(id=42))
            edit = AsyncMock()

            def get_partial_message(self, _id: int) -> Thread:
                return self

        thread = Thread()
        client = SimpleNamespace(fetch_channel=AsyncMock(return_value=thread))

        @asynccontextmanager
        async def rest_client(_token: str):  # type: ignore[no-untyped-def]
            yield client

        monkeypatch.setattr(delivery_module.discord, "Thread", Thread)
        monkeypatch.setattr(delivery_module, "rest_client", rest_client)
    else:
        client = SimpleNamespace(
            chat_postMessage=AsyncMock(return_value={"ts": "123.999"}),
            chat_update=AsyncMock(),
            chat_postEphemeral=AsyncMock(),
        )
        monkeypatch.setattr(delivery_module, "slack_web_client", AsyncMock(return_value=client))
    kwargs = dict(
        tenant_id=tenant.id,
        request_id=request.id,
        platform=platform,
        workspace_id="workspace",
        admin_user_ids=["123" if platform == "discord" else "U123"],
    )
    assert await delivery_module.deliver_shared_admin_card(runtime, **kwargs)  # type: ignore[arg-type]
    assert await delivery_module.deliver_shared_admin_card(runtime, **kwargs)  # type: ignore[arg-type]
    if platform == "discord":
        thread.send.assert_awaited_once()
        sent = thread.send.await_args.kwargs
        assert "private/secret" not in _card_words(sent)
        assert "<@123>" in _card_words(sent), "the admin's mention rides in the card"
        assert [b.label for b in _buttons(sent["view"])] == ["Review"]
        thread.edit.assert_awaited_once()
        edited = thread.edit.await_args.kwargs
        assert edited["content"] is None and edited["embeds"] == [], "edited as a card"
    else:
        client.chat_postMessage.assert_awaited_once()
        assert "private/secret" not in str(client.chat_postMessage.await_args.kwargs)
        assert "<@U123>" in str(client.chat_postMessage.await_args.kwargs)
        client.chat_update.assert_awaited_once()
        client.chat_postEphemeral.assert_not_awaited()
