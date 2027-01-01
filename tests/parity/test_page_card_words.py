"""The card before a page opens beyond the team says the same on all four apps, whichever
model runs the agent: which page, and who can open it. Never the call's raw arguments."""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast

import pytest
from daimon.adapters.discord.tool_confirmation import build_confirmation_view
from daimon.adapters.mcp.tools._own_card import web_control_notice
from daimon.adapters.mcp.tools.discord._posted_card import build_card_view
from daimon.adapters.teams.tool_confirmation import confirmation_adaptive_card
from daimon.adapters.web.cards import WebCards
from daimon.adapters.web.control_cards import WebControlCards
from daimon.core.authz import Subject
from daimon.core.confirmation import ConfirmationPrompt, prompt_for_tool_call
from daimon.core.host_calls import requested_call_card
from daimon.core.posted_controls import PostedCard
from daimon.core.posted_controls.confirmation import (
    build_confirmation_blocks,
    build_confirmation_card,
)
from daimon.core.posted_controls.slack_blocks import build_card_blocks
from daimon.core.posted_controls.teams_card import build_adaptive_card
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME, PagePublishDecision, ToolCall

_PAGE = PagePublishDecision(True, "Votes", "Ana, Ben and 5 more", True)
_ARGS = {"slug": "votes-raw", "access": "people"}
_TURN = f"web:{uuid.uuid4()}"


class _Shown(Exception):
    """Stops the web turn once its card is up."""


def _web_reply(shown: list[Any]) -> Any:
    """The web chat's running reply, which keeps the card it is given."""

    async def end_segment(card: object) -> None:
        shown.append(card)
        raise _Shown

    async def raise_card(card: object) -> None:
        shown.append(card)

    return SimpleNamespace(finished=False, end_segment=end_segment, raise_card=raise_card)


def _prompt() -> ConfirmationPrompt:
    """What a Claude turn asks."""
    return prompt_for_tool_call(
        ToolCall(
            tool_use_id="page",
            server_name=DAIMON_SERVER_NAME,
            tool_name="artifact_publish",
            input=_ARGS,
        ),
        requester_platform_user_id="111",
        now=datetime.now(UTC),
        page_publish=_PAGE,
    )


async def _claude_web(prompt: ConfirmationPrompt) -> object:
    shown: list[Any] = []
    reply = _web_reply(shown)
    ask = WebCards(cast(Any, None)).hook(
        thread_id=uuid.uuid4(), lifecycle=lambda: reply, subject=Subject()
    )
    with pytest.raises(_Shown):
        await ask(prompt)
    return shown[0].model_dump(mode="json")


def _posted() -> PostedCard:
    """What an OpenAI, Gemini or self-hosted turn's call gate posts."""
    return requested_call_card(
        HostCallCardRow(
            id=uuid.uuid4(),
            tenant_id=uuid.uuid4(),
            origin_id=uuid.uuid4(),
            requester_account_id=uuid.uuid4(),
            requester_platform_user_id="111",
            platform="discord",
            channel_id="1",
            thread_id="2",
            executing_agent_id=uuid.uuid4(),
            executing_ma_agent_id="agent",
            agent_name="Researcher",
            tool_name="artifact_publish",
            args_digest="d",
            reference={"args": _ARGS, "page_name": _PAGE.title, "page_audience": _PAGE.audience},
            status="requested",
            outcome=None,
            message_id=None,
            expires_at=datetime.now(UTC) + timedelta(minutes=5),
        )
    )


async def _hosted_web(card: PostedCard) -> object:
    shown: list[Any] = []
    reply = _web_reply(shown)
    cards = WebControlCards(
        cast(Any, None),
        cast(Any, SimpleNamespace(sessionmaker=None)),
        lambda _: reply,
        asyncio.create_task,
    )
    await cards.raise_card(web_control_notice(card, thread_id=_TURN))
    return shown[0].model_dump(mode="json")


def _pending(prompt: ConfirmationPrompt) -> Any:
    return build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")


_CLAUDE: dict[str, Callable[[ConfirmationPrompt], object]] = {
    "discord": lambda p: build_confirmation_view(_pending(p), p).to_components(),
    "slack": lambda p: build_confirmation_blocks(_pending(p), prompt=p),
    "teams": lambda p: confirmation_adaptive_card(_pending(p), p).model_dump(mode="json"),
}
_HOSTED: dict[str, Callable[[PostedCard], object]] = {
    "discord": lambda c: build_card_view(c).to_components(),
    "slack": build_card_blocks,
    "teams": build_adaptive_card,
}


@pytest.mark.parametrize("backend", ["claude", "hosted"])
@pytest.mark.parametrize("app", ["discord", "slack", "teams", "web"])
async def test_the_page_card_names_the_page_and_its_readers_everywhere(
    app: str, backend: str
) -> None:
    if app == "web":
        shown = await (_claude_web(_prompt()) if backend == "claude" else _hosted_web(_posted()))
    elif backend == "claude":
        shown = _CLAUDE[app](_prompt())
    else:
        shown = _HOSTED[app](_posted())

    said = json.dumps(shown, default=str)

    assert "Publish a page?" in said
    assert "Page: Votes" in said and "Who can open it: Ana, Ben and 5 more" in said
    assert "votes-raw" not in said, "the page, never the call"
    if app != "web":  # The web app draws its own Approve and Deny.
        assert "Approve" in said and "Deny" in said
