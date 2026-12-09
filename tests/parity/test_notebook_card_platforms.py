"""The notebook card reads the same on every platform.

The card is the one the stored-card gate posts for a notebook on the owner's rule
(`host_calls.requested_call_card` with its presentation). Each platform's renderer for a
`PostedCard` draws it: Discord's two (the MCP process posts, the bot edits), Slack's Block
Kit, Teams' Adaptive Card, and the web app's card, made from the notice the MCP
process's own poster sends over Postgres and the web app's listener hears. The web card
is checked as the data its chat draws from; that the chat draws the consequence as a
plain line above the labelled facts is proven by the vitest case in
`web/src/modules/chat/Cards.test.tsx`. What a real client shows is the by-hand run's.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from daimon.adapters.discord.posted_controls.view import build_card_view as discord_view
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._own_card import post_own_card
from daimon.adapters.mcp.tools.discord._posted_card import build_card_view as mcp_view
from daimon.adapters.web.card_listener import NoticeListener
from daimon.adapters.web.control_cards import approval_card
from daimon.core import host_calls
from daimon.core.config import AnthropicSettings, DatabaseSettings, Settings
from daimon.core.described.presentation import presentation_for
from daimon.core.posted_controls import PostedCard
from daimon.core.posted_controls.slack_blocks import build_card_blocks
from daimon.core.posted_controls.teams_card import build_adaptive_card
from daimon.core.scope import DeploymentDefault
from daimon.core.stores.domain import Role, TurnOriginRow, WebApprovalCard
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.stores.turn_origins import create_origin
from daimon.core.stores.web_notices import WebControlNotice, WebNotice
from daimon.testing.db import db_nullpool_engine as db_nullpool_engine
from daimon.testing.factories import make_account, make_tenant
from mux.testing.drivers.anthropic.ma import MARouter, build_fake_anthropic
from pydantic import PostgresDsn, SecretStr
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from .drivers.discord_driver import read_call_card

TITLE = 'Publish notebook "q3-forecast"?'
LINES = (
    "Anyone with the link can open it.",
    "Notebook: q3-forecast",
    "Link expires: in 1 day",
    "Editable: No",
)
BUTTONS = ("Approve", "Deny")
ASKER = "4600000000000004"


def _card() -> PostedCard:
    now = datetime.now(UTC)
    row = HostCallCardRow(
        id=uuid.uuid4(), tenant_id=uuid.uuid4(), origin_id=uuid.uuid4(),
        requester_account_id=uuid.uuid4(), requester_platform_user_id=ASKER,
        platform="discord", channel_id="c", thread_id="t", executing_agent_id=uuid.uuid4(),
        executing_ma_agent_id="agent", agent_name="Researcher", tool_name="publish",
        args_digest="d", reference={
            "args": {"what": "notebook", "slug": "q3-forecast"}, "digest": 2,
            "part": "notebook", "revision": 1, "rule": "owner",
        }, status="pending", outcome=None, message_id=None,
        expires_at=now + timedelta(minutes=10),
    )  # fmt: skip
    return host_calls.requested_call_card(row, presentation_for("publish", "notebook"))


def _discord(view: Any) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    read = read_call_card(view.to_components())
    return read.headline, read.facts, read.button_labels


def _slack(blocks: list[dict[str, Any]]) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    section = next(block for block in blocks if block["type"] == "section")
    context = next(block for block in blocks if block["type"] == "context")
    actions = next(block for block in blocks if block["type"] == "actions")
    facts = tuple(
        line for element in context["elements"] for line in str(element["text"]).split("\n")
    )
    labels = tuple(str(element["text"]["text"]) for element in actions["elements"])
    return str(section["text"]["text"]).strip("*"), facts, labels


def _teams(card: dict[str, Any]) -> tuple[str, tuple[str, ...], tuple[str, ...]]:
    body: list[dict[str, Any]] = card["body"]
    texts = [block for block in body if block["type"] == "TextBlock"]
    facts = tuple(str(block["text"]) for block in texts[1:] if block.get("size") != "Small")
    labels = tuple(
        str(action["title"])
        for block in body
        if block["type"] == "ActionSet"
        for action in block["actions"]
    )
    return str(texts[0]["text"]), facts, labels


async def _web(
    sessions: async_sessionmaker[AsyncSession], engine: AsyncEngine, card: PostedCard
) -> WebApprovalCard:
    """The card the web app stores and its chat draws from (`approval_card`), made from
    the notice it hears when the MCP process posts `card` to a web chat."""
    now = datetime.now(UTC)
    async with sessions.begin() as session:
        tenant = await make_tenant(session, platform="web", workspace_id=f"web-{uuid.uuid4()}")
        account = await make_account(session, tenant=tenant)
        origin: TurnOriginRow = await create_origin(
            session, tenant_id=tenant.id, account_id=account.id, platform="web",
            parent_channel_id=f"web:{account.id}", thread_id=f"web:{uuid.uuid4()}",
            responder_ma_agent_id="agent", responder_name="Researcher",
            configuration_target_ma_agent_id=None, configuration_target_name=None,
            role=Role.USER, expires_at=now + timedelta(hours=1), now=now,
            sender_foreign=False, shared_channel=False, chat_session_id="grant-web",
        )  # fmt: skip
    runtime = McpRuntime(
        session_factory=sessions,
        client=build_fake_anthropic(MARouter().dispatch),
        settings=Settings(
            database=DatabaseSettings(url=PostgresDsn("postgresql+asyncpg://web/web")),
            anthropic=AnthropicSettings(api_key=SecretStr("web")),
        ),
        deployment_default=DeploymentDefault(),
    )
    auth = AuthIdentity(account_id=account.id, tenant_id=tenant.id, role=Role.USER)
    heard: asyncio.Queue[WebNotice] = asyncio.Queue()
    listener = NoticeListener(engine, heard.put)
    async with asyncio.TaskGroup() as running:
        listening = running.create_task(listener.run())
        try:
            await asyncio.wait_for(listener.listening.wait(), 10)
            await post_own_card(runtime, auth, origin=origin, card=card)
            notice = await asyncio.wait_for(heard.get(), 10)
        finally:
            listening.cancel()  # the group awaits it
    assert isinstance(notice, WebControlNotice), notice
    return approval_card(notice)


async def test_the_notebook_card_renders_on_every_platform(
    db_session_factory: async_sessionmaker[AsyncSession], db_nullpool_engine: AsyncEngine
) -> None:
    """Title, then the consequence and the facts one per line, then Approve and Deny, the
    same on each platform; nowhere a tool's name or a block of settings."""
    card = _card()
    drawn = {
        "discord (posted)": _discord(mcp_view(card)),
        "discord (edited)": _discord(discord_view(card)),
        "slack": _slack(build_card_blocks(card)),
        "teams": _teams(build_adaptive_card(card)),
    }
    shown = await _web(db_session_factory, db_nullpool_engine, card)

    for platform, words in drawn.items():
        assert words == (TITLE, LINES, BUTTONS), platform
    # The web card keeps the consequence apart from the labelled facts, so its chat draws
    # it as a plain line above them; its buttons the app draws itself.
    assert (shown.title, shown.consequence, shown.details) == (TITLE, LINES[0], LINES[1:])
    web = (shown.title, (LINES[0], *shown.details))
    for title, lines in [web, *((title, facts) for title, facts, _ in drawn.values())]:
        shown = (title, *lines)
        assert not any("publish" in line or "{" in line or "`" in line for line in shown)
