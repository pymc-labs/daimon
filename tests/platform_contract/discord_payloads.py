"""Discord message bodies built by the adapter's own builders.

Each payload is the REST body for `POST /channels/{id}/messages`, serialized the way
discord.py sends it (`view.to_components()`). Every card of Daimon's own is a Components
V2 container with no accent colour: it carries the `IS_COMPONENTS_V2` flag and no
`content` or `embeds`. The turn card is one too, with Stop inside while it works; the
answer stays plain message text.

Not covered: modals, which Discord accepts only as an interaction response and so cannot be
posted to a channel (the repo's `scripts/lint_discord_modals.py` covers them statically), and
the wizard, routines panel and agent-setup detail/routing views, which need a runtime and
database to construct.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

from .loaders import DISCORD_TESTS, SLACK_TESTS, call_in_event_loop, load_test_module
from .registry import entry

IS_COMPONENTS_V2 = 1 << 15


def _layout_body(view: Any) -> dict[str, Any]:
    return {"flags": IS_COMPONENTS_V2, "components": view.to_components()}


def _classic_body(*, view: Any = None, content: str | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {}
    if content:
        body["content"] = content
    if view is not None:
        body["components"] = view.to_components()
    return body


def _stop_view() -> Any:
    from daimon.adapters.discord.views import CancelView

    return CancelView(allowed_user_id=1, cancel=asyncio.Event(), turn_id=uuid.uuid4())


def _finished_card(text: str) -> dict[str, Any]:
    """A finished turn card: its text in a card, with no controls."""
    from daimon.adapters.discord.card import card_view

    return _layout_body(card_view(text))


def _turn_text(phase: str, **fields: Any) -> str:
    """The turn card's text, which its card shows."""
    from daimon.adapters.discord.embed import card_content, to_embed_data
    from daimon.core.turn.card_state import CardState, TurnPhase

    state = CardState(
        phase=getattr(TurnPhase, phase), agent_name="Atlas", started_at=100.0, **fields
    )
    return card_content(to_embed_data(state, now=142.0))


@entry("stop_button_view", "discord", "message")
def stop_button_view() -> Any:
    return call_in_event_loop(lambda: _layout_body(_stop_view()))


@entry("turn_card_working_with_stop", "discord", "message")
def turn_card_working_with_stop() -> Any:
    text = _turn_text(
        "TOOL_RUNNING",
        plan_lines=("☑️ Load the data", "⏳ Fit the model", "☐ Write it up"),
        tool_lines=("+3 earlier", "☑️ Read a file", "⏳ Running a command"),
        text_preview="Preview text.",
        cost_str="$0.04",
    )
    return call_in_event_loop(lambda: _layout_body(_stop_view().show(text)))


@entry("turn_card_done", "discord", "message")
def turn_card_done() -> Any:
    return call_in_event_loop(lambda: _finished_card(_turn_text("DONE", cost_str="$0.04")))


@entry("turn_card_error", "discord", "message")
def turn_card_error() -> Any:
    return call_in_event_loop(
        lambda: _finished_card(_turn_text("ERROR", error_reason="rate limited"))
    )


@entry("help_view_v2", "discord", "message")
def help_view_v2() -> Any:
    from daimon.adapters.discord.commands.help import build_help_view

    return call_in_event_loop(lambda: _layout_body(build_help_view("research-bot")))


@entry("privacy_panel_v2", "discord", "message")
def privacy_panel_v2() -> Any:
    from daimon.adapters.discord.privacy_panel.panel import PrivacyPanelView
    from daimon.adapters.discord.privacy_panel.state import HeldAccount, PrivacyPanel

    runtime = MagicMock()
    runtime.settings.privacy_policy_url = "https://example.com/privacy"
    runtime.settings.terms_url = None
    runtime.settings.privacy.delete_enabled = True
    runtime.settings.discord.bot_display_name = "research-bot"

    def build() -> dict[str, Any]:
        held = HeldAccount(uuid.uuid4(), uuid.UUID(int=101))
        return _layout_body(
            PrivacyPanelView(
                PrivacyPanel(runtime, user_id=1, user_name="example", guild_id=101, chosen=held)
            )
        )

    return call_in_event_loop(build)


@entry("expired_panel_v2", "discord", "message")
def expired_panel_v2() -> Any:
    from daimon.adapters.discord.agent_setup.expiry import build_expired_view

    return call_in_event_loop(lambda: _layout_body(build_expired_view()))


@entry("billing_panel_v2", "discord", "message")
def billing_panel_v2() -> Any:
    from daimon.adapters.discord import layout
    from daimon.adapters.discord.billing_panel.panel import build_billing_container
    from daimon.core.billing_panel import BillingPanelState, MemberRow

    state = BillingPanelState(
        is_admin=True,
        caller_user_id="1",
        caller_spend=1.5,
        caller_turns=3,
        caller_cap=None,
        guild_balance_usd=Decimal("50.00"),
        guild_spend=10.0,
        guild_turns=20,
        guild_distinct_members=2,
        member_rows=(
            MemberRow(
                platform_user_id="2",
                display_name="Sam",
                cost_usd=8.0,
                turn_count=15,
                is_caller=False,
            ),
        ),
        over_cap_count=0,
    )
    container = build_billing_container(
        state, now=datetime(2025, 1, 15, tzinfo=UTC), since=datetime(2025, 1, 1, tzinfo=UTC)
    )
    return call_in_event_loop(lambda: _layout_body(layout.static_view(container)))


@entry("posted_card_requested_v2", "discord", "message")
def posted_card_requested_v2() -> Any:
    from daimon.adapters.discord.posted_controls.view import build_card_view

    tests = load_test_module(DISCORD_TESTS / "test_posted_controls_view.py")
    return call_in_event_loop(lambda: _layout_body(build_card_view(tests._requested_card())))


@entry("tool_confirmation_pending_v2", "discord", "message")
def tool_confirmation_pending_v2() -> Any:
    from daimon.adapters.discord.tool_confirmation import build_confirmation_view
    from daimon.core.confirmation import ConfirmationPrompt
    from daimon.core.posted_controls.confirmation import build_confirmation_card

    prompt = ConfirmationPrompt(
        title="Confirm this action?",
        requester_platform_user_id="100000000000000001",
        expires_at=datetime(2026, 12, 10, tzinfo=UTC),
    )
    card = build_confirmation_card(prompt, state="pending", token="pending-card")
    return call_in_event_loop(lambda: _layout_body(build_confirmation_view(card, prompt)))


def _feedback_prompt(*, shared: bool) -> dict[str, Any]:
    """The DM the bot sends after a feedback reaction: a card with its button inside."""
    from daimon.adapters.discord.card import card_rows
    from daimon.adapters.discord.feedback_button import FeedbackButton
    from daimon.adapters.discord.feedback_reactions import feedback_prompt_card

    link = "https://discord.com/channels/1/2/3"

    def build() -> dict[str, Any]:
        controls = card_rows([FeedbackButton(feedback_id=str(uuid.uuid4()))])
        return _layout_body(feedback_prompt_card(link, shared=shared, controls=controls))

    return call_in_event_loop(build)


entry("feedback_prompt", "discord", "message")(lambda: _feedback_prompt(shared=False))
entry("feedback_prompt_shared", "discord", "message")(lambda: _feedback_prompt(shared=True))


def _version_buttons(*, name: str | None) -> dict[str, Any]:
    """An older answer's two buttons once its file went to a newer version. Only the
    components: a message whose file was all it held keeps nothing else."""
    import discord
    from daimon.adapters.discord.document_versions import add_version_buttons

    def build() -> dict[str, Any]:
        view = add_version_buttons(
            discord.ui.View(timeout=None),
            row=0,
            newer_url="https://discord.com/channels/1/2/3",
            tenant_id=uuid.uuid4(),
            row_id=uuid.uuid4(),
            version_no=2,
            name=name,
        )
        return _classic_body(view=view)

    return call_in_event_loop(build)


entry("document_version_buttons", "discord", "message")(lambda: _version_buttons(name=None))
entry("document_version_buttons_named", "discord", "message")(
    lambda: _version_buttons(
        name="acme-statement-of-work-for-the-second-phase-of-the-regional-rollout-programme-v1.pdf"
    )
)


@entry("here_card_v2", "discord", "message")
def here_card_v2() -> Any:
    import discord
    from daimon.adapters.discord.card import card_rows
    from daimon.adapters.discord.commands.here import build_here_card

    here_tests = load_test_module(SLACK_TESTS / "test_here.py")
    card = here_tests._card("channel").model_copy(update={"platform": "discord"})

    def build() -> dict[str, Any]:
        link = discord.ui.Button(label="Open in web", url="https://daimon.example/web")
        return _layout_body(build_here_card(card, controls=card_rows([link])))

    return call_in_event_loop(build)


@entry("notice_card_v2", "discord", "message")
def notice_card_v2() -> Any:
    from daimon.adapters.discord.card import notice_card

    return call_in_event_loop(
        lambda: _layout_body(notice_card("Only the command invoker can use these buttons."))
    )


@entry("github_connect_card_v2", "discord", "message")
def github_connect_card_v2() -> Any:
    """The private connection card: who asks, what to do, and the link as a button inside."""
    import discord
    from daimon.adapters.discord.agent_setup.github_connect_card import connect_card
    from daimon.adapters.discord.card import card_rows
    from daimon.core.github_connect_cards import build_connect_card

    card = build_connect_card(
        agent_name="research-bot",
        identity_enabled=True,
        avatar_url=None,
        public_base_url="https://daimon.example",
        variant="B",
    )

    def build() -> dict[str, Any]:
        link = discord.ui.Button(label="Connect GitHub", url="https://daimon.example/connect")
        return _layout_body(connect_card(card, controls=card_rows([link])))

    return call_in_event_loop(build)


@entry("github_request_card_v2", "discord", "message")
def github_request_card_v2() -> Any:
    """The requester's thread card the MCP server posts, its persistent buttons inside."""
    from daimon.adapters.mcp.tools.github_request_delivery import (
        _discord_card,  # pyright: ignore[reportPrivateUsage]
    )
    from daimon.core.github_request_cards import RequestCard

    card = RequestCard(
        "Let research-bot use a repo that isn't connected yet?\nCan: read only.",
        "Connect and add",
        ("Decline", "Hide for me"),
    )
    return call_in_event_loop(
        lambda: _layout_body(_discord_card(card, request_id=uuid.uuid4(), link_url=None))
    )


@entry("secret_share_card_v2", "discord", "message")
def secret_share_card_v2() -> Any:
    from daimon.adapters.mcp.tools.secret_shares import share_card
    from daimon.core import secret_shares as words

    text = words.card_text(
        sender="1", recipient="2", label="Toggl", expires_at=datetime(2026, 12, 11, tzinfo=UTC)
    )
    custom_id = words.build_custom_id(str(uuid.uuid4()), str(uuid.uuid4()))
    return call_in_event_loop(lambda: _layout_body(share_card(text, custom_id, "Reveal")))


@entry("error_dm_card_v2", "discord", "message")
def error_dm_card_v2() -> Any:
    """The raw body the scheduler and MCP hosts DM without discord.py."""
    from daimon.core.discord_card import card_message_body

    body = card_message_body("Open /routines to fix it.", title="A routine could not run")
    return {key: value for key, value in body.items() if value is not None}
