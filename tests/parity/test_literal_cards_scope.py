"""Only a built-in integration's write card shows its text literally; every other card draws
as it did before.

The deliberate difference, and its reason: a built-in integration's card is literal
because what a person approves must be exactly what is sent (`daimon.core.card_text`). It
is drawn so on Discord, Slack, Teams and the web app, chat card and call card alike.
Every other tool's card keeps its own rendering until a change of its own: those cards
are in use with every switch Off, and this change must make no difference there.

A card is a built-in integration's only when the tool is Daimon's own: on a chat card, a
call to one of Daimon's own servers (`prompt_for_tool_call`'s `trusted_servers`; the
connector relay passes none); on a call card, Daimon's own route (`host_calls.ROUTE_DAIMON`).
An external tool named exactly like a built-in write keeps its own card.

`literal_cards_base.json` is what the code before literal cards drew for one ordinary
tool's chat card (Daimon's own tool and another server's), with a bare web address, a
mention, `@everyone`, an emoji code, a timestamp, a custom emoji and Markdown lists, for one
ordinary call card, and for a tool server's tool and a connector tool named like each
built-in write, on a chat card and a call card. It was made by running `render()` below
against that code; each platform's test compares today's drawing with it, except the one
fix recorded in `FIXED`. Discord's buttons with no id of their own get a random one each
time, so those ids are left out.
"""

from __future__ import annotations

import json
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

import discord
from daimon.adapters.discord.posted_controls import build_card_view
from daimon.adapters.discord.tool_confirmation import build_confirmation_view, details_pages
from daimon.adapters.slack.tool_confirmation import (
    _attachment,  # pyright: ignore[reportPrivateUsage]
    _plain_message_text,  # pyright: ignore[reportPrivateUsage]
)
from daimon.adapters.teams.tool_confirmation import confirmation_adaptive_card
from daimon.core.confirmation import prompt_for_tool_call
from daimon.core.host_calls import requested_call_card
from daimon.core.posted_controls.confirmation import build_confirmation_card
from daimon.core.posted_controls.slack_blocks import build_card_blocks
from daimon.core.posted_controls.teams_card import build_adaptive_card
from daimon.core.stores.host_call_cards import HostCallCardRow
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall

BASE = Path(__file__).with_name("literal_cards_base.json")
NOW = datetime(2026, 1, 1, tzinfo=UTC)
VALUE = "Bug at https://x.example/a_b <@123456789012345678> @everyone :smile: <t:1700000000:R>"
ARGS = {"title": VALUE, "body": "1. first\n* second <:e:123456789012345678>\n- third"}
#: The cards drawn literally, and why. Only these.
LITERAL: dict[str, str] = {
    "integration write": "what a person approves must be exactly what is sent",
}
_RANDOM_ID = re.compile(r"[0-9a-f]{32}")
#: Every built-in integration write's name, as a name another tool may also have.
WRITES: Final = ("dub_create", "linkedin_create", "linkedin_update", "linkedin_delete")
WRITE_ARGS: Final[dict[str, Any]] = {
    "url": "https://x.example/a_b", "key": "1. spring", "page_name": "Example Co",
    "commentary": "*Hi* <@123456789012345678> :smile:", "post_urn": "urn:li:share:5",
    "current_text": "1. first\n- second", "extra": "kept on an external tool's card",
}  # fmt: skip
#: Cards that differ from the base on purpose, and why. Before, an external tool through the
#: connector relay named exactly like Dub's write got Dub's layout, which drops the inputs
#: outside its facts; it now shows its whole input like every other external tool's call.
FIXED: Final[dict[str, str]] = {
    f"call_connector_dub_create_{p}": "an external tool shows its whole input, as any other"
    for p in ("discord", "slack", "teams")
}


def _view(view: discord.ui.LayoutView) -> list[list[object]]:
    out: list[list[object]] = []
    for item in view.walk_children():
        if isinstance(item, discord.ui.TextDisplay):
            out.append(["text", item.content])
        elif isinstance(item, discord.ui.Button):
            own = item.custom_id if not _RANDOM_ID.fullmatch(item.custom_id or "") else None
            out.append(["button", item.label, str(item.style), item.url, own])
    return out


def _chats() -> list[tuple[str, str, str, frozenset[str], dict[str, Any]]]:
    """Each ordinary chat card: its name, server, tool, Daimon's own servers, and input."""
    own = frozenset({DAIMON_SERVER_NAME})
    cases = [
        ("generic", "linear", "create_issue", own, {**ARGS, "agent_name": "Helper"}),
        ("own", DAIMON_SERVER_NAME, "add_skill", own, {**ARGS, "agent_name": "Helper"}),
    ]
    for tool in WRITES:
        # A tool server's own tool named like a built-in write, and the same name through a
        # provider turn's connector, where no server is Daimon's own.
        cases.append((f"external_{tool}", "linkedin", tool, own, WRITE_ARGS))
        cases.append((f"connector_{tool}", DAIMON_SERVER_NAME, tool, frozenset(), WRITE_ARGS))
    return cases


def _call_row(tool: str, route: str, args: dict[str, Any]) -> HostCallCardRow:
    return HostCallCardRow(
        id=uuid.UUID(int=1), tenant_id=uuid.UUID(int=2), origin_id=uuid.UUID(int=3),
        requester_account_id=uuid.UUID(int=4), requester_platform_user_id="111",
        platform="discord", channel_id="C1", thread_id="T1", executing_agent_id=uuid.UUID(int=5),
        executing_ma_agent_id="agt", agent_name="Researcher", tool_name=tool,
        args_digest="d", reference={"route": route, "args": args, "title": None},
        status="pending", outcome=None, message_id=None, expires_at=NOW,
    )  # fmt: skip


def render() -> dict[str, Any]:
    """Each platform's drawing of the ordinary cards, as JSON."""
    out: dict[str, Any] = {}
    for name, server, tool, trusted, given in _chats():
        call = ToolCall(tool_use_id="t", server_name=server, tool_name=tool, input=given)
        prompt = prompt_for_tool_call(
            call, requester_platform_user_id="111", now=NOW, trusted_servers=trusted
        )
        card = build_confirmation_card(prompt, state="pending", token="tok_abcdefgh")
        out[f"{name}_prompt"] = prompt.model_dump(mode="json")
        out[f"{name}_discord_face"] = _view(build_confirmation_view(card, prompt))
        out[f"{name}_discord_details"] = details_pages(prompt.detail_lines)
        out[f"{name}_slack_face"] = _attachment(card, prompt)
        out[f"{name}_slack_details_text"] = _plain_message_text("\n".join(prompt.detail_lines))
        out[f"{name}_teams"] = confirmation_adaptive_card(card, prompt).model_dump(
            by_alias=True, exclude_none=True, mode="json"
        )
    calls = [("call", "create_issue", "daimon", ARGS)]
    # An external tool server's tool named like a built-in write, through the connector relay.
    calls += [(f"call_connector_{tool}", tool, "connector", WRITE_ARGS) for tool in WRITES]
    for name, tool, route, given in calls:
        posted = requested_call_card(_call_row(tool, route, given))
        out[f"{name}_discord"] = _view(build_card_view(posted))
        out[f"{name}_slack"] = build_card_blocks(posted)
        out[f"{name}_teams"] = build_adaptive_card(posted, token=None)
    return json.loads(json.dumps(out, ensure_ascii=False, default=str))


def _now_and_base(platform: str) -> list[tuple[str, object, object]]:
    now, base = render(), json.loads(BASE.read_text())
    assert set(now) == set(base)
    return [(k, now[k], base[k]) for k in sorted(base) if platform in k and k not in FIXED]


def test_an_external_tool_named_like_dub_s_write_shows_its_whole_input() -> None:
    """The one recorded fix (`FIXED`): the base drew Dub's layout for it; it now draws what
    an external tool named like LinkedIn's writes draws, which the base drew too."""
    now, base = render(), json.loads(BASE.read_text())
    assert set(FIXED) <= set(now)
    for key in FIXED:
        assert "Make a Dub short link?" in json.dumps(base[key], ensure_ascii=False), key
        like = key.replace("dub_create", "linkedin_create")
        renamed = json.dumps(now[key]).replace("dub_create", "linkedin_create")
        assert json.loads(renamed) == base[like], key


def test_other_tools_cards_draw_as_before_on_discord() -> None:
    for key, now, base in _now_and_base("discord"):
        assert now == base, key


def test_other_tools_cards_draw_as_before_on_slack() -> None:
    for key, now, base in _now_and_base("slack"):
        assert now == base, key


def test_other_tools_cards_draw_as_before_on_teams() -> None:
    for key, now, base in _now_and_base("teams"):
        assert now == base, key


def test_other_tools_prompts_are_as_before_and_not_literal() -> None:
    """The prompt the web app draws from is unchanged too, with no `literal` mark, so the
    web app keeps its older drawing for it (`web/src/modules/chat/Cards.test.tsx`)."""
    for key, now, base in _now_and_base("prompt"):
        assert now == base, key
        assert isinstance(now, dict) and "literal" not in now and "links" not in now


def test_only_integration_write_cards_are_literal() -> None:
    """The recorded difference (`LITERAL`): every integration write's card is literal on
    the chat card and the call card; no other card is."""
    from daimon.core.integration_registry import CARDS
    from daimon.testing.integration_cards import call_card, chat_prompt, largest_cards

    assert set(LITERAL) == {"integration write"}
    for tool, given in largest_cards().values():
        assert tool in CARDS
        assert chat_prompt(tool, given).literal and call_card(tool, given).literal
    assert '"literal"' not in json.dumps(render()), "no ordinary card is marked literal"
