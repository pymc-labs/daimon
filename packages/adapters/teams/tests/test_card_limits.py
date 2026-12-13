"""Every Adaptive Card the Teams adapter and the MCP server send is one Teams renders.

Teams draws cards up to v1.5 and refuses a message over about 28 KB. Each builder gets its
largest accepted inputs, 4-byte emoji wherever text is free (httpx sends raw UTF-8), and ten
times any limit where an input is unbounded, so the builder must bound it itself.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, cast, get_args

import httpx
import pytest
from daimon.adapters.teams import card, memory, privacy_card, routines_card, setup_card
from daimon.adapters.teams.billing_panel import Lookup, checkout_card
from daimon.adapters.teams.billing_panel import panel_card as billing_card
from daimon.adapters.teams.credential_requests import credential_form, oauthdialog
from daimon.adapters.teams.help import COMMAND_HELP, help_card
from daimon.adapters.teams.here import here_card
from daimon.adapters.teams.privacy_panel import NAME_MISMATCH
from daimon.adapters.teams.setup_panel import GONE
from daimon.adapters.teams.tool_confirmation import confirmation_adaptive_card
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.agent_detail_lists import DetailListName
from daimon.core.agent_details import (
    AgentDetails,
    KeyEntry,
    McpServerEntry,
    RepoBinding,
    SkillEntry,
)
from daimon.core.answering_map import (
    AnsweringMap,
    ChannelAnswer,
    ChannelEnvironment,
    SetupThreadRef,
    TenantAnswer,
)
from daimon.core.billing_panel import BillingPanelState, MemberRow, lookup_line
from daimon.core.channel_budget import ChannelBudgetStatus
from daimon.core.confirmation import (
    SEND_BODY_LIMIT,
    SEND_HEADER_BYTES,
    WRITE_BODY_BYTES,
    WRITE_BODY_LIMIT,
    WRITE_PATH_LIMIT,
    ConfirmationPrompt,
    prompt_for_tool_call,
    write_body_size,
)
from daimon.core.continuity.messages import ConfigurationChange
from daimon.core.github_repo_auth import RepoAccess
from daimon.core.here_card import assemble_here_card
from daimon.core.ma import SessionDeletionReport
from daimon.core.mcp_auth import coding_tool_config
from daimon.core.message_split import split_fenced
from daimon.core.models_catalog import ModelChoice
from daimon.core.posted_controls import CardState
from daimon.core.posted_controls.confirmation import ConfirmationCardState, build_confirmation_card
from daimon.core.posted_controls.teams_card import (
    ADAPTIVE_CARD_TYPE,
    build_adaptive_card,
    card_for_request,
)
from daimon.core.privacy import PurgePreview, PurgePreviewRow
from daimon.core.purge import AccountPurgeResult, PurgeReport
from daimon.core.roster import Roster, RosterAgent, paginate
from daimon.core.routines import PANEL_CAP
from daimon.core.scope import AnsweringPlace
from daimon.core.setup_conversations import build_setup_opener
from daimon.core.stores.domain import ChannelBudgetRow, CredentialRequestRow, RoutineRow
from daimon.core.stores.routines import LAST_RESULT_TAIL_MAX
from daimon.core.tool_safety import DAIMON_SERVER_NAME, ToolCall
from daimon.core.turn.notices import TerminationNotice
from daimon.core.turn.state import ContentBlock, ToolUseBlock, TurnState
from daimon.core.turn.status_lines import format_summary
from daimon.core.turn.termination import TerminationReason
from daimon.testing.integration_cards import (
    HOSTILE,
    HOSTILE_LINES,
    MULTI_LINE,
    MULTI_LINE_SHOWN,
    POST_CHANGE,
    POST_LINK,
    call_card,
    chat_prompt,
    largest_cards,
)
from microsoft_teams.api import (
    Account,
    Attachment,
    ConversationAccount,
    MessageActivityInput,
    TaskModuleResponse,
)
from microsoft_teams.cards import AdaptiveCard

from .conftest import MAX_ACTIVITY_BYTES, assert_card_renders

EMOJI = "😀"
NAME = "a" * 64  # agent names: `[A-Za-z0-9_-]{1,64}`
KEY = "K" * 640
CHANNEL = f"19:{'c' * 32}@thread.tacv2;messageid={'1' * 13}"
URL = f"https://example.com/{'u' * 2028}"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
MessageSource = MessageActivityInput | AdaptiveCard | Mapping[str, object]


def _as_sent(source: MessageSource) -> dict[str, Any]:
    """The activity as the SDK posts it; the MCP client's envelope is smaller."""
    if isinstance(source, AdaptiveCard):
        message = MessageActivityInput().add_card(source)
    elif isinstance(source, MessageActivityInput):
        message = source
    else:
        attachment = Attachment(content_type=ADAPTIVE_CARD_TYPE, content=source)
        message = MessageActivityInput().add_attachments(attachment)
    message.from_ = Account(id=f"28:{uuid.UUID(int=1)}", name=NAME)
    message.conversation = ConversationAccount(
        id=CHANNEL, tenant_id=str(uuid.UUID(int=2)), conversation_type="channel"
    )
    return message.model_dump(by_alias=True, exclude_none=True)


def _turn_state() -> card.CardState:
    calls: list[ContentBlock] = [
        ToolUseBlock(
            kind="tool_use",
            id=f"tu_{index}",
            type="agent.mcp_tool_use",
            name=f"{index}{EMOJI * 127}",
            input={},
            mcp_server_name=EMOJI * 100,
        )
        for index in range(10)
    ]
    state = card.CardState(started_at=0.0)
    state = card.on_activity(state, TurnState(content=calls))
    return card.on_message(state, EMOJI * 10_000)


def _answer() -> MessageActivityInput:
    chunks = split_fenced(f"```python\n{EMOJI * 10 * card.TEAMS_LIMIT}", card.TEAMS_LIMIT)
    return card.answer_message(max(chunks, key=len))


def _termination() -> MessageActivityInput:
    notice = TerminationNotice(
        reason=TerminationReason.UPSTREAM,
        title=EMOJI * 10_000,
        next_step=EMOJI * 10_000,
        in_flight=tuple(f"{index}{'t' * 127}" for index in range(20)),
        finished_tools=10**6,
        request_id=f"req_{'r' * 60}",
    )
    return card.notice_card(card.termination_text(notice), summary=_SUMMARY)


# The longest summary line: a 64-character name, 99 hours, the widest cost and balance.
_SUMMARY = format_summary(
    agent_name=NAME, elapsed_seconds=99 * 3600.0, cost="$" + "9" * 12, left="$" + "9" * 15 + " left"
)


def _roster() -> AdaptiveCard:
    rows = tuple(
        RosterAgent(
            name=f"{index:02d}{NAME[2:]}",
            ma_agent_id=f"agent_{index:026d}",
            model_id="claude-opus-4-6",
            is_built_in=False,
        )
        for index in range(3 * setup_card.PAGE_SIZE)
    )
    page = paginate(rows, page=1, page_size=setup_card.PAGE_SIZE)
    roster = Roster(rows=rows, answering=rows[setup_card.PAGE_SIZE])
    return setup_card.roster_card(roster, page, routed={r.name for r in rows}, notice=GONE)


def _details(expanded: DetailListName) -> AdaptiveCard:
    details = AgentDetails(
        ma_agent_id=f"agent_{'0' * 26}",
        name=NAME,
        purpose=EMOJI * 10_000,
        model_id="claude-opus-4-6",
        model_display_name=NAME,
        daimon_managed=False,
        created_by_is_workspace=True,
        created_at=NOW,
        answers_in=tuple(
            AnsweringPlace(tier="channel", channel_id=f"{CHANNEL}{index}") for index in range(500)
        ),
        answers_here=False,
        repo=RepoBinding(
            repo_url=f"https://github.com/{'o' * 39}/{'r' * 100}",
            default_branch="b" * 255,
            access=RepoAccess(kind="needs_attention", credential="none", corrective=EMOJI * 1000),
        ),
        skills=tuple(
            SkillEntry(type="custom", skill_id=f"skill_{index}", title=EMOJI * 64, version="1")
            for index in range(61)
        ),
        skills_listing_truncated=True,
        mcp_servers=tuple(
            McpServerEntry(name=EMOJI * 64, url=f"https://example.com/{index}/{EMOJI * 64}")
            for index in range(61)
        ),
        keys=tuple(KeyEntry(name=f"{KEY}{index}", updated_at=NOW) for index in range(61)),
        applies_note=f"Changes to {NAME} apply from the next message to it.",
    )
    return setup_card.details_card(
        details, here=CHANNEL, page=10**6, coding_tools=True, is_admin=True, expanded=expanded
    )


def _routing() -> AdaptiveCard:
    overrides = tuple(
        ChannelAnswer(channel_id=f"{CHANNEL}{index}", agent_name=NAME) for index in range(100)
    )
    answering_map = AnsweringMap(
        channel_overrides=overrides,
        tenant_default=TenantAnswer(agent_name=NAME),
        deployment_default=NAME,
        tenant_consumes_fallthrough=True,
        setup_threads=tuple(
            SetupThreadRef(
                thread_id=f"{CHANNEL};setup={index}",
                parent_channel_id=CHANNEL,
                target_name=EMOJI * 1000,
                updated_at=NOW,
            )
            for index in range(10)
        ),
        setup_threads_truncated=True,
        channel_environments=tuple(
            ChannelEnvironment(channel_id=f"{CHANNEL}{index}", environment_name=EMOJI * 256)
            for index in range(100)
        ),
        tenant_environment=EMOJI * 256,
        deployment_environment=EMOJI * 256,
    )
    page = paginate(overrides, page=1, page_size=setup_card.PAGE_SIZE)
    return setup_card.routing_card(answering_map, page, is_admin=False, request_agent=NAME)


def _models() -> list[ModelChoice]:
    return [
        ModelChoice(id=f"claude-{index}", label=EMOJI * 64, description=None, is_default=False)
        for index in range(20)
    ]


def _token() -> AdaptiveCard:
    cli, mcp_json = coding_tool_config(agent_name=NAME, public_url=URL, jwt="e" * 1000)
    return setup_card.token_card(agent_name=NAME, cli=cli, mcp_json=mcp_json, jti=str(NOW))


def _welcome() -> AdaptiveCard:
    opener = build_setup_opener(
        target_display=NAME, bot_mention=None, is_admin=False, admin_noun="an admin"
    )
    return setup_card.welcome_card(target_name=NAME, opener=opener, thread_id=f"{CHANNEL};setup=1")


def _routine(index: int = 0) -> RoutineRow:
    return RoutineRow(
        id=uuid.UUID(int=index),
        tenant_id=uuid.UUID(int=0),
        created_by_user_id=None,
        agent_id=f"agent_{index}",
        agent_name=NAME,
        cron_expr="0," * 2000 + "0 * * * *",  # cron has no length limit
        timezone="America/Argentina/ComodRivadavia",
        trigger_message=EMOJI * 10_000,
        enabled=True,
        next_fire_at=None,
        last_fired_at=NOW,
        last_error=None,
        last_result_tail=EMOJI * LAST_RESULT_TAIL_MAX,
        created_at=NOW,
        updated_at=NOW,
    )


def _preview() -> PurgePreview:
    row = PurgePreviewRow(count=10**6, example=EMOJI * 100)
    return PurgePreview(**dict.fromkeys(PurgePreview.model_fields, row))


def _purged() -> AccountPurgeResult:
    counts = dict.fromkeys(PurgeReport.model_fields, 10**6)
    sessions = SessionDeletionReport(deleted=10**6, failed=10**6, upstream_error=True)
    return AccountPurgeResult(db=PurgeReport(**counts), sessions=sessions)


def _billing(*, is_admin: bool) -> AdaptiveCard:
    rows = tuple(
        MemberRow(
            platform_user_id=str(uuid.UUID(int=index)),
            display_name=EMOJI * 100,
            cost_usd=10.0**6,
            turn_count=10**6,
            is_caller=index == 0,
        )
        for index in range(25)
    )
    state = BillingPanelState(
        is_admin=is_admin,
        caller_user_id=str(uuid.UUID(int=0)),
        caller_spend=10.0**6,
        caller_turns=10**6,
        caller_cap=Decimal(1),
        guild_balance_usd=Decimal(-(10**6)),
        guild_spend=10.0**6,
        guild_turns=10**6,
        guild_distinct_members=10**6,
        member_rows=rows,
        over_cap_count=10**6,
        channel_budgets=tuple(
            ChannelBudgetStatus(
                budget=ChannelBudgetRow(
                    id=uuid.UUID(int=index),
                    tenant_id=uuid.UUID(int=0),
                    platform="teams",
                    channel_id=f"19:{'x' * 120}@thread.tacv2",
                    limit_usd=Decimal(10**6),
                    window="fixed",
                    starts_at=NOW,
                    ends_at=NOW,
                    set_by_account_id=None,
                    created_at=NOW,
                    updated_at=NOW,
                ),
                spent_usd=Decimal(10**6),
                is_active=True,
            )
            for index in range(10**3)
        ),
    )
    lookup = Lookup(name=EMOJI * 256, line=lookup_line(10.0**6, 10**6))
    return billing_card(state, since=NOW, place="p" * 22, lookup=lookup)


def _request(kind: str) -> CredentialRequestRow:
    return CredentialRequestRow(
        token="t" * 43,
        kind=kind,
        tenant_id=uuid.UUID(int=0),
        agent_id=uuid.UUID(int=1),
        account_id=uuid.UUID(int=2),
        target=f"{URL}@{'b' * 255}#{'p' * 255}" if kind in ("repo", "skill_repo") else KEY,
        mcp_server_url=URL,
        requester_platform_user_id=str(uuid.UUID(int=3)),
        channel_id=CHANNEL,
        idempotency_key=uuid.UUID(int=4),
        target_name=NAME,
        responder_name=NAME,
        created_at=NOW,
        expires_at=NOW + timedelta(minutes=30),
        used_at=None,
    )


def _posted(kind: str, state: CardState) -> Mapping[str, object]:
    change = ConfigurationChange(
        target_name=NAME,
        kind="key",
        availability="next_message",
        detail=KEY,
        repo=URL,
        branch="b" * 255,
    )
    posted = card_for_request(
        _request(kind),
        state=state,
        outcome=change if state in ("applied", "partial") else None,
        refusal="token_rejected" if state == "refused" else None,
    )
    return build_adaptive_card(posted, token="t" * 43 if state == "requested" else None)


def _confirmation(state: ConfirmationCardState) -> AdaptiveCard:
    call = ToolCall(
        tool_use_id="toolu_1",
        server_name=EMOJI * 64,
        tool_name="t" * 128,
        input={"body": EMOJI * 10_000},
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id=str(uuid.UUID(int=0)), now=NOW)
    confirmation = build_confirmation_card(
        prompt, state=state, token="t" * 64 if state == "pending" else None
    )
    return confirmation_adaptive_card(confirmation, prompt, answered_by=EMOJI * 256)


#: 50 ASCII addresses of 50 bytes, with a long subject and location, fill the 3,000 header bytes.
#: Wide characters fill them with a subject, location and start of 980 bytes each.
_ADDRESSES = [f"{'a' * 35}{n:02d}@example.com" for n in range(25)]
_WIDE = EMOJI * (980 // len(EMOJI.encode()))
#: Microsoft approval cards at the most their tools accept: a 500-character path, a write body
#: of 8,000 characters or 14,000 bytes, and a mail of 50 recipients with an 8,000-character body.
MICROSOFT_CARDS: dict[str, tuple[str, dict[str, object]]] = {
    "write_wide_characters": (
        "microsoft_write",
        {
            "method": "POST",
            "path": f"/me/onenote/pages{EMOJI * 480}",
            "body": EMOJI * (WRITE_BODY_BYTES // len(EMOJI.encode())),
            "file_handle": EMOJI * 500,
        },
    ),
    "write_short_lines": (
        "microsoft_write",
        {
            "method": "POST",
            "path": "/me/onenote/sections/" + "s" * 450 + "/pages",
            "body": "a\n" * (WRITE_BODY_LIMIT // 2),
        },
    ),
    "write_json": (
        "microsoft_write",
        {
            "method": "PATCH",
            "path": "/me/drive/items/x/workbook/worksheets/S/range(address='A1')",
            "body": {"values": [[EMOJI, 1, "a"]] * ((WRITE_BODY_LIMIT - 30) // 20)},
        },
    ),
    "send_short_lines": (
        "microsoft_send",
        {
            "action": "create_event",
            "to": _ADDRESSES,
            "cc": _ADDRESSES,
            "subject": "s" * 250,
            "location": "l" * 200,
            "start": "2026-09-15T10:00",
            "end": "2026-09-15T11:00",
            "body": "a\n" * (SEND_BODY_LIMIT // 2),
        },
    ),
    "send_wide_characters": (
        "microsoft_send",
        {
            "action": "create_event",
            "to": ["a@example.com"],
            "subject": _WIDE,
            "location": _WIDE,
            "start": _WIDE,
            "end": "2026-09-15T11:00",
            "body": "a\n" * (SEND_BODY_LIMIT // 2),
        },
    ),
}


def _microsoft_confirmation(case: str) -> AdaptiveCard:
    tool_name, tool_input = MICROSOFT_CARDS[case]
    call = ToolCall(
        tool_use_id="toolu_1",
        server_name=DAIMON_SERVER_NAME,
        tool_name=tool_name,
        input=tool_input,
    )
    prompt = prompt_for_tool_call(call, requester_platform_user_id=str(uuid.UUID(int=0)), now=NOW)
    confirmation = build_confirmation_card(prompt, state="pending", token="t" * 64)
    return confirmation_adaptive_card(confirmation, prompt)


def _integration_confirmation(case: str) -> AdaptiveCard:
    return _integration_confirmation_of(chat_prompt(*largest_cards()[case]))


def _integration_confirmation_of(prompt: ConfirmationPrompt) -> AdaptiveCard:
    confirmation = build_confirmation_card(prompt, state="pending", token="t" * 64)
    return confirmation_adaptive_card(confirmation, prompt)


MESSAGES: dict[str, Callable[[], MessageSource]] = {
    "status": lambda: card.status_card(_turn_state(), now=99 * 3600.0, cancel_key="k" * 64),
    "answer": _answer,
    "controls": lambda: card.controls_card(_SUMMARY, ask_human=True),
    "termination_notice": _termination,
    "raw_error_notice": lambda: card.notice_card(f"❌ {EMOJI * 10_000}"),
    "interrupted_notice": lambda: card.notice_card(card.INTERRUPTED_NOTICE),
    "roster": _roster,
    "details_skills": lambda: _details("skills"),
    "details_connections": lambda: _details("connections"),
    "details_keys": lambda: _details("keys"),
    "routing": _routing,
    "welcome": _welcome,
    "setup_notice": lambda: setup_card.notice_card(setup_card.ENDED),
    "routines": lambda: routines_card.panel_card(
        [_routine(index) for index in range(PANEL_CAP)],
        10**6,
        user_id="u",
        is_admin=True,
        notice=routines_card.created_notice(NAME, _routine().cron_expr, _routine().timezone),
    ),
    "routine_output": lambda: routines_card.output_card(_routine()),
    "routine_error": lambda: routines_card.output_card(
        _routine().model_copy(update={"last_error": "e" * 500})
    ),
    "routine_delete": lambda: routines_card.confirm_delete_card(_routine()),
    "privacy_none": lambda: privacy_card.no_data_card(NAME),
    "privacy": lambda: privacy_card.panel_card(bot=NAME, policy_url=URL),
    "privacy_export": lambda: privacy_card.export_card(_preview(), bot=NAME),
    "privacy_confirm": lambda: privacy_card.confirm_card(
        _preview(), account_id=uuid.UUID(int=0), name=EMOJI * 256, error=NAME_MISMATCH
    ),
    "privacy_deleted": lambda: privacy_card.post_delete_card(_purged(), bot=NAME),
    "billing_member": lambda: _billing(is_admin=False),
    "billing_admin": lambda: _billing(is_admin=True),
    "billing_checkout": lambda: checkout_card(URL, 100),
    "memory": lambda: memory._card(f"/memories/{EMOJI * 100}.md", EMOJI * 100_000),  # pyright: ignore[reportPrivateUsage]  # what show_memory sends
    "memory_missing": lambda: memory._card(  # pyright: ignore[reportPrivateUsage]
        f"No memory file called /memories/{EMOJI * 10_000}.md.", hint="Send memory to see them all."
    ),
    "help": lambda: help_card(COMMAND_HELP, bot=NAME),
    "here": lambda: here_card(
        assemble_here_card(
            channel_id=f"19:{'x' * 120}@thread.tacv2",
            platform="teams",
            agent_name="*" * 1000,
            tier="channel",
            channel=None,
            tenant=None,
            configuration_target_name="_" * 1000,
            set_by_label=EMOJI * 1000,
            policy=TenantAccessPolicy(),
            details=None,
        )
    ),
    **{
        f"posted_{kind}_{state}": lambda kind=kind, state=state: _posted(kind, state)
        for kind in ("env", "mcp", "mcp_oauth", "repo", "skill_repo")
        for state in get_args(CardState)
    },
    **{
        f"confirmation_{state}": lambda state=state: _confirmation(state)
        for state in get_args(ConfirmationCardState)
    },
    **{
        f"confirmation_{case}": lambda case=case: _microsoft_confirmation(case)
        for case in MICROSOFT_CARDS
    },
    # The largest built-in integration write cards: the chat card, whose Details show every
    # fact whole, and the call card, whose face does.
    **{
        f"integration_{case}": lambda case=case: _integration_confirmation(case)
        for case in largest_cards()
    },
    **{
        f"integration_call_{case}": lambda case=case: build_adaptive_card(
            call_card(*largest_cards()[case]), token=None
        )
        for case in largest_cards()
    },
}


def test_a_multi_line_post_shows_its_paragraphs_in_teams_details_and_call_card() -> None:
    """Every line of the post, under its label after a mark, in one text run of the chat
    card's Details and in one text of the call card."""
    whole = "\n".join(MULTI_LINE_SHOWN)
    chat = _integration_confirmation_of(chat_prompt(*MULTI_LINE))
    called = build_adaptive_card(call_card(*MULTI_LINE), token=None)
    for sent in (chat.model_dump(by_alias=True, exclude_none=True), called):
        assert whole in _all_text(sent), "the paragraphs, each line marked"


def _texts_by_type(value: object) -> list[tuple[str, str]]:
    """Each element's type and text, through the whole card."""
    if isinstance(value, list):
        return [t for item in cast(list[object], value) for t in _texts_by_type(item)]
    if isinstance(value, dict):
        found = cast(dict[str, object], value)
        text = found.get("text")
        own = [(str(found.get("type")), text)] if isinstance(text, str) else []
        return own + [t for item in found.values() for t in _texts_by_type(item)]
    return []


def test_other_people_s_text_shows_as_typed_on_every_teams_card() -> None:
    """Markdown, links, mentions, a code fence and a heading in a post reach the chat card's
    face and Details and the call card only in text runs, which Teams draws without
    Markdown; no text block, which Teams formats, carries any of it."""
    chat = _integration_confirmation_of(chat_prompt(*HOSTILE))
    called = build_adaptive_card(call_card(*HOSTILE), token=None)
    for sent in (chat.model_dump(by_alias=True, exclude_none=True), called):
        holding = [(kind, text) for kind, text in _texts_by_type(sent) if HOSTILE_LINES[0] in text]
        assert holding and {kind for kind, _ in holding} == {"TextRun"}, holding
        assert any(all(line in text for line in HOSTILE_LINES) for _, text in holding)


def test_a_post_s_change_links_to_the_post_with_a_button_daimon_built() -> None:
    chat = _integration_confirmation_of(chat_prompt(*POST_CHANGE))
    called = build_adaptive_card(call_card(*POST_CHANGE), token=None)
    for sent in (chat.model_dump(by_alias=True, exclude_none=True), called):
        opens = [a for a in _actions(sent) if a.get("type") == "Action.OpenUrl"]
        assert [(a["title"], a["url"]) for a in opens] == [POST_LINK]


def _actions(value: object) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [a for item in cast(list[object], value) for a in _actions(item)]
    if isinstance(value, dict):
        found = cast(dict[str, Any], value)
        own = [found] if str(found.get("type", "")).startswith("Action.") else []
        return own + [a for item in found.values() for a in _actions(item)]
    return []


def _all_text(value: object) -> list[str]:
    if isinstance(value, list):
        return [t for item in cast(list[object], value) for t in _all_text(item)]
    if isinstance(value, dict):
        found = cast(dict[str, object], value)
        own = [found["text"]] if isinstance(found.get("text"), str) else []
        return own + [t for item in found.values() for t in _all_text(item)]
    return []


# Dialogs are invoke responses, never posted, so the message cap does not apply.
DIALOGS: dict[str, Callable[[], AdaptiveCard | TaskModuleResponse]] = {
    "new_agent_form": lambda: setup_card.new_agent_form(
        _models(), {"name": NAME, "purpose": EMOJI * 1000, "model": "claude-0"}, EMOJI * 1000
    ),
    "token": _token,
    "routine_form": lambda: routines_card.create_form(
        [f"{index:03d}{NAME[3:]}" for index in range(100)],
        {"agent": NAME, "cron": "c" * 100, "timezone": "t" * 100, "message": EMOJI * 1000},
        EMOJI * 1000,
    ),
    "credential_form": lambda: credential_form(_request("env"), EMOJI * 100),
    "credential_oauth": lambda: oauthdialog(_request("mcp_oauth"), URL),
}


@pytest.mark.parametrize("case", MESSAGES)
def test_message_fits_teams_when_every_input_is_at_its_worst(case: str) -> None:
    activity = _as_sent(MESSAGES[case]())
    for attachment in activity.get("attachments", []):
        assert_card_renders(attachment["content"])
    size = len(httpx.Request("POST", "https://smba.example", json=activity).content)
    assert size < MAX_ACTIVITY_BYTES, (
        f"the message is {size:,} bytes; keep it under {MAX_ACTIVITY_BYTES:,}"
    )


@pytest.mark.parametrize("case", DIALOGS)
def test_dialog_renders_in_teams_when_every_input_is_at_its_worst(case: str) -> None:
    source = DIALOGS[case]()
    dumped = source.model_dump(by_alias=True, exclude_none=True)
    assert_card_renders(
        dumped if isinstance(source, AdaptiveCard) else dumped["task"]["value"]["card"]["content"]
    )


@pytest.mark.parametrize("case", MICROSOFT_CARDS)
def test_microsoft_worst_cases_are_inputs_the_tools_accept(case: str) -> None:
    """The cases above must be calls the tools let through, not larger ones."""
    tool_name, data = MICROSOFT_CARDS[case]
    if tool_name == "microsoft_write":
        size, size_bytes = write_body_size(data.get("body"))
        assert size <= WRITE_BODY_LIMIT and size_bytes <= WRITE_BODY_BYTES
        assert len(str(data["path"])) <= WRITE_PATH_LIMIT
    else:
        header = [
            *cast(list[str], data["to"]),
            *cast(list[str], data.get("cc", [])),
            *(
                str(data.get(key) or "")
                for key in ("subject", "location", "start", "end", "time_zone")
            ),
        ]
        assert sum(len(field.encode()) for field in header) <= SEND_HEADER_BYTES
        assert len(str(data["body"])) <= SEND_BODY_LIMIT
