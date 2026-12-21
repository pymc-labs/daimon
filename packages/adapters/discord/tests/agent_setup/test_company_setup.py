"""Private coding-tool setup choices and literal connection instructions."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Coroutine, Iterator
from contextlib import asynccontextmanager, suppress
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import discord
import pytest
from daimon.adapters.discord.agent_setup.company_setup import (
    Action,
    ChatAction,
    CompanySetupChoice,
    Entry,
    SearchLookup,
    SearchResult,
    SetupEntries,
    current_action,
    instruction_messages,
    present_company_setup,
    show_access_button,
)
from daimon.adapters.discord.agent_setup.navigation import PanelViewBase
from daimon.adapters.discord.agent_setup.state import PanelState
from daimon.core.company_data import CompanyConnection
from daimon.core.discord_card import component_text
from daimon.core.stores.coding_key_claims import count_claims_for_account
from daimon.core.stores.mcp_tokens import count_tokens_for_account, create_mcp_token_row
from daimon.testing.factories import make_account, make_tenant
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

KEY = CompanyConnection(
    platform="discord",
    workspace_id="19",
    workspace_name="Workspace 19",
    server="records",
    entrance="key",
    address="https://app.example.test/base/personal/discord/mcp-identity/19/records",
    reads=("records_search", "records_get"),
)

HUB = CompanyConnection(
    platform="discord",
    workspace_id="19",
    workspace_name="Workspace 19",
    server="records",
    entrance="hub",
    address="https://hub.example.test/base/personal/discord/mcp-identity/19/records",
    reads=("records_search", "records_get"),
)

INTRO = "Connect as yourself to search company data you’re allowed to see."
KEY_BLOCK = (
    "```\nWorkspace 19 (discord:19)\nrecords\nAvailable tools: records_search, records_get\n"
    "Connection: https://app.example.test/base/personal/discord/mcp-identity/19/records\n```"
)
HUB_BLOCK = (
    "```\nWorkspace 19 (discord:19)\nrecords\nAvailable tools: records_search, records_get\n"
    "Connection: https://hub.example.test/base/personal/discord/mcp-identity/19/records\n```"
)
ACTIONS = (
    "Use `list_company_data` to see your connections and `check_company_data` to check one.\n"
    "To change company data, ask in a Daimon chat where you can approve it."
)
PROFILE = "Create a company-data key in Profile. It expires after 30 days. Keep it private."
SIGN_IN = "When your coding tool asks, sign in with the account you use on this server."
PARTIAL = "Some connections couldn’t be checked. Try again later."
KEY_TEXT = f"{INTRO}\n\n{KEY_BLOCK}\n\n{ACTIONS}\n\n{PROFILE}"
HUB_TEXT = f"{INTRO}\n\n{HUB_BLOCK}\n\n{ACTIONS}\n\n{SIGN_IN}"
BOTH_TEXT = f"{INTRO}\n\n{KEY_BLOCK}\n\n{HUB_BLOCK}\n\n{ACTIONS}\n\n{PROFILE}\n\n{SIGN_IN}"
PARTIAL_TEXT = f"{KEY_TEXT}\n\n{PARTIAL}"
EMPTY = "You have no company-data connections available."
FAILED = "Daimon can’t check your access right now. Try again later."
INVOKER = "Only the command invoker can use these buttons."
STALE = "This panel has moved on. Use the controls currently shown."
BUSY = "This request is already in progress."
REFUSAL = (
    "Only an admin or this agent's owner can make a coding key.\n\n"
    'Ask one of them to open this agent\'s Details and press "Use from your coding tools".'
)
CHOICE = (
    "**What do you want to do?**\n\n"
    "**Chat with the agent**\n"
    "Connect this agent to your coding tool.\n\n"
    "**Search company data**\n"
    "Search as yourself, using only the data your company lets you see."
)


class Parent(PanelViewBase):
    def current(self) -> bool:
        return not self.is_finished() and not self._is_superseded()


def physical_press(*, user_id: int = 42, guild_id: int | None = 19) -> MagicMock:
    interaction = MagicMock(spec=discord.Interaction)
    interaction.user = MagicMock(spec=discord.Member)
    interaction.user.id = user_id
    interaction.guild_id = guild_id
    return prepare(interaction)


def prepare(interaction: MagicMock) -> MagicMock:
    interaction.user.guild_permissions.administrator = False
    interaction.response.is_done = MagicMock(return_value=False)

    async def acknowledge(**kwargs: object) -> None:
        interaction.response.is_done.return_value = True

    interaction.response.defer = AsyncMock(side_effect=acknowledge)
    interaction.response.send_message = AsyncMock(side_effect=acknowledge)
    interaction.response.edit_message = AsyncMock()
    interaction.followup.send = AsyncMock()
    interaction.edit_original_response = AsyncMock()
    interaction.delete_original_response = AsyncMock()
    interaction.channel = MagicMock()
    interaction.channel.send = AsyncMock()
    interaction.message = MagicMock()
    interaction.message.reply = AsyncMock()
    interaction.user.send = AsyncMock()
    return interaction


@pytest.fixture
async def parent(mock_interaction: MagicMock, account_id: UUID) -> AsyncIterator[Parent]:
    mock_interaction.guild_id = 19
    mock_interaction.user.id = 42
    state = PanelState(roster=[], selected=None, account_id=account_id, guild_id=19)
    view = Parent(state, runtime=MagicMock(), allowed_user_id=42)
    view.bind_render_interaction(prepare(mock_interaction), panel=state)
    try:
        yield view
    finally:
        view.stop()


@pytest.fixture
def entries(parent: Parent) -> SetupEntries:
    return SetupEntries(allowed_user_id=42, guild_id=19, parent_current=parent.current)


class Actions:
    def __init__(self) -> None:
        self.chat_calls: list[discord.Interaction] = []
        self.lookup_calls: list[tuple[int, int]] = []
        self.result = SearchResult((KEY,))

    async def chat(self, interaction: discord.Interaction) -> None:
        self.chat_calls.append(interaction)

    async def lookup(self, user_id: int, guild_id: int) -> SearchResult:
        self.lookup_calls.append((user_id, guild_id))
        return self.result


@pytest.fixture
def actions() -> Actions:
    return Actions()


async def begin(entries: SetupEntries, press: MagicMock) -> Entry:
    entry = await entries.begin(press)
    assert entry is not None, "a fresh press on the current parent has an entry"
    return entry


async def show(
    entries: SetupEntries,
    *,
    chat: bool,
    search: SearchResult,
    chat_action: ChatAction,
    search_lookup: SearchLookup,
) -> MagicMock:
    press = physical_press()
    await present_company_setup(
        press,
        entry=await begin(entries, press),
        chat=chat,
        search=search,
        chat_action=chat_action,
        search_lookup=search_lookup,
    )
    return press


async def show_choice(
    entries: SetupEntries,
    actions: Actions,
    *,
    chat_action: ChatAction | None = None,
    search_lookup: SearchLookup | None = None,
) -> tuple[MagicMock, CompanySetupChoice]:
    press = await show(
        entries,
        chat=True,
        search=SearchResult((KEY,)),
        chat_action=chat_action or actions.chat,
        search_lookup=search_lookup or actions.lookup,
    )
    press.response.send_message.assert_awaited_once()
    view = press.response.send_message.call_args.kwargs["view"]
    assert isinstance(view, CompanySetupChoice), "the separate reply carries the real choice"
    return press, view


def assert_private(kwargs: dict[str, Any]) -> None:
    assert kwargs["ephemeral"] is True, "the reply belongs to the person who pressed"
    assert kwargs["allowed_mentions"].to_dict() == {"parse": []}, "the reply cannot ping anyone"


def assert_no_other_route(press: MagicMock) -> None:
    press.channel.send.assert_not_awaited()
    press.message.reply.assert_not_awaited()
    press.user.send.assert_not_awaited()
    press.response.edit_message.assert_not_awaited()
    press.edit_original_response.assert_not_awaited()
    press.delete_original_response.assert_not_awaited()


def assert_text(press: MagicMock, expected: tuple[str, ...], *, deferred: bool = False) -> None:
    if deferred:
        press.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
        press.response.send_message.assert_not_awaited()
        calls = press.followup.send.await_args_list
    else:
        press.response.defer.assert_not_awaited()
        press.response.send_message.assert_awaited_once()
        calls = [press.response.send_message.await_args, *press.followup.send.await_args_list]
    assert tuple(call.kwargs["content"] for call in calls) == expected, (
        "every private message contains exactly its expected content"
    )
    for call in calls:
        assert "view" not in call.kwargs, "instructions and text replies have no controls"
        assert_private(call.kwargs)
    assert_no_other_route(press)


def assert_notice(press: MagicMock, expected: str, *, deferred: bool = False) -> None:
    if deferred:
        press.response.send_message.assert_not_awaited()
        send = press.followup.send
    else:
        press.followup.send.assert_not_awaited()
        send = press.response.send_message
    send.assert_awaited_once()
    kwargs = send.await_args.kwargs
    assert component_text(kwargs["view"].to_components()) == [expected], (
        "the private notice has exactly the refusal text"
    )
    assert_private(kwargs)
    assert_no_other_route(press)


async def dispatch(view: CompanySetupChoice, action: str, press: MagicMock) -> None:
    assert await view.interaction_check(press) is True, "the current choice admits the press"
    await getattr(view, action).callback(press)


@asynccontextmanager
async def paused(
    operation: Coroutine[Any, Any, None], entered: asyncio.Event, release: asyncio.Event
) -> AsyncIterator[asyncio.Task[None]]:
    task = asyncio.create_task(operation)
    ready = asyncio.create_task(entered.wait())
    try:
        await asyncio.wait((task, ready), return_when=asyncio.FIRST_COMPLETED)
        if task.done():
            await task
            pytest.fail("the action returned before reaching the held operation")
        yield task
    finally:
        release.set()
        ready.cancel()
        with suppress(asyncio.CancelledError):
            await ready
        if not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task


async def credential_rows(
    session: AsyncSession,
) -> tuple[tuple[tuple[object, ...], ...], tuple[tuple[object, ...], ...]]:
    await session.flush()
    tokens = (
        await session.execute(
            text("SELECT jti, account_id, revoked_at FROM mcp_tokens ORDER BY jti")
        )
    ).all()
    claims = (
        await session.execute(
            text("SELECT id, batch, account_id, used_at, jti FROM coding_key_claims ORDER BY id")
        )
    ).all()
    return tuple(tuple(row) for row in tokens), tuple(tuple(row) for row in claims)


async def account_counts(session: AsyncSession, account_id: UUID) -> tuple[int, int]:
    return (
        await count_tokens_for_account(session, account_id=account_id),
        await count_claims_for_account(session, account_id=account_id),
    )


@pytest.mark.parametrize(
    ("chat", "search", "action", "visible"),
    [
        pytest.param(True, SearchResult((KEY,)), "choice", True, id="chat-available"),
        pytest.param(True, SearchResult(), "chat", True, id="chat-empty"),
        pytest.param(True, SearchResult(incomplete=True), "chat", True, id="chat-failed"),
        pytest.param(False, SearchResult((KEY,)), "instructions", True, id="no-chat-available"),
        pytest.param(False, SearchResult(), "refuse", False, id="no-chat-empty"),
        pytest.param(False, SearchResult(incomplete=True), "failed", False, id="no-chat-failed"),
    ],
)
def test_current_action_table_covers_all_six_pairs(
    chat: bool, search: SearchResult, action: Action, visible: bool
) -> None:
    assert current_action(chat=chat, search=search) == action, "choose from current access"
    assert show_access_button(chat=chat, search=search) is visible, "show only actionable controls"


async def test_search_eligibility_does_not_grant_agent_key_minting(
    entries: SetupEntries, actions: Actions
) -> None:
    press = await show(
        entries,
        chat=False,
        search=SearchResult((KEY,)),
        chat_action=actions.chat,
        search_lookup=actions.lookup,
    )
    assert_text(press, (KEY_TEXT,))
    assert actions.chat_calls == [], "search-only access never enters chat authorization"


async def test_both_actions_render_the_exact_private_choice(
    entries: SetupEntries, actions: Actions
) -> None:
    press, view = await show_choice(entries, actions)
    kwargs = press.response.send_message.await_args.kwargs
    assert kwargs["content"] == CHOICE, "the choice identifies each task before showing connections"
    assert KEY.address not in kwargs["content"], "connections are withheld until Search"
    assert_private(kwargs)
    press.response.defer.assert_not_awaited()
    press.followup.send.assert_not_awaited()
    assert_no_other_route(press)
    assert all(isinstance(item, discord.ui.Button) for item in view.children), (
        "the choice uses real Discord buttons"
    )
    rows = view.to_components()
    assert len(rows) == 1, "both buttons share one row"
    assert [
        (button["label"], button["style"], button["disabled"]) for button in rows[0]["components"]
    ] == [
        ("Chat with the agent", discord.ButtonStyle.secondary.value, False),
        ("Search company data", discord.ButtonStyle.secondary.value, False),
    ], "the row has exactly the two enabled secondary actions in order"


async def test_existing_chat_choice_preserves_token_binding_and_expiry(
    entries: SetupEntries, actions: Actions
) -> None:
    async def continue_chat(interaction: discord.Interaction) -> None:
        interaction.response.send_message.assert_not_awaited()
        interaction.response.defer.assert_not_awaited()
        assert interaction.response.is_done() is False, "chat owns a fresh response"
        await actions.chat(interaction)

    _, view = await show_choice(entries, actions, chat_action=continue_chat)
    press = physical_press()
    await dispatch(view, "chat", press)
    assert actions.chat_calls == [press] and actions.chat_calls[0] is press, (
        "the live continuation gets the identical interaction once"
    )
    assert actions.lookup_calls == [], "Chat never performs the personal lookup"
    press.followup.send.assert_not_awaited()


async def test_unavailable_search_keeps_the_existing_chat_flow(
    entries: SetupEntries, actions: Actions
) -> None:
    presses = []
    for search in (
        SearchResult(),
        SearchResult((replace(KEY, reads=()),)),
        SearchResult(incomplete=True),
    ):
        press = await show(
            entries,
            chat=True,
            search=search,
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        presses.append(press)
        press.response.send_message.assert_not_awaited()
        press.response.defer.assert_not_awaited()
        press.followup.send.assert_not_awaited()
    assert actions.chat_calls == presses, "each unavailable search result routes straight to chat"


async def test_search_choice_creates_no_agent_token_or_claim_batch(
    entries: SetupEntries,
    actions: Actions,
    db_session: AsyncSession,
    account_id: UUID,
    tenant_id: UUID,
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="19", id=tenant_id)
    caller = await make_account(db_session, tenant=tenant, id=account_id)
    other = await make_account(db_session, tenant=tenant)
    before = await credential_rows(db_session)
    caller_before = await account_counts(db_session, caller.id)
    other_before = await account_counts(db_session, other.id)
    chat_calls: list[int] = []

    async def mint_probe(interaction: discord.Interaction) -> None:
        assert interaction.user.id == 42
        chat_calls.append(interaction.user.id)
        await create_mcp_token_row(
            db_session,
            jti=UUID("00000000-0000-4000-8000-000000000123"),
            tenant_id=tenant.id,
            account_id=caller.id,
            agent_id="00000000-0000-4000-8000-000000000456",
            label="records-agent",
            created_at=datetime(2026, 1, 1, tzinfo=UTC),
            expires_at=datetime(2026, 1, 31, tzinfo=UTC),
            kind="agent",
            purpose="coding",
        )

    direct = await show(
        entries,
        chat=False,
        search=SearchResult((KEY,)),
        chat_action=mint_probe,
        search_lookup=actions.lookup,
    )
    assert_text(direct, (KEY_TEXT,))
    assert await credential_rows(db_session) == before
    assert await account_counts(db_session, caller.id) == caller_before
    assert await account_counts(db_session, other.id) == other_before
    assert chat_calls == []

    _, view = await show_choice(entries, actions, chat_action=mint_probe)
    press = physical_press()
    await dispatch(view, "search", press)
    assert_text(press, (KEY_TEXT,), deferred=True)
    assert await credential_rows(db_session) == before
    assert await account_counts(db_session, caller.id) == caller_before
    assert await account_counts(db_session, other.id) == other_before
    assert chat_calls == []


async def test_changed_membership_is_checked_again_on_press(
    entries: SetupEntries, actions: Actions
) -> None:
    for result, expected in ((SearchResult(), EMPTY), (SearchResult(incomplete=True), FAILED)):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def lookup(
            user_id: int,
            guild_id: int,
            *,
            entered: asyncio.Event = entered,
            release: asyncio.Event = release,
        ) -> SearchResult:
            actions.lookup_calls.append((user_id, guild_id))
            entered.set()
            await release.wait()
            return actions.result

        _, view = await show_choice(entries, actions, search_lookup=lookup)
        actions.result = result
        press = physical_press()
        async with paused(dispatch(view, "search", press), entered, release) as task:
            assert actions.lookup_calls[-1] == (42, 19), "look up the pressing person and guild"
            press.followup.send.assert_not_awaited()
            release.set()
            await task
        assert_text(press, (expected,), deferred=True)
    assert actions.lookup_calls == [(42, 19), (42, 19)], "each press gets a fresh check"
    assert actions.chat_calls == [], "a changed search result does not call chat"


async def test_search_uses_fresh_connections_instead_of_the_rendered_ones(
    entries: SetupEntries, actions: Actions
) -> None:
    _, view = await show_choice(entries, actions)
    actions.result = SearchResult((HUB,))
    press = physical_press()
    await dispatch(view, "search", press)
    assert_text(press, (HUB_TEXT,), deferred=True)


def test_private_instructions_cover_key_hub_both_and_neither() -> None:
    cases = (
        ((KEY,), KEY_TEXT),
        ((HUB,), HUB_TEXT),
        ((HUB, KEY), BOTH_TEXT),
        ((replace(KEY, reads=()), HUB), HUB_TEXT),
        ((replace(HUB, reads=()),), EMPTY),
        ((), EMPTY),
    )
    for connections, expected in cases:
        assert instruction_messages(SearchResult(connections), guild_id=19) == (expected,), (
            "the exact format follows the current authorized entrances and permitted reads"
        )


def test_partial_search_keeps_only_authorized_instructions() -> None:
    result = SearchResult((KEY, replace(HUB, reads=()), KEY), incomplete=True)
    assert instruction_messages(result, guild_id=19) == (PARTIAL_TEXT,), (
        "deduplicate the authorized block and show only one partial warning"
    )
    assert instruction_messages(SearchResult(incomplete=True), guild_id=19) == (FAILED,), (
        "an incomplete result without connections has the fixed failure message"
    )


async def test_invalid_or_conflicting_connections_disclose_nothing(
    entries: SetupEntries, actions: Actions
) -> None:
    invalid = (
        replace(HUB, workspace_id="20"),
        replace(KEY, address=KEY.address.replace("app.", "alternate.")),
        replace(HUB, address=HUB.address.replace("hub.", "user:pass@hub.")),
        replace(HUB, address=HUB.address + "?x=1"),
        replace(HUB, address=HUB.address + "#fragment"),
        replace(HUB, address=HUB.address.replace("https:", "http:")),
        replace(HUB, server="other"),
        *(
            replace(HUB, reads=(tool,))
            for tool in (
                "",
                "files\nread",
                "files,read",
                "files\u202eread",
                "files`read",
                "https://example.test",
                "](example)",
            )
        ),
    )
    for item in invalid:
        press = await show(
            entries,
            chat=False,
            search=SearchResult((KEY, item)),
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        assert_text(press, (FAILED,))
    with pytest.raises(ValueError, match="invalid company-data connection"):
        replace(HUB, server="invalid server")


def long_connections() -> tuple[tuple[CompanyConnection, ...], tuple[str, ...]]:
    reads = "r" * 1000
    return (
        (
            replace(KEY, server="records-a", address=KEY.address + "-a", reads=(reads,)),
            replace(KEY, server="records-b", address=KEY.address + "-b", reads=(reads,)),
        ),
        (
            "```\nWorkspace 19 (discord:19)\nrecords-a\n"
            f"Available tools: {reads}\n"
            "Connection: https://app.example.test/base/personal/discord/mcp-identity/19/records-a\n```",
            "```\nWorkspace 19 (discord:19)\nrecords-b\n"
            f"Available tools: {reads}\n"
            "Connection: https://app.example.test/base/personal/discord/mcp-identity/19/records-b\n```",
        ),
    )


async def test_personal_connection_details_are_never_posted_to_the_room(
    entries: SetupEntries, actions: Actions
) -> None:
    connections, (first, second) = long_connections()
    cases = (
        (SearchResult((HUB, KEY)), (BOTH_TEXT,)),
        (SearchResult((KEY,), incomplete=True), (PARTIAL_TEXT,)),
        (SearchResult(), (EMPTY,)),
        (SearchResult(incomplete=True), (FAILED,)),
        (SearchResult(connections), (f"{INTRO}\n\n{first}", f"{second}\n\n{ACTIONS}\n\n{PROFILE}")),
    )
    for result, expected in cases:
        direct = await show(
            entries,
            chat=False,
            search=result,
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        direct_expected = (REFUSAL,) if result == SearchResult() else expected
        assert_text(direct, direct_expected)

        _, view = await show_choice(entries, actions)
        actions.result = result
        press = physical_press()
        await dispatch(view, "search", press)
        assert_text(press, expected, deferred=True)


async def test_only_the_original_person_in_the_same_server_can_press(
    entries: SetupEntries, actions: Actions
) -> None:
    _, view = await show_choice(entries, actions)

    for user_id, guild_id, expected in ((7, 19, INVOKER), (42, 20, STALE), (42, None, STALE)):
        entry_press = physical_press(user_id=user_id, guild_id=guild_id)
        assert await entries.begin(entry_press) is None, "a refused press has no entry ticket"
        assert_notice(entry_press, expected)
        for action in ("chat", "search"):
            dispatched = physical_press(user_id=user_id, guild_id=guild_id)
            assert await view.interaction_check(dispatched) is False, "dispatch refuses the press"
            assert_notice(dispatched, expected)

            direct = physical_press(user_id=user_id, guild_id=guild_id)
            await getattr(view, action).callback(direct)
            assert_notice(direct, expected)

    assert actions.chat_calls == actions.lookup_calls == [], "refused presses begin no work"
    assert await view.interaction_check(physical_press()) is True, (
        "the accepted entry remains current after refused presses"
    )


async def test_slow_or_double_press_runs_one_selected_action(
    entries: SetupEntries, actions: Actions
) -> None:
    for selected in ("search", "chat"):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def hold_search(
            user_id: int,
            guild_id: int,
            *,
            entered: asyncio.Event = entered,
            release: asyncio.Event = release,
        ) -> SearchResult:
            entered.set()
            await release.wait()
            return await actions.lookup(user_id, guild_id)

        async def hold_chat(
            interaction: discord.Interaction,
            *,
            entered: asyncio.Event = entered,
            release: asyncio.Event = release,
        ) -> None:
            entered.set()
            await release.wait()
            await actions.chat(interaction)

        _, view = await show_choice(
            entries, actions, chat_action=hold_chat, search_lookup=hold_search
        )
        first = physical_press()
        actions.chat_calls.clear()
        actions.lookup_calls.clear()
        async with paused(dispatch(view, selected, first), entered, release) as task:
            if selected == "search":
                first.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
            else:
                first.response.defer.assert_not_awaited()
            for action in ("search", "chat"):
                press = physical_press()
                assert await view.interaction_check(press) is False, "dispatch refuses overlap"
                assert_text(press, (BUSY,))
                direct = physical_press()
                await getattr(view, action).callback(direct)
                assert_text(direct, (BUSY,))
            release.set()
            await task
        if selected == "search":
            assert_text(first, (KEY_TEXT,), deferred=True)
            assert actions.lookup_calls == [(42, 19)] and actions.chat_calls == [], (
                "the accepted Search alone ran"
            )
        else:
            assert actions.chat_calls == [first] and actions.lookup_calls == [], (
                "the accepted Chat alone ran"
            )
        await dispatch(view, selected, physical_press())


async def test_search_failure_never_falls_back_to_chat(
    entries: SetupEntries, actions: Actions
) -> None:
    results: Iterator[SearchResult | Exception] = iter(
        (RuntimeError("private-example-detail"), TimeoutError(), SearchResult())
    )

    async def lookup(user_id: int, guild_id: int) -> SearchResult:
        actions.lookup_calls.append((user_id, guild_id))
        result = next(results)
        if isinstance(result, Exception):
            raise result
        return result

    _, view = await show_choice(entries, actions, search_lookup=lookup)
    for expected in (FAILED, FAILED, EMPTY):
        press = physical_press()
        await dispatch(view, "search", press)
        assert_text(press, (expected,), deferred=True)
    assert actions.lookup_calls == [(42, 19)] * 3, "there is one lookup per press"

    entered = asyncio.Event()
    release = asyncio.Event()

    async def wait_for_result(user_id: int, guild_id: int) -> SearchResult:
        entered.set()
        await release.wait()
        return await actions.lookup(user_id, guild_id)

    _, view = await show_choice(entries, actions, search_lookup=wait_for_result)
    cancelled = physical_press()
    async with paused(dispatch(view, "search", cancelled), entered, release) as task:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    cancelled.followup.send.assert_not_awaited()
    next_press = physical_press()
    await dispatch(view, "search", next_press)
    assert_text(next_press, (KEY_TEXT,), deferred=True)
    assert actions.chat_calls == [], "refusal, failure and cancellation never enter Chat"


async def test_expired_choice_cannot_start_an_action(
    entries: SetupEntries, actions: Actions, mock_interaction: MagicMock
) -> None:
    choice_press, view = await show_choice(entries, actions)
    await view.on_timeout()
    choice_press.edit_original_response.assert_awaited_once()
    kwargs = choice_press.edit_original_response.await_args.kwargs
    assert kwargs["content"] is None and kwargs["embeds"] == [], "expiry replaces the classic reply"
    assert kwargs["allowed_mentions"].to_dict() == {"parse": []}, "expiry cannot ping anyone"
    expired = kwargs["view"]
    assert component_text(expired.to_components()) == [
        "## ⏳ Panel expired\n-# Run `/agent-setup` again to continue.",
    ], "the standard expired panel tells the person how to restart"
    assert all(
        not isinstance(child, discord.ui.Item) or not child.is_dispatchable()
        for child in expired.walk_children()
    ), "the expired panel carries no controls"
    assert_no_other_route(mock_interaction)

    for action in ("chat", "search"):
        press = physical_press()
        assert await view.interaction_check(press) is False, "expired choice dispatch is refused"
        assert_notice(press, STALE)
        direct = physical_press()
        await getattr(view, action).callback(direct)
        assert_notice(direct, STALE)
    assert actions.chat_calls == actions.lookup_calls == [], "expiry prevents new work"


async def test_private_instructions_do_not_split_or_truncate_an_address(
    entries: SetupEntries, actions: Actions
) -> None:
    reads = "r" * 1000
    servers = ("records-a", "records-b", "records-c", "records-d", "records-e", "records-f")
    multiple = tuple(
        replace(KEY, server=server, address=f"{KEY.address[:-7]}{server}", reads=(reads,))
        for server in servers
    )
    blocks = tuple(
        f"```\nWorkspace 19 (discord:19)\n{server}\nAvailable tools: {reads}\n"
        f"Connection: https://app.example.test/base/personal/discord/mcp-identity/19/{server}\n```"
        for server in servers
    )
    assert instruction_messages(SearchResult(multiple), guild_id=19) == (
        f"{INTRO}\n\n{blocks[0]}",
        *blocks[1:-1],
        f"{blocks[-1]}\n\n{ACTIONS}\n\n{PROFILE}",
    ), "complete blocks fit in separate messages with one copy of each instruction"

    blank_block = (
        "```\nWorkspace 19 (discord:19)\nrecords\nAvailable tools: {}\n"
        "Connection: https://app.example.test/base/personal/discord/mcp-identity/19/records\n```"
    )
    tool_units = 1900 - len(blank_block.format(""))
    for tool in ("r" * tool_units, "🧰" * (tool_units // 2) + "r" * (tool_units % 2)):
        result = SearchResult((replace(KEY, reads=(tool,)),))
        messages = instruction_messages(result, guild_id=19)
        assert messages == (INTRO, blank_block.format(tool), f"{ACTIONS}\n\n{PROFILE}"), (
            "a 1,900-unit block fits intact regardless of the character width"
        )
        assert tuple(len(message.encode("utf-16-le")) // 2 for message in messages)[1] == 1900, (
            "the fence counts within the exact message budget"
        )

    for tool in ("r" * (tool_units + 1), "🧰" * (tool_units // 2 + 1)):
        oversized = replace(HUB, reads=(tool,))
        press = await show(
            entries,
            chat=False,
            search=SearchResult((KEY, oversized)),
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        assert_text(press, (FAILED,))


def test_company_setup_has_no_production_importer() -> None:
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[5]
    directory = root / "packages/adapters/discord/daimon/adapters/discord/agent_setup"
    target = directory / "company_setup.py"
    assert target.is_file()
    assert "class CompanySetupChoice" in target.read_text(encoding="utf-8")

    sources = [
        path
        for base in (root / "packages", root / "apps")
        for path in base.rglob("*.py")
        if "tests" not in path.relative_to(root).parts and path != target
    ]
    assert directory / "details_view.py" in sources
    assert directory / "__init__.py" in sources
    assert directory / "mcp_access.py" in sources

    imports: list[str] = []
    for path in sources:
        source = path.read_text(encoding="utf-8")
        if "company_setup" in source or "CompanySetupChoice" in source:
            imports.append(str(path.relative_to(root)))

    assert sorted(imports) == []

    tree = ast.parse((directory / "details_view.py").read_text(encoding="utf-8"))
    handler = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "_on_coding_tools"
    )
    calls = [
        node
        for node in ast.walk(handler)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "send_coding_tools_access"
    ]

    assert len(calls) == 1
    assert [ast.unparse(arg) for arg in calls[0].args] == ["interaction"]
    assert {item.arg: ast.unparse(item.value) for item in calls[0].keywords} == {
        "runtime": "self.runtime",
        "state": "self.state",
        "allowed_user_id": "self.allowed_user_id",
        "agent": "self.agent",
    }


@pytest.mark.parametrize(
    ("name", "tool", "display_name"),
    [
        pytest.param("Acme @ HQ", "records_search", "Acme @ HQ", id="at"),
        pytest.param("Design <3", "files_read*", "Design <3", id="less-than"),
        pytest.param("A > B", "__files_read__", "A > B", id="greater-than"),
        pytest.param("A\\B", "a~b", "A\\B", id="backslash"),
        pytest.param("**bold**", "a|b", "**bold**", id="asterisks"),
        pytest.param("||spoiler||", "[files_read]", "||spoiler||", id="bars"),
        pytest.param("<@123>", "# files_read", "<@123>", id="mention"),
        pytest.param("Workspace 19", "-# files_read", "Workspace 19", id="heading"),
        pytest.param("", "records_search", "Server 19", id="empty-name"),
        pytest.param("Name ` one", "records_search", "Server 19", id="backtick-name"),
        pytest.param("Name\none", "records_search", "Server 19", id="multiline-name"),
        pytest.param("Name\u202eone", "records_search", "Server 19", id="format-control-name"),
    ],
)
async def test_displays_authorized_values_literally_or_uses_the_name_fallback(
    entries: SetupEntries, actions: Actions, name: str, tool: str, display_name: str
) -> None:
    address = "https://app.example.test/b_ase/~path/personal/discord/mcp-identity/19/records"
    connection = replace(KEY, workspace_name=name, reads=(tool,), address=address)
    press = await show(
        entries,
        chat=False,
        search=SearchResult((connection,)),
        chat_action=actions.chat,
        search_lookup=actions.lookup,
    )
    press.response.send_message.assert_awaited_once()
    block = (
        f"```\n{display_name} (discord:19)\nrecords\nAvailable tools: {tool}\n"
        "Connection: https://app.example.test/b_ase/~path/personal/discord/mcp-identity/19/records\n```"
    )
    assert_text(press, (f"{INTRO}\n\n{block}\n\n{ACTIONS}\n\n{PROFILE}",))


async def test_replaced_or_closed_parent_refuses_every_choice_action(
    account_id: UUID, actions: Actions
) -> None:
    def parent_for_press() -> tuple[MagicMock, Parent, SetupEntries]:
        state = PanelState(roster=[], selected=None, account_id=account_id, guild_id=19)
        press = physical_press()
        parent = Parent(state, runtime=MagicMock(), allowed_user_id=42)
        parent.bind_render_interaction(press, panel=state)
        entries = SetupEntries(allowed_user_id=42, guild_id=19, parent_current=parent.current)
        return press, parent, entries

    def close_or_replace(parent: Parent, change: str) -> None:
        state = parent.state
        sequence = state.render_seq
        if change == "replace":
            next_parent = Parent(state, runtime=MagicMock(), allowed_user_id=42)
            next_parent.bind_render_interaction(physical_press(), panel=state)
            assert state.render_seq == sequence + 1, "the newer parent advances the render"
        else:
            parent.stop()
            assert state.render_seq == sequence, "Done stops the parent without replacing it"

    for change in ("replace", "close"):
        parent_press, parent, entries = parent_for_press()
        choice_press, view = await show_choice(entries, actions)
        close_or_replace(parent, change)
        for action in ("chat", "search"):
            press = physical_press()
            assert await view.interaction_check(press) is False, "old choice dispatch is refused"
            assert_notice(press, STALE)
            direct = physical_press()
            await getattr(view, action).callback(direct)
            assert_notice(direct, STALE)
        await view.on_timeout()
        choice_press.edit_original_response.assert_awaited_once()
        assert_no_other_route(parent_press)

        parent_press, parent, entries = parent_for_press()
        late_press = physical_press()
        entry = await begin(entries, late_press)
        close_or_replace(parent, change)
        await present_company_setup(
            late_press,
            entry=entry,
            chat=False,
            search=SearchResult((KEY,)),
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        assert_notice(late_press, STALE)
        assert_no_other_route(parent_press)
    assert actions.chat_calls == actions.lookup_calls == [], "the old parent starts no work"


async def test_new_entry_supersedes_earlier_choices_and_pending_results(
    entries: SetupEntries, parent: Parent, actions: Actions
) -> None:
    for chat, result, expected in (
        (True, SearchResult((KEY,)), CHOICE),
        (False, SearchResult((KEY,)), KEY_TEXT),
        (False, SearchResult(), REFUSAL),
    ):
        _, old_view = await show_choice(entries, actions)
        independent_state = PanelState(
            roster=[], selected=None, account_id=parent.state.account_id, guild_id=19
        )
        independent = Parent(independent_state, runtime=MagicMock(), allowed_user_id=42)
        independent.bind_render_interaction(physical_press(), panel=independent_state)
        other_entries = SetupEntries(
            allowed_user_id=42, guild_id=19, parent_current=independent.current
        )
        await show_choice(other_entries, actions)
        assert await old_view.interaction_check(physical_press()) is True, (
            "a different setup invocation does not make the earlier choice stale"
        )

        newer = await show(
            entries,
            chat=chat,
            search=result,
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        newer.response.send_message.assert_awaited_once()
        assert newer.response.send_message.await_args.kwargs["content"] == expected, (
            "the newest entry presents the current result"
        )
        for action in ("chat", "search"):
            old_child = physical_press()
            await getattr(old_view, action).callback(old_child)
            assert_notice(old_child, STALE)

        old_entry_press = physical_press()
        old_entry = await begin(entries, old_entry_press)
        newer = await show(
            entries,
            chat=chat,
            search=result,
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        newer.response.send_message.assert_awaited_once()
        assert newer.response.send_message.await_args.kwargs["content"] == expected, (
            "the most recent result is presented first"
        )
        await present_company_setup(
            old_entry_press,
            entry=old_entry,
            chat=False,
            search=SearchResult((KEY,)),
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
        assert_notice(old_entry_press, STALE)
    assert actions.chat_calls == actions.lookup_calls == [], "superseded entries start no work"


@pytest.mark.parametrize(
    ("boundary", "invalidate"),
    [
        ("defer", "replace"),
        ("lookup", "close"),
        ("lookup", "entry"),
        ("followup", "expire"),
    ],
)
async def test_search_rechecks_ownership_after_each_await(
    entries: SetupEntries, parent: Parent, actions: Actions, boundary: str, invalidate: str
) -> None:
    entered = asyncio.Event()
    release = asyncio.Event()
    connections, (first, _) = long_connections()
    press = physical_press()

    async def hold_defer(**kwargs: object) -> None:
        entered.set()
        await release.wait()
        press.response.is_done.return_value = True

    async def lookup(user_id: int, guild_id: int) -> SearchResult:
        actions.lookup_calls.append((user_id, guild_id))
        if boundary == "lookup":
            entered.set()
            await release.wait()
        return SearchResult(connections)

    async def hold_first_followup(**kwargs: object) -> None:
        if "content" in kwargs:
            entered.set()
            await release.wait()

    if boundary == "defer":
        press.response.defer.side_effect = hold_defer
    if boundary == "followup":
        press.followup.send.side_effect = hold_first_followup

    _, view = await show_choice(entries, actions, search_lookup=lookup)
    async with paused(dispatch(view, "search", press), entered, release) as task:
        if invalidate == "replace":
            replacement = Parent(parent.state, runtime=MagicMock(), allowed_user_id=42)
            replacement.bind_render_interaction(physical_press(), panel=parent.state)
        elif invalidate == "close":
            parent.stop()
        elif invalidate == "entry":
            await begin(entries, physical_press())
        else:
            await view.on_timeout()
        release.set()
        await task

    press.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    press.response.send_message.assert_not_awaited()
    if boundary == "followup":
        delivered, notice = press.followup.send.await_args_list
        assert delivered.kwargs["content"] == f"{INTRO}\n\n{first}", (
            "the in-progress private delivery may finish with its original first block"
        )
        assert_private(delivered.kwargs)
        assert component_text(notice.kwargs["view"].to_components()) == [STALE], (
            "no further connection block follows the expired choice"
        )
        assert_private(notice.kwargs)
        assert_no_other_route(press)
    else:
        assert_notice(press, STALE, deferred=True)
    expected_lookups = [] if boundary == "defer" else [(42, 19)]
    assert actions.lookup_calls == expected_lookups, (
        "lookup starts only while the choice is current"
    )
    assert actions.chat_calls == [], "stale Search does not enter Chat"


async def test_presenter_rejects_an_already_acknowledged_entry(
    entries: SetupEntries, actions: Actions
) -> None:
    consumed = physical_press()
    consumed.response.is_done.return_value = True
    assert await entries.begin(consumed) is None, "a consumed interaction cannot create an entry"

    press = physical_press()
    entry = await begin(entries, press)
    press.response.is_done.return_value = True
    await present_company_setup(
        press,
        entry=entry,
        chat=True,
        search=SearchResult((KEY,)),
        chat_action=actions.chat,
        search_lookup=actions.lookup,
    )
    for refused in (consumed, press):
        refused.response.send_message.assert_not_awaited()
        refused.response.defer.assert_not_awaited()
        refused.followup.send.assert_awaited_once()
        kwargs = refused.followup.send.await_args.kwargs
        assert kwargs["content"] == FAILED and "view" not in kwargs, (
            "the private failure consumes no second initial response and offers no controls"
        )
        assert_private(kwargs)
        assert_no_other_route(refused)
    assert actions.chat_calls == actions.lookup_calls == [], "a consumed reply starts no action"


def test_disconnected_render_sites_bind_the_choice_interaction() -> None:
    import ast
    from pathlib import Path

    root = Path(__file__).resolve().parents[5]
    path = root / "packages/adapters/discord/daimon/adapters/discord/agent_setup/company_setup.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    bindings: list[str] = []

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        for keyword in node.keywords:
            if keyword.arg != "view":
                continue
            value = keyword.value
            assert isinstance(value, ast.Call)
            if isinstance(value.func, ast.Name) and value.func.id == "notice_card":
                continue
            bindings.append(ast.unparse(value))
            assert any(
                item.arg == "ephemeral"
                and isinstance(item.value, ast.Constant)
                and item.value.value is True
                for item in node.keywords
            )

    assert bindings == ["view.bind_render_interaction(interaction, panel=None)"]


async def test_repeated_search_uses_a_fresh_result_without_erasing_prior_messages(
    entries: SetupEntries, actions: Actions
) -> None:
    choice_press, view = await show_choice(entries, actions)
    presses = []
    for result, expected in (
        (SearchResult((KEY,)), KEY_TEXT),
        (SearchResult((HUB,)), HUB_TEXT),
        (SearchResult((KEY,), incomplete=True), PARTIAL_TEXT),
        (SearchResult(), EMPTY),
    ):
        actions.result = result
        press = physical_press()
        await dispatch(view, "search", press)
        presses.append(press)
        assert_text(press, (expected,), deferred=True)
    assert actions.lookup_calls == [(42, 19)] * 4, "each physical press made a fresh lookup"
    for press in [choice_press, *presses]:
        assert_no_other_route(press)


async def test_delivery_failure_does_not_retry_or_change_route(
    entries: SetupEntries, actions: Actions
) -> None:
    direct = physical_press()
    direct.response.send_message.side_effect = RuntimeError("delivery unavailable")
    entry = await begin(entries, direct)
    with pytest.raises(RuntimeError, match="delivery unavailable"):
        await present_company_setup(
            direct,
            entry=entry,
            chat=False,
            search=SearchResult((KEY,)),
            chat_action=actions.chat,
            search_lookup=actions.lookup,
        )
    direct.response.send_message.assert_awaited_once()
    assert direct.response.send_message.await_args.kwargs["content"] == KEY_TEXT, (
        "the attempted initial send was the private instruction"
    )
    assert_private(direct.response.send_message.await_args.kwargs)
    direct.followup.send.assert_not_awaited()
    assert_no_other_route(direct)

    _, view = await show_choice(entries, actions)
    connections, (first, second) = long_connections()
    actions.result = SearchResult(connections)
    child = physical_press()
    child.followup.send.side_effect = [None, RuntimeError("delivery unavailable")]
    with pytest.raises(RuntimeError, match="delivery unavailable"):
        await dispatch(view, "search", child)
    child.response.defer.assert_awaited_once_with(ephemeral=True, thinking=True)
    child.response.send_message.assert_not_awaited()
    first_send, failed_send = child.followup.send.await_args_list
    assert first_send.kwargs["content"] == f"{INTRO}\n\n{first}", "the first private block was sent"
    assert failed_send.kwargs["content"] == f"{second}\n\n{ACTIONS}\n\n{PROFILE}", (
        "the second private block was attempted once"
    )
    for call in (first_send, failed_send):
        assert_private(call.kwargs)
    assert_no_other_route(child)
    assert actions.chat_calls == [], "delivery failure never changes the action to Chat"

    actions.result = SearchResult((HUB,))
    fresh = physical_press()
    await dispatch(view, "search", fresh)
    assert_text(fresh, (HUB_TEXT,), deferred=True)
    assert actions.lookup_calls == [(42, 19), (42, 19)], "a fresh press can make its own lookup"
