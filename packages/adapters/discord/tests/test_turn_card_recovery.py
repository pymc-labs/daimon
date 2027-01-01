"""Turn-card lookup against discord.py's fetched-message component shape."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import discord
import pytest
from daimon.adapters.discord import turn_card_recovery
from daimon.adapters.discord.embed import card_content, summary_line, to_embed_data, with_summary
from daimon.adapters.discord.lifecycle import DiscordTurnLifecycle
from daimon.adapters.discord.post_transport import DiscordPostTransport
from daimon.adapters.discord.turn_card_recovery import (
    TurnCardSearchState,
    UnrecoverableTurnCardError,
    expire_unrecoverable_turn_card,
    find_turn_card_message,
    is_working_card,
    post_initial_turn_card,
    reconcile_turn_card_intent,
    retire_terminal_turn_card,
    turn_card_custom_id,
    turn_card_ids_from_message,
)
from daimon.adapters.discord.views import CancelView
from daimon.core.agent_post_identity import fallback_name_prefix
from daimon.core.discord_card import component_text
from daimon.core.stores.domain import TurnCardIntentRow
from daimon.core.stores.turn_card_intents import (
    create_turn_card_intent,
    list_recoverable_turn_card_intents,
    record_turn_card_message,
    turn_card_intent_is_active,
)
from daimon.core.turn.card_state import CardState, TurnPhase
from daimon.core.turn.state import TurnState
from daimon.testing.factories import make_tenant
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker


@pytest.mark.parametrize("can_delete", [True, False])
async def test_aged_unrecoverable_card_stops_blocking_and_deletes_when_allowed(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    can_delete: bool,
) -> None:
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=_TURN_ID,
    )
    await record_turn_card_message(db_session, id=intent.id, message_id="123")
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :created_at WHERE id = :id"),
        {"created_at": now - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(
        update={"created_at": now - timedelta(days=2), "message_id": "123", "status": "posted"}
    )
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = MagicMock()
    thread.permissions_for.return_value.manage_messages = can_delete
    message = MagicMock(spec=discord.Message)
    message.components = _fetched_message(123, intent.id).components
    message.delete = AsyncMock()
    thread.fetch_message = AsyncMock(return_value=message)

    assert await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=aged,
        thread=thread,
        max_age_s=86400,
        reason="own webhook no longer exists",
        now=now,
    )
    assert not await turn_card_intent_is_active(db_session, id=intent.id)
    assert await list_recoverable_turn_card_intents(db_session, platform="discord") == []
    if can_delete:
        thread.fetch_message.assert_awaited_once_with(123)
        message.delete.assert_awaited_once()
    else:
        thread.fetch_message.assert_not_awaited()


async def test_fresh_unresolved_card_stays_recoverable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=_TURN_ID,
    )
    await db_session.commit()

    assert not await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=intent,
        thread=None,
        max_age_s=86400,
        reason="own webhook no longer exists",
        now=intent.created_at + timedelta(hours=1),
    )
    assert await turn_card_intent_is_active(db_session, id=intent.id)


async def test_exhausted_recovery_can_retire_when_guild_member_is_unavailable(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="456", turn_token=uuid4()
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": now - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = None
    thread.fetch_message = AsyncMock()
    assert await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=intent.model_copy(update={"created_at": now - timedelta(days=2)}),
        thread=thread,
        max_age_s=86400,
        reason="recovery attempts exhausted",
        allow_missing_member=True,
        now=now,
    )
    assert not await turn_card_intent_is_active(db_session, id=intent.id)
    thread.fetch_message.assert_not_awaited()


async def test_incomplete_history_pass_keeps_found_candidate_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=uuid4(),
        tenant_id=uuid4(),
        platform="discord",
        thread_id="456",
        turn_token=uuid4(),
        channel_id=None,
        message_id=None,
        status="prepared",
        created_at=datetime.now(UTC) - timedelta(days=2),
        updated_at=datetime.now(UTC),
    )
    search = AsyncMock(
        return_value=turn_card_recovery.TurnCardSearchResult(
            state=TurnCardSearchState.INDETERMINATE, message_ids=(123, 124)
        )
    )
    monkeypatch.setattr(turn_card_recovery, "find_turn_card_message", search)
    candidates: set[int] = set()
    await reconcile_turn_card_intent(
        MagicMock(),
        intent=intent,
        thread=MagicMock(spec=discord.Thread),
        sleep=AsyncMock(),
        candidate_message_ids=candidates,
    )  # type: ignore[arg-type]
    assert candidates == {123, 124}
    assert search.await_count == 3


async def test_age_out_waits_for_guild_member_before_marking(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="456",
        turn_token=_TURN_ID,
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :at WHERE id = :id"),
        {"at": now - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(update={"created_at": now - timedelta(days=2)})
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = None

    assert not await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=aged,
        thread=thread,
        max_age_s=86400,
        reason="recovery attempts exhausted",
        now=now,
    )
    assert await turn_card_intent_is_active(db_session, id=intent.id)
    thread.permissions_for.assert_not_called()


async def test_age_out_does_not_delete_answered_card(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="456", turn_token=_TURN_ID
    )
    await record_turn_card_message(db_session, id=intent.id, message_id="123")
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :created_at WHERE id = :id"),
        {"created_at": now - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(
        update={"created_at": now - timedelta(days=2), "message_id": "123", "status": "posted"}
    )
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = MagicMock()
    thread.permissions_for.return_value.manage_messages = True
    answer = MagicMock(spec=discord.Message)
    answer.components = _fetched_message(123).components
    answer.delete = AsyncMock()
    thread.fetch_message = AsyncMock(return_value=answer)

    assert await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=aged,
        thread=thread,
        max_age_s=86400,
        reason="own webhook no longer exists",
        now=now,
    )
    answer.delete.assert_not_awaited()


async def test_age_out_checks_all_found_duplicates_and_logs_failed_delete(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    capsys: pytest.CaptureFixture[str],
) -> None:
    now = datetime.now(UTC)
    tenant = await make_tenant(db_session)
    intent = await create_turn_card_intent(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="456", turn_token=_TURN_ID
    )
    await db_session.execute(
        text("UPDATE turn_card_intents SET created_at = :created_at WHERE id = :id"),
        {"created_at": now - timedelta(days=2), "id": intent.id},
    )
    await db_session.commit()
    aged = intent.model_copy(update={"created_at": now - timedelta(days=2)})
    thread = MagicMock(spec=discord.Thread)
    thread.guild.me = MagicMock()
    thread.permissions_for.return_value.manage_messages = True
    first = MagicMock(spec=discord.Message)
    first.components = _fetched_message(123, intent.id).components
    first.delete = AsyncMock()
    second = MagicMock(spec=discord.Message)
    second.components = _fetched_message(124, intent.id).components
    response = MagicMock(status=403)
    second.delete = AsyncMock(side_effect=discord.Forbidden(response, "delete denied"))
    thread.fetch_message = AsyncMock(side_effect=[first, second])

    assert await expire_unrecoverable_turn_card(
        db_session_factory,
        intent=aged,
        thread=thread,
        max_age_s=86400,
        reason="own webhook no longer exists",
        candidate_message_ids={123, 124},
        now=now,
    )
    first.delete.assert_awaited_once()
    second.delete.assert_awaited_once()
    assert "turn.card_intent_stale_delete_failed" in capsys.readouterr().out


_TURN_ID = UUID("12345678-1234-5678-1234-567812345678")
_CREATED_AFTER = datetime(2026, 9, 25, tzinfo=UTC)
_SEARCH_BEFORE = _CREATED_AFTER + timedelta(minutes=5)


async def test_recovery_edits_webhook_card_via_transport(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = _fetched_message(123, _TURN_ID)
    message.webhook_id = 900
    message.author.name = "Research"
    message.channel = MagicMock(spec=discord.Thread)
    message.channel.parent = MagicMock(spec=discord.TextChannel)
    edit = AsyncMock()
    monkeypatch.setattr(DiscordPostTransport, "edit", edit)
    client = MagicMock(spec=discord.Client)
    assert await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
        message, intent_id=_TURN_ID, client=client
    )
    edit.assert_awaited_once()
    assert edit.await_args.kwargs["_allow_replacement"] is False


async def test_recovery_edit_uses_terminal_card_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    from structlog.testing import capture_logs

    message = _fetched_message(123, _TURN_ID)
    monkeypatch.setattr(discord.Message, "edit", AsyncMock(return_value=message))
    with capture_logs() as entries:
        assert await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
            message, intent_id=_TURN_ID
        )
    events = [entry["event"] for entry in entries]
    assert events.index("turn.card_write_issued") < events.index("turn.card_write_dispatched")
    assert events.index("turn.card_write_dispatched") < events.index("turn.card_write_completed")
    assert "turn.card_terminal_applied" in events
    assert "turn.card_orphan_retirement_completed" in events


@pytest.mark.parametrize("card", [False, True], ids=["older-card", "card"])
async def test_periodic_recovery_uses_stopped_card_text(
    monkeypatch: pytest.MonkeyPatch, card: bool
) -> None:
    message = _fetched_message(123, _TURN_ID, card=card)
    edit = AsyncMock()
    monkeypatch.setattr(discord.Message, "edit", edit)

    assert await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
        message, intent_id=_TURN_ID, restarted=False
    )
    kwargs = edit.await_args.kwargs
    assert kwargs["content"] is None and kwargs["embeds"] == [], "the old card loses its embed"
    assert isinstance(kwargs["view"], discord.ui.LayoutView), "the stop notice is a card"
    assert component_text(kwargs["view"].to_components())[0].startswith("### Stopped.")


async def test_recovery_keeps_pending_card_when_webhook_token_is_gone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = _fetched_message(123, _TURN_ID)
    message.webhook_id = 900
    message.author.name = "Research"
    message.channel = MagicMock(spec=discord.Thread)
    message.channel.parent = MagicMock(spec=discord.TextChannel)
    edit = AsyncMock(side_effect=discord.ClientException("own webhook token unavailable"))
    monkeypatch.setattr(DiscordPostTransport, "edit", edit)

    with pytest.raises(UnrecoverableTurnCardError):
        await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
            message, intent_id=_TURN_ID, client=MagicMock(spec=discord.Client)
        )
    assert edit.await_args.kwargs["_allow_replacement"] is False


async def test_recovery_does_not_retire_original_after_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = _fetched_message(123, _TURN_ID)
    message.webhook_id = 900
    message.author.name = "Research"
    message.channel = MagicMock(spec=discord.Thread)
    message.channel.parent = MagicMock(spec=discord.TextChannel)
    replacement = MagicMock(spec=discord.Message)
    replacement.id = 124
    monkeypatch.setattr(DiscordPostTransport, "edit", AsyncMock(return_value=replacement))

    assert not await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
        message, intent_id=_TURN_ID, client=MagicMock(spec=discord.Client)
    )


async def test_recovery_defers_webhook_card_without_resolved_parent() -> None:
    message = _fetched_message(123, _TURN_ID)
    message.webhook_id = 900
    message.author.name = "Research"
    client = MagicMock(spec=discord.Client)
    assert not await turn_card_recovery._mark_card_interrupted(  # pyright: ignore[reportPrivateUsage]
        message, intent_id=_TURN_ID, client=client
    )


def _fetched_message(
    message_id: int, *turn_ids: UUID, card: bool = False, row_in_card: bool = False
) -> discord.Message:
    """Build the SDK model from a Discord REST message payload.

    ``card`` posts it as today's working card: the time and model with Stop as
    the accessory beside them, under the card's text. ``row_in_card`` is the
    release before's card, Stop in an action row of the container. Otherwise the
    row is top-level, as on a card posted before cards became boxes.
    """
    channel = MagicMock()
    channel.id = 456
    channel.guild = None
    components: list[dict[str, Any]] = [
        {
            "type": 1,
            "components": [
                {
                    "type": 2,
                    "style": 2,
                    "label": "Cancel",
                    "custom_id": turn_card_custom_id(turn_id),
                }
                for turn_id in turn_ids
            ],
        }
    ]
    payload: dict[str, Any] = {
        "id": str(message_id),
        "type": 0,
        "content": "Working…",
        "channel_id": "456",
        "author": {"id": "123", "username": "Daimon", "discriminator": "0"},
        "components": components,
    }
    if card or row_in_card:
        text = {"type": 10, "content": _plain_card(TurnPhase.THINKING)}
        stop = components
        if card and turn_ids:
            (row,) = components
            status = {"type": 10, "content": "-# 1m 5s\n-# Opus 5.5"}
            stop = [{"type": 9, "components": [status], "accessory": row["components"][0]}]
        payload.update(
            content="",
            flags=1 << 15,
            components=[{"type": 17, "components": [text, {"type": 14}, *stop]}],
        )
    return discord.Message(state=MagicMock(), channel=channel, data=payload)  # type: ignore[arg-type]


def _posted(
    content: str = "",
    *,
    embeds: Sequence[dict[str, Any]] = (),
    v2: bool = False,
    card: str | None = None,
    status: str | None = None,
) -> Any:
    """A fetched Daimon message, built from its REST payload; ``card`` is a card's text.

    ``status`` puts the time and model beside Stop, as a section; without it Stop
    is an action row, as the release before posted it.
    """
    payload: dict[str, Any] = {
        "id": "901",
        "type": 0,
        "content": content,
        "channel_id": "456",
        "author": {"id": "123", "username": "Daimon", "discriminator": "0"},
        "embeds": list(embeds),
    }
    if v2:
        payload["flags"] = 1 << 15
        payload["components"] = [
            {"type": 17, "components": [{"type": 10, "content": "### Working on it…"}]}
        ]
    if card is not None:
        stop = {
            "type": 1,
            "components": [
                {"type": 2, "style": 2, "label": "Stop", "custom_id": turn_card_custom_id(_TURN_ID)}
            ],
        }
        if status is not None:
            section = {
                "type": 9,
                "components": [{"type": 10, "content": status}],
                "accessory": stop["components"][0],
            }
            stop = section
        payload["flags"] = 1 << 15
        payload["components"] = [
            {"type": 17, "components": [{"type": 10, "content": card}, {"type": 14}, stop]}
        ]
    channel = MagicMock()
    channel.id = 456
    channel.guild = None
    return discord.Message(state=MagicMock(), channel=channel, data=payload)  # type: ignore[arg-type]


def _plain_card(phase: TurnPhase, **fields: Any) -> str:
    state = CardState(phase=phase, agent_name="Atlas", started_at=100.0, **fields)
    return card_content(to_embed_data(state, now=165.0))


@pytest.mark.parametrize(
    "message",
    [
        _posted(embeds=[{"title": "Working on it…", "color": 0x3498DB}]),
        _posted(embeds=[{"title": "Thinking\u2003\u20031m 5s", "color": 0x3498DB}]),
        _posted(embeds=[{"title": "Working\u2003\u200312s", "color": 0x3498DB}]),
        _posted(_plain_card(TurnPhase.THINKING)),
        _posted(_plain_card(TurnPhase.THINKING, timed=True, model_label="Opus 5.5")),
        _posted(
            _plain_card(
                TurnPhase.TOOL_RUNNING,
                timed=True,
                waiting=True,
                earlier_drafts=("Reading *the* issues",),
                text_preview="Now `checking` > tests",
                plan_lines=("☑️ Read the issues",),
                tool_lines=("🔍 Search issues",),
            )
        ),
        _posted(fallback_name_prefix("Research", _plain_card(TurnPhase.THINKING, timed=True))),
        _posted(card=_plain_card(TurnPhase.THINKING)),
        _posted(card=_plain_card(TurnPhase.THINKING), status="-# 1m 5s\n-# Opus 5.5"),
        _posted(
            card=_plain_card(
                TurnPhase.TOOL_RUNNING,
                timed=True,
                earlier_drafts=("Reading the issues",),
                tool_lines=("🔍 Search issues",),
            )
        ),
    ],
    ids=[
        "old-working",
        "old-thinking",
        "old-timed-tool",
        "plain",
        "plain-timed",
        "plain-full",
        "plain-under-name-line",
        "card",
        "card-with-status-beside-stop",
        "card-full",
    ],
)
def test_working_cards_old_and_new_are_recognised(message: discord.Message) -> None:
    assert is_working_card(message), "the startup check must retire this pending card"


@pytest.mark.parametrize(
    "message",
    [
        _posted(embeds=[{"footer": {"text": "Atlas  12s"}, "color": 0x57F287}]),
        _posted(embeds=[{"title": "Something went wrong.", "color": 0xED4245}]),
        _posted(embeds=[{"title": "Working on it…", "color": 0x5865F2}]),
        _posted(
            with_summary(
                "**Working on it…**\nHere is what I found.",
                summary_line(to_embed_data(CardState(phase=TurnPhase.DONE), now=1.0)),
            )
        ),
        _posted(_plain_card(TurnPhase.DONE)),
        _posted(_plain_card(TurnPhase.ERROR, notice="Send your message again.")),
        _posted("Here is the answer."),
        _posted(fallback_name_prefix("Research", "Here is the answer.")),
        _posted(v2=True),
        _posted(card=_plain_card(TurnPhase.DONE, cost_str="$0.01")),
        _posted(card=_plain_card(TurnPhase.ERROR, notice_title="Stopped.", notice="Send again.")),
    ],
    ids=[
        "old-done",
        "old-error",
        "other-colour",
        "answer-opening-like-a-headline",
        "plain-done",
        "plain-error",
        "answer",
        "answer-under-name-line",
        "notice-card",
        "card-done",
        "card-stopped",
    ],
)
def test_finished_messages_are_never_working_cards(message: discord.Message) -> None:
    assert not is_working_card(message), "a finished message must keep its answer"


class _HistoryThread:
    """Small history transport whose yielded groups represent SDK pages."""

    def __init__(self, pages: Sequence[Sequence[discord.Message] | discord.HTTPException]) -> None:
        self.pages = pages
        self.calls: list[dict[str, object]] = []

    def history(
        self,
        *,
        after: datetime,
        before: datetime,
        oldest_first: bool,
        limit: int,
    ) -> AsyncIterator[discord.Message]:
        self.calls.append(
            {"after": after, "before": before, "oldest_first": oldest_first, "limit": limit}
        )

        async def iterate() -> AsyncIterator[discord.Message]:
            for page in self.pages:
                if isinstance(page, discord.HTTPException):
                    raise page
                for message in page:
                    yield message

        return iterate()


@pytest.mark.parametrize("card", [False, True], ids=["older-card", "card"])
def test_a_long_recovered_reply_is_attached_where_the_card_shows_it(card: bool) -> None:
    """A card shows an attachment only through a file item; an older card shows it as is."""
    message = _fetched_message(900, _TURN_ID, card=card)
    kwargs = turn_card_recovery.recovered_reply_edit(message, "x" * 5000)
    (file,) = kwargs["attachments"]
    assert file.filename == turn_card_recovery.RECOVERED_REPLY_FILE
    if card:
        assert kwargs["content"] is None and kwargs["embeds"] == []
        (container,) = kwargs["view"].to_components()
        assert container["components"][0]["content"] == "Recovered reply attached."
        assert container["components"][-1]["file"]["url"] == "attachment://recovered-reply.txt"
    else:
        assert kwargs["content"] == "Recovered reply attached." and kwargs["view"] is None


@pytest.mark.parametrize(
    "shape",
    [{}, {"row_in_card": True}, {"card": True}],
    ids=["top-level-row", "row-in-card", "section-accessory"],
)
def test_fetched_message_exposes_custom_id_through_the_stop_button(shape: dict[str, bool]) -> None:
    message = _fetched_message(900, _TURN_ID, **shape)

    assert turn_card_ids_from_message(message) == frozenset({_TURN_ID}), (
        "discord.py should retain a posted button custom_id when rebuilding Message from REST data"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("card", [False, True], ids=["older-card", "card"])
async def test_history_lookup_finds_turn_card_across_pages(card: bool) -> None:
    thread = _HistoryThread(
        [
            [_fetched_message(899, card=card)],
            [_fetched_message(900, _TURN_ID, card=card)],
        ]
    )

    result = await find_turn_card_message(
        thread, turn_id=_TURN_ID, created_after=_CREATED_AFTER, before=_SEARCH_BEFORE
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.FOUND, "one matching message should be found"
    assert result.message_ids == (900,), "the matching Discord message ID should be returned"
    assert thread.calls == [
        {
            "after": _CREATED_AFTER - timedelta(seconds=1),
            "before": _SEARCH_BEFORE,
            "oldest_first": True,
            "limit": 1000,
        }
    ], "the lookup should include the intent's millisecond bucket and bound the search window"


@pytest.mark.asyncio
async def test_history_lookup_reports_multiple_matching_messages() -> None:
    thread = _HistoryThread([[_fetched_message(901, _TURN_ID)], [_fetched_message(900, _TURN_ID)]])

    result = await find_turn_card_message(
        thread, turn_id=_TURN_ID, created_after=_CREATED_AFTER, before=_SEARCH_BEFORE
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.MULTIPLE, (
        "two cards carrying one durable turn ID must be reported as ambiguous"
    )
    assert result.message_ids == (900, 901), "all matching message IDs should be retained"


@pytest.mark.asyncio
async def test_history_api_failure_after_match_is_indeterminate() -> None:
    response = MagicMock()
    response.status = 403
    forbidden = discord.Forbidden(response, "missing read-history permission")
    thread = _HistoryThread([[_fetched_message(900, _TURN_ID)], forbidden])

    result = await find_turn_card_message(
        thread, turn_id=_TURN_ID, created_after=_CREATED_AFTER, before=_SEARCH_BEFORE
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.INDETERMINATE, (
        "an unread history page means duplicate count is unknown even after a match"
    )
    assert result.message_ids == (900,), "partial evidence should remain inspectable"


@pytest.mark.asyncio
async def test_exhaustive_history_without_match_is_only_reported_as_not_found() -> None:
    thread = _HistoryThread([[_fetched_message(899)], [_fetched_message(900)]])

    result = await find_turn_card_message(
        thread, turn_id=_TURN_ID, created_after=_CREATED_AFTER, before=_SEARCH_BEFORE
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.NOT_FOUND, (
        "the lookup reports absence without deciding whether to post another card"
    )
    assert result.message_ids == (), "nonmatching messages should not be returned"


@pytest.mark.asyncio
async def test_history_lookup_reports_indeterminate_when_message_budget_is_exhausted() -> None:
    thread = _HistoryThread([[_fetched_message(899), _fetched_message(900)]])

    result = await find_turn_card_message(
        thread,
        turn_id=_TURN_ID,
        created_after=_CREATED_AFTER,
        before=_SEARCH_BEFORE,
        message_budget=2,
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.INDETERMINATE, (
        "reaching the scan budget cannot prove that no later matching card exists"
    )


@pytest.mark.asyncio
async def test_history_lookup_reports_indeterminate_for_invalid_time_window() -> None:
    thread = _HistoryThread([[_fetched_message(900)]])

    result = await find_turn_card_message(
        thread,
        turn_id=_TURN_ID,
        created_after=_CREATED_AFTER,
        before=_CREATED_AFTER - timedelta(seconds=1),
    )  # type: ignore[arg-type]

    assert result.state is TurnCardSearchState.INDETERMINATE, (
        "an upper bound before the intent timestamp cannot prove the card was absent"
    )
    assert thread.calls == [], "invalid intervals must not be queried as complete history"


@pytest.mark.asyncio
async def test_boot_recovery_edits_duplicate_when_known_card_is_terminal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=_TURN_ID,
        tenant_id=UUID("12345678-1234-5678-1234-567812345679"),
        platform="discord",
        thread_id="456",
        turn_token=UUID("12345678-1234-5678-1234-567812345680"),
        channel_id=None,
        message_id="900",
        status="posted",
        created_at=_CREATED_AFTER,
        updated_at=_CREATED_AFTER,
    )
    terminal_message = _fetched_message(900)
    duplicate_message = _fetched_message(901, _TURN_ID)
    thread = _HistoryThread([[terminal_message], [duplicate_message]])
    thread.fetch_message = AsyncMock(  # type: ignore[attr-defined]
        side_effect=[terminal_message, duplicate_message]
    )
    edited_message_ids: list[int] = []

    async def edit_message(message: discord.Message, **_kwargs: object) -> None:
        edited_message_ids.append(message.id)

    monkeypatch.setattr(discord.Message, "edit", edit_message)
    retired: list[dict[str, object]] = []

    async def record_retirement(_sessionmaker: object, **kwargs: object) -> bool:
        retired.append(kwargs)
        return True

    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_terminal_turn_card",
        record_retirement,
    )

    await reconcile_turn_card_intent(
        MagicMock(),
        intent=intent,
        thread=thread,  # type: ignore[arg-type]
        now=lambda: _SEARCH_BEFORE,
    )  # type: ignore[arg-type]

    assert edited_message_ids == [901], "only the still-live duplicate may be edited"
    assert retired == [{"intent_id": _TURN_ID, "expected_message_id": "900"}], (
        "the known terminal response is preserved while its intent is fenced and retired"
    )


@pytest.mark.asyncio
async def test_boot_recovery_keeps_intent_when_card_edit_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=_TURN_ID,
        tenant_id=UUID("12345678-1234-5678-1234-567812345679"),
        platform="discord",
        thread_id="456",
        turn_token=UUID("12345678-1234-5678-1234-567812345680"),
        channel_id=None,
        message_id="900",
        status="posted",
        created_at=_CREATED_AFTER,
        updated_at=_CREATED_AFTER,
    )
    message = _fetched_message(900, _TURN_ID)
    thread = _HistoryThread([[message]])
    thread.fetch_message = AsyncMock(return_value=message)  # type: ignore[attr-defined]
    response = MagicMock()
    response.status = 503
    edit = AsyncMock(side_effect=discord.HTTPException(response, "temporary edit failure"))
    monkeypatch.setattr(discord.Message, "edit", edit)
    retire = AsyncMock(return_value=True)
    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_terminal_turn_card", retire
    )

    await reconcile_turn_card_intent(
        MagicMock(),
        intent=intent,
        thread=thread,  # type: ignore[arg-type]
        now=lambda: _SEARCH_BEFORE,
    )  # type: ignore[arg-type]

    assert edit.await_count == 1, "a live card gets one best-effort interruption edit"
    retire.assert_not_awaited()


@pytest.mark.asyncio
async def test_boot_recovery_keeps_intent_when_matching_message_fetch_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=_TURN_ID,
        tenant_id=UUID("12345678-1234-5678-1234-567812345679"),
        platform="discord",
        thread_id="456",
        turn_token=UUID("12345678-1234-5678-1234-567812345680"),
        channel_id=None,
        message_id="900",
        status="posted",
        created_at=_CREATED_AFTER,
        updated_at=_CREATED_AFTER,
    )
    message = _fetched_message(900, _TURN_ID)
    thread = _HistoryThread([[message]])
    response = MagicMock()
    response.status = 503
    thread.fetch_message = AsyncMock(  # type: ignore[attr-defined]
        side_effect=discord.HTTPException(response, "temporary fetch failure")
    )
    sleeps: list[float] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)

    retire = AsyncMock(return_value=True)
    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_terminal_turn_card", retire
    )

    await reconcile_turn_card_intent(
        MagicMock(),
        intent=intent,
        thread=thread,  # type: ignore[arg-type]
        sleep=sleep,
        now=lambda: _SEARCH_BEFORE,
    )  # type: ignore[arg-type]

    assert thread.fetch_message.await_count == 3, "transient fetches get three paced attempts"
    assert sleeps == [5.0, 5.0], "fetch retries must be paced"
    retire.assert_not_awaited()


@pytest.mark.asyncio
async def test_boot_recovery_edits_every_found_live_duplicate_after_recording_one_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=_TURN_ID,
        tenant_id=UUID("12345678-1234-5678-1234-567812345679"),
        platform="discord",
        thread_id="456",
        turn_token=UUID("12345678-1234-5678-1234-567812345680"),
        channel_id=None,
        message_id=None,
        status="prepared",
        created_at=_CREATED_AFTER,
        updated_at=_CREATED_AFTER,
    )
    messages = [_fetched_message(901, _TURN_ID), _fetched_message(902, _TURN_ID)]
    edit = AsyncMock()
    monkeypatch.setattr(discord.Message, "edit", edit)
    thread = _HistoryThread([[messages[0]], [messages[1]]])
    thread.fetch_message = AsyncMock(side_effect=messages)  # type: ignore[attr-defined]
    recorded: list[dict[str, object]] = []
    retired: list[dict[str, object]] = []

    class _Session:
        async def __aenter__(self) -> _Session:
            return self

        async def __aexit__(self, *_args: object) -> None:
            return None

        async def commit(self) -> None:
            return None

    async def record_message(_session: object, **kwargs: object) -> bool:
        recorded.append(kwargs)
        return True

    async def record_retirement(_sessionmaker: object, **kwargs: object) -> bool:
        retired.append(kwargs)
        return True

    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.record_turn_card_message",
        record_message,
    )
    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_terminal_turn_card",
        record_retirement,
    )

    await reconcile_turn_card_intent(
        MagicMock(return_value=_Session()),
        intent=intent,
        thread=thread,  # type: ignore[arg-type]
        now=lambda: _SEARCH_BEFORE,
    )  # type: ignore[arg-type]

    assert recorded == [{"id": _TURN_ID, "message_id": "901"}], (
        "one deterministic response ID should be persisted before any edits"
    )
    assert edit.await_count == 2, (
        "every matching duplicate that still carries this Cancel key should be retired"
    )
    for edited in edit.await_args_list:
        assert edited.kwargs["content"] is None
        text = [
            child.content
            for child in edited.kwargs["view"].walk_children()
            if isinstance(child, discord.ui.TextDisplay)
        ]
        assert text == [
            "### Daimon restarted before this request finished.\n"
            "@mention Daimon with your request to try again.",
        ]
    assert retired == [{"intent_id": _TURN_ID, "expected_message_id": "901"}], (
        "the row should be retired with the persisted response ID as its fence"
    )


@pytest.mark.asyncio
async def test_boot_recovery_needs_two_complete_misses_before_retiring_null_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    intent = TurnCardIntentRow(
        id=_TURN_ID,
        tenant_id=UUID("12345678-1234-5678-1234-567812345679"),
        platform="discord",
        thread_id="456",
        turn_token=UUID("12345678-1234-5678-1234-567812345680"),
        channel_id=None,
        message_id=None,
        status="prepared",
        created_at=_CREATED_AFTER,
        updated_at=_CREATED_AFTER,
    )
    thread = _HistoryThread([[]])
    clock = [_CREATED_AFTER + timedelta(minutes=1)]
    monotonic = [0.0]
    sleeps: list[float] = []
    retired: list[dict[str, object]] = []

    async def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += timedelta(hours=1)
        monotonic[0] += min(seconds, 10.0) if len(sleeps) == 1 else seconds

    async def record_retirement(_sessionmaker: object, **kwargs: object) -> bool:
        retired.append(kwargs)
        return True

    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_terminal_turn_card",
        record_retirement,
    )

    await reconcile_turn_card_intent(
        MagicMock(),
        intent=intent,
        thread=thread,  # type: ignore[arg-type]
        sleep=sleep,
        now=lambda: clock[0],
        monotonic=lambda: monotonic[0],
    )

    assert sleeps == [60.0, 50.0], "wall-clock jumps must not shorten monotonic retry spacing"
    assert len(thread.calls) == 3, (
        "the second complete absence read must occur after 60 monotonic seconds"
    )
    assert retired == [
        {
            "intent_id": _TURN_ID,
            "expected_message_id": None,
            "allow_prepared_without_message": True,
            "requeue_unposted_messages": True,
        }
    ], "the recovery policy may retire only the still-NULL prepared intent"


@pytest.mark.asyncio
async def test_initial_card_intent_is_committed_before_send_and_retired_after_cancel(
    db_session: Any, db_session_factory: Any
) -> None:
    tenant = await make_tenant(db_session, workspace_id="turn-card-discord")
    await db_session.commit()
    observed: dict[str, object] = {}
    edits: list[dict[str, Any]] = []
    cancel_event = asyncio.Event()

    async def send(**kwargs: Any) -> object:
        async with db_session_factory() as session:
            intents = await list_recoverable_turn_card_intents(session, platform="discord")
        assert len(intents) == 1, "intent must be committed and visible before Discord send"
        intent = intents[0]
        observed["intent_id"] = intent.id
        assert intent.channel_id == "123" and intent.thread_id == "456"
        view = kwargs["view"]
        observed["custom_id"] = view.cancel_button.custom_id
        return SimpleNamespace(id=900)

    async def edit(_message: object, **_kwargs: Any) -> None:
        edits.append(_kwargs)
        return None

    def make_lifecycle(turn_id: UUID, on_first_post: Any) -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            cancel_view=CancelView(allowed_user_id=123, cancel=cancel_event, turn_id=turn_id),
            on_first_post=on_first_post,
        )

    intent, lifecycle = await post_initial_turn_card(
        db_session_factory,
        tenant_id=tenant.id,
        thread_id="456",
        channel_id="123",
        make_lifecycle=make_lifecycle,
    )
    assert observed["intent_id"] == intent.id, "the durable row should back the posted button"
    assert observed["custom_id"] == turn_card_custom_id(intent.id), (
        "CancelView must carry the durable intent UUID"
    )
    async with db_session_factory() as session:
        rows = await list_recoverable_turn_card_intents(session, platform="discord")
    assert len(rows) == 1 and rows[0].message_id == "900" and rows[0].channel_id == "123", (
        "the Discord response ID should be committed before post_initial_turn_card returns"
    )

    await lifecycle.on_terminal_success(TurnState())
    assert any(
        isinstance(view := edit.get("view"), discord.ui.LayoutView)
        and component_text(view.to_components())[0].startswith("**Stopped.**")
        and edit.get("content") is None
        and edit.get("embeds") == []
        for edit in edits
    ), "empty terminal success should edit the card into the existing cancellation state"
    assert await retire_terminal_turn_card(
        db_session_factory, intent_id=intent.id, expected_message_id="900"
    ), "a clean cancellation terminal should retire the matching card intent"
    async with db_session_factory() as session:
        rows = await list_recoverable_turn_card_intents(session, platform="discord")
    assert rows == [], "retired terminal intents should no longer be recoverable"


@pytest.mark.asyncio
async def test_ambiguous_initial_post_failure_keeps_prepared_intent(
    db_session: Any, db_session_factory: Any
) -> None:
    tenant = await make_tenant(db_session, workspace_id="turn-card-post-failure")
    await db_session.commit()
    cancel_event = asyncio.Event()

    async def send(**_kwargs: Any) -> object:
        async with db_session_factory() as session:
            intents = await list_recoverable_turn_card_intents(session, platform="discord")
        assert len(intents) == 1, "prepare must commit before the remote request starts"
        raise RuntimeError("transport ended before Discord response")

    async def edit(_message: object, **_kwargs: Any) -> None:
        return None

    def make_lifecycle(turn_id: UUID, on_first_post: Any) -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            cancel_view=CancelView(allowed_user_id=123, cancel=cancel_event, turn_id=turn_id),
            on_first_post=on_first_post,
        )

    with pytest.raises(RuntimeError, match="transport ended"):
        await post_initial_turn_card(
            db_session_factory,
            tenant_id=tenant.id,
            thread_id="789",
            make_lifecycle=make_lifecycle,
        )
    async with db_session_factory() as session:
        rows = await list_recoverable_turn_card_intents(session, platform="discord")
    assert len(rows) == 1 and rows[0].message_id is None, (
        "a transport exception is ambiguous; retain the prepared intent for later lookup"
    )


@pytest.mark.asyncio
async def test_message_id_persistence_failure_stops_before_helper_returns(
    db_session: Any, db_session_factory: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    tenant = await make_tenant(db_session, workspace_id="turn-card-record-failure")
    await db_session.commit()
    sends: list[int] = []

    async def send(**_kwargs: Any) -> object:
        sends.append(1)
        return SimpleNamespace(id=901)

    async def edit(_message: object, **_kwargs: Any) -> None:
        return None

    async def fail_record(*_args: Any, **_kwargs: Any) -> bool:
        raise RuntimeError("message ID database write failed")

    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.record_turn_card_message", fail_record
    )

    def make_lifecycle(turn_id: UUID, on_first_post: Any) -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            cancel_view=CancelView(allowed_user_id=123, cancel=asyncio.Event(), turn_id=turn_id),
            on_first_post=on_first_post,
        )

    with pytest.raises(RuntimeError, match="message ID database write failed"):
        await post_initial_turn_card(
            db_session_factory,
            tenant_id=tenant.id,
            thread_id="901",
            make_lifecycle=make_lifecycle,
        )
    assert sends == [1], "Discord accepted the post before persistence failed"
    async with db_session_factory() as session:
        rows = await list_recoverable_turn_card_intents(session, platform="discord")
    assert len(rows) == 1 and rows[0].message_id is None, (
        "failed response-ID persistence must preserve the prepared intent for recovery"
    )


@pytest.mark.asyncio
async def test_terminal_intent_retirement_failure_is_best_effort(
    db_session: Any,
    db_session_factory: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tenant = await make_tenant(db_session, workspace_id="turn-card-retire-failure")
    await db_session.commit()

    async def send(**_kwargs: Any) -> object:
        return SimpleNamespace(id=903)

    async def edit(_message: object, **_kwargs: Any) -> None:
        return None

    def make_lifecycle(_turn_id: UUID, on_first_post: Any) -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            on_first_post=on_first_post,
        )

    intent, _lifecycle = await post_initial_turn_card(
        db_session_factory,
        tenant_id=tenant.id,
        thread_id="902",
        make_lifecycle=make_lifecycle,
    )

    async def fail_retirement(*_args: Any, **_kwargs: Any) -> bool:
        raise SQLAlchemyError("retirement database write failed")

    monkeypatch.setattr(
        "daimon.adapters.discord.turn_card_recovery.retire_turn_card_intent",
        fail_retirement,
    )
    retired = await retire_terminal_turn_card(
        db_session_factory, intent_id=intent.id, expected_message_id="903"
    )
    assert retired is False, "retirement failure must not replace an already terminal turn result"


@pytest.mark.asyncio
async def test_unprompted_terminal_without_post_retires_prepared_intent(
    db_session: Any, db_session_factory: Any
) -> None:
    tenant = await make_tenant(db_session, workspace_id="turn-card-no-post")
    await db_session.commit()

    async def send(**_kwargs: Any) -> object:
        raise AssertionError("unprompted turns must not post before visible output")

    async def edit(_message: object, **_kwargs: Any) -> None:
        return None

    def make_lifecycle(_turn_id: UUID, on_first_post: Any) -> DiscordTurnLifecycle:
        return DiscordTurnLifecycle(
            send=send,
            edit=edit,
            agent_name="test-agent",
            model_id="claude-sonnet-4-6",
            unprompted=True,
            on_first_post=on_first_post,
        )

    intent, lifecycle = await post_initial_turn_card(
        db_session_factory,
        tenant_id=tenant.id,
        thread_id="904",
        make_lifecycle=make_lifecycle,
    )
    assert not lifecycle.first_post_attempted, "no output means no Discord request occurred"
    assert await retire_terminal_turn_card(
        db_session_factory,
        intent_id=intent.id,
        expected_message_id=None,
        allow_prepared_without_message=True,
    ), "a known no-post terminal can retire its prepared row"


async def test_card_deleted_between_fetch_and_interrupt_is_already_reconciled(monkeypatch):
    message = _fetched_message(123, _TURN_ID)
    edit = AsyncMock(
        side_effect=discord.NotFound(
            MagicMock(status=404, reason="Not Found"),
            {"code": 10008, "message": "Unknown Message"},
        )
    )
    monkeypatch.setattr(discord.Message, "edit", edit)
    assert await turn_card_recovery._mark_card_interrupted(message, intent_id=_TURN_ID)
    edit.assert_awaited_once()


async def test_no_card_crash_returns_the_linked_message_to_replay_atomically(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.discord_message_admissions import (
        claim_message,
        finish_messages,
        has_released_messages,
        unposted_thread_for_message,
    )

    tenant = await make_tenant(db_session)
    assert await claim_message(
        db_session, tenant_id=tenant.id, channel_id="100", message_id="200", owner_key=11
    )
    intent = await create_turn_card_intent(
        db_session,
        tenant_id=tenant.id,
        platform="discord",
        thread_id="200",
        turn_token=uuid4(),
        owner_key=11,
    )
    await finish_messages(
        db_session, tenant_id=tenant.id, message_ids=("200",), owner_key=11, intent_id=intent.id
    )
    await db_session.commit()
    assert not await claim_message(
        db_session, tenant_id=tenant.id, channel_id="100", message_id="200", owner_key=22
    )
    await db_session.commit()
    # This permission is granted by reconcile_turn_card_intent only after two
    # complete no-match history reads at least sixty monotonic seconds apart.
    assert await retire_terminal_turn_card(
        db_session_factory,
        intent_id=intent.id,
        expected_message_id=None,
        allow_prepared_without_message=True,
        requeue_unposted_messages=True,
    )
    assert await has_released_messages(db_session, intent_ids=(intent.id,))
    assert (
        await unposted_thread_for_message(db_session, tenant_id=tenant.id, message_id="200")
        == "200"
    )
    assert await claim_message(
        db_session, tenant_id=tenant.id, channel_id="100", message_id="200", owner_key=22
    )
    await db_session.commit()


async def test_a_recorded_card_never_releases_its_input_for_another_turn(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from daimon.core.stores.discord_message_admissions import (
        claim_message,
        finish_messages,
        has_released_messages,
    )

    tenant = await make_tenant(db_session)
    assert await claim_message(
        db_session, tenant_id=tenant.id, channel_id="100", message_id="200", owner_key=11
    )
    intent = await create_turn_card_intent(
        db_session, tenant_id=tenant.id, platform="discord", thread_id="200", turn_token=uuid4()
    )
    await finish_messages(
        db_session, tenant_id=tenant.id, message_ids=("200",), owner_key=11, intent_id=intent.id
    )
    await record_turn_card_message(db_session, id=intent.id, message_id="300")
    await db_session.commit()
    assert not await retire_terminal_turn_card(
        db_session_factory,
        intent_id=intent.id,
        expected_message_id=None,
        allow_prepared_without_message=True,
        requeue_unposted_messages=True,
    )
    assert not await has_released_messages(db_session, intent_ids=(intent.id,))
    assert not await claim_message(
        db_session, tenant_id=tenant.id, channel_id="100", message_id="200", owner_key=22
    )
