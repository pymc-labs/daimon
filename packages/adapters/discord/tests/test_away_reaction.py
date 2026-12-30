"""AwayReactionCog: the gates, the room rule, and the one reaction a message gets."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord import away_reaction
from daimon.adapters.discord.away_reaction import (
    AWAY_MARK,
    LIMITED_MARK,
    AwayReactionCog,
    mark_for,
)
from daimon.adapters.discord.reactions import STATUS_MARKS
from daimon.core.audience_facts import RoomFacts
from daimon.core.away import AwayKind
from daimon.core.features.service import set_workspace_feature
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import away as away_store
from daimon.core.stores.audience_facts import StoredRoom, mark_unknown, publish_facts
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import mock_settings
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from structlog.testing import capture_logs

from .audience_fakes import thread

GUILD, ROOM, OTHER_ROOM, THREAD = 4000, 5001, 5002, 5003
AUTHOR, ALICE, BOB, CAROL = 11, 21, 22, 23
QA_DRIVER, BOT_SELF = 600, 900
"""An allow-listed QA driver, and the bot itself (listed too: it never counts)."""
OPEN = StoredRoom(RoomFacts(contained=False, narrow=False))
CONTAINED = StoredRoom(RoomFacts(contained=True, narrow=False))


def _user(user_id: int, *, bot: bool = False) -> Any:
    return SimpleNamespace(id=user_id, bot=bot)


def _message(
    *mentions: Any,
    author: Any = None,
    guild: int | None = GUILD,
    channel: Any = None,
    webhook_id: int | None = None,
    kind: discord.MessageType = discord.MessageType.default,
) -> Any:
    return SimpleNamespace(
        author=author or _user(AUTHOR),
        mentions=list(mentions),
        guild=None if guild is None else SimpleNamespace(id=guild),
        channel=channel or SimpleNamespace(id=ROOM),
        webhook_id=webhook_id,
        type=kind,
        add_reaction=AsyncMock(),
    )


def _cog(sessionmaker: Any, settings: Any = None) -> AwayReactionCog:
    settings = settings or mock_settings()
    settings.discord.qa_bot_user_ids = (str(QA_DRIVER), str(BOT_SELF))
    bot = SimpleNamespace(
        runtime=SimpleNamespace(sessionmaker=sessionmaker, settings=settings),
        user=SimpleNamespace(id=BOT_SELF),
    )
    return AwayReactionCog(bot)  # type: ignore[arg-type]


@pytest.fixture
def no_database() -> MagicMock:
    """A session factory that must never be asked for a session."""
    return MagicMock(side_effect=AssertionError("no database read was expected"))


async def _world(
    factory: async_sessionmaker[AsyncSession],
    *,
    rooms: dict[str, StoredRoom] | None = None,
    on: bool = True,
    away: dict[int, AwayKind] | None = None,
) -> uuid.UUID:
    now = datetime.now(UTC)
    async with factory.begin() as session:
        tenant = await make_tenant(session, platform="discord", workspace_id=str(GUILD))
        if on:
            await set_workspace_feature(
                session,
                None,
                tenant_id=tenant.id,
                platform="discord",
                key="away_reaction",
                value="on",
                account_id=None,
                surface="cli",
            )
        await publish_facts(
            session,
            tenant_id=tenant.id,
            rooms={str(ROOM): OPEN} if rooms is None else rooms,
            now=now,
            fresh_until=now + timedelta(hours=1),
        )
        for user_id, kind in (away or {}).items():
            await away_store.set_own(
                session,
                tenant_id=tenant.id,
                platform="discord",
                platform_user_id=str(user_id),
                kind=kind,
                starts_at=now - timedelta(days=1),
                ends_at=now + timedelta(days=1),
                now=now,
            )
    assert tenant.id == derive_tenant_uuid(platform="discord", workspace_id=str(GUILD))
    return tenant.id


def test_the_marks_are_neither_the_working_hourglass_nor_each_other() -> None:
    assert AWAY_MARK not in STATUS_MARKS and LIMITED_MARK not in STATUS_MARKS
    assert AWAY_MARK != LIMITED_MARK


def test_the_cog_listens_to_messages_and_nothing_else() -> None:
    assert [name for name, _ in AwayReactionCog.__cog_listeners__] == ["on_message"]


def test_away_beats_limited_and_nobody_gets_nothing() -> None:
    assert mark_for({AwayKind.LIMITED, AwayKind.AWAY}) == AWAY_MARK
    assert mark_for({AwayKind.LIMITED}) == LIMITED_MARK
    assert mark_for(set()) is None


@pytest.mark.parametrize(
    "message",
    [
        _message(_user(ALICE), guild=None),
        _message(_user(ALICE), author=_user(AUTHOR, bot=True)),
        _message(_user(ALICE), webhook_id=77),
        _message(_user(ALICE), kind=discord.MessageType.pins_add),
        _message(),
        _message(_user(AUTHOR)),
        _message(_user(CAROL, bot=True)),
        _message(_user(AUTHOR), _user(CAROL, bot=True)),
        _message(_user(ALICE), author=_user(BOT_SELF, bot=True)),
    ],
    ids=[
        "dm",
        "bot author",
        "webhook",
        "system",
        "no mention",
        "self",
        "bot",
        "self and bot",
        "own post",
    ],
)
async def test_a_message_with_nobody_to_check_does_no_io(
    message: Any, no_database: MagicMock
) -> None:
    await _cog(no_database).on_message(message)

    no_database.assert_not_called()
    message.add_reaction.assert_not_awaited()


async def test_a_mention_of_a_person_away_gets_the_beach(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={ALICE: AwayKind.AWAY})
    message = _message(_user(ALICE), _user(BOB))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_awaited_once_with(AWAY_MARK)


async def test_a_qa_driver_writes_as_a_person(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={ALICE: AwayKind.AWAY})
    message = _message(_user(ALICE), author=_user(QA_DRIVER, bot=True))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_awaited_once_with(AWAY_MARK)


async def test_limited_gets_the_turtle_and_away_wins_when_both_are_mentioned(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={ALICE: AwayKind.LIMITED, BOB: AwayKind.AWAY})
    only_limited, both = _message(_user(ALICE)), _message(_user(ALICE), _user(BOB))

    cog = _cog(db_session_factory)
    await cog.on_message(only_limited)
    await cog.on_message(both)

    only_limited.add_reaction.assert_awaited_once_with(LIMITED_MARK)
    both.add_reaction.assert_awaited_once_with(AWAY_MARK)


async def test_a_mention_of_someone_who_is_here_gets_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={ALICE: AwayKind.AWAY})
    message = _message(_user(BOB))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_not_awaited()


async def test_the_author_who_is_away_does_not_count_for_a_self_mention(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={AUTHOR: AwayKind.AWAY})
    message = _message(_user(AUTHOR), _user(BOB))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_not_awaited()


async def test_with_the_feature_off_nothing_is_read_or_added(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, on=False, away={ALICE: AwayKind.AWAY})
    message = _message(_user(ALICE))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_not_awaited()


@pytest.mark.parametrize(
    ("rooms", "why"),
    [
        ({}, "no facts for the room"),
        ({str(OTHER_ROOM): OPEN}, "facts for another room only"),
        ({str(ROOM): CONTAINED}, "someone outside the team can see the room"),
    ],
)
async def test_only_a_room_known_to_be_internal_gets_the_reaction(
    db_session_factory: async_sessionmaker[AsyncSession], rooms: dict[str, StoredRoom], why: str
) -> None:
    await _world(db_session_factory, rooms=rooms, away={ALICE: AwayKind.AWAY})
    message = _message(_user(ALICE))

    await _cog(db_session_factory).on_message(message)

    assert not message.add_reaction.await_count, why


async def test_a_server_whose_facts_are_unknown_gets_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    tenant_id = await _world(db_session_factory, away={ALICE: AwayKind.AWAY})
    async with db_session_factory.begin() as session:
        await mark_unknown(session, tenant_id=tenant_id, now=datetime.now(UTC))
    message = _message(_user(ALICE))

    await _cog(db_session_factory).on_message(message)

    message.add_reaction.assert_not_awaited()


async def test_a_public_thread_takes_its_parents_facts_and_a_contained_parent_gets_nothing(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(
        db_session_factory,
        rooms={str(ROOM): OPEN, str(OTHER_ROOM): CONTAINED},
        away={ALICE: AwayKind.AWAY},
    )
    inside = _message(_user(ALICE), channel=thread(THREAD, ROOM))
    outside = _message(_user(ALICE), channel=thread(THREAD, OTHER_ROOM))

    cog = _cog(db_session_factory)
    await cog.on_message(inside)
    await cog.on_message(outside)

    inside.add_reaction.assert_awaited_once_with(AWAY_MARK)
    outside.add_reaction.assert_not_awaited()


async def test_a_failure_is_logged_at_the_boundary_and_never_raised(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    message = _message(_user(ALICE))
    # The feature read itself fails safe to the default, so break the read after it.
    monkeypatch.setattr(away_reaction, "place_feature", AsyncMock(side_effect=OSError("boom")))

    with capture_logs() as logs:
        await _cog(MagicMock()).on_message(message)

    [logged] = [event for event in logs if event["log_level"] == "error"]
    assert logged == {
        "event": "away_reaction.failed",
        "err_type": "OSError",
        "exc_info": True,
        "log_level": "error",
    }
    message.add_reaction.assert_not_awaited()


async def test_a_reaction_the_platform_refuses_is_logged_and_not_raised(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> None:
    await _world(db_session_factory, away={ALICE: AwayKind.AWAY})
    message = _message(_user(ALICE))
    message.add_reaction = AsyncMock(side_effect=discord.Forbidden(MagicMock(status=403), "no"))

    with capture_logs() as logs:
        await _cog(db_session_factory).on_message(message)

    [logged] = [event for event in logs if event["log_level"] == "error"]
    assert logged == {
        "event": "away_reaction.failed",
        "err_type": "Forbidden",
        "exc_info": True,
        "log_level": "error",
    }
