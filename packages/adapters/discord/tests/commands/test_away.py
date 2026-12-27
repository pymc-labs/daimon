"""/away and /back: what they store, what they say, and what they refuse."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from daimon.adapters.discord.commands.away import AwayCog
from daimon.core.away import AwayKind
from daimon.core.discord_card import component_text
from daimon.core.ma_identity import derive_tenant_uuid
from daimon.core.stores import away as away_store
from daimon.testing.factories import make_tenant
from daimon.testing.settings_mock import bare_settings
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

GUILD, USER = 4000, 31


def _interaction(factory: async_sessionmaker[AsyncSession]) -> Any:
    return SimpleNamespace(
        guild_id=GUILD,
        user=SimpleNamespace(id=USER),
        client=SimpleNamespace(
            runtime=SimpleNamespace(sessionmaker=factory, settings=bare_settings())
        ),
        response=SimpleNamespace(send_message=AsyncMock()),
    )


@pytest.fixture
async def factory(
    db_session_factory: async_sessionmaker[AsyncSession],
) -> async_sessionmaker[AsyncSession]:
    async with db_session_factory.begin() as session:
        await make_tenant(session, platform="discord", workspace_id=str(GUILD))
    return db_session_factory


async def _status(factory: async_sessionmaker[AsyncSession]) -> AwayKind | None:
    async with factory() as session:
        found = await away_store.away_at(
            session,
            tenant_id=derive_tenant_uuid(platform="discord", workspace_id=str(GUILD)),
            platform="discord",
            user_ids=[str(USER)],
            now=datetime.now(UTC),
        )
    return found.get(str(USER))


def _said(interaction: Any) -> tuple[str, bool]:
    interaction.response.send_message.assert_awaited_once()
    kwargs = interaction.response.send_message.await_args.kwargs
    return "\n".join(component_text(kwargs["view"].to_components())), kwargs["ephemeral"]


async def _away(interaction: Any, **words: Any) -> None:
    cog = AwayCog(MagicMock())
    await cog.away.callback(cog, interaction, **words)


async def test_away_stores_the_status_and_shows_the_exact_times_to_the_caller_only(
    factory: async_sessionmaker[AsyncSession],
) -> None:
    interaction = _interaction(factory)

    await _away(interaction, until="tomorrow")

    text, ephemeral = _said(interaction)
    assert ephemeral is True
    assert re.fullmatch(
        r"You are away from <t:\d+:f> until <t:\d+:f>\.\nRun `/back` to end it early\.", text
    ), text
    assert await _status(factory) is AwayKind.AWAY


async def test_limited_stores_limited_availability(
    factory: async_sessionmaker[AsyncSession],
) -> None:
    interaction = _interaction(factory)

    await _away(interaction, until="2w", limited=True)

    assert "on limited availability from" in _said(interaction)[0]
    assert await _status(factory) is AwayKind.LIMITED


async def test_a_start_date_in_the_future_is_stored_but_not_current(
    factory: async_sessionmaker[AsyncSession],
) -> None:
    interaction = _interaction(factory)

    await _away(interaction, until="2w", start="1w")

    assert "You are away from" in _said(interaction)[0]
    assert await _status(factory) is None, "it has not started"


async def test_a_second_away_replaces_the_first(
    factory: async_sessionmaker[AsyncSession],
) -> None:
    await _away(_interaction(factory), until="2w")
    await _away(_interaction(factory), until="3d", limited=True)

    assert await _status(factory) is AwayKind.LIMITED


@pytest.mark.parametrize(
    ("words", "expected"),
    [
        ({"until": "whenever"}, "I could not read that end date. Try `Dec 24` or `2w`."),
        ({"until": "2w", "start": "later"}, "I could not read that start date."),
        ({"until": "2020-01-01"}, "That end date is already over."),
        ({"until": "friday", "start": "2w"}, "The end date has to come after the start."),
        ({"until": "400d"}, "That end date is more than a year away."),
    ],
)
async def test_words_that_make_no_period_get_a_short_refusal_and_store_nothing(
    factory: async_sessionmaker[AsyncSession], words: dict[str, str], expected: str
) -> None:
    interaction = _interaction(factory)

    await _away(interaction, **words)

    text, ephemeral = _said(interaction)
    assert text.startswith(expected) and ephemeral is True
    assert await _status(factory) is None


async def test_back_ends_the_status_and_says_when_there_was_nothing_to_end(
    factory: async_sessionmaker[AsyncSession],
) -> None:
    await _away(_interaction(factory), until="2w")
    cog = AwayCog(MagicMock())

    ended, none = _interaction(factory), _interaction(factory)
    await cog.back.callback(cog, ended)
    await cog.back.callback(cog, none)

    assert _said(ended) == ("Welcome back. Your away status has ended.", True)
    assert _said(none) == ("You had no away status to end.", True)
    assert await _status(factory) is None


async def test_a_database_failure_is_an_error_notice_not_a_crash(
    factory: async_sessionmaker[AsyncSession], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        away_store, "set_own", AsyncMock(side_effect=OperationalError("x", {}, Exception("down")))
    )
    interaction = _interaction(factory)

    await _away(interaction, until="2w")

    text, ephemeral = _said(interaction)
    assert ephemeral is True and "Ref" in text


def test_both_commands_are_guild_only_and_take_their_words_from_the_shared_table() -> None:
    cog = AwayCog(MagicMock())
    assert {c.name for c in cog.walk_app_commands()} == {"away", "back"}
    assert getattr(AwayCog, "__discord_app_commands_guild_only__", False) is True
    options = {p.display_name for p in cog.away.parameters}
    assert options == {"until", "from", "limited"}, "`from` is the word people type"
