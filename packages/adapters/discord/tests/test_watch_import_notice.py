"""Imported watch notices use the existing private member-notice transport."""

import uuid
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from functools import partial
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import discord
import pytest
from daimon.adapters.discord import budget_notice
from daimon.adapters.discord.budget_notice import send_member_notice, send_watch_notice
from daimon.adapters.discord.card import notice_card
from daimon.core.config import DirectMessagePolicy
from daimon.core.discord_card import component_text
from daimon.core.stores.watches import REFUSED, UNCLEAR, NoticeAttempt, SentNotice

_send_watch_notice = partial(
    send_watch_notice, bot_user_id=7, workspace_id="100", recipient_id="123", text="Watch expired."
)
TEXT = "Watch 1 expired."


@pytest.fixture(autouse=True)
def default_agent_grant(monkeypatch: pytest.MonkeyPatch) -> None:
    """The default agent's grant admits everyone: the stand-in runtime holds no database."""
    monkeypatch.setattr(budget_notice, "_default_agent_admits", AsyncMock(return_value=True))


@pytest.mark.parametrize("closed,allowed", [(False, True), (True, True), (False, False)])
async def test_import_notice_is_owner_only_dm_with_no_channel_fallback(closed, allowed):
    tenant_id = uuid.uuid4()
    policy = DirectMessagePolicy() if allowed else DirectMessagePolicy(mode="disabled")
    runtime = SimpleNamespace(settings=SimpleNamespace(direct_message_policies={tenant_id: policy}))
    dm = SimpleNamespace(send=AsyncMock())
    open_dm = AsyncMock(return_value=dm)
    result = await send_member_notice(
        runtime,
        open_dm,
        lambda: closed,
        tenant_id=tenant_id,
        workspace_id="100",
        recipient_id="123",
        text=TEXT,
    )
    assert result is (allowed and not closed)
    if result:
        open_dm.assert_awaited_once_with(100, 123)
        assert "\n".join(component_text(dm.send.await_args.kwargs["view"].to_components())) == TEXT
        assert dm.send.await_args.kwargs["allowed_mentions"].everyone is False
    else:
        open_dm.assert_not_called()


def _attempt(since: datetime | None = None) -> NoticeAttempt:
    return NoticeAttempt(uuid.uuid4(), "expired", 1, 1, "n" * 25, since)


def _runtime(tenant_id: uuid.UUID) -> Any:
    policies = {tenant_id: DirectMessagePolicy()}
    return SimpleNamespace(settings=SimpleNamespace(direct_message_policies=policies))


def _history(
    *messages: SimpleNamespace, error: Exception | None = None
) -> Callable[..., AsyncIterator[SimpleNamespace]]:
    def history(**_kwargs: object) -> AsyncIterator[SimpleNamespace]:
        async def walk() -> AsyncIterator[SimpleNamespace]:
            if error is not None:
                raise error
            for message in messages:
                yield message

        return walk()

    return history


async def test_watch_notice_sends_with_a_stable_nonce_and_reports_the_message() -> None:
    tenant_id = uuid.uuid4()
    sent = SimpleNamespace(id=901, channel=SimpleNamespace(id=900))
    send = AsyncMock(return_value=sent)
    dm = SimpleNamespace(send=send, history=_history())
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(return_value=dm),
        lambda: False,
        tenant_id=tenant_id,
        attempt=_attempt(),
    )
    assert result == SentNotice("900", "901")
    assert send.await_args is not None
    assert send.await_args.kwargs["nonce"] == "n" * 25
    card = "\n".join(component_text(send.await_args.kwargs["view"].to_components()))
    assert card == "Watch expired.", "a card, so it never reads as the agent's words"
    assert send.await_args.kwargs["allowed_mentions"].everyone is False


@pytest.mark.parametrize(
    "author,sent_as,text,resent",
    [
        (7, "card", "Watch expired.", False),
        (7, "plain", "Watch expired.", False),
        (8, "card", "Watch expired.", True),
        (7, "card", "other", True),
        (7, "plain", "other", True),
    ],
)
async def test_resumed_watch_notice_reuses_the_bot_message_it_finds(
    author: int, sent_as: str, text: str, resent: bool
) -> None:
    """The notice is a card now; one an earlier version sent as plain text is still found."""
    tenant_id = uuid.uuid4()
    card = sent_as == "card"
    earlier = SimpleNamespace(
        id=555,
        channel=SimpleNamespace(id=900),
        author=SimpleNamespace(id=author),
        content="" if card else text,
        components=notice_card(text).to_components() if card else [],
    )
    new = SimpleNamespace(id=901, channel=SimpleNamespace(id=900))
    send = AsyncMock(return_value=new)
    dm = SimpleNamespace(send=send, history=_history(earlier))
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(return_value=dm),
        lambda: False,
        tenant_id=tenant_id,
        attempt=_attempt(datetime.now(UTC)),
    )
    assert result is not None
    assert result.message_id == ("901" if resent else "555")
    assert send.await_count == int(resent)


@pytest.mark.parametrize("bot_user_id,error", [(7, True), (None, False)])
async def test_resumed_watch_notice_sends_nothing_when_it_cannot_check(
    bot_user_id: int | None, error: bool
) -> None:
    tenant_id = uuid.uuid4()
    response: Any = SimpleNamespace(status=500, reason="x")
    failure = discord.HTTPException(response, "x") if error else None
    send = AsyncMock()
    dm = SimpleNamespace(send=send, history=_history(error=failure))
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(return_value=dm),
        lambda: False,
        bot_user_id=bot_user_id,
        tenant_id=tenant_id,
        attempt=_attempt(datetime.now(UTC)),
    )
    assert result is None
    send.assert_not_awaited()


@pytest.mark.parametrize(
    "status,error,expected",
    [(500, False, UNCLEAR), (403, False, None), (None, True, UNCLEAR)],
)
async def test_watch_notice_send_that_may_have_landed_is_unclear(
    status: int | None, error: bool, expected: object
) -> None:
    tenant_id = uuid.uuid4()
    response: Any = SimpleNamespace(status=status, reason="x")
    failure: Exception = TimeoutError() if error else discord.HTTPException(response, "x")
    dm = SimpleNamespace(send=AsyncMock(side_effect=failure), history=_history())
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(return_value=dm),
        lambda: False,
        tenant_id=tenant_id,
        attempt=_attempt(),
    )
    assert result == expected


def _discord_error(kind: type[discord.HTTPException], status: int, code: int) -> Exception:
    response: Any = SimpleNamespace(status=status, reason="x")
    return kind(response, {"code": code, "message": "x"})


@pytest.mark.parametrize(
    "open_error,expected",
    [
        (LookupError("the routine's creator is not a human member"), REFUSED),
        (_discord_error(discord.NotFound, 404, 10007), REFUSED),
        (_discord_error(discord.NotFound, 404, 10013), REFUSED),
        (_discord_error(discord.NotFound, 404, 10004), None),
        (_discord_error(discord.HTTPException, 503, 0), None),
    ],
)
async def test_watch_notice_to_an_owner_discord_cannot_reach_is_refused(
    open_error: Exception, expected: object
) -> None:
    tenant_id = uuid.uuid4()
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(side_effect=open_error),
        lambda: False,
        tenant_id=tenant_id,
        attempt=_attempt(),
    )
    assert result == expected


@pytest.mark.parametrize("code,expected", [(50007, REFUSED), (50001, None)])
async def test_watch_notice_to_an_owner_with_closed_dms_is_refused(
    code: int, expected: object
) -> None:
    tenant_id = uuid.uuid4()
    send = AsyncMock(side_effect=_discord_error(discord.Forbidden, 403, code))
    dm = SimpleNamespace(send=send, history=_history())
    result = await _send_watch_notice(
        _runtime(tenant_id),
        AsyncMock(return_value=dm),
        lambda: False,
        tenant_id=tenant_id,
        attempt=_attempt(),
    )
    assert result == expected
