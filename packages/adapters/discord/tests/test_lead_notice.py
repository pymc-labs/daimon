"""Lead intake's notices go by DM, one person at a time, as a notice card with a link button,
and only to people who may read the sales channel."""

from __future__ import annotations

import ast
import inspect
import textwrap
import uuid
from unittest.mock import AsyncMock, MagicMock

import discord
import pytest
from daimon.adapters.discord.lead_notice import discord_lead_notifier, discord_named_hold_notifier
from daimon.core.config import DirectMessagePolicy
from daimon.core.discord_card import component_text
from daimon.core.lead_intake_notices import LeadNotice
from daimon.core.stores.lead_intake_notices import Outcome


def _notice(*, failure: bool = False, channel: str | None = None) -> LeadNotice:
    return LeadNotice(
        tenant_id=uuid.uuid4(),
        guild_id="1",
        key="held:x",
        recipient_ids=("400",),
        headline="A mail in the shared inbox needs a person.",
        action="Open it and act on it.",
        facts=("A notice from the mail provider about this account.",),
        link=("Open it in Gmail", "https://mail.google.com/mail/u/a@b.example/#all/x"),
        channel_id=channel,
        failure=failure,
    )


async def test_a_card_with_a_button_reaches_one_person_or_is_refused() -> None:
    dm = MagicMock(send=AsyncMock())
    readers = {400}

    async def open_dm(guild: int, user: int) -> MagicMock:
        if user == 402:
            raise discord.Forbidden(MagicMock(status=403, reason="Forbidden"), "closed")
        return dm

    async def can_read(guild: int, channel: int, user: int) -> bool:
        return user in readers

    send = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await send(_notice(), "400") == "sent"
    sent = dm.send.await_args.kwargs
    assert "embed" not in sent
    (container,) = sent["view"].to_components()
    assert container["accent_color"] is None
    assert component_text([container])[0].startswith(
        "A mail in the shared inbox needs a person.\nOpen it and act on it.\n\nA notice"
    )
    (row,) = (part for part in container["components"] if part["type"] == 1)
    (button,) = row["components"]
    assert (button["label"], button["url"]) == ("Open it in Gmail", _notice().link[1])  # pyright: ignore[reportOptionalSubscript]
    assert await send(_notice(failure=True), "400") == "sent"
    assert "view" in dm.send.await_args.kwargs
    assert await send(_notice(), "402") == "refused", "DMs closed: not tried again"
    assert await send(_notice(channel="2"), "401") == "refused", "cannot read the channel"
    assert (
        await discord_lead_notifier(open_dm, can_read, lambda: True, {})(_notice(), "400")
        == "retry"
    )
    notice = _notice()
    blocked = {notice.tenant_id: DirectMessagePolicy(mode="disabled")}
    assert (
        await discord_lead_notifier(open_dm, can_read, lambda: False, blocked)(notice, "400")
        == "refused"
    )


async def test_a_lead_notice_names_the_server_it_is_about() -> None:
    dm = MagicMock(send=AsyncMock())

    async def open_dm(guild: int, user: int) -> MagicMock:
        return dm

    async def can_read(guild: int, channel: int, user: int) -> bool:
        return True

    send = discord_lead_notifier(
        open_dm, can_read, lambda: False, {}, server_of=lambda guild_id: "Acme"
    )
    assert await send(_notice(), "400") == "sent"
    shown = "\n".join(component_text(dm.send.await_args.kwargs["view"].to_components()))
    assert "Server: Acme" in shown and shown.index("Server: Acme") < shown.index("A notice from")
    quiet = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await quiet(_notice(), "400") == "sent"
    shown = "\n".join(component_text(dm.send.await_args.kwargs["view"].to_components()))
    assert "Server:" not in shown, "an unreadable server name is left out"


@pytest.mark.parametrize("stage", ["read", "open"])
@pytest.mark.parametrize(
    ("payload", "outcome"),
    [
        ({"code": 10004}, "refused"),
        ("<html>gone</html>", "retry"),
        ({"code": 10007}, "refused"),
        ({"code": 10013}, "refused"),
        ({"code": 10003}, "refused"),
    ],
)
async def test_a_lead_notice_retries_an_unverified_404(
    stage: str, payload: dict[str, int] | str, outcome: Outcome
) -> None:
    error = discord.NotFound(MagicMock(status=404, reason="Not Found"), payload)
    can_read = AsyncMock(return_value=True, side_effect=error if stage == "read" else None)
    open_dm = AsyncMock(side_effect=error if stage == "open" else None)
    send = discord_lead_notifier(open_dm, can_read, lambda: False, {})
    assert await send(_notice(channel="2"), "400") == outcome


async def _send_hold(prepare, tenant, guild, recipient, url, nonce):
    result = await prepare(tenant, guild, recipient)
    if callable(result):
        return await result(url, nonce, lambda: False)
    return result


def test_named_hold_stop_check_is_adjacent_to_client_handoff() -> None:
    tree = ast.parse(textwrap.dedent(inspect.getsource(discord_named_hold_notifier)))
    attempt = next(
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "attempt"
    )
    guarded = next(node for node in attempt.body if isinstance(node, ast.Try))
    check, handoff = guarded.body[-3:-1]
    assert isinstance(check, ast.If)
    assert isinstance(check.test, ast.Call)
    assert isinstance(check.test.func, ast.Name) and check.test.func.id == "should_stop"
    assert isinstance(handoff, ast.Expr) and isinstance(handoff.value, ast.Await)
    call = handoff.value.value
    assert isinstance(call, ast.Call)
    assert isinstance(call.func, ast.Attribute) and call.func.attr == "send"


async def test_named_hold_card_has_only_fixed_words_and_a_link_with_stable_nonce() -> None:
    dm = MagicMock(send=AsyncMock())
    opened: list[tuple[int, int]] = []

    async def open_dm(guild: int, user: int) -> MagicMock:
        opened.append((guild, user))
        return dm

    send = discord_named_hold_notifier(
        open_dm, lambda: False, {}, server_of=lambda _guild_id: "Acme"
    )
    link = "https://mail.google.com/mail/u/owner@example.test/#all/private-1"
    assert await _send_hold(send, uuid.uuid4(), "1", "400", link, "1234") == (
        "sent",
        None,
    )
    assert opened == [(1, 400)]
    kwargs = dm.send.await_args.kwargs
    components = kwargs["view"].to_components()
    assert kwargs["nonce"] == "1234"
    assert "owner@example.test" not in component_text(components)
    assert "private-1" not in component_text(components)
    assert component_text(components) == [
        "A mail in the shared inbox needs you.\n"
        "Open it in Gmail and act on it; Daimon leaves it unread.\n\n"
        "Server: Acme"
    ]
    assert "Open it in Gmail" in str(components)
    assert link in str(components)
    assert "embed" not in kwargs


@pytest.mark.parametrize("code", [10003, 10004, 10013, 50007])
async def test_named_hold_permanent_delivery_errors_are_refused(code: int) -> None:
    error = discord.NotFound(MagicMock(status=404, reason="Not Found"), {"code": code})
    send = discord_named_hold_notifier(AsyncMock(side_effect=error), lambda: False, {})
    assert await _send_hold(
        send, uuid.uuid4(), "1", "400", "https://mail.example.test/x", "123"
    ) == (
        "refused",
        "Discord could not deliver a private message",
    )


async def test_named_hold_transient_errors_retry_and_disabled_delivery_refuses() -> None:
    error = discord.NotFound(MagicMock(status=404, reason="Not Found"), "unknown")
    send = discord_named_hold_notifier(AsyncMock(side_effect=error), lambda: False, {})
    tenant = uuid.uuid4()
    link = "https://mail.example.test/x"
    assert await _send_hold(send, tenant, "1", "400", link, "123") == ("retry", None)
    assert await _send_hold(
        discord_named_hold_notifier(AsyncMock(), lambda: True, {}),
        tenant,
        "1",
        "400",
        link,
        "123",
    ) == ("give_back", None)
    blocked = {tenant: DirectMessagePolicy(mode="disabled")}
    assert await _send_hold(
        discord_named_hold_notifier(AsyncMock(), lambda: False, blocked),
        tenant,
        "1",
        "400",
        link,
        "123",
    ) == ("refused", "Private message blocked by delivery policy")


async def test_named_hold_global_rate_limit_restores_the_shared_http_gate() -> None:
    import asyncio
    import json
    from typing import Any

    from daimon.testing.hang_limit import hang_limit
    from discord.http import HTTPClient, Route

    client = HTTPClient(asyncio.get_running_loop())
    client._global_over = asyncio.Event()  # pyright: ignore[reportPrivateUsage]
    client._global_over.set()  # pyright: ignore[reportPrivateUsage]

    class Response:
        def __init__(self, status: int) -> None:
            self.status = status
            self.reason = "rate limited" if status == 429 else "OK"
            self.headers = {"content-type": "application/json", "Via": "fake-discord"}

        async def __aenter__(self) -> Response:
            return self

        async def __aexit__(self, *args: Any) -> None:
            pass

        async def text(self, **kwargs: Any) -> str:
            # Synthetic global 429, driven through discord.py's actual HTTP client.
            return json.dumps({"global": True, "retry_after": 0.02}) if self.status == 429 else "{}"

    class Session:
        requests = 0

        def request(self, *args: Any, **kwargs: Any) -> Response:
            self.requests += 1
            return Response(429 if self.requests == 1 else 200)

    session = Session()
    client._HTTPClient__session = session  # pyright: ignore[reportPrivateUsage]

    class Channel:
        async def send(self, **kwargs: Any) -> None:
            await client.request(
                Route("POST", "/channels/{channel_id}/messages", channel_id=20),
                json={"content": "A mail needs you", "nonce": kwargs["nonce"]},
            )

    async def open_dm(_guild: int, _user: int) -> Any:
        return Channel()

    notifier = discord_named_hold_notifier(open_dm, lambda: False, {})
    async with hang_limit("Discord restores its shared rate-limit gate after the notice"):
        assert await _send_hold(
            notifier, uuid.uuid4(), "1", "400", "https://mail.example.test/x", "123"
        ) == ("sent", None)
        assert client._global_over.is_set()  # pyright: ignore[reportPrivateUsage]
        await client.request(Route("GET", "/channels/{channel_id}", channel_id=99))
    assert session.requests == 3
