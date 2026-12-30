"""Nonce modeling is opt-in so ordinary surface captures keep every send."""

from __future__ import annotations

from daimon.testing.discord_surface import OfflineDiscordGateway
from discord.http import handle_message_parameters


async def _send(gateway: OfflineDiscordGateway, nonce: str) -> None:
    with handle_message_parameters(content="one fixed card", nonce=nonce) as params:
        await gateway.send_message(gateway.channel_id, params=params)


async def test_default_capture_records_each_identical_native_send() -> None:
    gateway = OfflineDiscordGateway(evidence_id="capture", channel_id=102, clock=lambda: 0.0)
    await _send(gateway, "123")
    first = gateway.events[0].request_json
    await _send(gateway, "123")
    assert tuple(event.request_json for event in gateway.events) == (first, first)


async def test_opt_in_nonce_window_suppresses_only_a_repeated_send() -> None:
    now = [0.0]
    gateway = OfflineDiscordGateway(
        evidence_id="recovery", channel_id=102, clock=lambda: now[0], nonce_window_s=180.0
    )
    await _send(gateway, "123")
    assert len(gateway.events) == 1
    await _send(gateway, "123")
    assert len(gateway.events) == 1
    await _send(gateway, "456")
    assert len(gateway.events) == 2
    now[0] = 181.0
    await _send(gateway, "123")
    assert len(gateway.events) == 3
