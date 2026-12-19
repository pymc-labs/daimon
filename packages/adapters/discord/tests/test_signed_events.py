"""Receipt observation at the Discord gateway boundary."""

import asyncio
import weakref
import zlib
from datetime import UTC, datetime
from uuid import UUID

import aiohttp
import discord
import pytest
from daimon.adapters.discord import audience_rest, signed_events
from daimon.adapters.discord.signed_events import (
    GatewayState,
    ReadyAllocation,
    ScanTicket,
    SignedNotice,
    SignedObservationHandle,
    WriterState,
    guard_observation,
    install_signed_observer,
    signed_hook_current,
)
from discord.gateway import DiscordWebSocket, KeepAliveHandler

HELLO = '{"op":10,"d":{"heartbeat_interval":45000}}'
UNCACHED = '{"op":0,"t":"GUILD_MEMBER_UPDATE","s":2,"d":{"guild_id":"1","user":{"id":"2"}}}'
UNKNOWN = '{"op":0,"t":"EXAMPLE_EVENT","s":3,"d":{"guild_id":"1"}}'


class _Transport:
    async def receive(self, *, timeout):
        return aiohttp.WSMessage(aiohttp.WSMsgType.TEXT, HELLO, "")

    async def send_str(self, data):
        pass


@pytest.mark.parametrize("debug", [False, True])
async def test_first_socket_receipt_precedes_sdk_decode_and_parser(monkeypatch, debug):
    order = []
    bot = discord.Client(intents=discord.Intents.default(), enable_debug_events=debug)
    await bot._async_setup_hook()
    original_parse = bot._connection.parsers["GUILD_MEMBER_UPDATE"]
    original_decode = discord.utils._from_json
    receive_name = "debug_log_receive" if debug else "log_receive"
    original_receive = getattr(DiscordWebSocket, receive_name)

    def receive(ws, data, /):
        order.append(("receive", data))
        return original_receive(ws, data)

    def decode(data):
        order.append(("decode", data))
        return original_decode(data)

    def parse(data):
        order.append(("parse", data["user"]["id"]))
        original_parse(data)

    class Sink:
        def offer(self, notice):
            order.append(("receipt", notice.payload))
            return True

    _connect(monkeypatch, bot)
    monkeypatch.setattr(DiscordWebSocket, receive_name, receive)
    monkeypatch.setattr(discord.utils, "_from_json", decode)
    bot._connection.parsers["GUILD_MEMBER_UPDATE"] = parse
    handle = SignedObservationHandle(sink=Sink())
    install_signed_observer(bot, handle)

    socket = await DiscordWebSocket.from_client(bot, initial=True)
    assert order == [("receipt", HELLO), ("receive", HELLO), ("decode", HELLO)], (
        "first HELLO is observed before the original receive and decoder"
    )
    order.clear()
    if discord.utils._ActiveDecompressionContext.COMPRESSION_TYPE == "zstd-stream":
        # Encoded form of UNCACHED for the installed SDK's zstd-stream decoder.
        compressed = bytes.fromhex(
            "28b52ffd204f7902007b226f70223a302c2274223a224755494c445f4d454d4245525f5550444154"
            "45222c2273223a322c2264223a7b226775696c645f6964223a2231222c2275736572223a7b226964223a2232227d7d7d"
        )
    else:
        compressor = zlib.compressobj()
        compressed = compressor.compress(UNCACHED.encode()) + compressor.flush(zlib.Z_SYNC_FLUSH)
    await socket.received_message(compressed)
    await socket.received_message(UNKNOWN)
    with pytest.raises(ValueError):
        await socket.received_message("{")
    assert order == [
        ("receipt", UNCACHED),
        ("receive", UNCACHED),
        ("decode", UNCACHED),
        ("parse", "2"),
        ("receipt", UNKNOWN),
        ("receive", UNKNOWN),
        ("decode", UNKNOWN),
        ("receipt", "{"),
        ("receive", "{"),
        ("decode", "{"),
    ], "raw receipt precedes decode and parser even when the SDK cannot dispatch"
    order.clear()
    bot.ws = socket
    await DiscordWebSocket.from_client(bot, resume=True)
    assert order == [("receipt", HELLO), ("receive", HELLO), ("decode", HELLO)], (
        "the replacement socket is observed before the client assigns it"
    )


def _connect(monkeypatch, bot):
    async def connect(_url):
        return _Transport()

    monkeypatch.setattr(bot.http, "ws_connect", connect)
    monkeypatch.setattr(KeepAliveHandler, "start", lambda self: None)


async def test_socket_installation_is_idempotent_and_detects_displacement(monkeypatch):
    client = discord.Client(intents=discord.Intents.default())
    await client._async_setup_hook()
    _connect(monkeypatch, client)
    handle = SignedObservationHandle()
    install_signed_observer(client, handle)
    state = client._connection
    first = await DiscordWebSocket.from_client(client, initial=True)
    client.ws = first
    state_wrapper, receive = state._update_references, first.log_receive
    install_signed_observer(client, handle)
    assert state._update_references is state_wrapper and first.log_receive is receive
    assert signed_hook_current(client, handle) and (handle.issued, handle.lost_through) == (1, 0)
    calls = []

    def external_receive(data, /):
        calls.append(data)
        return receive(data)

    first.log_receive = external_receive
    assert not signed_hook_current(client, handle), "receive displacement is a numbered loss"
    install_signed_observer(client, handle)
    assert signed_hook_current(client, handle)
    last_loss = handle.lost_through
    assert last_loss > 1, "reinstall preserved the loss"
    first.log_receive(UNKNOWN)
    assert calls == [UNKNOWN] and handle.issued == last_loss + 1, "stale wrapper cannot issue again"

    def external_state(ws):
        calls.append(ws)
        return state_wrapper(ws)

    state._update_references = external_state
    assert not signed_hook_current(client, handle)
    install_signed_observer(client, handle)
    last_loss = handle.lost_through
    replacement = await DiscordWebSocket.from_client(client, resume=True)
    assert calls == [UNKNOWN, replacement], "the displaced state callable ran once"
    assert (handle.socket_epoch, handle.issued, handle.lost_through) == (
        2,
        last_loss + 1,
        last_loss,
    )
    client.ws = replacement
    assert signed_hook_current(client, handle)
    first.log_receive(UNKNOWN)
    assert handle.issued == last_loss + 1, "a prior socket does not issue receipts"
    client.ws = first
    assert not signed_hook_current(client, handle), "a different connected socket is a loss"


@pytest.mark.parametrize("error_type", [RuntimeError, asyncio.CancelledError])
async def test_observer_failure_preserves_sdk_results_and_cancellation(monkeypatch, error_type):
    client = discord.Client(intents=discord.Intents.default())
    await client._async_setup_hook()
    _connect(monkeypatch, client)
    order = []
    original = client._connection._update_references
    optional_error = error_type("observer")
    sdk_error = error_type("sdk")
    state_result, receipt_result = object(), object()

    def update(ws):
        order.append("state")
        original(ws)
        return state_result

    def receive(_ws, data, /):
        order.append(data)
        if data == UNKNOWN:
            raise sdk_error
        return receipt_result

    class Sink:
        def offer(self, notice):
            order.append("offer")
            raise optional_error

    def broken(*args):
        raise optional_error

    monkeypatch.setattr(client._connection, "_update_references", update)
    monkeypatch.setattr(DiscordWebSocket, "log_receive", receive)
    handle = SignedObservationHandle(sink=Sink())
    with monkeypatch.context() as patch:
        patch.setattr(signed_events, "install_signed_observer", broken)
        guard_observation(handle, lambda: signed_events.install_signed_observer(client, handle))
        assert handle.lost_through == 1
    install_signed_observer(client, handle)
    with monkeypatch.context() as patch:
        patch.setattr(signed_events, "_install_socket", broken)
        await DiscordWebSocket.from_client(client, initial=True)
        assert order == ["state", HELLO] and handle.lost_through == 2

    order.clear()
    ws = await DiscordWebSocket.from_client(client, resume=True)
    assert order == ["state", "offer", HELLO] and handle.lost_through == 3
    assert client._connection._update_references(ws) is state_result
    assert ws.log_receive("{}") is receipt_result and handle.lost_through == 4
    with pytest.raises(error_type) as raised:
        await ws.received_message(UNKNOWN)
    assert raised.value is sdk_error and handle.lost_through == 5
    with monkeypatch.context() as patch:
        patch.setattr(handle, "frame", broken)
        assert ws.log_receive("{}") is receipt_result and handle.lost_through == 6
        with pytest.raises(error_type) as raised:
            await ws.received_message(UNKNOWN)
        assert raised.value is sdk_error and handle.lost_through == 7
    assert order == [
        "state",
        "offer",
        HELLO,
        "state",
        "offer",
        "{}",
        "offer",
        UNKNOWN,
        "{}",
        UNKNOWN,
    ]


async def test_discard_sink_counts_without_retaining_or_classifying(monkeypatch):
    def unexpected(*args):
        pytest.fail("the receipt path attempted classification or validation")

    monkeypatch.setattr(audience_rest, "validate_rest_payloads", unexpected)
    monkeypatch.setattr(discord.utils, "_from_json", unexpected)
    before = asyncio.all_tasks()
    handle = SignedObservationHandle()
    frame = type("Frame", (str,), {})("frame")
    reference = weakref.ref(frame)
    handle.frame(frame)
    del frame
    assert reference() is None and handle.issued == 1, "discard retains no frame"
    clock = datetime(2026, 5, 1, tzinfo=UTC)
    tenant = UUID(int=1)
    ticket = ScanTicket(1, 1, tenant, ReadyAllocation(tenant, 2, clock, 0, 0, 3, "3"))
    snapshot = audience_rest.GuildSnapshot("1", "2", {}, (), (), 1)
    parsed = audience_rest.ParsedScan("1", {}, [], {}, [], snapshot, clock)
    handle.gateway_changed(GatewayState(frozenset({1}), True, "3", True, True, True, 1))
    handle.invalidate(tenant, "example")
    handle.writers_changed(tenant, WriterState(0, 0, 0, False, 0, 0, False, 0, False, 0))
    handle.mirror_started(tenant)
    handle.mirror_finished(tenant, ok=True, is_reload=False)
    assert handle.take_ready_allocation(1, tenant) is None
    handle.parsed(ticket, parsed)
    handle.abandon(ticket)
    handle.published(tenant, ticket, 4, True, ((), (), ()), {}, snapshot)
    handle.stop()
    handle.stop()
    assert (handle.issued, handle.lost_through, handle.stopped) == (10, 0, True)
    assert not handle.ready and not handle.writers and handle.gateway_state is None
    assert asyncio.all_tasks() == before

    notices = []

    class Reject:
        def offer(self, notice):
            notices.append(notice)
            return False

    rejected = SignedObservationHandle(sink=Reject())
    rejected.frame(UNKNOWN)
    assert notices == [SignedNotice(1, "frame", None, None, UNKNOWN)]
    assert rejected.issued == rejected.lost_through == 1

    def cancelled():
        raise asyncio.CancelledError

    assert guard_observation(rejected, cancelled, default=3) == 3
    assert rejected.issued == rejected.lost_through == 2
