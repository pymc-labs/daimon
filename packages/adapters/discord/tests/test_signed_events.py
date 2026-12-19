"""Receipt observation at the gateway boundary and closed dispatch classification."""

import asyncio
import json
import weakref
import zlib
from copy import deepcopy
from datetime import UTC, datetime
from uuid import UUID

import aiohttp
import discord
import pytest
from daimon.adapters.discord import audience_rest, signed_events
from daimon.adapters.discord.signed_events import (
    CertifiedProjection,
    EventEffect,
    GatewayState,
    ReadyAllocation,
    ScanTicket,
    SignedNotice,
    SignedObservationHandle,
    WriterState,
    classify_frame,
    guard_observation,
    install_signed_observer,
    signed_hook_current,
)
from daimon.core import signed_contents
from discord.gateway import DiscordWebSocket, KeepAliveHandler
from hypothesis import given
from hypothesis import strategies as st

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

    monkeypatch.setattr(signed_events, "classify_frame", unexpected)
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


def _projection():
    return CertifiedProjection(
        "1",
        "2",
        "3",
        {"1": 0, "4": 1024, "5": 65536},
        {"2": (False, ("4",)), "3": (True, ("4",))},
        {
            "6": (0, None, False, ((0, "4", 1024, 0),)),
            "7": (0, None, False, ()),
            "8": (4, None, False, ()),
            "9": (5, None, False, ()),
            "10": (11, "6", False, ()),
            "12": (12, "7", False, ()),
        },
        {"6": "8"},
    )


_MEMBER = {"user": {"id": "2"}, "roles": ["4"]}
_CHANNEL = {
    "id": "6",
    "type": 0,
    "name": "item-a",
    "parent_id": "8",
    "permission_overwrites": [{"type": 0, "id": "4", "allow": "1024", "deny": "0"}],
}
_THREAD = {"id": "10", "type": 11, "parent_id": "6", "thread_metadata": {"archived": False}}
_MESSAGE = {"id": "20", "channel_id": "6"}
_REACTION = {"channel_id": "6", "message_id": "20", "user_id": "2", "emoji": {"id": "21"}}
_POLL = {"channel_id": "6", "message_id": "20", "user_id": "2", "answer_id": 1}

# Explicit cases form the SDK parser inventory as well as fixing the expected effects.
_DISPATCH_CASES = {
    "READY": ({}, "unknown"),
    "RESUMED": (None, "unknown"),
    "GUILD_CREATE": ({"id": "1", "unavailable": False}, "unknown"),
    "GUILD_DELETE": ({"id": "1", "unavailable": False}, "yes"),
    "GUILD_UPDATE": ({"id": "1", "owner_id": "2"}, "no"),
    "GUILD_MEMBER_ADD": (_MEMBER, "yes"),
    "GUILD_MEMBER_REMOVE": ({"user": {"id": "2"}}, "yes"),
    "GUILD_BAN_ADD": ({"user": {"id": "2"}}, "yes"),
    "GUILD_BAN_REMOVE": ({"user": {"id": "2"}}, "no"),
    "GUILD_MEMBER_UPDATE": (_MEMBER, "no"),
    "GUILD_MEMBERS_CHUNK": ({"members": [_MEMBER], "chunk_index": 0, "chunk_count": 1}, "no"),
    "GUILD_ROLE_CREATE": ({"role": {"id": "11", "permissions": "0"}}, "yes"),
    "GUILD_ROLE_DELETE": ({"role_id": "4"}, "yes"),
    "GUILD_ROLE_UPDATE": ({"role": {"id": "4", "permissions": "1025"}}, "no"),
    "CHANNEL_CREATE": (_CHANNEL, "yes"),
    "CHANNEL_DELETE": (_CHANNEL, "yes"),
    "CHANNEL_UPDATE": (_CHANNEL, "no"),
    "CHANNEL_PINS_UPDATE": ({"channel_id": "6", "last_pin_timestamp": None}, "no"),
    "THREAD_CREATE": ({**_THREAD, "id": "13"}, "no"),
    "THREAD_UPDATE": (_THREAD, "no"),
    "THREAD_DELETE": (_THREAD, "yes"),
    "THREAD_LIST_SYNC": ({"threads": [_THREAD], "members": [], "channel_ids": ["6"]}, "no"),
    "THREAD_MEMBER_UPDATE": ({"id": "10", "user_id": "2"}, "no"),
    "THREAD_MEMBERS_UPDATE": ({"id": "10", "member_count": 1, "removed_member_ids": ["2"]}, "no"),
    "MESSAGE_CREATE": (_MESSAGE, "no"),
    "MESSAGE_UPDATE": (_MESSAGE, "no"),
    "MESSAGE_DELETE": (_MESSAGE, "no"),
    "MESSAGE_DELETE_BULK": ({"channel_id": "6", "ids": ["20", "21"]}, "no"),
    "MESSAGE_REACTION_ADD": (_REACTION, "no"),
    "MESSAGE_REACTION_REMOVE": (_REACTION, "no"),
    "MESSAGE_REACTION_REMOVE_ALL": ({"channel_id": "6", "message_id": "20"}, "no"),
    "MESSAGE_REACTION_REMOVE_EMOJI": (_REACTION, "no"),
    "MESSAGE_POLL_VOTE_ADD": (_POLL, "no"),
    "MESSAGE_POLL_VOTE_REMOVE": (_POLL, "no"),
    "TYPING_START": ({"channel_id": "6", "user_id": "2"}, "no"),
    "INTERACTION_CREATE": ({"id": "20", "type": 2, "application_id": "21"}, "no"),
    "APPLICATION_COMMAND_PERMISSIONS_UPDATE": (
        {
            "id": "20",
            "application_id": "21",
            "permissions": [{"id": "4", "type": 1, "permission": False}],
        },
        "no",
    ),
    "PRESENCE_UPDATE": ({"user": {"id": "2"}}, "no"),
    "USER_UPDATE": ({"id": "3"}, "no"),
    "VOICE_STATE_UPDATE": ({"user_id": "2", "channel_id": None}, "no"),
    "VOICE_SERVER_UPDATE": ({"endpoint": None}, "no"),
    "VOICE_CHANNEL_EFFECT_SEND": ({"user_id": "2", "channel_id": "6"}, "no"),
    "GUILD_EMOJIS_UPDATE": ({"emojis": [{"id": "21"}]}, "no"),
    "GUILD_STICKERS_UPDATE": ({"stickers": [{"id": "21"}]}, "no"),
    "GUILD_SOUNDBOARD_SOUND_CREATE": ({"sound_id": "21"}, "no"),
    "GUILD_SOUNDBOARD_SOUND_UPDATE": ({"sound_id": "21"}, "no"),
    "GUILD_SOUNDBOARD_SOUND_DELETE": ({"sound_id": "21"}, "no"),
    "GUILD_SOUNDBOARD_SOUNDS_UPDATE": ({"soundboard_sounds": [{"sound_id": "21"}]}, "no"),
    "GUILD_SCHEDULED_EVENT_CREATE": ({"id": "20", "channel_id": "6"}, "no"),
    "GUILD_SCHEDULED_EVENT_UPDATE": ({"id": "20"}, "no"),
    "GUILD_SCHEDULED_EVENT_DELETE": ({"id": "20"}, "no"),
    "GUILD_SCHEDULED_EVENT_USER_ADD": ({"guild_scheduled_event_id": "20", "user_id": "2"}, "no"),
    "GUILD_SCHEDULED_EVENT_USER_REMOVE": ({"guild_scheduled_event_id": "20", "user_id": "2"}, "no"),
    "STAGE_INSTANCE_CREATE": ({"id": "20", "channel_id": "6"}, "no"),
    "STAGE_INSTANCE_UPDATE": ({"id": "20", "channel_id": "6"}, "no"),
    "STAGE_INSTANCE_DELETE": ({"id": "20", "channel_id": "6"}, "no"),
    "INVITE_CREATE": ({"channel_id": "6", "code": "item-a"}, "no"),
    "INVITE_DELETE": ({"channel_id": "6", "code": "item-a"}, "no"),
    "WEBHOOKS_UPDATE": ({"channel_id": "6"}, "no"),
    "GUILD_INTEGRATIONS_UPDATE": ({}, "no"),
    "INTEGRATION_CREATE": ({"id": "20"}, "no"),
    "INTEGRATION_UPDATE": ({"id": "20", "role_id": "4"}, "no"),
    "INTEGRATION_DELETE": ({"id": "20"}, "no"),
    "GUILD_AUDIT_LOG_ENTRY_CREATE": (
        {
            "id": "20",
            "action_type": 11,
            "target_id": "6",
            "changes": [{"key": "topic", "old_value": "item-a", "new_value": "item-b"}],
        },
        "no",
    ),
    "AUTO_MODERATION_RULE_CREATE": ({"id": "20", "exempt_roles": ["4"]}, "no"),
    "AUTO_MODERATION_RULE_UPDATE": ({"id": "20", "exempt_channels": ["6"]}, "no"),
    "AUTO_MODERATION_RULE_DELETE": ({"id": "20"}, "no"),
    "AUTO_MODERATION_ACTION_EXECUTION": (
        {"rule_id": "20", "user_id": "2", "action": {"type": 1}},
        "no",
    ),
    "ENTITLEMENT_CREATE": ({"id": "20"}, "unknown"),
    "ENTITLEMENT_UPDATE": ({"id": "20"}, "unknown"),
    "ENTITLEMENT_DELETE": ({"id": "20"}, "unknown"),
    "SUBSCRIPTION_CREATE": ({"id": "20"}, "unknown"),
    "SUBSCRIPTION_UPDATE": ({"id": "20"}, "unknown"),
    "SUBSCRIPTION_DELETE": ({"id": "20"}, "unknown"),
}


def test_dispatch_inventory_matches_installed_discord():
    client = discord.Client(intents=discord.Intents.default())
    sdk = set(client._connection.parsers)
    assert discord.__version__ == "2.7.1"
    assert len(sdk) == 74
    assert set(signed_events._DISPATCH_RULES) == sdk
    assert set(_DISPATCH_CASES) == sdk


def _frame(name, payload):
    return json.dumps({"op": 0, "t": name, "s": 2, "d": payload})


def _envelope(name, payload, guild="1"):
    if payload is None or guild is None or name == "USER_UPDATE":
        return deepcopy(payload)
    return {"guild_id": guild, **deepcopy(payload)}


@pytest.mark.parametrize(
    ("data", "guild_id", "decision"),
    [
        pytest.param(
            _frame(name, _envelope(name, payload)),
            None if name in {"READY", "RESUMED", "USER_UPDATE"} else 1,
            decision,
            id=name,
        )
        for name, (payload, decision) in _DISPATCH_CASES.items()
    ]
    + [
        ('{"op":1,"d":null}', None, "no"),
        ('{"op":11,"d":null}', None, "no"),
        ('{"op":11,"d":1}', None, "unknown"),
        ('{"op":1,"d":true}', None, "unknown"),
        ('{"op":7,"d":null}', None, "unknown"),
        ('{"op":9,"d":false}', None, "unknown"),
        ('{"op":10,"d":{}}', None, "unknown"),
        ('{"op":40,"d":null}', None, "unknown"),
        pytest.param('{"op":1,"d":2}', None, "no", id="heartbeat-number"),
        pytest.param('{"op":1,"d":-1}', None, "unknown", id="heartbeat-negative"),
        pytest.param('{"op":11,"d":null,"s":2}', None, "unknown", id="ack-sequence"),
        ("{", None, "unknown"),
        (_frame("EXAMPLE_EVENT", {"guild_id": "21"}), 21, "unknown"),
        (_frame("EXAMPLE_EVENT", {"guild_id": "01"}), None, "unknown"),
        (_frame("GUILD_UPDATE", {"id": "1", "guild_id": "21", "owner_id": "2"}), None, "unknown"),
        (_frame("GUILD_UPDATE", {"id": "1", "owner_id": "3"}), 1, "yes"),
        (_frame("GUILD_DELETE", {"id": "1", "unavailable": True}), 1, "unknown"),
        (_frame("GUILD_MEMBER_UPDATE", {"guild_id": "1", **_MEMBER, "roles": ["5"]}), 1, "yes"),
        (
            _frame(
                "GUILD_MEMBER_UPDATE",
                {
                    "guild_id": "1",
                    **_MEMBER,
                    "user": {"id": "2", "bot": True},
                },
            ),
            1,
            "yes",
        ),
        (
            _frame(
                "GUILD_MEMBER_UPDATE",
                {
                    "guild_id": "1",
                    **_MEMBER,
                    "communication_disabled_until": "2026-05-01T00:00:00Z",
                },
            ),
            1,
            "no",
        ),
        (
            _frame(
                "GUILD_MEMBER_UPDATE",
                {
                    "guild_id": "1",
                    **_MEMBER,
                    "communication_disabled_until": "2026-05-01T00:00:00",
                },
            ),
            1,
            "unknown",
        ),
        (_frame("GUILD_MEMBER_UPDATE", {"guild_id": "21", **_MEMBER}), 21, "unknown"),
        (
            _frame(
                "GUILD_MEMBERS_CHUNK",
                {
                    "guild_id": "1",
                    "members": [_MEMBER],
                    "chunk_index": 0,
                    "chunk_count": 1,
                    "not_found": ["2"],
                },
            ),
            1,
            "unknown",
        ),
        (_frame("CHANNEL_CREATE", {"id": "20", "type": 1}), None, "no"),
        (_frame("CHANNEL_CREATE", {"guild_id": "1", "id": "20", "type": 1}), 1, "unknown"),
        (_frame("CHANNEL_UPDATE", {"guild_id": "1", **_CHANNEL, "flags": 1 << 17}), 1, "unknown"),
        (_frame("CHANNEL_UPDATE", {"guild_id": "1", **_CHANNEL, "parent_id": None}), 1, "yes"),
        (
            _frame("CHANNEL_UPDATE", {"guild_id": "1", **_CHANNEL, "name": "client-example"}),
            1,
            "yes",
        ),
        (
            _frame(
                "MESSAGE_CREATE",
                {
                    "guild_id": "1",
                    **_MESSAGE,
                    "author": {"id": "2"},
                    "member": {"roles": ["5"]},
                },
            ),
            1,
            "yes",
        ),
        (
            _frame(
                "MESSAGE_UPDATE",
                {
                    "guild_id": "1",
                    **_MESSAGE,
                    "author": {"id": "2"},
                    "member": {"roles": [False]},
                },
            ),
            1,
            "unknown",
        ),
        (
            _frame(
                "INTERACTION_CREATE",
                {
                    "guild_id": "1",
                    "id": "20",
                    "type": 2,
                    "application_id": "21",
                    "data": {"resolved": {"roles": {"4": {"id": "4", "permissions": "0"}}}},
                },
            ),
            1,
            "yes",
        ),
        (
            _frame(
                "INTEGRATION_UPDATE",
                {
                    "guild_id": "1",
                    "id": "20",
                    "role": {"id": "4", "permissions": "0"},
                },
            ),
            1,
            "yes",
        ),
        (
            _frame(
                "GUILD_AUDIT_LOG_ENTRY_CREATE",
                {
                    "guild_id": "1",
                    "id": "20",
                    "action_type": 31,
                    "target_id": "4",
                    "changes": [{"key": "permissions", "old_value": "1024", "new_value": "0"}],
                },
            ),
            1,
            "yes",
        ),
    ],
)
def test_classify_frame_covers_the_closed_inventory(data, guild_id, decision):
    projection = _projection()
    projections = {1: projection}
    assert classify_frame(data, projections) == (EventEffect(guild_id, decision),)
    assert projections == {1: _projection()}, "classification leaves the projection intact"
    with pytest.raises(TypeError):
        projection.roles["4"] = 0


@pytest.mark.parametrize(
    ("name", "payload", "decision"),
    [
        ("THREAD_CREATE", {**_THREAD, "id": "14", "type": 12}, "no"),
        ("THREAD_CREATE", {**_THREAD, "id": "14"}, "no"),
        ("THREAD_MEMBER_UPDATE", {"id": "14", "user_id": "2"}, "no"),
        ("THREAD_UPDATE", {**_THREAD, "thread_metadata": {"archived": True}}, "yes"),
        ("THREAD_UPDATE", {**_THREAD, "id": "14"}, "no"),
        ("THREAD_UPDATE", {**_THREAD, "parent_id": "7"}, "unknown"),
        ("THREAD_DELETE", {"id": "10", "type": 11, "parent_id": "6"}, "yes"),
        ("THREAD_DELETE", {"id": "14", "type": 11, "parent_id": "8"}, "unknown"),
        (
            "THREAD_MEMBERS_UPDATE",
            {
                "id": "10",
                "member_count": 1,
                "added_members": [{"id": "10", "user_id": "3", "member": {"roles": ["4"]}}],
            },
            "no",
        ),
        ("THREAD_LIST_SYNC", {"threads": [], "members": [], "channel_ids": ["7"]}, "no"),
        ("THREAD_LIST_SYNC", {"threads": [], "members": [], "channel_ids": ["6"]}, "yes"),
        ("THREAD_LIST_SYNC", {"threads": [], "members": []}, "yes"),
    ],
)
def test_legacy_thread_effects(name, payload, decision):
    assert classify_frame(_frame(name, {"guild_id": "1", **payload}), {1: _projection()}) == (
        EventEffect(1, decision),
    )


MESSAGE = "MESSAGE_CREATE"
INTERACTION = "INTERACTION_CREATE"
MEMBER = "GUILD_MEMBER_UPDATE"
GUILD = "GUILD_UPDATE"
CHANNEL = "CHANNEL_UPDATE"
THREAD = "THREAD_UPDATE"
AUDIT = "GUILD_AUDIT_LOG_ENTRY_CREATE"
INTEGRATION = "INTEGRATION_UPDATE"
VOICE = "VOICE_STATE_UPDATE"
PRESENCE = "PRESENCE_UPDATE"
SYNC = "THREAD_LIST_SYNC"
ADDED = "THREAD_MEMBERS_UPDATE"
REACTION = "MESSAGE_REACTION_ADD"
AUTOMOD = "AUTO_MODERATION_ACTION_EXECUTION"
COMMAND = "APPLICATION_COMMAND_PERMISSIONS_UPDATE"

N = (EventEffect(1, "no"),)
Y = (EventEffect(1, "yes"),)
U = (EventEffect(1, "unknown"),)
GN = (EventEffect(None, "no"),)
GU = (EventEffect(None, "unknown"),)

P21 = CertifiedProjection(
    "21",
    "22",
    "23",
    {"21": 0, "24": 1024},
    {"22": (False, ("24",)), "23": (True, ("24",))},
    {},
    {},
)
D = {"id": "20", "channel_id": "6"}
INTERACTION_PAYLOAD = {"id": "20", "application_id": "21", "type": 2}
U2 = {"id": "2", "username": "a", "discriminator": "0", "avatar": None}
U3 = {"id": "3", "username": "b", "discriminator": "0", "avatar": None}
BOT = {**U3, "bot": True}
B0 = {"user": {"id": "2"}, "roles": ["4"], "flags": 0}
B = {**B0, "roles": ["5"]}
V = {"user_id": "2", "channel_id": "6"}
Q = {"id": "1", "owner_id": "2"}
R4 = {"id": "4", "permissions": "1024"}
X = {"id": "4", "permissions": "0"}
BAD = {"id": "4", "permissions": "bad"}
RS = [{"id": "1", "permissions": "0"}, R4, {"id": "5", "permissions": "65536"}]
W = {"type": 0, "id": "4", "allow": "1024", "deny": "0"}
C6 = {"id": "6", "name": "item-a", "type": 0, "parent_id": "8", "permission_overwrites": [W]}
T10 = {"id": "10", "type": 11, "parent_id": "6", "thread_metadata": {"archived": False}}
H = {**T10, "thread_metadata": {"archived": True}}
J = {"id": "10", "user_id": "2", "member": B}
JBOT = {"id": "10", "user_id": "3", "member": {"user": {"id": "3", "bot": True}, "roles": ["5"]}}
M = {"id": "22", "channel_id": "6", "author": {"id": "3", "bot": True}, "member": {"roles": ["5"]}}
Z = "2026-05-01T00:00:00Z"
OVERWRITE_OPTIONS = {"id": "4", "type": "0"}
K = {"id": "4", "type": 1, "permission": False}
CHUNK = {"members": [B0], "chunk_index": 0, "chunk_count": 1}
REF = {"type": 1, "message_id": "30", "channel_id": "7", "guild_id": "21"}
SNAP = {"message": {"mentions": [{"id": "2", "member": {"roles": ["5"]}}]}}
MISSING = object()


def _without(payload, *keys):
    return {key: value for key, value in payload.items() if key not in keys}


def _change(key, old=MISSING, new=MISSING):
    change = {"key": key}
    if old is not MISSING:
        change["old_value"] = old
    if new is not MISSING:
        change["new_value"] = new
    return change


def _audit(action, target, *changes, **extra):
    return {
        "id": "20",
        "action_type": action,
        "target_id": target,
        "user_id": "2",
        "changes": list(changes),
        **extra,
    }


def _missing_changes(action, target):
    return _without(_audit(action, target), "changes")


def _assert_effect(name, payload, expected, *, guild="1", projections=None, sequence=2):
    if projections is None:
        projections = {1: _projection()}
    before = {
        key: CertifiedProjection(
            row.guild_id,
            row.owner_id,
            row.bot_user_id,
            row.roles,
            row.members,
            row.channels,
            row.categories,
        )
        for key, row in projections.items()
    }
    data = json.dumps({"op": 0, "t": name, "s": sequence, "d": _envelope(name, payload, guild)})
    assert classify_frame(data, projections) == expected
    assert projections == before


_AUDIT_CASES = {
    1: (_audit(1, "1", _change("name", "a", "b")), N),
    10: (_missing_changes(10, "13"), Y),
    11: (_audit(11, "6", _change("topic", "a", "b")), N),
    12: (_missing_changes(12, "6"), Y),
    13: (
        _audit(
            13,
            "7",
            _change("allow", new="1024"),
            _change("deny", new="0"),
            options=OVERWRITE_OPTIONS,
        ),
        Y,
    ),
    14: (_audit(14, "6", _change("allow", "1024", "1025"), options=OVERWRITE_OPTIONS), N),
    15: (
        _audit(
            15,
            "6",
            _change("allow", old="1024"),
            _change("deny", old="0"),
            options=OVERWRITE_OPTIONS,
        ),
        Y,
    ),
    20: (_missing_changes(20, "2"), Y),
    21: (_missing_changes(21, None), U),
    22: (_missing_changes(22, "2"), Y),
    23: (_missing_changes(23, "2"), N),
    24: (_audit(24, "2", _change("nick", "a", "b")), N),
    25: (_audit(25, "2", _change("$add", new=[{"id": "5", "name": "r"}])), Y),
    26: (_missing_changes(26, None), N),
    27: (_missing_changes(27, None), N),
    28: (_missing_changes(28, "3"), Y),
    30: (_missing_changes(30, "13"), Y),
    31: (_audit(31, "4", _change("name", "a", "b")), N),
    32: (_missing_changes(32, "4"), Y),
    40: (_missing_changes(40, None), N),
    41: (_missing_changes(41, None), N),
    42: (_missing_changes(42, None), N),
    50: (_missing_changes(50, "20"), N),
    51: (_missing_changes(51, "20"), N),
    52: (_missing_changes(52, "20"), N),
    60: (_missing_changes(60, "20"), N),
    61: (_missing_changes(61, "20"), N),
    62: (_missing_changes(62, "20"), N),
    72: (_missing_changes(72, "2"), N),
    73: (_missing_changes(73, "6"), N),
    74: (_missing_changes(74, None), N),
    75: (_missing_changes(75, None), N),
    80: (_missing_changes(80, "20"), N),
    81: (_missing_changes(81, "20"), N),
    82: (_missing_changes(82, "20"), N),
    83: (_missing_changes(83, "20"), N),
    84: (_missing_changes(84, "20"), N),
    85: (_missing_changes(85, "20"), N),
    90: (_missing_changes(90, "20"), N),
    91: (_missing_changes(91, "20"), N),
    92: (_missing_changes(92, "20"), N),
    100: (_missing_changes(100, "20"), N),
    101: (_missing_changes(101, "20"), N),
    102: (_missing_changes(102, "20"), N),
    110: (_missing_changes(110, "13"), N),
    111: (_audit(111, "10", _change("locked", False, True)), N),
    112: (_missing_changes(112, "10"), Y),
    121: (_audit(121, "21", _change("4", new=K)), N),
    130: (_missing_changes(130, "20"), N),
    131: (_missing_changes(131, "20"), N),
    132: (_missing_changes(132, "20"), N),
    140: (_missing_changes(140, "20"), N),
    141: (_missing_changes(141, "20"), N),
    142: (_missing_changes(142, "20"), N),
    143: (_missing_changes(143, "20"), N),
    144: (_missing_changes(144, "20"), N),
    145: (_missing_changes(145, "20"), N),
    146: (_missing_changes(146, "20"), N),
    150: (_missing_changes(150, "20"), N),
    151: (_missing_changes(151, "20"), N),
    163: (_missing_changes(163, "20"), N),
    164: (_missing_changes(164, "20"), N),
    165: (_missing_changes(165, "20"), N),
    166: (_missing_changes(166, "20"), N),
    167: (_missing_changes(167, "20"), N),
    190: (_missing_changes(190, "20"), N),
    191: (_missing_changes(191, "20"), N),
}


def test_audit_inventory_matches_installed_discord():
    sdk = {action.value for action in discord.AuditLogAction}
    assert len(sdk) == 67
    assert set(signed_events._AUDIT_RULES) == sdk
    assert set(_AUDIT_CASES) == sdk


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(payload, expected, id=str(action))
        for action, (payload, expected) in _AUDIT_CASES.items()
    ],
)
def test_classify_frame_covers_the_closed_audit_inventory(payload, expected):
    _assert_effect(AUDIT, payload, expected)


_RECOGNITION_KEYS = {
    "guild_id",
    "guild",
    "owner_id",
    "member",
    "members",
    "added_members",
    "removed_member_ids",
    "user",
    "users",
    "user_id",
    "author",
    "target_user",
    "creator",
    "inviter",
    "recipients",
    "mentions",
    "bot",
    "username",
    "discriminator",
    "primary_guild",
    "roles",
    "role",
    "role_id",
    "role_ids",
    "permissions",
    "app_permissions",
    "permission_overwrites",
    "allow",
    "deny",
    "$add",
    "$remove",
    "channel",
    "channels",
    "channel_id",
    "channel_ids",
    "thread",
    "threads",
    "parent_id",
    "category",
    "category_id",
    "thread_metadata",
    "archived",
    "flags",
    "type",
    "id",
    "name",
    "resolved",
    "message",
    "referenced_message",
    "message_reference",
    "message_snapshots",
    "presence",
    "presences",
    "voice_states",
    "interaction",
    "interaction_metadata",
    "triggering_interaction_metadata",
}
_RECOGNITION_CASES = [
    ("complete-bot-omitted", U3, U),
    ("complete-human-omitted", U2, N),
    ("complete-bot-explicit", BOT, N),
    ("complete-bot-malformed-avatar", {**U3, "avatar": 1}, U),
    ("profile-explicit-false", {"id": "3", "bot": False}, U),
    ("bare-bot", {"bot": False}, U),
    ("bare-flags", {"flags": 16}, U),
    ("unbound-user-flags", {"user_id": "2", "flags": 16}, U),
    ("masked-no-type", {"id": "6", "flags": 131072}, U),
    ("identified-masked-no-type", {"channel": {"id": "6", "flags": 131072}}, U),
    ("zero-flags", {"flags": 0}, U),
    ("empty-roles", {"roles": []}, U),
    ("empty-bound-roles", {"user_id": "2", "roles": []}, Y),
    ("empty-role-inventory", {"guild": {**Q, "roles": []}}, Y),
    ("unbound-role-objects", {"roles": [R4]}, U),
    ("bare-permissions", {"permissions": "1024"}, U),
    ("permissions-wrong-kind", {"id": "4", "permissions": []}, U),
    ("bare-type", {"type": 0}, U),
    ("bare-id", {"id": "6"}, U),
    ("bare-name", {"name": "client-a"}, U),
    ("ambiguous-channel-label", {"id": "6", "type": 0, "name": "item-a"}, U),
    ("identified-channel-label", {"channel": {"id": "6", "type": 0, "name": "item-a"}}, N),
    ("bare-join", {"joined_at": None}, N),
    ("bare-timeout", {"communication_disabled_until": None}, N),
    ("bare-archive", {"archived": False}, U),
    ("descriptive-only", {"label": "ordinary", "count": 1}, N),
    ("guild-local", {"guild_id": "1"}, N),
    ("guild-conflict", {"guild_id": "21"}, GU),
]


def test_recognized_key_inventory():
    assert signed_events._RECOGNIZED_KEYS == _RECOGNITION_KEYS


@pytest.mark.parametrize(
    ("future", "expected"),
    [pytest.param(value, expected, id=case) for case, value, expected in _RECOGNITION_CASES]
    + [
        pytest.param(
            {key: value},
            GU
            if key in {"guild", "guild_id"}
            else N
            if key in {"mentions", "recipients"} and shape == "list"
            else U,
            id=f"{key}-{shape}",
        )
        for key in sorted(_RECOGNITION_KEYS)
        for shape, value in [
            ("null", None),
            ("false", False),
            ("zero", 0),
            ("blank", ""),
            ("list", []),
            ("object", {}),
            ("nested", [[{}]]),
        ]
        if (key, shape) not in {("referenced_message", "null")}
    ]
    + [pytest.param({"referenced_message": None}, U, id="referenced_message-null")],
)
def test_recognition_uses_key_presence(future, expected):
    _assert_effect(MESSAGE, {**D, "future": future}, expected)
    _assert_effect(MESSAGE, {**D, "future": {**future, "label": "ordinary"}}, expected)
    _assert_effect(
        MESSAGE, {**D, "future": {"label": "ordinary", **dict(reversed(future.items()))}}, expected
    )


_REPORTS = [
    ("role-equal", R4, N),
    ("role-changed", X, Y),
    ("role-bad", BAD, U),
    ("member-equal", B0, N),
    ("member-changed", B, Y),
    ("member-bad", {**B, "roles": [False]}, U),
    ("room-equal", C6, N),
    ("room-client", {**C6, "name": "Client-A"}, Y),
    ("room-masked", {**C6, "flags": 131072}, U),
    ("thread-equal", T10, N),
    ("thread-archived", H, Y),
    ("thread-conflict", {**T10, "parent_id": "7"}, U),
    ("guild-equal", {"guild": Q}, N),
    ("owner-changed", {"guild": {**Q, "owner_id": "3"}}, Y),
    ("owner-unbound", {"owner_id": "3"}, U),
    ("overwrites-unbound", {"permission_overwrites": [W]}, U),
    ("allow-unbound", {"allow": "1024"}, U),
    ("untagged-user", U3, U),
    ("untagged-roles", {"roles": []}, U),
    ("untagged-flags", {"flags": 16}, U),
    ("untagged-permissions", {"permissions": "1024"}, U),
    ("description", {"label": "ordinary", "count": 1}, N),
]


def _wrap(path, report):
    if path == "mapping":
        return {"outer": {"inner": report}}
    if path == "arrays":
        return [[report]]
    if path == "mixed":
        return [{"other": [[report]]}]
    value = report
    for _ in range(16):
        value = {"other": [value]}
    return value


@pytest.mark.parametrize(
    ("name", "payload", "path", "report", "expected"),
    [
        pytest.param(name, payload, path, report, expected, id=f"{name}-{path}-{case}")
        for name, (payload, decision) in _DISPATCH_CASES.items()
        if decision == "no" and name != "USER_UPDATE"
        for path in ("mapping", "arrays", "mixed", "deep32")
        for case, report, expected in _REPORTS
    ]
    + [
        pytest.param(name, payload, "deep32", BAD, U, id=f"{name}-bad-role")
        for name, (payload, decision) in _DISPATCH_CASES.items()
        if decision == "yes"
    ]
    + [
        pytest.param(name, payload, "deep32", {"guild_id": "21"}, GU, id=f"{name}-conflict")
        for name, (payload, decision) in _DISPATCH_CASES.items()
        if decision == "unknown" and name not in {"READY", "RESUMED"}
    ]
    + [
        pytest.param("USER_UPDATE", {"id": "3"}, "mixed", X, GU, id="USER_UPDATE-access"),
        pytest.param(
            "USER_UPDATE",
            {"id": "3"},
            "mixed",
            {"label": "ordinary"},
            GN,
            id="USER_UPDATE-description",
        ),
    ],
)
def test_walk_finds_authority_under_any_wrapper(name, payload, path, report, expected):
    value = {**payload, "future": _wrap(path, report)}
    _assert_effect(name, value, expected)
    _assert_effect(name, dict(reversed(value.items())), expected)


@given(st.lists(st.tuples(st.booleans(), st.booleans())), st.booleans())
def test_walk_preserves_effect_under_generated_wrappers(wrappers, reverse):
    """The report and its scope determine the verdict regardless of its position."""
    for report, sibling, expected in (
        ({"role": X}, {"caption": "x"}, Y),
        ({"role": X}, {"role": BAD}, U),
        ({"role": BAD}, {"guild_id": "21"}, GU),
    ):
        nested = report
        for array, child_first in wrappers:
            if array:
                nested = [nested, None] if child_first else [None, nested]
            else:
                items = [("future", nested), ("caption", False)]
                nested = dict(items if child_first else reversed(items))
        items = [("future", nested), ("sibling", sibling)]
        _assert_effect(MESSAGE, {**D, **dict(reversed(items) if reverse else items)}, expected)


_SPECIAL = [
    ("role-update-member", "GUILD_ROLE_UPDATE", {"role": R4, "member": B}, Y),
    (
        "role-create-bad-member",
        "GUILD_ROLE_CREATE",
        {"role": {"id": "11", "permissions": "0"}, "member": {**B, "roles": [False]}},
        U,
    ),
    (
        "role-delete-bad-member",
        "GUILD_ROLE_DELETE",
        {"role_id": "4", "member": {**B, "roles": [False]}},
        U,
    ),
    ("chunk-role", "GUILD_MEMBERS_CHUNK", {**CHUNK, "role": X}, Y),
    *[
        (case, "GUILD_BAN_REMOVE", payload, expected)
        for case, payload, expected in (
            ("unban-bot-false", {"user": {"id": "3", "bot": False}}, U),
            ("unban-bot-omitted-complete", {"user": U3}, U),
            ("unban-human-claims-bot", {"user": {"id": "2", "bot": True}}, U),
            ("unban-bot-matching", {"user": BOT}, N),
            ("unban-partial", {"user": {"id": "3"}}, N),
            ("unban-unknown-profile", {"user": {"id": "40", "bot": True}}, N),
            ("unban-joined-bot-change", {"user": U3, "roles": ["4"]}, Y),
            ("unban-child-explicit-wins", {"user": U3, "member": {"user": BOT, "roles": ["4"]}}, N),
            ("unban-child-bot-change", {"user": U3, "member": {"roles": ["4"]}}, Y),
            (
                "unban-child-conflicting-bots",
                {"user": {"id": "3", "bot": False}, "member": {"user": BOT, "roles": ["4"]}},
                U,
            ),
        )
    ],
    ("unban-direct", "GUILD_BAN_REMOVE", B, Y),
    ("unban-child", "GUILD_BAN_REMOVE", {"user": {"id": "2"}, "member": B}, Y),
    ("unban-child-equal", "GUILD_BAN_REMOVE", {"user": {"id": "2"}, "member": B0}, N),
    ("sync-singular-bot-member", SYNC, {"threads": [{**T10, "member": JBOT}], "members": []}, Y),
    ("add-independent-bad", "GUILD_MEMBER_ADD", {**B0, "role": BAD}, U),
    ("delete-independent-bad", "GUILD_DELETE", {"id": "1", "unavailable": False, "role": BAD}, U),
]
for _name in ("THREAD_CREATE", THREAD, "THREAD_DELETE", SYNC, "THREAD_MEMBER_UPDATE", ADDED):
    _payload, _decision = _DISPATCH_CASES[_name]
    _SPECIAL.append((f"{_name}-bad-role", _name, {**_payload, "role": BAD}, U))
    if _decision == "no":
        _SPECIAL.append((f"{_name}-changed-role", _name, {**_payload, "role": X}, Y))


def _cases(rows):
    return [pytest.param(*row[1:], id=row[0]) for row in rows]


@pytest.mark.parametrize(("name", "payload", "expected"), _cases(_SPECIAL))
def test_special_dispatches_do_not_hide_reports(name, payload, expected):
    _assert_effect(name, payload, expected)


def _resolved(**resources):
    return {"resolved": resources}


_LEGACY = {"id": "24", "type": 2, "user": {"id": "2"}, "member": {"roles": ["5"]}}
_MODAL = {
    "id": "24",
    "type": 5,
    "user": {"id": "2"},
    "triggering_interaction_metadata": {
        "id": "25",
        "type": 2,
        "user": {"id": "2"},
        "target_user": {"id": "3", "bot": False},
    },
}
_ORIGIN = {**INTERACTION_PAYLOAD, "message": M}
_DIRECT = {
    **INTERACTION_PAYLOAD,
    "member": B,
    "user": {"id": "2"},
    "channel": {"id": "6", "type": 0},
}
_RESOLVED_MEMBER = {"members": {"2": {"roles": ["5"]}}, "users": {"2": {"id": "2"}}}
_STARTER = {**T10, "id": "14", "message": {**M, "channel_id": "14"}}
_LIVE_BINDINGS = [
    ("reply", MESSAGE, {**D, "referenced_message": M}, Y),
    ("reply-equal", MESSAGE, {**D, "referenced_message": {**M, "member": {"roles": ["4"]}}}, N),
    ("reply-bad", MESSAGE, {**D, "referenced_message": {**M, "member": {"roles": [False]}}}, U),
    ("reply-null", MESSAGE, {**D, "referenced_message": None}, N),
    (
        "reply-id-conflict",
        MESSAGE,
        {
            **D,
            "referenced_message": M,
            "message_reference": {"message_id": "23", "channel_id": "6"},
        },
        U,
    ),
    (
        "reply-other-channel",
        MESSAGE,
        {
            **D,
            "channel_id": "7",
            "referenced_message": M,
            "message_reference": {"message_id": "22", "channel_id": "6"},
        },
        Y,
    ),
    ("legacy-member", MESSAGE, {**D, "interaction": _LEGACY}, Y),
    (
        "legacy-user-conflict",
        MESSAGE,
        {**D, "interaction": {**_LEGACY, "member": {"user": {"id": "3"}, "roles": ["5"]}}},
        U,
    ),
    ("legacy-type", MESSAGE, {**D, "interaction": {**_LEGACY, "type": 999}}, U),
    ("originating-message", INTERACTION, _ORIGIN, Y),
    ("originating-wrong-channel", INTERACTION, {**_ORIGIN, "channel_id": "7"}, U),
    ("originating-match", INTERACTION, {**_ORIGIN, "channel_id": "6"}, Y),
    ("direct-member", INTERACTION, _DIRECT, Y),
    ("direct-conflict", INTERACTION, {**_DIRECT, "user": {"id": "3"}}, U),
    ("direct-bad-roles", INTERACTION, {**_DIRECT, "member": {**B, "roles": [False]}}, U),
    (
        "direct-room-conversion",
        INTERACTION,
        {**_DIRECT, "member": B0, "channel": {"id": "6", "type": 5}},
        Y,
    ),
    ("message-thread", MESSAGE, {**D, "thread": H}, Y),
    ("message-thread-active", MESSAGE, {**D, "thread": T10}, N),
    (
        "resolved-message",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(messages={"20": {**D, "thread": H}})},
        Y,
    ),
    (
        "resolved-message-key",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(messages={"21": {**D, "thread": H}})},
        U,
    ),
    ("message-resolved-role", MESSAGE, {**D, **_resolved(roles={"4": X})}, Y),
    (
        "resolved-member",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(**_RESOLVED_MEMBER)},
        Y,
    ),
    (
        "resolved-no-user",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(members=_RESOLVED_MEMBER["members"])},
        U,
    ),
    (
        "resolved-wrong-user",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "data": _resolved(**{**_RESOLVED_MEMBER, "users": {"2": {"id": "3"}}}),
        },
        U,
    ),
    (
        "resolved-bad-key",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "data": _resolved(**{**_RESOLVED_MEMBER, "members": {"02": {"roles": ["5"]}}}),
        },
        U,
    ),
    ("mention-equal", MESSAGE, {**D, "mentions": [{"id": "2", "member": {"roles": ["4"]}}]}, N),
    ("mention-changed", MESSAGE, {**D, "mentions": [{"id": "2", "member": {"roles": ["5"]}}]}, Y),
    ("mention-bad", MESSAGE, {**D, "mentions": [{"id": "2", "member": {"roles": [False]}}]}, U),
    ("modal-target", MESSAGE, {**D, "interaction_metadata": _MODAL}, U),
    (
        "modal-target-equal",
        MESSAGE,
        {
            **D,
            "interaction_metadata": {
                **_MODAL,
                "triggering_interaction_metadata": {
                    **_MODAL["triggering_interaction_metadata"],
                    "target_user": {"id": "3", "bot": True},
                },
            },
        },
        N,
    ),
    (
        "modal-trigger-conflict",
        MESSAGE,
        {
            **D,
            "interaction_metadata": {
                **_MODAL,
                "triggering_interaction_metadata": {
                    **_MODAL["triggering_interaction_metadata"],
                    "user": {"id": "3"},
                    "target_user": {"id": "3", "bot": True},
                },
            },
        },
        U,
    ),
    ("forum-starter", "THREAD_CREATE", _STARTER, Y),
    ("forum-starter-channel", "THREAD_CREATE", {**_STARTER, "message": M}, U),
    ("guild-starter", GUILD, {**Q, "threads": [_STARTER]}, Y),
    ("sync-starter", SYNC, {"threads": [T10, _STARTER], "members": []}, Y),
]
for _name, _payload in [(REACTION, _REACTION), ("TYPING_START", V), (VOICE, V)]:
    for _suffix, _member_payload, _expected in (
        ("equal", B0, N),
        ("changed", B, Y),
        ("conflict", {**B0, "user": {"id": "3"}}, U),
    ):
        _LIVE_BINDINGS.append(
            (f"{_name}-{_suffix}", _name, {**_payload, "member": _member_payload}, _expected)
        )


@pytest.mark.parametrize(("name", "payload", "expected"), _cases(_LIVE_BINDINGS))
def test_live_message_and_interaction_bindings(name, payload, expected):
    _assert_effect(name, payload, expected)


def _at(payload, path, value):
    copy = deepcopy(payload)
    node = copy
    for part in path[:-1]:
        node = node[part]
    node[path[-1]] = value
    return copy


def _app(application):
    return {"id": "20", "application": {"id": "30", **application}}


def _with_action(action):
    return {"rule_id": "20", "user_id": "2", "action": action}


def _onboarding(option):
    return {"id": "30", "type": 0, "options": [{"id": "31", **option}]}


_FORWARD = {**D, "message_reference": REF, "message_snapshots": [SNAP]}
_POINTER = {**D, "message_reference": _without(REF, "type")}
_CHANNEL_MENTION = {"id": "80", "guild_id": "21", "type": 5, "name": "client-a"}
_CHANNEL_SUMMARY = {"id": "6", "type": 0, "permissions": "0"}
_MEMBER_SUMMARY = {"roles": ["4"], "permissions": "8"}
_TEAM = {
    "id": "40",
    "name": "t",
    "owner_id": "2",
    "members": [
        {"team_id": "40", "user": U2, "role": "developer", "permissions": ["*"]},
    ],
}
_EXEMPTIONS = [
    ("forward-history", MESSAGE, _FORWARD, N),
    (
        "forward-historical-scope",
        MESSAGE,
        {**_FORWARD, "message_snapshots": [{"message": {**SNAP["message"], "guild_id": "21"}}]},
        N,
    ),
    (
        "forward-live-sibling",
        MESSAGE,
        {**_FORWARD, "message_snapshots": [{**SNAP, "future": {"role": X}}]},
        Y,
    ),
    ("forward-live-copy", MESSAGE, {**D, **SNAP["message"]}, Y),
    ("forward-no-reference", MESSAGE, _without(_FORWARD, "message_reference"), U),
    ("forward-no-type", MESSAGE, {**_FORWARD, "message_reference": _without(REF, "type")}, U),
    ("forward-zero-type", MESSAGE, {**_FORWARD, "message_reference": {**REF, "type": 0}}, U),
    ("forward-bool-type", MESSAGE, {**_FORWARD, "message_reference": {**REF, "type": True}}, U),
    (
        "forward-no-message-id",
        MESSAGE,
        {**_FORWARD, "message_reference": _without(REF, "message_id")},
        U,
    ),
    ("forward-wrong-parent", MESSAGE, {**D, "future": _without(_FORWARD, "id", "channel_id")}, U),
    ("forward-no-message", MESSAGE, {**_FORWARD, "message_snapshots": [{}]}, U),
    ("forward-scalar", MESSAGE, {**_FORWARD, "message_snapshots": [{"message": False}]}, U),
    ("forward-empty", MESSAGE, {**_FORWARD, "message_snapshots": []}, U),
    (
        "forward-ungated-conflict",
        MESSAGE,
        {**D, "message_snapshots": [{"message": {"guild_id": "21"}}]},
        GU,
    ),
    ("pointer-only", MESSAGE, _POINTER, N),
    ("pointer-bad", MESSAGE, _at(_POINTER, ("message_reference", "channel_id"), "07"), U),
    ("channel-mention", MESSAGE, {**D, "mention_channels": [_CHANNEL_MENTION]}, N),
    (
        "channel-mention-overwrite",
        MESSAGE,
        {**D, "mention_channels": [{**_CHANNEL_MENTION, "permission_overwrites": [W]}]},
        U,
    ),
    ("primary-null", MESSAGE, {**D, "author": {**U2, "primary_guild": None}}, N),
    (
        "primary-string",
        MESSAGE,
        {**D, "author": {**U2, "primary_guild": {"identity_guild_id": "21"}}},
        N,
    ),
    (
        "primary-null-id",
        MESSAGE,
        {**D, "author": {**U2, "primary_guild": {"identity_guild_id": None}}},
        N,
    ),
    (
        "primary-int",
        MESSAGE,
        {**D, "author": {**U2, "primary_guild": {"identity_guild_id": 21}}},
        U,
    ),
    (
        "primary-leading-zero",
        MESSAGE,
        {**D, "author": {**U2, "primary_guild": {"identity_guild_id": "021"}}},
        U,
    ),
    ("primary-missing-id", MESSAGE, {**D, "author": {**U2, "primary_guild": {}}}, U),
    ("primary-scalar", MESSAGE, {**D, "author": {**U2, "primary_guild": False}}, U),
    (
        "installation-owner",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "authorizing_integration_owners": {"0": "21", "1": "2"}},
        N,
    ),
    (
        "installation-bad",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "authorizing_integration_owners": {"0": "021", "1": "2"}},
        U,
    ),
    (
        "installation-dm-zero",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "authorizing_integration_owners": {"0": "0"}},
        GN,
    ),
    (
        "entitlement-guild",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "entitlements": [{"id": "20", "type": 8, "guild_id": "21"}]},
        N,
    ),
    ("application-guild", INTEGRATION, _app({"guild_id": "21"}), N),
    ("guild-join-null", GUILD, {**Q, "joined_at": None}, N),
    ("guild-join-time", GUILD, {**Q, "joined_at": Z}, N),
    ("guild-join-bad", GUILD, {**Q, "joined_at": False}, U),
    ("emoji-roles", "GUILD_EMOJIS_UPDATE", {"emojis": [{"id": "20", "roles": ["5"]}]}, N),
    ("emoji-empty", "GUILD_EMOJIS_UPDATE", {"emojis": [{"id": "20", "roles": []}]}, N),
    ("message-mention-roles", MESSAGE, {**D, "mention_roles": ["5"]}, N),
    ("automod-exempt-roles", "AUTO_MODERATION_RULE_UPDATE", {"id": "20", "exempt_roles": ["5"]}, N),
    (
        "automod-exempt-channels",
        "AUTO_MODERATION_RULE_UPDATE",
        {"id": "20", "exempt_channels": ["6"]},
        N,
    ),
    (
        "onboarding-prompts",
        AUDIT,
        _audit(
            167,
            "20",
            _change("prompts", new=[_onboarding({"role_ids": ["4"], "channel_ids": ["6"]})]),
        ),
        N,
    ),
    (
        "onboarding-role-ids",
        AUDIT,
        _audit(
            164, "30", _change("options", new=[{"id": "31", "role_ids": ["4"], "channel_ids": []}])
        ),
        N,
    ),
    (
        "onboarding-channel-ids",
        AUDIT,
        _audit(
            164, "30", _change("options", new=[{"id": "31", "role_ids": [], "channel_ids": ["6"]}])
        ),
        N,
    ),
    ("onboarding-defaults", AUDIT, _audit(167, "20", _change("default_channel_ids", new=["6"])), N),
    ("command-array", COMMAND, _DISPATCH_CASES[COMMAND][0], N),
    (
        "command-bool",
        COMMAND,
        {**_DISPATCH_CASES[COMMAND][0], "permissions": [{**K, "permission": 0}]},
        U,
    ),
    ("audit-command-121", AUDIT, _audit(121, "21", _change("4", new=K)), N),
    ("audit-command-bad-id", AUDIT, _audit(121, "21", _change("4", new={**K, "id": "5"})), U),
    ("audit-command-bad-type", AUDIT, _audit(121, "21", _change("4", new={**K, "type": 4})), U),
    (
        "audit-command-bad-permission",
        AUDIT,
        _audit(121, "21", _change("4", new={**K, "permission": 1})),
        U,
    ),
    ("app-permissions", INTERACTION, {**INTERACTION_PAYLOAD, "app_permissions": "1024"}, N),
    (
        "interaction-channel-summary",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": _CHANNEL_SUMMARY},
        N,
    ),
    (
        "interaction-member-summary",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "member": {**B0, "permissions": "8"}},
        N,
    ),
    (
        "resolved-channel-interaction",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(channels={"6": _CHANNEL_SUMMARY})},
        N,
    ),
    (
        "resolved-member-interaction",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": _resolved(members={"2": _MEMBER_SUMMARY}, users={"2": U2})},
        N,
    ),
    ("resolved-channel-message", MESSAGE, {**D, **_resolved(channels={"6": _CHANNEL_SUMMARY})}, N),
    (
        "resolved-member-message",
        MESSAGE,
        {**D, **_resolved(members={"2": _MEMBER_SUMMARY}, users={"2": U2})},
        N,
    ),
    ("guild-summary", GUILD, {**Q, "permissions": "1024"}, N),
    ("install-request", INTEGRATION, _app({"install_params": {"permissions": "1024"}}), N),
    (
        "oauth-install-request",
        INTEGRATION,
        _app(
            {"integration_types_config": {"0": {"oauth2_install_params": {"permissions": "1024"}}}}
        ),
        N,
    ),
    ("team-members", INTEGRATION, _app({"team": _TEAM}), N),
    (
        "team-permissions-bad",
        INTEGRATION,
        _at(_app({"team": _TEAM}), ("application", "team", "members", 0, "permissions"), [False]),
        U,
    ),
    ("ordinary-channel-summary", CHANNEL, {**C6, "permissions": "0"}, U),
    (
        "summary-plus-change",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "member": {**B, "permissions": "8"}},
        Y,
    ),
    ("thread-owner", THREAD, {**T10, "owner_id": "3"}, N),
    ("group-dm-owner", "CHANNEL_CREATE", {"id": "80", "type": 3, "owner_id": "2"}, GN),
    ("dm-recipients", "CHANNEL_CREATE", {"id": "80", "type": 1, "recipients": [U2]}, GN),
    ("recipient-profile", MESSAGE, {**D, "future": {"recipients": [U3]}}, U),
    ("thread-member-flags", "THREAD_MEMBER_UPDATE", {"id": "10", "user_id": "2", "flags": 16}, N),
    ("guild-member-flags", MEMBER, {**B0, "flags": 16}, N),
    ("user-flags", MESSAGE, {**D, "author": {**U2, "flags": 131072}}, N),
    ("message-flags", MESSAGE, {**D, "flags": 131072}, N),
    ("message-type", MESSAGE, {**D, "type": 19}, N),
    ("attachment", MESSAGE, {**D, "attachments": [{"id": "30", "flags": 16}]}, N),
    ("embed-type-flags", MESSAGE, {**D, "embeds": [{"type": "rich", "flags": 16}]}, N),
    (
        "embed-media",
        MESSAGE,
        {**D, "embeds": [{"image": {"url": "https://example.org/a", "flags": 16}}]},
        N,
    ),
    ("embed-author", MESSAGE, {**D, "embeds": [{"author": {"name": "A"}}]}, N),
    ("embed-provider", MESSAGE, {**D, "embeds": [{"provider": {"name": "A"}}]}, N),
    ("embed-field", MESSAGE, {**D, "embeds": [{"fields": [{"name": "A", "value": "B"}]}]}, N),
    ("embed-identified-user", MESSAGE, {**D, "embeds": [{"author": {"name": "A", **U3}}]}, U),
    ("webhook-author", MESSAGE, {**D, "webhook_id": "31", "author": {"id": "31", "bot": True}}, N),
    (
        "webhook-known-identity",
        MESSAGE,
        {**D, "webhook_id": "2", "author": {"id": "2", "bot": True}},
        N,
    ),
    (
        "webhook-actual-member",
        MESSAGE,
        {**D, "webhook_id": "31", "author": {"id": "31", "bot": True}, "future": {"member": B}},
        Y,
    ),
    (
        "activity",
        PRESENCE,
        {"user": {"id": "3"}, "activities": [{"name": "a", "type": 0, "flags": 16}]},
        N,
    ),
    ("activity-type", PRESENCE, {"user": {"id": "3"}, "activities": [{"type": 0}]}, N),
    ("activity-name", PRESENCE, {"user": {"id": "3"}, "activities": [{"name": "a"}]}, N),
    ("activity-flags", PRESENCE, {"user": {"id": "3"}, "activities": [{"flags": 16}]}, N),
    (
        "activity-party",
        PRESENCE,
        {
            "user": {"id": "3"},
            "activities": [{"name": "a", "type": 0, "flags": 16, "party": {"id": "party-a"}}],
        },
        N,
    ),
    ("message-activity", MESSAGE, {**D, "activity": {"type": 1, "party_id": "party-a"}}, N),
    ("reaction-type", REACTION, {**_REACTION, "type": 1}, N),
    (
        "component",
        MESSAGE,
        {**D, "components": [{"id": 1, "type": 1, "components": [{"id": 2, "type": 2}]}]},
        N,
    ),
    ("component-id", MESSAGE, {**D, "components": [{"id": 1, "type": 2}]}, N),
    ("component-type", MESSAGE, {**D, "components": [{"type": 2}]}, N),
    (
        "component-default",
        MESSAGE,
        {
            **D,
            "components": [
                {"type": 5, "custom_id": "u", "default_values": [{"id": "2", "type": "user"}]}
            ],
        },
        N,
    ),
    (
        "component-media",
        MESSAGE,
        {**D, "components": [{"type": 11, "media": {"url": "https://example.org/a", "flags": 16}}]},
        N,
    ),
    (
        "component-file-name",
        MESSAGE,
        {**D, "components": [{"type": 13, "name": "a", "file": {"url": "attachment://a"}}]},
        N,
    ),
    (
        "poll-answer-count",
        MESSAGE,
        {**D, "poll": {"results": {"answer_counts": [{"id": 1, "count": 1, "me_voted": True}]}}},
        N,
    ),
    (
        "command-data",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": {"id": "33", "type": 1, "name": "x"}},
        N,
    ),
    (
        "command-option",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "data": {
                "id": "33",
                "type": 1,
                "name": "x",
                "options": [{"type": 3, "name": "p", "value": "hello"}],
            },
        },
        N,
    ),
    ("metadata", MESSAGE, {**D, "interaction_metadata": {"id": "24", "type": 2, "user": U2}}, N),
    (
        "legacy-identity",
        MESSAGE,
        {**D, "interaction": {"id": "24", "type": 2, "name": "x", "user": U2}},
        N,
    ),
    (
        "sticker",
        "GUILD_STICKERS_UPDATE",
        {"stickers": [{"id": "20", "type": 2, "guild_id": "1", "name": "s"}]},
        N,
    ),
    (
        "sticker-item",
        MESSAGE,
        {**D, "sticker_items": [{"id": "20", "name": "s", "format_type": 1}]},
        N,
    ),
    ("emoji-name", REACTION, {**_REACTION, "emoji": {"id": None, "name": "⭐"}}, N),
    ("integration-type", INTEGRATION, {"id": "20", "type": "provider-a"}, N),
    (
        "integration-account",
        INTEGRATION,
        {"id": "20", "type": "provider-a", "account": {"id": "provider-a", "name": "a"}},
        N,
    ),
    ("application-flags", INTEGRATION, _app({"name": "a", "flags": 131072}), N),
    ("application-bot", INTEGRATION, _app({"bot": BOT}), N),
    ("automod-type", AUTOMOD, _with_action({"type": 1}), N),
    (
        "forum-tag",
        AUDIT,
        _audit(
            11, "6", _change("available_tags", new=[{"id": "30", "name": "a", "moderated": False}])
        ),
        N,
    ),
    ("role-decoration", "GUILD_ROLE_UPDATE", {"role": {**R4, "name": "client-a", "flags": 1}}, N),
    (
        "category-name",
        CHANNEL,
        {"id": "8", "type": 4, "name": "client-a", "permission_overwrites": []},
        N,
    ),
    ("thread-name", THREAD, {**T10, "name": "client-a"}, N),
    ("audit-changes", AUDIT, _audit(11, "6", _change("type", 0, 0)), N),
    (
        "audit-options",
        AUDIT,
        _audit(14, "6", _change("allow", "1024", "1025"), options=OVERWRITE_OPTIONS),
        N,
    ),
    ("audit-invite-flags", AUDIT, _audit(40, None, _change("flags", new=16)), N),
    ("audit-integration-type", AUDIT, _audit(81, "20", _change("type", new="provider-a")), N),
    ("audit-webhook-type", AUDIT, _audit(51, "20", _change("type", new=1)), N),
    ("audit-sticker-type", AUDIT, _audit(91, "20", _change("type", new=2)), N),
    ("audit-prompt-type", AUDIT, _audit(164, "30", _change("type", new=0)), N),
    ("audit-emoji-roles", AUDIT, _audit(61, "20", _change("roles", new=["4"])), N),
    ("audit-keyword", AUDIT, _audit(141, "20", _change("$add_keyword_filter", new=["x"])), N),
    (
        "audit-assignment-reference",
        AUDIT,
        _audit(25, "2", _change("$add", new=[{"id": "5", "name": "r"}])),
        Y,
    ),
    (
        "audit-overwrite-row",
        AUDIT,
        _audit(11, "6", _change("permission_overwrites", [W], [{**W, "type": "0"}])),
        N,
    ),
    (
        "audit-metadata-archiver",
        AUDIT,
        _audit(
            111,
            "10",
            _change(
                "thread_metadata",
                {"archived": False, "archiver_id": "2"},
                {"archived": False, "archiver_id": "3"},
            ),
        ),
        N,
    ),
]


def _read_at(payload, path):
    for part in path:
        payload = payload[part]
    return payload


def _extend_exemption_cases():
    cases = {case: (name, payload, expected) for case, name, payload, expected in _EXEMPTIONS}
    list_fields = {
        "emoji-roles": ("emojis", 0, "roles"),
        "emoji-empty": ("emojis", 0, "roles"),
        "message-mention-roles": ("mention_roles",),
        "automod-exempt-roles": ("exempt_roles",),
        "automod-exempt-channels": ("exempt_channels",),
        "onboarding-prompts": ("changes", 0, "new_value", 0, "options", 0, "role_ids"),
        "onboarding-role-ids": ("changes", 0, "new_value", 0, "role_ids"),
        "onboarding-channel-ids": ("changes", 0, "new_value", 0, "channel_ids"),
        "onboarding-defaults": ("changes", 0, "new_value"),
        "audit-emoji-roles": ("changes", 0, "new_value"),
        "audit-keyword": ("changes", 0, "new_value"),
    }
    summary_fields = {
        "app-permissions": ("app_permissions",),
        "interaction-channel-summary": ("channel", "permissions"),
        "interaction-member-summary": ("member", "permissions"),
        "resolved-channel-interaction": ("data", "resolved", "channels", "6", "permissions"),
        "resolved-member-interaction": ("data", "resolved", "members", "2", "permissions"),
        "resolved-channel-message": ("resolved", "channels", "6", "permissions"),
        "resolved-member-message": ("resolved", "members", "2", "permissions"),
        "guild-summary": ("permissions",),
        "install-request": ("application", "install_params", "permissions"),
        "oauth-install-request": (
            "application",
            "integration_types_config",
            "0",
            "oauth2_install_params",
            "permissions",
        ),
    }
    container_paths = {
        "pointer-only": ("message_reference",),
        "channel-mention": ("mention_channels", 0),
        "primary-string": ("author", "primary_guild"),
        "primary-null-id": ("author", "primary_guild"),
        "entitlement-guild": ("entitlements", 0),
        "application-guild": ("application",),
        "emoji-roles": ("emojis", 0),
        "onboarding-prompts": ("changes", 0, "new_value", 0, "options", 0),
        "onboarding-role-ids": ("changes", 0, "new_value", 0),
        "onboarding-channel-ids": ("changes", 0, "new_value", 0),
        "command-array": ("permissions", 0),
        "audit-command-121": ("changes", 0, "new_value"),
        "interaction-channel-summary": ("channel",),
        "interaction-member-summary": ("member",),
        "resolved-channel-interaction": ("data", "resolved", "channels", "6"),
        "resolved-member-interaction": ("data", "resolved", "members", "2"),
        "resolved-channel-message": ("resolved", "channels", "6"),
        "resolved-member-message": ("resolved", "members", "2"),
        "install-request": ("application", "install_params"),
        "oauth-install-request": (
            "application",
            "integration_types_config",
            "0",
            "oauth2_install_params",
        ),
        "team-members": ("application", "team", "members", 0),
        "dm-recipients": ("recipients", 0),
        "user-flags": ("author",),
        "attachment": ("attachments", 0),
        "embed-type-flags": ("embeds", 0),
        "embed-media": ("embeds", 0, "image"),
        "embed-author": ("embeds", 0, "author"),
        "embed-provider": ("embeds", 0, "provider"),
        "embed-field": ("embeds", 0, "fields", 0),
        "webhook-author": ("author",),
        "activity": ("activities", 0),
        "activity-party": ("activities", 0, "party"),
        "message-activity": ("activity",),
        "component": ("components", 0),
        "component-default": ("components", 0, "default_values", 0),
        "component-media": ("components", 0, "media"),
        "component-file-name": ("components", 0),
        "poll-answer-count": ("poll", "results", "answer_counts", 0),
        "command-data": ("data",),
        "command-option": ("data", "options", 0),
        "metadata": ("interaction_metadata",),
        "legacy-identity": ("interaction",),
        "sticker": ("stickers", 0),
        "sticker-item": ("sticker_items", 0),
        "emoji-name": ("emoji",),
        "integration-account": ("account",),
        "application-flags": ("application",),
        "application-bot": ("application", "bot"),
        "automod-type": ("action",),
        "forum-tag": ("changes", 0, "new_value", 0),
        "role-decoration": ("role",),
        "audit-changes": ("changes", 0),
        "audit-options": ("options",),
        "audit-assignment-reference": ("changes", 0, "new_value", 0),
        "audit-overwrite-row": ("changes", 0, "new_value", 0),
        "audit-metadata-archiver": ("changes", 0, "new_value"),
    }
    for suffix, fields, bad_value in (
        ("bad-list", list_fields, [False]),
        ("bad-bits", summary_fields, "bad"),
    ):
        for case, path in fields.items():
            name, payload, _ = cases[case]
            yield f"{case}-{suffix}", name, _at(payload, path, bad_value), U, "1"

    for case, (name, payload, expected) in cases.items():
        if expected not in (N, GN, Y):
            continue
        if case.startswith("forward-"):
            continue
        path = (*container_paths.get(case, ()), "future")
        report = BAD if expected == Y else X
        changed = _at(payload, path, {"role": report})
        yield (
            f"{case}-live-role",
            name,
            changed,
            {N: Y, GN: GU, Y: U}[expected],
            None if expected == GN else "1",
        )

    name, payload, _ = cases["installation-owner"]
    yield (
        "installation-owner-inner-conflict",
        name,
        _at(payload, ("authorizing_integration_owners", "0"), {"future": {"guild_id": "21"}}),
        GU,
        "1",
    )

    for case in (
        "forward-history",
        "pointer-only",
        "channel-mention",
        "primary-null",
        "primary-string",
        "primary-null-id",
        "installation-owner",
        "entitlement-guild",
        "application-guild",
    ):
        name, payload, _ = cases[case]
        yield f"{case}-local-conflict", name, {**payload, "future": {"guild_id": "21"}}, GU, "1"

    single_fields = {
        "attachment": (("attachments", 0), {"id"}, ("flags",)),
        "embed-type-flags": (("embeds", 0), set(), ("type", "flags")),
        "activity": (("activities", 0), set(), ("name", "type", "flags")),
        "component": (("components", 0), {"type"}, ("id", "type")),
        "sticker": (("stickers", 0), {"id"}, ("type", "name")),
        "application-flags": (("application",), {"id"}, ("name", "flags")),
        "role-decoration": (("role",), {"id", "permissions"}, ("name", "flags")),
        "integration-account": (("account",), {"id", "name"}, ("id", "name")),
        "channel-mention": (
            ("mention_channels", 0),
            {"id", "guild_id", "type", "name"},
            ("id", "type", "name"),
        ),
        "legacy-identity": (("interaction",), {"id", "type", "user"}, ("id", "type", "name")),
        "metadata": (("interaction_metadata",), {"id", "type", "user"}, ("id", "type")),
        "command-data": (("data",), set(), ("id", "type", "name")),
        "command-option": (("data", "options", 0), {"value"}, ("type", "name")),
        "user-flags": (("author",), {"id", "username", "discriminator", "avatar"}, ("flags",)),
        "thread-member-flags": ((), {"id", "user_id"}, ("flags",)),
        "guild-member-flags": ((), {"user", "roles"}, ("flags",)),
        "message-flags": ((), {"id", "channel_id"}, ("flags",)),
        "message-type": ((), {"id", "channel_id"}, ("type",)),
        "embed-media": (("embeds", 0, "image"), {"url"}, ("flags",)),
        "embed-author": (("embeds", 0, "author"), set(), ("name",)),
        "embed-provider": (("embeds", 0, "provider"), set(), ("name",)),
        "embed-field": (("embeds", 0, "fields", 0), {"value"}, ("name",)),
        "component-media": (("components", 0, "media"), {"url"}, ("flags",)),
        "component-file-name": (("components", 0), {"type", "file"}, ("name",)),
        "guild-summary": ((), {"id", "owner_id"}, ("permissions",)),
        "interaction-channel-summary": (("channel",), {"id", "type"}, ("permissions",)),
        "interaction-member-summary": (("member",), {"user", "roles"}, ("permissions",)),
        "resolved-channel-interaction": (
            ("data", "resolved", "channels", "6"),
            {"id", "type"},
            ("permissions",),
        ),
        "resolved-member-interaction": (
            ("data", "resolved", "members", "2"),
            {"roles"},
            ("permissions",),
        ),
        "resolved-channel-message": (
            ("resolved", "channels", "6"),
            {"id", "type"},
            ("permissions",),
        ),
        "resolved-member-message": (("resolved", "members", "2"), {"roles"}, ("permissions",)),
        "install-request": (("application", "install_params"), set(), ("permissions",)),
        "oauth-install-request": (
            ("application", "integration_types_config", "0", "oauth2_install_params"),
            set(),
            ("permissions",),
        ),
        "thread-owner": ((), {"id", "type", "parent_id", "thread_metadata"}, ("owner_id",)),
        "group-dm-owner": ((), {"id", "type"}, ("owner_id",)),
        "thread-name": ((), {"id", "type", "parent_id", "thread_metadata"}, ("name",)),
        "category-name": ((), {"id", "type", "permission_overwrites"}, ("name",)),
    }
    for case, (path, required, fields) in single_fields.items():
        name, payload, expected = cases[case]
        owner = _read_at(payload, path)
        for field in fields:
            case_id = f"{case}-{field}"
            if case_id not in cases:
                narrowed = {key: value for key, value in owner.items() if key in required | {field}}
                changed = _at(payload, path, narrowed) if path else narrowed
                yield case_id, name, changed, expected, None if expected == GN else "1"
            yield f"{case}-{field}-unbound", MESSAGE, {**D, "future": {field: owner[field]}}, U, "1"


def _new_exemption_cases():
    picker = {"label": "High", "value": "high"}
    emoji = {"id": None, "name": "⭐"}

    def component(component_type, options):
        row = {"custom_id": "choice", "options": options}
        if component_type is not MISSING:
            row["type"] = component_type
        return {**D, "components": [{"type": 1, "components": [row]}]}

    def reports(case, name, payload, path):
        target = payload
        for part in path:
            target = target[part]
        assert isinstance(target, dict), f"{case} needs an established object at {path}"
        for suffix, report, expected in (
            ("live-role", {"role": X}, Y),
            ("bad-role", {"role": BAD}, U),
            ("foreign", {"guild_id": "21"}, GU),
        ):
            yield (
                f"{case}-{suffix}",
                name,
                _at(payload, (*path, "future"), [[report]]),
                expected,
                "1",
            )

    picker_message = component(3, [{**picker, "emoji": emoji}])
    option_path = ("components", 0, "components", 0, "options", 0)
    picker_interaction = {
        **INTERACTION_PAYLOAD,
        "type": 3,
        "channel_id": "6",
        "message": picker_message,
    }
    yield "picker-message", MESSAGE, picker_message, N, "1"
    yield "picker-interaction", INTERACTION, picker_interaction, N, "1"
    yield (
        "picker-custom-emoji",
        MESSAGE,
        _at(
            picker_message, (*option_path, "emoji"), {"id": "30", "name": "wave", "animated": False}
        ),
        N,
        "1",
    )
    yield "picker-option-bad-array", MESSAGE, component(3, {}), U, "1"
    yield (
        "picker-option-bad-emoji",
        MESSAGE,
        component(3, [{**picker, "emoji": {"id": "030", "name": "wave"}}]),
        U,
        "1",
    )
    yield "picker-option-unbound", MESSAGE, {**D, "future": {**picker, "emoji": emoji}}, U, "1"
    yield from reports("picker-message", MESSAGE, picker_message, (*option_path, "emoji"))
    yield from reports(
        "picker-interaction", INTERACTION, picker_interaction, ("message", *option_path, "emoji")
    )

    for kind in (21, 22):
        group = component(kind, [picker])
        yield f"group-{kind}-plain", MESSAGE, group, N, "1"
        yield f"group-{kind}-emoji", MESSAGE, component(kind, [{**picker, "emoji": emoji}]), U, "1"
        yield f"group-{kind}-array", MESSAGE, component(kind, {}), U, "1"
        yield f"group-{kind}-row", MESSAGE, component(kind, [False]), U, "1"
        yield from reports(f"group-{kind}", MESSAGE, group, option_path)
    for kind in (MISSING, 2, 5, 6, 7, 8, 23, 99):
        case = f"picker-untyped-{'missing' if kind is MISSING else kind}"
        yield f"{case}-plain", MESSAGE, component(kind, [picker]), N, "1"
        yield f"{case}-emoji", MESSAGE, component(kind, [{**picker, "emoji": emoji}]), U, "1"
    for label, kind in (("bool", True), ("float", 3.0), ("string", "3"), ("null", None)):
        yield f"picker-invalid-type-{label}", MESSAGE, component(kind, [picker]), U, "1"
    option = {"name": "x", "type": 3, "value": "x", "emoji": emoji}
    yield (
        "picker-command-option-emoji",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": {"options": [option]}},
        U,
        "1",
    )

    for case, key, row in (
        ("guild-emojis", "emojis", {"id": "20", "name": "wave", "roles": []}),
        ("guild-stickers", "stickers", {"id": "20", "name": "s", "type": 2, "guild_id": "1"}),
        ("guild-sounds", "soundboard_sounds", {"sound_id": "20", "name": "s", "emoji_id": None}),
        (
            "guild-stages",
            "stage_instances",
            {"id": "20", "channel_id": "6", "guild_id": "1", "topic": "a"},
        ),
        (
            "guild-scheduled",
            "guild_scheduled_events",
            {"id": "20", "name": "a", "entity_type": 2, "channel_id": "6"},
        ),
    ):
        yield from reports(case, GUILD, {**Q, key: [row]}, (key, 0))

    for case, key, row in (
        ("guild-stage-missing-id", "stage_instances", {"channel_id": "6"}),
        ("guild-stage-missing-channel", "stage_instances", {"id": "20"}),
        ("guild-scheduled-missing-id", "guild_scheduled_events", {"name": "a"}),
    ):
        yield case, GUILD, {**Q, key: [row]}, U, "1"

    for label, id_value, expected in (("reference", "21", N), ("integer", 21, U)):
        yield (
            f"stage-event-{label}",
            "STAGE_INSTANCE_UPDATE",
            {
                "id": "20",
                "channel_id": "6",
                "guild_scheduled_event_id": id_value,
            },
            expected,
            "1",
        )

    for label, activity, expected in (
        ("unicode", {"emoji": {"name": "⭐"}}, N),
        ("null-emoji", {"emoji": None}, N),
        ("custom-id", {"id": "custom", "type": 4, "name": "Custom Status"}, N),
        ("bad-id", {"id": False}, U),
        ("bad-emoji-name", {"emoji": {"name": False}}, U),
        ("emoji-empty", {"emoji": {}}, U),
    ):
        yield f"activity-{label}", PRESENCE, {"user": U2, "activities": [activity]}, expected, "1"
    yield from reports(
        "activity-unicode",
        PRESENCE,
        {"user": U2, "activities": [{"emoji": {"name": "⭐"}}]},
        ("activities", 0, "emoji"),
    )

    voice_effect = {**V, "emoji": {"id": None, "name": "🔥"}}
    yield "voice-effect-emoji", "VOICE_CHANNEL_EFFECT_SEND", voice_effect, N, "1"
    yield "voice-effect-emoji-null", "VOICE_CHANNEL_EFFECT_SEND", {**V, "emoji": None}, N, "1"
    yield from reports("voice-effect-emoji", "VOICE_CHANNEL_EFFECT_SEND", voice_effect, ("emoji",))

    welcome = {"channel_id": "6", "description": "Start", "emoji_id": None, "emoji_name": "⭐"}
    welcome_screen = {**Q, "welcome_screen": {"welcome_channels": [welcome]}}
    welcome_path = ("welcome_screen", "welcome_channels", 0)
    yield "guild-welcome-screen", GUILD, welcome_screen, N, "1"
    yield (
        "guild-welcome-screen-bad-channel",
        GUILD,
        _at(welcome_screen, (*welcome_path, "channel_id"), "06"),
        U,
        "1",
    )
    yield "guild-welcome-channel-empty", GUILD, _at(welcome_screen, welcome_path, {}), U, "1"
    yield from reports("guild-welcome-screen", GUILD, welcome_screen, welcome_path)
    yield from reports("guild-welcome-object", GUILD, welcome_screen, ("welcome_screen",))

    invite = {
        "channel_id": "6",
        "code": "x",
        "target_application": {"id": "20", "name": "app", "flags": 0},
    }
    yield "invite-target-application", "INVITE_CREATE", invite, N, "1"
    yield (
        "invite-target-application-bad-id",
        "INVITE_CREATE",
        _at(invite, ("target_application", "id"), "020"),
        U,
        "1",
    )
    yield from reports(
        "invite-target-application", "INVITE_CREATE", invite, ("target_application",)
    )

    purchase = {
        **D,
        "purchase_notification": {
            "type": 0,
            "guild_product_purchase": {"listing_id": "21", "product_name": "x"},
        },
    }
    product_path = ("purchase_notification", "guild_product_purchase")
    yield "purchase-notification", MESSAGE, purchase, N, "1"
    yield "purchase-notification-null-product", MESSAGE, _at(purchase, product_path, None), N, "1"
    yield (
        "purchase-notification-bad-type",
        MESSAGE,
        _at(purchase, ("purchase_notification", "type"), False),
        U,
        "1",
    )
    yield (
        "purchase-notification-bad-listing",
        MESSAGE,
        _at(purchase, (*product_path, "listing_id"), "021"),
        U,
        "1",
    )
    yield (
        "purchase-notification-bad-name",
        MESSAGE,
        _at(purchase, (*product_path, "product_name"), False),
        U,
        "1",
    )
    yield from reports("purchase-notification", MESSAGE, purchase, ("purchase_notification",))
    yield from reports("purchase-product", MESSAGE, purchase, product_path)

    for label, path, metadata in (
        ("direct", ("interaction_metadata",), {"id": "24", "type": 2, "user": U2}),
        (
            "triggering",
            ("interaction_metadata", "triggering_interaction_metadata"),
            {**_MODAL, "triggering_interaction_metadata": {"id": "25", "type": 2, "user": U2}},
        ),
    ):
        message = {**D, "interaction_metadata": metadata}
        owners_path = (*path, "authorizing_integration_owners")
        yield (
            f"metadata-installation-owner-{label}",
            MESSAGE,
            _at(message, owners_path, {"0": "21"}),
            N,
            "1",
        )
        yield (
            f"metadata-installation-owner-bad-{label}",
            MESSAGE,
            _at(message, owners_path, {"0": "021"}),
            U,
            "1",
        )
        yield (
            f"metadata-installation-owner-key-{label}",
            MESSAGE,
            _at(message, owners_path, {"2": "21"}),
            U,
            "1",
        )
        yield (
            f"metadata-installation-owner-conflict-{label}",
            MESSAGE,
            _at(message, owners_path, {"0": {"future": {"guild_id": "21"}}}),
            GU,
            "1",
        )
        yield from reports(
            f"metadata-installation-owner-{label}",
            MESSAGE,
            _at(message, owners_path, {"0": "21"}),
            path,
        )

    for label, poll, path in (
        ("question", {"question": {"emoji": None}}, ("poll", "question", "emoji")),
        (
            "answer",
            {"answers": [{"poll_media": {"emoji": None}}]},
            ("poll", "answers", 0, "poll_media", "emoji"),
        ),
    ):
        payload = {**D, "poll": poll}
        yield f"poll-{label}-null-emoji", MESSAGE, payload, N, "1"
        yield from reports(f"poll-{label}-emoji", MESSAGE, _at(payload, path, emoji), path)

    entitlement = {**INTERACTION_PAYLOAD, "entitlements": [{"id": "21", "user_id": None}]}
    yield "interaction-entitlement-null-user", INTERACTION, entitlement, N, "1"
    yield (
        "interaction-entitlement-bad-user",
        INTERACTION,
        _at(entitlement, ("entitlements", 0, "user_id"), "02"),
        U,
        "1",
    )
    yield "application-owner-matching", "INTEGRATION_CREATE", _app({"owner": BOT}), N, "1"
    yield "application-owner-contradiction", "INTEGRATION_CREATE", _app({"owner": U3}), U, "1"
    yield from reports(
        "application-owner", "INTEGRATION_CREATE", _app({"owner": BOT}), ("application", "owner")
    )

    footer = {**D, "embeds": [{"footer": {"text": "x"}}]}
    yield "embed-footer", MESSAGE, footer, N, "1"
    yield "embed-footer-flags", MESSAGE, _at(footer, ("embeds", 0, "footer", "flags"), 0), U, "1"
    yield from reports("embed-footer", MESSAGE, footer, ("embeds", 0, "footer"))


def _onboarding_option_cases():
    creation = {"channel_ids": ["6"], "role_ids": ["4"], "title": "x", "description": None}
    emoji = {"id": None, "name": "⭐"}
    stored = {"id": "31", "emoji": emoji}
    for side in ("old", "new"):

        def direct(option, action=164, *, side=side):
            return _audit(action, "30", _change("options", **{side: [option]}))

        def nested(option, action=167, *, side=side):
            prompt = {"id": "30", "type": 0, "options": [option]}
            return _audit(action, "20", _change("prompts", **{side: [prompt]}))

        yield f"onboarding-direct-no-id-{side}", AUDIT, direct(creation), U, "1"
        yield f"onboarding-nested-no-id-{side}", AUDIT, nested(creation), N, "1"
        for action in (163, 165):
            yield (
                f"onboarding-direct-no-id-{action}-{side}",
                AUDIT,
                direct(creation, action),
                U,
                "1",
            )
        yield f"onboarding-nested-no-id-166-{side}", AUDIT, nested(creation, 166), N, "1"
        yield (
            f"onboarding-nested-empty-lists-{side}",
            AUDIT,
            nested({**creation, "channel_ids": [], "role_ids": []}),
            N,
            "1",
        )
        for key, bad in (
            ("channel_ids", [False]),
            ("role_ids", [False]),
            ("title", False),
            ("description", False),
        ):
            yield (
                f"onboarding-nested-missing-{key}-{side}",
                AUDIT,
                nested(_without(creation, key)),
                U,
                "1",
            )
            yield (
                f"onboarding-nested-bad-{key}-{side}",
                AUDIT,
                nested({**creation, key: bad}),
                U,
                "1",
            )
        for label, value in (("null", None), ("empty", {}), ("full", emoji)):
            yield (
                f"onboarding-nested-forbidden-emoji-{label}-{side}",
                AUDIT,
                nested({**creation, "emoji": value}),
                U,
                "1",
            )
        yield (
            f"onboarding-nested-creation-emoji-{side}",
            AUDIT,
            nested({**creation, "emoji_id": "32", "emoji_name": "x", "emoji_animated": False}),
            N,
            "1",
        )
        for key, bad in (
            ("emoji_id", "032"),
            ("emoji_name", False),
            ("emoji_animated", 1),
            ("id", "031"),
        ):
            yield (
                f"onboarding-nested-bad-{key}-{side}",
                AUDIT,
                nested({**creation, key: bad}),
                U,
                "1",
            )
            yield (
                f"onboarding-nested-bad-{key}-null-{side}",
                AUDIT,
                nested({**creation, key: None}),
                U,
                "1",
            )
        yield f"onboarding-stored-direct-{side}", AUDIT, direct(stored), N, "1"
        yield f"onboarding-stored-nested-{side}", AUDIT, nested(stored), N, "1"
        yield f"onboarding-option-emoji-{side}", AUDIT, direct(stored), N, "1"
        yield f"onboarding-prompt-emoji-{side}", AUDIT, nested(stored), N, "1"
        for case, route in (("option", direct), ("prompt", nested)):
            for label, report, expected in (
                ("live-role", {"role": X}, Y),
                ("bad-role", {"role": BAD}, U),
                ("foreign", {"guild_id": "21"}, GU),
            ):
                payload = route({**stored, "emoji": {**emoji, "future": [[report]]}})
                yield f"onboarding-{case}-emoji-{side}-{label}", AUDIT, payload, expected, "1"
    yield "onboarding-create-option", AUDIT, nested(creation), N, "1"
    yield "onboarding-create-option-bad-id", AUDIT, nested({**creation, "id": "031"}), U, "1"


@pytest.mark.parametrize(
    ("name", "payload", "expected", "guild"),
    _cases(
        [
            (case, name, payload, expected, None if expected == GN else "1")
            for case, name, payload, expected in _EXEMPTIONS
        ]
        + list(_extend_exemption_cases())
        + list(_new_exemption_cases())
        + list(_onboarding_option_cases())
    ),
)
def test_exemptions_are_narrow(name, payload, expected, guild):
    _assert_effect(name, payload, expected, guild=guild)


_CUSTOM_STATUS = {
    "user": U2,
    "activities": [{"id": "custom", "type": 4, "name": "Custom Status", "emoji": {"name": "⭐"}}],
}


_ORDINARY = [
    ("presence-custom-status", PRESENCE, _CUSTOM_STATUS),
    ("guild-custom-status", GUILD, {**Q, "presences": [_CUSTOM_STATUS]}),
    ("chunk-custom-status", "GUILD_MEMBERS_CHUNK", {**CHUNK, "presences": [_CUSTOM_STATUS]}),
    (
        "plain-message",
        MESSAGE,
        {
            **D,
            "type": 0,
            "flags": 0,
            "author": {**U2, "primary_guild": None, "flags": 64},
            "member": {"roles": ["4"], "joined_at": Z, "flags": 0},
            "attachments": [{"id": "30", "flags": 16}],
            "embeds": [{"type": "rich", "author": {"name": "A"}}],
        },
    ),
    (
        "reply",
        MESSAGE,
        {
            **D,
            "type": 19,
            "message_reference": {"message_id": "22", "channel_id": "6", "guild_id": "1"},
            "referenced_message": {**M, "author": BOT, "member": {"roles": ["4"]}},
        },
    ),
    (
        "slash-command",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "channel_id": "6",
            "app_permissions": "1024",
            "member": {**B0, "permissions": "8"},
            "data": {
                "id": "33",
                "name": "x",
                "type": 1,
                "options": [{"type": 3, "name": "p", "value": "hello"}],
                **_resolved(
                    users={"2": U2},
                    members={"2": _MEMBER_SUMMARY},
                    channels={"6": {**_CHANNEL_SUMMARY, "name": "item-a", "flags": 0}},
                ),
            },
        },
    ),
    ("reaction", REACTION, {**_REACTION, "type": 0, "member": {**B0, "user": U2}}),
    ("typing", "TYPING_START", {**V, "member": {**B0, "user": U2}}),
    ("presence-human", PRESENCE, {"user": {"id": "2"}}),
    ("presence-bot", PRESENCE, {"user": {"id": "3"}}),
    ("voice-join", VOICE, {**V, "member": {**B0, "user": U2, "joined_at": Z}}),
    (
        "active-thread",
        "THREAD_CREATE",
        {
            **T10,
            "id": "14",
            "owner_id": "2",
            "flags": 0,
            "member": {"flags": 0, "join_timestamp": Z},
            "message": {**D, "channel_id": "14", "author": U2, "member": {"roles": ["4"]}},
        },
    ),
    ("presence-complete-bot", PRESENCE, {"user": U3}),
]


def _with_primary_guild(value, primary):
    if isinstance(value, dict):
        result = {key: _with_primary_guild(child, primary) for key, child in value.items()}
        if {"username", "discriminator", "avatar"} <= result.keys():
            result["primary_guild"] = primary
        return result
    if isinstance(value, list):
        return [_with_primary_guild(child, primary) for child in value]
    return value


@pytest.mark.parametrize(
    ("name", "payload"),
    _cases(
        _ORDINARY
        + [
            (f"{case}-primary-{suffix}", name, _with_primary_guild(payload, primary))
            for case, name, payload in _ORDINARY
            for suffix, primary in [
                ("null", None),
                ("foreign", {"identity_guild_id": "21"}),
                ("null-id", {"identity_guild_id": None}),
            ]
            if _with_primary_guild(payload, primary) != payload or case == "plain-message"
        ]
    ),
)
def test_eight_ordinary_traffic_families(name, payload):
    _assert_effect(name, payload, N)


_EMPTY_ROLES_PROJECTION = {
    1: CertifiedProjection(
        "1",
        "2",
        "3",
        _projection().roles,
        {"2": (False, ()), "3": (True, ("4",))},
        _projection().channels,
        _projection().categories,
    )
}
_GUILD_RESOURCE_ROWS = {
    "emojis": [{"id": "20", "name": "wave", "roles": []}],
    "stickers": [{"id": "20", "name": "s", "type": 2, "guild_id": "1"}],
    "soundboard_sounds": [{"sound_id": "20", "name": "s", "emoji_id": None}],
    "stage_instances": [{"id": "20", "channel_id": "6", "guild_id": "1", "topic": "a"}],
    "guild_scheduled_events": [{"id": "20", "name": "a", "entity_type": 2, "channel_id": "6"}],
}
_GUILD_INVENTORY = {**Q, "name": "renamed", "roles": RS}


_MEMBER_CASES = [
    *[
        (f"guild-{label}", GUILD, {**_GUILD_INVENTORY, key: _GUILD_RESOURCE_ROWS[key]}, N)
        for label, key in (
            ("emojis", "emojis"),
            ("stickers", "stickers"),
            ("sounds", "soundboard_sounds"),
            ("stages", "stage_instances"),
            ("scheduled", "guild_scheduled_events"),
        )
    ],
    ("guild-resources-together", GUILD, {**_GUILD_INVENTORY, **_GUILD_RESOURCE_ROWS}, N),
    (
        "guild-resources-role-change",
        GUILD,
        {**_GUILD_INVENTORY, **_GUILD_RESOURCE_ROWS, "roles": [RS[0], X, RS[2]]},
        Y,
    ),
    (
        "guild-resource-bad-roles",
        GUILD,
        _at({**_GUILD_INVENTORY, **_GUILD_RESOURCE_ROWS}, ("emojis", 0, "roles"), [False]),
        U,
    ),
    (
        "guild-resource-bot-conflict",
        GUILD,
        _at({**_GUILD_INVENTORY, **_GUILD_RESOURCE_ROWS}, ("soundboard_sounds", 0, "user"), U3),
        U,
    ),
    (
        "guild-resource-foreign",
        GUILD,
        _at({**_GUILD_INVENTORY, **_GUILD_RESOURCE_ROWS}, ("stickers", 0, "guild_id"), "21"),
        GU,
    ),
    ("presence-bot-id", PRESENCE, {"user": {"id": "3"}}, N),
    ("presence-bot-name", PRESENCE, {"user": {"id": "3", "username": "bot"}}, N),
    ("presence-complete-omission", PRESENCE, {"user": U3}, N),
    ("presence-explicit-true", PRESENCE, {"user": BOT}, N),
    ("presence-explicit-false", PRESENCE, {"user": {**U3, "bot": False}}, U),
    ("presence-explicit-number", PRESENCE, {"user": {**U3, "bot": 1}}, U),
    ("presence-unknown-user", PRESENCE, {"user": {"id": "99"}}, N),
    ("guild-presence", GUILD, {**Q, "presences": [{"user": {"id": "3", "bot": False}}]}, U),
    (
        "chunk-presence",
        "GUILD_MEMBERS_CHUNK",
        {**CHUNK, "presences": [{"user": {"id": "3", "bot": False}}]},
        U,
    ),
    ("guild-voice-member", GUILD, {**Q, "voice_states": [{**V, "member": B}]}, Y),
    (
        "outer-bot-matching",
        MESSAGE,
        {**D, "author": {"id": "3", "bot": True}, "member": {"user": {"id": "3"}, "roles": ["4"]}},
        N,
    ),
    (
        "outer-bot-changed",
        MESSAGE,
        {**D, "author": {"id": "2", "bot": True}, "member": {"user": {"id": "2"}, "roles": ["4"]}},
        Y,
    ),
    (
        "outer-bot-conflict",
        MESSAGE,
        {
            **D,
            "author": {"id": "2", "bot": True},
            "member": {"user": {"id": "2", "bot": False}, "roles": ["4"]},
        },
        U,
    ),
    ("complete-member-omission", MEMBER, {**B0, "user": U3}, Y),
    ("partial-member-omission", MEMBER, {**B0, "user": {"id": "3"}}, N),
    ("roles-everyone", MEMBER, {**B0, "roles": ["1", "4"]}, N),
    ("roles-changed", MEMBER, B, Y),
    ("roles-duplicate", MEMBER, {**B0, "roles": ["4", "4"]}, U),
    ("roles-unknown", MEMBER, {**B0, "roles": ["99"]}, U),
    ("flags-16", MEMBER, {"user": {"id": "2"}, "roles": ["4"], "flags": 16}, N),
    ("member-metadata-only", MEMBER, {**B0, "flags": 16, "joined_at": None}, N),
    ("member-empty-changed", MEMBER, {**B0, "roles": [], "flags": 16, "joined_at": None}, Y),
    ("member-empty-equal", MEMBER, {**B0, "roles": [], "flags": 16, "joined_at": None}, N),
    (
        "member-add-empty",
        "GUILD_MEMBER_ADD",
        {"user": {"id": "14"}, "roles": [], "flags": 16, "joined_at": None},
        Y,
    ),
    ("member-remove-empty", "GUILD_MEMBER_REMOVE", {"user": {"id": "2"}}, Y),
    ("member-missing-roles", MEMBER, {"user": {"id": "2"}, "flags": 16, "joined_at": None}, U),
    (
        "voice-member-equal",
        VOICE,
        {**V, "member": {"roles": [], "flags": 16, "joined_at": None}},
        N,
    ),
    ("inventory-equal", GUILD, {**Q, "roles": RS}, N),
    ("inventory-remove", GUILD, {**Q, "roles": RS[:-1]}, Y),
    ("inventory-add", GUILD, {**Q, "roles": [*RS, {"id": "14", "permissions": "0"}]}, Y),
    ("inventory-change", GUILD, {**Q, "roles": [RS[0], X, RS[2]]}, Y),
    ("inventory-duplicate", GUILD, {**Q, "roles": [*RS, R4]}, U),
    ("unavailable", GUILD, {**Q, "unavailable": True}, U),
    ("chunk-changed", "GUILD_MEMBERS_CHUNK", {**CHUNK, "members": [B]}, U),
    ("chunk-bounds", "GUILD_MEMBERS_CHUNK", {**CHUNK, "chunk_index": 1}, U),
    ("chunk-duplicate", "GUILD_MEMBERS_CHUNK", {**CHUNK, "members": [B0, B0]}, U),
    ("chunk-overlap", "GUILD_MEMBERS_CHUNK", {**CHUNK, "not_found": ["2"]}, U),
    ("chunk-unrelated-missing", "GUILD_MEMBERS_CHUNK", {**CHUNK, "not_found": ["99"]}, N),
    ("no-projection-member", MEMBER, B0, U),
    ("no-projection-role", "GUILD_ROLE_UPDATE", {"role": R4}, U),
    ("no-projection-room", CHANNEL, C6, U),
    ("no-projection-thread", THREAD, T10, U),
    ("full-flags-GUILD_MEMBER_ADD", "GUILD_MEMBER_ADD", _MEMBER, Y),
    ("full-flags-GUILD_MEMBER_UPDATE", MEMBER, _MEMBER, N),
    ("full-flags-GUILD_MEMBERS_CHUNK", "GUILD_MEMBERS_CHUNK", {**CHUNK, "members": [_MEMBER]}, N),
    ("full-flags-GUILD_UPDATE", GUILD, {**Q, "members": [_MEMBER]}, N),
    ("full-guild-roster-control", GUILD, {**Q, "members": [B0]}, N),
]
_MEMBER_CASES.extend(
    (f"flags-{value!r}", MEMBER, {**B0, "flags": value}, expected)
    for value, expected in [
        (0, N),
        (2, N),
        (512, N),
        (1024, N),
        (1775, N),
        (1048576, N),
        (True, U),
        (-1, U),
        (None, U),
        ("16", U),
    ]
)
for _field, _prefix in [("joined_at", "join"), ("communication_disabled_until", "timeout")]:
    for _suffix, _value, _expected in [
        ("null", None, N),
        ("valid", Z, N),
        ("naive", "2026-05-01T00:00:00", U),
        ("bad", False, U),
    ]:
        _MEMBER_CASES.append((f"{_prefix}-{_suffix}", MEMBER, {**B0, _field: _value}, _expected))

_PARTIAL_MEMBER_OWNERS = {
    "message": (MESSAGE, {**D, "author": {"id": "2"}, "member": {"roles": ["4"]}}, ("member",)),
    "mention": (
        MESSAGE,
        {**D, "mentions": [{"id": "2", "member": {"roles": ["4"]}}]},
        ("mentions", 0, "member"),
    ),
    "interaction": (INTERACTION, {**INTERACTION_PAYLOAD, "member": _MEMBER}, ("member",)),
    "resolved": (
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "data": _resolved(users={"2": {"id": "2"}}, members={"2": {"roles": ["4"]}}),
        },
        ("data", "resolved", "members", "2"),
    ),
    "reaction": (REACTION, {**_REACTION, "member": _MEMBER}, ("member",)),
    "typing": ("TYPING_START", {**V, "member": _MEMBER}, ("member",)),
    "voice": (VOICE, {**V, "member": _MEMBER}, ("member",)),
    "added-thread-member": (
        ADDED,
        {"id": "10", "member_count": 1, "added_members": [{**J, "member": _MEMBER}]},
        ("added_members", 0, "member"),
    ),
}
for _owner, (_name, _payload, _path) in _PARTIAL_MEMBER_OWNERS.items():
    _MEMBER_CASES.append((f"partial-flags-{_owner}", _name, _payload, N))
    _MEMBER_CASES.append(
        (f"partial-flags-{_owner}-16", _name, _at(_payload, (*_path, "flags"), 16), N)
    )
    _MEMBER_CASES.append(
        (f"partial-flags-{_owner}-True", _name, _at(_payload, (*_path, "flags"), True), U)
    )
    _MEMBER_CASES.append(
        (f"partial-member-{_owner}-guild", _name, _at(_payload, (*_path, "guild_id"), "21"), GU)
    )


@pytest.mark.parametrize(
    ("name", "payload", "expected", "projections"),
    _cases(
        [
            (
                case,
                name,
                payload,
                expected,
                {}
                if case.startswith("no-projection-")
                else _EMPTY_ROLES_PROJECTION
                if case in {"member-empty-equal", "member-remove-empty", "voice-member-equal"}
                else None,
            )
            for case, name, payload, expected in _MEMBER_CASES
        ]
    ),
)
def test_member_profile_and_inventory_comparisons(name, payload, expected, projections):
    _assert_effect(name, payload, expected, projections=projections)


_CHANNEL_CASES = [
    ("room-equal", CHANNEL, C6, N),
    ("kind-change", CHANNEL, {**C6, "type": 5}, Y),
    ("client-change", CHANNEL, {**C6, "name": "CLIENT-A"}, Y),
    ("category-change", CHANNEL, {**C6, "parent_id": None}, Y),
    ("plain-rename", CHANNEL, {**C6, "name": "item-b"}, N),
    ("flag-2", CHANNEL, {**C6, "flags": 2}, N),
    ("flag-16", CHANNEL, {**C6, "flags": 16}, N),
    ("flag-32768", CHANNEL, {**C6, "flags": 32768}, N),
    ("masked", CHANNEL, {**C6, "flags": 131072}, U),
    ("flag-bool", CHANNEL, {**C6, "flags": True}, U),
    ("type-unsupported", CHANNEL, {**C6, "type": 6}, U),
    ("category-id", CHANNEL, {**C6, "category_id": "8"}, U),
    ("category-object", CHANNEL, {**C6, "category": {}}, U),
    ("room-thread-state", CHANNEL, {**C6, "thread_metadata": {"archived": False}}, U),
    ("overwrite-target", CHANNEL, {**C6, "permission_overwrites": [{**W, "id": "5"}]}, Y),
    ("overwrite-allow", CHANNEL, {**C6, "permission_overwrites": [{**W, "allow": "0"}]}, Y),
    ("overwrite-deny", CHANNEL, {**C6, "permission_overwrites": [{**W, "deny": "65536"}]}, Y),
    ("overwrite-mask", CHANNEL, {**C6, "permission_overwrites": [{**W, "allow": "1025"}]}, N),
    (
        "overwrite-zero",
        CHANNEL,
        {**C6, "permission_overwrites": [W, {"id": "5", "type": 0, "allow": "1", "deny": "2"}]},
        N,
    ),
    ("overwrite-duplicate", CHANNEL, {**C6, "permission_overwrites": [W, W]}, U),
    ("overwrite-type", CHANNEL, {**C6, "permission_overwrites": [{**W, "type": 2}]}, U),
    ("overwrite-string", CHANNEL, {**C6, "permission_overwrites": [{**W, "type": "0"}]}, U),
    ("overwrite-unknown-role", CHANNEL, {**C6, "permission_overwrites": [{**W, "id": "99"}]}, U),
    ("overwrite-bad-bits", CHANNEL, {**C6, "permission_overwrites": [{**W, "allow": "bad"}]}, U),
    (
        "category-no-parent",
        CHANNEL,
        {"id": "8", "type": 4, "name": "group", "permission_overwrites": []},
        N,
    ),
    (
        "category-overwrites",
        CHANNEL,
        {"id": "8", "type": 4, "name": "group", "permission_overwrites": [W]},
        Y,
    ),
    ("partial-known", INTERACTION, {**INTERACTION_PAYLOAD, "channel": {"id": "6", "type": 0}}, N),
    (
        "partial-unknown",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "80", "type": 0}},
        U,
    ),
    (
        "partial-bad-parent",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "6", "type": 0, "parent_id": "7"}},
        U,
    ),
    (
        "partial-thread-state",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "channel": {"id": "6", "type": 0, "thread_metadata": {"archived": False}},
        },
        U,
    ),
    ("full-no-parent", CHANNEL, _without(C6, "parent_id"), U),
    (
        "dm-interaction",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "80", "type": 1}},
        GN,
    ),
    (
        "dm-parent",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "80", "type": 1, "parent_id": "8"}},
        GU,
    ),
    (
        "dm-overwrites",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "80", "type": 1, "permission_overwrites": []}},
        GU,
    ),
    (
        "dm-metadata",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "channel": {"id": "80", "type": 1, "thread_metadata": {"archived": False}},
        },
        GU,
    ),
    ("guildless-ordinary", CHANNEL, {"id": "80", "type": 0}, GU),
]


@pytest.mark.parametrize(("name", "payload", "expected"), _cases(_CHANNEL_CASES))
def test_channel_comparison_and_permission_normalization(name, payload, expected):
    _assert_effect(name, payload, expected, guild=None if expected in (GU, GN) else "1")


_NEW_THREAD = {**T10, "id": "14"}
_SINGULAR = {**_NEW_THREAD, "member": {"flags": 0, "join_timestamp": Z}}
_ADDED_PRESENCE = {"id": "10", "user_id": "3", "presence": {"user": {"id": "3", "bot": False}}}
_THREAD_CASES = [
    ("thread-active", THREAD, T10, N),
    ("thread-archive", THREAD, H, Y),
    ("private-archive", THREAD, {**H, "id": "12", "type": 12, "parent_id": "7"}, N),
    ("new-10", "THREAD_CREATE", {**_NEW_THREAD, "type": 10, "parent_id": "9"}, N),
    ("new-11", "THREAD_CREATE", _NEW_THREAD, N),
    ("new-12", "THREAD_CREATE", {**_NEW_THREAD, "type": 12, "parent_id": "7"}, N),
    ("wrong-parent-10", "THREAD_CREATE", {**_NEW_THREAD, "type": 10, "parent_id": "6"}, U),
    ("wrong-parent-12", "THREAD_CREATE", {**_NEW_THREAD, "type": 12, "parent_id": "9"}, U),
    ("room-collision", "THREAD_CREATE", {**_NEW_THREAD, "id": "6"}, U),
    ("unknown-archive", THREAD, {**H, "id": "14"}, U),
    ("parent-conflict", THREAD, {**T10, "parent_id": "7"}, U),
    ("archive-conflict", THREAD, {**T10, "archived": True}, U),
    ("thread-overwrite", THREAD, {**T10, "permission_overwrites": []}, U),
    (
        "partial-archive",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "channel": {"id": "10", "type": 11, "thread_metadata": {"archived": True}},
        },
        Y,
    ),
    (
        "partial-parent",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "10", "type": 11, "parent_id": "6"}},
        N,
    ),
    (
        "partial-conflict",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "10", "type": 11, "parent_id": "7"}},
        U,
    ),
    ("singular-defaults", "THREAD_CREATE", _SINGULAR, N),
    ("singular-thread-conflict", "THREAD_CREATE", _at(_SINGULAR, ("member", "id"), "10"), U),
    ("singular-user-conflict", "THREAD_CREATE", _at(_SINGULAR, ("member", "user_id"), "2"), U),
    ("singular-no-time", "THREAD_CREATE", {**_SINGULAR, "member": {"flags": 0}}, U),
    ("singular-no-bot", "THREAD_CREATE", _SINGULAR, U),
    ("added-changed", ADDED, {"id": "10", "member_count": 1, "added_members": [J]}, Y),
    (
        "added-equal",
        ADDED,
        {"id": "10", "member_count": 1, "added_members": [{**J, "member": B0}]},
        N,
    ),
    (
        "added-presence",
        ADDED,
        {"id": "10", "member_count": 1, "added_members": [_ADDED_PRESENCE]},
        U,
    ),
    (
        "added-null-presence",
        ADDED,
        {"id": "10", "member_count": 1, "added_members": [{**_ADDED_PRESENCE, "presence": None}]},
        N,
    ),
    (
        "added-true-presence",
        ADDED,
        {
            "id": "10",
            "member_count": 1,
            "added_members": [{**_ADDED_PRESENCE, "presence": {"user": {"id": "3", "bot": True}}}],
        },
        N,
    ),
    (
        "added-wrong-presence",
        ADDED,
        {
            "id": "10",
            "member_count": 1,
            "added_members": [{**_ADDED_PRESENCE, "presence": {"user": {"id": "2"}}}],
        },
        U,
    ),
    ("sync-empty", SYNC, {"threads": [], "members": [], "channel_ids": []}, N),
    ("sync-6", SYNC, {"threads": [], "members": [], "channel_ids": ["6"]}, Y),
    ("sync-7", SYNC, {"threads": [], "members": [], "channel_ids": ["7"]}, N),
    ("sync-all", SYNC, {"threads": [], "members": []}, Y),
    (
        "sync-duplicate-parent",
        SYNC,
        {"threads": [T10], "members": [], "channel_ids": ["6", "6"]},
        U,
    ),
    ("sync-duplicate-thread", SYNC, {"threads": [T10, T10], "members": []}, U),
    ("sync-absent-thread", SYNC, {"threads": [T10], "members": [{"id": "14", "user_id": "2"}]}, U),
    ("sync-outside", SYNC, {"threads": [T10], "members": [], "channel_ids": ["7"]}, U),
    ("delete-valid", "THREAD_DELETE", {"id": "14", "type": 11, "parent_id": "6"}, Y),
    ("delete-bad-parent", "THREAD_DELETE", {"id": "14", "type": 11, "parent_id": "8"}, U),
]
for _field in ("id", "user_id"):
    _THREAD_CASES.append(
        (
            f"added-missing-{'id' if _field == 'id' else 'user'}",
            ADDED,
            {"id": "10", "member_count": 1, "added_members": [_without(J, _field)]},
            U,
        )
    )
    _THREAD_CASES.append(
        (
            f"sync-missing-{'id' if _field == 'id' else 'user'}",
            SYNC,
            {"threads": [T10], "members": [_without(J, _field)]},
            U,
        )
    )


def _projection_without_bot():
    row = _projection()
    return CertifiedProjection(
        row.guild_id,
        row.owner_id,
        row.bot_user_id,
        row.roles,
        {"2": row.members["2"]},
        row.channels,
        row.categories,
    )


@pytest.mark.parametrize(
    ("name", "payload", "expected", "projections"),
    _cases(
        [
            (
                case,
                name,
                payload,
                expected,
                {1: _projection_without_bot()} if case == "singular-no-bot" else None,
            )
            for case, name, payload, expected in _THREAD_CASES
        ]
    ),
)
def test_thread_effects_respect_active_state_and_list_scope(name, payload, expected, projections):
    _assert_effect(name, payload, expected, projections=projections)


def _two_sided(case, action, target, key, old, new, expected):
    return [
        (case, _audit(action, target, _change(key, old, new)), expected),
        (f"{case}-reverse", _audit(action, target, _change(key, new, old)), expected),
    ]


_AUTHORITY_CASES = []
for _case, _action, _target, _key, _old, _new, _expected in [
    ("guild-name", 1, "1", "name", "a", "b", N),
    ("owner", 1, "1", "owner_id", "2", "3", Y),
    ("guild-roles", 1, "1", "roles", RS, RS[:-1], Y),
    ("channel-type", 11, "6", "type", 0, 5, Y),
    ("channel-type-equal", 11, "6", "type", 0, 0, N),
    ("channel-type-bad", 11, "6", "type", 0, 99, U),
    ("topic", 11, "6", "topic", "a", "b", N),
    ("client", 11, "6", "name", "item", "client-a", Y),
    ("client-both-different", 11, "6", "name", "client-a", "client-b", Y),
    ("rename", 11, "6", "name", "item", "room", N),
    ("category-rename", 11, "8", "name", "item", "client", N),
    ("parent", 11, "6", "parent_id", "8", None, Y),
    ("parent-equal", 11, "6", "parent_id", "8", "8", N),
    ("parent-not-category", 11, "6", "parent_id", "8", "7", U),
    ("overwrite-array", 11, "6", "permission_overwrites", [W], [], Y),
    ("overwrite-irrelevant", 11, "6", "permission_overwrites", [W], [{**W, "allow": "1025"}], N),
    ("overwrite-role-string", 11, "6", "permission_overwrites", [W], [{**W, "type": "0"}], N),
    (
        "overwrite-member-string",
        11,
        "6",
        "permission_overwrites",
        [W],
        [{**W, "id": "2", "type": "1"}],
        Y,
    ),
    ("overwrite-invalid-string", 11, "6", "permission_overwrites", [W], [{**W, "type": "00"}], U),
    ("channel-flags", 11, "6", "flags", 0, 16, N),
    ("channel-masked", 11, "6", "flags", 0, 131072, U),
    ("nick", 24, "2", "nick", "a", "b", N),
    ("nick-bool", 24, "2", "nick", True, False, U),
    ("member-roles", 24, "2", "roles", ["4"], ["5"], Y),
    ("member-bot", 24, "2", "bot", False, True, Y),
    ("member-flags-16", 24, "2", "flags", 0, 16, N),
    ("member-flags-2", 24, "2", "flags", 0, 2, N),
    ("member-flags-high", 24, "2", "flags", 0, 1048576, N),
    ("member-flags-bad", 24, "2", "flags", 0, True, U),
    ("member-null-join", 24, "2", "joined_at", Z, None, N),
    ("member-bad-join", 24, "2", "joined_at", Z, False, U),
    ("role-bits", 31, "4", "permissions", "1024", "0", Y),
    ("role-irrelevant", 31, "4", "permissions", "1024", "1025", N),
    ("role-flag", 31, "4", "flags", 0, 1, N),
    ("role-flag-unknown", 31, "4", "flags", 0, 2, U),
    ("thread-type", 111, "10", "type", 11, 12, U),
    ("thread-parent", 111, "10", "parent_id", "6", "7", U),
    ("archive", 111, "10", "archived", False, True, Y),
    ("archive-metadata", 111, "10", "thread_metadata", {"archived": False}, {"archived": True}, Y),
    ("private-archive", 111, "12", "archived", False, True, N),
    ("thread-lock", 111, "10", "locked", False, True, N),
    ("thread-flags", 111, "10", "flags", 0, 2, N),
    ("thread-owner", 111, "10", "owner_id", "2", "3", N),
    (
        "archiver-bad",
        111,
        "10",
        "thread_metadata",
        {"archived": False},
        {"archived": False, "archiver_id": "02"},
        U,
    ),
]:
    _AUTHORITY_CASES.extend(_two_sided(_case, _action, _target, _key, _old, _new, _expected))

_UNPROJECTED = [_change("type", 11, 11), _change("parent_id", "6", "6")]
_UNCERTAIN_AUDIT_CHANGES = [_change("type", 0, 5), _change("flags", 0, 131072)]
_AUTHORITY_CASES.extend(
    [
        ("parent-old-only", _audit(11, "6", _change("parent_id", old="8")), Y),
        ("parent-new-only", _audit(11, "6", _change("parent_id", new="8")), Y),
        ("future-access", _audit(11, "6", _change("future_access", new=1)), U),
        ("missing-target", _audit(11, None, _change("topic", new="a")), U),
        ("timeout-new", _audit(24, "2", _change("communication_disabled_until", new=Z)), N),
        ("timeout-old", _audit(24, "2", _change("communication_disabled_until", old=Z)), N),
        ("timeout-bad", _audit(24, "2", _change("communication_disabled_until", new="bad")), U),
        (
            "archive-disagreement",
            _audit(
                111,
                "10",
                _change("archived", False, True),
                _change("thread_metadata", {"archived": False}, {"archived": False}),
            ),
            U,
        ),
        ("one-sided-11", _audit(11, "6", _change("type", new=0)), U),
        ("one-sided-31", _audit(31, "4", _change("permissions", new="1024")), U),
        ("one-sided-24", _audit(24, "2", _change("roles", old=["4"])), U),
        ("one-sided-111", _audit(111, "10", _change("archived", new=False)), U),
        ("uncertainty-wins", _audit(11, "6", *_UNCERTAIN_AUDIT_CHANGES), U),
        ("uncertainty-wins-reverse", _audit(11, "6", *reversed(_UNCERTAIN_AUDIT_CHANGES)), U),
        (
            "duplicate-topic",
            _audit(11, "6", _change("topic", new="x"), _change("topic", new="y")),
            U,
        ),
        ("empty-change", _audit(11, "6", {"key": "topic"}), U),
        (
            "unprojected-unarchive",
            _audit(111, "14", *_UNPROJECTED, _change("archived", True, False)),
            N,
        ),
        ("unprojected-no-identity", _audit(111, "14", _change("archived", True, False)), U),
        (
            "unprojected-parent-conflict",
            _audit(
                111,
                "14",
                _change("type", 11, 11),
                _change("parent_id", "6", "7"),
                _change("archived", True, False),
            ),
            U,
        ),
        (
            "unprojected-archive",
            _audit(111, "14", *_UNPROJECTED, _change("archived", False, True)),
            U,
        ),
        (
            "unprojected-unarchive-metadata",
            _audit(
                111,
                "14",
                *_UNPROJECTED,
                _change(
                    "thread_metadata",
                    {"archived": True, "archiver_id": "2"},
                    {"archived": False, "archiver_id": "2"},
                ),
            ),
            N,
        ),
    ]
)
for _action, _target in [(1, "1"), (11, "6"), (24, "2"), (31, "4"), (111, "10")]:
    _payload, _ = _AUDIT_CASES[_action]
    _AUTHORITY_CASES.extend(
        [
            (f"missing-{_action}", _missing_changes(_action, _target), U),
            (f"empty-{_action}", _audit(_action, _target), U),
            (f"missing-projection-{_action}", _payload, U),
            (
                f"unknown-target-{_action}",
                {**_payload, "target_id": "99"},
                GU if _action == 1 else U,
            ),
        ]
    )


def _cosmetic_change_cases():
    definitions = [
        (1, "1", "name preferred_locale", "x", False, False),
        (
            1,
            "1",
            "description vanity_url_code icon icon_hash splash splash_hash discovery_splash discovery_splash_hash banner banner_hash region",
            "x",
            False,
            True,
        ),
        (
            1,
            "1",
            "afk_timeout default_message_notifications verification_level explicit_content_filter mfa_level system_channel_flags premium_tier",
            1,
            True,
            False,
        ),
        (1, "1", "widget_enabled premium_progress_bar_enabled", True, 1, False),
        (
            1,
            "1",
            "afk_channel_id widget_channel_id system_channel_id rules_channel_id public_updates_channel_id safety_alerts_channel_id",
            "6",
            "06",
            True,
        ),
        (1, "1", "joined_at", Z, "bad", True),
        (11, "6", "topic rtc_region", "x", False, True),
        (
            11,
            "6",
            "position bitrate user_limit rate_limit_per_user video_quality_mode default_auto_archive_duration default_thread_rate_limit_per_user default_forum_layout",
            1,
            True,
            False,
        ),
        (11, "6", "default_sort_order", 1, True, True),
        (11, "6", "nsfw", True, 1, False),
        (11, "6", "last_message_id", "6", "06", True),
        (11, "6", "last_pin_timestamp", Z, "bad", True),
        (
            11,
            "6",
            "available_tags",
            [{"id": "30", "name": "a", "moderated": False}],
            [{"id": "030", "name": "a", "moderated": False}],
            False,
        ),
        (
            11,
            "6",
            "default_reaction_emoji",
            {"emoji_id": None, "emoji_name": "⭐"},
            {"emoji_id": None, "emoji_name": ""},
            True,
        ),
        (24, "2", "nick avatar avatar_hash banner banner_hash", "x", False, True),
        (24, "2", "flags", 1, True, False),
        (24, "2", "mute deaf pending", True, 1, False),
        (24, "2", "premium_since joined_at communication_disabled_until", Z, "bad", True),
        (24, "2", "avatar_decoration_data", {"asset": "a", "sku_id": "30"}, False, True),
        (31, "4", "name", "x", False, False),
        (31, "4", "icon icon_hash unicode_emoji", "x", False, True),
        (31, "4", "color position", 1, True, False),
        (31, "4", "hoist mentionable managed", True, 1, False),
        (
            31,
            "4",
            "colors",
            {"primary_color": 1, "secondary_color": None, "tertiary_color": None},
            {"primary_color": True},
            False,
        ),
        (31, "4", "tags", {"bot_id": "3"}, [], False),
        (111, "10", "name", "x", False, False),
        (
            111,
            "10",
            "message_count member_count total_message_sent rate_limit_per_user",
            1,
            True,
            False,
        ),
        (111, "10", "auto_archive_duration", 1440, 1, False),
        (111, "10", "locked invitable", True, 1, False),
        (111, "10", "applied_tags", ["4"], [False], False),
        (111, "10", "archive_timestamp", Z, "bad", False),
        (111, "10", "create_timestamp last_pin_timestamp", Z, "bad", True),
        (111, "10", "last_message_id", "6", "06", True),
    ]
    for action, target, keys, valid, invalid, nullable in definitions:
        for key in keys.split():
            yield f"{action}-{key}-valid", _audit(action, target, _change(key, new=valid)), N
            yield f"{action}-{key}-valid-old", _audit(action, target, _change(key, old=valid)), N
            yield (
                f"{action}-{key}-invalid-old",
                _audit(action, target, _change(key, old=invalid)),
                U,
            )
            yield f"{action}-{key}-invalid", _audit(action, target, _change(key, new=invalid)), U
            if nullable:
                yield f"{action}-{key}-null", _audit(action, target, _change(key, new=None)), N
                yield f"{action}-{key}-null-old", _audit(action, target, _change(key, old=None)), N


@pytest.mark.parametrize(
    ("payload", "expected", "projections"),
    _cases(
        [
            (case, payload, expected, {} if case.startswith("missing-projection-") else None)
            for case, payload, expected in [*_AUTHORITY_CASES, *_cosmetic_change_cases()]
        ]
    ),
)
def test_audit_existing_authority_and_reversals(payload, expected, projections):
    _assert_effect(AUDIT, payload, expected, projections=projections)


_AUDIT_THREAD_MEMBER = {"id": "13", "user_id": "3"}


_AUDIT_CREATION = [
    *[
        (
            f"create-{key}-{label}",
            _audit(110, "13", _change(key, new=[row] if key == "members" else row)),
            expected,
        )
        for key in ("member", "members")
        for label, row, expected in (
            ("matching", _AUDIT_THREAD_MEMBER, N),
            ("wrong-thread", {**_AUDIT_THREAD_MEMBER, "id": "10"}, U),
            ("missing-thread", _without(_AUDIT_THREAD_MEMBER, "id"), U),
            ("member-changed", {**_AUDIT_THREAD_MEMBER, "member": JBOT["member"]}, Y),
            ("foreign", {**_AUDIT_THREAD_MEMBER, "guild_id": "21"}, GU),
        )
    ],
    (
        "create-members-second-wrong-thread",
        _audit(
            110,
            "13",
            _change(
                "members",
                new=[
                    _AUDIT_THREAD_MEMBER,
                    {**_AUDIT_THREAD_MEMBER, "id": "10"},
                ],
            ),
        ),
        U,
    ),
    (
        "audit-real-thread-creation",
        _audit(
            110,
            "13",
            *[
                _change(key, new=value)
                for key, value in {
                    "type": 11,
                    "archived": False,
                    "flags": 0,
                    "name": "answer",
                    "locked": False,
                    "invitable": True,
                    "auto_archive_duration": 1440,
                    "rate_limit_per_user": 0,
                    "applied_tags": ["30"],
                }.items()
            ],
        ),
        N,
    ),
    ("create-missing", _missing_changes(110, "13"), N),
    ("create-empty", _audit(110, "13"), N),
    ("create-news", _audit(110, "13", _change("type", new=10), _change("parent_id", new="9")), N),
    (
        "create-private",
        _audit(110, "13", _change("type", new=12), _change("parent_id", new="7")),
        N,
    ),
    ("parent-without-type", _audit(110, "13", _change("parent_id", new="6")), N),
    ("category-without-type", _audit(110, "13", _change("parent_id", new="8")), U),
    (
        "create-metadata",
        _audit(110, "13", _change("thread_metadata", new={"archived": False, "locked": False})),
        N,
    ),
    (
        "create-archived-metadata",
        _audit(110, "13", _change("thread_metadata", new={"archived": True, "locked": False})),
        U,
    ),
    (
        "create-archive-conflict",
        _audit(
            110,
            "13",
            _change("thread_metadata", new={"archived": False, "locked": False}),
            _change("archived", new=True),
        ),
        U,
    ),
    ("create-collision", _audit(110, "6", _change("type", new=11)), U),
    ("create-null-target", _missing_changes(110, None), U),
    ("create-ordinary-type", _audit(110, "13", _change("type", new=0)), U),
    ("create-archived", _audit(110, "13", _change("archived", new=True)), U),
    ("create-masked", _audit(110, "13", _change("flags", new=131072)), U),
    (
        "create-incompatible",
        _audit(110, "13", _change("type", new=12), _change("parent_id", new="9")),
        U,
    ),
    ("create-old-side", _audit(110, "13", _change("type", old=11)), U),
    ("create-overwrites", _audit(110, "13", _change("permission_overwrites", new=[])), U),
    ("create-unknown-key", _audit(110, "13", _change("future_access", new=1)), U),
    ("create-no-projection", _missing_changes(110, "13"), U),
    ("channel-create", _audit(10, "13", _change("permission_overwrites", new=[])), Y),
    ("channel-delete", _audit(12, "6", _change("flags", old=0)), Y),
    ("role-create", _audit(30, "13", _change("permissions", new="1024")), Y),
    ("role-delete", _audit(32, "4", _change("permissions", old="1024")), Y),
    ("thread-delete", _audit(112, "10", _change("archived", old=False)), Y),
    ("allow", _audit(14, "6", _change("allow", "1024", "0"), options=OVERWRITE_OPTIONS), Y),
    ("allow-reverse", _audit(14, "6", _change("allow", "0", "1024"), options=OVERWRITE_OPTIONS), Y),
    ("allow-mask", _audit(14, "6", _change("allow", "1024", "1025"), options=OVERWRITE_OPTIONS), N),
    (
        "allow-one-sided",
        _audit(14, "6", _change("allow", new="1024"), options=OVERWRITE_OPTIONS),
        U,
    ),
    ("deny", _audit(14, "6", _change("deny", "0", "65536"), options=OVERWRITE_OPTIONS), Y),
    ("deny-reverse", _audit(14, "6", _change("deny", "65536", "0"), options=OVERWRITE_OPTIONS), Y),
    (
        "overwrite-create",
        _audit(
            13,
            "7",
            _change("allow", new="1024"),
            _change("deny", new="0"),
            options=OVERWRITE_OPTIONS,
        ),
        Y,
    ),
    (
        "overwrite-create-irrelevant",
        _audit(
            13, "7", _change("allow", new="1"), _change("deny", new="0"), options=OVERWRITE_OPTIONS
        ),
        N,
    ),
    (
        "overwrite-delete",
        _audit(
            15,
            "6",
            _change("allow", old="1024"),
            _change("deny", old="0"),
            options=OVERWRITE_OPTIONS,
        ),
        Y,
    ),
    (
        "overwrite-delete-irrelevant",
        _audit(
            15, "7", _change("allow", old="1"), _change("deny", old="0"), options=OVERWRITE_OPTIONS
        ),
        N,
    ),
    (
        "overwrite-id-conflict",
        _audit(
            14,
            "6",
            _change("allow", "1024", "0"),
            _change("id", new="5"),
            options=OVERWRITE_OPTIONS,
        ),
        U,
    ),
    (
        "overwrite-type-conflict",
        _audit(
            14,
            "6",
            _change("allow", "1024", "0"),
            _change("type", new="1"),
            options=OVERWRITE_OPTIONS,
        ),
        U,
    ),
    (
        "overwrite-unknown-role",
        _audit(14, "6", _change("allow", "1024", "0"), options={**OVERWRITE_OPTIONS, "id": "99"}),
        U,
    ),
    (
        "overwrite-option-int",
        _audit(14, "6", _change("allow", "1024", "0"), options={**OVERWRITE_OPTIONS, "type": 0}),
        U,
    ),
    ("assignment-add", _audit(25, "2", _change("$add", new=[{"id": "5", "name": "r"}])), Y),
    ("assignment-remove", _audit(25, "2", _change("$remove", new=[{"id": "4", "name": "r"}])), Y),
    ("assignment-missing", _missing_changes(25, "2"), U),
    ("assignment-empty", _audit(25, "2", _change("$add", new=[])), U),
    ("assignment-unknown", _audit(25, "2", _change("$add", new=[{"id": "99"}])), U),
    (
        "assignment-conflict",
        _audit(25, "2", _change("$add", new=[{"id": "4"}]), _change("$remove", new=[{"id": "4"}])),
        U,
    ),
    ("prune", _missing_changes(21, None), U),
]
for _action in (13, 14, 15):
    _payload, _ = _AUDIT_CASES[_action]
    _AUDIT_CREATION.extend(
        [
            (f"missing-options-{_action}", _without(_payload, "options"), U),
            (f"missing-components-{_action}", {**_payload, "changes": []}, U),
        ]
    )


@pytest.mark.parametrize(
    ("payload", "expected", "projections"),
    _cases(
        [
            (case, payload, expected, {} if case == "create-no-projection" else None)
            for case, payload, expected in _AUDIT_CREATION
        ]
    ),
)
def test_audit_creation_overwrites_and_assignments(payload, expected, projections):
    _assert_effect(AUDIT, payload, expected, projections=projections)


_REAL_INVITE = {
    "uses": 0,
    "max_uses": 0,
    "max_age": 86400,
    "code": "abc",
    "temporary": False,
    "channel_id": "6",
    "flags": 0,
}
_RESOURCE_AUDIT_CASES = (
    [
        (
            case,
            _audit(40, None, *[_change(key, new=value) for key, value in props.items()]),
            expected,
        )
        for case, props, expected in [
            ("audit-real-invite", _REAL_INVITE, N),
            ("invite-uses-bool", {**_REAL_INVITE, "uses": True}, U),
            ("invite-temporary-int", {**_REAL_INVITE, "temporary": 0}, U),
            ("invite-channel-null", {**_REAL_INVITE, "channel_id": None}, U),
        ]
    ]
    + [
        ("future-display", _audit(40, None, _change("future_display", new="x")), N),
        ("future-display-role", _audit(40, None, _change("future_display", new={"role": X})), Y),
        ("integration-type-bad", _audit(81, "20", _change("type", new=1)), U),
        ("emoji-roles-bad", _audit(61, "20", _change("roles", new=[False])), U),
        (
            "onboarding-full",
            _audit(
                167,
                "20",
                _change("default_channel_ids", new=["6"]),
                _change("prompts", new=[_onboarding({"role_ids": ["4"], "channel_ids": ["6"]})]),
            ),
            N,
        ),
        ("automod-role-delta", _audit(141, "20", _change("$add", new=[{"id": "4"}])), U),
        ("message-resource-74", _missing_changes(74, None), N),
        ("message-resource-75", _missing_changes(75, None), N),
        ("message-resource-72", _missing_changes(72, "2"), N),
        ("message-resource-73", _missing_changes(73, "6"), N),
        ("misplaced-overwrites", _audit(81, "20", _change("permission_overwrites", new=[W])), U),
        ("unknown-action", _missing_changes(999, "6"), U),
        ("negative-action", _missing_changes(-1, "6"), U),
        ("boolean-action", _missing_changes(True, "6"), U),
    ]
    + [
        (f"misplaced-allow-{action}", _audit(action, "20", _change("allow", new="1024")), U)
        for action in (
            40,
            41,
            42,
            50,
            51,
            52,
            60,
            61,
            62,
            72,
            73,
            74,
            75,
            80,
            81,
            82,
            83,
            84,
            85,
            90,
            91,
            92,
            100,
            101,
            102,
            130,
            131,
            132,
            140,
            141,
            142,
            143,
            144,
            145,
            146,
            150,
            151,
            163,
            164,
            165,
            166,
            167,
            190,
            191,
        )
    ]
)


@pytest.mark.parametrize(("payload", "expected"), _cases(_RESOURCE_AUDIT_CASES))
def test_audit_resource_meanings(payload, expected):
    _assert_effect(AUDIT, payload, expected)


_EVENT_FIELDS = [
    ("voice-effect-default-sound", "VOICE_CHANNEL_EFFECT_SEND", {**V, "sound_id": 1}, N),
    ("voice-effect-zero-sound", "VOICE_CHANNEL_EFFECT_SEND", {**V, "sound_id": 0}, N),
    ("voice-effect-guild-sound", "VOICE_CHANNEL_EFFECT_SEND", {**V, "sound_id": "21"}, N),
    *[
        (
            f"voice-effect-sound-invalid-{index}",
            "VOICE_CHANNEL_EFFECT_SEND",
            {**V, "sound_id": sound_id},
            U,
        )
        for index, sound_id in enumerate((False, -1, 1.5, None, "01", "-1"))
    ],
    ("integration-null-INTEGRATION_CREATE", "INTEGRATION_CREATE", {"id": "20", "role_id": None}, N),
    ("integration-null-INTEGRATION_UPDATE", INTEGRATION, {"id": "20", "role_id": None}, N),
    ("integration-role-omitted", INTEGRATION, {"id": "20"}, N),
    ("integration-role-valid", INTEGRATION, {"id": "20", "role_id": "4"}, N),
    ("integration-role-leading-zero", INTEGRATION, {"id": "20", "role_id": "04"}, U),
    ("integration-role-bool", INTEGRATION, {"id": "20", "role_id": False}, U),
    ("integration-delete-app-omitted", "INTEGRATION_DELETE", {"id": "20"}, N),
    ("integration-delete-app-valid", "INTEGRATION_DELETE", {"id": "20", "application_id": "21"}, N),
    ("integration-delete-app-null", "INTEGRATION_DELETE", {"id": "20", "application_id": None}, U),
    ("audit-actor-null", AUDIT, {**_AUDIT_CASES[11][0], "user_id": None}, N),
    ("audit-actor-missing", AUDIT, _without(_AUDIT_CASES[11][0], "user_id"), N),
    ("audit-actor-invalid", AUDIT, {**_AUDIT_CASES[11][0], "user_id": "02"}, U),
    ("audit-actor-change", AUDIT, _audit(11, "6", _change("type", 0, 5), user_id=None), Y),
    ("execution-ids-omitted", AUTOMOD, _with_action({"type": 1}), N),
    (
        "execution-ids-valid",
        AUTOMOD,
        {
            **_with_action({"type": 1}),
            "channel_id": "20",
            "message_id": "20",
            "alert_system_message_id": "20",
        },
        N,
    ),
    ("message-app-valid", MESSAGE, {**D, "application_id": "21"}, N),
    ("message-app-null", MESSAGE, {**D, "application_id": None}, U),
    ("reaction-author-valid", REACTION, {**_REACTION, "message_author_id": "2"}, N),
    ("reaction-author-null", REACTION, {**_REACTION, "message_author_id": None}, U),
    ("id-max", MESSAGE, {**D, "id": "18446744073709551615"}, N),
    ("id-overflow", MESSAGE, {**D, "id": "18446744073709551616"}, U),
    ("voice-channel", VOICE, V, N),
    ("voice-null", VOICE, {**V, "channel_id": None}, N),
    ("voice-missing", VOICE, _without(V, "channel_id"), U),
    (
        "scheduled-external",
        "GUILD_SCHEDULED_EVENT_CREATE",
        {"id": "20", "entity_type": 3, "channel_id": None},
        N,
    ),
    (
        "scheduled-wrong-null",
        "GUILD_SCHEDULED_EVENT_CREATE",
        {"id": "20", "entity_type": 2, "channel_id": None},
        U,
    ),
    (
        "scheduled-wrong-channel",
        "GUILD_SCHEDULED_EVENT_CREATE",
        {"id": "20", "entity_type": 3, "channel_id": "6"},
        U,
    ),
    ("emoji-unicode", REACTION, {**_REACTION, "emoji": {"id": None, "name": "⭐"}}, N),
    ("emoji-empty", REACTION, {**_REACTION, "emoji": {"id": None, "name": ""}}, U),
    ("emoji-id-missing", REACTION, {**_REACTION, "emoji": {"name": "⭐"}}, U),
    ("guild-emoji-valid", "GUILD_EMOJIS_UPDATE", {"emojis": [{"id": "21"}]}, N),
    ("guild-emoji-null", "GUILD_EMOJIS_UPDATE", {"emojis": [{"id": None}]}, U),
    ("sound-emoji-null", "GUILD_SOUNDBOARD_SOUND_UPDATE", {"sound_id": "21", "emoji_id": None}, N),
    (
        "sound-emoji-invalid",
        "GUILD_SOUNDBOARD_SOUND_UPDATE",
        {"sound_id": "21", "emoji_id": "01"},
        U,
    ),
    ("thread-last-null", THREAD, {**T10, "last_message_id": None}, N),
    ("thread-last-invalid", THREAD, {**T10, "last_message_id": "01"}, U),
    ("thread-owner-null", THREAD, {**T10, "owner_id": None}, U),
    ("webhook-no-guild", "WEBHOOKS_UPDATE", {"channel_id": "6"}, GU),
]
_EVENT_FIELDS.extend(
    (f"execution-null-{field}", AUTOMOD, {**_with_action({"type": 1}), field: None}, U)
    for field in ("channel_id", "message_id", "alert_system_message_id")
)
_EVENT_FIELDS.extend(
    (case, AUTOMOD, _with_action(action), expected)
    for case, action, expected in [
        ("block", {"type": 1}, N),
        ("block-null-message", {"type": 1, "metadata": {"custom_message": None}}, N),
        ("block-member", {"type": 4}, N),
        ("block-member-empty", {"type": 4, "metadata": {}}, N),
        ("alert", {"type": 2, "metadata": {"channel_id": "6"}}, N),
        ("alert-missing", {"type": 2}, U),
        ("alert-null", {"type": 2, "metadata": {"channel_id": None}}, U),
        ("custom-150", {"type": 1, "metadata": {"custom_message": "a" * 150}}, N),
        ("custom-151", {"type": 1, "metadata": {"custom_message": "a" * 151}}, U),
        ("block-member-duration", {"type": 4, "metadata": {"duration_seconds": 1}}, U),
        ("action-unknown", {"type": 999}, U),
    ]
)
_EVENT_FIELDS.extend(
    (
        f"duration-{value}",
        AUTOMOD,
        _with_action({"type": 3, "metadata": {"duration_seconds": value}}),
        expected,
    )
    for value, expected in [(1, N), (2419200, N), (0, U), (2419201, U), (True, U)]
)
for _name in (
    "AUTO_MODERATION_RULE_CREATE",
    "AUTO_MODERATION_RULE_UPDATE",
    "AUTO_MODERATION_RULE_DELETE",
):
    for _suffix, _value, _expected in [
        ("valid", [{"type": 1}], N),
        ("empty", [], U),
        ("bad-alert", [{"type": 2}], U),
        ("bad-timeout", [{"type": 3, "metadata": {"duration_seconds": 0}}], U),
    ]:
        _EVENT_FIELDS.append(
            (
                f"rule-{_name}-{_suffix}",
                _name,
                {**_DISPATCH_CASES[_name][0], "actions": _value},
                _expected,
            )
        )
_EVENT_FIELDS.extend(
    (f"interaction-{value}", INTERACTION, {**INTERACTION_PAYLOAD, "type": value}, expected)
    for value, expected in [(1, N), (2, N), (3, N), (4, N), (5, N), (999, U), (True, U)]
)
_EVENT_FIELDS.append(
    ("interaction-null-channel", INTERACTION, {**INTERACTION_PAYLOAD, "channel_id": None}, U)
)
for _type in (1, 2):
    _EVENT_FIELDS.extend(
        [
            (
                f"scheduled-{_type}-channel",
                "GUILD_SCHEDULED_EVENT_CREATE",
                {"id": "20", "entity_type": _type, "channel_id": "6"},
                N,
            ),
            (
                f"scheduled-{_type}-omitted",
                "GUILD_SCHEDULED_EVENT_CREATE",
                {"id": "20", "entity_type": _type},
                U,
            ),
        ]
    )
for _field in ("creator_id", "entity_id"):
    for _suffix, _value, _expected in [
        ("missing", MISSING, N),
        ("null", None, N),
        ("valid", "2", N),
        ("invalid", "02", U),
    ]:
        _payload = {"id": "20"} if _value is MISSING else {"id": "20", _field: _value}
        _EVENT_FIELDS.append(
            (f"scheduled-{_field}-{_suffix}", "GUILD_SCHEDULED_EVENT_CREATE", _payload, _expected)
        )
for _name in (
    "CHANNEL_PINS_UPDATE",
    MESSAGE,
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    REACTION,
    "MESSAGE_REACTION_REMOVE",
    "MESSAGE_REACTION_REMOVE_ALL",
    "MESSAGE_REACTION_REMOVE_EMOJI",
    "MESSAGE_POLL_VOTE_ADD",
    "MESSAGE_POLL_VOTE_REMOVE",
    "TYPING_START",
    "INVITE_CREATE",
    "INVITE_DELETE",
):
    _EVENT_FIELDS.append((f"optional-guild-{_name}", _name, _DISPATCH_CASES[_name][0], GN))
_EVENT_FIELDS.append(
    (
        "optional-guild-INTERACTION_CREATE",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "channel": {"id": "80", "type": 1}},
        GN,
    )
)


@pytest.mark.parametrize(
    ("name", "payload", "expected", "sequence"),
    _cases(
        [(*row, 2) for row in _EVENT_FIELDS]
        + [
            ("sequence-bool", "MESSAGE_DELETE", D, U, False),
            ("sequence-valid", "MESSAGE_DELETE", D, N, 2),
        ]
    ),
)
def test_event_field_presence_nullability_and_ranges(name, payload, expected, sequence):
    _assert_effect(
        name, payload, expected, guild=None if expected in (GU, GN) else "1", sequence=sequence
    )


_FOREIGN_POINTER = {
    **D,
    "message_reference": {"message_id": "30", "channel_id": "31", "guild_id": "21"},
}
_FOREIGN_CHILD = {"id": "30", "channel_id": "31", "author": {"id": "22"}, "member": {"roles": []}}
_FOREIGN_LIVE = {**_FOREIGN_POINTER, "referenced_message": _FOREIGN_CHILD}
_AUDIT_ROLE_SCOPE = _audit(1, "1", _change("roles", RS, [RS[0], {**R4, "guild_id": "21"}, RS[2]]))
_AUDIT_OVERWRITE_SCOPE = _audit(
    11, "6", _change("permission_overwrites", [W], [{**W, "guild_id": "21"}])
)
_REFERENCE_BINDINGS = (
    (
        "foreign-malformed-channel",
        _at(_FOREIGN_LIVE, ("message_reference", "channel_id"), "031"),
        GU,
    ),
    (
        "foreign-malformed-message",
        _at(_FOREIGN_LIVE, ("message_reference", "message_id"), "030"),
        GU,
    ),
    ("foreign-malformed-type", _at(_FOREIGN_LIVE, ("message_reference", "type"), False), GU),
    (
        "foreign-malformed-guild-live",
        _at(_FOREIGN_LIVE, ("message_reference", "guild_id"), "021"),
        GU,
    ),
    (
        "foreign-missing-channel",
        {
            **_FOREIGN_LIVE,
            "message_reference": _without(_FOREIGN_LIVE["message_reference"], "channel_id"),
        },
        GU,
    ),
    (
        "local-malformed-channel",
        _at(
            _at(_FOREIGN_LIVE, ("message_reference", "guild_id"), "1"),
            ("message_reference", "channel_id"),
            "031",
        ),
        U,
    ),
    (
        "pointer-malformed-channel",
        _at(_FOREIGN_POINTER, ("message_reference", "channel_id"), "031"),
        U,
    ),
)


_SCOPE_CASES = [
    *[(case, MESSAGE, payload, expected) for case, payload, expected in _REFERENCE_BINDINGS],
    *[
        (
            f"{case}-malformed-sibling-reversed",
            MESSAGE,
            dict(reversed({**payload, "role": BAD}.items())),
            expected,
        )
        for case, payload, expected in _REFERENCE_BINDINGS
    ],
    ("interaction-guild", INTERACTION, {**INTERACTION_PAYLOAD, "guild": {"id": "21"}}, GU),
    ("interaction-guild-control", INTERACTION, {**INTERACTION_PAYLOAD, "guild": {"id": "1"}}, N),
    (
        "interaction-data-guild",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": {"guild_id": "21"}},
        GU,
    ),
    (
        "interaction-data-guild-control",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "data": {"guild_id": "1"}},
        N,
    ),
    ("message-member-guild", MESSAGE, {**D, "member": {**B, "guild_id": "21"}}, GU),
    ("message-member-guild-control", MESSAGE, {**D, "member": {**B, "guild_id": "1"}}, Y),
    ("overwrite-guild", CHANNEL, {**C6, "permission_overwrites": [{**W, "guild_id": "21"}]}, GU),
    (
        "overwrite-guild-control",
        CHANNEL,
        {**C6, "permission_overwrites": [{**W, "guild_id": "1"}]},
        N,
    ),
    ("role-guild", "GUILD_ROLE_UPDATE", {"role": {**R4, "guild_id": "21"}}, GU),
    ("role-guild-control", "GUILD_ROLE_UPDATE", {"role": {**R4, "guild_id": "1"}}, N),
    ("unknown-nested-guild", "FUTURE_EVENT", {"guild": {"id": "21"}}, GU),
    ("unknown-nested-guild-control", "FUTURE_EVENT", {"guild": {"id": "1"}}, U),
    ("unknown-local", "FUTURE_EVENT", {}, U),
    ("unknown-malformed", "FUTURE_EVENT", {"guild_id": "01"}, GU),
    ("audit-guild-target", AUDIT, _missing_changes(1, "21"), GU),
    ("audit-guild-target-control", AUDIT, _missing_changes(1, "1"), U),
    ("audit-guild-change", AUDIT, _audit(1, "1", _change("guild_id", "1", "21")), GU),
    ("audit-guild-change-control", AUDIT, _audit(1, "1", _change("guild_id", "1", "1")), N),
    ("audit-guild-id-side", AUDIT, _audit(1, "1", _change("id", "1", "21")), GU),
    ("audit-guild-id-side-control", AUDIT, _audit(1, "1", _change("id", "1", "1")), N),
    ("audit-role-guild", AUDIT, _AUDIT_ROLE_SCOPE, GU),
    (
        "audit-role-guild-control",
        AUDIT,
        _at(_AUDIT_ROLE_SCOPE, ("changes", 0, "new_value", 1, "guild_id"), "1"),
        N,
    ),
    ("audit-overwrite-guild", AUDIT, _AUDIT_OVERWRITE_SCOPE, GU),
    (
        "audit-overwrite-guild-control",
        AUDIT,
        _at(_AUDIT_OVERWRITE_SCOPE, ("changes", 0, "new_value", 0, "guild_id"), "1"),
        N,
    ),
    ("audit-options-guild", AUDIT, {**_AUDIT_CASES[11][0], "options": {"guild_id": "21"}}, GU),
    (
        "audit-options-guild-control",
        AUDIT,
        {**_AUDIT_CASES[11][0], "options": {"guild_id": "1"}},
        N,
    ),
    ("malformed-first", MESSAGE, {**D, "role": BAD, "future": [{"other": {"guild_id": "21"}}]}, GU),
    ("sequence-first", MESSAGE, {**D, "role": BAD, "future": [{"other": {"guild_id": "21"}}]}, GU),
    (
        "sequence-first-control",
        MESSAGE,
        {**D, "role": BAD, "future": [{"other": {"guild_id": "1"}}]},
        U,
    ),
    ("malformed-local", MESSAGE, {**D, "role": BAD, "future": [{"other": {"guild_id": "1"}}]}, U),
    ("projection-key", "WEBHOOKS_UPDATE", {"channel_id": "6"}, GU),
    ("projection-key-control", "WEBHOOKS_UPDATE", {"channel_id": "6"}, N),
    ("other-guild-member", MEMBER, {**B0, "guild_id": "21"}, (EventEffect(21, "unknown"),)),
    ("foreign-pointer", MESSAGE, _FOREIGN_POINTER, N),
    ("foreign-changed", MESSAGE, _FOREIGN_LIVE, (*N, EventEffect(21, "yes"))),
    (
        "foreign-equal",
        MESSAGE,
        _at(_FOREIGN_LIVE, ("referenced_message", "member", "roles"), ["24"]),
        (*N, EventEffect(21, "no")),
    ),
    ("foreign-no-projection", MESSAGE, _FOREIGN_LIVE, (*N, EventEffect(21, "unknown"))),
    (
        "foreign-child-conflict",
        MESSAGE,
        _at(_FOREIGN_LIVE, ("referenced_message", "guild_id"), "2"),
        GU,
    ),
    (
        "foreign-child-conflict-control",
        MESSAGE,
        _at(_FOREIGN_LIVE, ("referenced_message", "guild_id"), "21"),
        (*N, EventEffect(21, "yes")),
    ),
    (
        "foreign-channel-conflict",
        MESSAGE,
        _at(_FOREIGN_LIVE, ("referenced_message", "channel_id"), "32"),
        GU,
    ),
    (
        "foreign-no-binding",
        MESSAGE,
        {**D, "referenced_message": {**_FOREIGN_CHILD, "guild_id": "21"}},
        GU,
    ),
]
for _name, _payload in [
    (REACTION, _REACTION),
    ("TYPING_START", V),
    (VOICE, V),
    (INTERACTION, INTERACTION_PAYLOAD),
]:
    _SCOPE_CASES.extend(
        [
            (
                f"embedded-guild-{_name}",
                _name,
                {**_payload, "member": {**B0, "guild_id": "21"}},
                GU,
            ),
            (
                f"embedded-guild-{_name}-control",
                _name,
                {**_payload, "member": {**B0, "guild_id": "1"}},
                N,
            ),
        ]
    )


@pytest.mark.parametrize(
    ("name", "payload", "expected", "projections", "sequence"),
    _cases(
        [
            (
                case,
                name,
                payload,
                expected,
                {1: P21}
                if case == "projection-key"
                else {1: _projection()}
                if case == "foreign-no-projection"
                else {1: _projection(), 21: P21},
                False if case in {"sequence-first", "sequence-first-control"} else 2,
            )
            for case, name, payload, expected in _SCOPE_CASES
        ]
    ),
)
def test_scope_is_complete_before_judgment(name, payload, expected, projections, sequence):
    _assert_effect(name, payload, expected, projections=projections, sequence=sequence)
    _assert_effect(
        name,
        dict(reversed(payload.items())),
        expected,
        projections=dict(reversed(projections.items())),
        sequence=sequence,
    )


_BOT_PROJECTIONS = {1: _projection()}
_BOTH_PROJECTIONS = {1: _projection(), 21: P21}
_AGREEING_BOT = CertifiedProjection(
    "21", "22", "3", P21.roles, {"22": (False, ("24",)), "3": (True, ("24",))}, {}, {}
)


@pytest.mark.parametrize(
    ("payload", "projections", "expected"),
    _cases(
        [
            ("bot-explicit", {"id": "3", "bot": True}, _BOT_PROJECTIONS, GN),
            ("bot-partial", {"id": "3"}, _BOT_PROJECTIONS, GN),
            ("bot-complete-omission", U3, _BOT_PROJECTIONS, GU),
            ("bot-complete-empty", U3, {}, GU),
            ("bot-complete-true", BOT, _BOT_PROJECTIONS, GN),
            ("bot-wrong-id", {"id": "999", "bot": True}, _BOT_PROJECTIONS, GU),
            ("bot-projections-conflict", {"id": "3", "bot": True}, _BOTH_PROJECTIONS, GU),
            ("bot-false-empty", {"id": "3", "bot": False}, {}, GU),
            ("bot-false-one", {"id": "3", "bot": False}, _BOT_PROJECTIONS, GU),
            ("bot-false-both", {"id": "3", "bot": False}, _BOTH_PROJECTIONS, GU),
            ("bot-empty", {"id": "3", "bot": True}, {}, GN),
            ("bot-member-missing", {"id": "3", "bot": True}, {1: _projection_without_bot()}, GU),
            ("bot-supplied-guild", {"id": "3", "bot": True, "guild_id": "1"}, _BOT_PROJECTIONS, GU),
            (
                "bot-supplied-guild-both",
                {"id": "3", "bot": True, "guild_id": "1"},
                _BOTH_PROJECTIONS,
                GU,
            ),
            ("bot-no-id", {}, _BOT_PROJECTIONS, GU),
            ("bot-malformed", {"id": "3", "bot": 1}, _BOT_PROJECTIONS, GU),
            (
                "bot-independent-report",
                {"id": "3", "bot": True, "future": {"role": X}},
                _BOT_PROJECTIONS,
                GU,
            ),
            (
                "bot-projections-agree",
                {"id": "3", "bot": True},
                {1: _projection(), 21: _AGREEING_BOT},
                GN,
            ),
        ]
    ),
)
def test_authenticated_user_is_global(payload, projections, expected):
    _assert_effect("USER_UPDATE", payload, expected, projections=projections)


def test_classifier_matches_signed_normalization_rules():
    assert signed_events._PERMISSION_MASK == signed_contents._PERMISSION_MASK == 66568
    assert signed_events._ROOM_TYPES == signed_contents._ROOM_TYPES == {0, 2, 5, 13, 15, 16}
    assert (
        signed_events._THREAD_PARENTS
        == audience_rest._THREAD_PARENT_TYPES
        == {
            10: {5},
            11: {0, 15, 16},
            12: {0},
        }
    )
    assert signed_events._COSMETIC_FLAGS == audience_rest._COSMETIC_CHANNEL_FLAGS == 32786


@pytest.mark.parametrize(
    ("bits", "masked"),
    [
        ("0", 0),
        ("1", 0),
        ("8", 8),
        ("1024", 1024),
        ("65536", 65536),
        ("9223372036854775807", 66568),
    ],
)
def test_role_comparison_masks_permission_bits(bits, masked):
    row = _projection()
    projected = CertifiedProjection(
        "1", "2", "3", {**row.roles, "4": masked}, row.members, row.channels, row.categories
    )
    _assert_effect(
        "GUILD_ROLE_UPDATE",
        {"role": {"id": "4", "permissions": bits}},
        N,
        projections={1: projected},
    )


@pytest.mark.parametrize("bits", ["9223372036854775808", "-1", "1.0", True, "", "١"])
def test_role_comparison_rejects_invalid_permission_bits(bits):
    _assert_effect("GUILD_ROLE_UPDATE", {"role": {"id": "4", "permissions": bits}}, U)


_REQUIRED_FIELDS = {
    "GUILD_CREATE": (("id",),),
    "GUILD_DELETE": (("id",),),
    GUILD: (("id",), ("owner_id",)),
    "GUILD_MEMBER_ADD": (("user",), ("user", "id"), ("roles",)),
    "GUILD_MEMBER_REMOVE": (("user",), ("user", "id")),
    MEMBER: (("user",), ("user", "id"), ("roles",)),
    "GUILD_BAN_ADD": (("user",), ("user", "id")),
    "GUILD_BAN_REMOVE": (("user",), ("user", "id")),
    "GUILD_MEMBERS_CHUNK": (("members",), ("chunk_index",), ("chunk_count",)),
    "GUILD_ROLE_CREATE": (("role",), ("role", "id"), ("role", "permissions")),
    "GUILD_ROLE_UPDATE": (("role",), ("role", "id"), ("role", "permissions")),
    "GUILD_ROLE_DELETE": (("role_id",),),
    "CHANNEL_CREATE": (("id",), ("type",)),
    "CHANNEL_DELETE": (("id",), ("type",)),
    CHANNEL: (("id",), ("type",), ("name",), ("parent_id",), ("permission_overwrites",)),
    "CHANNEL_PINS_UPDATE": (("channel_id",),),
    "THREAD_CREATE": (
        ("id",),
        ("type",),
        ("parent_id",),
        ("thread_metadata",),
        ("thread_metadata", "archived"),
    ),
    THREAD: (
        ("id",),
        ("type",),
        ("parent_id",),
        ("thread_metadata",),
        ("thread_metadata", "archived"),
    ),
    "THREAD_DELETE": (("id",), ("type",), ("parent_id",)),
    SYNC: (("threads",), ("members",)),
    "THREAD_MEMBER_UPDATE": (("id",), ("user_id",)),
    ADDED: (("id",), ("member_count",)),
    MESSAGE: (("channel_id",), ("id",)),
    "MESSAGE_UPDATE": (("channel_id",), ("id",)),
    "MESSAGE_DELETE": (("channel_id",), ("id",)),
    "MESSAGE_DELETE_BULK": (("channel_id",), ("ids",)),
    REACTION: (("channel_id",), ("message_id",), ("user_id",), ("emoji",), ("emoji", "id")),
    "MESSAGE_REACTION_REMOVE": (
        ("channel_id",),
        ("message_id",),
        ("user_id",),
        ("emoji",),
        ("emoji", "id"),
    ),
    "MESSAGE_REACTION_REMOVE_ALL": (("channel_id",), ("message_id",)),
    "MESSAGE_REACTION_REMOVE_EMOJI": (
        ("channel_id",),
        ("message_id",),
        ("emoji",),
        ("emoji", "id"),
    ),
    "MESSAGE_POLL_VOTE_ADD": (("channel_id",), ("user_id",), ("message_id",), ("answer_id",)),
    "MESSAGE_POLL_VOTE_REMOVE": (("channel_id",), ("user_id",), ("message_id",), ("answer_id",)),
    "TYPING_START": (("channel_id",), ("user_id",)),
    INTERACTION: (("id",), ("application_id",), ("type",)),
    COMMAND: (("id",), ("application_id",), ("permissions",)),
    PRESENCE: (("user",), ("user", "id")),
    "USER_UPDATE": (("id",),),
    VOICE: (("user_id",), ("channel_id",)),
    "VOICE_SERVER_UPDATE": (("endpoint",),),
    "VOICE_CHANNEL_EFFECT_SEND": (("channel_id",), ("user_id",)),
    "GUILD_EMOJIS_UPDATE": (("emojis",), ("emojis", 0, "id")),
    "GUILD_STICKERS_UPDATE": (("stickers",), ("stickers", 0, "id")),
    "GUILD_SOUNDBOARD_SOUND_CREATE": (("sound_id",),),
    "GUILD_SOUNDBOARD_SOUND_UPDATE": (("sound_id",),),
    "GUILD_SOUNDBOARD_SOUND_DELETE": (("sound_id",),),
    "GUILD_SOUNDBOARD_SOUNDS_UPDATE": (
        ("soundboard_sounds",),
        ("soundboard_sounds", 0, "sound_id"),
    ),
    "GUILD_SCHEDULED_EVENT_CREATE": (("id",),),
    "GUILD_SCHEDULED_EVENT_UPDATE": (("id",),),
    "GUILD_SCHEDULED_EVENT_DELETE": (("id",),),
    "GUILD_SCHEDULED_EVENT_USER_ADD": (("guild_scheduled_event_id",), ("user_id",)),
    "GUILD_SCHEDULED_EVENT_USER_REMOVE": (("guild_scheduled_event_id",), ("user_id",)),
    "STAGE_INSTANCE_CREATE": (("id",), ("channel_id",)),
    "STAGE_INSTANCE_UPDATE": (("id",), ("channel_id",)),
    "STAGE_INSTANCE_DELETE": (("id",), ("channel_id",)),
    "INVITE_CREATE": (("channel_id",), ("code",)),
    "INVITE_DELETE": (("channel_id",), ("code",)),
    "WEBHOOKS_UPDATE": (("guild_id",), ("channel_id",)),
    "GUILD_INTEGRATIONS_UPDATE": (("guild_id",),),
    "INTEGRATION_CREATE": (("id",),),
    INTEGRATION: (("id",),),
    "INTEGRATION_DELETE": (("id",),),
    AUDIT: (("id",), ("action_type",), ("target_id",)),
    "AUTO_MODERATION_RULE_CREATE": (("id",),),
    "AUTO_MODERATION_RULE_UPDATE": (("id",),),
    "AUTO_MODERATION_RULE_DELETE": (("id",),),
    AUTOMOD: (("rule_id",), ("user_id",), ("action",)),
}


def _required_cases():
    invalid_ids = [False, 0, "0", "01", "-1", "18446744073709551616"]
    for name, paths in _REQUIRED_FIELDS.items():
        payload = _envelope(name, _DISPATCH_CASES[name][0])
        for path in paths:
            node = payload
            for part in path[:-1]:
                node = node[part]
            field = path[-1]
            invalid = (
                GU
                if name == "USER_UPDATE"
                or field == "guild_id"
                or (name in ("GUILD_CREATE", "GUILD_DELETE", GUILD) and field == "id")
                else U
            )
            label = f"{name}-" + "-".join(map(str, path))
            changed = deepcopy(payload)
            parent = changed
            for part in path[:-1]:
                parent = parent[part]
            del parent[field]
            yield f"{label}-missing", name, changed, invalid
            if field in {
                "id",
                "guild_id",
                "owner_id",
                "user_id",
                "channel_id",
                "parent_id",
                "role_id",
                "sound_id",
                "application_id",
                "message_id",
                "guild_scheduled_event_id",
                "target_id",
                "rule_id",
            } and isinstance(node[field], str):
                for index, value in enumerate(invalid_ids):
                    yield f"{label}-invalid-{index}", name, _at(payload, path, value), invalid


@pytest.mark.parametrize(("name", "payload", "expected"), _cases(list(_required_cases())))
def test_dispatch_requires_decision_fields_and_canonical_ids(name, payload, expected):
    _assert_effect(name, payload, expected, guild=None)


_RESOURCE_USER_PATHS = [
    ("emoji", "GUILD_EMOJIS_UPDATE", {"emojis": [{"id": "20"}]}, ("emojis", 0, "user")),
    ("sticker", "GUILD_STICKERS_UPDATE", {"stickers": [{"id": "20"}]}, ("stickers", 0, "user")),
    (
        "soundboard",
        "GUILD_SOUNDBOARD_SOUNDS_UPDATE",
        {"soundboard_sounds": [{"sound_id": "20"}]},
        ("soundboard_sounds", 0, "user"),
    ),
    ("scheduled-creator", "GUILD_SCHEDULED_EVENT_CREATE", {"id": "20"}, ("creator",)),
    ("invite-inviter", "INVITE_CREATE", {"channel_id": "6", "code": "item-a"}, ("inviter",)),
    ("invite-target", "INVITE_CREATE", {"channel_id": "6", "code": "item-a"}, ("target_user",)),
    ("integration-bot", INTEGRATION, _app({}), ("application", "bot")),
]


@pytest.mark.parametrize(
    ("name", "payload", "expected"),
    _cases(
        [
            (f"{case}-{variant}", name, _at(payload, path, user), expected)
            for case, name, payload, path in _RESOURCE_USER_PATHS
            for variant, user, expected in [
                ("matching", {"id": "3", "bot": True}, N),
                ("contradictory", {"id": "3", "bot": False}, U),
                ("malformed", {"id": "03", "bot": True}, U),
                ("foreign", {"id": "3", "bot": True, "guild_id": "21"}, GU),
            ]
        ]
    ),
)
def test_resource_users_keep_their_profile_and_scope_assertions(name, payload, expected):
    _assert_effect(name, payload, expected)


@pytest.mark.parametrize(
    ("user", "expected"),
    [
        ({"id": "3", "bot": True}, GN),
        ({"id": "03", "bot": True}, GU),
    ],
)
def test_dm_recipient_profile_shape(user, expected):
    _assert_effect(
        "CHANNEL_CREATE", {"id": "80", "type": 1, "recipients": [user]}, expected, guild=None
    )


_REFERENCE_ID_CASES = [
    ("message-id", "pointer-only", ("message_reference", "message_id"), U),
    ("reference-channel", "pointer-only", ("message_reference", "channel_id"), U),
    ("reference-guild", "pointer-only", ("message_reference", "guild_id"), U),
    ("crosspost-channel", "channel-mention", ("mention_channels", 0, "id"), U),
    ("crosspost-guild", "channel-mention", ("mention_channels", 0, "guild_id"), U),
    ("primary-guild", "primary-string", ("author", "primary_guild", "identity_guild_id"), U),
    ("installation-guild", "installation-owner", ("authorizing_integration_owners", "0"), U),
    ("installation-user", "installation-owner", ("authorizing_integration_owners", "1"), U),
    ("entitlement-guild", "entitlement-guild", ("entitlements", 0, "guild_id"), U),
    ("application-guild", "application-guild", ("application", "guild_id"), U),
    ("thread-owner", "thread-owner", ("owner_id",), U),
    ("group-dm-owner", "group-dm-owner", ("owner_id",), GU),
    ("recipient-id", "dm-recipients", ("recipients", 0, "id"), GU),
    ("team-owner", "team-members", ("application", "team", "owner_id"), U),
    ("team-id", "team-members", ("application", "team", "id"), U),
    ("team-member-team", "team-members", ("application", "team", "members", 0, "team_id"), U),
    ("team-member-user", "team-members", ("application", "team", "members", 0, "user", "id"), U),
    ("audit-option-id", "audit-options", ("options", "id"), U),
    ("audit-archiver", "audit-metadata-archiver", ("changes", 0, "new_value", "archiver_id"), U),
    ("command-target", "command-array", ("permissions", 0, "id"), U),
    ("default-selection", "component-default", ("components", 0, "default_values", 0, "id"), U),
    ("application-bot", "application-bot", ("application", "bot", "id"), U),
    ("webhook-id", "webhook-author", ("webhook_id",), U),
    ("attachment-id", "attachment", ("attachments", 0, "id"), U),
    ("forum-tag-id", "forum-tag", ("changes", 0, "new_value", 0, "id"), U),
    ("onboarding-option", "onboarding-role-ids", ("changes", 0, "new_value", 0, "id"), U),
    ("onboarding-prompt", "onboarding-prompts", ("changes", 0, "new_value", 0, "id"), U),
    ("onboarding-role", "onboarding-role-ids", ("changes", 0, "new_value", 0, "role_ids", 0), U),
    (
        "onboarding-channel",
        "onboarding-channel-ids",
        ("changes", 0, "new_value", 0, "channel_ids", 0),
        U,
    ),
]


def _bad_reference_ids():
    fixtures = {case: (name, payload, expected) for case, name, payload, expected in _EXEMPTIONS}
    for case, fixture, path, expected in _REFERENCE_ID_CASES:
        name, payload, base = fixtures[fixture]
        if case == "default-selection":
            yield "default-selection-positive-integer", name, _at(payload, path, 2), U, "1"
        for suffix, value in [
            ("bool", False),
            ("number", 0),
            ("zero", "0"),
            ("leading-zero", "01"),
            ("sign", "-1"),
            ("overflow", "18446744073709551616"),
        ]:
            yield (
                f"{case}-{suffix}",
                name,
                _at(payload, path, value),
                expected,
                None if base == GN else "1",
            )


@pytest.mark.parametrize(
    ("name", "payload", "expected", "guild"), _cases(list(_bad_reference_ids()))
)
def test_reference_ids_preserve_the_receiving_scope(name, payload, expected, guild):
    _assert_effect(name, payload, expected, guild=guild)


@pytest.mark.parametrize(
    ("field", "expected"),
    [
        pytest.param({"role": X}, Y, id="role-changed"),
        pytest.param({"role": BAD}, U, id="role-malformed"),
        pytest.param({"guild_id": "21"}, GU, id="guild-conflict"),
        pytest.param({"label": "ordinary"}, N, id="description"),
    ],
)
def test_walk_includes_independent_objects_in_the_gateway_envelope(field, expected):
    frame = {"op": 0, "t": MESSAGE, "s": 2, "d": {"guild_id": "1", **D}, "future": [[field]]}
    assert classify_frame(json.dumps(frame), {1: _projection(), 21: P21}) == expected
