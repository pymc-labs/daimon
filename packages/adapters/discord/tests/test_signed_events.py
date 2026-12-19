"""Receipt observation at the gateway boundary and closed dispatch classification."""

import asyncio
import json
import weakref
import zlib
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
    "USER_UPDATE": ({"id": "2"}, "no"),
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
    assert discord.__version__ == "2.7.1"
    client = discord.Client(intents=discord.Intents.default())
    assert (
        len(_DISPATCH_CASES) == 74 and client._connection.parsers.keys() == _DISPATCH_CASES.keys()
    )


def _frame(name, payload):
    return json.dumps({"op": 0, "t": name, "s": 2, "d": payload})


@pytest.mark.parametrize(
    ("data", "guild_id", "decision"),
    [
        pytest.param(
            _frame(name, {"guild_id": "1", **payload} if payload is not None else None),
            None if name in {"READY", "RESUMED"} else 1,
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
        ('{"op":0,"t":"EXAMPLE_EVENT","s":false,"d":{"guild_id":"1"}}', 1, "unknown"),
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
def test_thread_effects_respect_active_state_and_list_scope(name, payload, decision):
    assert classify_frame(_frame(name, {"guild_id": "1", **payload}), {1: _projection()}) == (
        EventEffect(1, decision),
    )
