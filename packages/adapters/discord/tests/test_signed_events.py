"""Receipt observation at the gateway boundary and closed dispatch classification."""

import ast
import asyncio
import json
import weakref
import zlib
from collections import deque
from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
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
from daimon.core.signed_contents import ScanFacts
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
        ScanFacts(
            {"6": "8"},
            {"8": False},
            {"6": False, "7": False, "9": False},
            frozenset(),
            0,
            (),
        ),
    )


def _age_wire_projection():
    base = _projection()
    return replace(
        base,
        channels={
            **base.channels,
            "40": (2, None, False, ()),
            "41": (13, None, False, ()),
            "42": (0, None, False, ()),
            "43": (4, None, False, ()),
        },
        scan_facts=replace(
            base.scan_facts,
            room_nsfw={**base.scan_facts.room_nsfw, "42": None},
            category_nsfw={**base.scan_facts.category_nsfw, "43": None},
        ),
    )


_MEMBER = {"user": {"id": "2"}, "roles": ["4"]}
_CHANNEL = {
    "id": "6",
    "type": 0,
    "name": "item-a",
    "nsfw": False,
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
    "GUILD_UPDATE": ({"id": "1", "owner_id": "2", "features": [], "nsfw_level": 0}, "no"),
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


@dataclass(frozen=True)
class _SdkField:
    owner: str
    line: int
    shape: tuple
    optional: bool

    @property
    def location(self):
        module, _ = self.owner.split(".")
        return f"discord/types/{module}.py:{self.line}"


class _SdkTypes:
    def __init__(self, directory):
        self.symbols = {}
        self.resolve = cache(self.resolve)
        self.fields = cache(self.fields)
        for file in sorted(directory.glob("*.py")):
            module = file.stem
            for node in self._statements(ast.parse(file.read_text(), filename=str(file)).body):
                if isinstance(node, ast.ClassDef):
                    self.symbols[module, node.name] = node
                elif isinstance(node, ast.Assign):
                    for target in node.targets:
                        if isinstance(target, ast.Name):
                            self.symbols[module, target.id] = node.value
                elif isinstance(node, ast.ImportFrom) and node.level == 1:
                    for name in node.names:
                        self.symbols[module, name.asname or name.name] = (node.module, name.name)

    @staticmethod
    def _statements(body):
        for node in body:
            if isinstance(node, ast.If) and isinstance(node.test, ast.Name):
                if node.test.id == "TYPE_CHECKING":
                    yield from node.body
            else:
                yield node

    def shape(self, module, node):
        if isinstance(node, ast.Constant):
            if node.value is None:
                return ("null",)
            if isinstance(node.value, str):
                return self.shape(module, ast.parse(node.value, mode="eval").body)
        if isinstance(node, ast.Name):
            if node.id in {"str", "int", "bool", "float"}:
                return (node.id,)
            if node.id in {"TypedDict", "Generic"}:
                return (node.id,)
            return self.resolve(module, node.id)
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.BitOr):
            return self.union(self.shape(module, node.left), self.shape(module, node.right))
        if isinstance(node, ast.Subscript) and isinstance(node.value, ast.Name):
            form = node.value.id
            args = node.slice.elts if isinstance(node.slice, ast.Tuple) else [node.slice]
            if form == "Literal":
                values = tuple(ast.literal_eval(arg) for arg in args)
                return ("null",) if values == (None,) else ("literal", *values)
            parts = [self.shape(module, arg) for arg in args]
            if form == "Optional":
                return self.union(parts[0], ("null",))
            if form == "Union":
                return self.union(*parts)
            if form in {"List", "list"}:
                return ("array", *parts)
            if form in {"Dict", "dict"}:
                return ("map", *parts)
        raise AssertionError(f"Unresolved SDK annotation in {module}: {ast.unparse(node)}")

    @staticmethod
    def union(*parts):
        unique = tuple(dict.fromkeys(part for shape in parts for part in _SdkTypes.variants(shape)))
        return unique[0] if len(unique) == 1 else ("union", *unique)

    @staticmethod
    def variants(shape):
        return shape[1:] if shape[0] == "union" else (shape,)

    def resolve(self, module, name):
        declaration = self.symbols.get((module, name))
        assert declaration is not None, f"Unresolved SDK type {module}.{name}"
        if isinstance(declaration, tuple):
            return self.resolve(*declaration)
        if isinstance(declaration, ast.ClassDef):
            return ("object", f"{module}.{name}")
        return self.shape(module, declaration)

    def fields(self, owner):
        bases, declarations = _sdk_local_declaration(self, owner)
        fields = {}
        for base in bases:
            for key, field in self.fields(base).items():
                previous = fields.get(key)
                assert previous is None or previous == field, f"Conflicting bases: {owner}.{key}"
                fields[key] = field
        for key, field in declarations:
            fields[key] = field
        return fields


_SDK_ROOT_OVERRIDES = {
    "APPLICATION_COMMAND_PERMISSIONS_UPDATE": ("command", "GuildApplicationCommandPermissions"),
    "AUTO_MODERATION_RULE_CREATE": ("automod", "AutoModerationRule"),
    "AUTO_MODERATION_RULE_UPDATE": ("automod", "AutoModerationRule"),
    "AUTO_MODERATION_RULE_DELETE": ("automod", "AutoModerationRule"),
    "MESSAGE_POLL_VOTE_ADD": ("gateway", "PollVoteActionEvent"),
    "MESSAGE_POLL_VOTE_REMOVE": ("gateway", "PollVoteActionEvent"),
}

_SDK_EXPECTED_EDGES = {
    ("guild", "emojis"): ("emoji", "array", ""),
    ("guild", "stickers"): ("sticker", "array", ""),
    ("guild", "soundboard_sounds"): ("sound", "array", ""),
    ("guild", "stage_instances"): ("stage", "array", ""),
    ("guild", "guild_scheduled_events"): ("scheduled", "array", ""),
    ("guild", "welcome_screen"): ("welcome_screen", "object", ""),
    ("welcome_screen", "welcome_channels"): ("welcome_channel", "array", ""),
    ("component_option", "emoji"): ("component_emoji", "object", ""),
    ("component", "default_values"): ("default_selection", "array", ""),
    ("activity", "emoji"): ("activity_emoji", "nullable", ""),
    ("voice_effect", "emoji"): ("component_emoji", "nullable", ""),
    ("invite", "target_application"): ("application", "object", ""),
    ("message", "purchase_notification"): ("purchase_notification", "object", ""),
    ("purchase_notification", "guild_product_purchase"): ("guild_product_purchase", "nullable", ""),
    ("onboarding_option", "emoji"): ("component_emoji", "object", ""),
    ("interaction", "authorizing_integration_owners"): ("installation_owners", "object", ""),
    ("interaction_metadata", "authorizing_integration_owners"): (
        "installation_owners",
        "object",
        "",
    ),
    ("triggering_metadata", "authorizing_integration_owners"): (
        "installation_owners",
        "object",
        "",
    ),
    ("poll_media", "emoji"): ("component_emoji", "nullable", ""),
    ("application", "owner"): ("user", "object", ""),
    ("embed", "footer"): ("embed_footer", "object", ""),
    ("resolved", "members"): ("member", "map", "summary"),
    ("resolved", "channels"): ("channel", "map", "summary"),
    ("interaction", "member"): ("member", "object", "summary"),
    ("interaction", "message"): ("message", "object", "originating"),
    ("message", "referenced_message"): ("message", "nullable", "reference"),
    ("message", "message_snapshots"): ("snapshot", "array", ""),
    ("onboarding_prompt", "options"): ("onboarding_option", "array", "nested"),
}

_SDK_RELATIONSHIP_EDGES = {
    ("activity", "party"): ("activity_party", "object", ""),
    ("application", "bot"): ("user", "object", "application_bot"),
    ("application", "install_params"): ("install_request", "object", ""),
    ("application", "integration_types_config"): ("oauth_config", "map", ""),
    ("application", "team"): ("team", "nullable", ""),
    ("audit", "changes"): ("audit_change", "array", ""),
    ("audit", "options"): ("audit_options", "object", ""),
    ("automod_action", "metadata"): ("automod_metadata", "object", ""),
    ("automod_execution", "action"): ("automod_action", "object", ""),
    ("automod_rule", "actions"): ("automod_action", "array", ""),
    ("channel", "available_tags"): ("forum_tag", "array", ""),
    ("channel", "default_reaction_emoji"): ("reaction_reference", "nullable", ""),
    ("channel", "member"): ("thread_member", "object", "singular"),
    ("channel", "members"): ("thread_member", "array", "thread"),
    ("channel", "message"): ("message", "object", "starter"),
    ("channel", "permission_overwrites"): ("overwrite", "array", ""),
    ("channel", "recipients"): ("user", "array", ""),
    ("channel", "thread_metadata"): ("thread_metadata", "object", ""),
    ("chunk", "members"): ("member", "array", "chunk"),
    ("chunk", "presences"): ("presence", "array", ""),
    ("command_data", "components"): ("component", "array", ""),
    ("command_data", "options"): ("command_option", "array", ""),
    ("command_data", "resolved"): ("resolved", "object", ""),
    ("command_option", "options"): ("command_option", "array", ""),
    ("command_permissions", "permissions"): ("command_target", "array", ""),
    ("component", "accessory"): ("component", "object", ""),
    ("component", "component"): ("component", "object", ""),
    ("component", "components"): ("component", "array", ""),
    ("component", "emoji"): ("component_emoji", "object", ""),
    ("component", "file"): ("component_media", "object", ""),
    ("component", "items"): ("component_item", "array", ""),
    ("component", "media"): ("component_media", "object", ""),
    ("component_item", "media"): ("component_media", "object", ""),
    ("embed", "author"): ("embed_author", "object", ""),
    ("embed", "fields"): ("embed_field", "array", ""),
    ("embed", "image"): ("embed_media", "object", ""),
    ("embed", "provider"): ("embed_provider", "object", ""),
    ("embed", "thumbnail"): ("embed_media", "object", ""),
    ("embed", "video"): ("embed_media", "object", ""),
    ("emoji", "user"): ("user", "object", ""),
    ("emoji_list", "emojis"): ("emoji", "array", ""),
    ("guild", "channels"): ("channel", "array", ""),
    ("guild", "members"): ("member", "array", ""),
    ("guild", "presences"): ("presence", "array", ""),
    ("guild", "roles"): ("role", "array", "inventory"),
    ("guild", "threads"): ("channel", "array", "active_thread"),
    ("guild", "voice_states"): ("voice", "array", ""),
    ("integration", "account"): ("integration_account", "object", ""),
    ("integration", "application"): ("application", "object", ""),
    ("integration", "user"): ("user", "object", ""),
    ("interaction", "channel"): ("channel", "object", "summary"),
    ("interaction", "data"): ("command_data", "object", ""),
    ("interaction", "entitlements"): ("entitlement", "array", ""),
    ("interaction", "guild"): ("guild", "object", ""),
    ("interaction", "user"): ("user", "object", ""),
    ("interaction_metadata", "target_user"): ("user", "object", ""),
    ("interaction_metadata", "triggering_interaction_metadata"): (
        "triggering_metadata",
        "object",
        "",
    ),
    ("interaction_metadata", "user"): ("user", "object", ""),
    ("invite", "inviter"): ("user", "object", ""),
    ("invite", "target_user"): ("user", "object", ""),
    ("legacy_interaction", "member"): ("member", "object", ""),
    ("legacy_interaction", "user"): ("user", "object", ""),
    ("member", "user"): ("user", "object", ""),
    ("message", "activity"): ("message_activity", "object", ""),
    ("message", "application"): ("application", "object", ""),
    ("message", "attachments"): ("attachment", "array", ""),
    ("message", "author"): ("user", "object", ""),
    ("message", "components"): ("component", "array", ""),
    ("message", "embeds"): ("embed", "array", ""),
    ("message", "interaction"): ("legacy_interaction", "object", ""),
    ("message", "interaction_metadata"): ("interaction_metadata", "object", ""),
    ("message", "member"): ("member", "object", ""),
    ("message", "mention_channels"): ("channel_mention", "array", ""),
    ("message", "mentions"): ("user", "array", ""),
    ("message", "message_reference"): ("message_reference", "object", ""),
    ("message", "poll"): ("poll", "object", ""),
    ("message", "reactions"): ("message_reaction", "array", ""),
    ("message", "resolved"): ("resolved", "object", ""),
    ("message", "sticker_items"): ("sticker_item", "array", ""),
    ("message", "thread"): ("channel", "object", "thread"),
    ("message_reaction", "emoji"): ("reaction_emoji", "object", ""),
    ("oauth_config", "oauth2_install_params"): ("install_request", "object", ""),
    ("poll", "answers"): ("poll_answer", "array", ""),
    ("poll", "question"): ("poll_media", "object", ""),
    ("poll", "results"): ("poll_results", "object", ""),
    ("poll_answer", "poll_media"): ("poll_media", "object", ""),
    ("poll_results", "answer_counts"): ("answer_count", "array", ""),
    ("presence", "activities"): ("activity", "array", ""),
    ("presence", "user"): ("user", "object", "presence"),
    ("reaction", "emoji"): ("reaction_emoji", "object", ""),
    ("reaction", "member"): ("member", "object", ""),
    ("resolved", "attachments"): ("attachment", "map", ""),
    ("resolved", "messages"): ("message", "map", ""),
    ("resolved", "roles"): ("role", "map", ""),
    ("resolved", "users"): ("user", "map", ""),
    ("scheduled", "creator"): ("user", "object", ""),
    ("sound", "user"): ("user", "object", ""),
    ("sound_list", "soundboard_sounds"): ("sound", "array", ""),
    ("sticker", "user"): ("user", "object", ""),
    ("sticker_list", "stickers"): ("sticker", "array", ""),
    ("team", "members"): ("team_member", "array", ""),
    ("team_member", "user"): ("user", "object", ""),
    ("thread_member", "member"): ("member", "object", ""),
    ("thread_members", "added_members"): ("thread_member", "array", "added"),
    ("thread_sync", "members"): ("thread_member", "array", "sync"),
    ("thread_sync", "threads"): ("channel", "array", "sync_thread"),
    ("triggering_metadata", "target_user"): ("user", "object", ""),
    ("triggering_metadata", "user"): ("user", "object", ""),
    ("typing", "member"): ("member", "object", ""),
    ("user", "member"): ("member", "object", ""),
    ("user", "primary_guild"): ("primary_guild", "nullable", ""),
    ("voice", "member"): ("member", "object", ""),
}

# Canonical decision IDs and lists whose SDK declarations also allow integers.
_SDK_CANONICAL_FIELDS = {
    ("activity", "id"): "application_id",
    ("activity_emoji", "id"): "id",
    ("application", "id"): "guild_id id",
    ("assignment_role", "id"): "id",
    ("attachment", "id"): "id",
    ("audit", "id"): "id",
    ("audit_options", "id"): "application_id channel_id id message_id",
    ("automod_execution", "id"): "alert_system_message_id channel_id message_id rule_id user_id",
    ("automod_metadata", "id"): "channel_id",
    ("automod_rule", "id"): "creator_id id",
    ("automod_rule", "ids"): "exempt_channels exempt_roles",
    ("bulk_messages", "id"): "channel_id",
    ("bulk_messages", "ids"): "ids",
    ("channel", "id"): "id",
    ("channel_mention", "id"): "guild_id id",
    ("chunk", "ids"): "not_found",
    ("command_data", "id"): "id target_id",
    ("command_permissions", "id"): "application_id id",
    ("command_target", "id"): "id",
    ("emoji", "ids"): "roles",
    ("forum_tag", "id"): "id",
    ("guild", "id"): "id owner_id",
    ("guild_product_purchase", "id"): "listing_id",
    ("integration", "id"): "application_id id",
    ("integration_delete", "id"): "application_id id",
    ("interaction", "id"): "application_id channel_id id",
    ("interaction", "ids"): "entitlement_sku_ids",
    (
        "interaction_metadata",
        "id",
    ): "id interacted_message_id original_response_message_id target_message_id",
    ("invite", "id"): "channel_id",
    ("legacy_interaction", "id"): "id",
    ("member", "ids"): "roles",
    ("message", "id"): "application_id channel_id id webhook_id",
    ("message", "ids"): "mention_roles",
    ("message_reference", "id"): "channel_id guild_id message_id",
    ("onboarding_option", "id"): "id",
    ("onboarding_option", "ids"): "channel_ids role_ids",
    ("onboarding_prompt", "id"): "id",
    ("overwrite", "id"): "id",
    ("pins", "id"): "channel_id",
    ("poll_vote", "id"): "channel_id message_id user_id",
    ("reaction", "id"): "channel_id message_author_id message_id user_id",
    ("role", "id"): "id",
    ("role_event", "id"): "role_id",
    ("scheduled", "id"): "id",
    ("scheduled_user", "id"): "guild_scheduled_event_id user_id",
    ("sound", "id"): "sound_id user_id",
    ("stage", "id"): "channel_id id",
    ("sticker", "id"): "id",
    ("sticker_item", "id"): "id",
    ("subscription", "id"): "id user_id",
    ("subscription", "ids"): "entitlement_ids sku_ids",
    ("team", "id"): "id owner_id",
    ("team_member", "id"): "team_id",
    ("thread_member", "id"): "id user_id",
    ("thread_members", "id"): "id",
    ("thread_members", "ids"): "removed_member_ids",
    ("thread_metadata", "id"): "archiver_id",
    ("thread_sync", "ids"): "channel_ids",
    (
        "triggering_metadata",
        "id",
    ): "id interacted_message_id original_response_message_id target_message_id",
    ("typing", "id"): "channel_id user_id",
    ("user", "id"): "id",
    ("voice", "id"): "user_id",
    ("voice_effect", "id"): "channel_id user_id",
    ("webhooks", "id"): "channel_id",
    ("welcome_channel", "id"): "channel_id",
}

_SDK_PROTECTED_VALIDATORS = {
    "activity": "application_id flags id name type",
    "activity_emoji": "id name",
    "activity_party": "id",
    "answer_count": "id",
    "application": "flags guild_id id name",
    "assignment_role": "flags id name permissions",
    "attachment": "flags id",
    "audit": "id user_id",
    "audit_options": "application_id channel_id id message_id type",
    "automod_action": "type",
    "automod_execution": "alert_system_message_id channel_id message_id rule_id user_id",
    "automod_metadata": "channel_id",
    "automod_rule": "creator_id exempt_channels exempt_roles id name",
    "bulk_messages": "channel_id ids",
    "channel": "flags id name parent_id type",
    "channel_mention": "guild_id id name type",
    "chunk": "not_found",
    "command_data": "id name target_id type",
    "command_option": "name type",
    "command_permissions": "application_id id",
    "command_target": "id type",
    "component": "id name type",
    "component_emoji": "id name",
    "component_media": "flags",
    "default_selection": "id type",
    "embed": "flags type",
    "embed_author": "name",
    "embed_field": "name",
    "embed_media": "flags",
    "embed_provider": "name",
    "emoji": "id name roles",
    "entitlement": "application_id guild_id id sku_id type user_id",
    "forum_tag": "id name",
    "guild": "features id member_count name nsfw_level owner_id permissions",
    "guild_product_purchase": "listing_id",
    "install_request": "permissions",
    "integration": "application_id id name role_id type",
    "integration_account": "id name",
    "integration_delete": "application_id id",
    "interaction": "app_permissions application_id channel_id id type",
    "interaction_metadata": "id interacted_message_id original_response_message_id target_message_id type",
    "invite": "channel_id",
    "legacy_interaction": "id name type",
    "member": "flags roles",
    "message": "application_id channel_id flags id mention_roles type webhook_id",
    "message_activity": "type",
    "message_reference": "channel_id guild_id message_id type",
    "onboarding_option": "channel_ids id role_ids",
    "onboarding_prompt": "id type",
    "overwrite": "allow deny id type",
    "pins": "channel_id",
    "poll_vote": "channel_id message_id user_id",
    "purchase_notification": "type",
    "reaction": "channel_id message_author_id message_id type user_id",
    "reaction_emoji": "id name",
    "role": "flags id name permissions",
    "role_event": "role_id",
    "scheduled": "channel_id id name",
    "scheduled_user": "guild_scheduled_event_id user_id",
    "sound": "name sound_id user_id",
    "stage": "channel_id id",
    "sticker": "id name type",
    "sticker_item": "id name",
    "subscription": "entitlement_ids id sku_ids user_id",
    "team": "id name owner_id",
    "team_member": "permissions role team_id",
    "thread_member": "flags id user_id",
    "thread_members": "id member_count removed_member_ids",
    "thread_metadata": "archived archiver_id",
    "thread_sync": "channel_ids",
    "triggering_metadata": "id interacted_message_id original_response_message_id target_message_id type",
    "typing": "channel_id user_id",
    "user": "bot discriminator flags id username",
    "voice": "channel_id user_id",
    "voice_effect": "channel_id user_id",
    "webhooks": "channel_id",
    "welcome_channel": "channel_id",
}

_SDK_DISPATCH_BINDINGS = {
    name: (kind, context)
    for kind, context, names in (
        ("audit", "", "GUILD_AUDIT_LOG_ENTRY_CREATE"),
        ("automod_execution", "", "AUTO_MODERATION_ACTION_EXECUTION"),
        (
            "automod_rule",
            "",
            "AUTO_MODERATION_RULE_CREATE AUTO_MODERATION_RULE_DELETE AUTO_MODERATION_RULE_UPDATE",
        ),
        ("bulk_messages", "", "MESSAGE_DELETE_BULK"),
        ("channel", "add_room", "CHANNEL_CREATE"),
        ("channel", "add_thread", "THREAD_CREATE"),
        ("channel", "delete_room", "CHANNEL_DELETE"),
        ("channel", "delete_thread", "THREAD_DELETE"),
        ("channel", "full_room", "CHANNEL_UPDATE"),
        ("channel", "full_thread", "THREAD_UPDATE"),
        ("chunk", "", "GUILD_MEMBERS_CHUNK"),
        ("command_permissions", "", "APPLICATION_COMMAND_PERMISSIONS_UPDATE"),
        ("emoji_list", "", "GUILD_EMOJIS_UPDATE"),
        ("entitlement", "", "ENTITLEMENT_CREATE ENTITLEMENT_DELETE ENTITLEMENT_UPDATE"),
        ("guild", "", "GUILD_CREATE GUILD_UPDATE"),
        ("guild", "delete", "GUILD_DELETE"),
        ("integration", "", "INTEGRATION_CREATE INTEGRATION_UPDATE"),
        ("integration_delete", "", "INTEGRATION_DELETE"),
        ("integrations", "", "GUILD_INTEGRATIONS_UPDATE"),
        ("interaction", "", "INTERACTION_CREATE"),
        ("invite", "", "INVITE_CREATE INVITE_DELETE"),
        ("member", "", "GUILD_MEMBER_UPDATE"),
        ("member", "add", "GUILD_MEMBER_ADD"),
        ("member", "remove", "GUILD_BAN_ADD GUILD_MEMBER_REMOVE"),
        ("member", "unban", "GUILD_BAN_REMOVE"),
        ("message", "", "MESSAGE_CREATE MESSAGE_DELETE MESSAGE_UPDATE"),
        ("pins", "", "CHANNEL_PINS_UPDATE"),
        ("poll_vote", "", "MESSAGE_POLL_VOTE_ADD MESSAGE_POLL_VOTE_REMOVE"),
        ("presence", "", "PRESENCE_UPDATE"),
        (
            "reaction",
            "",
            "MESSAGE_REACTION_ADD MESSAGE_REACTION_REMOVE MESSAGE_REACTION_REMOVE_ALL MESSAGE_REACTION_REMOVE_EMOJI",
        ),
        ("role_event", "", "GUILD_ROLE_DELETE GUILD_ROLE_UPDATE"),
        ("role_event", "add", "GUILD_ROLE_CREATE"),
        (
            "scheduled",
            "",
            "GUILD_SCHEDULED_EVENT_CREATE GUILD_SCHEDULED_EVENT_DELETE GUILD_SCHEDULED_EVENT_UPDATE",
        ),
        ("scheduled_user", "", "GUILD_SCHEDULED_EVENT_USER_ADD GUILD_SCHEDULED_EVENT_USER_REMOVE"),
        ("session", "", "READY RESUMED"),
        (
            "sound",
            "",
            "GUILD_SOUNDBOARD_SOUND_CREATE GUILD_SOUNDBOARD_SOUND_DELETE GUILD_SOUNDBOARD_SOUND_UPDATE",
        ),
        ("sound_list", "", "GUILD_SOUNDBOARD_SOUNDS_UPDATE"),
        ("stage", "", "STAGE_INSTANCE_CREATE STAGE_INSTANCE_DELETE STAGE_INSTANCE_UPDATE"),
        ("sticker_list", "", "GUILD_STICKERS_UPDATE"),
        ("subscription", "", "SUBSCRIPTION_CREATE SUBSCRIPTION_DELETE SUBSCRIPTION_UPDATE"),
        ("thread_member", "", "THREAD_MEMBER_UPDATE"),
        ("thread_members", "", "THREAD_MEMBERS_UPDATE"),
        ("thread_sync", "", "THREAD_LIST_SYNC"),
        ("typing", "", "TYPING_START"),
        ("user", "", "USER_UPDATE"),
        ("voice", "", "VOICE_STATE_UPDATE"),
        ("voice_effect", "", "VOICE_CHANNEL_EFFECT_SEND"),
        ("voice_server", "", "VOICE_SERVER_UPDATE"),
        ("webhooks", "", "WEBHOOKS_UPDATE"),
    )
    for name in names.split()
}

# Each admitted member has its own declaration and binding.
_SDK_EXTENSIONS = {
    "message.Message": {
        "resolved": (True, ("object", "interactions.ResolvedData")),
        "message_snapshots": (True, ("array", ("object", "message.SnapshotEnvelope"))),
    },
    "message.SnapshotEnvelope": {"message": (False, ("object", "message.MessageSnapshot"))},
    "activity.Activity": {"id": (True, ("str",))},
    "guild.Guild": {
        "welcome_screen": (True, ("object", "welcome_screen.WelcomeScreen")),
    },
    "interactions.ApplicationCommandInteraction": {
        "member": (True, ("object", "member.Member")),
        "user": (True, ("object", "user.User")),
    },
    "interactions.MessageComponentInteraction": {
        "member": (True, ("object", "member.Member")),
        "user": (True, ("object", "user.User")),
        "message": (True, ("object", "message.Message")),
    },
    "interactions.ModalSubmitInteraction": {
        "member": (True, ("object", "member.Member")),
        "user": (True, ("object", "user.User")),
        "message": (True, ("object", "message.Message")),
    },
}

_REVIEWED_ACCESS_ADJACENT = {
    ("guild.Guild", "guild", "owner"),
    ("role.RoleTags", "role.tags", "bot_id"),
    ("role.RoleTags", "assignment_role.tags", "bot_id"),
    ("member.Member", "member", "pending"),
    ("member._OptionalMemberWithUser", "member", "pending"),
    ("gateway.GuildMemberUpdateEvent", "member", "pending"),
}


# The same declaration is reused in multiple bindings with different permission meanings.
_UNSUPPORTED_FIELDS = (
    (
        "member.Member",
        "guild.member",
        "permissions",
        "str",
        True,
        "member-permissions-guild",
        "Member rows do not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "add.member",
        "permissions",
        "str",
        True,
        "member-permissions-add",
        "An admission does not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "chunk.member",
        "permissions",
        "str",
        True,
        "member-permissions-chunk",
        "Chunk members do not carry a permission summary",
    ),
    (
        "member.Member",
        "message.member",
        "permissions",
        "str",
        True,
        "member-permissions-message",
        "Message authors do not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "user.member",
        "permissions",
        "str",
        True,
        "member-permissions-mention",
        "Mentions do not carry a permission summary",
    ),
    (
        "member.Member",
        "legacy_interaction.member",
        "permissions",
        "str",
        True,
        "member-permissions-legacy",
        "Legacy interaction members are not permission summaries",
    ),
    (
        "member._OptionalMemberWithUser",
        "reaction.member",
        "permissions",
        "str",
        True,
        "member-permissions-reaction",
        "Reaction members do not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "typing.member",
        "permissions",
        "str",
        True,
        "member-permissions-typing",
        "Typing members do not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "voice.member",
        "permissions",
        "str",
        True,
        "member-permissions-voice",
        "Voice members do not carry a permission summary",
    ),
    (
        "member._OptionalMemberWithUser",
        "guild.voice.member",
        "permissions",
        "str",
        True,
        "member-permissions-guild-voice",
        "Guild voice members do not carry a permission summary",
    ),
)

_UNSUPPORTED_WIRE_EXTENSIONS = (
    (
        "gateway.GuildMemberUpdateEvent",
        "member",
        "permissions",
        "str",
        True,
        "member-permissions-update",
        "Member updates do not carry a permission summary",
    ),
    (
        "threads.ThreadMember",
        "thread_member.member",
        "permissions",
        "str",
        True,
        "member-permissions-thread",
        "Thread members do not carry a permission summary",
    ),
)

_ALL_UNSUPPORTED_FIELDS = (*_UNSUPPORTED_FIELDS, *_UNSUPPORTED_WIRE_EXTENSIONS)


def _sdk_member_binding(dispatch, node):
    parent = node.parent
    if parent is None:
        return "add.member" if dispatch == "GUILD_MEMBER_ADD" else "member"
    if parent.kind == "voice" and parent.parent is not None and parent.parent.kind == "guild":
        return "guild.voice.member"
    return f"{parent.kind}.member"


def _installed_sdk():
    return _SdkTypes(Path(discord.__file__).parent / "types")


def _sdk_object_variants(shape, trail=()):
    for variant in _SdkTypes.variants(shape):
        match variant:
            case ("object", owner):
                yield owner, trail
            case ("array", items):
                yield from _sdk_object_variants(items, (*trail, "[]"))
            case ("map", _, values):
                yield from _sdk_object_variants(values, (*trail, "{}"))


def _sdk_roots(sdk, dispatches):
    gateway_names = {
        name.removesuffix("Event").replace("_", "").upper(): name
        for module, name in sdk.symbols
        if module == "gateway" and not name.startswith("_")
    }
    for dispatch in sorted(dispatches):
        if dispatch in _SDK_ROOT_OVERRIDES:
            module, name = _SDK_ROOT_OVERRIDES[dispatch]
        else:
            module, name = "gateway", gateway_names[dispatch.replace("_", "")]
        shape = sdk.resolve(module, name)
        if dispatch in _SDK_TABLE_ROOTS:
            shape = sdk.union(shape, sdk.resolve(*_SDK_TABLE_ROOTS[dispatch]))
        yield dispatch, shape


def _sdk_discriminators(fields):
    field = fields.get("type")
    if field is None:
        return (None,)
    values = tuple(
        value
        for variant in _SdkTypes.variants(field.shape)
        if variant[0] == "literal"
        for value in variant[1:]
    )
    return values or (None,)


def _sdk_component_types(sdk, shape, parent, key):
    if parent == "message.Message" and key == "components":
        concrete = sdk.resolve("components", "Component")
        for name in (
            "StringSelectComponent",
            "UserSelectComponent",
            "RoleSelectComponent",
            "MentionableSelectComponent",
            "ChannelSelectComponent",
        ):
            concrete = sdk.union(concrete, sdk.resolve("components", name))
        assert shape == ("array", ("object", "components.ComponentBase"))
        return ("array", concrete)
    return shape


_SDK_DESCRIPTIVE_TYPES = {
    "activity.Activity": "Display state, links, identifiers and buttons describe an activity",
    "activity.ActivityAssets": "Device status, timing, artwork, activity participation strings and display emoji",
    "activity.ActivityEmoji": "Device status, timing, artwork, activity participation strings and display emoji",
    "activity.ActivityParty": "Party size describes the activity’s group",
    "activity.ActivitySecrets": "Device status, timing, artwork, activity participation strings and display emoji",
    "activity.ActivityTimestamps": "Device status, timing, artwork, activity participation strings and display emoji",
    "activity.ClientStatus": "Device status, timing, artwork, activity participation strings and display emoji",
    "activity.SendableActivity": "Activity URL",
    "activity._BaseActivity": "Activity creation time",
    "appinfo.GatewayAppInfo": (
        "READY application reference and application flags. The session root already ends "
        "continuity"
    ),
    "automod.Empty": "Action parameters, including a destination reference",
    "automod._AutoModerationActionAlert": "Moderation configuration. Retain the action discriminator and metadata validation",
    "automod._AutoModerationActionBlockMessage": "Moderation configuration. Retain the action discriminator and metadata validation",
    "automod._AutoModerationActionMetadataAlert": "Action parameters, including a destination reference",
    "automod._AutoModerationActionMetadataCustomMessage": "Action parameters, including a destination reference",
    "automod._AutoModerationActionMetadataTimeout": "Action parameters, including a destination reference",
    "automod._AutoModerationActionTimeout": "Moderation configuration. Retain the action discriminator and metadata validation",
    "automod._AutoModerationTriggerMetadataKeyword": "Keyword and pattern filters",
    "automod._AutoModerationTriggerMetadataKeywordPreset": "Presets and filter exceptions",
    "automod._AutoModerationTriggerMetadataMentionLimit": "Mention limits and raid prevention",
    "channel.DefaultReaction": "Reaction and forum-label configuration",
    "channel.ForumTag": "Reaction and forum-label configuration",
    "components.ActionRow": "Component identity and layout containing presentation children",
    "components.ButtonComponent": "Button appearance, action identifier, destination and purchase reference",
    "components.ChannelSelectComponent": "Filters choices offered by a picker",
    "components.CheckboxComponent": "Form identifier and initial value",
    "components.CheckboxGroupComponent": "Form identifier and selection requirements",
    "components.ComponentBase": "Component identity and layout containing presentation children",
    "components.ContainerComponent": "Color and spoiler display",
    "components.FileComponent": "File size and spoiler display",
    "components.FileUploadComponent": "Upload form identifier and input limits",
    "components.LabelComponent": "Form instructions",
    "components.MediaGalleryComponent": "Component identity and layout containing presentation children",
    "components.MediaGalleryItem": "Caption and spoiler display",
    "components.MentionableSelectComponent": "Concrete input controls, option lists and defaults",
    "components.OptionBase": (
        "Labels, values, defaults and optional display emoji. The radio and checkbox aliases "
        "resolve to `OptionBase`"
    ),
    "components.RadioGroupComponent": "Form identifier and required input",
    "components.RoleSelectComponent": "Concrete input controls, option lists and defaults",
    "components.SectionComponent": "Component identity and layout containing presentation children",
    "components.SelectComponent": "Picker configuration and presentation",
    "components.SelectDefaultValues": (
        "A picker default references a resource. It grants no access. Preserve both required "
        "fields and the ID wire rule"
    ),
    "components.SelectMenu": "Choice filtering and required input",
    "components.SelectOption": (
        "Labels, values, defaults and optional display emoji. The radio and checkbox aliases "
        "resolve to `OptionBase`"
    ),
    "components.SeparatorComponent": "Layout",
    "components.StringSelectComponent": "Concrete input controls, option lists and defaults",
    "components.TextComponent": "Display text",
    "components.TextInput": "Input configuration and entered text",
    "components.ThumbnailComponent": "Image description and spoiler display",
    "components.UnfurledMediaItem": "Media location, attachment reference, dimensions and rendering state",
    "components.UserSelectComponent": "Concrete input controls, option lists and defaults",
    "embed.Embed": "Card text, color, timestamp and link",
    "embed.EmbedAuthor": (
        "Card attribution. Preserve the separate runtime recognition of an embedded user-shaped "
        "author"
    ),
    "embed.EmbedField": "Inline layout",
    "embed.EmbedFooter": "Footer text and artwork",
    "embed.EmbedMedia": "Media location and dimensions",
    "embed.EmbedProvider": (
        "Card attribution. Preserve the separate runtime recognition of an embedded user-shaped "
        "author"
    ),
    "emoji.PartialEmoji": "Nullable display reference without a user or member assertion",
    "guild.IncidentData": "Invite and DM suspension timestamps",
    "integration.IntegrationAccount": (
        "External account and application references. The live user is declared by "
        "`BaseIntegration`"
    ),
    "integration.PartialIntegration": (
        "External account and application references. The live user is declared by "
        "`BaseIntegration`"
    ),
    "interactions.ModalSubmitActionRowInteractionData": "Submitted form layout and values",
    "interactions.ModalSubmitCheckboxGroupInteractionData": "Submitted form choices",
    "interactions.ModalSubmitCheckboxInteractionData": "Submitted boolean choice",
    "interactions.ModalSubmitFileUploadInteractionData": "Submitted attachment choices",
    "interactions.ModalSubmitLabelInteractionData": "Submitted form layout and values",
    "interactions.ModalSubmitRadioGroupInteractionData": "Submitted form selection",
    "interactions.ModalSubmitSelectInteractionData": "Selected input values",
    "interactions.ModalSubmitTextDisplayInteractionData": "Displayed text",
    "interactions.ModalSubmitTextInputInteractionData": "Submitted text and field identifier",
    "interactions._BaseApplicationCommandInteractionDataOption": "Argument names and nested command inputs",
    "interactions._BaseValueApplicationCommandInteractionDataOption": "Input focus",
    "interactions._BooleanValueApplicationCommandInteractionDataOption": "Boolean argument",
    "interactions._CommandGroupApplicationCommandInteractionDataOption": "Argument names and nested command inputs",
    "interactions._IntegerValueApplicationCommandInteractionDataOption": "Integer argument",
    "interactions._NumberValueApplicationCommandInteractionDataOption": "Numeric argument",
    "interactions._SnowflakeValueApplicationCommandInteractionDataOption": "Resource selected as an argument",
    "interactions._StringValueApplicationCommandInteractionDataOption": "String argument",
    "message.Attachment": "File location, format, dimensions, duration, waveform and presentation",
    "message.CallMessage": "Call participants and end time",
    "message.GuildProductPurchase": "Subscription or product descriptions, without an actual member-role assignment",
    "message.MessageActivity": "Reaction totals and application activity",
    "message.PurchaseNotificationResponse": "Subscription or product descriptions, without an actual member-role assignment",
    "message.Reaction": "Counts, colors and the current user’s reaction state",
    "message.ReactionCountDetails": "Reaction totals and application activity",
    "message.RoleSubscriptionData": "Subscription or product descriptions, without an actual member-role assignment",
    "poll.Poll": "Voting layout, expiry and selection rules",
    "poll.PollAnswer": "Poll media and local answer totals. Preserve the count-ID representation",
    "poll.PollAnswerCount": "Poll media and local answer totals. Preserve the count-ID representation",
    "poll.PollAnswerWithID": "Poll-local answer identifier",
    "poll.PollMedia": "Answer or question text",
    "poll.PollResult": "Result finalization state",
    "role.RoleColours": "Display colors",
    "scheduled_event.EntityMetadata": "External location text",
    "sticker.StickerItem": "Display reference on a message",
    "user.Collectible": "Profile decoration and purchased appearance",
    "user.NameplateCollectible": "Profile decoration and purchased appearance",
    "user.PrimaryGuild": "Profile badge affiliation. Its identity reference is separately validated",
    "user.UserCollectibles": "Profile decoration and purchased appearance",
    "user._UserSKU": "Profile decoration and purchased appearance",
    "welcome_screen.WelcomeScreen": "Welcome text",
    "welcome_screen.WelcomeScreenChannel": "Channel guidance text",
}

_SDK_DESCRIPTIVE_BOUNDARIES = {
    "activity.Activity": (
        ("activity._BaseActivity",),
        (
            ("timestamps", True, ("object", "activity.ActivityTimestamps")),
            ("assets", True, ("object", "activity.ActivityAssets")),
            ("party", True, ("object", "activity.ActivityParty")),
            ("flags", True, ("int",)),
            ("emoji", True, ("union", ("object", "activity.ActivityEmoji"), ("null",))),
            ("secrets", True, ("object", "activity.ActivitySecrets")),
        ),
    ),
    "activity.ActivityEmoji": (
        (),
        (("name", False, ("str",)), ("id", True, ("union", ("str",), ("int",)))),
    ),
    "activity.ActivityParty": ((), (("id", True, ("str",)),)),
    "activity.ClientStatus": (
        (),
        (
            ("desktop", True, ("literal", "idle", "dnd", "online", "offline")),
            ("mobile", True, ("literal", "idle", "dnd", "online", "offline")),
            ("web", True, ("literal", "idle", "dnd", "online", "offline")),
        ),
    ),
    "activity.SendableActivity": (
        (),
        (("name", False, ("str",)), ("type", False, ("literal", 0, 1, 2, 4, 5))),
    ),
    "activity._BaseActivity": (("activity.SendableActivity",), ()),
    "appinfo.GatewayAppInfo": (
        (),
        (("id", False, ("union", ("str",), ("int",))), ("flags", False, ("int",))),
    ),
    "automod._AutoModerationActionAlert": (
        (),
        (
            ("type", False, ("literal", 2)),
            ("metadata", False, ("object", "automod._AutoModerationActionMetadataAlert")),
        ),
    ),
    "automod._AutoModerationActionBlockMessage": (
        (),
        (
            ("type", False, ("literal", 1)),
            ("metadata", True, ("object", "automod._AutoModerationActionMetadataCustomMessage")),
        ),
    ),
    "automod._AutoModerationActionMetadataAlert": (
        (),
        (("channel_id", False, ("union", ("str",), ("int",))),),
    ),
    "automod._AutoModerationActionTimeout": (
        (),
        (
            ("type", False, ("literal", 3)),
            ("metadata", False, ("object", "automod._AutoModerationActionMetadataTimeout")),
        ),
    ),
    "channel.ForumTag": (
        (),
        (("id", False, ("union", ("str",), ("int",))), ("name", False, ("str",))),
    ),
    "components.ActionRow": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 1)),
            (
                "components",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "components.ButtonComponent"),
                        ("object", "components.SelectMenu"),
                        ("object", "components.TextInput"),
                    ),
                ),
            ),
        ),
    ),
    "components.ButtonComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 2)),
            ("style", False, ("literal", 1, 2, 3, 4, 5, 6)),
            ("emoji", True, ("object", "emoji.PartialEmoji")),
        ),
    ),
    "components.ChannelSelectComponent": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 8)),
            ("default_values", True, ("array", ("object", "components.SelectDefaultValues"))),
        ),
    ),
    "components.CheckboxComponent": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 23)),),
    ),
    "components.CheckboxGroupComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 22)),
            ("options", True, ("array", ("object", "components.OptionBase"))),
        ),
    ),
    "components.ComponentBase": ((), (("id", True, ("int",)), ("type", False, ("int",)))),
    "components.ContainerComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 17)),
            (
                "components",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "components.ActionRow"),
                        ("object", "components.TextComponent"),
                        ("object", "components.MediaGalleryComponent"),
                        ("object", "components.FileComponent"),
                        ("object", "components.SectionComponent"),
                        ("object", "components.SeparatorComponent"),
                        ("object", "components.ThumbnailComponent"),
                    ),
                ),
            ),
        ),
    ),
    "components.FileComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 13)),
            ("file", False, ("object", "components.UnfurledMediaItem")),
            ("name", True, ("str",)),
        ),
    ),
    "components.FileUploadComponent": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 19)),),
    ),
    "components.LabelComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 18)),
            (
                "component",
                False,
                (
                    "union",
                    ("object", "components.TextInput"),
                    ("object", "components.SelectMenu"),
                    ("object", "components.FileUploadComponent"),
                    ("object", "components.RadioGroupComponent"),
                    ("object", "components.CheckboxGroupComponent"),
                    ("object", "components.CheckboxComponent"),
                ),
            ),
        ),
    ),
    "components.MediaGalleryComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 12)),
            ("items", False, ("array", ("object", "components.MediaGalleryItem"))),
        ),
    ),
    "components.MediaGalleryItem": (
        (),
        (("media", False, ("object", "components.UnfurledMediaItem")),),
    ),
    "components.MentionableSelectComponent": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 7)),
            ("default_values", True, ("array", ("object", "components.SelectDefaultValues"))),
        ),
    ),
    "components.RadioGroupComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 21)),
            ("options", True, ("array", ("object", "components.OptionBase"))),
        ),
    ),
    "components.RoleSelectComponent": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 6)),
            ("default_values", True, ("array", ("object", "components.SelectDefaultValues"))),
        ),
    ),
    "components.SectionComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 9)),
            (
                "components",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "components.TextComponent"),
                        ("object", "components.ButtonComponent"),
                    ),
                ),
            ),
            (
                "accessory",
                False,
                (
                    "union",
                    ("object", "components.ButtonComponent"),
                    ("object", "components.SelectMenu"),
                    ("object", "components.TextInput"),
                    ("object", "components.LabelComponent"),
                    ("object", "components.FileUploadComponent"),
                    ("object", "components.RadioGroupComponent"),
                    ("object", "components.CheckboxGroupComponent"),
                    ("object", "components.CheckboxComponent"),
                    ("object", "components.ActionRow"),
                    ("object", "components.TextComponent"),
                    ("object", "components.MediaGalleryComponent"),
                    ("object", "components.FileComponent"),
                    ("object", "components.SectionComponent"),
                    ("object", "components.SeparatorComponent"),
                    ("object", "components.ThumbnailComponent"),
                    ("object", "components.ContainerComponent"),
                ),
            ),
        ),
    ),
    "components.SelectComponent": (("components.ComponentBase",), ()),
    "components.SelectDefaultValues": (
        (),
        (("id", False, ("int",)), ("type", False, ("literal", "user", "role", "channel"))),
    ),
    "components.SelectMenu": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 3, 5, 6, 7, 8)),
            ("options", True, ("array", ("object", "components.SelectOption"))),
            ("default_values", True, ("array", ("object", "components.SelectDefaultValues"))),
        ),
    ),
    "components.SelectOption": (
        ("components.OptionBase",),
        (("emoji", True, ("object", "emoji.PartialEmoji")),),
    ),
    "components.SeparatorComponent": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 14)), ("spacing", True, ("literal", 1, 2))),
    ),
    "components.StringSelectComponent": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 3)),
            ("options", True, ("array", ("object", "components.SelectOption"))),
        ),
    ),
    "components.TextComponent": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 10)),),
    ),
    "components.TextInput": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 4)), ("style", False, ("literal", 1, 2))),
    ),
    "components.ThumbnailComponent": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 11)),
            ("media", False, ("object", "components.UnfurledMediaItem")),
        ),
    ),
    "components.UnfurledMediaItem": (
        (),
        (("loading_state", False, ("literal", 0, 1, 2, 3)), ("flags", True, ("int",))),
    ),
    "components.UserSelectComponent": (
        ("components.SelectComponent",),
        (
            ("type", False, ("literal", 5)),
            ("default_values", True, ("array", ("object", "components.SelectDefaultValues"))),
        ),
    ),
    "embed.Embed": (
        (),
        (
            (
                "type",
                True,
                ("literal", "rich", "image", "video", "gifv", "article", "link", "poll_result"),
            ),
            ("footer", True, ("object", "embed.EmbedFooter")),
            ("image", True, ("object", "embed.EmbedMedia")),
            ("thumbnail", True, ("object", "embed.EmbedMedia")),
            ("video", True, ("object", "embed.EmbedMedia")),
            ("provider", True, ("object", "embed.EmbedProvider")),
            ("author", True, ("object", "embed.EmbedAuthor")),
            ("fields", True, ("array", ("object", "embed.EmbedField"))),
            ("flags", True, ("int",)),
        ),
    ),
    "embed.EmbedAuthor": ((), (("name", False, ("str",)),)),
    "embed.EmbedField": ((), (("name", False, ("str",)),)),
    "embed.EmbedMedia": ((), (("flags", True, ("int",)),)),
    "embed.EmbedProvider": ((), (("name", True, ("str",)),)),
    "emoji.PartialEmoji": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",), ("null",))),
            ("name", False, ("union", ("str",), ("null",))),
        ),
    ),
    "integration.IntegrationAccount": ((), (("id", False, ("str",)), ("name", False, ("str",)))),
    "integration.PartialIntegration": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("type", False, ("literal", "twitch", "youtube", "discord", "guild_subscription")),
            ("account", False, ("object", "integration.IntegrationAccount")),
        ),
    ),
    "interactions.ModalSubmitActionRowInteractionData": (
        (),
        (
            ("type", False, ("literal", 1)),
            (
                "components",
                False,
                ("array", ("object", "interactions.ModalSubmitTextInputInteractionData")),
            ),
        ),
    ),
    "interactions.ModalSubmitCheckboxGroupInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 22)), ("id", False, ("int",))),
    ),
    "interactions.ModalSubmitCheckboxInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 23)), ("id", False, ("int",))),
    ),
    "interactions.ModalSubmitFileUploadInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 19)),),
    ),
    "interactions.ModalSubmitLabelInteractionData": (
        ("components.ComponentBase",),
        (
            ("type", False, ("literal", 18)),
            (
                "component",
                False,
                (
                    "union",
                    ("object", "interactions.ModalSubmitSelectInteractionData"),
                    ("object", "interactions.ModalSubmitTextInputInteractionData"),
                    ("object", "interactions.ModalSubmitFileUploadInteractionData"),
                    ("object", "interactions.ModalSubmitRadioGroupInteractionData"),
                    ("object", "interactions.ModalSubmitCheckboxGroupInteractionData"),
                    ("object", "interactions.ModalSubmitCheckboxInteractionData"),
                ),
            ),
        ),
    ),
    "interactions.ModalSubmitRadioGroupInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 21)), ("id", False, ("int",))),
    ),
    "interactions.ModalSubmitSelectInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 3, 5, 6, 7, 8)),),
    ),
    "interactions.ModalSubmitTextDisplayInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 10)),),
    ),
    "interactions.ModalSubmitTextInputInteractionData": (
        ("components.ComponentBase",),
        (("type", False, ("literal", 4)),),
    ),
    "interactions._BaseApplicationCommandInteractionDataOption": ((), (("name", False, ("str",)),)),
    "interactions._BaseValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseApplicationCommandInteractionDataOption",),
        (),
    ),
    "interactions._BooleanValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseValueApplicationCommandInteractionDataOption",),
        (("type", False, ("literal", 5)),),
    ),
    "interactions._CommandGroupApplicationCommandInteractionDataOption": (
        ("interactions._BaseApplicationCommandInteractionDataOption",),
        (
            ("type", False, ("literal", 1, 2)),
            (
                "options",
                False,
                (
                    "array",
                    (
                        "union",
                        (
                            "object",
                            "interactions._CommandGroupApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._StringValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._IntegerValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._BooleanValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._SnowflakeValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._NumberValueApplicationCommandInteractionDataOption",
                        ),
                    ),
                ),
            ),
        ),
    ),
    "interactions._IntegerValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseValueApplicationCommandInteractionDataOption",),
        (("type", False, ("literal", 4)),),
    ),
    "interactions._NumberValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseValueApplicationCommandInteractionDataOption",),
        (("type", False, ("literal", 10)),),
    ),
    "interactions._SnowflakeValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseValueApplicationCommandInteractionDataOption",),
        (("type", False, ("literal", 6, 7, 8, 9, 11)),),
    ),
    "interactions._StringValueApplicationCommandInteractionDataOption": (
        ("interactions._BaseValueApplicationCommandInteractionDataOption",),
        (("type", False, ("literal", 3)),),
    ),
    "message.Attachment": (
        (),
        (("id", False, ("union", ("str",), ("int",))), ("flags", True, ("int",))),
    ),
    "message.MessageActivity": ((), (("type", False, ("literal", 1, 2, 3, 5)),)),
    "message.PurchaseNotificationResponse": (
        (),
        (
            ("type", False, ("literal", 0)),
            (
                "guild_product_purchase",
                False,
                ("union", ("object", "message.GuildProductPurchase"), ("null",)),
            ),
        ),
    ),
    "message.Reaction": (
        (),
        (
            ("emoji", False, ("object", "emoji.PartialEmoji")),
            ("count_details", False, ("object", "message.ReactionCountDetails")),
        ),
    ),
    "poll.Poll": (
        (),
        (
            ("answers", False, ("array", ("object", "poll.PollAnswerWithID"))),
            ("layout_type", False, ("literal", 1)),
            ("question", False, ("object", "poll.PollMedia")),
            ("results", False, ("object", "poll.PollResult")),
        ),
    ),
    "poll.PollAnswer": ((), (("poll_media", False, ("object", "poll.PollMedia")),)),
    "poll.PollAnswerCount": ((), (("id", False, ("union", ("str",), ("int",))),)),
    "poll.PollAnswerWithID": (("poll.PollAnswer",), (("answer_id", False, ("int",)),)),
    "poll.PollMedia": (
        (),
        (("emoji", True, ("union", ("object", "emoji.PartialEmoji"), ("null",))),),
    ),
    "poll.PollResult": (
        (),
        (("answer_counts", False, ("array", ("object", "poll.PollAnswerCount"))),),
    ),
    "sticker.StickerItem": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("format_type", False, ("literal", 1, 2, 3, 4)),
        ),
    ),
    "user.Collectible": (("user._UserSKU",), ()),
    "user.NameplateCollectible": (("user.Collectible",), ()),
    "user.UserCollectibles": ((), (("nameplate", False, ("object", "user.NameplateCollectible")),)),
    "welcome_screen.WelcomeScreen": (
        (),
        (
            (
                "welcome_channels",
                False,
                ("array", ("object", "welcome_screen.WelcomeScreenChannel")),
            ),
        ),
    ),
    "welcome_screen.WelcomeScreenChannel": (
        (),
        (("channel_id", False, ("union", ("str",), ("int",))),),
    ),
}

_SDK_CARRYING_SHAPES = {
    "activity.PartialPresenceUpdate": (
        (),
        (
            ("user", False, ("object", "user.User")),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("status", False, ("literal", "idle", "dnd", "online", "offline")),
            ("activities", False, ("array", ("object", "activity.Activity"))),
            ("client_status", False, ("object", "activity.ClientStatus")),
        ),
    ),
    "appinfo.AppInfo": (
        ("appinfo.BaseAppInfo",),
        (
            ("owner", False, ("object", "user.User")),
            ("bot_public", False, ("bool",)),
            ("bot_require_code_grant", False, ("bool",)),
            ("team", True, ("object", "team.Team")),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("primary_sku_id", True, ("union", ("str",), ("int",))),
            ("slug", True, ("str",)),
            ("hook", True, ("bool",)),
            ("max_participants", True, ("int",)),
            ("tags", True, ("array", ("str",))),
            ("install_params", True, ("object", "appinfo.InstallParams")),
            ("custom_install_url", True, ("str",)),
            (
                "integration_types_config",
                True,
                ("map", ("literal", "0", "1"), ("object", "appinfo.AppIntegrationTypeConfig")),
            ),
        ),
    ),
    "appinfo.AppIntegrationTypeConfig": (
        (),
        (("oauth2_install_params", True, ("object", "appinfo.InstallParams")),),
    ),
    "appinfo.BaseAppInfo": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("verify_key", False, ("str",)),
            ("icon", False, ("union", ("str",), ("null",))),
            ("summary", False, ("str",)),
            ("description", False, ("str",)),
            ("flags", False, ("int",)),
            ("approximate_user_install_count", True, ("int",)),
            ("cover_image", True, ("str",)),
            ("terms_of_service_url", True, ("str",)),
            ("privacy_policy_url", True, ("str",)),
            ("rpc_origins", True, ("array", ("str",))),
            ("interactions_endpoint_url", True, ("union", ("str",), ("null",))),
            ("redirect_uris", True, ("array", ("str",))),
            ("role_connections_verification_url", True, ("union", ("str",), ("null",))),
        ),
    ),
    "appinfo.InstallParams": (
        (),
        (("scopes", False, ("array", ("str",))), ("permissions", False, ("str",))),
    ),
    "appinfo.PartialAppInfo": (
        ("appinfo.BaseAppInfo",),
        (
            ("hook", True, ("bool",)),
            ("max_participants", True, ("int",)),
            ("approximate_guild_count", True, ("int",)),
        ),
    ),
    "audit_log.AuditEntryInfo": (
        (),
        (
            ("delete_member_days", False, ("str",)),
            ("members_removed", False, ("str",)),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("message_id", False, ("union", ("str",), ("int",))),
            ("count", False, ("str",)),
            ("id", False, ("union", ("str",), ("int",))),
            ("type", False, ("literal", "0", "1")),
            ("role_name", False, ("str",)),
            ("application_id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("auto_moderation_rule_name", False, ("str",)),
            ("auto_moderation_rule_trigger_type", False, ("str",)),
            ("integration_type", False, ("str",)),
        ),
    ),
    "audit_log.AuditLogEntry": (
        (),
        (
            ("target_id", False, ("union", ("str",), ("null",))),
            ("user_id", False, ("union", ("str",), ("int",), ("null",))),
            ("id", False, ("union", ("str",), ("int",))),
            (
                "action_type",
                False,
                (
                    "literal",
                    1,
                    10,
                    11,
                    12,
                    13,
                    14,
                    15,
                    20,
                    21,
                    22,
                    23,
                    24,
                    25,
                    26,
                    27,
                    28,
                    30,
                    31,
                    32,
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
                    110,
                    111,
                    112,
                    121,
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
                ),
            ),
            (
                "changes",
                True,
                (
                    "array",
                    (
                        "union",
                        ("object", "audit_log._AuditLogChange_Str"),
                        ("object", "audit_log._AuditLogChange_AssetHash"),
                        ("object", "audit_log._AuditLogChange_Snowflake"),
                        ("object", "audit_log._AuditLogChange_Int"),
                        ("object", "audit_log._AuditLogChange_Float"),
                        ("object", "audit_log._AuditLogChange_Bool"),
                        ("object", "audit_log._AuditLogChange_ListRole"),
                        ("object", "audit_log._AuditLogChange_MFALevel"),
                        ("object", "audit_log._AuditLogChange_VerificationLevel"),
                        ("object", "audit_log._AuditLogChange_ExplicitContentFilter"),
                        ("object", "audit_log._AuditLogChange_DefaultMessageNotificationLevel"),
                        ("object", "audit_log._AuditLogChange_ChannelType"),
                        ("object", "audit_log._AuditLogChange_IntegrationExpireBehaviour"),
                        ("object", "audit_log._AuditLogChange_VideoQualityMode"),
                        ("object", "audit_log._AuditLogChange_Overwrites"),
                        ("object", "audit_log._AuditLogChange_PrivacyLevel"),
                        ("object", "audit_log._AuditLogChange_Status"),
                        ("object", "audit_log._AuditLogChange_EntityType"),
                        ("object", "audit_log._AuditLogChange_AppCommandPermissions"),
                        ("object", "audit_log._AuditLogChange_SnowflakeList"),
                        ("object", "audit_log._AuditLogChange_AvailableTags"),
                        ("object", "audit_log._AuditLogChange_DefaultReactionEmoji"),
                        ("object", "audit_log._AuditLogChange_TriggerMetadata"),
                        ("object", "audit_log._AuditLogChange_Prompts"),
                        ("object", "audit_log._AuditLogChange_Options"),
                        ("object", "audit_log._AuditLogChange_RoleColours"),
                    ),
                ),
            ),
            ("options", True, ("object", "audit_log.AuditEntryInfo")),
            ("reason", True, ("str",)),
        ),
    ),
    "audit_log._AuditLogChange_AppCommandPermissions": (
        (),
        (
            ("key", False, ("str",)),
            ("new_value", False, ("object", "command.ApplicationCommandPermissions")),
            ("old_value", False, ("object", "command.ApplicationCommandPermissions")),
        ),
    ),
    "audit_log._AuditLogChange_AssetHash": (
        (),
        (
            (
                "key",
                False,
                (
                    "literal",
                    "icon_hash",
                    "splash_hash",
                    "discovery_splash_hash",
                    "banner_hash",
                    "avatar_hash",
                    "asset",
                ),
            ),
            ("new_value", False, ("str",)),
            ("old_value", False, ("str",)),
        ),
    ),
    "audit_log._AuditLogChange_AvailableTags": (
        (),
        (
            ("key", False, ("literal", "available_tags")),
            ("new_value", False, ("array", ("object", "channel.ForumTag"))),
            ("old_value", False, ("array", ("object", "channel.ForumTag"))),
        ),
    ),
    "audit_log._AuditLogChange_Bool": (
        (),
        (
            (
                "key",
                False,
                (
                    "literal",
                    "widget_enabled",
                    "nsfw",
                    "hoist",
                    "mentionable",
                    "temporary",
                    "deaf",
                    "mute",
                    "nick",
                    "enabled_emoticons",
                    "region",
                    "rtc_region",
                    "available",
                    "archived",
                    "locked",
                    "enabled",
                    "single_select",
                    "required",
                    "in_onboarding",
                ),
            ),
            ("new_value", False, ("bool",)),
            ("old_value", False, ("bool",)),
        ),
    ),
    "audit_log._AuditLogChange_ChannelType": (
        (),
        (
            ("key", False, ("literal", "type")),
            (
                "new_value",
                False,
                ("union", ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16), ("literal", 10, 11, 12)),
            ),
            (
                "old_value",
                False,
                ("union", ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16), ("literal", 10, 11, 12)),
            ),
        ),
    ),
    "audit_log._AuditLogChange_DefaultMessageNotificationLevel": (
        (),
        (
            ("key", False, ("literal", "default_message_notifications")),
            ("new_value", False, ("literal", 0, 1)),
            ("old_value", False, ("literal", 0, 1)),
        ),
    ),
    "audit_log._AuditLogChange_DefaultReactionEmoji": (
        (),
        (
            ("key", False, ("literal", "default_reaction_emoji")),
            ("new_value", False, ("union", ("object", "channel.DefaultReaction"), ("null",))),
            ("old_value", False, ("union", ("object", "channel.DefaultReaction"), ("null",))),
        ),
    ),
    "audit_log._AuditLogChange_EntityType": (
        (),
        (
            ("key", False, ("literal", "entity_type")),
            ("new_value", False, ("literal", 1, 2, 3)),
            ("old_value", False, ("literal", 1, 2, 3)),
        ),
    ),
    "audit_log._AuditLogChange_ExplicitContentFilter": (
        (),
        (
            ("key", False, ("literal", "explicit_content_filter")),
            ("new_value", False, ("literal", 0, 1, 2)),
            ("old_value", False, ("literal", 0, 1, 2)),
        ),
    ),
    "audit_log._AuditLogChange_Float": (
        (),
        (
            ("key", False, ("literal", "volume")),
            ("new_value", False, ("float",)),
            ("old_value", False, ("float",)),
        ),
    ),
    "audit_log._AuditLogChange_Int": (
        (),
        (
            (
                "key",
                False,
                (
                    "literal",
                    "afk_timeout",
                    "prune_delete_days",
                    "position",
                    "bitrate",
                    "rate_limit_per_user",
                    "color",
                    "max_uses",
                    "max_age",
                    "user_limit",
                    "auto_archive_duration",
                    "default_auto_archive_duration",
                    "default_thread_rate_limit_per_user",
                    "communication_disabled_until",
                    "flags",
                ),
            ),
            ("new_value", False, ("int",)),
            ("old_value", False, ("int",)),
        ),
    ),
    "audit_log._AuditLogChange_IntegrationExpireBehaviour": (
        (),
        (
            ("key", False, ("literal", "expire_behavior")),
            ("new_value", False, ("literal", 0, 1)),
            ("old_value", False, ("literal", 0, 1)),
        ),
    ),
    "audit_log._AuditLogChange_ListRole": (
        (),
        (
            ("key", False, ("literal", "$add", "$remove")),
            ("new_value", False, ("array", ("object", "role.Role"))),
            ("old_value", False, ("array", ("object", "role.Role"))),
        ),
    ),
    "audit_log._AuditLogChange_MFALevel": (
        (),
        (
            ("key", False, ("literal", "mfa_level")),
            ("new_value", False, ("literal", 0, 1)),
            ("old_value", False, ("literal", 0, 1)),
        ),
    ),
    "audit_log._AuditLogChange_Options": (
        (),
        (
            ("key", False, ("literal", "options")),
            ("new_value", False, ("array", ("object", "onboarding.PromptOption"))),
            ("old_value", False, ("array", ("object", "onboarding.PromptOption"))),
        ),
    ),
    "audit_log._AuditLogChange_Overwrites": (
        (),
        (
            ("key", False, ("literal", "permission_overwrites")),
            ("new_value", False, ("array", ("object", "channel.PermissionOverwrite"))),
            ("old_value", False, ("array", ("object", "channel.PermissionOverwrite"))),
        ),
    ),
    "audit_log._AuditLogChange_PrivacyLevel": (
        (),
        (
            ("key", False, ("literal", "privacy_level")),
            ("new_value", False, ("literal", 2)),
            ("old_value", False, ("literal", 2)),
        ),
    ),
    "audit_log._AuditLogChange_Prompts": (
        (),
        (
            ("key", False, ("literal", "prompts")),
            ("new_value", False, ("array", ("object", "onboarding.Prompt"))),
            ("old_value", False, ("array", ("object", "onboarding.Prompt"))),
        ),
    ),
    "audit_log._AuditLogChange_RoleColours": (
        (),
        (
            ("key", False, ("literal", "colors")),
            ("new_value", False, ("object", "role.RoleColours")),
            ("old_value", False, ("object", "role.RoleColours")),
        ),
    ),
    "audit_log._AuditLogChange_Snowflake": (
        (),
        (
            (
                "key",
                False,
                (
                    "literal",
                    "id",
                    "owner_id",
                    "afk_channel_id",
                    "rules_channel_id",
                    "public_updates_channel_id",
                    "widget_channel_id",
                    "system_channel_id",
                    "application_id",
                    "channel_id",
                    "inviter_id",
                    "guild_id",
                    "user_id",
                    "sound_id",
                ),
            ),
            ("new_value", False, ("union", ("str",), ("int",))),
            ("old_value", False, ("union", ("str",), ("int",))),
        ),
    ),
    "audit_log._AuditLogChange_SnowflakeList": (
        (),
        (
            ("key", False, ("literal", "applied_tags", "default_channel_ids")),
            ("new_value", False, ("array", ("union", ("str",), ("int",)))),
            ("old_value", False, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "audit_log._AuditLogChange_Status": (
        (),
        (
            ("key", False, ("literal", "status")),
            ("new_value", False, ("literal", 1, 2, 3, 4)),
            ("old_value", False, ("literal", 1, 2, 3, 4)),
        ),
    ),
    "audit_log._AuditLogChange_Str": (
        (),
        (
            (
                "key",
                False,
                (
                    "literal",
                    "name",
                    "description",
                    "preferred_locale",
                    "vanity_url_code",
                    "topic",
                    "code",
                    "allow",
                    "deny",
                    "permissions",
                    "tags",
                    "unicode_emoji",
                    "emoji_name",
                    "title",
                ),
            ),
            ("new_value", False, ("str",)),
            ("old_value", False, ("str",)),
        ),
    ),
    "audit_log._AuditLogChange_TriggerMetadata": (
        (),
        (
            ("key", False, ("literal", "trigger_metadata")),
            (
                "new_value",
                False,
                (
                    "union",
                    ("object", "automod._AutoModerationTriggerMetadataKeyword"),
                    ("object", "automod._AutoModerationTriggerMetadataKeywordPreset"),
                    ("object", "automod._AutoModerationTriggerMetadataMentionLimit"),
                    ("object", "automod.Empty"),
                    ("null",),
                ),
            ),
            (
                "old_value",
                False,
                (
                    "union",
                    ("object", "automod._AutoModerationTriggerMetadataKeyword"),
                    ("object", "automod._AutoModerationTriggerMetadataKeywordPreset"),
                    ("object", "automod._AutoModerationTriggerMetadataMentionLimit"),
                    ("object", "automod.Empty"),
                    ("null",),
                ),
            ),
        ),
    ),
    "audit_log._AuditLogChange_VerificationLevel": (
        (),
        (
            ("key", False, ("literal", "verification_level")),
            ("new_value", False, ("literal", 0, 1, 2, 3, 4)),
            ("old_value", False, ("literal", 0, 1, 2, 3, 4)),
        ),
    ),
    "audit_log._AuditLogChange_VideoQualityMode": (
        (),
        (
            ("key", False, ("literal", "video_quality_mode")),
            ("new_value", False, ("literal", 1, 2)),
            ("old_value", False, ("literal", 1, 2)),
        ),
    ),
    "automod._AutoModerationRuleKeyword": (
        ("automod._BaseAutoModerationRule",),
        (
            ("trigger_type", False, ("literal", 1)),
            (
                "trigger_metadata",
                False,
                ("object", "automod._AutoModerationTriggerMetadataKeyword"),
            ),
        ),
    ),
    "automod._AutoModerationRuleKeywordPreset": (
        ("automod._BaseAutoModerationRule",),
        (
            ("trigger_type", False, ("literal", 4)),
            (
                "trigger_metadata",
                False,
                ("object", "automod._AutoModerationTriggerMetadataKeywordPreset"),
            ),
        ),
    ),
    "automod._AutoModerationRuleOther": (
        ("automod._BaseAutoModerationRule",),
        (("trigger_type", False, ("literal", 2, 3)),),
    ),
    "automod._BaseAutoModerationRule": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("creator_id", False, ("union", ("str",), ("int",))),
            ("event_type", False, ("literal", 1)),
            (
                "actions",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "automod._AutoModerationActionBlockMessage"),
                        ("object", "automod._AutoModerationActionAlert"),
                        ("object", "automod._AutoModerationActionTimeout"),
                    ),
                ),
            ),
            ("enabled", False, ("bool",)),
            ("exempt_roles", False, ("array", ("union", ("str",), ("int",)))),
            ("exempt_channels", False, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "channel.CategoryChannel": (("channel._BaseGuildChannel",), (("type", False, ("literal", 4)),)),
    "channel.DMChannel": (
        ("channel._BaseDMChannel",),
        (("recipients", False, ("array", ("object", "user.PartialUser"))),),
    ),
    "channel.ForumChannel": (("channel._BaseForumChannel",), (("type", False, ("literal", 15)),)),
    "channel.GroupDMChannel": (
        ("channel._BaseChannel",),
        (
            ("type", False, ("literal", 3)),
            ("icon", False, ("union", ("str",), ("null",))),
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("recipients", False, ("array", ("object", "user.PartialUser"))),
        ),
    ),
    "channel.InteractionDMChannel": (
        ("channel._BaseDMChannel",),
        (("recipients", True, ("array", ("object", "user.PartialUser"))),),
    ),
    "channel.MediaChannel": (("channel._BaseForumChannel",), (("type", False, ("literal", 16)),)),
    "channel.NewsChannel": (("channel._BaseTextChannel",), (("type", False, ("literal", 5)),)),
    "channel.PermissionOverwrite": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("type", False, ("literal", 0, 1)),
            ("allow", False, ("str",)),
            ("deny", False, ("str",)),
        ),
    ),
    "channel.StageChannel": (
        ("channel._BaseGuildChannel",),
        (
            ("type", False, ("literal", 13)),
            ("bitrate", False, ("int",)),
            ("user_limit", False, ("int",)),
            ("rtc_region", True, ("union", ("str",), ("null",))),
            ("topic", True, ("str",)),
        ),
    ),
    "channel.StageInstance": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("topic", False, ("str",)),
            ("privacy_level", False, ("literal", 2)),
            ("discoverable_disabled", False, ("bool",)),
            ("guild_scheduled_event_id", False, ("union", ("int",), ("null",))),
        ),
    ),
    "channel.TextChannel": (("channel._BaseTextChannel",), (("type", False, ("literal", 0)),)),
    "channel.ThreadChannel": (
        ("channel._BaseChannel",),
        (
            ("type", False, ("literal", 10, 11, 12)),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("parent_id", False, ("union", ("str",), ("int",))),
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("nsfw", False, ("bool",)),
            ("last_message_id", False, ("union", ("str",), ("int",), ("null",))),
            ("rate_limit_per_user", False, ("int",)),
            ("message_count", False, ("int",)),
            ("member_count", False, ("int",)),
            ("total_message_sent", False, ("int",)),
            ("thread_metadata", False, ("object", "threads.ThreadMetadata")),
            ("member", True, ("object", "threads.ThreadMember")),
            ("owner_id", True, ("union", ("str",), ("int",))),
            ("rate_limit_per_user", True, ("int",)),
            ("last_message_id", True, ("union", ("str",), ("int",), ("null",))),
            ("last_pin_timestamp", True, ("str",)),
            ("flags", True, ("int",)),
            ("applied_tags", True, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "channel.VoiceChannel": (
        ("channel._BaseTextChannel",),
        (
            ("type", False, ("literal", 2)),
            ("bitrate", False, ("int",)),
            ("user_limit", False, ("int",)),
            ("rtc_region", True, ("union", ("str",), ("null",))),
            ("video_quality_mode", True, ("literal", 1, 2)),
        ),
    ),
    "channel.VoiceChannelEffect": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("emoji", True, ("union", ("object", "emoji.PartialEmoji"), ("null",))),
            ("animation_type", True, ("literal", 0, 1)),
            ("animation_id", True, ("int",)),
            ("sound_id", True, ("union", ("int",), ("str",))),
            ("sound_volume", True, ("float",)),
        ),
    ),
    "channel._BaseChannel": (
        (),
        (("id", False, ("union", ("str",), ("int",))), ("name", False, ("str",))),
    ),
    "channel._BaseDMChannel": (
        ("channel._BaseChannel",),
        (
            ("type", False, ("literal", 1)),
            ("last_message_id", False, ("union", ("str",), ("int",), ("null",))),
        ),
    ),
    "channel._BaseForumChannel": (
        ("channel._BaseTextChannel",),
        (
            ("available_tags", False, ("array", ("object", "channel.ForumTag"))),
            (
                "default_reaction_emoji",
                False,
                ("union", ("object", "channel.DefaultReaction"), ("null",)),
            ),
            ("default_sort_order", False, ("union", ("literal", 0, 1), ("null",))),
            ("default_forum_layout", True, ("literal", 0, 1, 2)),
            ("flags", True, ("int",)),
        ),
    ),
    "channel._BaseGuildChannel": (
        ("channel._BaseChannel",),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("position", False, ("int",)),
            ("permission_overwrites", False, ("array", ("object", "channel.PermissionOverwrite"))),
            ("nsfw", False, ("bool",)),
            ("parent_id", False, ("union", ("str",), ("int",), ("null",))),
        ),
    ),
    "channel._BaseTextChannel": (
        ("channel._BaseGuildChannel",),
        (
            ("topic", True, ("str",)),
            ("last_message_id", True, ("union", ("str",), ("int",), ("null",))),
            ("last_pin_timestamp", True, ("str",)),
            ("rate_limit_per_user", True, ("int",)),
            ("default_thread_rate_limit_per_user", True, ("int",)),
            ("default_auto_archive_duration", True, ("literal", 60, 1440, 4320, 10080)),
        ),
    ),
    "command.ApplicationCommandPermissions": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("type", False, ("literal", 1, 2, 3)),
            ("permission", False, ("bool",)),
        ),
    ),
    "command.GuildApplicationCommandPermissions": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("application_id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("permissions", False, ("array", ("object", "command.ApplicationCommandPermissions"))),
        ),
    ),
    "emoji.Emoji": (
        ("emoji.PartialEmoji",),
        (
            ("roles", True, ("array", ("union", ("str",), ("int",)))),
            ("user", True, ("object", "user.User")),
            ("require_colons", True, ("bool",)),
            ("managed", True, ("bool",)),
            ("animated", True, ("bool",)),
            ("available", True, ("bool",)),
        ),
    ),
    "gateway.AutoModerationActionExecution": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            (
                "action",
                False,
                (
                    "union",
                    ("object", "automod._AutoModerationActionBlockMessage"),
                    ("object", "automod._AutoModerationActionAlert"),
                    ("object", "automod._AutoModerationActionTimeout"),
                ),
            ),
            ("rule_id", False, ("union", ("str",), ("int",))),
            ("rule_trigger_type", False, ("literal", 1, 2, 3, 4)),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("channel_id", True, ("union", ("str",), ("int",))),
            ("message_id", True, ("union", ("str",), ("int",))),
            ("alert_system_message_id", True, ("union", ("str",), ("int",))),
            ("content", False, ("str",)),
            ("matched_keyword", False, ("union", ("str",), ("null",))),
            ("matched_content", False, ("union", ("str",), ("null",))),
        ),
    ),
    "gateway.ChannelPinsUpdateEvent": (
        (),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("last_pin_timestamp", True, ("union", ("str",), ("null",))),
        ),
    ),
    "gateway.GuildAuditLogEntryCreate": (
        ("audit_log.AuditLogEntry",),
        (("guild_id", False, ("union", ("str",), ("int",))),),
    ),
    "gateway.GuildEmojisUpdateEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("emojis", False, ("array", ("object", "emoji.Emoji"))),
        ),
    ),
    "gateway.GuildIntegrationsUpdateEvent": (
        (),
        (("guild_id", False, ("union", ("str",), ("int",))),),
    ),
    "gateway.GuildMemberAddEvent": (
        ("member.MemberWithUser",),
        (("guild_id", False, ("union", ("str",), ("int",))),),
    ),
    "gateway.GuildMemberRemoveEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("user", False, ("object", "user.User")),
        ),
    ),
    "gateway.GuildMemberUpdateEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("roles", False, ("array", ("union", ("str",), ("int",)))),
            ("user", False, ("object", "user.User")),
            ("avatar", False, ("union", ("str",), ("null",))),
            ("joined_at", False, ("union", ("str",), ("null",))),
            ("flags", False, ("int",)),
            ("nick", True, ("str",)),
            ("premium_since", True, ("union", ("str",), ("null",))),
            ("deaf", True, ("bool",)),
            ("mute", True, ("bool",)),
            ("pending", True, ("bool",)),
            ("communication_disabled_until", True, ("str",)),
            ("avatar_decoration_data", True, ("object", "user._UserSKU")),
        ),
    ),
    "gateway.GuildMembersChunkEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("members", False, ("array", ("object", "member.MemberWithUser"))),
            ("chunk_index", False, ("int",)),
            ("chunk_count", False, ("int",)),
            ("not_found", True, ("array", ("union", ("str",), ("int",)))),
            ("presences", True, ("array", ("object", "activity.PartialPresenceUpdate"))),
            ("nonce", True, ("str",)),
        ),
    ),
    "gateway.GuildRoleDeleteEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("role_id", False, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.GuildSoundBoardSoundDeleteEvent": (
        (),
        (
            ("sound_id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.GuildSoundBoardSoundsUpdateEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("soundboard_sounds", False, ("array", ("object", "soundboard.SoundboardSound"))),
        ),
    ),
    "gateway.GuildStickersUpdateEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("stickers", False, ("array", ("object", "sticker.GuildSticker"))),
        ),
    ),
    "gateway.IntegrationDeleteEvent": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("application_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.InviteCreateEvent": (
        (),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("code", False, ("str",)),
            ("created_at", False, ("str",)),
            ("max_age", False, ("int",)),
            ("expires_at", False, ("union", ("str",), ("null",))),
            ("max_uses", False, ("int",)),
            ("temporary", False, ("bool",)),
            ("uses", False, ("literal", 0)),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("inviter", True, ("object", "user.User")),
            ("target_type", True, ("literal", 1, 2)),
            ("target_user", True, ("object", "user.User")),
            ("target_application", True, ("object", "appinfo.PartialAppInfo")),
        ),
    ),
    "gateway.InviteDeleteEvent": (
        (),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("code", False, ("str",)),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.MessageDeleteBulkEvent": (
        (),
        (
            ("ids", False, ("array", ("union", ("str",), ("int",)))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.MessageDeleteEvent": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.MessageReactionAddEvent": (
        (),
        (
            ("user_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("message_id", False, ("union", ("str",), ("int",))),
            ("emoji", False, ("object", "emoji.PartialEmoji")),
            ("member", True, ("object", "member.MemberWithUser")),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("message_author_id", True, ("union", ("str",), ("int",))),
            ("burst", False, ("bool",)),
            ("burst_colors", True, ("array", ("str",))),
            ("type", False, ("literal", 0, 1)),
        ),
    ),
    "gateway.MessageReactionRemoveAllEvent": (
        (),
        (
            ("message_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.MessageReactionRemoveEmojiEvent": (
        (),
        (
            ("emoji", False, ("object", "emoji.PartialEmoji")),
            ("message_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway.MessageReactionRemoveEvent": (
        (),
        (
            ("user_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("message_id", False, ("union", ("str",), ("int",))),
            ("emoji", False, ("object", "emoji.PartialEmoji")),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("burst", False, ("bool",)),
            ("type", False, ("literal", 0, 1)),
        ),
    ),
    "gateway.PollVoteActionEvent": (
        (),
        (
            ("user_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("message_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("answer_id", False, ("int",)),
        ),
    ),
    "gateway.ReadyEvent": (
        (),
        (
            ("v", False, ("int",)),
            ("user", False, ("object", "user.User")),
            ("guilds", False, ("array", ("object", "guild.UnavailableGuild"))),
            ("session_id", False, ("str",)),
            ("resume_gateway_url", False, ("str",)),
            ("shard", False, ("array", ("int",))),
            ("application", False, ("object", "appinfo.GatewayAppInfo")),
        ),
    ),
    "gateway.ThreadCreateEvent": (
        ("threads.Thread",),
        (
            ("newly_created", True, ("bool",)),
            ("members", True, ("array", ("object", "threads.ThreadMember"))),
        ),
    ),
    "gateway.ThreadDeleteEvent": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("parent_id", False, ("union", ("str",), ("int",))),
            (
                "type",
                False,
                ("union", ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16), ("literal", 10, 11, 12)),
            ),
        ),
    ),
    "gateway.ThreadListSyncEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("threads", False, ("array", ("object", "threads.Thread"))),
            ("members", False, ("array", ("object", "threads.ThreadMember"))),
            ("channel_ids", True, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "gateway.ThreadMemberUpdate": (
        ("threads.ThreadMember",),
        (("guild_id", False, ("union", ("str",), ("int",))),),
    ),
    "gateway.ThreadMembersUpdate": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("member_count", False, ("int",)),
            ("added_members", True, ("array", ("object", "threads.ThreadMember"))),
            ("removed_member_ids", True, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "gateway.TypingStartEvent": (
        (),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("timestamp", False, ("int",)),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("member", True, ("object", "member.MemberWithUser")),
        ),
    ),
    "gateway.VoiceServerUpdateEvent": (
        (),
        (
            ("token", False, ("str",)),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("endpoint", False, ("union", ("str",), ("null",))),
        ),
    ),
    "gateway.WebhooksUpdateEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway._ChannelEvent": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            (
                "type",
                False,
                ("union", ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16), ("literal", 10, 11, 12)),
            ),
        ),
    ),
    "gateway._GuildBanEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("user", False, ("object", "user.User")),
        ),
    ),
    "gateway._GuildRoleEvent": (
        (),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("role", False, ("object", "role.Role")),
        ),
    ),
    "gateway._GuildScheduledEventUsersEvent": (
        (),
        (
            ("guild_scheduled_event_id", False, ("union", ("str",), ("int",))),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
        ),
    ),
    "gateway._IntegrationEvent": (
        ("integration.BaseIntegration",),
        (
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("role_id", True, ("union", ("str",), ("int",), ("null",))),
            ("enable_emoticons", True, ("bool",)),
            ("subscriber_count", True, ("int",)),
            ("revoked", True, ("bool",)),
            ("application", True, ("object", "integration.IntegrationApplication")),
        ),
    ),
    "guild.Guild": (
        ("guild._BaseGuildPreview",),
        (
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("region", False, ("str",)),
            ("afk_channel_id", False, ("union", ("str",), ("int",), ("null",))),
            ("afk_timeout", False, ("int",)),
            ("verification_level", False, ("literal", 0, 1, 2, 3, 4)),
            ("default_message_notifications", False, ("literal", 0, 1)),
            ("explicit_content_filter", False, ("literal", 0, 1, 2)),
            ("roles", False, ("array", ("object", "role.Role"))),
            ("mfa_level", False, ("literal", 0, 1)),
            ("nsfw_level", False, ("literal", 0, 1, 2, 3)),
            ("application_id", False, ("union", ("str",), ("int",), ("null",))),
            ("system_channel_id", False, ("union", ("str",), ("int",), ("null",))),
            ("system_channel_flags", False, ("int",)),
            ("rules_channel_id", False, ("union", ("str",), ("int",), ("null",))),
            ("vanity_url_code", False, ("union", ("str",), ("null",))),
            ("banner", False, ("union", ("str",), ("null",))),
            ("premium_tier", False, ("literal", 0, 1, 2, 3)),
            ("preferred_locale", False, ("str",)),
            ("public_updates_channel_id", False, ("union", ("str",), ("int",), ("null",))),
            ("stickers", False, ("array", ("object", "sticker.GuildSticker"))),
            ("stage_instances", False, ("array", ("object", "channel.StageInstance"))),
            (
                "guild_scheduled_events",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "scheduled_event.StageInstanceScheduledEvent"),
                        ("object", "scheduled_event.VoiceScheduledEvent"),
                        ("object", "scheduled_event.ExternalScheduledEvent"),
                    ),
                ),
            ),
            ("icon_hash", True, ("union", ("str",), ("null",))),
            ("owner", True, ("bool",)),
            ("permissions", True, ("str",)),
            ("widget_enabled", True, ("bool",)),
            ("widget_channel_id", True, ("union", ("str",), ("int",), ("null",))),
            ("joined_at", True, ("union", ("str",), ("null",))),
            ("large", True, ("bool",)),
            ("member_count", True, ("int",)),
            ("voice_states", True, ("array", ("object", "voice.GuildVoiceState"))),
            ("members", True, ("array", ("object", "member.Member"))),
            (
                "channels",
                True,
                (
                    "array",
                    (
                        "union",
                        ("object", "channel.TextChannel"),
                        ("object", "channel.NewsChannel"),
                        ("object", "channel.VoiceChannel"),
                        ("object", "channel.CategoryChannel"),
                        ("object", "channel.StageChannel"),
                        ("object", "channel.ThreadChannel"),
                        ("object", "channel.ForumChannel"),
                        ("object", "channel.MediaChannel"),
                    ),
                ),
            ),
            ("presences", True, ("array", ("object", "activity.PartialPresenceUpdate"))),
            ("threads", True, ("array", ("object", "threads.Thread"))),
            ("max_presences", True, ("union", ("int",), ("null",))),
            ("max_members", True, ("int",)),
            ("premium_subscription_count", True, ("int",)),
            ("max_video_channel_users", True, ("int",)),
            ("soundboard_sounds", True, ("array", ("object", "soundboard.SoundboardSound"))),
        ),
    ),
    "guild.UnavailableGuild": (
        (),
        (("id", False, ("union", ("str",), ("int",))), ("unavailable", True, ("bool",))),
    ),
    "guild._BaseGuildPreview": (
        ("guild.UnavailableGuild",),
        (
            ("name", False, ("str",)),
            ("icon", False, ("union", ("str",), ("null",))),
            ("splash", False, ("union", ("str",), ("null",))),
            ("discovery_splash", False, ("union", ("str",), ("null",))),
            ("emojis", False, ("array", ("object", "emoji.Emoji"))),
            ("stickers", False, ("array", ("object", "sticker.GuildSticker"))),
            (
                "features",
                False,
                (
                    "array",
                    (
                        "literal",
                        "ANIMATED_BANNER",
                        "ANIMATED_ICON",
                        "APPLICATION_COMMAND_PERMISSIONS_V2",
                        "AUTO_MODERATION",
                        "BANNER",
                        "COMMUNITY",
                        "CREATOR_MONETIZABLE_PROVISIONAL",
                        "CREATOR_STORE_PAGE",
                        "DEVELOPER_SUPPORT_SERVER",
                        "DISCOVERABLE",
                        "FEATURABLE",
                        "INVITE_SPLASH",
                        "INVITES_DISABLED",
                        "MEMBER_VERIFICATION_GATE_ENABLED",
                        "MONETIZATION_ENABLED",
                        "MORE_EMOJI",
                        "MORE_STICKERS",
                        "NEWS",
                        "PARTNERED",
                        "PREVIEW_ENABLED",
                        "ROLE_ICONS",
                        "ROLE_SUBSCRIPTIONS_AVAILABLE_FOR_PURCHASE",
                        "ROLE_SUBSCRIPTIONS_ENABLED",
                        "TICKETED_EVENTS_ENABLED",
                        "VANITY_URL",
                        "VERIFIED",
                        "VIP_REGIONS",
                        "WELCOME_SCREEN_ENABLED",
                        "ENHANCED_ROLE_COLORS",
                        "RAID_ALERTS_DISABLED",
                        "SOUNDBOARD",
                        "MORE_SOUNDBOARD",
                        "GUESTS_ENABLED",
                        "GUILD_TAGS",
                    ),
                ),
            ),
            ("description", False, ("union", ("str",), ("null",))),
            ("incidents_data", False, ("union", ("object", "guild.IncidentData"), ("null",))),
        ),
    ),
    "integration.BaseIntegration": (
        ("integration.PartialIntegration",),
        (
            ("enabled", False, ("bool",)),
            ("syncing", False, ("bool",)),
            ("synced_at", False, ("str",)),
            ("user", False, ("object", "user.User")),
            ("expire_behavior", False, ("literal", 0, 1)),
            ("expire_grace_period", False, ("int",)),
        ),
    ),
    "integration.IntegrationApplication": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("icon", False, ("union", ("str",), ("null",))),
            ("description", False, ("str",)),
            ("summary", False, ("str",)),
            ("bot", True, ("object", "user.User")),
        ),
    ),
    "interactions.ApplicationCommandInteraction": (
        ("interactions._BaseInteraction",),
        (
            ("type", False, ("literal", 2, 4)),
            (
                "data",
                False,
                (
                    "union",
                    ("object", "interactions.ChatInputApplicationCommandInteractionData"),
                    ("object", "interactions.UserApplicationCommandInteractionData"),
                    ("object", "interactions.MessageApplicationCommandInteractionData"),
                ),
            ),
        ),
    ),
    "interactions.ButtonMessageComponentInteractionData": (
        ("interactions._BaseMessageComponentInteractionData",),
        (("component_type", False, ("literal", 2)),),
    ),
    "interactions.ChatInputApplicationCommandInteractionData": (
        ("interactions._BaseApplicationCommandInteractionData",),
        (
            ("type", True, ("literal", 1)),
            (
                "options",
                True,
                (
                    "array",
                    (
                        "union",
                        (
                            "object",
                            "interactions._CommandGroupApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._StringValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._IntegerValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._BooleanValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._SnowflakeValueApplicationCommandInteractionDataOption",
                        ),
                        (
                            "object",
                            "interactions._NumberValueApplicationCommandInteractionDataOption",
                        ),
                    ),
                ),
            ),
        ),
    ),
    "interactions.MessageApplicationCommandInteractionData": (
        ("interactions._BaseNonChatInputApplicationCommandInteractionData",),
        (("type", False, ("literal", 3)),),
    ),
    "interactions.MessageApplicationCommandMessageInteractionMetadata": (
        ("interactions._ApplicationCommandMessageInteractionMetadata",),
        (("target_message_id", False, ("union", ("str",), ("int",))),),
    ),
    "interactions.MessageComponentInteraction": (
        ("interactions._BaseInteraction",),
        (
            ("type", False, ("literal", 3)),
            (
                "data",
                False,
                (
                    "union",
                    ("object", "interactions.ButtonMessageComponentInteractionData"),
                    ("object", "interactions.SelectMessageComponentInteractionData"),
                ),
            ),
        ),
    ),
    "interactions.MessageComponentMessageInteractionMetadata": (
        ("interactions._MessageInteractionMetadata",),
        (
            ("type", False, ("literal", 3)),
            ("interacted_message_id", False, ("union", ("str",), ("int",))),
        ),
    ),
    "interactions.MessageInteraction": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("type", False, ("literal", 1, 2, 3, 4, 5)),
            ("name", False, ("str",)),
            ("user", False, ("object", "user.User")),
            ("member", True, ("object", "member.Member")),
        ),
    ),
    "interactions.ModalSubmitInteraction": (
        ("interactions._BaseInteraction",),
        (
            ("type", False, ("literal", 5)),
            ("data", False, ("object", "interactions.ModalSubmitInteractionData")),
        ),
    ),
    "interactions.ModalSubmitInteractionData": (
        (),
        (
            ("custom_id", False, ("str",)),
            (
                "components",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "interactions.ModalSubmitActionRowInteractionData"),
                        ("object", "interactions.ModalSubmitTextDisplayInteractionData"),
                        ("object", "interactions.ModalSubmitLabelInteractionData"),
                    ),
                ),
            ),
            ("resolved", True, ("object", "interactions.ResolvedData")),
        ),
    ),
    "interactions.ModalSubmitMessageInteractionMetadata": (
        ("interactions._MessageInteractionMetadata",),
        (
            ("type", False, ("literal", 5)),
            (
                "triggering_interaction_metadata",
                False,
                (
                    "union",
                    ("object", "interactions._ApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.UserApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.MessageApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.MessageComponentMessageInteractionMetadata"),
                ),
            ),
        ),
    ),
    "interactions.PartialChannel": (
        ("interactions._BasePartialChannel",),
        (
            ("type", False, ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16)),
            ("topic", True, ("str",)),
            ("position", False, ("int",)),
            ("nsfw", False, ("bool",)),
            ("flags", False, ("int",)),
            ("rate_limit_per_user", False, ("int",)),
            ("parent_id", False, ("union", ("str",), ("int",), ("null",))),
            ("last_message_id", False, ("union", ("str",), ("int",), ("null",))),
            ("last_pin_timestamp", True, ("str",)),
        ),
    ),
    "interactions.PartialInteractionGuild": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("locale", False, ("str",)),
            (
                "features",
                False,
                (
                    "array",
                    (
                        "literal",
                        "ANIMATED_BANNER",
                        "ANIMATED_ICON",
                        "APPLICATION_COMMAND_PERMISSIONS_V2",
                        "AUTO_MODERATION",
                        "BANNER",
                        "COMMUNITY",
                        "CREATOR_MONETIZABLE_PROVISIONAL",
                        "CREATOR_STORE_PAGE",
                        "DEVELOPER_SUPPORT_SERVER",
                        "DISCOVERABLE",
                        "FEATURABLE",
                        "INVITE_SPLASH",
                        "INVITES_DISABLED",
                        "MEMBER_VERIFICATION_GATE_ENABLED",
                        "MONETIZATION_ENABLED",
                        "MORE_EMOJI",
                        "MORE_STICKERS",
                        "NEWS",
                        "PARTNERED",
                        "PREVIEW_ENABLED",
                        "ROLE_ICONS",
                        "ROLE_SUBSCRIPTIONS_AVAILABLE_FOR_PURCHASE",
                        "ROLE_SUBSCRIPTIONS_ENABLED",
                        "TICKETED_EVENTS_ENABLED",
                        "VANITY_URL",
                        "VERIFIED",
                        "VIP_REGIONS",
                        "WELCOME_SCREEN_ENABLED",
                        "ENHANCED_ROLE_COLORS",
                        "RAID_ALERTS_DISABLED",
                        "SOUNDBOARD",
                        "MORE_SOUNDBOARD",
                        "GUESTS_ENABLED",
                        "GUILD_TAGS",
                    ),
                ),
            ),
        ),
    ),
    "interactions.PartialThread": (
        ("interactions._BasePartialChannel",),
        (
            ("type", False, ("literal", 10, 11, 12)),
            ("thread_metadata", False, ("object", "threads.ThreadMetadata")),
            ("parent_id", False, ("union", ("str",), ("int",))),
            ("applied_tags", True, ("array", ("union", ("str",), ("int",)))),
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("message_count", False, ("int",)),
            ("member_count", False, ("int",)),
            ("rate_limit_per_user", False, ("int",)),
            ("last_message_id", True, ("union", ("str",), ("int",), ("null",))),
            ("flags", True, ("int",)),
            ("total_message_sent", False, ("int",)),
        ),
    ),
    "interactions.PingInteraction": (
        ("interactions._BaseInteraction",),
        (("type", False, ("literal", 1)),),
    ),
    "interactions.ResolvedData": (
        (),
        (
            ("users", True, ("map", ("str",), ("object", "user.User"))),
            ("members", True, ("map", ("str",), ("object", "member.Member"))),
            ("roles", True, ("map", ("str",), ("object", "role.Role"))),
            (
                "channels",
                True,
                (
                    "map",
                    ("str",),
                    (
                        "union",
                        ("object", "interactions.PartialChannel"),
                        ("object", "interactions.PartialThread"),
                    ),
                ),
            ),
            ("messages", True, ("map", ("str",), ("object", "message.Message"))),
            ("attachments", True, ("map", ("str",), ("object", "message.Attachment"))),
        ),
    ),
    "interactions.SelectMessageComponentInteractionData": (
        ("interactions._BaseMessageComponentInteractionData",),
        (
            ("component_type", False, ("literal", 3, 5, 6, 7, 8)),
            ("values", False, ("array", ("str",))),
            ("resolved", True, ("object", "interactions.ResolvedData")),
        ),
    ),
    "interactions.UserApplicationCommandInteractionData": (
        ("interactions._BaseNonChatInputApplicationCommandInteractionData",),
        (("type", False, ("literal", 2)),),
    ),
    "interactions.UserApplicationCommandMessageInteractionMetadata": (
        ("interactions._ApplicationCommandMessageInteractionMetadata",),
        (("target_user", False, ("object", "user.User")),),
    ),
    "interactions._ApplicationCommandMessageInteractionMetadata": (
        ("interactions._MessageInteractionMetadata",),
        (("type", False, ("literal", 2)),),
    ),
    "interactions._BaseApplicationCommandInteractionData": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("resolved", True, ("object", "interactions.ResolvedData")),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "interactions._BaseInteraction": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("application_id", False, ("union", ("str",), ("int",))),
            ("token", False, ("str",)),
            ("version", False, ("literal", 1)),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("guild", True, ("object", "interactions.PartialInteractionGuild")),
            ("channel_id", True, ("union", ("str",), ("int",))),
            (
                "channel",
                False,
                (
                    "union",
                    ("object", "channel.TextChannel"),
                    ("object", "channel.NewsChannel"),
                    ("object", "channel.VoiceChannel"),
                    ("object", "channel.CategoryChannel"),
                    ("object", "channel.StageChannel"),
                    ("object", "channel.ThreadChannel"),
                    ("object", "channel.ForumChannel"),
                    ("object", "channel.MediaChannel"),
                    ("object", "channel.InteractionDMChannel"),
                    ("object", "channel.GroupDMChannel"),
                ),
            ),
            ("app_permissions", True, ("str",)),
            ("locale", True, ("str",)),
            ("guild_locale", True, ("str",)),
            ("entitlement_sku_ids", True, ("array", ("union", ("str",), ("int",)))),
            ("entitlements", True, ("array", ("object", "sku.Entitlement"))),
            (
                "authorizing_integration_owners",
                False,
                ("map", ("literal", "0", "1"), ("union", ("str",), ("int",))),
            ),
            ("context", True, ("literal", 0, 1, 2)),
            ("attachment_size_limit", False, ("int",)),
        ),
    ),
    "interactions._BaseMessageComponentInteractionData": ((), (("custom_id", False, ("str",)),)),
    "interactions._BaseNonChatInputApplicationCommandInteractionData": (
        ("interactions._BaseApplicationCommandInteractionData",),
        (("target_id", False, ("union", ("str",), ("int",))),),
    ),
    "interactions._BasePartialChannel": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("permissions", False, ("str",)),
        ),
    ),
    "interactions._MessageInteractionMetadata": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("user", False, ("object", "user.User")),
            (
                "authorizing_integration_owners",
                False,
                ("map", ("literal", "0", "1"), ("union", ("str",), ("int",))),
            ),
            ("original_response_message_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "member.Member": (
        ("member.PartialMember",),
        (
            ("avatar", True, ("str",)),
            ("user", True, ("object", "user.User")),
            ("nick", True, ("str",)),
            ("premium_since", True, ("union", ("str",), ("null",))),
            ("pending", True, ("bool",)),
            ("permissions", True, ("str",)),
            ("communication_disabled_until", True, ("str",)),
            ("banner", True, ("union", ("str",), ("null",))),
            ("avatar_decoration_data", True, ("object", "user._UserSKU")),
        ),
    ),
    "member.MemberWithUser": (
        ("member._OptionalMemberWithUser",),
        (("user", False, ("object", "user.User")),),
    ),
    "member.PartialMember": (
        (),
        (
            ("roles", False, ("array", ("union", ("str",), ("int",)))),
            ("joined_at", False, ("union", ("str",), ("null",))),
            ("deaf", False, ("bool",)),
            ("mute", False, ("bool",)),
            ("flags", False, ("int",)),
        ),
    ),
    "member.UserWithMember": (
        ("user.User",),
        (("member", True, ("object", "member._OptionalMemberWithUser")),),
    ),
    "member._OptionalMemberWithUser": (
        ("member.PartialMember",),
        (
            ("avatar", True, ("str",)),
            ("nick", True, ("str",)),
            ("premium_since", True, ("union", ("str",), ("null",))),
            ("pending", True, ("bool",)),
            ("permissions", True, ("str",)),
            ("communication_disabled_until", True, ("str",)),
            ("avatar_decoration_data", True, ("object", "user._UserSKU")),
        ),
    ),
    "message.ChannelMention": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            (
                "type",
                False,
                ("union", ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16), ("literal", 10, 11, 12)),
            ),
            ("name", False, ("str",)),
        ),
    ),
    "message.Message": (
        ("message.PartialMessage",),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("author", False, ("object", "user.User")),
            ("content", False, ("str",)),
            ("timestamp", False, ("str",)),
            ("edited_timestamp", False, ("union", ("str",), ("null",))),
            ("tts", False, ("bool",)),
            ("mention_everyone", False, ("bool",)),
            ("mentions", False, ("array", ("object", "member.UserWithMember"))),
            ("mention_roles", False, ("array", ("union", ("str",), ("int",)))),
            ("attachments", False, ("array", ("object", "message.Attachment"))),
            ("embeds", False, ("array", ("object", "embed.Embed"))),
            ("pinned", False, ("bool",)),
            ("poll", True, ("object", "poll.Poll")),
            (
                "type",
                False,
                (
                    "literal",
                    0,
                    1,
                    2,
                    3,
                    4,
                    5,
                    6,
                    7,
                    8,
                    9,
                    10,
                    11,
                    12,
                    14,
                    15,
                    18,
                    19,
                    20,
                    21,
                    22,
                    23,
                    24,
                    25,
                    26,
                    27,
                    28,
                    29,
                    30,
                    31,
                    32,
                    36,
                    37,
                    38,
                    39,
                    44,
                    46,
                    63,
                ),
            ),
            ("member", True, ("object", "member.Member")),
            ("mention_channels", True, ("array", ("object", "message.ChannelMention"))),
            ("reactions", True, ("array", ("object", "message.Reaction"))),
            ("nonce", True, ("union", ("int",), ("str",))),
            ("webhook_id", True, ("union", ("str",), ("int",))),
            ("activity", True, ("object", "message.MessageActivity")),
            ("application", True, ("object", "message.MessageApplication")),
            ("application_id", True, ("union", ("str",), ("int",))),
            ("message_reference", True, ("object", "message.MessageReference")),
            ("flags", True, ("int",)),
            ("sticker_items", True, ("array", ("object", "sticker.StickerItem"))),
            ("referenced_message", True, ("union", ("object", "message.Message"), ("null",))),
            ("interaction", True, ("object", "interactions.MessageInteraction")),
            (
                "interaction_metadata",
                True,
                (
                    "union",
                    ("object", "interactions._ApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.UserApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.MessageApplicationCommandMessageInteractionMetadata"),
                    ("object", "interactions.MessageComponentMessageInteractionMetadata"),
                    ("object", "interactions.ModalSubmitMessageInteractionMetadata"),
                ),
            ),
            ("components", True, ("array", ("object", "components.ComponentBase"))),
            ("position", True, ("int",)),
            ("role_subscription_data", True, ("object", "message.RoleSubscriptionData")),
            ("thread", True, ("object", "threads.Thread")),
            ("call", True, ("object", "message.CallMessage")),
            ("purchase_notification", True, ("object", "message.PurchaseNotificationResponse")),
        ),
    ),
    "message.MessageApplication": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("description", False, ("str",)),
            ("icon", False, ("union", ("str",), ("null",))),
            ("name", False, ("str",)),
            ("cover_image", True, ("str",)),
        ),
    ),
    "message.MessageReference": (
        (),
        (
            ("type", True, ("literal", 0, 1)),
            ("message_id", True, ("union", ("str",), ("int",))),
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("fail_if_not_exists", True, ("bool",)),
        ),
    ),
    "message.MessageSnapshot": (
        (),
        (
            (
                "type",
                False,
                (
                    "literal",
                    0,
                    1,
                    2,
                    3,
                    4,
                    5,
                    6,
                    7,
                    8,
                    9,
                    10,
                    11,
                    12,
                    14,
                    15,
                    18,
                    19,
                    20,
                    21,
                    22,
                    23,
                    24,
                    25,
                    26,
                    27,
                    28,
                    29,
                    30,
                    31,
                    32,
                    36,
                    37,
                    38,
                    39,
                    44,
                    46,
                    63,
                ),
            ),
            ("content", False, ("str",)),
            ("embeds", False, ("array", ("object", "embed.Embed"))),
            ("attachments", False, ("array", ("object", "message.Attachment"))),
            ("timestamp", False, ("str",)),
            ("edited_timestamp", False, ("union", ("str",), ("null",))),
            ("flags", True, ("int",)),
            ("mentions", False, ("array", ("object", "member.UserWithMember"))),
            ("mention_roles", False, ("array", ("union", ("str",), ("int",)))),
            ("sticker_items", True, ("array", ("object", "sticker.StickerItem"))),
            ("components", True, ("array", ("object", "components.ComponentBase"))),
        ),
    ),
    "message.PartialMessage": (
        (),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "message.SnapshotEnvelope": ((), (("message", False, ("object", "message.MessageSnapshot")),)),
    "onboarding.CreatePromptOption": (
        ("onboarding._PromptOption",),
        (
            ("emoji_id", True, ("union", ("str",), ("int",))),
            ("emoji_name", True, ("str",)),
            ("emoji_animated", True, ("bool",)),
        ),
    ),
    "onboarding.Prompt": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            (
                "options",
                False,
                (
                    "array",
                    (
                        "union",
                        ("object", "onboarding.PromptOption"),
                        ("object", "onboarding.CreatePromptOption"),
                    ),
                ),
            ),
            ("title", False, ("str",)),
            ("single_select", False, ("bool",)),
            ("required", False, ("bool",)),
            ("in_onboarding", False, ("bool",)),
            ("type", False, ("literal", 0, 1)),
        ),
    ),
    "onboarding.PromptOption": (
        ("onboarding._PromptOption",),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("emoji", True, ("object", "emoji.PartialEmoji")),
        ),
    ),
    "onboarding._PromptOption": (
        (),
        (
            ("channel_ids", False, ("array", ("union", ("str",), ("int",)))),
            ("role_ids", False, ("array", ("union", ("str",), ("int",)))),
            ("title", False, ("str",)),
            ("description", False, ("union", ("str",), ("null",))),
        ),
    ),
    "role.Role": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("color", False, ("int",)),
            ("colors", False, ("object", "role.RoleColours")),
            ("hoist", False, ("bool",)),
            ("position", False, ("int",)),
            ("permissions", False, ("str",)),
            ("managed", False, ("bool",)),
            ("mentionable", False, ("bool",)),
            ("flags", False, ("int",)),
            ("icon", True, ("union", ("str",), ("null",))),
            ("unicode_emoji", True, ("union", ("str",), ("null",))),
            ("tags", True, ("object", "role.RoleTags")),
        ),
    ),
    "role.RoleTags": (
        (),
        (
            ("bot_id", True, ("union", ("str",), ("int",))),
            ("integration_id", True, ("union", ("str",), ("int",))),
            ("subscription_listing_id", True, ("union", ("str",), ("int",))),
            ("premium_subscriber", True, ("null",)),
            ("available_for_purchase", True, ("null",)),
            ("guild_connections", True, ("null",)),
        ),
    ),
    "scheduled_event.ExternalScheduledEvent": (
        ("scheduled_event._BaseGuildScheduledEvent",),
        (
            ("channel_id", False, ("null",)),
            ("entity_metadata", False, ("object", "scheduled_event.EntityMetadata")),
            ("scheduled_end_time", False, ("str",)),
            ("entity_type", False, ("literal", 3)),
        ),
    ),
    "scheduled_event.StageInstanceScheduledEvent": (
        ("scheduled_event._VoiceChannelScheduledEvent",),
        (("entity_type", False, ("literal", 1)),),
    ),
    "scheduled_event.VoiceScheduledEvent": (
        ("scheduled_event._VoiceChannelScheduledEvent",),
        (("entity_type", False, ("literal", 2)),),
    ),
    "scheduled_event._BaseGuildScheduledEvent": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("entity_id", False, ("union", ("str",), ("int",), ("null",))),
            ("name", False, ("str",)),
            ("scheduled_start_time", False, ("str",)),
            ("privacy_level", False, ("literal", 2)),
            ("status", False, ("literal", 1, 2, 3, 4)),
            ("creator_id", True, ("union", ("str",), ("int",), ("null",))),
            ("description", True, ("union", ("str",), ("null",))),
            ("creator", True, ("object", "user.User")),
            ("user_count", True, ("int",)),
            ("image", True, ("union", ("str",), ("null",))),
        ),
    ),
    "scheduled_event._VoiceChannelScheduledEvent": (
        ("scheduled_event._BaseGuildScheduledEvent",),
        (
            ("channel_id", False, ("union", ("str",), ("int",))),
            ("entity_metadata", False, ("null",)),
            ("scheduled_end_time", True, ("union", ("str",), ("null",))),
        ),
    ),
    "sku.Entitlement": (
        (),
        (
            ("id", False, ("str",)),
            ("sku_id", False, ("str",)),
            ("application_id", False, ("str",)),
            ("user_id", False, ("union", ("str",), ("null",))),
            ("type", False, ("int",)),
            ("deleted", False, ("bool",)),
            ("starts_at", True, ("str",)),
            ("ends_at", True, ("str",)),
            ("guild_id", True, ("str",)),
            ("consumed", True, ("bool",)),
        ),
    ),
    "soundboard.BaseSoundboardSound": (
        (),
        (("sound_id", False, ("union", ("str",), ("int",))), ("volume", False, ("float",))),
    ),
    "soundboard.SoundboardSound": (
        ("soundboard.BaseSoundboardSound",),
        (
            ("name", False, ("str",)),
            ("emoji_name", False, ("union", ("str",), ("null",))),
            ("emoji_id", False, ("union", ("str",), ("int",), ("null",))),
            ("user_id", True, ("union", ("str",), ("int",))),
            ("available", False, ("bool",)),
            ("guild_id", True, ("union", ("str",), ("int",))),
            ("user", True, ("object", "user.User")),
        ),
    ),
    "sticker.BaseSticker": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("description", False, ("str",)),
            ("tags", False, ("str",)),
            ("format_type", False, ("literal", 1, 2, 3, 4)),
        ),
    ),
    "sticker.GuildSticker": (
        ("sticker.BaseSticker",),
        (
            ("type", False, ("literal", 2)),
            ("available", True, ("bool",)),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("user", True, ("object", "user.User")),
        ),
    ),
    "subscription.Subscription": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("sku_ids", False, ("array", ("union", ("str",), ("int",)))),
            ("entitlement_ids", False, ("array", ("union", ("str",), ("int",)))),
            ("current_period_start", False, ("str",)),
            ("current_period_end", False, ("str",)),
            ("status", False, ("literal", 0, 1, 2)),
            ("canceled_at", False, ("union", ("str",), ("null",))),
            (
                "renewal_sku_ids",
                False,
                ("union", ("array", ("union", ("str",), ("int",))), ("null",)),
            ),
        ),
    ),
    "team.Team": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("members", False, ("array", ("object", "team.TeamMember"))),
            ("icon", False, ("union", ("str",), ("null",))),
        ),
    ),
    "team.TeamMember": (
        (),
        (
            ("user", False, ("object", "user.PartialUser")),
            ("membership_state", False, ("int",)),
            ("permissions", False, ("array", ("str",))),
            ("team_id", False, ("union", ("str",), ("int",))),
            ("role", False, ("literal", "admin", "developer", "read_only")),
        ),
    ),
    "threads.ForumThread": (
        ("threads.Thread",),
        (("message", False, ("object", "message.Message")),),
    ),
    "threads.Thread": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("guild_id", False, ("union", ("str",), ("int",))),
            ("parent_id", False, ("union", ("str",), ("int",))),
            ("owner_id", False, ("union", ("str",), ("int",))),
            ("name", False, ("str",)),
            ("type", False, ("literal", 10, 11, 12)),
            ("member_count", False, ("int",)),
            ("message_count", False, ("int",)),
            ("total_message_sent", False, ("int",)),
            ("rate_limit_per_user", False, ("int",)),
            ("thread_metadata", False, ("object", "threads.ThreadMetadata")),
            ("member", True, ("object", "threads.ThreadMember")),
            ("last_message_id", True, ("union", ("str",), ("int",), ("null",))),
            ("last_pin_timestamp", True, ("union", ("str",), ("int",), ("null",))),
            ("newly_created", True, ("bool",)),
            ("flags", True, ("int",)),
            ("applied_tags", True, ("array", ("union", ("str",), ("int",)))),
        ),
    ),
    "threads.ThreadMember": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("user_id", False, ("union", ("str",), ("int",))),
            ("join_timestamp", False, ("str",)),
            ("flags", False, ("int",)),
        ),
    ),
    "threads.ThreadMetadata": (
        (),
        (
            ("archived", False, ("bool",)),
            ("auto_archive_duration", False, ("literal", 60, 1440, 4320, 10080)),
            ("archive_timestamp", False, ("str",)),
            ("archiver_id", True, ("union", ("str",), ("int",))),
            ("locked", True, ("bool",)),
            ("invitable", True, ("bool",)),
            ("create_timestamp", True, ("str",)),
        ),
    ),
    "user.PartialUser": (
        (),
        (
            ("id", False, ("union", ("str",), ("int",))),
            ("username", False, ("str",)),
            ("discriminator", False, ("str",)),
            ("avatar", False, ("union", ("str",), ("null",))),
            ("global_name", False, ("union", ("str",), ("null",))),
            ("avatar_decoration_data", True, ("object", "user._UserSKU")),
            ("primary_guild", True, ("object", "user.PrimaryGuild")),
            ("collectibles", True, ("object", "user.UserCollectibles")),
        ),
    ),
    "user.User": (
        ("user.PartialUser",),
        (
            ("bot", True, ("bool",)),
            ("system", True, ("bool",)),
            ("mfa_enabled", True, ("bool",)),
            ("locale", True, ("str",)),
            ("verified", True, ("bool",)),
            ("email", True, ("union", ("str",), ("null",))),
            ("flags", True, ("int",)),
            ("premium_type", True, ("literal", 0, 1, 2, 3)),
            ("public_flags", True, ("int",)),
        ),
    ),
    "voice.GuildVoiceState": (
        ("voice._VoiceState",),
        (("channel_id", False, ("union", ("str",), ("int",))),),
    ),
    "voice.VoiceState": (
        ("voice._VoiceState",),
        (
            ("channel_id", True, ("union", ("str",), ("int",), ("null",))),
            ("guild_id", True, ("union", ("str",), ("int",))),
        ),
    ),
    "voice._VoiceState": (
        (),
        (
            ("user_id", False, ("union", ("str",), ("int",))),
            ("session_id", False, ("str",)),
            ("deaf", False, ("bool",)),
            ("mute", False, ("bool",)),
            ("self_deaf", False, ("bool",)),
            ("self_mute", False, ("bool",)),
            ("self_video", False, ("bool",)),
            ("suppress", False, ("bool",)),
            ("member", True, ("object", "member.MemberWithUser")),
            ("self_stream", True, ("bool",)),
        ),
    ),
}

_SDK_ADDITIONAL_ACCESS_TYPES = {
    "appinfo.BaseAppInfo": "Application identity",
    "appinfo.InstallParams": "Requested permissions",
    "automod._BaseAutoModerationRule": "Guild binding and role and channel exemption references",
    "channel._BaseChannel": "Room identity and name classification",
    "channel.PermissionOverwrite": "Permissions and their targets",
    "command.ApplicationCommandPermissions": "Command target identity and permission",
    "guild._BaseGuildPreview": "Guild identity and capabilities",
    "interactions._BasePartialChannel": "Channel summary",
    "interactions.PartialInteractionGuild": "Guild binding",
    "interactions._BaseInteraction": "Interaction scope",
    "interactions._BaseMessageComponentInteractionData": "Interaction data discriminator boundary",
    "member.PartialMember": "Member roles and admission",
    "member.Member": "Member roles and contextual permission summary",
    "member._OptionalMemberWithUser": "Member and profile binding",
    "message.PartialMessage": "Live message scope",
    "message.ChannelMention": "Nonbinding mentioned channel identity",
    "message.MessageReference": "Reference scope",
    "message.SnapshotEnvelope": "Historical forward boundary",
    "onboarding._PromptOption": "Channel and role references",
    "role.Role": "Role identity and permissions",
    "role.RoleTags": "Reserved bot identity reference",
    "soundboard.BaseSoundboardSound": "Sound identity and ID representation",
    "sticker.BaseSticker": "Shared sticker identity",
    "threads.ThreadMember": "Thread membership identity",
    "threads.ThreadMetadata": "Thread archive state",
    "user.PartialUser": "User identity and omitted bot status",
    "voice._VoiceState": "User identity and embedded member binding",
}

_SDK_TABLE_ROOTS = {
    "CHANNEL_CREATE": ("channel", "Channel"),
    "CHANNEL_UPDATE": ("channel", "Channel"),
    "CHANNEL_DELETE": ("channel", "Channel"),
    "THREAD_CREATE": ("threads", "ForumThread"),
    "VOICE_STATE_UPDATE": ("voice", "VoiceState"),
}

_SDK_APPLICATION_EXPANSIONS = {
    "appinfo.PartialAppInfo",
    "message.MessageApplication",
    "integration.IntegrationApplication",
}


def _sdk_local_declaration(sdk, owner):
    if owner == "message.SnapshotEnvelope":
        return (), (("message", _SdkField(owner, 0, ("object", "message.MessageSnapshot"), False)),)
    module, name = owner.split(".")
    declaration = sdk.symbols[module, name]
    assert isinstance(declaration, ast.ClassDef), owner
    bases = []
    fields = []
    for base in declaration.bases:
        shape = sdk.shape(module, base)
        if shape != ("TypedDict",):
            assert shape[0] == "object", (owner, ast.unparse(base))
            bases.append(shape[1])
    total = next(
        (ast.literal_eval(kw.value) for kw in declaration.keywords if kw.arg == "total"),
        True,
    )
    for node in declaration.body:
        if not isinstance(node, ast.AnnAssign):
            continue
        optional = not total
        annotation = node.annotation
        if (
            isinstance(annotation, ast.Subscript)
            and isinstance(annotation.value, ast.Name)
            and annotation.value.id in {"Required", "NotRequired"}
        ):
            optional = annotation.value.id == "NotRequired"
            annotation = annotation.slice
        try:
            shape = sdk.shape(module, annotation)
        except AssertionError as error:
            raise AssertionError(
                f"{owner}.{node.target.id} at {module}.py:{node.lineno}: {error}"
            ) from error
        fields.append((node.target.id, _SdkField(owner, node.lineno, shape, optional)))
    return tuple(bases), tuple(fields)


def _sdk_shape_contract(bases, fields):
    return bases, tuple((name, field.optional, field.shape) for name, field in fields)


def _sdk_inventory(sdk, dispatches):
    paths = {}
    root_types = set()
    for dispatch, shape in _sdk_roots(sdk, dispatches):
        if dispatch == "RESUMED":
            assert shape == ("null",), (dispatch, shape)
        for owner, trail in _sdk_object_variants(shape):
            assert not trail, (dispatch, owner, trail)
            root_types.add(owner)
            paths.setdefault(owner, dispatch)

    audit_types = {
        owner for owner, _ in _sdk_object_variants(sdk.resolve("audit_log", "AuditLogChange"))
    }
    assert len(root_types) == 72 and len(audit_types) == 26
    audit_types.update({"audit_log.AuditEntryInfo", "audit_log.AuditLogEntry"})
    access_types = {
        owner: tuple(
            reason
            for reason in (
                "Dispatch identity, scope or continuity" if owner in root_types else None,
                "Audit action, target, property or supplied side" if owner in audit_types else None,
                _SDK_ADDITIONAL_ACCESS_TYPES.get(owner),
            )
            if reason is not None
        )
        for owner in root_types | audit_types | _SDK_ADDITIONAL_ACCESS_TYPES.keys()
    }
    graph = {}
    declarations = {}
    pending = deque(paths)
    while pending:
        owner = pending.popleft()
        if owner in declarations:
            continue
        bases, fields = _sdk_local_declaration(sdk, owner)
        declarations[owner] = bases, fields
        relationships = [(base, f"base {base}") for base in bases]
        for key, field in fields:
            shapes = (field.shape, _sdk_component_types(sdk, field.shape, owner, key))
            for shape in dict.fromkeys(shapes):
                relationships.extend(
                    (child, key + "".join(trail)) for child, trail in _sdk_object_variants(shape)
                )
        for key, field in _sdk_extension_fields(sdk, owner).items():
            relationships.extend(
                (child, key + "".join(trail)) for child, trail in _sdk_object_variants(field.shape)
            )
        if owner in _SDK_APPLICATION_EXPANSIONS:
            relationships.append(("appinfo.AppInfo", "full application"))
        graph[owner] = {child for child, _ in relationships}
        for child, key in relationships:
            if child not in paths:
                paths[child] = f"{paths[owner]}.{key} ({child})"
                pending.append(child)
    return declarations, graph, paths, access_types


def _sdk_extension_fields(sdk, owner):
    fields = {}
    for key, (optional, shape) in _SDK_EXTENSIONS.get(owner, {}).items():
        if owner != "message.SnapshotEnvelope":
            assert key not in sdk.fields(owner), f"Native declaration now owns {owner}.{key}"
        fields[key] = _SdkField(owner, 0, shape, optional)
    return fields


def _sdk_carrying_types(graph, seeds):
    carrying = set(seeds)
    while True:
        ancestors = {owner for owner, children in graph.items() if children & carrying}
        if ancestors <= carrying:
            return carrying
        carrying.update(ancestors)


def _assert_sdk_type_inventory(sdk, dispatches):
    declarations, graph, paths, _SDK_ACCESS_TYPES = _sdk_inventory(sdk, dispatches)
    assert len(_SDK_ACCESS_TYPES) == 127
    assert _SDK_EXTENSIONS.keys() <= declarations.keys()
    assert _SDK_ACCESS_TYPES.keys() <= declarations.keys()
    descriptive = _SDK_DESCRIPTIVE_TYPES.keys()
    assert not (direct := descriptive & _SDK_ACCESS_TYPES.keys()), (
        f"Descriptive declarations are protected types: {sorted(direct)}"
    )
    carrying = _sdk_carrying_types(graph, _SDK_ACCESS_TYPES)
    for owner in sorted(carrying & descriptive):
        pending = deque([(owner, ())])
        seen = set()
        while pending:
            child, trail = pending.popleft()
            if child in _SDK_ACCESS_TYPES:
                raise AssertionError(
                    f"{paths[owner]} reaches protected type {' -> '.join((*trail, child))}"
                )
            if child not in seen:
                seen.add(child)
                pending.extend(
                    (target, (*trail, child)) for target in sorted(graph[child] & carrying)
                )
    assert declarations.keys() == _SDK_CARRYING_SHAPES.keys() | descriptive, {
        "unreviewed": {
            owner: paths[owner]
            for owner in declarations.keys() - (_SDK_CARRYING_SHAPES.keys() | descriptive)
        },
        "unreachable": (_SDK_CARRYING_SHAPES.keys() | descriptive) - declarations.keys(),
    }
    assert carrying == _SDK_CARRYING_SHAPES.keys(), {
        "unreviewed carrying": carrying - _SDK_CARRYING_SHAPES.keys(),
        "stale carrying": _SDK_CARRYING_SHAPES.keys() - carrying,
    }
    for owner in sorted(carrying):
        bases, fields = declarations[owner]
        assert repr(_sdk_shape_contract(bases, fields)) == repr(_SDK_CARRYING_SHAPES[owner]), (
            f"Reviewed carrying declaration changed at {paths[owner]}",
            tuple((key, field.location) for key, field in fields),
        )
    for owner in sorted(descriptive):
        bases, fields = declarations[owner]
        protected = tuple(
            (key, field)
            for key, field in fields
            if _sdk_descriptive_boundary_field(key, field.shape)
        )
        assert repr(_sdk_shape_contract(bases, protected)) == repr(
            _SDK_DESCRIPTIVE_BOUNDARIES.get(owner, ((), ()))
        ), (
            f"Protected name or object relationship changed at {paths[owner]}",
            tuple((key, field.location) for key, field in protected),
        )
    assert _SDK_DESCRIPTIVE_BOUNDARIES.keys() <= descriptive


def _sdk_descriptive_boundary_field(key, shape):
    return (
        key in _RECOGNITION_KEYS | {"owner", "bot_id", "pending", "component_type", "answer_id"}
        or shape[0] in {"literal", "map"}
        or any(_sdk_object_variants(shape))
    )


def test_sdk_dispatch_payload_paths_have_explicit_meanings():
    client = discord.Client(intents=discord.Intents.default())
    dispatches = set(client._connection.parsers)
    assert len(dispatches) == 74
    assert {
        dispatch: (rule.kind, rule.context)
        for dispatch, rule in signed_events._DISPATCH_RULES.items()
    } == _SDK_DISPATCH_BINDINGS
    assert dispatches == set(signed_events._DISPATCH_RULES) == set(_DISPATCH_CASES)
    sdk = _installed_sdk()
    _assert_sdk_type_inventory(sdk, dispatches)
    occurrences = _assert_sdk_protected_occurrences(sdk, dispatches)
    _assert_sdk_wire_rules(sdk, occurrences)
    _assert_sdk_wire_permission_extensions(sdk, dispatches)


_SDK_INTERACTION_RECEIVERS = (
    "interactions.ApplicationCommandInteraction",
    "interactions.MessageComponentInteraction",
    "interactions.ModalSubmitInteraction",
    "interactions.PingInteraction",
)
_SDK_TRIGGERING_RECEIVERS = (
    "interactions.MessageApplicationCommandMessageInteractionMetadata",
    "interactions.MessageComponentMessageInteractionMetadata",
    "interactions.UserApplicationCommandMessageInteractionMetadata",
    "interactions._ApplicationCommandMessageInteractionMetadata",
)
_SDK_USER_RECEIVERS = ("member.UserWithMember", "user.PartialUser", "user.User")
_SDK_SNOWFLAKE = ("union", ("str",), ("int",))
_SDK_NULLABLE_SNOWFLAKE = (*_SDK_SNOWFLAKE, ("null",))
_SDK_INSTALLATION_MAP = ("map", ("literal", "0", "1"), _SDK_SNOWFLAKE)
_SDK_THREAD_TYPES = {10, 11, 12}


# Each row groups all incoming bindings that share the same wire contract.
# Null discriminator means the rule is invariant within the listed receivers.
@dataclass(frozen=True)
class _SdkWireRule:
    owner: str
    receivers: tuple
    binding: str
    key: str
    discriminator: object
    optional: bool
    shape: tuple
    wire: str
    reason: str
    witnesses: tuple = ()

    @property
    def identities(self):
        return tuple(
            (self.owner, receiver, self.binding, self.key, self.discriminator)
            for receiver in self.receivers
        )


_SDK_GUILD_FEATURES = next(
    shape
    for key, _, shape in _SDK_CARRYING_SHAPES["guild._BaseGuildPreview"][1]
    if key == "features"
)


_WIRE_DIFFERENCES = (
    _SdkWireRule(
        "guild._BaseGuildPreview",
        ("guild.Guild",),
        "guild",
        "features",
        None,
        False,
        _SDK_GUILD_FEATURES,
        "unique strings on full or partial reports",
        "Only preview and discovery strings affect the certified audience",
        (
            "wire-guild-feature-unfamiliar",
            "wire-guild-feature-change",
            "wire-guild-feature-duplicate",
            "wire-guild-partial-omitted",
        ),
    ),
    _SdkWireRule(
        "guild.Guild",
        ("guild.Guild",),
        "guild",
        "nsfw_level",
        None,
        False,
        ("literal", 0, 1, 2, 3),
        "exact integer on full or partial reports",
        "An embedded guild may omit the server age level",
        (
            "wire-guild-level-0",
            "wire-guild-level-1",
            "wire-guild-level-2",
            "wire-guild-level-3",
            "wire-guild-level-bool",
            "wire-guild-level-full-omitted",
            "wire-guild-partial-omitted",
        ),
    ),
    _SdkWireRule(
        "interactions.PartialInteractionGuild",
        ("interactions.PartialInteractionGuild",),
        "guild",
        "features",
        None,
        False,
        _SDK_GUILD_FEATURES,
        "optional unique strings",
        "Interaction guilds compare only the feature subset they supply",
        (
            "wire-interaction-feature-unfamiliar",
            "wire-interaction-feature-change",
            "wire-interaction-feature-duplicate",
            "wire-interaction-feature-omitted",
        ),
    ),
    _SdkWireRule(
        "channel._BaseGuildChannel",
        (
            "channel.TextChannel",
            "channel.NewsChannel",
            "channel.VoiceChannel",
            "channel.CategoryChannel",
            "channel.StageChannel",
            "channel.ForumChannel",
            "channel.MediaChannel",
        ),
        "channel",
        "nsfw",
        None,
        False,
        ("bool",),
        "required for known full room updates",
        "Excluded channels and certified null restrictions ignore their age assertion",
        (
            "wire-known-full-omitted",
            "wire-known-partial-omitted",
            "wire-voice-malformed",
            "wire-stage-malformed",
            "wire-null-room-true",
            "wire-null-category-malformed",
        ),
    ),
    _SdkWireRule(
        "channel.ThreadChannel",
        ("channel.ThreadChannel",),
        "channel",
        "nsfw",
        None,
        False,
        ("bool",),
        "optional inherited restriction",
        "A public thread inherits its certified parent's restriction",
        (
            "wire-thread-omitted",
            "wire-thread-false",
            "wire-thread-true",
            "wire-private-thread-true",
        ),
    ),
    _SdkWireRule(
        "interactions.PartialChannel",
        ("interactions.PartialChannel",),
        "channel",
        "nsfw",
        None,
        False,
        ("bool",),
        "optional contextual restriction",
        "Partial reports compare supplied age only when the restriction is known",
        (
            "wire-known-partial-omitted",
            "wire-known-partial-true",
            "wire-known-partial-null",
            "wire-known-partial-malformed",
            "wire-partial-certified-null",
        ),
    ),
    _SdkWireRule(
        "user.PartialUser",
        _SDK_USER_RECEIVERS,
        "user",
        "primary_guild",
        None,
        True,
        ("object", "user.PrimaryGuild"),
        "nullable",
        "Profiles may explicitly omit a primary guild with null",
        ("primary-null", "primary-string", "primary-scalar"),
    ),
    _SdkWireRule(
        "interactions._BaseInteraction",
        _SDK_INTERACTION_RECEIVERS,
        "interaction",
        "authorizing_integration_owners",
        None,
        False,
        _SDK_INSTALLATION_MAP,
        "installation_owners",
        "Installation owners require canonical IDs",
        ("installation-owner", "installation-bad", "installation-owner-inner-conflict"),
    ),
    _SdkWireRule(
        "interactions._MessageInteractionMetadata",
        (*_SDK_TRIGGERING_RECEIVERS, "interactions.ModalSubmitMessageInteractionMetadata"),
        "interaction_metadata",
        "authorizing_integration_owners",
        None,
        False,
        _SDK_INSTALLATION_MAP,
        "installation_owners",
        "Direct metadata uses the same installation map",
        (
            "metadata-installation-owner-direct",
            "metadata-installation-owner-bad-direct",
            "metadata-installation-owner-key-direct",
            "metadata-installation-owner-conflict-direct",
        ),
    ),
    _SdkWireRule(
        "interactions._MessageInteractionMetadata",
        _SDK_TRIGGERING_RECEIVERS,
        "triggering_metadata",
        "authorizing_integration_owners",
        None,
        False,
        _SDK_INSTALLATION_MAP,
        "installation_owners",
        "Triggering metadata uses the same installation map",
        (
            "metadata-installation-owner-triggering",
            "metadata-installation-owner-bad-triggering",
            "metadata-installation-owner-key-triggering",
            "metadata-installation-owner-conflict-triggering",
        ),
    ),
    _SdkWireRule(
        "channel.VoiceChannelEffect",
        ("channel.VoiceChannelEffect",),
        "voice_effect",
        "sound_id",
        None,
        True,
        ("union", ("int",), ("str",)),
        "nonnegative integer or canonical string",
        "Default sounds may use integers",
        ("voice-effect-default-sound", "voice-effect-guild-sound", "voice-effect-sound-invalid-0"),
    ),
    _SdkWireRule(
        "components.SelectDefaultValues",
        ("components.SelectDefaultValues",),
        "default_selection",
        "id",
        None,
        False,
        ("int",),
        "canonical string",
        "Picker defaults use canonical resource IDs",
        ("component-default", "default-selection-positive-integer"),
    ),
    *(
        _SdkWireRule(
            owner,
            (owner,),
            binding,
            key,
            None,
            False,
            ("union", ("int",), ("null",)),
            "nullable canonical string",
            "Supplied resource references use canonical strings",
            witnesses,
        )
        for owner, binding, key, witnesses in (
            (
                "user.PrimaryGuild",
                "primary_guild",
                "identity_guild_id",
                ("primary-string", "primary-null-id", "primary-int"),
            ),
            (
                "channel.StageInstance",
                "stage",
                "guild_scheduled_event_id",
                ("stage-event-reference", "stage-event-integer"),
            ),
        )
    ),
    _SdkWireRule(
        "appinfo.AppInfo",
        ("appinfo.AppInfo",),
        "application",
        "team",
        None,
        True,
        ("object", "team.Team"),
        "nullable",
        "Application reports can explicitly omit a team with null",
        tuple(
            f"application-team-{context}-{label}"
            for context in ("integration", "invite", "message")
            for label in (
                "absent",
                "null",
                "valid",
                "boolean",
                "array",
                "scalar",
                "invalid-id",
                "conflicting-id",
                "contradictory-profile",
                "changed-role",
                "foreign",
            )
        ),
    ),
    _SdkWireRule(
        "emoji.PartialEmoji",
        ("emoji.Emoji",),
        "emoji",
        "id",
        None,
        False,
        _SDK_NULLABLE_SNOWFLAKE,
        "canonical string",
        "Guild emoji requires an ID; display emoji can be unidentified",
        (
            "guild-emoji-id-valid",
            "guild-emoji-id-missing",
            "guild-emoji-id-null",
            "guild-emoji-id-number",
        ),
    ),
    *(
        _SdkWireRule(
            "components.SelectMenu",
            ("components.SelectMenu",),
            "component",
            "options",
            number,
            True,
            ("array", ("object", "components.SelectOption")),
            "component options" if number == 3 else "unowned presentation options",
            "The select discriminator determines whether options have a typed edge",
            ("picker-message", "picker-option-bad-emoji")
            if number == 3
            else (f"picker-untyped-{number}-plain", f"picker-untyped-{number}-emoji"),
        )
        for number in (3, 5, 6, 7, 8)
    ),
    *(
        _SdkWireRule(
            "channel.ThreadChannel",
            ("channel.ThreadChannel",),
            "channel",
            key,
            None,
            True,
            shape,
            "required then optional",
            "The final declaration allows omission",
        )
        for key, shape in (
            ("owner_id", _SDK_SNOWFLAKE),
            ("rate_limit_per_user", ("int",)),
            ("last_message_id", _SDK_NULLABLE_SNOWFLAKE),
        )
    ),
    _SdkWireRule(
        "interactions._BaseInteraction",
        _SDK_INTERACTION_RECEIVERS,
        "interaction",
        "entitlement_sku_ids",
        None,
        True,
        ("array", _SDK_SNOWFLAKE),
        "canonical unique IDs",
        "Interaction product references use unique canonical strings",
        tuple(
            f"interaction-skus-{label}"
            for label in (
                "absent",
                "empty",
                "canonical",
                "null",
                "boolean",
                "scalar",
                "numeric",
                "leading-zero",
                "duplicate",
                "changed-role",
                "foreign",
            )
        ),
    ),
    _SdkWireRule(
        "poll.PollAnswerWithID",
        ("poll.PollAnswerWithID",),
        "poll_answer",
        "answer_id",
        None,
        False,
        ("int",),
        "optional nonnegative integer",
        "Partial poll reports can omit the answer ID",
        (
            "poll-answer-null-emoji",
            "poll-answer-id-zero",
            "poll-answer-id-one",
            "poll-answer-id-two",
            "poll-answer-id-boolean",
            "poll-answer-id-negative",
            "poll-answer-id-string",
            "poll-answer-id-null",
            "poll-answer-id-live-role",
            "poll-answer-id-foreign",
        ),
    ),
)


def _sdk_wire_identity(occurrence, duplicates):
    node, field, key = occurrence.node, occurrence.field, occurrence.key
    kind = node.kind
    if kind == "session":
        return None
    discriminator = None
    if field.owner == "components.SelectMenu" and key == "options":
        discriminator = node.data["type"]
    elif not (
        (field.owner, key) in duplicates
        or (kind, key)
        in {
            ("user", "primary_guild"),
            ("application", "team"),
            ("interaction", "entitlement_sku_ids"),
            ("voice_effect", "sound_id"),
            ("default_selection", "id"),
            ("primary_guild", "identity_guild_id"),
            ("stage", "guild_scheduled_event_id"),
            ("emoji", "id"),
            ("poll_answer", "answer_id"),
            ("guild", "features"),
            ("guild", "nsfw_level"),
            ("channel", "nsfw"),
        }
        or (
            kind in {"interaction", "interaction_metadata", "triggering_metadata"}
            and key == "authorizing_integration_owners"
        )
    ):
        return None
    return field.owner, occurrence.receiver, kind, key, discriminator


def _assert_sdk_wire_rules(sdk, occurrences):
    declared = {}
    for rule in _WIRE_DIFFERENCES:
        assert rule.reason
        for identity in rule.identities:
            assert identity not in declared, f"Duplicate wire identity {identity}"
            declared[identity] = rule
    duplicates = set()
    for owner in _SDK_CARRYING_SHAPES.keys() | _SDK_DESCRIPTIVE_TYPES.keys():
        _, local = _sdk_local_declaration(sdk, owner)
        seen = set()
        for key, _ in local:
            if key in seen:
                duplicates.add((owner, key))
            seen.add(key)
    expected_ids = {
        (kind, representation, key)
        for (kind, representation), keys in _SDK_CANONICAL_FIELDS.items()
        for key in keys.split()
    }
    id_bindings = {(kind, key): representation for kind, representation, key in expected_ids}
    assert len(expected_ids) == len(id_bindings)
    reached_ids = set()
    groups = {}
    observed_defaults = set()
    for occurrence in occurrences:
        node, field, key = occurrence.node, occurrence.field, occurrence.key
        binding = node.kind, key
        location = occurrence.path, field.location
        representation = id_bindings.get(binding)
        if representation is not None:
            shape, validator = (
                (_SDK_SNOWFLAKE, signed_events._id)
                if representation == "id"
                else (("array", _SDK_SNOWFLAKE), signed_events._ids)
            )
            if field.shape == shape:
                assert signed_events._FIELDS[node.kind][key] is validator, location
                reached_ids.add((node.kind, representation, key))
        identity = _sdk_wire_identity(occurrence, duplicates)
        if identity is None:
            continue
        assert identity in declared, (location, "Missing wire rule", identity)
        rule = declared[identity]
        assert (field.optional, field.shape) == (rule.optional, rule.shape), (
            location,
            identity,
            field,
            rule,
        )
        groups.setdefault(identity, rule)
        if binding == ("default_selection", "id"):
            observed_defaults.add((occurrence.incoming[0], occurrence.incoming[4]))
    assert reached_ids == expected_ids, expected_ids - reached_ids
    assert groups.keys() == declared.keys(), {
        "unreached wire rules": declared.keys() - groups.keys(),
    }
    assert duplicates == {
        (rule.owner, rule.key) for rule in groups.values() if rule.wire == "required then optional"
    }

    assert observed_defaults == {
        ("components.UserSelectComponent", 5),
        ("components.RoleSelectComponent", 6),
        ("components.MentionableSelectComponent", 7),
        ("components.ChannelSelectComponent", 8),
        *(("components.SelectMenu", value) for value in (3, 5, 6, 7, 8)),
    }
    for rule in set(groups.values()):
        if rule.wire == "required then optional":
            _, local = _sdk_local_declaration(sdk, rule.owner)
            local_declarations = [field for key, field in local if key == rule.key]
            assert [(field.optional, field.shape) for field in local_declarations] == [
                (False, rule.shape),
                (True, rule.shape),
            ], (rule.owner, rule.key, tuple(field.location for field in local_declarations))
            assert sdk.fields(rule.owner)[rule.key] == local_declarations[-1]

    assert signed_events._FIELDS["default_selection"]["id"] is signed_events._id
    assert signed_events._FIELDS["emoji"]["id"] is signed_events._id
    expected_witnesses = {name for rule in set(groups.values()) for name in rule.witnesses}
    assert _wire_effect_witnesses(expected_witnesses).keys() == expected_witnesses


def _assert_sdk_wire_permission_extensions(sdk, dispatches):
    identities = [row[:3] for row in _ALL_UNSUPPORTED_FIELDS]
    names = [row[5] for row in _ALL_UNSUPPORTED_FIELDS]
    assert len(identities) == len(set(identities)) and len(names) == len(set(names))
    assert {row[:3] for row in _UNSUPPORTED_WIRE_EXTENSIONS} == {
        ("gateway.GuildMemberUpdateEvent", "member", "permissions"),
        ("threads.ThreadMember", "thread_member.member", "permissions"),
    }
    roots = dict(_sdk_roots(sdk, dispatches))
    assert roots["GUILD_MEMBER_UPDATE"] == ("object", "gateway.GuildMemberUpdateEvent")
    assert roots["THREAD_MEMBERS_UPDATE"] == ("object", "gateway.ThreadMembersUpdate")
    assert sdk.fields("gateway.ThreadMembersUpdate")["added_members"].shape == (
        "array",
        ("object", "threads.ThreadMember"),
    )
    for owner, _, key, *_ in _UNSUPPORTED_WIRE_EXTENSIONS:
        assert key not in sdk.fields(owner), (owner, key)
    assert "member" not in sdk.fields("threads.ThreadMember")
    assert signed_events._child(
        _sdk_node("thread_member", "added"), "member"
    ) == signed_events._Edge("member")


@dataclass(frozen=True)
class _SdkOccurrence:
    dispatch: str
    path: str
    receiver: str
    field: _SdkField
    node: signed_events._Node
    key: str
    incoming: tuple


def _sdk_expected_edge(node, key):
    if node.kind == "component" and key == "options":
        value = node.data.get("type")
        if value == 3:
            return ("component_option", "array", "")
        if value in {21, 22}:
            return ("group_option", "array", "")
        return None
    if node.kind == "role_event" and key == "role":
        return ("role", "object", node.context)
    return _SDK_EXPECTED_EDGES.get((node.kind, key), _SDK_RELATIONSHIP_EDGES.get((node.kind, key)))


def _sdk_node(kind, context="", parent=None, key="", value=None):
    return signed_events._Node(
        {} if value is None else {"type": value}, kind, context, parent, key, None, 0
    )


def _sdk_occurrence_walk(sdk, dispatches):
    pending = deque(
        (dispatch, dispatch, owner, None, "", *_SDK_DISPATCH_BINDINGS[dispatch], ())
        for dispatch, shape in _sdk_roots(sdk, dispatches)
        for owner, _ in _sdk_object_variants(shape)
    )
    visits = []
    occurrences = []
    seen = set()
    recorded = set()
    issues = set()
    audit_fields = _sdk_audit_fields(sdk)
    while pending:
        dispatch, path, owner, parent, incoming_key, kind, context, incoming = pending.popleft()
        fields = {} if owner == "message.SnapshotEnvelope" else dict(sdk.fields(owner))
        fields.update(_sdk_extension_fields(sdk, owner))
        if kind == "session":
            context = "session"
        for value in _sdk_discriminators(fields):
            node = _sdk_node(kind, context, parent, incoming_key, value)
            visits.append((dispatch, path, owner, value))
            root_dispatch = dispatch if parent is None else None
            semantic_identity = (root_dispatch, owner, kind, context, value, incoming)
            if semantic_identity not in recorded:
                recorded.add(semantic_identity)
                for key, field in fields.items():
                    occurrences.append(
                        _SdkOccurrence(dispatch, f"{path}.{key}", owner, field, node, key, incoming)
                    )
            # Descendant routing depends on this binding, not on the path back
            # through recursive messages.
            enclosing = (parent.kind, parent.context, incoming_key) if parent else ()
            identity = (root_dispatch, owner, kind, context, value, enclosing)
            if parent is not None and parent.kind == "audit_change":
                identity += (incoming,)
            if kind in {"member", "voice"}:
                identity += (_sdk_member_binding(dispatch, node),)
            if identity in seen:
                continue
            seen.add(identity)
            for key, field in fields.items():
                location = f"{path}.{key}"
                if kind == "audit" and key == "changes":
                    for action, (target, properties) in _SDK_AUDIT_KEYS_BY_ACTION.items():
                        for property_name in properties:
                            change = _sdk_audit_value_node(action, property_name)
                            for side, value_field in audit_fields[property_name].items():
                                route = _SDK_AUDIT_EDGES.get((target, property_name))
                                for child_owner, trail in _sdk_object_variants(value_field.shape):
                                    if route is None:
                                        assert child_owner in _SDK_DESCRIPTIVE_TYPES, (
                                            action,
                                            property_name,
                                            side,
                                            child_owner,
                                            value_field.location,
                                        )
                                        route = (f"audit_{property_name}", "object", "")
                                    child_kind, _, child_context = route
                                    binding = (action, target, property_name, side)
                                    pending.append(
                                        (
                                            dispatch,
                                            f"{location}[][{action}:{property_name}].{side}"
                                            + "".join(trail),
                                            child_owner,
                                            change,
                                            side,
                                            child_kind,
                                            child_context,
                                            binding,
                                        )
                                    )
                    continue
                route = _sdk_expected_edge(node, key)
                shapes = dict.fromkeys(
                    (field.shape, _sdk_component_types(sdk, field.shape, owner, key))
                )
                children = {
                    (child, trail)
                    for shape in shapes
                    for child, trail in _sdk_object_variants(shape)
                }
                if route is not None and kind != "session":
                    for trail, sdk_shape in ((("[]",), "array"), (("{}",), "map"), ((), "object")):
                        if not any(child_trail == trail for _, child_trail in children):
                            continue
                        if sdk_shape == "object" and ("null",) in sdk.variants(field.shape):
                            sdk_shape = "nullable"
                        if route[1] != sdk_shape and (field.owner, kind, key) not in {
                            ("user.PartialUser", "user", "primary_guild"),
                            ("appinfo.AppInfo", "application", "team"),
                        }:
                            issues.add(
                                f"{location} ({field.owner}, {field.location}): SDK {sdk_shape}, routed as {route[1]}"
                            )
                for child_owner, trail in sorted(children):
                    if kind == "session" or (kind, key) == ("snapshot", "message"):
                        child_kind, child_context = "session", "session"
                    elif route is not None:
                        child_kind, _, child_context = route
                    elif (field.owner, key) == ("role.Role", "tags"):
                        child_kind, child_context = f"{kind}.tags", ""
                    elif child_owner in _SDK_DESCRIPTIVE_TYPES:
                        child_kind, child_context = "descriptive", ""
                    else:
                        issues.add(
                            f"{location} ({field.owner}, {field.location}): unreviewed relationship to {child_owner}"
                        )
                        child_kind, child_context = "unbound", ""
                    child_path = location + "".join(trail)
                    # These parent identities distinguish permission summaries, legacy
                    # members, the guild voice inventory and the selector discriminator.
                    grandparent = parent.kind if kind == "voice" and parent is not None else None
                    binding = (owner, kind, context, key, value, grandparent)
                    alternatives = [child_owner]
                    if child_kind == "application" and child_owner in _SDK_APPLICATION_EXPANSIONS:
                        alternatives.append("appinfo.AppInfo")
                    for alternative in alternatives:
                        pending.append(
                            (
                                dispatch,
                                child_path,
                                alternative,
                                node,
                                key,
                                child_kind,
                                child_context,
                                binding,
                            )
                        )
    return visits, occurrences, issues


def _assert_sdk_protected_occurrences(sdk, dispatches):
    _, occurrences, issues = _sdk_occurrence_walk(sdk, dispatches)
    assert not issues, "\n".join(sorted(issues))
    unsupported = {}
    adjacent = set()
    protected = _RECOGNITION_KEYS | {"owner", "bot_id", "pending"}
    for occurrence in occurrences:
        dispatch, field, node, key = (
            occurrence.dispatch,
            occurrence.field,
            occurrence.node,
            occurrence.key,
        )
        kind = node.kind
        if kind == "session":
            continue
        identity = (field.owner, kind, key)
        expected = _sdk_expected_edge(node, key)
        edge = signed_events._child(node, key)
        actual = (edge.kind, edge.shape, edge.context) if edge is not None else None
        location = f"{occurrence.path} ({field.owner}, {field.location})"
        assert expected == actual, f"{location}: expected relationship {expected}, got {actual}"
        if key in {"owner", "bot_id", "pending"} and identity != (
            "appinfo.AppInfo",
            "application",
            "owner",
        ):
            adjacent.add(identity)
            continue
        if key == "nsfw" and kind == "channel":
            assert field.owner in {
                "channel._BaseGuildChannel",
                "channel.ThreadChannel",
                "interactions.PartialChannel",
            }, (location, field.owner)
            assert "nsfw" not in signed_events._CHANNEL_FIELDS, location
            continue
        if key in _SDK_PROTECTED_VALIDATORS.get(kind, "").split():
            assert key in signed_events._FIELDS.get(kind, {}), (
                f"{location}: missing {kind} validator"
            )
            continue
        if key == "permissions" and kind == "member" and node.context != "summary":
            binding = (field.owner, _sdk_member_binding(dispatch, node), key)
            unsupported.setdefault(binding, set()).add((field.shape, field.optional))
            continue
        if key not in protected or expected is not None:
            continue
        if (
            key == "guild_id"
            or (node.parent is None and key in signed_events._DISPATCH_RULES[dispatch].required)
            or (
                key == "permissions" and kind in {"member", "channel"} and node.context == "summary"
            )
            or (
                key == "owner_id"
                and kind == "channel"
                and node.data.get("type") in {3, *_SDK_THREAD_TYPES}
            )
            or (key == "member_count" and kind in {"guild", "thread_members"})
            or (
                key == "member_count"
                and kind == "channel"
                and node.data.get("type") in _SDK_THREAD_TYPES
            )
            or (kind, key) == ("snapshot", "message")
        ):
            continue
        if (
            field.owner == "emoji.PartialEmoji"
            and key in {"id", "name"}
            and kind == "descriptive"
            and node.parent is not None
            and node.parent.parent is not None
            and node.parent.parent.kind == "component"
            and node.parent.parent.data.get("type") in {5, 6, 7, 8}
            and node.parent.field == "options"
        ):
            continue  # Non-string picker options have no emoji edge; recognized emoji claims fail.
        raise AssertionError(f"{location}: protected field has no {kind} owner")
    assert adjacent == _REVIEWED_ACCESS_ADJACENT, (
        adjacent - _REVIEWED_ACCESS_ADJACENT,
        _REVIEWED_ACCESS_ADJACENT - adjacent,
    )
    expected_unsupported = {row[:3]: {((row[3],), row[4])} for row in _UNSUPPORTED_FIELDS}
    assert unsupported == expected_unsupported, (unsupported, expected_unsupported)
    return occurrences


# The SDK declares a flat union of changes. The target determines each key's meaning.
_SDK_AUDIT_KEYS_BY_ACTION = {
    action: (kind, {key: meaning for meaning, keys in groups for key in keys.split()})
    for actions, kind, groups in (
        (
            (1,),
            "guild",
            (
                ("G", "id guild_id"),
                ("A", "owner_id"),
                (
                    "C",
                    "name description preferred_locale vanity_url_code icon_hash splash_hash discovery_splash_hash banner_hash region afk_timeout default_message_notifications verification_level explicit_content_filter mfa_level widget_enabled afk_channel_id widget_channel_id system_channel_id rules_channel_id public_updates_channel_id",
                ),
            ),
        ),
        (
            (10, 11, 12),
            "channel",
            (
                ("A", "type name permission_overwrites nsfw"),
                ("F", "flags"),
                (
                    "C",
                    "topic rtc_region position bitrate user_limit rate_limit_per_user video_quality_mode default_auto_archive_duration default_thread_rate_limit_per_user available_tags default_reaction_emoji",
                ),
            ),
        ),
        ((13, 14, 15), "overwrite", (("I", "id type"), ("O", "allow deny"))),
        (
            (20, 22, 24, 28),
            "member",
            (("C", "nick avatar_hash banner_hash flags mute deaf communication_disabled_until"),),
        ),
        ((21,), "prune", (("U", "prune_delete_days"),)),
        ((25,), "member", (("M", "$add $remove"),)),
        (
            (30, 31, 32),
            "role",
            (
                ("A", "permissions"),
                ("F", "flags"),
                ("C", "name icon_hash unicode_emoji color position hoist mentionable colors tags"),
            ),
        ),
        (
            (110, 111, 112),
            "thread",
            (
                ("I", "type owner_id"),
                ("F", "flags"),
                ("A", "archived"),
                ("C", "name auto_archive_duration rate_limit_per_user locked applied_tags"),
            ),
        ),
        ((121,), "command_target", (("E", "<target_id>"),)),
        ((23, 26, 27), "participation", (("V", "channel_id user_id"),)),
        (
            (40, 41, 42),
            "invite",
            (("V", "channel_id code max_uses max_age flags temporary inviter_id"),),
        ),
        (
            (50, 51, 52),
            "webhook",
            (
                ("V", "id channel_id type name application_id"),
                ("D", "avatar_hash"),
            ),
        ),
        ((60, 61, 62), "emoji", (("V", "id name available"),)),
        ((72, 73, 74, 75), "message_resource", (("V", "channel_id user_id"),)),
        (
            (80, 81, 82),
            "integration",
            (
                ("V", "id type name application_id enabled"),
                ("D", "expire_behavior enabled_emoticons"),
            ),
        ),
        ((83, 84, 85), "stage", (("V", "id channel_id topic"), ("D", "privacy_level"))),
        (
            (90, 91, 92),
            "sticker",
            (
                ("V", "id name type description"),
                ("D", "tags asset available"),
            ),
        ),
        (
            (100, 101, 102),
            "scheduled",
            (
                ("V", "id name description channel_id entity_type"),
                ("D", "privacy_level status"),
            ),
        ),
        (
            (130, 131, 132),
            "sound",
            (
                ("V", "sound_id name user_id emoji_name available"),
                ("D", "volume"),
            ),
        ),
        (
            (140, 141, 142),
            "automod_rule",
            (
                ("V", "id name enabled"),
                ("D", "trigger_metadata"),
            ),
        ),
        ((143, 144, 145, 146), "automod_execution", (("V", "user_id channel_id"),)),
        ((150, 151), "monetization", (("V", "id"),)),
        (
            (163, 164, 165),
            "onboarding_prompt",
            (
                ("V", "id type title single_select required in_onboarding"),
                ("E", "options"),
            ),
        ),
        ((166, 167), "onboarding", (("V", "default_channel_ids enabled"), ("E", "prompts"))),
        ((190, 191), "home", (("V", "id"),)),
    )
    for action in actions
}
_SDK_AUDIT_KEYS_BY_ACTION[24][1].update({"$add": "M", "$remove": "M"})
for _action in (10, 12, 20, 22, 28, 30, 32, 110, 112):
    _properties = _SDK_AUDIT_KEYS_BY_ACTION[_action][1]
    _properties.update({"id": "I", "guild_id": "G"})
    for _key in _properties.keys() & {
        "type",
        "name",
        "permission_overwrites",
        "permissions",
        "archived",
        "nsfw",
    }:
        if _key != "name" or _action in {10, 12, 110}:
            _properties[_key] = "S"
for _action, (_kind, _properties) in _SDK_AUDIT_KEYS_BY_ACTION.items():
    if any(meaning in {"V", "D"} for meaning in _properties.values()):
        _properties.setdefault("guild_id", "G")


_AUDIT_SIDES = ("old_value", "new_value")
_STRUCTURAL_AUDIT_SIDES = {
    10: "new_value",
    12: "old_value",
    20: "old_value",
    22: "old_value",
    28: "new_value",
    30: "new_value",
    32: "old_value",
    110: "new_value",
    112: "old_value",
}
# The audit wire declaration flattens several unrelated target types.
_AUDIT_TYPE_VALUES = {
    "channel": ((0, 2, 4, 5, 13, 15, 16), (10, 11, 12, 1, None)),
    "thread": ((10, 11, 12), (0, 5, 13, None)),
    "overwrite": ((0, 1, "0", "1"), (2, "00", None)),
    "webhook": ((1, 2, 3), (0, 4, None)),
    "sticker": ((1, 2), (0, 3, None)),
    "onboarding_prompt": ((0, 1), (2, None)),
    "integration": (("discord",), (0, None)),
}
_AUDIT_NULLABLE_NAMES = {("guild", "region"), ("channel", "rtc_region"), ("member", "nick")}
_SDK_AUDIT_EXTENSIONS = {
    1: {"roles": "A", "members": "I", "channels": "I", "threads": "I"},
    10: {"parent_id": "S"},
    11: {"parent_id": "A"},
    12: {"parent_id": "S"},
    **{action: {"roles": "A", "user": "I", "bot": "A"} for action in (20, 22, 24, 28)},
    110: {
        "parent_id": "I",
        "thread_metadata": "S",
        "member": "E",
        "members": "E",
        "newly_created": "C",
    },
    111: {"parent_id": "I", "thread_metadata": "A"},
    112: {"parent_id": "I", "thread_metadata": "S"},
    **{
        action: {"actions": "E", "$add_keyword_filter": "V", "$remove_keyword_filter": "V"}
        for action in (140, 141, 142)
    },
}

_SDK_AUDIT_WIRE_DIFFERENCES = {
    (action, key, side): rule
    for action, (target, properties) in _SDK_AUDIT_KEYS_BY_ACTION.items()
    for key in (*properties, *({"enable_emoticons"} if target == "integration" else ()))
    for side in _AUDIT_SIDES
    for rule in (
        {
            "type": "target type",
            "tags": "role mapping" if target == "role" else "sticker text",
            "communication_disabled_until": "nullable timestamp",
            "enabled_emoticons": "descriptive SDK spelling",
            "enable_emoticons": "boolean wire spelling",
        }.get(key, "nullable text" if (target, key) in _AUDIT_NULLABLE_NAMES else "supplied side"),
    )
}


def _audit_rows_for_tag(action, target, key, tag, reviewed):
    payload, base = _AUDIT_CASES[action]
    target_id = payload.get("target_id")
    allowed = _STRUCTURAL_AUDIT_SIDES.get(action)
    wrong = "old_value" if allowed == "new_value" else "new_value"

    def report(change, expected):
        return {**payload, "changes": [change]}, expected

    def sides(valid, invalid, expected=N, *, pair=False):
        for side in _AUDIT_SIDES:
            if pair:
                yield report({"key": key, side: valid}, U)
                other = "new_value" if side == "old_value" else "old_value"
                yield report({"key": key, side: invalid, other: valid}, U)
            else:
                yield report({"key": key, side: valid}, expected)
                yield report({"key": key, side: invalid}, U)

    if tag == "G":
        if allowed:
            yield report({"key": key, allowed: "1"}, base)
            yield report({"key": key, wrong: "1"}, U)
            yield report(_change(key, "1", "1"), U)
        else:
            yield report(_change(key, "1", "1"), N)
            for side in _AUDIT_SIDES:
                yield report({"key": key, side: "1"}, U if action == 1 else N)
        yield report({"key": key}, U)
        for side in _AUDIT_SIDES:
            for value in ("21", "01", None):
                yield report({"key": key, side: value}, GU)
        return

    if allowed and tag in {"S", "F", "I"}:
        value, invalid = {
            "id": (target_id, "04"),
            "owner_id": ("2", "02"),
            "type": (11 if target == "thread" else 0, 99),
            "name": ("room", False),
            "permissions": ("1024", False),
            "permission_overwrites": ([W], [{"id": "04", "type": 0, "allow": "0", "deny": "0"}]),
            "flags": (0, 2 if target == "role" else 131072),
            "archived": (False, 1),
            "nsfw": (False, 1),
        }[key]
        yield report({"key": key, allowed: value}, base)
        yield report({"key": key, allowed: invalid}, U)
        yield report({"key": key, allowed: None}, U)
        yield report({"key": key, wrong: value}, U)
        yield report(_change(key, value, value), U)
        if key == "id":
            yield report({"key": key, allowed: "29"}, U)
        if key == "flags":
            yield report({"key": key, allowed: 1 if target == "role" else 16}, base)
            yield report({"key": key, allowed: True}, U)
        if action == 110:
            yield {**payload, "target_id": "10", "changes": [{"key": key, allowed: value}]}, U
            if key == "archived":
                yield report({"key": key, allowed: True}, U)
        if action == 112 and key == "type":
            yield report({"key": key, allowed: 12}, U)
        if key == "type":
            valid_types, invalid_types = _AUDIT_TYPE_VALUES[target]
            for kind in valid_types:
                verdict = U if action == 112 and kind != 11 else base
                yield report({"key": key, allowed: kind}, verdict)
                yield report({"key": key, wrong: kind}, U)
            for kind in invalid_types:
                yield report({"key": key, allowed: kind}, U)
        return

    if target == "overwrite":
        if tag == "I":
            valid, invalid = ("4", "5") if key == "id" else (0, 1)
            for value in (valid, "0") if key == "type" else (valid,):
                for change in (
                    _change(key, old=value),
                    _change(key, new=value),
                    _change(key, value, value),
                ):
                    yield {**payload, "changes": [*payload["changes"], change]}, base
            for side in _AUDIT_SIDES:
                for value in (invalid, None):
                    yield (
                        {**payload, "changes": [*payload["changes"], {"key": key, side: value}]},
                        U,
                    )
        elif tag == "O":
            if action == 14:
                old = "1024" if key == "allow" else "0"
                yield report(_change(key, old, old), N)
                yield report(_change(key, old, "0" if key == "allow" else "1024"), Y)
                yield report(_change(key, old=old), U)
                yield report(_change(key, new=old), U)
            else:
                side = "new_value" if action == 13 else "old_value"
                yield payload, Y
                yield report({"key": key, side: "1024" if key == "allow" else "0"}, U)
        else:
            raise AssertionError((action, target, key, tag))
        return

    if tag in {"A", "I", "F"}:
        yield from reviewed[action, key]
        valid, invalid = {
            (1, "owner_id"): ("2", "02"),
            (11, "type"): (0, 99),
            (11, "name"): ("room", False),
            (11, "permission_overwrites"): (
                [W],
                [{"id": "04", "type": 0, "allow": "0", "deny": "0"}],
            ),
            (11, "flags"): (0, 131072),
            (11, "nsfw"): (False, 1),
            (31, "permissions"): ("1024", True),
            (31, "flags"): (0, 2),
            (111, "type"): (11, 12),
            (111, "owner_id"): ("2", "02"),
            (111, "flags"): (0, 131072),
            (111, "archived"): (False, None),
        }[action, key]
        yield report(_change(key, valid, valid), N)
        yield from sides(valid, invalid, pair=True)
        for side in _AUDIT_SIDES:
            if key in {"flags", "type", "owner_id"}:
                other = "new_value" if side == "old_value" else "old_value"
                for malformed in (True, None):
                    yield report({"key": key, side: malformed, other: valid}, U)
        if (action, key) == (111, "type"):
            yield report(_change(key, 12, 12), U)
            yield report(_change(key, 11, 99), U)
        if (action, key) == (111, "owner_id"):
            yield {**payload, "target_id": "14", "changes": [_change(key, "2", "3")]}, U
            yield report(_change(key, 2, "3"), U)
            yield report(_change(key, "2", 3), U)
            for other, expected in (
                (_change("archived", False, True), Y),
                (_change("parent_id", "6", "7"), U),
                (_change("type", 11, 12), U),
            ):
                yield {**payload, "changes": [_change(key, "2", "3"), other]}, expected
        return

    if tag == "M":
        for change, expected in (
            (_change(key, new=[{"id": "5"}]), Y),
            (_change(key, old=[{"id": "5"}]), U),
            (_change(key, [{"id": "5"}], [{"id": "5"}]), U),
            (_change(key, new=[]), U),
            (_change(key, new=[{"id": "5"}, {"id": "5"}]), U),
            (_change(key, new=[{"id": "99"}]), U),
            (_change(key, new=[{"id": "1"}]), U),
            (_change(key, new=[{"id": "05"}]), U),
        ):
            yield report(change, expected)
        other = "$remove" if key == "$add" else "$add"
        yield (
            {
                **payload,
                "changes": [_change(key, new=[{"id": "5"}]), _change(other, new=[{"id": "5"}])],
            },
            U,
        )
        return

    if tag == "C":
        cosmetic_action = {"guild": 1, "channel": 11, "member": 24, "role": 31, "thread": 111}[
            target
        ]
        for example, expected in reviewed[cosmetic_action, key]:
            change = example["changes"][0]
            if action == 110 and "old_value" in change:
                yield report(change, U)
            else:
                yield report(change, base if expected == N else expected)
        if allowed and key == "name":
            yield report(_change(key, old=None), U)
            yield report(_change(key, new=None), U)
            yield report(_change(key, "room", False), U)
            yield report(_change(key, False, "room"), U)
        return

    if tag == "V":
        values = {
            "id": "20",
            "channel_id": "6",
            "user_id": "2",
            "code": "sample",
            "max_uses": 1,
            "max_age": 60,
            "flags": 0,
            "temporary": False,
            "inviter_id": "2",
            "type": _AUDIT_TYPE_VALUES.get(target, ((None,), ()))[0][0],
            "name": "item",
            "application_id": "20",
            "available": True,
            "enabled": True,
            "topic": "topic",
            "description": "description",
            "entity_type": 2,
            "sound_id": "20",
            "emoji_name": "example",
            "title": "title",
            "single_select": False,
            "required": False,
            "in_onboarding": True,
            "default_channel_ids": ["6"],
        }
        if key == "type":
            valid, invalid = _AUDIT_TYPE_VALUES[target]
            for side in _AUDIT_SIDES:
                for value in valid:
                    yield report({"key": key, side: value}, N)
                for value in invalid:
                    yield report({"key": key, side: value}, U)
        else:
            yield from sides(values[key], {})
        return

    if tag == "D":
        value = {
            "avatar_hash": "asset",
            "expire_behavior": 1,
            "enabled_emoticons": True,
            "privacy_level": 2,
            "tags": "example",
            "asset": "asset",
            "available": True,
            "status": 1,
            "volume": 0.5,
            "trigger_metadata": {"keyword_filter": ["example"]},
        }[key]
        for side in _AUDIT_SIDES:
            yield report({"key": key, side: value}, N)
            for nested, verdict in (({"role": X}, Y), ({"role": BAD}, U), ({"guild_id": "21"}, GU)):
                yield report({"key": key, side: nested}, verdict)
        return

    if tag == "E":
        dynamic = key == "<target_id>"
        key = "4" if dynamic else key
        value = (
            K
            if dynamic
            else []
            if key == "prompts"
            else [{"id": "31", "role_ids": ["4"], "channel_ids": []}]
        )
        yield from sides(value, False)
        if dynamic:
            for side in _AUDIT_SIDES:
                yield report({"key": "04", side: K}, U)
                for bad in ({"id": "5"}, {"type": 4}, {"permission": 1}):
                    yield report({"key": "4", side: {**K, **bad}}, U)
        return

    if tag == "U":
        for side in _AUDIT_SIDES:
            yield report({"key": key, side: 1}, U)
        return
    raise AssertionError((action, target, key, tag))


def _sdk_audit_reviewed_cases():
    reviewed = {}
    for case, payload, verdict in [*_AUTHORITY_CASES, *_cosmetic_change_cases()]:
        if (
            case.startswith(("missing-projection-", "unknown-target-"))
            or payload.get("target_id") is None
        ):
            continue
        changes = payload.get("changes", ())
        if len(changes) == 1:
            identity = payload["action_type"], changes[0]["key"]
            reviewed.setdefault(identity, []).append((payload, verdict))
    return reviewed


def _assert_sdk_audit_wire_shapes(fields):
    consumed = set()
    for action, (kind, properties) in _SDK_AUDIT_KEYS_BY_ACTION.items():
        for key in properties:
            for side, field in fields[key].items():
                identity = (action, key, side)
                rule = _SDK_AUDIT_WIRE_DIFFERENCES[identity]
                assert not field.optional, (identity, field.location)
                shape = {
                    "nullable text": ("bool",),
                    "nullable timestamp": ("int",),
                    "descriptive SDK spelling": ("bool",),
                    "role mapping": ("str",),
                    "sticker text": ("str",),
                }.get(rule)
                if shape is not None:
                    assert field.shape == shape, (identity, field.location, field.shape)
                    if rule == "nullable text":
                        values = (("x", N), (None, N), (True, U))
                    elif rule == "nullable timestamp":
                        values = ((Z, N), (None, N), (1, U), ("bad", U))
                    elif rule == "role mapping":
                        values = (({"bot_id": "3"}, N), ("x", U))
                    elif rule == "sticker text":
                        values = (("x", N),)
                    else:
                        values = ((True, N),)
                    payload, base = _AUDIT_CASES[action]
                    for value, verdict in values:
                        _assert_effect(
                            AUDIT,
                            {**payload, "changes": [{"key": key, side: value}]},
                            base if verdict == N else verdict,
                        )
                if rule == "target type":
                    assert field.shape == (
                        "union",
                        ("literal", 0, 1, 2, 3, 4, 5, 6, 13, 15, 16),
                        ("literal", 10, 11, 12),
                    ), (
                        identity,
                        field.location,
                        field.shape,
                    )
                    assert kind in _AUDIT_TYPE_VALUES, identity
                assert identity not in consumed
                consumed.add(identity)

    for action in (80, 81, 82):
        assert "enable_emoticons" not in fields
        payload, _ = _AUDIT_CASES[action]
        for side in _AUDIT_SIDES:
            identity = (action, "enable_emoticons", side)
            assert _SDK_AUDIT_WIRE_DIFFERENCES[identity] == "boolean wire spelling"
            for value, verdict in ((True, N), (1, U)):
                _assert_effect(
                    AUDIT, {**payload, "changes": [{"key": identity[1], side: value}]}, verdict
                )
            consumed.add(identity)
    assert consumed == _SDK_AUDIT_WIRE_DIFFERENCES.keys()


_SDK_AUDIT_EDGES = {
    ("channel", "permission_overwrites"): ("overwrite", "array", "audit"),
    ("channel", "available_tags"): ("forum_tag", "array", ""),
    ("channel", "default_reaction_emoji"): ("reaction_reference", "nullable", ""),
    ("member", "$add"): ("assignment_role", "array", ""),
    ("member", "$remove"): ("assignment_role", "array", ""),
    ("onboarding_prompt", "options"): ("onboarding_option", "array", "stored"),
    ("onboarding", "prompts"): ("onboarding_prompt", "array", ""),
    ("command_target", "<target_id>"): ("command_target", "object", ""),
}


_SDK_AUDIT_EXTENSION_EDGES = {
    (1, "roles"): ("role", "array", "audit_inventory"),
    (1, "members"): ("member", "array", ""),
    (1, "channels"): ("channel", "array", ""),
    (1, "threads"): ("channel", "array", "active_thread"),
    **{(action, "user"): ("user", "object", "audit_member") for action in (20, 22, 24, 28)},
    **{
        (action, "thread_metadata"): ("thread_metadata", "object", "") for action in (110, 111, 112)
    },
    (110, "member"): ("thread_member", "object", "audit_target"),
    (110, "members"): ("thread_member", "array", "audit_target"),
    **{(action, "actions"): ("automod_action", "array", "") for action in (140, 141, 142)},
}


def _assert_sdk_audit_extensions(fields, reviewed):
    members = [B0, {"user": {"id": "3", "bot": True}, "roles": ["4"]}]
    for action, properties in _SDK_AUDIT_EXTENSIONS.items():
        payload, base = _AUDIT_CASES[action]
        target = payload["target_id"]
        allowed = _STRUCTURAL_AUDIT_SIDES.get(action)
        fixtures = {
            "roles": RS if action == 1 else ["4"],
            "members": members if action == 1 else [_AUDIT_THREAD_MEMBER],
            "channels": [C6],
            "threads": [T10],
            "parent_id": "8" if action in (10, 11, 12) else "6",
            "user": {"id": target, "bot": target == "3"},
            "bot": target == "3",
            "thread_metadata": {"archived": False},
            "newly_created": True,
            "member": _AUDIT_THREAD_MEMBER,
            "actions": [{"type": 1}],
            "$add_keyword_filter": ["example"],
            "$remove_keyword_filter": ["example"],
        }
        for key, tag in properties.items():
            assert tag in {"A", "I", "S", "E", "C", "V"} and key not in fields
            for side in _AUDIT_SIDES:
                edge = signed_events._child(_sdk_audit_value_node(action, key), side)
                actual = (edge.kind, edge.shape, edge.context) if edge is not None else None
                assert actual == _SDK_AUDIT_EXTENSION_EDGES.get((action, key)), (action, key, side)
            value = fixtures[key]
            if allowed is not None:
                rows = [({"key": key, allowed: value}, base)]
                wrong = "old_value" if allowed == "new_value" else "new_value"
                rows.append(({"key": key, wrong: value}, U))
            elif tag in {"V", "E"}:
                rows = [({"key": key, side: value}, N) for side in _AUDIT_SIDES]
                rows.extend(({"key": key, side: False}, U) for side in _AUDIT_SIDES)
            else:
                rows = [(_change(key, value, value), N)]
            for change, expected in rows:
                try:
                    _assert_effect(AUDIT, {**payload, "changes": [change]}, expected)
                except AssertionError as error:
                    raise AssertionError((action, key, tag, change, expected)) from error
            for example, verdict in reviewed.get((action, key), ()):
                _assert_effect(AUDIT, example, verdict)


@cache
def _sdk_audit_fields(sdk):
    fields = {}
    for owner, trail in _sdk_object_variants(sdk.resolve("audit_log", "AuditLogChange")):
        assert not trail, owner
        variant = sdk.fields(owner)
        assert set(variant) == {"key", "old_value", "new_value"}, owner
        key_shape = variant["key"].shape
        if key_shape == ("str",):
            keys = ("<target_id>",)
        else:
            assert key_shape[0] == "literal", owner
            keys = key_shape[1:]
        for key in keys:
            assert key not in fields, f"Contradictory audit property {key}"
            fields[key] = {side: variant[side] for side in ("old_value", "new_value")}
    return fields


def _sdk_audit_value_node(action, key):
    audit = signed_events._Node({"action_type": action}, "audit", "", None, "", None, 0)
    return signed_events._Node(
        {"key": "4" if key == "<target_id>" else key},
        "audit_change",
        "",
        audit,
        "changes",
        None,
        0,
    )


def test_sdk_audit_change_keys_have_target_meanings():
    sdk = _installed_sdk()
    actions = sdk.resolve("audit_log", "AuditLogEvent")
    fields = _sdk_audit_fields(sdk)
    assert actions[0] == "literal"
    assert len(actions[1:]) == 67
    assert set(actions[1:]) == set(_SDK_AUDIT_KEYS_BY_ACTION) == set(_AUDIT_CASES)
    assert set(fields) == {
        key for _, properties in _SDK_AUDIT_KEYS_BY_ACTION.values() for key in properties
    }
    assert len(set(fields) - {"<target_id>"}) == 86
    assert "<target_id>" in fields
    assert all(set(sides) == {"old_value", "new_value"} for sides in fields.values())

    routing_errors = []
    exercised = set()
    reviewed = _sdk_audit_reviewed_cases()
    for action, (kind, properties) in _SDK_AUDIT_KEYS_BY_ACTION.items():
        rule = signed_events._AUDIT_RULES[action]
        assert rule.kind == kind, (action, kind, rule)
        for key, meaning in properties.items():
            for side, field in fields[key].items():
                edge = signed_events._child(_sdk_audit_value_node(action, key), side)
                actual = (edge.kind, edge.shape, edge.context) if edge is not None else None
                expected = _SDK_AUDIT_EDGES.get((kind, key))
                if actual != expected:
                    routing_errors.append((action, key, side, field.location, expected, actual))
                if meaning == "C":
                    assert key in signed_events._AUDIT_COSMETIC[kind], (action, key, side)
                elif meaning == "V":
                    assert key in signed_events._AUDIT_RESOURCE_FIELDS[kind], (action, key, side)
            witnesses = list(_audit_rows_for_tag(action, kind, key, meaning, reviewed))
            assert witnesses, (action, key, meaning)
            for payload, expected in witnesses:
                try:
                    _assert_effect(AUDIT, payload, expected)
                except AssertionError as error:
                    raise AssertionError((action, key, meaning, payload, expected)) from error
            exercised.add((action, key, meaning))
    assert exercised == {
        (action, key, tag)
        for action, (_, properties) in _SDK_AUDIT_KEYS_BY_ACTION.items()
        for key, tag in properties.items()
    }
    _assert_sdk_audit_wire_shapes(fields)
    _assert_sdk_audit_extensions(fields, reviewed)

    for action, key, value, expected in (
        (1, "features", [], U),
        (1, "nsfw_level", 0, U),
        (110, "nsfw", False, U),
        (111, "nsfw", False, U),
        (112, "nsfw", False, U),
        (11, "permissions", "8", U),
        (31, "permission_overwrites", [W], U),
        (141, "$add", [{"id": "5"}], U),
        (81, "allow", "8", U),
        (167, "options", [], N),
        (164, "prompts", [], N),
        (21, "prune_delete_days", 1, U),
    ):
        for side in ("old_value", "new_value"):
            edge = signed_events._child(_sdk_audit_value_node(action, key), side)
            if edge is not None:
                routing_errors.append((action, key, side, "unregistered property", None, edge))
            payload, _ = _AUDIT_CASES[action]
            _assert_effect(AUDIT, {**payload, "changes": [{"key": key, side: value}]}, expected)
    assert not routing_errors, "\n".join(map(str, routing_errors))

    for action, key in ((13, "guild_id"), (31, "guild_id"), (25, "guild_id")):
        payload, _ = _AUDIT_CASES[action]
        for side in _AUDIT_SIDES:
            _assert_effect(AUDIT, {**payload, "changes": [{"key": key, side: "21"}]}, GU)
    payload, _ = _AUDIT_CASES[1]
    _assert_effect(AUDIT, {**payload, "changes": [_change("member_count", 2, 2)]}, U)


@pytest.mark.parametrize("action", (30, 32, 112))
@pytest.mark.parametrize("form", ("opposite", "paired"))
def test_audit_structural_cosmetic_name_preserves_invalidation(action, form):
    payload, _ = _AUDIT_CASES[action]
    if form == "paired":
        change = _change("name", "room", "renamed")
    else:
        side = "old_value" if _STRUCTURAL_AUDIT_SIDES[action] == "new_value" else "new_value"
        change = {"key": "name", side: "room"}
    _assert_effect(AUDIT, {**payload, "changes": [change]}, Y)


def test_sdk_message_components_cover_concrete_types():
    expected = {
        (1, "components.ActionRow"),
        (2, "components.ButtonComponent"),
        (3, "components.StringSelectComponent"),
        (4, "components.TextInput"),
        (5, "components.UserSelectComponent"),
        (6, "components.RoleSelectComponent"),
        (7, "components.MentionableSelectComponent"),
        (8, "components.ChannelSelectComponent"),
        (9, "components.SectionComponent"),
        (10, "components.TextComponent"),
        (11, "components.ThumbnailComponent"),
        (12, "components.MediaGalleryComponent"),
        (13, "components.FileComponent"),
        (14, "components.SeparatorComponent"),
        (17, "components.ContainerComponent"),
        (18, "components.LabelComponent"),
        (19, "components.FileUploadComponent"),
        (21, "components.RadioGroupComponent"),
        (22, "components.CheckboxGroupComponent"),
        (23, "components.CheckboxComponent"),
    }
    sdk = _installed_sdk()
    dispatches = {"MESSAGE_CREATE", "MESSAGE_UPDATE"}
    visits = []
    occurrences = []
    for dispatch in sorted(dispatches):
        reached, fields, issues = _sdk_occurrence_walk(sdk, {dispatch})
        assert not issues, sorted(issues)
        visits.extend(reached)
        occurrences.extend(fields)
    numbers = sdk.resolve("components", "ComponentType")
    assert numbers[0] == "literal"
    assert set(numbers[1:]) == {number for number, _ in expected}
    missing = {}
    for dispatch in sorted(dispatches):
        concrete = {
            (number, owner)
            for _, path, owner, number in visits
            if path == f"{dispatch}.components[]"
            and owner not in {"components.SelectMenu", "components.ComponentBase"}
        }
        if concrete != expected:
            missing[dispatch] = {"missing": expected - concrete, "extra": concrete - expected}
        menus = {
            number
            for _, path, owner, number in visits
            if path == f"{dispatch}.components[]" and owner == "components.SelectMenu"
        }
        if menus != {3, 5, 6, 7, 8}:
            missing[f"{dispatch} SelectMenu"] = menus
    assert not missing, missing
    for dispatch in dispatches:
        paths = {(path, owner) for root, path, owner, _ in visits if root == dispatch}
        assert (f"{dispatch}.components[].options[].emoji", "emoji.PartialEmoji") in paths
        assert (f"{dispatch}.components[].options[]", "components.OptionBase") in paths
        for key, numbers, expected_edge in (
            ("options", {21, 22}, signed_events._Edge("group_option", "array")),
            ("default_values", {5, 6, 7, 8}, signed_events._Edge("default_selection", "array")),
        ):
            parents = [
                node
                for occurrence in occurrences
                if occurrence.dispatch == dispatch
                and occurrence.path == f"{dispatch}.components[].{key}"
                and occurrence.key == key
                and (node := occurrence.node).data.get("type") in numbers
            ]
            assert {node.data["type"] for node in parents} == numbers
            assert all(signed_events._child(node, key) == expected_edge for node in parents)


@pytest.mark.parametrize(
    "groups",
    [((("a",), 1), (("a",), 2)), ((("a", "a"), 1),)],
    ids=("across-groups", "within-group"),
)
def test_registry_rejects_duplicate_registration(groups):
    with pytest.raises(ValueError, match="duplicate rule: a"):
        signed_events._registry(*groups)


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
        (
            _frame("GUILD_UPDATE", {"id": "1", "owner_id": "3", "features": [], "nsfw_level": 0}),
            1,
            "yes",
        ),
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
    ScanFacts({}, {}, {}, frozenset(), 0, ()),
)
D = {"id": "20", "channel_id": "6"}
INTERACTION_PAYLOAD = {"id": "20", "application_id": "21", "type": 2}
U2 = {"id": "2", "username": "a", "discriminator": "0", "avatar": None}
U3 = {"id": "3", "username": "b", "discriminator": "0", "avatar": None}
BOT = {**U3, "bot": True}
B0 = {"user": {"id": "2"}, "roles": ["4"], "flags": 0}
B = {**B0, "roles": ["5"]}
V = {"user_id": "2", "channel_id": "6"}
Q = {"id": "1", "owner_id": "2", "features": [], "nsfw_level": 0}
R4 = {"id": "4", "permissions": "1024"}
X = {"id": "4", "permissions": "0"}
BAD = {"id": "4", "permissions": "bad"}
RS = [{"id": "1", "permissions": "0"}, R4, {"id": "5", "permissions": "65536"}]
W = {"type": 0, "id": "4", "allow": "1024", "deny": "0"}
C6 = {
    "id": "6",
    "name": "item-a",
    "type": 0,
    "parent_id": "8",
    "permission_overwrites": [W],
    "nsfw": False,
}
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
            row.scan_facts,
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
    "features",
    "nsfw_level",
    "nsfw",
    "owner_id",
    "member",
    "members",
    "member_count",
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
    ("bare-nsfw", {"nsfw": True}, U),
    ("bare-features", {"features": ["DISCOVERABLE"]}, U),
    ("bare-level", {"nsfw_level": 2}, U),
    ("user-nsfw", {"user": {**U2, "nsfw": None}}, U),
    ("channel-guild-age", {"channel": {"id": "6", "type": 0, "nsfw_level": 0}}, U),
    ("channel-guild-features", {"channel": {"id": "6", "type": 0, "features": []}}, U),
    ("guild-channel-nsfw", {"guild": {"id": "1", "nsfw": False}}, U),
    ("embedded-channel-age", {"channel": {"id": "6", "type": 0, "nsfw": False}}, N),
    ("embedded-guild-features", {"guild": {"id": "1", "features": ["EXAMPLE"]}}, N),
    ("embedded-guild-age", {"guild": {"id": "1", "nsfw_level": 0}}, N),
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


for _case, _thread, _expected in (
    ("absent-archived", {**H, "id": "14"}, U),
    ("public-archived", H, Y),
    ("private-archived", {**H, "id": "12", "type": 12, "parent_id": "7"}, N),
    ("absent-active", {**T10, "id": "14"}, N),
    ("foreign", {**H, "guild_id": "21"}, GU),
    ("changed-descendant", {**T10, "id": "14", "future": {"role": X}}, Y),
):
    _LIVE_BINDINGS.extend(
        [
            (
                f"reference-thread-{_case}",
                MESSAGE,
                {**D, "referenced_message": {**M, "member": {"roles": ["4"]}, "thread": _thread}},
                _expected,
            ),
            (f"update-thread-{_case}", "MESSAGE_UPDATE", {**D, "thread": _thread}, _expected),
            (
                f"interaction-channel-{_case}",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "channel": _thread},
                _expected,
            ),
            (
                f"resolved-channel-{_case}",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "data": _resolved(channels={_thread["id"]: _thread})},
                _expected,
            ),
        ]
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


def _sdk_permission_witnesses():
    return (
        ("member-permissions-guild", GUILD, {**Q, "members": [B0]}, ("members", 0), N),
        ("member-permissions-add", "GUILD_MEMBER_ADD", B0, (), Y),
        ("member-permissions-chunk", "GUILD_MEMBERS_CHUNK", CHUNK, ("members", 0), N),
        ("member-permissions-message", MESSAGE, {**D, "author": U2, "member": B0}, ("member",), N),
        (
            "member-permissions-mention",
            MESSAGE,
            {**D, "mentions": [{**U2, "member": {"roles": ["4"]}}]},
            ("mentions", 0, "member"),
            N,
        ),
        (
            "member-permissions-legacy",
            MESSAGE,
            {**D, "interaction": {"id": "30", "type": 2, "name": "x", "user": U2, "member": B0}},
            ("interaction", "member"),
            N,
        ),
        (
            "member-permissions-reaction",
            REACTION,
            {**V, "message_id": "20", "emoji": {"id": None, "name": "x"}, "member": B0},
            ("member",),
            N,
        ),
        ("member-permissions-typing", "TYPING_START", {**V, "member": B0}, ("member",), N),
        ("member-permissions-voice", VOICE, {**V, "member": B0}, ("member",), N),
        (
            "member-permissions-guild-voice",
            GUILD,
            {**Q, "voice_states": [{**V, "member": B0}]},
            ("voice_states", 0, "member"),
            N,
        ),
        ("member-permissions-update", MEMBER, B0, (), N),
        (
            "member-permissions-thread",
            "THREAD_MEMBERS_UPDATE",
            {
                "id": "10",
                "member_count": 1,
                "added_members": [{"id": "10", "user_id": "2", "member": B0}],
            },
            ("added_members", 0, "member"),
            N,
        ),
    )


@pytest.mark.parametrize(
    "entry", _ALL_UNSUPPORTED_FIELDS, ids=[row[5] for row in _ALL_UNSUPPORTED_FIELDS]
)
def test_sdk_unsupported_fields_return_unknown(entry):
    _, _, key, _, _, witness, _ = entry
    rows = _sdk_permission_witnesses()
    fixtures = {row[0]: row[1:] for row in rows}
    assert len(rows) == len(fixtures)
    assert set(fixtures) == {row[5] for row in _ALL_UNSUPPORTED_FIELDS}
    name, payload, path, control = fixtures[witness]
    _assert_effect(name, payload, control)
    _assert_effect(name, _at(payload, (*path, key), "8"), U)


@pytest.mark.parametrize(
    ("case", "name", "payload", "expected"),
    [
        ("guild-owner-true", GUILD, {**Q, "owner": True}, N),
        ("guild-owner-false", GUILD, {**Q, "owner": False}, N),
        ("guild-owner-changed", GUILD, {**Q, "owner": True, "owner_id": "3"}, Y),
        ("role-tags-matching", "GUILD_ROLE_UPDATE", {"role": {**R4, "tags": {"bot_id": "3"}}}, N),
        ("role-tags-changed", "GUILD_ROLE_UPDATE", {"role": {**X, "tags": {"bot_id": "3"}}}, Y),
        ("member-pending-true", MEMBER, {**B0, "pending": True}, N),
        ("member-pending-false", MEMBER, {**B0, "pending": False}, N),
        ("member-roles-pending-true", MEMBER, {**B, "pending": True}, Y),
        ("member-roles-pending-false", MEMBER, {**B, "pending": False}, Y),
    ],
)
def test_sdk_access_adjacent_fields_have_reviewed_meanings(case, name, payload, expected):
    _assert_effect(name, payload, expected)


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
        {"id": "8", "type": 4, "name": "client-a", "permission_overwrites": [], "nsfw": False},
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
        "guild-summary": ((), {"id", "owner_id", "features", "nsfw_level"}, ("permissions",)),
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
        "category-name": ((), {"id", "type", "permission_overwrites", "nsfw"}, ("name",)),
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

    yield "interaction-skus-absent", INTERACTION, INTERACTION_PAYLOAD, N, "1"
    for label, value, verdict in (
        ("empty", [], N),
        ("canonical", ["20", "21"], N),
        ("null", None, U),
        ("boolean", False, U),
        ("scalar", "20", U),
        ("numeric", [20], U),
        ("leading-zero", ["020"], U),
        ("duplicate", ["20", "20"], U),
        ("foreign", [{"guild_id": "21"}], GU),
    ):
        yield (
            f"interaction-skus-{label}",
            INTERACTION,
            {**INTERACTION_PAYLOAD, "entitlement_sku_ids": value},
            verdict,
            "1",
        )
    yield (
        "interaction-skus-changed-role",
        INTERACTION,
        {**INTERACTION_PAYLOAD, "entitlement_sku_ids": ["20"], "data": _resolved(roles={"4": X})},
        Y,
        "1",
    )

    for label, value, verdict in (
        ("zero", 0, N),
        ("one", 1, N),
        ("two", 2, N),
        ("boolean", True, U),
        ("negative", -1, U),
        ("string", "1", U),
        ("null", None, U),
    ):
        yield (
            f"poll-answer-id-{label}",
            MESSAGE,
            {**D, "poll": {"answers": [{"answer_id": value}]}},
            verdict,
            "1",
        )
    poll = {**D, "poll": {"answers": [{"answer_id": 2}]}}
    yield from reports("poll-answer-id", MESSAGE, poll, ("poll", "answers", 0))

    for context, dispatch, key, payload in (
        ("integration", INTEGRATION, "application", _app({})),
        ("invite", "INVITE_CREATE", "target_application", {"channel_id": "6", "code": "example"}),
        ("message", MESSAGE, "application", D),
    ):
        base = {**payload, key: {"id": "30"}}
        yield f"application-team-{context}-absent", dispatch, base, N, "1"
        for label, value, verdict in (
            ("null", None, N),
            ("valid", _TEAM, N),
            ("boolean", False, U),
            ("array", [], U),
            ("scalar", "team", U),
            ("invalid-id", {**_TEAM, "id": "040"}, U),
            ("conflicting-id", _at(_TEAM, ("members", 0, "team_id"), "41"), U),
            ("contradictory-profile", _at(_TEAM, ("members", 0, "user"), U3), U),
            ("changed-role", {**_TEAM, "future": {"role": X}}, Y),
            ("foreign", {**_TEAM, "future": {"guild_id": "21"}}, GU),
        ):
            yield (
                f"application-team-{context}-{label}",
                dispatch,
                _at(base, (key, "team"), value),
                verdict,
                "1",
            )

    for label, payload, verdict in (
        ("valid", {"id": "20"}, N),
        ("missing", {}, U),
        ("null", {"id": None}, U),
        ("number", {"id": 20}, U),
    ):
        yield f"guild-emoji-id-{label}", "GUILD_EMOJIS_UPDATE", {"emojis": [payload]}, verdict, "1"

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
    yield "application-owner-partial", "INTEGRATION_CREATE", _app({"owner": {"id": "3"}}), N, "1"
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
        _projection().scan_facts,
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
    ("guild-member-count-changed", GUILD, {**Q, "member_count": 3}, Y),
    ("guild-member-count-decreased", GUILD, {**Q, "member_count": 1}, Y),
    ("guild-member-count-equal", GUILD, {**Q, "member_count": 2}, N),
    ("no-projection-guild-member-count", GUILD, {**Q, "member_count": 2}, U),
    (
        "guild-member-count-partial-roster",
        GUILD,
        {**Q, "member_count": 2, "members": [B0]},
        N,
    ),
    (
        "guild-member-count-contradicts-rows",
        GUILD,
        {**Q, "member_count": 1, "members": [B0, {"user": {"id": "3"}, "roles": []}]},
        U,
    ),
    (
        "guild-member-count-equal-changed-member",
        GUILD,
        {**Q, "member_count": 2, "members": [{**B0, "roles": []}]},
        Y,
    ),
    (
        "guild-member-count-equal-changed-role",
        GUILD,
        {**Q, "member_count": 2, "roles": [RS[0], X, RS[2]]},
        Y,
    ),
    (
        "guild-member-count-equal-unresolved-member",
        GUILD,
        {**Q, "member_count": 2, "members": [{"user": {"id": "20"}, "roles": []}]},
        U,
    ),
    *[
        (f"guild-member-count-invalid-{value!r}", GUILD, {**Q, "member_count": value}, U)
        for value in (0, -1, True, "2", None)
    ],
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
    (
        "inventory-manage-server",
        GUILD,
        {**Q, "roles": [RS[0], {**R4, "permissions": "1056"}, RS[2]]},
        Y,
    ),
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
        "overwrite-manage-server-allow",
        CHANNEL,
        {**C6, "permission_overwrites": [{**W, "allow": "1056"}]},
        N,
    ),
    (
        "overwrite-manage-server-deny",
        CHANNEL,
        {**C6, "permission_overwrites": [{**W, "deny": "32"}]},
        N,
    ),
    (
        "overwrite-manage-server-only",
        CHANNEL,
        {**C6, "permission_overwrites": [W, {"id": "5", "type": 0, "allow": "0", "deny": "32"}]},
        N,
    ),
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
        {"id": "8", "type": 4, "name": "group", "permission_overwrites": [], "nsfw": False},
        N,
    ),
    (
        "category-overwrites",
        CHANNEL,
        {"id": "8", "type": 4, "name": "group", "permission_overwrites": [W], "nsfw": False},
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


_CHANNEL_CASES.extend(
    [
        ("room-no-member-count", CHANNEL, C6, N),
        ("dm-no-member-count", CHANNEL, {"id": "30", "type": 1}, GN),
        ("group-dm-member-count", CHANNEL, {"id": "30", "type": 3, "member_count": 0}, GU),
        *[
            (f"room-member-count-{count}", CHANNEL, {**C6, "member_count": count}, U)
            for count in (0, 2)
        ],
        *[
            (
                f"dm-member-count-{count}",
                CHANNEL,
                {"id": "30", "type": 1, "member_count": count},
                GU,
            )
            for count in (0, 2)
        ],
        (
            "summary-thread-member-count-without-type",
            INTERACTION,
            {**INTERACTION_PAYLOAD, "channel": {"id": "10", "member_count": 0}},
            N,
        ),
        (
            "summary-room-member-count-without-type",
            INTERACTION,
            {**INTERACTION_PAYLOAD, "channel": {"id": "6", "member_count": 0}},
            U,
        ),
        (
            "summary-thread-member-count-with-invalid-type",
            INTERACTION,
            {**INTERACTION_PAYLOAD, "channel": {"id": "10", "type": None, "member_count": 0}},
            U,
        ),
        ("unbound-member-count", MESSAGE, {**D, "future": {"member_count": 0}}, U),
    ]
)


@pytest.mark.parametrize(("name", "payload", "expected"), _cases(_CHANNEL_CASES))
def test_channel_comparison_and_permission_normalization(name, payload, expected):
    _assert_effect(name, payload, expected, guild=None if expected in (GU, GN) else "1")


_NEW_THREAD = {**T10, "id": "14"}
_SINGULAR = {**_NEW_THREAD, "member": {"flags": 0, "join_timestamp": Z}}
_ADDED_PRESENCE = {"id": "10", "user_id": "3", "presence": {"user": {"id": "3", "bot": False}}}
_THREAD_CASES = [
    ("thread-member-count-zero", THREAD, {**T10, "member_count": 0}, N),
    ("member-update-count-zero", ADDED, {"id": "10", "member_count": 0}, N),
    ("thread-report-foreign", THREAD, {**H, "future": {"guild_id": "21"}}, GU),
    ("thread-report-changed-descendant", THREAD, {**_NEW_THREAD, "future": {"role": X}}, Y),
    *[
        (f"thread-member-count-invalid-{value!r}", THREAD, {**T10, "member_count": value}, U)
        for value in (False, -1, None, "2")
    ],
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
    ("sync-unknown-parent", SYNC, {"threads": [], "members": [], "channel_ids": ["99"]}, U),
    (
        "sync-mixed-parent",
        SYNC,
        {"threads": [T10], "members": [], "channel_ids": ["6", "99"]},
        U,
    ),
    (
        "sync-mixed-parent-omission",
        SYNC,
        {"threads": [], "members": [], "channel_ids": ["6", "99"]},
        U,
    ),
    ("sync-category-parent", SYNC, {"threads": [], "members": [], "channel_ids": ["8"]}, U),
    ("sync-thread-parent", SYNC, {"threads": [], "members": [], "channel_ids": ["10"]}, U),
    ("sync-news-parent", SYNC, {"threads": [], "members": [], "channel_ids": ["9"]}, N),
    (
        "sync-mixed-known",
        SYNC,
        {"threads": [T10], "members": [], "channel_ids": ["6", "7"]},
        N,
    ),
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
        row.scan_facts,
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
    ("room-age-equal", 11, "6", "nsfw", False, False, N),
    ("room-age-changed", 11, "6", "nsfw", False, True, Y),
    ("room-age-both-different", 11, "6", "nsfw", True, True, Y),
    ("room-age-malformed", 11, "6", "nsfw", False, 1, U),
    ("room-age-missing", 11, "6", "nsfw", False, MISSING, U),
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
    ("overwrite-manage-server", 11, "6", "permission_overwrites", [W], [{**W, "allow": "1056"}], N),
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
    ("role-manage-server", 31, "4", "permissions", "1024", "1056", Y),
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


_MANAGE_SERVER_PROJECTION = {1: replace(_projection(), roles={"1": 0, "4": 40, "5": 65536})}


@pytest.mark.parametrize(
    ("payload", "expected", "projections"),
    _cases(
        [
            (case, payload, expected, {} if case.startswith("missing-projection-") else None)
            for case, payload, expected in [*_AUTHORITY_CASES, *_cosmetic_change_cases()]
        ]
        + [
            (case, payload, expected, _MANAGE_SERVER_PROJECTION)
            for case, payload, expected in [
                *_two_sided("role-manage-server-unchanged", 31, "4", "permissions", "40", "41", N),
                *_two_sided("role-manage-server-removed", 31, "4", "permissions", "40", "8", Y),
            ]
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
        "allow-manage-server",
        _audit(14, "6", _change("allow", "1024", "1056"), options=OVERWRITE_OPTIONS),
        N,
    ),
    (
        "deny-manage-server",
        _audit(14, "6", _change("deny", "0", "32"), options=OVERWRITE_OPTIONS),
        N,
    ),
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


_EVENT_FIELDS.extend(
    [
        ("wire-guild-feature-unfamiliar", GUILD, {**Q, "features": ["EXAMPLE"]}, N),
        ("wire-guild-feature-change", GUILD, {**Q, "features": ["PREVIEW_ENABLED"]}, Y),
        ("wire-guild-feature-duplicate", GUILD, {**Q, "features": ["EXAMPLE", "EXAMPLE"]}, U),
        ("wire-guild-level-bool", GUILD, {**Q, "nsfw_level": True}, U),
        ("wire-guild-level-full-omitted", GUILD, _without(Q, "nsfw_level"), U),
        ("wire-guild-partial-omitted", MESSAGE, {**D, "guild": {"id": "1"}}, N),
        ("wire-known-full-omitted", CHANNEL, _without(C6, "nsfw"), U),
        ("wire-thread-omitted", THREAD, T10, N),
        ("wire-thread-false", THREAD, {**T10, "nsfw": False}, N),
        ("wire-thread-true", THREAD, {**T10, "nsfw": True}, U),
        (
            "wire-private-thread-true",
            THREAD,
            {**T10, "id": "12", "type": 12, "parent_id": "7", "nsfw": True},
            N,
        ),
        *(
            (f"wire-guild-level-{level}", GUILD, {**Q, "nsfw_level": level}, N if level == 0 else Y)
            for level in (0, 1, 2, 3)
        ),
        *(
            (
                f"wire-interaction-feature-{case}",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1", **fields}},
                expected,
            )
            for case, fields, expected in (
                ("unfamiliar", {"features": ["EXAMPLE"]}, N),
                ("change", {"features": ["DISCOVERABLE"]}, Y),
                ("duplicate", {"features": ["EXAMPLE", "EXAMPLE"]}, U),
                ("omitted", {}, N),
            )
        ),
        *(
            (
                f"wire-known-partial-{case}",
                INTERACTION,
                {
                    **INTERACTION_PAYLOAD,
                    "data": _resolved(channels={"6": {"id": "6", "type": 0, **fields}}),
                },
                expected,
            )
            for case, fields, expected in (
                ("omitted", {}, N),
                ("true", {"nsfw": True}, Y),
                ("null", {"nsfw": None}, U),
                ("malformed", {"nsfw": 1}, U),
            )
        ),
    ]
)
_AGE_WIRE_FIELDS = [
    (
        label,
        CHANNEL,
        {
            "id": channel_id,
            "type": kind,
            "name": "item-a",
            "parent_id": None,
            "permission_overwrites": [],
            "nsfw": nsfw,
        },
        N,
    )
    for label, channel_id, kind, nsfw in (
        ("wire-voice-malformed", "40", 2, 1),
        ("wire-stage-malformed", "41", 13, 1),
        ("wire-null-room-true", "42", 0, True),
        ("wire-null-category-malformed", "43", 4, 1),
    )
]
_AGE_WIRE_FIELDS.append(
    (
        "wire-partial-certified-null",
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "data": _resolved(channels={"42": {"id": "42", "type": 0, "nsfw": 1}}),
        },
        N,
    )
)
_EVENT_FIELDS.extend(_AGE_WIRE_FIELDS)
_AGE_WIRE_IDS = {row[0] for row in _AGE_WIRE_FIELDS}


@pytest.mark.parametrize(
    ("name", "payload", "expected", "sequence", "projections"),
    _cases(
        [
            (*row, 2, {1: _age_wire_projection()} if row[0] in _AGE_WIRE_IDS else None)
            for row in _EVENT_FIELDS
        ]
        + [
            ("sequence-bool", "MESSAGE_DELETE", D, U, False, None),
            ("sequence-valid", "MESSAGE_DELETE", D, N, 2, None),
        ]
    ),
)
def test_event_field_presence_nullability_and_ranges(
    name, payload, expected, sequence, projections
):
    _assert_effect(
        name,
        payload,
        expected,
        guild=None if expected in (GU, GN) else "1",
        sequence=sequence,
        projections=projections,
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
    "21",
    "22",
    "3",
    P21.roles,
    {"22": (False, ("24",)), "3": (True, ("24",))},
    {},
    ScanFacts({}, {}, {}, frozenset(), 0, ()),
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
    assert signed_events._PERMISSION_MASK == signed_contents.PERMISSION_MASK == 66568
    assert signed_events._ROLE_PERMISSION_MASK == signed_contents.ROLE_PERMISSION_MASK == 66600
    assert signed_events._ROOM_TYPES == signed_contents.ROOM_TYPES == {0, 2, 5, 13, 15, 16}
    assert signed_events.AGE_ROOM_TYPES == audience_rest.AGE_ROOM_TYPES == {0, 5, 15, 16}
    assert (
        signed_events._THREAD_PARENTS
        == audience_rest.THREAD_PARENT_TYPES
        == {
            10: {5},
            11: {0, 15, 16},
            12: {0},
        }
    )
    assert signed_events._COSMETIC_FLAGS == audience_rest.COSMETIC_CHANNEL_FLAGS == 32786


@pytest.mark.parametrize(
    ("certified", "observed", "expected"),
    [
        (0, "0", N),
        (0, "1", N),
        (8, "8", N),
        (1024, "1024", N),
        (65536, "65536", N),
        (8, "40", Y),
        (40, "8", Y),
        (40, "40", N),
        (40, "41", N),
        (66600, "9223372036854775807", N),
        (66568, "9223372036854775807", Y),
        (0, "32", Y),
        (32, "0", Y),
    ],
)
def test_role_comparison_masks_permission_bits(certified, observed, expected):
    row = _projection()
    projected = replace(row, roles={**row.roles, "4": certified})
    _assert_effect(
        "GUILD_ROLE_UPDATE",
        {"role": {"id": "4", "permissions": observed}},
        expected,
        projections={1: projected},
    )


@pytest.mark.parametrize("bits", ["9223372036854775808", "-1", "1.0", True, "", "١"])
def test_role_comparison_rejects_invalid_permission_bits(bits):
    _assert_effect("GUILD_ROLE_UPDATE", {"role": {"id": "4", "permissions": bits}}, U)


_REQUIRED_FIELDS = {
    "GUILD_CREATE": (("id",),),
    "GUILD_DELETE": (("id",),),
    GUILD: (("id",), ("owner_id",), ("features",), ("nsfw_level",)),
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
    CHANNEL: (("id",), ("type",), ("name",), ("parent_id",), ("permission_overwrites",), ("nsfw",)),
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


def _wire_effect_witnesses(labels):
    cases = {}
    groups = (
        ((case, name, payload, expected, "1") for case, name, payload, expected in _EXEMPTIONS),
        _extend_exemption_cases(),
        _new_exemption_cases(),
        _bad_reference_ids(),
        ((case, name, payload, expected, "1") for case, name, payload, expected in _EVENT_FIELDS),
    )
    for group in groups:
        for case, name, payload, expected, guild in group:
            if case not in labels:
                continue
            assert case not in cases, f"Duplicate wire witness {case}"
            cases[case] = (name, payload, expected, guild)
    return cases


def test_application_command_has_no_channel_age_authority():
    payload, _ = _DISPATCH_CASES[COMMAND]
    _assert_effect(COMMAND, {**payload, "nsfw": False}, U)
    _assert_effect(
        INTERACTION,
        {
            **INTERACTION_PAYLOAD,
            "future": {"application_command": {"name": "item-a", "nsfw": None}},
        },
        GU,
        guild=None,
    )


_AGE_CATEGORY = {"id": "8", "type": 4, "name": "item-a", "permission_overwrites": [], "nsfw": False}


@pytest.mark.parametrize(
    ("name", "payload", "expected", "mode"),
    _cases(
        [
            ("full-no-features", GUILD, _without(Q, "features"), U, "default"),
            ("full-no-level", GUILD, _without(Q, "nsfw_level"), U, "default"),
            ("full-same", GUILD, Q, N, "default"),
            (
                "unfamiliar-features",
                GUILD,
                {
                    **Q,
                    "features": ["EXAMPLE", "COMMUNITY", "MEMBER_VERIFICATION_GATE_ENABLED"],
                },
                N,
                "default",
            ),
            (
                "reordered-features",
                GUILD,
                {**Q, "features": ["COMMUNITY", "EXAMPLE"]},
                N,
                "default",
            ),
            (
                "discovery-changed",
                GUILD,
                {**Q, "features": ["DISCOVERABLE"]},
                Y,
                "default",
            ),
            (
                "preview-changed",
                GUILD,
                {**Q, "features": ["PREVIEW_ENABLED"]},
                Y,
                "default",
            ),
            (
                "both-reordered",
                GUILD,
                {**Q, "features": ["PREVIEW_ENABLED", "DISCOVERABLE"]},
                N,
                "both",
            ),
            ("both-removed", GUILD, Q, Y, "both"),
            (
                "duplicate-unknown",
                GUILD,
                {**Q, "features": ["EXAMPLE", "EXAMPLE"]},
                U,
                "default",
            ),
            ("invalid-null-features", GUILD, {**Q, "features": None}, U, "default"),
            ("invalid-string-features", GUILD, {**Q, "features": "EXAMPLE"}, U, "default"),
            ("nonstring-feature", GUILD, {**Q, "features": [True]}, U, "default"),
            ("bool-level", GUILD, {**Q, "nsfw_level": False}, U, "default"),
            ("float-level", GUILD, {**Q, "nsfw_level": 0.0}, U, "default"),
            ("unsupported-level", GUILD, {**Q, "nsfw_level": 4}, U, "default"),
            ("no-projection", GUILD, Q, U, "absent"),
            (
                "competing-owner-change",
                GUILD,
                {**Q, "owner_id": "3", "features": [0]},
                U,
                "default",
            ),
            (
                "partial-omitted",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1"}},
                N,
                "default",
            ),
            (
                "partial-unfamiliar",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1", "features": ["EXAMPLE"]}},
                N,
                "default",
            ),
            (
                "partial-changed",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1", "features": ["DISCOVERABLE"]}},
                Y,
                "default",
            ),
            (
                "partial-duplicate",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1", "features": ["EXAMPLE", "EXAMPLE"]}},
                U,
                "default",
            ),
            (
                "partial-no-projection",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "1", "features": []}},
                U,
                "absent",
            ),
            (
                "partial-guild-conflict",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "guild": {"id": "21", "features": []}},
                GU,
                "default",
            ),
            (
                "reference-guild",
                MESSAGE,
                {
                    **D,
                    "message_reference": REF,
                    "referenced_message": {
                        "id": "30",
                        "channel_id": "7",
                        "guild": {"id": "21", "features": ["PREVIEW_ENABLED"]},
                    },
                },
                (EventEffect(1, "no"), EventEffect(21, "yes")),
                "both-guilds",
            ),
            *[
                (
                    f"level-{level}",
                    GUILD,
                    {**Q, "nsfw_level": level},
                    N if level == 0 else Y,
                    "default",
                )
                for level in (0, 1, 2, 3)
            ],
        ]
    ),
)
def test_guild_preview_and_age_reports(name, payload, expected, mode):
    projections = None
    if mode == "both":
        row = _projection()
        projections = {
            1: replace(
                row,
                scan_facts=replace(
                    row.scan_facts,
                    preview_features=("DISCOVERABLE", "PREVIEW_ENABLED"),
                ),
            )
        }
    elif mode == "absent":
        projections = {}
    elif mode == "both-guilds":
        projections = {1: _projection(), 21: P21}
    _assert_effect(name, payload, expected, projections=projections)


@pytest.mark.parametrize(
    ("name", "payload", "expected", "mode"),
    _cases(
        [
            ("known-room-false", CHANNEL, C6, N, "default"),
            ("known-room-true", CHANNEL, {**C6, "nsfw": True}, Y, "default"),
            ("known-room-missing", CHANNEL, _without(C6, "nsfw"), U, "default"),
            ("known-room-malformed", CHANNEL, {**C6, "nsfw": 0}, U, "default"),
            ("known-category-false", CHANNEL, _AGE_CATEGORY, N, "default"),
            ("known-category-true", CHANNEL, {**_AGE_CATEGORY, "nsfw": True}, Y, "default"),
            ("known-category-missing", CHANNEL, _without(_AGE_CATEGORY, "nsfw"), U, "default"),
            ("known-category-malformed", CHANNEL, {**_AGE_CATEGORY, "nsfw": None}, U, "default"),
            (
                "known-room-partial",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "channel": {"id": "6", "type": 0}},
                N,
                "default",
            ),
            (
                "known-category-partial",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "channel": {"id": "8", "type": 4}},
                N,
                "default",
            ),
            (
                "unknown-room-false",
                CHANNEL,
                {**C6, "id": "42", "parent_id": None, "permission_overwrites": []},
                N,
                "extended",
            ),
            (
                "unknown-room-malformed",
                CHANNEL,
                {
                    **C6,
                    "id": "42",
                    "parent_id": None,
                    "permission_overwrites": [],
                    "nsfw": 1,
                },
                N,
                "extended",
            ),
            (
                "unknown-category-true",
                CHANNEL,
                {**_AGE_CATEGORY, "id": "43", "nsfw": True},
                N,
                "extended",
            ),
            (
                "unknown-category-missing",
                CHANNEL,
                _without({**_AGE_CATEGORY, "id": "43"}, "nsfw"),
                N,
                "extended",
            ),
            ("missing-entry", CHANNEL, C6, U, "missing-room"),
            ("room-to-voice", CHANNEL, {**C6, "type": 2}, Y, "default"),
            (
                "direct-message",
                INTERACTION,
                {
                    **INTERACTION_PAYLOAD,
                    "channel": {"id": "40", "type": 1, "nsfw": {"example": True}},
                },
                GN,
                "direct",
            ),
            (
                "direct-message-structure",
                INTERACTION,
                {
                    **INTERACTION_PAYLOAD,
                    "channel": {"id": "40", "type": 1, "nsfw": 1, "parent_id": "8"},
                },
                GU,
                "direct",
            ),
            (
                "direct-message-guild",
                INTERACTION,
                {**INTERACTION_PAYLOAD, "channel": {"id": "40", "type": 1, "nsfw": False}},
                U,
                "default",
            ),
            *[
                (f"{case}{suffix}", name, {**payload, "nsfw": value}, Y, "default")
                for case, name, payload in (
                    ("create-malformed", "CHANNEL_CREATE", {"id": "40", "type": 0}),
                    ("create-known-malformed", "CHANNEL_CREATE", C6),
                    ("delete-malformed", "CHANNEL_DELETE", C6),
                    ("delete-absent-malformed", "CHANNEL_DELETE", {"id": "40", "type": 0}),
                )
                for suffix, value in (("", 1), ("-null", None))
            ],
        ]
    ),
)
def test_channel_age_reports_use_certified_kind(name, payload, expected, mode):
    projections = None
    if mode == "extended":
        projections = {1: _age_wire_projection()}
    elif mode == "missing-room":
        row = _projection()
        projections = {
            1: replace(row, scan_facts=replace(row.scan_facts, room_nsfw={"7": False, "9": False}))
        }
    _assert_effect(
        name, payload, expected, guild=None if mode == "direct" else "1", projections=projections
    )


@pytest.mark.parametrize(
    ("name", "payload", "expected", "mode"),
    _cases(
        [
            ("public-omitted", THREAD, T10, N, "default"),
            ("public-false", THREAD, {**T10, "nsfw": False}, N, "default"),
            ("public-true", THREAD, {**T10, "nsfw": True}, U, "default"),
            ("public-null", THREAD, {**T10, "nsfw": None}, U, "default"),
            ("public-numeric", THREAD, {**T10, "nsfw": 0}, U, "default"),
            ("public-object", THREAD, {**T10, "nsfw": {"example": True}}, U, "default"),
            ("new-active-true", "THREAD_CREATE", {**T10, "id": "13", "nsfw": True}, U, "default"),
            ("new-active-false", "THREAD_CREATE", {**T10, "id": "13", "nsfw": False}, N, "default"),
            (
                "announcement-compatible",
                "THREAD_CREATE",
                {**T10, "id": "13", "type": 10, "parent_id": "9", "nsfw": True},
                U,
                "default",
            ),
            ("known-exception", THREAD, {**T10, "nsfw": True}, N, "exception"),
            ("excluded-parent-false", THREAD, {**T10, "nsfw": False}, N, "restricted-parent"),
            ("excluded-parent-malformed", THREAD, {**T10, "nsfw": 1}, N, "restricted-parent"),
            ("excluded-category-null", THREAD, {**T10, "nsfw": None}, N, "restricted-category"),
            (
                "private-nsfw",
                THREAD,
                {**T10, "id": "12", "type": 12, "parent_id": "7", "nsfw": True},
                N,
                "default",
            ),
            ("incompatible-parent", THREAD, {**T10, "parent_id": "9", "nsfw": False}, U, "default"),
            (
                "missing-parent",
                "THREAD_CREATE",
                {**T10, "id": "13", "parent_id": "99", "nsfw": False},
                U,
                "default",
            ),
            ("missing-parent-evidence", THREAD, T10, U, "missing-parent-age"),
            ("missing-projection", THREAD, T10, U, "absent"),
            ("archive", THREAD, H, Y, "default"),
            ("archive-age-uncertainty", THREAD, {**H, "nsfw": True}, U, "default"),
            ("absent-archive", THREAD, {**H, "id": "13", "nsfw": False}, U, "default"),
            (
                "private-archive",
                THREAD,
                {**H, "id": "12", "type": 12, "parent_id": "7", "nsfw": True},
                N,
                "default",
            ),
        ]
    ),
)
def test_thread_age_reports_follow_inheritance(name, payload, expected, mode):
    row = _projection()
    if mode == "absent":
        projections = {}
    elif mode == "default":
        projections = None
    else:
        changes = {
            "exception": {"unknown_threads": frozenset({"10"})},
            "restricted-parent": {"room_nsfw": {"6": True, "7": False, "9": False}},
            "restricted-category": {"category_nsfw": {"8": True}},
            "missing-parent-age": {"room_nsfw": {"7": False, "9": False}},
        }[mode]
        projections = {1: replace(row, scan_facts=replace(row.scan_facts, **changes))}
    _assert_effect(name, payload, expected, projections=projections)


@pytest.mark.parametrize(
    ("assertion", "expected"),
    [
        pytest.param({"role": X}, Y, id="changed-role"),
        pytest.param({"permissions": "1024"}, U, id="unowned-permission"),
        pytest.param({"guild_id": "21"}, GU, id="conflicting-guild"),
    ],
)
def test_age_assertions_preserve_nested_authority_and_scope(assertion, expected):
    _assert_effect(
        CHANNEL,
        {
            **C6,
            "id": "42",
            "parent_id": None,
            "permission_overwrites": [],
            "nsfw": assertion,
        },
        expected,
        projections={1: _age_wire_projection()},
    )


@pytest.mark.parametrize(
    ("payload", "expected", "mode"),
    _cases(
        [
            (
                "old-different-new-equal",
                _audit(11, "6", _change("nsfw", True, False)),
                Y,
                "default",
            ),
            (
                "new-different-old-equal",
                _audit(11, "6", _change("nsfw", False, True)),
                Y,
                "default",
            ),
            ("paired-different", _audit(11, "6", _change("nsfw", True, True)), Y, "default"),
            ("paired-equal", _audit(11, "6", _change("nsfw", False, False)), N, "default"),
            ("malformed-old", _audit(11, "6", _change("nsfw", 0, False)), U, "default"),
            ("malformed-new", _audit(11, "6", _change("nsfw", False, None)), U, "default"),
            ("known-room-missing-old", _audit(11, "6", _change("nsfw", new=False)), U, "default"),
            ("known-room-missing-new", _audit(11, "6", _change("nsfw", old=False)), U, "default"),
            ("known-category", _audit(11, "8", _change("nsfw", False, True)), Y, "default"),
            ("unknown-room-paired", _audit(11, "42", _change("nsfw", None, 1)), N, "extended"),
            (
                "unknown-room-missing-old",
                _audit(11, "42", _change("nsfw", new=None)),
                U,
                "extended",
            ),
            (
                "unknown-room-missing-new",
                _audit(11, "42", _change("nsfw", old=None)),
                U,
                "extended",
            ),
            ("unknown-category-paired", _audit(11, "43", _change("nsfw", {}, None)), N, "extended"),
            ("voice-paired", _audit(11, "40", _change("nsfw", 1, None)), N, "extended"),
            ("stage-paired", _audit(11, "41", _change("nsfw", None, 1)), N, "extended"),
            ("stage-missing-side", _audit(11, "41", _change("nsfw", old=False)), U, "extended"),
            ("unresolved-target", _audit(11, "99", _change("nsfw", False, False)), U, "default"),
            ("incompatible-target", _audit(11, "10", _change("nsfw", False, False)), U, "default"),
            ("10-new-only", _audit(10, "40", _change("nsfw", new=False)), Y, "default"),
            ("10-old-only", _audit(10, "40", _change("nsfw", old=False)), U, "default"),
            ("10-pair", _audit(10, "40", _change("nsfw", True, False)), U, "default"),
            ("10-malformed", _audit(10, "40", _change("nsfw", new=1)), U, "default"),
            ("12-old-only", _audit(12, "6", _change("nsfw", old=True)), Y, "default"),
            ("12-new-only", _audit(12, "6", _change("nsfw", new=True)), U, "default"),
            ("12-pair", _audit(12, "6", _change("nsfw", True, False)), U, "default"),
            ("12-malformed", _audit(12, "6", _change("nsfw", old=None)), U, "default"),
            ("1-features", _audit(1, "1", _change("features", [], ["DISCOVERABLE"])), U, "default"),
            ("1-nsfw-level", _audit(1, "1", _change("nsfw_level", 0, 1)), U, "default"),
            ("110-new-only", _audit(110, "13", _change("nsfw", new=False)), U, "default"),
            ("111-paired", _audit(111, "10", _change("nsfw", False, False)), U, "default"),
            ("112-old-only", _audit(112, "10", _change("nsfw", old=False)), U, "default"),
        ]
    ),
)
def test_audit_age_sides_and_excluded_targets(payload, expected, mode):
    _assert_effect(
        AUDIT,
        payload,
        expected,
        projections={1: _age_wire_projection()} if mode == "extended" else None,
    )
