"""Signed MCP caller identity: keys, claims per platform, signing with a jti per request."""

from __future__ import annotations

import datetime as dt
import json
import re
import uuid
from pathlib import Path
from typing import Any

import jwt as pyjwt
import pytest
from cryptography.hazmat.primitives import serialization
from daimon.core.config import McpIdentitySettings
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.mcp_identity import (
    WAKE_REASONS,
    IdentityClaims,
    IdentitySigner,
    RelayBinding,
    RequesterBodyError,
    ReservedAudience,
    SigningKey,
    SigningKeyError,
    TurnPlace,
    caller_claims,
    encode_seed,
    generate_signing_key,
    identity_relay_urls,
    load_signing_key,
    matching_turn,
    parse_relay_claim,
    public_jwk,
    public_pem,
    relay_server_name,
    relay_url,
    requester_conversation,
    routine_conversation,
    routine_revision,
    stamp_requester,
    watch_conversation,
)
from daimon.core.stores.domain import Role, TurnOriginRow, WatchRow
from hypothesis import assume, example, given
from hypothesis import strategies as st
from pydantic import ValidationError

NOW = dt.datetime(2026, 10, 1, 12, 0, tzinfo=dt.UTC)
PUBLIC_URL = "https://daimon.example.com/mcp"


def _claims(platform: str, user: str, ws: str, place: TurnPlace | None):
    return caller_claims(
        issuer="daimon-test",
        audience="https://tools.example.com",
        agent_id="agent-1",
        platform=platform,
        workspace_id=ws,
        platform_user_id=user,
        agent_name="Helper",
        place=place,
    )


def _decode(token: str, key: SigningKey | None = None) -> dict[str, Any]:
    key = key or generate_signing_key()
    return pyjwt.decode(
        token,
        key.public_key(),
        algorithms=["EdDSA"],
        audience="https://tools.example.com",
        options={"verify_exp": False},
    )


def test_seed_round_trips_and_pem_loads_the_same_key() -> None:
    key = generate_signing_key()
    from_seed = load_signing_key(encode_seed(key))
    pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    assert public_jwk(from_seed) == public_jwk(key), "a seed must load back to the same key"
    assert public_jwk(load_signing_key(pem)) == public_jwk(key), "a PEM must load the same key"
    assert public_pem(key).startswith("-----BEGIN PUBLIC KEY-----"), "public PEM is SPKI"
    assert public_jwk(key)["crv"] == "Ed25519", "the JWK names its curve"


@pytest.mark.parametrize(
    "value",
    ["not a key", "c2hvcnQ", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----"],
)
def test_load_signing_key_refuses_bad_values_without_quoting_them(value: str) -> None:
    with pytest.raises(SigningKeyError) as raised:
        load_signing_key(value)
    assert value not in str(raised.value), "the error must not echo the secret"


@pytest.mark.parametrize(
    ("platform", "user", "ws", "channel", "msg"),
    [
        ("discord", "123", "456", "789", "1011"),
        ("slack", "U123", "T123", "C123", "1700000000.000100"),
        ("teams", "aad-object-id", "entra-tenant", "19:abc@thread.tacv2;messageid=1", "1"),
    ],
)
def test_person_turn_claims_name_platform_ids(
    platform: str, user: str, ws: str, channel: str, msg: str
) -> None:
    key = generate_signing_key()
    token = IdentitySigner(key, door_names=frozenset()).token(
        _claims(platform, user, ws, TurnPlace(channel, msg)), now=NOW
    )
    header = pyjwt.get_unverified_header(token)
    payload = _decode(token, key)
    assert header == {"alg": "EdDSA", "typ": "JWT"}, "the header is fixed by the contract"
    assert payload["sub"] == f"{platform}:{user}", "sub is provider:user id"
    assert payload["ws"] == f"{platform}:{ws}", "ws is provider:workspace id"
    assert (payload["channel"], payload["msg"]) == (channel, msg), "platform ids pass unchanged"
    assert payload["agent"] == "agent-1" and payload["agent_name"] == "Helper", "agent named"
    assert payload["iss"] == "daimon-test", "issuer is the configured one"
    assert payload["exp"] - payload["iat"] == 120, "tokens live 120 s"


def test_turn_without_a_person_omits_sub_and_msg() -> None:
    payload = _decode_with(_claims("discord", "123", "456", None))
    assert "sub" not in payload and "msg" not in payload, "no person, no sub or msg"
    assert "channel" not in payload, "unknown claims omitted"
    assert payload["ws"] == "discord:456", "the workspace is still named"
    assert (payload["agent"], payload["agent_name"]) == ("agent-1", "Helper"), (
        "a call outside a turn still names the agent"
    )


def test_continuation_without_a_message_keeps_channel_and_omits_msg() -> None:
    payload = _decode_with(_claims("slack", "U1", "T1", TurnPlace("C1", None)))
    assert payload["channel"] == "C1" and "msg" not in payload, "empty claims are left out"
    assert payload["sub"] == "slack:U1", "the person who asked is still named"


def _decode_with(claims: IdentityClaims) -> dict[str, Any]:
    key = generate_signing_key()
    return _decode(IdentitySigner(key, door_names=frozenset()).token(claims, now=NOW), key)


def test_every_token_has_its_own_jti_so_a_server_can_refuse_a_replay() -> None:
    key = generate_signing_key()
    signer = IdentitySigner(key, door_names=frozenset())
    claims = _claims("discord", "1", "2", TurnPlace("3", "4"))
    first, second = signer.token(claims, now=NOW), signer.token(claims, now=NOW)
    assert first != second, "the same claims at the same moment still get a new token"
    ids = {_decode(first, key)["jti"], _decode(second, key)["jti"]}
    assert len(ids) == 2 and all(len(i) == 32 for i in ids), "each token names its own jti"
    fixed = _decode(signer.token(claims, now=NOW, jti="given"), key)
    assert fixed["jti"] == "given", "a caller may set the jti"


@pytest.mark.parametrize(
    ("address", "public_url", "expected"),
    [
        ("https://daimon.example.com/mcp-identity/pack", PUBLIC_URL, ()),
        ("https://daimon.example.com/mcp-identity/scoped", PUBLIC_URL, ("scoped",)),
        ("https://daimon.example.com/mcp-identity/missing", PUBLIC_URL, ("missing",)),
        ("https://daimon.example.com/mcp-identity/receiver", PUBLIC_URL, ("receiver",)),
        ("https://DAIMON.example.com/mcp-identity/scoped/", PUBLIC_URL, ("scoped",)),
        ("https://service.example/mcp-identity/scoped", PUBLIC_URL, ()),
        ("https://daimon.example.com/mcp-identity/scoped", None, ()),
    ],
)
def test_scoped_relay_names(address, public_url, expected):
    from daimon.core.relay_scope import scoped_relay_names

    assert scoped_relay_names([address], public_url=public_url, unscoped=frozenset({"pack"})) == (
        expected
    )


def test_relay_urls_are_only_this_deployments_relay() -> None:
    relay = relay_url(PUBLIC_URL, "tools")
    assert relay == "https://daimon.example.com/mcp-identity/tools", "relay hangs off app root"
    found = identity_relay_urls(
        [relay + "/", "https://tools.example.com/mcp", PUBLIC_URL], public_url=PUBLIC_URL
    )
    assert found == (relay + "/",), "only the relay, kept exactly as attached"
    twice = identity_relay_urls([relay + "/", relay], public_url=PUBLIC_URL)
    assert len(twice) == 1, "one URL per server, so a vault never holds two slots for it"


@pytest.mark.parametrize(
    ("url", "name"),
    [
        ("https://Daimon.Example.com/mcp-identity/tools/", "tools"),
        ("https://other.example.com/mcp-identity/tools", None),
        ("https://daimon.example.com/mcp-identity/a/b", None),
        ("https://daimon.example.com/mcp-identity/../mcp", None),
        ("https://daimon.example.com/mcp-identity/tools?next=/mcp", None),
    ],
)
def test_relay_server_name_is_only_this_relays_one_segment_url(url: str, name: str | None) -> None:
    assert relay_server_name(url, PUBLIC_URL) == name, f"{url} names {name}"


def test_relay_claim_round_trips_and_refuses_other_shapes() -> None:
    key = uuid.uuid4()
    for binding in (
        RelayBinding("Helper", key),
        RelayBinding("Helper"),
        RelayBinding("Helper", key, grant="grant-1"),
    ):
        assert parse_relay_claim(binding.claim()) == binding, "a binding reads back"
    for bad in (
        "x",
        {},
        {"agent_name": "Helper", "extra": "1"},
        {"agent_name": ""},
        {"agent_name": "Helper", "grant": "grant-1"},  # a grant only with its session
        {"agent_name": "Helper", "session": str(key), "grant": ""},
    ):
        with pytest.raises(ValueError):
            parse_relay_claim(bad)


def test_relay_claim_carries_the_routine_owner_and_refuses_a_stray_one() -> None:
    routine_id = uuid.uuid4()
    owned = RelayBinding("Helper", routine_id=routine_id, owner="42", destination="channel:9:")
    assert parse_relay_claim(owned.claim()) == owned, "the owner and destination read back"
    assert parse_relay_claim(RelayBinding("Helper", routine_id=routine_id).claim()).owner is None
    for bad in (
        {"agent_name": "Helper", "owner": "42"},
        {"agent_name": "Helper", "routine": str(routine_id), "owner": ""},
        {"agent_name": "Helper", "routine": str(routine_id), "owner": 42},
        {"agent_name": "Helper", "destination": "channel:9:"},  # only with its routine
    ):
        with pytest.raises(ValueError):
            parse_relay_claim(bad)


def test_requester_conversation_of_an_unopened_dm_is_named_only_for_unattended_runs() -> None:
    origin = _origin_at(thread_id="dm:7", parent="dm:7")
    assert requester_conversation(origin) is None, "a person's turn needs a real channel"
    assert requester_conversation(origin, unattended=True) == {
        "place_type": "dm",
        "channel_id": None,
        "parent_channel_id": None,
    }


def test_requester_keys_are_stripped_from_every_method_and_unencodable_bodies_refused() -> None:
    forged = {"requester_platform_user_id": "666", "requester_kind": "person", "keep": 1}
    message = {"jsonrpc": "2.0", "id": 1, "method": "resources/read", "params": {"_meta": forged}}
    out = json.loads(
        stamp_requester(json.dumps(message).encode(), person="42", conversation=_CONVERSATION)
    )
    assert out["params"]["_meta"] == {"keep": 1}, "only a tool call is stamped; forged keys go"
    plain = {"jsonrpc": "2.0", "method": "ping", "params": {"x": 1}}
    assert (
        json.loads(
            stamp_requester(json.dumps(plain).encode(), person="42", conversation=_CONVERSATION)
        )
        == plain
    ), "a method without _meta gains none"
    for body in (b'{"params":{"a":"\\ud800"}}', b"[" * 50_000 + b"]" * 50_000):
        with pytest.raises(RequesterBodyError):
            stamp_requester(body, person="42", conversation=_CONVERSATION)


def _origin(tenant_id: uuid.UUID, ma_agent_id: str, thread_id: str = "2") -> TurnOriginRow:
    return TurnOriginRow(
        id=uuid.uuid4(),
        tenant_id=tenant_id,
        account_id=uuid.uuid4(),
        platform="discord",
        parent_channel_id="1",
        thread_id=thread_id,
        responder_ma_agent_id=ma_agent_id,
        responder_name="Helper",
        configuration_target_ma_agent_id=None,
        configuration_target_name=None,
        role=Role.USER,
        created_at=NOW,
        expires_at=NOW + dt.timedelta(hours=1),
    )


def test_matching_turn_picks_the_calling_sessions_thread() -> None:
    tenant = uuid.uuid4()
    agent = derive_agent_uuid(tenant_id=tenant, ma_agent_id="agent_a")
    one = _origin(tenant, "agent_a")
    elsewhere = _origin(tenant, "agent_a", thread_id="9")
    other_agent = _origin(tenant, "agent_b")
    origins = [one, elsewhere, other_agent]
    assert matching_turn(origins, tenant_id=tenant, agent_id=agent, thread_id="2") == one, (
        "the same agent's turn in another thread does not compete"
    )
    assert matching_turn(origins, tenant_id=tenant, agent_id=agent, thread_id="9") == elsewhere, (
        "each thread's session finds its own turn"
    )
    queued = [one, _origin(tenant, "agent_a")]
    assert matching_turn(queued, tenant_id=tenant, agent_id=agent, thread_id="2") is None, (
        "two turns in one thread are not guessed between"
    )


def test_settings_parse_servers_without_distributing_the_signing_key() -> None:
    servers = json.dumps(
        [
            {
                "name": "tools",
                "url": "https://tools.example.com/mcp",
                "issuer": "daimon-test",
                "audience": "https://tools.example.com",
            }
        ]
    )
    seed = encode_seed(generate_signing_key())
    settings = McpIdentitySettings.model_validate({"servers": servers, "signing_key": seed})
    assert [server.name for server in settings.servers] == ["tools"], "JSON servers parse"
    worker = McpIdentitySettings.model_validate({"servers": servers})
    assert [server.name for server in worker.servers] == ["tools"]
    assert worker.signing_key is None
    with pytest.raises(ValidationError) as raised:
        McpIdentitySettings.model_validate({"signing_key": "nope"})
    assert "nope" not in str(raised.value), "a bad key is never echoed"
    assert McpIdentitySettings.model_validate({"servers": ""}).servers == [], "blank is off"
    limited = json.loads(servers)
    limited[0]["workspaces"] = ["discord:1"]
    (server,) = McpIdentitySettings.model_validate(
        {"servers": json.dumps(limited), "signing_key": seed}
    ).servers
    assert server.workspaces == frozenset({"discord:1"}), "a workspace allowlist parses"


_SERVER = {"name": "internal", "url": "https://tools.example.com/mcp"}
_BEARER = {
    **_SERVER,
    "auth": "bearer",
    "workspaces": ["discord:1"],
    "agents": ["Helper"],
    "requester_meta": True,
}


def _settings(servers: list[dict[str, Any]], **extra: object) -> McpIdentitySettings:
    return McpIdentitySettings.model_validate({"servers": json.dumps(servers), **extra})


def test_bearer_server_needs_workspaces_agents_and_a_matching_key() -> None:
    settings = _settings([_BEARER], bearers=json.dumps({"internal": "k-1"}))
    (server,) = settings.servers
    assert (server.auth, server.requester_meta, server.agents) == ("bearer", True, ("Helper",))
    assert not settings.needs_signing_key, "a bearer-only deployment needs no signing key"
    assert settings.bearers["internal"].get_secret_value() == "k-1", "the key parses from JSON"
    for weaker in (
        {k: v for k, v in _BEARER.items() if k != "workspaces"},
        {k: v for k, v in _BEARER.items() if k != "agents"},
        {**_BEARER, "agents": []},
        {**_BEARER, "issuer": "x", "audience": "https://tools.example.com"},
    ):
        with pytest.raises(ValidationError):
            _settings([weaker], bearers={"internal": "k-1"})


@pytest.mark.parametrize(
    "bearers",
    [
        {"other": "k-1"},
        {"internal": "k-1", "other": "k-2"},
        {"internal": ""},
        {"internal": "a b"},
    ],
)
def test_bearer_keys_must_name_bearer_servers_and_be_usable(bearers: dict[str, str]) -> None:
    with pytest.raises(ValidationError) as raised:
        _settings([_BEARER], bearers=bearers)
    assert "k-1" not in str(raised.value), "a key is never echoed"


def test_signed_server_needs_issuer_audience_and_takes_no_bearer() -> None:
    with pytest.raises(ValidationError):
        _settings([_SERVER])
    signed = {**_SERVER, "issuer": "i", "audience": "https://tools.example.com"}
    assert _settings([signed]).needs_signing_key, "a signed server needs the signing key"
    with pytest.raises(ValidationError):
        _settings([signed], bearers={"internal": "k-1"})


def _origin_at(
    *, thread_id: str, parent: str, platform: str = "discord", channel: str | None = None
):
    base = _origin(uuid.uuid4(), "agent_a", thread_id=thread_id)
    return base.model_copy(
        update={"parent_channel_id": parent, "platform": platform, "platform_channel_id": channel}
    )


def test_conversation_place_names_channel_thread_and_dm_from_the_origin() -> None:
    assert requester_conversation(_origin_at(thread_id="5", parent="5")) == {
        "place_type": "channel",
        "channel_id": "5",
        "parent_channel_id": None,
    }, "a turn in a channel names the channel"
    assert requester_conversation(_origin_at(thread_id="9", parent="5")) == {
        "place_type": "thread",
        "channel_id": "9",
        "parent_channel_id": "5",
    }, "a thread names itself and its channel"
    assert requester_conversation(_origin_at(thread_id="dm:7", parent="dm:7", channel="77")) == {
        "place_type": "dm",
        "channel_id": "77",
        "parent_channel_id": None,
    }, "a direct message names the DM channel"
    assert requester_conversation(_origin_at(thread_id="dm:7", parent="dm:7")) is None, (
        "a DM with no known channel names no place"
    )


_CONVERSATION = {"place_type": "channel", "channel_id": "5", "parent_channel_id": None}


def _call(**meta: object) -> dict[str, Any]:
    params: dict[str, Any] = {"name": "send", "arguments": {"text": "hi"}}
    if meta:
        params["_meta"] = dict(meta)
    return {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": params}


def _stamp(message: object, person: str | None = "42") -> Any:
    out = stamp_requester(
        json.dumps(message).encode(), person=person, conversation=_CONVERSATION if person else None
    )
    return json.loads(out)


def test_stamp_sets_the_requester_and_keeps_other_meta() -> None:
    meta = _stamp(_call(progressToken="p1"))["params"]["_meta"]
    assert meta == {
        "progressToken": "p1",
        "requester_platform_user_id": "42",
        "requester_conversation": _CONVERSATION,
        "requester_kind": "person",
    }, "the asker and place are added beside the caller's own meta"


def test_stamp_overwrites_forged_values_and_strips_them_without_a_person() -> None:
    forged = _call(
        requester_platform_user_id="666",
        requester_conversation={"place_type": "dm", "channel_id": "1"},
        requester_kind="routine",
    )
    stamped = _stamp(forged)["params"]["_meta"]
    assert stamped["requester_platform_user_id"] == "42", "a forged asker is overwritten"
    assert stamped["requester_conversation"] == _CONVERSATION, "a forged place is overwritten"
    assert stamped["requester_kind"] == "person", "a forged kind is overwritten"
    bare = _stamp(forged, person=None)["params"]["_meta"]
    assert bare == {}, "with no person the forged fields are removed, not kept"
    assert _stamp(_call(), person=None)["params"]["_meta"] == {}, "nothing is invented"


def test_stamp_names_no_asker_when_the_place_is_unknown() -> None:
    out = json.loads(stamp_requester(json.dumps(_call()).encode(), person="42", conversation=None))
    assert out["params"]["_meta"] == {}, "an asker with no known place is not stamped"


def test_stamp_handles_each_call_in_a_batch_and_leaves_other_messages() -> None:
    ping = {"jsonrpc": "2.0", "id": 2, "method": "ping"}
    reply = {"jsonrpc": "2.0", "id": 3, "result": {"_meta": {"requester_platform_user_id": "9"}}}
    out = _stamp([_call(requester_platform_user_id="666"), ping, reply])
    assert out[0]["params"]["_meta"]["requester_platform_user_id"] == "42", "calls are stamped"
    assert out[1] == ping, "other methods pass unchanged"
    assert out[2] == reply, "a response from the client passes unchanged"


def test_stamp_removes_the_unaliased_meta_key() -> None:
    message = _call()
    message["params"]["meta"] = {"requester_platform_user_id": "666"}
    assert "meta" not in _stamp(message)["params"], "no second spelling carries a forged value"


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"[]",
        b"7",
        b'"x"',
        b"[1]",
        b"\xef\xbb\xbf{}",
        b'{"method":"tools/call","method":"ping"}',
        b'{"method":"tools/call","params":{"_meta":{"requester_platform_user_id":"1",'
        b'"requester_platform_user_id":"2"}}}',
        b'{"method":"tools/call","params":[]}',
        b'{"method":"tools/call"}',
        b'{"method":"tools/call","params":{"x":NaN}}',
        b'\xff\xfe{"method":"ping"}',
    ],
)
def test_stamp_refuses_a_body_it_cannot_read_strictly(body: bytes) -> None:
    with pytest.raises(RequesterBodyError):
        stamp_requester(body, person="42", conversation=_CONVERSATION)


def test_stamp_treats_a_differently_cased_method_as_a_tool_call() -> None:
    message = {**_call(requester_platform_user_id="666"), "method": "Tools/Call"}
    assert _stamp(message, person=None)["params"]["_meta"] == {}, "no spelling skips the strip"


def _routine_row(**changes: Any) -> Any:
    from daimon.core.stores.domain import RoutineRow

    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    base: dict[str, Any] = {
        "id": uuid.uuid4(),
        "tenant_id": uuid.uuid4(),
        "created_by_user_id": "42",
        "agent_id": "agent_1",
        "agent_name": "daimon",
        "cron_expr": "0 9 * * *",
        "timezone": "UTC",
        "trigger_message": "go",
        "enabled": True,
        "next_fire_at": None,
        "last_fired_at": None,
        "last_error": None,
        "last_result_tail": None,
        "created_at": now,
        "updated_at": now,
    }
    return RoutineRow(**{**base, **changes})


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        (
            {"destination_kind": "channel", "destination_id": "5"},
            {"place_type": "channel", "channel_id": "5", "parent_channel_id": None},
        ),
        (
            {"destination_kind": "thread", "destination_id": "9", "channel_id": "5"},
            {"place_type": "thread", "channel_id": "9", "parent_channel_id": "5"},
        ),
        ({"destination_kind": "thread", "destination_id": "9"}, None),
        (
            {"destination_kind": "dm", "destination_id": "42"},
            {"place_type": "dm", "channel_id": None, "parent_channel_id": None},
        ),
        ({}, None),
    ],
)
def test_routine_delivery_place_is_named_only_when_it_is_recorded(
    changes: dict[str, Any], expected: dict[str, str | None] | None
) -> None:
    assert routine_conversation(_routine_row(**changes)) == expected


def test_a_routine_is_stamped_with_its_owner_place_and_kind() -> None:
    out = json.loads(
        stamp_requester(
            json.dumps(_call(requester_kind="person", requester_platform_user_id="666")).encode(),
            person="42",
            conversation=_CONVERSATION,
            kind="routine",
        )
    )
    assert out["params"]["_meta"] == {
        "requester_platform_user_id": "42",
        "requester_conversation": _CONVERSATION,
        "requester_kind": "routine",
    }, "a forged kind or asker is replaced by the routine's owner"


def test_a_routine_without_a_recorded_place_is_stamped_without_one() -> None:
    out = json.loads(
        stamp_requester(
            json.dumps(_call(requester_conversation={"place_type": "dm"})).encode(),
            person="42",
            conversation=None,
            kind="routine",
        )
    )
    assert out["params"]["_meta"] == {
        "requester_platform_user_id": "42",
        "requester_kind": "routine",
    }, "a forged place is removed and none is invented"


@pytest.mark.parametrize("kind", ["routine", "person", None])
def test_nothing_is_stamped_without_an_owner(kind: Any) -> None:
    out = json.loads(
        stamp_requester(
            json.dumps(_call(requester_kind="routine")).encode(),
            person=None,
            conversation=_CONVERSATION,
            kind=kind,
        )
    )
    assert out["params"]["_meta"] == {}


def test_a_person_without_a_kind_is_not_stamped() -> None:
    out = json.loads(
        stamp_requester(
            json.dumps(_call()).encode(), person="42", conversation=_CONVERSATION, kind=None
        )
    )
    assert out["params"]["_meta"] == {}


def test_the_relay_claim_carries_a_watch_with_its_owner_and_no_other_binding() -> None:
    watch_id = uuid.uuid4()
    binding = RelayBinding("daimon", watch_id=watch_id, owner="42")
    assert parse_relay_claim(binding.claim()) == binding, "the watch and owner read back"
    for other in ({"session": str(uuid.uuid4())}, {"routine": str(uuid.uuid4())}):
        with pytest.raises(ValueError):
            parse_relay_claim({"agent_name": "daimon", "watch": str(watch_id), **other})
    with pytest.raises(ValueError):
        parse_relay_claim({"agent_name": "daimon", "watch": 7})


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, {"place_type": "thread", "channel_id": "9", "parent_channel_id": "5"}),
        (
            {"delivery": "new_thread"},
            {"place_type": "channel", "channel_id": "5", "parent_channel_id": None},
        ),
        ({"delivery": "dm"}, {"place_type": "dm", "channel_id": None, "parent_channel_id": None}),
    ],
)
def test_a_watch_poll_is_placed_where_the_watch_reports(
    changes: dict[str, Any], expected: dict[str, str | None]
) -> None:
    row = WatchRow.model_validate(
        {
            "id": uuid.uuid4(),
            "tenant_id": uuid.uuid4(),
            "owner_account_id": uuid.uuid4(),
            "owner_external_id": "42",
            "platform": "discord",
            "parent_channel_id": "5",
            "thread_id": "9",
            "agent_id": "agent_1",
            "agent_name": "daimon",
            "session_id": None,
            "instructions": "Report changes.",
            "producer": "poll",
            "page_id": uuid.uuid4(),
            "revision": 1,
            "source": "mcp_poll",
            "status": "active",
            "expires_at": None,
            "max_turns_per_day": 24,
            "max_fires": None,
            "fire_count": 0,
            "baseline": {},
            "rule": {},
            "source_state": {},
            "lease_owner": None,
            "lease_expires_at": None,
            "next_check_at": None,
            "backoff_until": None,
            "consecutive_errors": 0,
            **changes,
        }
    )
    assert watch_conversation(row) == expected, "the poll's place is the watch's report place"


_DM_ROUTINE = RelayBinding(
    "daimon",
    uuid.uuid4(),
    grant="grant-1",
    routine_id=uuid.uuid4(),
    owner="42",
    destination="dm::",
    execution=uuid.uuid4(),
    revision="2026-10-01T12:00:00.123456+00:00",
    dm_channel="77",
)


def test_the_relay_claim_carries_a_routine_and_never_both_bindings() -> None:
    routine_id = uuid.uuid4()
    binding = RelayBinding(agent_name="daimon", routine_id=routine_id)
    assert parse_relay_claim(binding.claim()) == binding
    for both in (
        {"agent_name": "daimon", "session": str(uuid.uuid4()), "routine": "x"},
        {"agent_name": "daimon", "session": str(uuid.uuid4()), "routine": str(routine_id)},
        {
            "agent_name": "daimon", "session": str(uuid.uuid4()), "grant": "grant-1",
            "routine": str(routine_id), "owner": "42", "destination": "dm::",
        },
    ):  # fmt: skip
        with pytest.raises(ValueError):
            parse_relay_claim(both)
    with pytest.raises(ValueError):
        parse_relay_claim({"agent_name": "daimon", "routine": 7})


def test_a_dm_routines_relay_claim_reads_back_only_whole() -> None:
    """A routine posting to its owner's DM binds its session beside the routine, with
    every field the relay checks it by; any part missing or wrong is refused."""
    whole = _DM_ROUTINE.claim()
    assert parse_relay_claim(whole) == _DM_ROUTINE, "the combined binding reads back"
    for key in ("session", "grant", "routine", "owner", "destination", "execution", "revision",
                "dm_channel"):  # fmt: skip
        with pytest.raises(ValueError):
            parse_relay_claim({k: v for k, v in whole.items() if k != key})
    for wrong in (
        {"watch": str(uuid.uuid4())},
        {"agent_chat": "sesn_1"},
        {"owner": ""},
        {"destination": "channel:9:"},
        {"destination": "dm:77:"},
        {"routine": "not-a-uuid"},
        {"execution": "not-a-uuid"},
        {"revision": "2026-10-01T12:00:00"},  # no time zone
        {"revision": "yesterday"},
        {"dm_channel": "abc"},
        {"dm_channel": "７７"},  # decimal, but not ASCII
        {"dm_channel": 77},
    ):
        with pytest.raises(ValueError):
            parse_relay_claim({**whole, **wrong})


def _dm_routine_claims(
    place: TurnPlace | None, *, user: str | None = "42", wake: str | None = None
) -> IdentityClaims:
    return caller_claims(
        issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
        platform="discord", workspace_id="456", platform_user_id=user, agent_name="Helper",
        place=place, room="dm", routine="r-1", wake=wake,  # pyright: ignore[reportArgumentType]
    )  # fmt: skip


def test_a_dm_routine_names_its_owner_and_dm_and_no_message() -> None:
    payload = _decode_with(_dm_routine_claims(TurnPlace("77", None)))
    assert {k: payload[k] for k in ("sub", "ws", "channel", "room", "routine")} == {
        "sub": "discord:42",
        "ws": "discord:456",
        "channel": "77",
        "room": "dm",
        "routine": "r-1",
    }
    assert not {"msg", "wake", "room_by"} & set(payload), "no message, no wake, no mark"
    channel = caller_claims(
        issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
        platform="discord", workspace_id="456", platform_user_id="42", agent_name="Helper",
        place=TurnPlace("5", None), room="team", routine="r-1",
    )  # fmt: skip
    assert channel.sub is None, "a channel routine still names no person"
    assert channel.room_by is None
    marked = caller_claims(
        issuer="daimon-test", audience="https://tools.example.com", agent_id="agent-1",
        platform="discord", workspace_id="456", platform_user_id="42", agent_name="Helper",
        place=TurnPlace("5", None), room="team_by_mark", routine="r-1",
    )  # fmt: skip
    assert (marked.room, marked.room_by, marked.sub) == ("team", "mark", None)


@pytest.mark.parametrize(
    ("place", "user", "wake"),
    [
        (TurnPlace("77", "m-1"), "42", None),
        (TurnPlace("77", None), None, None),
        (TurnPlace("77", None), "", None),
        (TurnPlace(None, None), "42", None),
        (TurnPlace("77", None), "42", "turn"),
        (TurnPlace("77", None), "42", "timer"),
    ],
    ids=["a-message", "no-person", "blank-person", "no-channel", "turn-wake", "timer-wake"],
)
def test_a_dm_routine_claim_is_refused_with_a_message_without_a_person_or_with_a_wake(
    place: TurnPlace, user: str | None, wake: str | None
) -> None:
    with pytest.raises(ValueError):
        _dm_routine_claims(place, user=user, wake=wake)


def test_agent_chat_requester_is_off_by_default_and_needs_requester_meta() -> None:
    (plain,) = _settings([_BEARER], bearers=json.dumps({"internal": "k-1"})).servers
    assert plain.agent_chat_requester is False, "a configured server sends no agent-chat person"
    on = _settings(
        [{**_BEARER, "agent_chat_requester": True}], bearers=json.dumps({"internal": "k-1"})
    )
    assert on.names_agent_chat_requester, "an operator turns it on per server"
    assert not _settings(
        [_BEARER], bearers=json.dumps({"internal": "k-1"})
    ).names_agent_chat_requester
    signed = {**_SERVER, "issuer": "i", "audience": "https://tools.example.com"}
    assert _settings([signed]).names_agent_chat_requester, "a signed server is sent the driver"
    with pytest.raises(ValidationError):
        _settings(
            [{**_BEARER, "requester_meta": False, "agent_chat_requester": True}],
            bearers=json.dumps({"internal": "k-1"}),
        )


def test_an_agent_chat_is_signed_with_its_person_and_nothing_else() -> None:
    def claims(**changed: Any) -> IdentityClaims:
        given: dict[str, Any] = {
            "issuer": "daimon-test", "audience": "https://tools.example.com", "agent_id": "agent-1",
            "platform": "discord", "workspace_id": "456", "platform_user_id": "123",
            "agent_name": "Helper", "place": None, "agent_chat": True, **changed,
        }  # fmt: skip
        return caller_claims(**given)

    payload = claims().payload(now=NOW)
    assert (payload["sub"], payload["ws"], payload["chat"]) == (
        "discord:123",
        "discord:456",
        "agent",
    )
    assert not {"channel", "msg", "room", "routine", "wake"} & payload.keys(), "no place"
    for bad in (
        {"platform_user_id": None},
        {"workspace_id": None},
        {"place": TurnPlace("chan-1", "msg-1")},
        {"place": TurnPlace("chan-1", None), "room": "dm"},
        {"place": TurnPlace("chan-1", None), "room": "team", "routine": "r1"},
    ):
        with pytest.raises(ValueError):
            claims(**bad)
    assert "chat" not in claims(agent_chat=False).payload(now=NOW), "no other call carries it"


def test_an_agent_chat_binding_reads_back_and_stands_alone() -> None:
    bound = RelayBinding("Helper", agent_chat="sesn_1")
    assert parse_relay_claim(bound.claim()) == bound, "the agent-chat session reads back"
    for bad in (
        {"agent_name": "Helper", "agent_chat": ""},
        {"agent_name": "Helper", "agent_chat": 1},
        {"agent_name": "Helper", "agent_chat": "sesn_1", "session": str(uuid.uuid4())},
        {"agent_name": "Helper", "agent_chat": "sesn_1", "routine": str(uuid.uuid4())},
        {"agent_name": "Helper", "agent_chat": "sesn_1", "watch": str(uuid.uuid4())},
    ):
        with pytest.raises(ValueError):
            parse_relay_claim(bad)
    made = RelayBinding("Helper", chat_grant="g-1")
    assert parse_relay_claim(made.claim()) == made, "a session being created reads back"
    for bad in (
        {"agent_name": "Helper", "chat_grant": ""},
        {"agent_name": "Helper", "chat_grant": "g-1", "agent_chat": "sesn_1"},
        {"agent_name": "Helper", "chat_grant": "g-1", "session": str(uuid.uuid4())},
    ):
        with pytest.raises(ValueError):
            parse_relay_claim(bad)


def test_an_agent_chat_stamp_names_the_person_with_no_place_and_no_wake_link() -> None:
    forged = _call(
        requester_platform_user_id="666",
        requester_conversation={"place_type": "dm", "channel_id": "1"},
        requester_kind="person",
        wake_url="https://evil.example.com",
    )
    out = stamp_requester(
        json.dumps(forged).encode(), person="42", conversation=_CONVERSATION, kind="agent_chat"
    )
    assert json.loads(out)["params"]["_meta"] == {
        "requester_platform_user_id": "42",
        "requester_kind": "agent_chat",
    }, "forged fields are replaced; no place is sent even if one is passed"


def test_a_routines_revision_moves_with_its_text_owner_agent_name_and_place_only() -> None:
    row = _routine_row(
        destination_kind="channel", destination_id="5", channel_id="5", name="Weekly"
    )
    rev = routine_revision(row, workspace="discord:1")
    assert len(rev) == 64 and int(rev, 16) >= 0, "a SHA-256 hex digest"
    for kept in (
        {"enabled": False},
        {"cron_expr": "0 8 * * 1", "timezone": "Asia/Manila"},
        {"name": "Renamed"},
        {"agent_id": "agent_healed"},
        {"updated_at": dt.datetime(2026, 2, 1, tzinfo=dt.UTC)},
    ):
        assert routine_revision(row.model_copy(update=kept), workspace="discord:1") == rev, kept
    for moved in (
        {"trigger_message": "go now"},
        {"agent_name": "another"},
        {"created_by_user_id": "43"},
        {"destination_id": "6", "channel_id": "6"},
        {"destination_kind": "thread", "destination_id": "9"},
        {"tenant_id": uuid.uuid4()},
        {"id": uuid.uuid4()},
    ):
        assert routine_revision(row.model_copy(update=moved), workspace="discord:1") != rev, moved
    assert routine_revision(row, workspace="discord:2") != rev, "another workspace"


def test_a_routines_revision_and_name_are_signed_only_with_its_routine() -> None:
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    base: dict[str, Any] = {
        "issuer": "i", "audience": "a", "agent_id": "ag", "platform": "discord",
        "workspace_id": "1", "agent_name": "Agent",
    }  # fmt: skip
    rev = "a" * 64
    routine = caller_claims(
        **base, platform_user_id=None, place=TurnPlace("5", None), room="team",
        routine="r1", rev=rev, routine_name="Weekly " * 20,
    )  # fmt: skip
    payload = routine.payload(now=now)
    assert payload["rev"] == rev and payload["routine_name"] == ("Weekly " * 20)[:80]
    assert "rev" not in caller_claims(
        **base, platform_user_id=None, place=TurnPlace("5", None), room="team", routine="r1"
    ).payload(now=now), "no revision unless the relay gives one"
    extras: list[dict[str, Any]] = [{"rev": rev}, {"routine_name": "Weekly"}]
    for extra in extras:
        with pytest.raises(ValueError, match="only with its routine"):
            caller_claims(  # a person's turn
                **base, platform_user_id="7", place=TurnPlace("5", "m"), room="team", **extra
            )
        with pytest.raises(ValueError, match="only with its routine"):
            caller_claims(  # a queued turn
                **base, platform_user_id="7", place=TurnPlace("5", None), room="team",
                wake="timer", **extra,
            )  # fmt: skip
    with pytest.raises(ValueError, match="hex"):
        caller_claims(
            **base, platform_user_id=None, place=TurnPlace("5", None), room="team",
            routine="r1", rev="A" * 64,
        )  # fmt: skip


def test_a_channel_routines_owner_is_signed_apart_from_sub_and_only_with_its_routine() -> None:
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    base: dict[str, Any] = {
        "issuer": "i", "audience": "a", "agent_id": "ag", "platform": "discord",
        "workspace_id": "1", "agent_name": "Agent",
    }  # fmt: skip
    payload = caller_claims(
        **base, platform_user_id=None, place=TurnPlace("5", None), room="team",
        routine="r1", routine_owner="42",
    ).payload(now=now)  # fmt: skip
    assert payload["owner"] == "discord:42" and "sub" not in payload, "an owner, never an asker"
    wrongs: list[dict[str, Any]] = [
        {"platform_user_id": "7", "place": TurnPlace("5", "m"), "room": "team"},  # a person
        {"platform_user_id": None, "place": TurnPlace("5", None), "room": "team",
         "wake": "timer"},  # a queued turn
        {"platform_user_id": "42", "place": TurnPlace("dm-1", None), "room": "dm",
         "routine": "r1"},  # a DM routine's owner is `sub`
    ]  # fmt: skip
    for wrong in wrongs:
        with pytest.raises(ValueError, match="owner claim"):
            caller_claims(**base, **wrong, routine_owner="42")


def test_a_channel_routines_run_carries_its_fire_through_the_relay_claim() -> None:
    """A channel or thread routine's run binds the fire it runs in, with no session; the
    old fire-less shape still reads, and a fire with a stray or missing part is refused."""
    routine_id = uuid.uuid4()
    bound = RelayBinding(
        "Helper", routine_id=routine_id, owner="42", destination="channel:9:",
        execution=uuid.uuid4(),
    )  # fmt: skip
    assert parse_relay_claim(bound.claim()) == bound, "the fire reads back"
    whole = bound.claim()
    for key in ("routine", "owner", "destination"):
        with pytest.raises(ValueError):
            parse_relay_claim({k: v for k, v in whole.items() if k != key})
    for wrong in (
        {"routine": "not-a-uuid"},
        {"execution": "not-a-uuid"},
        {"watch": str(uuid.uuid4())},
        {"grant": "g-1"},
        {"revision": "2026-10-01T12:00:00+00:00"},
        {"dm_channel": "77"},
    ):
        with pytest.raises(ValueError):
            parse_relay_claim({**whole, **wrong})


def test_a_dm_watch_reports_relay_claim_binds_its_session_and_the_dm_alone() -> None:
    report = RelayBinding("Helper", uuid.uuid4(), grant="g-1", dm_channel="77")
    assert parse_relay_claim(report.claim()) == report, "the report's binding reads back"
    whole = report.claim()
    for key in ("session", "grant"):
        with pytest.raises(ValueError):
            parse_relay_claim({k: v for k, v in whole.items() if k != key})
    for wrong in ({"dm_channel": "abc"}, {"watch": str(uuid.uuid4())}, {"owner": "42"}):
        with pytest.raises(ValueError):
            parse_relay_claim({**whole, **wrong})


def test_a_dm_watch_report_signs_its_owner_and_dm_with_its_wake() -> None:
    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    base: dict[str, Any] = {
        "issuer": "i", "audience": "a", "agent_id": "ag", "platform": "discord",
        "workspace_id": "1", "agent_name": "Agent",
    }  # fmt: skip
    payload = caller_claims(
        **base, platform_user_id="42", place=TurnPlace("77", None), room="dm",
        wake="watch_report",
    ).payload(now=now)  # fmt: skip
    assert (payload["sub"], payload["channel"], payload["room"], payload["wake"]) == (
        "discord:42",
        "77",
        "dm",
        "watch_report",
    )
    assert "msg" not in payload
    with pytest.raises(ValueError, match="continuation wake"):
        caller_claims(  # a DM wake names its owner
            **base, platform_user_id=None, place=TurnPlace("77", None), room="dm",
            wake="watch_report",
        )  # fmt: skip


@pytest.mark.parametrize("reason", sorted(WAKE_REASONS - {"turn"}))
def test_a_continuation_never_carries_the_old_tokens_person(reason: str) -> None:
    """A receiver refuses a continuation's reason beside the `sub` or `msg` an old token
    named: given the person, the token still names nobody, and a message is refused."""
    base: dict[str, Any] = {
        "issuer": "i", "audience": "a", "agent_id": "ag", "platform": "discord",
        "workspace_id": "1", "agent_name": "Agent", "platform_user_id": "42",
        "wake": reason,
    }  # fmt: skip
    payload = caller_claims(**base, place=TurnPlace("thr", None), room="narrow").payload(
        now=dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    )
    assert {k: payload[k] for k in ("channel", "room", "wake")} == {
        "channel": "thr",
        "room": "narrow",
        "wake": reason,
    }
    assert not {"sub", "msg", "owner", "routine"} & set(payload), "nobody, no message"
    with pytest.raises(ValueError, match="continuation wake"):
        caller_claims(**base, place=TurnPlace("thr", "m-1"), room="narrow")
    if reason != "watch_report":
        with pytest.raises(ValueError, match="continuation wake"):
            caller_claims(**base, place=TurnPlace("77", None), room="dm")


_DOCS = Path(__file__).resolve().parents[3] / "docs"
#: The one docs table that lists every reason; the pages' other tables link to it.
_REASON_LIST = "mcp-servers.md#let-a-server-verify-who-is-calling"
#: The reasons a queued turn signs: every `wake` the signer accepts but a person's `turn`.
_REASONS = WAKE_REASONS - {"turn"}


def _table_rows(page: str, heading: str) -> list[list[str]]:
    """The cells of each table row in `heading`'s section of a docs page."""
    lines = (_DOCS / page).read_text().splitlines()
    rows: list[list[str]] = []
    for line in lines[lines.index(heading) + 1 :]:
        if line.startswith("#"):
            break
        if line.startswith("|") and not line.startswith("| ---"):
            rows.append([cell.strip() for cell in line.strip("|").split("|")])
    return rows


def _named(text: str) -> set[str]:
    return set(re.findall(r"`([^`]+)`", text)) & _REASONS


def test_door_permissions_distinguish_recording_from_read_authority() -> None:
    document = (_DOCS / "mcp-servers.md").read_text()
    before, after = document.split("| Permission | What it covers |", 1)
    paragraph = " ".join(before.rstrip().rsplit("\n\n", 1)[-1].split())
    assert "Declaring them alone enables no requests." not in " ".join(document.split())
    assert "Enabling `erasure` records applicable deletion requests." in paragraph
    assert "Neither `personal_claims` nor `private_answers` alone authorizes a read." in paragraph
    assert (
        "Account deletion saves opted-in requests in its own transaction. "
        "The scheduler authorizes delivery separately." in " ".join(after.split())
    )


def test_the_docs_list_every_continuation_reason_in_one_place() -> None:
    """The `wake` table lists exactly the reasons the signer accepts for a queued turn. The
    tables of queued turns on the unattended page link to it and name no reason in their
    callers, so a reason added or removed changes one list."""
    (listed,) = [
        re.findall(r"`([^`]+)`", cell)
        for row in _table_rows("mcp-servers.md", "## Let a server verify who is calling")
        for cell in row
        if cell.startswith("its reason:")
    ]
    assert sorted(listed) == sorted(_REASONS), "docs/mcp-servers.md lists each reason once"
    for heading in ("## Reads from a signed server", "### Upgrade a signed server"):
        callers = [row[0] for row in _table_rows("unattended.md", heading)]
        linked = [caller for caller in callers if f"]({_REASON_LIST})" in caller]
        queued = [caller for caller in callers if "queued turn" in caller]
        assert (len(queued), linked, [c for c in callers if _named(c)]) == (1, queued, []), (
            f"{heading}: the queued-turn row links to the list"
        )
    upgrade = _table_rows("unattended.md", "### Upgrade a signed server")
    assert [cell for row in upgrade for cell in row if _named(cell)] == [], "no reason named"


def test_ordinary_identity_token_keeps_its_exact_bytes() -> None:
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    key = Ed25519PrivateKey.from_private_bytes(bytes(range(32)))
    claims = IdentityClaims(
        iss="iss-1", aud="billing", agent="agent-1", sub="discord:u-1", ws="discord:g-1"
    )
    token = IdentitySigner(key, door_names=frozenset()).token(claims, now=NOW, jti="fixed-jti")
    assert (
        token
        == "eyJhbGciOiJFZERTQSIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJpc3MtMSIsImF1ZCI6ImJpbGxpbmciLCJpYXQiOjE3OTA4NTYwMDAsImV4cCI6MTc5MDg1NjEyMCwiYWdlbnQiOiJhZ2VudC0xIiwic3ViIjoiZGlzY29yZDp1LTEiLCJ3cyI6ImRpc2NvcmQ6Zy0xIiwianRpIjoiZml4ZWQtanRpIn0.8PtJGo_FNhIqNhKVJdjhtWckoRcqvzefmgHdccvbd-2oo9F3NwU1JMquRsU_fReMymUa2EbIhMbXvRdDe4zEBQ"
    ), "ordinary identity bytes stay unchanged"


def test_reserved_audience_reaches_neither_identity_encoder(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    key = generate_signing_key()
    signer = IdentitySigner(key, door_names=frozenset({"orchard-ledger"}))
    encoded: list[object] = []
    monkeypatch.setattr(pyjwt, "encode", lambda *args, **kwargs: encoded.append((args, kwargs)))
    claims = IdentityClaims(iss="daimon", aud="orchard-ledger", agent="agent-1")
    with pytest.raises(ReservedAudience, match="reserved identity audience"):
        signer.token(claims, now=NOW, jti="fixed-jti")
    with pytest.raises(ReservedAudience, match="reserved identity audience"):
        signer.subject_token(
            issuer="daimon",
            audience="orchard-ledger",
            subject="discord:u-1",
            workspace="discord:1",
            now=NOW,
            jti="fixed-jti",
        )
    assert encoded == [], "neither payload reaches JWT signing"


@given(st.text())
@example("billing")
@example("urn:billing")
@example("//[billing]")
@example("Orchard-ledger")
@example("https://orchard.example/mcp")
def test_every_other_audience_keeps_ordinary_issuance(audience: str) -> None:
    assume(audience != "orchard-ledger")
    signer = IdentitySigner(generate_signing_key(), door_names=frozenset({"orchard-ledger"}))
    token = signer.token(
        IdentityClaims(iss="daimon", aud=audience, agent="agent-1"),
        now=NOW,
        jti="fixed-jti",
    )
    assert pyjwt.decode(token, options={"verify_signature": False})["aud"] == audience
