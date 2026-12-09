"""`daimon.core.ids`: one type per id, the room keys, and identities.

Each id is a `NewType` that `scripts/ratchet.py` reads as the type of the parameter named
after it; the room helpers read back what the room builders made; an identity needs a
provider and a subject; a person's key is made by `person_identity` alone; `Platform` and
`ChatPlatform` have the same values as the stores' aliases.
"""

from __future__ import annotations

import ast
import importlib.util
import subprocess
import sys
import typing
import uuid
from pathlib import Path

import pytest
from daimon.core import ids
from daimon.core.stores import domain

_ROOT = Path(__file__).resolve().parents[3]
_spec = importlib.util.spec_from_file_location(
    "_ratchet_rules", _ROOT / "scripts/_ratchet_rules.py"
)
assert _spec and _spec.loader
if "_ratchet_rules" not in sys.modules:  # the name the ratchet's own modules import it by
    sys.modules["_ratchet_rules"] = importlib.util.module_from_spec(_spec)
    _spec.loader.exec_module(sys.modules["_ratchet_rules"])
rules = sys.modules["_ratchet_rules"]

IDS = {
    "tenant_id": (ids.TenantId, uuid.UUID),
    "account_id": (ids.AccountId, uuid.UUID),
    "source_id": (ids.SourceId, uuid.UUID),
    "record_id": (ids.RecordId, uuid.UUID),
    "agent_id": (ids.AgentId, uuid.UUID),
    "provider_agent_id": (ids.ProviderAgentId, str),
    "session_id": (ids.SessionId, str),
    "room_key": (ids.RoomKey, str),
    "thread_key": (ids.ThreadKey, str),
    "message_key": (ids.MessageKey, str),
}


def test_each_id_is_a_new_type_the_ratchet_reads() -> None:
    read = rules.ids_by_parameter(Path(ids.__file__).read_text())
    assert read == {param: new_type.__name__ for param, (new_type, _) in IDS.items()}
    for new_type, over in IDS.values():
        assert isinstance(new_type, typing.NewType)
        assert new_type.__supertype__ is over


def test_the_room_helpers_read_back_what_the_builders_made() -> None:
    channel, thread = ids.discord_room("111", "222"), ids.discord_room("111", "222", "333")
    team = ids.slack_room("T01", "C02")
    assert (channel, thread, team) == ("discord:111:222", "discord:111:222/333", "slack:T01:C02")
    assert [ids.room_platform(k) for k in (channel, thread, team)] == [
        "discord",
        "discord",
        "slack",
    ]
    assert [ids.room_workspace(k) for k in (channel, thread, team)] == ["111", "111", "T01"]
    with pytest.raises(ids.InvalidId) as no_platform:
        ids.room_platform(ids.RoomKey("matrix:1:2"))
    assert no_platform.value.code == "not_a_room_key"
    # `check_room` reads back a Discord room with numeric ids, and nothing else.
    assert [ids.check_room(k) for k in (channel, thread)] == [channel, thread]
    for bad in (team, "discord:111:x", "discord:111:222/", "discord:111:222 ", "r:discord:1:2"):
        with pytest.raises(ids.InvalidId) as refused:
            ids.check_room(bad)
        assert refused.value.code == "not_a_room_key"


@pytest.mark.parametrize(
    ("provider", "namespace", "subject", "code"),
    [
        ("", "", "42", "empty_provider"),
        ("a:b", "", "c", "colon_in_provider"),  # its key would be a:b::c, as a/b/:c's is
        ("discord", "", "", "empty_subject"),
        ("slack", "T0:1", "U1", "colon_in_namespace"),
        ("web", "", "u1", "no_install"),
    ],
)
def test_an_identity_refuses_what_it_cannot_name(
    provider: str, namespace: str, subject: str, code: str
) -> None:
    with pytest.raises(ids.InvalidId) as refused:
        ids.IdentityRef(provider, namespace, subject)
    assert refused.value.code == code
    assert isinstance(refused.value, ValueError)


def test_any_named_provider_makes_an_identity_and_its_key_reads_back() -> None:
    install = ids.TenantId(uuid.UUID(int=7))
    made = [
        ids.IdentityRef("discord", ids.namespace_for("discord"), "42"),
        ids.IdentityRef("slack", ids.namespace_for("slack", workspace="T01"), "U1"),
        ids.IdentityRef("web", ids.namespace_for("web", install=install), "u1"),
        ids.IdentityRef("made-up-sign-in", "", "someone"),
        ids.IdentityRef("a", "b", ":c"),
        ids.IdentityRef("matrix", "", "@someone:example.org"),
    ]
    assert [i.key() for i in made][:3] == ["discord::42", "slack:T01:U1", f"web:{install}:u1"]
    assert [i.key() for i in made][-2:] == ["a:b::c", "matrix::@someone:example.org"]
    assert [ids.IdentityRef.parse(i.key()) for i in made] == made
    for provider, code in [("cli", "no_install"), ("a:b", "colon_in_provider")]:
        with pytest.raises(ids.InvalidId) as refused:
            ids.namespace_for(provider)
        assert refused.value.code == code


_TEAMS_PERSON = "8f2a0c1e-5b7d-4e3a-9c61-2d4b8a7e0f13"


def test_a_platform_key_reads_back_and_refuses_what_it_cannot_name() -> None:
    """`<platform>:<external id>`: the workspace line of the workspace's file and a person's
    platform id in it. Not the room-key helper, and not an identity's three parts."""
    for text in ("discord:100", "slack:T01ABC", "slack:U01ABC", f"teams:{_TEAMS_PERSON}"):
        key = ids.PlatformKey.parse(text)
        assert key.key() == text
        assert ids.PlatformKey.parse(key.key()) == key
    assert ids.PlatformKey.parse("discord:1234567890") == ids.PlatformKey("discord", "1234567890")
    teams = ids.PlatformKey.parse(f"teams:{_TEAMS_PERSON}", kind="person")
    assert teams == ids.PlatformKey("teams", _TEAMS_PERSON), "a Teams person is held"
    for bad, code in [
        ("bob", "not_a_platform_key"),
        ("matrix:1", "unknown_platform"),
        ("web:x", "unknown_platform"),
        ("cli:x", "unknown_platform"),
        (":1", "unknown_platform"),
        ("discord:", "empty_external_id"),
        # The key splits at its first ':', so the rest is the id, judged by its platform.
        ("discord:1:2", "wrong_id_shape"),
        ("discord::1", "wrong_id_shape"),
        # Refused only by Discord's shape: digits.
        ("discord:abc", "wrong_id_shape"),
        ("discord:12 ", "wrong_id_shape"),
        ("discord:١٢", "wrong_id_shape"),
        ("slack:t01", "wrong_id_shape"),
        ("teams:29:1abc", "wrong_id_shape"),
        (f"teams:{_TEAMS_PERSON.upper()}", "wrong_id_shape"),
    ]:
        with pytest.raises(ids.InvalidId) as refused:
            ids.PlatformKey.parse(bad)
        assert refused.value.code == code, bad
    wrong_kind: list[tuple[str, ids.IdKind]] = [
        ("slack:U01ABC", "workspace"),
        ("slack:T01ABC", "person"),
    ]
    for bad, kind in wrong_kind:
        with pytest.raises(ids.InvalidId) as refused:
            ids.PlatformKey.parse(bad, kind=kind)
        assert refused.value.code == "wrong_id_shape", bad


#: One id of each kind each chat app stores, as `ID_SHAPES` declares them.
_EXAMPLES: dict[str, dict[ids.IdKind, str]] = {
    "discord": {"workspace": "100", "person": "1234567890"},
    "slack": {"workspace": "T01ABC", "person": "U01ABC"},
    "teams": {"workspace": "6f1d2c3b-0a4e-4b5c-8d7e-9f0a1b2c3d4e", "person": _TEAMS_PERSON},
}


def test_every_chat_app_declares_the_shape_of_its_ids_and_its_keys_round_trip() -> None:
    """One place says how each chat app writes its ids; a key of each kind reads back, and a
    workspace id never holds the ':' that ends the platform."""
    assert set(ids.ID_SHAPES) == set(domain.CHAT_PLATFORMS) == set(_EXAMPLES)
    for platform in domain.CHAT_PLATFORMS:
        assert set(ids.ID_SHAPES[platform]) == {"workspace", "person"}, platform
        for kind, example in _EXAMPLES[platform].items():
            text = f"{platform}:{example}"
            key = ids.PlatformKey.parse(text, kind=kind)
            assert (key.platform, key.external_id, key.key()) == (platform, example, text)
            assert ids.PlatformKey.parse(key.key(), kind=kind) == key
        with pytest.raises(ids.InvalidId) as refused:
            ids.PlatformKey.parse(
                f"{platform}:{_EXAMPLES[platform]['workspace']}:1", kind="workspace"
            )
        assert refused.value.code == "colon_in_workspace", platform


def test_platform_has_the_same_values_as_the_stores_alias() -> None:
    assert set(typing.get_args(ids.Platform)) == set(typing.get_args(domain.Platform))
    assert set(typing.get_args(ids.ChatPlatform)) == set(typing.get_args(domain.ChatPlatform))


def test_a_person_has_one_key_per_chat_app() -> None:
    """A Discord user id names one person in every guild; a Slack or Teams user id is the
    workspace's."""
    made = [
        ids.person_identity("discord", "900", "42"),
        ids.person_identity("discord", "901", "42"),
        ids.person_identity("slack", "T01", "U1"),
        ids.person_identity("teams", "a-tenant", "29:1"),
    ]
    assert [i.key() for i in made] == [
        "discord::42",
        "discord::42",
        "slack:T01:U1",
        "teams:a-tenant:29:1",
    ]
    with pytest.raises(ids.InvalidId) as refused:
        ids.person_identity("slack", "T:01", "U1")
    assert refused.value.code == "colon_in_namespace"


#: Where a person's key may be written out: the spec of its form, here, and `ids.py`.
_KEY_FORM_SPEC = {"packages/core/daimon/core/ids.py", "packages/core/tests/test_ids.py"}


def _hand_built_identities(path: str, source: str) -> list[str]:
    """`IdentityRef(...)` given a written provider, and a written `discord::` key."""
    found: list[str] = []
    for node in ast.walk(ast.parse(source)):
        match node:
            case ast.Call(
                func=ast.Name("IdentityRef") | ast.Attribute(attr="IdentityRef"),
                args=[ast.Constant(str()), *_],
            ):
                found.append(f"{path}:{node.lineno} IdentityRef(...)")
            case ast.Constant(str(value)) if "discord::" in value:
                found.append(f"{path}:{node.lineno} {value!r}")
            case _:
                pass
    return found


def test_no_person_identity_is_made_by_hand() -> None:
    """A person's key has one maker, `person_identity`: an identity or a key written out
    elsewhere can drift from it, and two keys for one person read as two people."""
    tracked = subprocess.run(
        ["git", "ls-files", "*.py"], cwd=_ROOT, capture_output=True, text=True, check=True
    ).stdout.split()
    found: list[str] = []
    for path in tracked:
        if path in _KEY_FORM_SPEC or not (_ROOT / path).is_file():
            continue
        source = (_ROOT / path).read_text(encoding="utf-8")
        if "IdentityRef(" in source or "discord::" in source:
            found += _hand_built_identities(path, source)
    assert found == []


def test_the_check_finds_an_identity_made_by_hand() -> None:
    made = 'a = IdentityRef("discord", "", "1")\nb = ids.IdentityRef("slack", t, u)\nc = "discord::1"\n'
    kept = "a = IdentityRef.parse(key)\nb = IdentityRef(provider, namespace, subject)\n"
    assert _hand_built_identities("x.py", made) == [
        "x.py:1 IdentityRef(...)",
        "x.py:2 IdentityRef(...)",
        "x.py:3 'discord::1'",
    ]
    assert _hand_built_identities("x.py", kept) == []
