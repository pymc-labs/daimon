"""`daimon.core.ids`: one type per id, the room keys, and identities.

Each id is a `NewType` that `scripts/ratchet.py` reads as the type of the parameter named
after it; the room helpers read back what the room builders made; an identity needs a
provider and a subject; `Platform` has the same values as the stores' alias.
"""

from __future__ import annotations

import importlib.util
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


def test_platform_has_the_same_values_as_the_stores_alias() -> None:
    assert set(typing.get_args(ids.Platform)) == set(typing.get_args(domain.Platform))
