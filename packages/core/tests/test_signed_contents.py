import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pytest
from daimon.adapters.discord.audience_raw import raw_facts_of
from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.core import signed_contents as contents
from daimon.core.audience_facts import AudienceChannel, AudienceMember, RoomFacts
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.stores.audience_facts import (
    StoredChannelFact,
    list_channel_facts,
    publish_facts,
    stored_rooms,
)
from daimon.core.stores.discord_raw_facts import Member, raw_facts_in, replace_raw_facts
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_LEGACY_BYTES = (
    b'{"bot":"11","categories":[],"channels":[["100",4,null,false,[]],'
    b'["20",0,null,true,[[0,"3",1024,8],[1,"2",0,65536]]],'
    b'["200",11,"20",false,[]],["9",2,null,false,[]]],"guild":"10",'
    b'"members":[["11",true,["21"]],["2",false,["21","3"]]],'
    b'"ordinary":[["20",null,false,true,false,false],["200","20",true,false,true,false]],'
    b'"owner":"2","roles":[["10",1024],["21",8],["3",65536]],"v":1}'
)
_LEGACY_DIGEST = "8d12762b80652876feba00d343a19ae751b04a8f59b6facbb953b95a8f46c330"


@pytest.fixture
def snapshot() -> GuildSnapshot:
    return GuildSnapshot(
        guild_id="10",
        owner_id="2",
        role_permissions={"3": 65540, "21": 8, "10": 1088},
        channels=(
            AudienceChannel("9", 2, "example"),
            AudienceChannel("200", 11, "client", "20"),
            AudienceChannel(
                "20",
                0,
                "CliEnt-\u00e9",
                overwrites=(
                    DiscordOverwrite("2", 1, 16, 65568),
                    DiscordOverwrite("3", 0, 1024, 8),
                    DiscordOverwrite("21", 0, 16, 32),
                ),
            ),
            AudienceChannel("100", 4, "client"),
        ),
        members=(
            AudienceMember("2", frozenset({"3", "21", "10"}), is_owner=True),
            AudienceMember("11", frozenset({"21"}), is_bot=True),
        ),
        member_pages=1,
        timeouts={"2": _NOW + timedelta(hours=1)},
    )


_PREVIEW_STORED_JSON = (
    '{"v":3,"categories":{"20":"100"},"preview_features":["DISCOVERABLE","PREVIEW_ENABLED"]}'
)
_PREVIEW_BYTES = (
    b'{"bot":"11","categories":[["20","100"]],'
    b'"channels":[["100",4,null,false,[]],["20",0,null,true,[[0,"3",1024,8],[1,'
    b'"2",0,65536]]],["200",11,"20",false,[]],["9",2,null,false,[]]],"guild":"10",'
    b'"members":[["11",true,["21"]],["2",false,["21","3"]]],'
    b'"ordinary":[["20",null,false,true,false,false],["200","20",true,false,true,'
    b'false]],"owner":"2","preview_features":["DISCOVERABLE","PREVIEW_ENABLED"],'
    b'"roles":[["10",1024],["21",8],["3",65536]],"v":3}'
)


_VECTORS = (
    pytest.param(
        _PREVIEW_STORED_JSON,
        _PREVIEW_BYTES,
        441,
        "e787a220f2baa872ac7b2e15168617238ae3210fd1906b185ab7683b2a82b409",
        False,
        id="preview-and-public-thread",
    ),
    pytest.param(
        _PREVIEW_STORED_JSON,
        _PREVIEW_BYTES.replace(b'["21",8]', b'["21",40]'),
        442,
        "3b766c596a953fbf7eb0438d4e47d6007447e49d99edc2b757abb096d803849a",
        True,
        id="manage-server",
    ),
    pytest.param(
        '{"v":3,"categories":{},"preview_features":[]}',
        (
            b'{"bot":"11","categories":[],'
            b'"channels":[["100",4,null,false,[]],["20",0,null,true,[[0,"3",1024,8],[1,'
            b'"2",0,65536]]],["200",12,"20",false,[]],["9",2,null,false,[]]],"guild":"10",'
            b'"members":[["11",true,["21"]],["2",false,["21","3"]]],'
            b'"ordinary":[["20",null,false,true,false,false],["200","20",false,false,true,'
            b'false]],"owner":"2","preview_features":[],"roles":[["10",1024],["21",8],'
            b'["3",65536]],"v":3}'
        ),
        398,
        "861a04074e910230df49e1725fc6ca57034278c80ae863903705160bd0b78965",
        False,
        id="private-thread",
    ),
    pytest.param(
        '{"v":3,"categories":{"9":"100","20":"100"},"preview_features":[]}',
        (
            b'{"bot":"11","categories":[["20","100"],["9","100"]],'
            b'"channels":[["100",4,null,false,[]],["20",5,null,true,[[0,"3",1024,'
            b'8],[1,"2",0,65536]]],["200",10,"20",false,[]],["30",15,null,false,[]],["40",'
            b'13,null,false,[]],["9",2,null,false,[]]],"guild":"10","members":[["11",true,'
            b'["21"]],["2",false,["21","3"]]],"ordinary":[["20",null,false,'
            b'true,false,false],["200","20",true,false,true,false]],"owner":"2",'
            b'"preview_features":[],"roles":[["10",1024],["21",8],["3",65536]],"v":3}'
        ),
        469,
        "55e024d27afe78e202b5a5f2c08739784e014a8cf1f18d813b0822f3ceb9d5e0",
        False,
        id="announcement-forum-voice-and-stage",
    ),
)


def _scan_facts():
    return contents.ScanFacts({"20": "100"}, ("DISCOVERABLE", "PREVIEW_ENABLED"))


def _ordinary(snapshot):
    return stored_rooms(
        {
            "200": RoomFacts(contained=False, narrow=True),
            "9": RoomFacts(contained=True, narrow=True, known=False),
            "20": RoomFacts(contained=True, narrow=False, outsiders_count=1),
        },
        snapshot.channels,
    )


@pytest.mark.parametrize(("stored_json", "expected", "size", "digest", "manage_server"), _VECTORS)
async def test_fixed_vector_matches_scan_and_readback(
    db_session: AsyncSession,
    snapshot: GuildSnapshot,
    stored_json: str,
    expected: bytes,
    size: int,
    digest: str,
    manage_server: bool,
) -> None:
    stored_object = json.loads(stored_json)
    facts = _scan_facts()
    if not stored_object["categories"]:
        snapshot = replace(
            snapshot,
            channels=tuple(
                replace(row, type=12) if row.id == "200" else row for row in snapshot.channels
            ),
        )
        facts = contents.ScanFacts({}, ())
    elif "9" in stored_object["categories"]:
        voice, thread, parent, category = snapshot.channels
        snapshot = replace(
            snapshot,
            channels=(
                voice,
                replace(thread, type=10),
                replace(parent, type=5),
                category,
                AudienceChannel("30", 15, "example"),
                AudienceChannel("40", 13, "example"),
            ),
        )
        facts = contents.ScanFacts({"9": "100", "20": "100"}, ())
    if manage_server:
        snapshot = replace(snapshot, role_permissions={**snapshot.role_permissions, "21": 40})
    ordinary = _ordinary(snapshot)
    raw = raw_facts_of(snapshot)
    canonical = contents.signed_contents(raw, ordinary, bot_user_id="11", scan_facts=facts)
    assert canonical == expected, "the encoded bytes are part of the proof contract"
    assert len(canonical) == size
    assert sha256(canonical).hexdigest() == digest, "the proof records the fixed digest"
    assert contents.encode_scan_facts(facts) == stored_object, "stored evidence has its own shape"

    tenant = await make_tenant(db_session, workspace_id="10")
    generation = await publish_facts(
        db_session, tenant_id=tenant.id, rooms=ordinary, now=_NOW, fresh_until=_NOW
    )
    await replace_raw_facts(
        db_session, tenant_id=tenant.id, generation=generation, facts=raw, now=_NOW
    )
    stored = await raw_facts_in(db_session, tenant.id)
    assert stored is not None, "published raw facts must round-trip"
    rows = await list_channel_facts(db_session, tenant_id=tenant.id)
    decoded = contents.decode_scan_facts(stored_object, raw=stored.facts)
    assert decoded == facts, "stored evidence must round-trip exactly"
    assert (
        contents.signed_contents(stored.facts, rows, bot_user_id="11", scan_facts=decoded)
        == expected
    ), "database readback yields the same bytes"

    reordered = replace(
        raw,
        roles=dict(reversed(tuple(raw.roles.items()))),
        members=tuple(reversed(raw.members)),
        channels=tuple(replace(row, overwrites=row.overwrites[::-1]) for row in raw.channels[::-1]),
    )
    reordered_facts = replace(
        facts,
        categories=dict(reversed(tuple(facts.categories.items()))),
    )
    assert (
        contents.signed_contents(
            reordered,
            dict(reversed(tuple(ordinary.items()))),
            bot_user_id="11",
            scan_facts=reordered_facts,
        )
        == expected
    ), "input order does not affect the canonical bytes"


@pytest.mark.parametrize(
    "change",
    [
        "invalid-id",
        "missing-bot",
        "unknown-role",
        "duplicate-target",
        "negative-bits",
        "bool-bits",
        "duplicate-channel",
        "public-parent",
        "private-parent",
        "absent-parent",
        "category-child",
        "thread-child",
        "duplicate-ordinary",
        "unsupported-channel",
        "boolean-channel",
    ],
)
def test_projection_rejects_malformed_facts_before_masking(
    snapshot: GuildSnapshot, change: str
) -> None:
    raw = raw_facts_of(snapshot)
    facts = _scan_facts()
    ordinary = []
    voice, thread, room, category = raw.channels
    match change:
        case "invalid-id":
            raw = replace(raw, guild_id="010")
        case "missing-bot":
            raw = replace(raw, members=(Member("2", ()), Member("11", ())))
        case "unknown-role":
            raw = replace(raw, members=(*raw.members, Member("12", ("99",))))
        case "duplicate-target":
            raw = replace(
                raw,
                channels=(voice, thread, replace(room, overwrites=room.overwrites * 2), category),
            )
        case "negative-bits":
            raw = replace(raw, roles={**raw.roles, "21": -1})
        case "bool-bits":
            raw = replace(raw, roles={**raw.roles, "21": True})
        case "duplicate-channel":
            raw = replace(raw, channels=(*raw.channels, voice))
        case "public-parent":
            raw = replace(raw, channels=(voice, replace(thread, parent_id="9"), room, category))
        case "private-parent":
            raw = replace(
                raw, channels=(voice, replace(thread, type=12, parent_id="9"), room, category)
            )
        case "absent-parent":
            raw = replace(raw, channels=(voice, replace(thread, parent_id=None), room, category))
        case "category-child":
            facts = replace(facts, categories={"100": "100"})
        case "thread-child":
            facts = replace(facts, categories={"200": "100"})
        case "duplicate-ordinary":
            ordinary = [StoredChannelFact("20", None, True, False)] * 2
        case "unsupported-channel":
            raw = replace(raw, channels=(replace(voice, type=99), thread, room, category))
        case "boolean-channel":
            raw = replace(raw, channels=(replace(voice, type=False), thread, room, category))
    with pytest.raises(ValueError):
        contents.signed_contents(raw, ordinary, bot_user_id="11", scan_facts=facts)


def test_scan_facts_are_owned_and_immutable(snapshot):
    raw = raw_facts_of(snapshot)
    categories = {"20": "100"}
    features = ["DISCOVERABLE"]
    facts = contents.ScanFacts(categories, tuple(features))
    original = contents.signed_contents(raw, {}, bot_user_id="11", scan_facts=facts)
    categories.clear()
    features.clear()
    detached = contents.encode_scan_facts(facts)
    detached["categories"].clear()
    detached["preview_features"].clear()
    with pytest.raises(TypeError):
        facts.categories["20"] = "101"
    assert facts == contents.ScanFacts({"20": "100"}, ("DISCOVERABLE",))
    assert contents.signed_contents(raw, {}, bot_user_id="11", scan_facts=facts) == original


@pytest.mark.parametrize(
    ("key", "invalid"),
    [
        ("v", 1),
        ("v", 2),
        ("v", True),
        ("v", 3.0),
        ("v", "3"),
        ("v", 4),
        ("categories", []),
        ("categories", {"020": "100"}),
        ("categories", {"20": "0100"}),
        ("categories", {"20": "20"}),
        ("categories", {"100": "100"}),
        ("categories", {"200": "100"}),
        ("categories", {"30": "100"}),
        ("categories", {"20": "101"}),
        ("preview_features", None),
        ("preview_features", [False]),
        ("preview_features", ["DISCOVERABLE", "DISCOVERABLE"]),
        ("preview_features", ["PREVIEW_ENABLED", "DISCOVERABLE"]),
        ("preview_features", ["EXAMPLE"]),
    ],
)
def test_scan_facts_codec_rejects_noncanonical_objects(snapshot, key, invalid):
    raw = raw_facts_of(snapshot)
    stored_object = json.loads(_VECTORS[0].values[0])
    with pytest.raises(ValueError):
        contents.decode_scan_facts({**stored_object, key: invalid}, raw=raw)


def test_scan_facts_codec_requires_the_complete_v3_object(snapshot):
    raw = raw_facts_of(snapshot)
    stored_object = json.loads(_VECTORS[0].values[0])
    legacy = json.loads(_LEGACY_BYTES)
    assert sha256(_LEGACY_BYTES).hexdigest() == _LEGACY_DIGEST, (
        "the v1 witness is the frozen vector"
    )
    for key in stored_object:
        with pytest.raises(ValueError):
            contents.decode_scan_facts(
                {k: v for k, v in stored_object.items() if k != key}, raw=raw
            )
        with pytest.raises(ValueError):
            contents.decode_scan_facts(
                {**stored_object, f"extra_{key}": stored_object[key]}, raw=raw
            )
    for invalid in (
        {},
        {"20": "100"},
        legacy,
        None,
        [],
        {"v": 3, "categories": {}, "preview_features": [], "unknown_threads": []},
        {
            **stored_object,
            "category_nsfw": {"100": False},
            "room_nsfw": {"20": False},
            "unknown_threads": [],
            "nsfw_level": 0,
        },
    ):
        with pytest.raises(ValueError):
            contents.decode_scan_facts(invalid, raw=raw)


def test_scan_facts_codec_rejects_incompatible_private_parent(snapshot):
    raw = raw_facts_of(snapshot)
    stored_object = json.loads(_VECTORS[0].values[0])
    voice, thread, room, category = raw.channels
    raw = replace(raw, channels=(voice, replace(thread, type=12, parent_id="9"), room, category))
    with pytest.raises(ValueError):
        contents.decode_scan_facts(stored_object, raw=raw)


def test_scan_facts_codec_rejects_unsorted_application_features(snapshot):
    raw = raw_facts_of(snapshot)
    reversed_features = ("PREVIEW_ENABLED", "DISCOVERABLE")
    bad = replace(_scan_facts(), preview_features=reversed_features)
    assert bad.preview_features == reversed_features, "construction preserves the observed order"
    with pytest.raises(ValueError):
        contents.encode_scan_facts(bad)
    with pytest.raises(ValueError):
        contents.signed_contents(raw, {}, bot_user_id="11", scan_facts=bad)
    assert contents.preview_features(list(reversed_features)) == (
        "DISCOVERABLE",
        "PREVIEW_ENABLED",
    ), "the original guild response allows either order"


@pytest.mark.parametrize(
    ("key", "changed"),
    [
        ("categories", {"20": "100", "9": "100"}),
        ("preview_features", ("PREVIEW_ENABLED",)),
    ],
)
def test_each_scan_fact_changes_the_digest(snapshot, key, changed):
    raw = raw_facts_of(snapshot)
    facts = replace(_scan_facts(), preview_features=())
    canonical = contents.signed_contents(raw, {}, bot_user_id="11", scan_facts=facts)
    other = contents.signed_contents(
        raw, {}, bot_user_id="11", scan_facts=replace(facts, **{key: changed})
    )
    assert sha256(canonical).digest() != sha256(other).digest(), f"the digest must bind {key}"


def test_scan_facts_ordinary_changes_keep_the_existing_contract(snapshot):
    raw = raw_facts_of(snapshot)
    ordinary = _ordinary(snapshot)
    facts = _scan_facts()
    canonical = contents.signed_contents(raw, ordinary, bot_user_id="11", scan_facts=facts)
    voice, thread, room, category = raw.channels
    first, second, zero = room.overwrites
    equivalent = replace(
        raw,
        roles={"3": 65536, "21": 8, "10": 1024},
        members=(Member("2", ("21", "3")), raw.members[1]),
        channels=(
            voice,
            thread,
            replace(room, overwrites=(replace(first, allow=0, deny=65536), second)),
            category,
        ),
    )
    assert zero.target_id == "21", "the fixture includes a zero-effect overwrite"
    ordinary.pop("9")
    assert (
        contents.signed_contents(equivalent, ordinary, bot_user_id="11", scan_facts=facts)
        == canonical
    ), "only signed permission bits and known ordinary inputs are encoded"
    ordinary["20"] = replace(ordinary["20"], facts=replace(ordinary["20"].facts, narrow=True))
    assert (
        contents.signed_contents(equivalent, ordinary, bot_user_id="11", scan_facts=facts)
        != canonical
    ), "an ordinary signed flag must change the bytes"
