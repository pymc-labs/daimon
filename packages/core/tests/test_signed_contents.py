from dataclasses import replace
from datetime import UTC, datetime, timedelta
from hashlib import sha256

import pytest
from daimon.adapters.discord.audience_raw import raw_facts_of
from daimon.adapters.discord.audience_rest import GuildSnapshot
from daimon.core.audience_facts import AudienceChannel, AudienceMember, RoomFacts
from daimon.core.channel_visibility import DiscordOverwrite
from daimon.core.signed_contents import signed_contents
from daimon.core.stores.audience_facts import list_channel_facts, publish_facts, stored_rooms
from daimon.core.stores.discord_raw_facts import Member, raw_facts_in, replace_raw_facts
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_BYTES = (
    b'{"bot":"11","categories":[],"channels":[["100",4,null,false,[]],'
    b'["20",0,null,true,[[0,"3",1024,8],[1,"2",0,65536]]],'
    b'["200",11,"20",false,[]],["9",2,null,false,[]]],"guild":"10",'
    b'"members":[["11",true,["21"]],["2",false,["21","3"]]],'
    b'"ordinary":[["20",null,false,true,false,false],["200","20",true,false,true,false]],'
    b'"owner":"2","roles":[["10",1024],["21",8],["3",65536]],"v":1}'
)
_DIGEST = "8d12762b80652876feba00d343a19ae751b04a8f59b6facbb953b95a8f46c330"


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


@pytest.mark.parametrize(
    ("bits", "expected"),
    [(8, _BYTES), (40, _BYTES.replace(b'["21",8]', b'["21",40]'))],
    ids=["ordinary", "manage-server"],
)
async def test_fixed_vector_matches_scan_and_readback(
    db_session: AsyncSession, snapshot: GuildSnapshot, bits: int, expected: bytes
) -> None:
    tenant = await make_tenant(db_session, workspace_id="10")
    ordinary = stored_rooms(
        {
            "200": RoomFacts(contained=False, narrow=True),
            "9": RoomFacts(contained=True, narrow=True, known=False),
            "20": RoomFacts(contained=True, narrow=False, outsiders_count=1),
        },
        snapshot.channels,
    )
    snapshot = replace(snapshot, role_permissions={**snapshot.role_permissions, "21": bits})
    raw = raw_facts_of(snapshot)
    from_scan = signed_contents(raw, ordinary, bot_user_id="11", categories={})
    assert from_scan == expected, "the encoded bytes are part of the proof contract"
    if bits == 8:
        assert sha256(from_scan).hexdigest() == _DIGEST, "the proof records the fixed digest"
    generation = await publish_facts(
        db_session, tenant_id=tenant.id, rooms=ordinary, now=_NOW, fresh_until=_NOW
    )
    await replace_raw_facts(
        db_session, tenant_id=tenant.id, generation=generation, facts=raw, now=_NOW
    )
    stored = await raw_facts_in(db_session, tenant.id)
    assert stored is not None, "published raw facts must round-trip"
    rows = await list_channel_facts(db_session, tenant_id=tenant.id)
    from_rows = signed_contents(stored.facts, rows, bot_user_id="11", categories={})
    assert from_rows == expected, "storage order and omitted unknown rows yield the same bytes"
    assert (
        signed_contents(stored.facts, rows, bot_user_id="11", categories={"20": "100"})
        == b'{"bot":"11","categories":[["20","100"]],' + expected.split(b"[],", 1)[1]
    ), "the category map is distinct from the ordinary thread parent"


@pytest.mark.parametrize(
    "change",
    ["invalid-id", "missing-bot", "unknown-role", "duplicate-target", "negative-bits", "bool-bits"],
)
def test_projection_rejects_malformed_facts_before_masking(
    snapshot: GuildSnapshot, change: str
) -> None:
    raw = raw_facts_of(snapshot)
    match change:
        case "invalid-id":
            raw = replace(raw, guild_id="010")
        case "missing-bot":
            raw = replace(raw, members=(Member("2", ()), Member("11", ())))
        case "unknown-role":
            raw = replace(raw, members=(*raw.members, Member("12", ("99",))))
        case "duplicate-target":
            room = raw.channels[2]
            raw = replace(
                raw,
                channels=(*raw.channels[:2], replace(room, overwrites=room.overwrites * 2)),
            )
        case "negative-bits":
            raw = replace(raw, roles={**raw.roles, "21": -1})
        case "bool-bits":
            raw = replace(raw, roles={**raw.roles, "21": True})
    with pytest.raises(ValueError):
        signed_contents(raw, {}, bot_user_id="11", categories={})
