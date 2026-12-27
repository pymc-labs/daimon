"""`place_github`: the room rule for sessions no chat turn admits (routines, agent chat)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.outside_place import identity_server_closure, place_github
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

INTERNAL = "9001"


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
@pytest.mark.parametrize("spaces", ["off", "on"])
async def test_identity_server_closure_keeps_the_room_exceptions(
    db_session: AsyncSession, mode: str, spaces: str
) -> None:
    tenant = await make_tenant(db_session, platform="discord", workspace_id="relay-rooms")
    for key, value in (("audience_hold", mode), ("spaces", spaces)):
        await set_feature_value(
            db_session, tenant_id=tenant.id, target=FeatureTarget("workspace"),
            key=key, value=value, set_by=None, surface="cli",
        )  # fmt: skip
    now = datetime.now(UTC)
    await publish_facts(
        db_session, tenant_id=tenant.id, now=now, fresh_until=now + timedelta(hours=1),
        rooms={
            "outside": StoredRoom(RoomFacts(True, False)),
            "team": StoredRoom(RoomFacts(False, False, team_by_mark=True)),
            "inside": StoredRoom(RoomFacts(False, False)),
        },
    )  # fmt: skip

    async def answer(room: str | None, platform: str = "discord") -> str | None:
        return await identity_server_closure(
            db_session, tenant_id=tenant.id, platform=platform, room=room
        )

    assert await answer("outside") == ("outside_readers" if mode == "on" else None)
    assert await answer("unknown") == ("unknown_readers" if mode == "on" else None)
    assert await answer("team") == ("marked_team_room" if mode == "on" and spaces == "on" else None)
    assert await answer("inside") is None
    assert await answer(None) is None
    assert await answer("") == ("unresolved_room" if mode == "on" and spaces == "on" else None)
    assert await answer("outside", "slack") is None


@pytest.mark.parametrize("mode", ["off", "shadow", "on"])
async def test_a_place_and_a_person_give_the_rule_answer_in_every_mode(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    async def read_mode(_session: AsyncSession, _place: FeaturePlace, **_kw: object) -> str:
        return mode

    monkeypatch.setattr("daimon.core.outside_place.audience_mode", read_mode)
    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", read_mode)
    tenant = await make_tenant(db_session, platform="discord", workspace_id="g-5")
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=(INTERNAL,))
    )
    now = datetime.now(UTC)
    await publish_facts(
        db_session,
        tenant_id=tenant.id,
        rooms={
            "room-out": StoredRoom(RoomFacts(contained=True, narrow=False)),
            "room-team": StoredRoom(RoomFacts(contained=False, narrow=False)),
        },
        now=now,
        fresh_until=now + timedelta(hours=1),
    )
    for user, roles in (("staff", (INTERNAL,)), ("supplier", ("1",))):
        await upsert_member(
            db_session,
            tenant_id=tenant.id,
            platform_user_id=user,
            is_admin=False,
            now=now,
            role_ids=roles,
        )

    async def answer(channel: str | None, user: str | None, platform: str = "discord") -> str:
        github = await place_github(
            db_session, tenant_id=tenant.id, platform=platform, channel_id=channel, user_id=user
        )
        return github.answer

    with structlog.testing.capture_logs() as logs:
        cases = {
            "staff in a team room": await answer("room-team", "staff"),
            "staff in a room outsiders read": await answer("room-out", "staff"),
            "a supplier with no room": await answer(None, "supplier"),
            "staff with no room": await answer(None, "staff"),
            "a member nobody can read": await answer(None, "stranger"),
            "an operator's token": await answer("room-team", None),
            "a Slack workspace": await answer("room-out", "supplier", platform="slack"),
        }
    if mode == "off":
        assert set(cases.values()) == {"keep"} and logs == []
        return
    assert cases == {
        "staff in a team room": "keep",
        "staff in a room outsiders read": "withhold",
        "a supplier with no room": "withhold",
        "staff with no room": "keep",
        "a member nobody can read": "unknown",
        "an operator's token": "keep",
        "a Slack workspace": "keep",
    }
    assert [e["kind"] for e in logs if e["event"] == "audience.shadow"] == [
        "github_withheld",
        "github_withheld",
        "github_unknown",
    ]
