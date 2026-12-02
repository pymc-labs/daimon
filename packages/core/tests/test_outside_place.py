"""`place_github`: the room rule for sessions no chat turn admits (routines, agent chat)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
import structlog
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.features.snapshot import FeaturePlace
from daimon.core.outside_place import place_github
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.factories import make_tenant
from sqlalchemy.ext.asyncio import AsyncSession

INTERNAL = "9001"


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


async def test_a_routine_or_agent_chat_of_the_rooms_approved_agent_keeps_github(
    db_session: AsyncSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The same approval as a chat turn's: approved for the room, and the room's own
    assignment still names the agent. A routine's agent is judged by its id and name."""
    from daimon.core.permissions import with_repo_agent
    from daimon.core.scope import ChannelScopeRef
    from daimon.core.stores.scoped_config_write import set_fields

    async def read_mode(_session: AsyncSession, _place: FeaturePlace, **_kw: object) -> str:
        return "on"

    monkeypatch.setattr("daimon.core.outside_place.audience_mode", read_mode)
    monkeypatch.setattr("daimon.core.channel_audience.audience_mode", read_mode)
    tenant = await make_tenant(db_session, platform="discord", workspace_id="g-6")
    policy = TenantAccessPolicy(internal_role_ids=(INTERNAL,))
    await set_access_policy(
        db_session, tenant_id=tenant.id, policy=with_repo_agent(policy, "room-out", "ag_client")
    )
    now = datetime.now(UTC)
    await publish_facts(
        db_session,
        tenant_id=tenant.id,
        rooms={"room-out": StoredRoom(RoomFacts(contained=True, narrow=False))},
        now=now,
        fresh_until=now + timedelta(hours=1),
    )

    async def answer(name: str, ma_agent_id: str) -> tuple[str, str | None]:
        github = await place_github(
            db_session,
            tenant_id=tenant.id,
            platform="discord",
            channel_id="room-out",
            user_id="supplier",
            agent_name=name,
            ma_agent_id=ma_agent_id,
        )
        return github.answer, github.reason

    assert await answer("client-agent", "ag_client") == ("withhold", "contained"), (
        "approved, but the room has no agent of its own"
    )
    await set_fields(
        db_session,
        scope=ChannelScopeRef(tenant_id=tenant.id, channel_id="room-out"),
        tenant_id=tenant.id,
        agent_name="client-agent",
    )
    assert await answer("client-agent", "ag_client") == ("keep", "room_agent")
    assert await answer("daimon", "ag_main") == ("withhold", "contained")
    assert await answer("client-agent", "ag_impostor") == ("withhold", "contained")
