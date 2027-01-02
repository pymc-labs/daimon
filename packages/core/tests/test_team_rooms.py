"""Marking a Discord room as a team room, and clearing the mark."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest
from daimon.core.access_policy import ChannelRule, TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.authz import Subject
from daimon.core.permissions import with_channel_rule
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts, read_status
from daimon.core.stores.channel_changes import list_changes
from daimon.core.team_rooms import (
    TeamRoomRefused,
    TeamRoomTarget,
    clear_team_rooms,
    set_team_room,
)
from daimon.testing.access_policy import seed_access_policy
from daimon.testing.factories import make_tenant
from daimon.testing.policy_races import stored_policy
from daimon.testing.room_spaces import record_steps
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

OPERATOR = Subject(is_admin=True, operator=True)
ADMIN = Subject(is_admin=True)
MEMBER = Subject(is_admin=False)
TEXT = TeamRoomTarget(channel_type=0, name="supplier-brand")
ROOM = "7001"
OTHER = "7002"


async def _mark(
    factory: async_sessionmaker[AsyncSession],
    tenant_id: object,
    *,
    on: bool = True,
    channel_id: str = ROOM,
    subject: Subject = OPERATOR,
    target: TeamRoomTarget | None = TEXT,
    platform: str = "discord",
):
    return await set_team_room(
        factory,
        tenant_id=tenant_id,  # type: ignore[arg-type]
        platform=platform,
        channel_id=channel_id,
        on=on,
        subject=subject,
        target=target,
        surface="cli",
    )


async def test_a_mark_is_stored_recorded_and_retires_the_room_facts(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    now = datetime.now(UTC)
    await seed_access_policy(
        db_session, tenant_id=tenant.id, policy=TenantAccessPolicy(internal_role_ids=("222",))
    )
    await publish_facts(
        db_session,
        tenant_id=tenant.id,
        rooms={ROOM: StoredRoom(RoomFacts(contained=True, narrow=False))},
        now=now,
        fresh_until=now + timedelta(minutes=10),
    )
    await db_session.commit()

    change = await _mark(db_session_factory, tenant.id)
    again = await _mark(db_session_factory, tenant.id)
    await _mark(db_session_factory, tenant.id, channel_id=OTHER)

    assert (change.before, change.after, change.changed) == (False, True, True)
    assert not again.changed
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
        status = await read_status(session, tenant_id=tenant.id, now=datetime.now(UTC))
        changes = await list_changes(session, tenant_id=tenant.id, channel_id=ROOM)
    assert policy.team_room_ids == (ROOM, OTHER)
    assert policy.internal_role_ids == ("222",)
    assert status is not None and not status.usable, "facts from before the mark are not trusted"
    assert [(c.setting, c.before, c.after, c.surface) for c in changes] == [
        ("team_room", False, True, "cli")
    ]

    # Marking a room that is marked already writes nothing: no record, and the facts read
    # since stay trusted.
    async with db_session_factory() as session, session.begin():
        await publish_facts(
            session,
            tenant_id=tenant.id,
            rooms={ROOM: StoredRoom(RoomFacts(False, False, team_by_mark=True))},
            now=datetime.now(UTC),
            fresh_until=datetime.now(UTC) + timedelta(minutes=10),
        )
    repeated = await _mark(db_session_factory, tenant.id)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
        status = await read_status(session, tenant_id=tenant.id, now=datetime.now(UTC))
        changes = await list_changes(session, tenant_id=tenant.id, channel_id=ROOM)
    assert not repeated.changed and policy.team_room_ids == (ROOM, OTHER)
    assert status is not None and status.usable and len(changes) == 1

    cleared = await _mark(db_session_factory, tenant.id, on=False, target=None)

    assert cleared.changed
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
        changes = await list_changes(session, tenant_id=tenant.id, channel_id=ROOM)
    assert policy.team_room_ids == (OTHER,)
    assert [(c.before, c.after) for c in changes] == [(True, False), (False, True)]


@pytest.mark.parametrize(
    ("target", "reason"),
    [
        (None, "not_a_text_room"),
        (TeamRoomTarget(channel_type=11, name="a thread"), "not_a_text_room"),
        (TeamRoomTarget(channel_type=12, name="a private thread"), "not_a_text_room"),
        (TeamRoomTarget(channel_type=4, name="a category"), "not_a_text_room"),
        (TeamRoomTarget(channel_type=2, name="voice"), "not_a_text_room"),
        (TeamRoomTarget(channel_type=0, name="Acme-Client-Team"), "client_name"),
    ],
)
async def test_only_a_text_room_without_client_in_its_name_takes_the_mark(
    db_session: AsyncSession,
    db_session_factory: async_sessionmaker[AsyncSession],
    target: TeamRoomTarget | None,
    reason: str,
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await db_session.commit()

    with pytest.raises(TeamRoomRefused) as refused:
        await _mark(db_session_factory, tenant.id, target=target)

    assert refused.value.reason == reason
    async with db_session_factory() as session:
        assert (await load_access_policy(session, tenant_id=tenant.id)).team_room_ids == ()


async def test_only_an_admin_marks_and_a_room_kept_to_itself_is_marked_from_inside(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    tenant = await make_tenant(db_session, platform="discord")
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=with_channel_rule(TenantAccessPolicy(), OTHER, ChannelRule(readers="inside")),
    )
    await db_session.commit()

    with pytest.raises(TeamRoomRefused) as member:
        await _mark(db_session_factory, tenant.id, subject=MEMBER)
    with pytest.raises(TeamRoomRefused) as outside:
        await _mark(db_session_factory, tenant.id, channel_id=OTHER, subject=ADMIN)
    with pytest.raises(TeamRoomRefused) as slack:
        await _mark(db_session_factory, tenant.id, platform="slack")

    assert member.value.reason == "admin_required"
    assert outside.value.reason == "sealed_channel"
    assert slack.value.reason == "not_discord"


async def test_a_mark_is_cleared_without_reading_the_room_and_all_at_once(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """A renamed or deleted room keeps no mark an admin cannot remove, and an operator
    clears every mark before starting a build that cannot read one."""
    tenant = await make_tenant(db_session, platform="discord")
    await seed_access_policy(
        db_session,
        tenant_id=tenant.id,
        policy=TenantAccessPolicy(internal_role_ids=("222",), team_room_ids=(ROOM, OTHER)),
    )
    await db_session.commit()

    cleared = await clear_team_rooms(
        db_session_factory, tenant_id=tenant.id, platform="discord", subject=OPERATOR
    )

    assert cleared == (ROOM, OTHER)
    async with db_session_factory() as session:
        policy = await load_access_policy(session, tenant_id=tenant.id)
    assert policy.team_room_ids == ()
    assert "team_room_ids" not in policy.model_dump(), "left out, for a build before the mark"


async def test_clearing_every_mark_is_one_change_of_all_rooms_however_many(
    db_session: AsyncSession, db_session_factory: async_sessionmaker[AsyncSession]
) -> None:
    """An archive waits half a second for the policy, so the clear must not hold it by the room."""
    statements: dict[int, int] = {}
    for rooms in (("7001",), ("7001", "7002", "7003")):
        tenant = await make_tenant(db_session, platform="discord", workspace_id=f"41{len(rooms)}")
        marked = TenantAccessPolicy(internal_role_ids=("222",), team_room_ids=rooms)
        await seed_access_policy(db_session, tenant_id=tenant.id, policy=marked)
        await db_session.commit()
        steps: list[str] = []
        with record_steps(db_session_factory, steps, other="statement"):
            cleared = await clear_team_rooms(
                db_session_factory, tenant_id=tenant.id, platform="discord", subject=OPERATOR
            )
        statements[len(rooms)] = len(steps)
        assert cleared == rooms

    kept = TenantAccessPolicy(internal_role_ids=("222",))
    assert await stored_policy(db_session_factory, tenant.id) == (kept, 2)
    async with db_session_factory() as session:
        for room in ("7001", "7002", "7003"):
            [row] = await list_changes(session, tenant_id=tenant.id, channel_id=room)
            assert (row.platform, row.setting, row.before, row.after, row.surface) == (
                "discord",
                "team_room",
                True,
                False,
                "cli",
            )
    assert statements[1] == statements[3], "the work in the database does not grow with the rooms"


def test_the_mark_has_one_writer() -> None:
    """Product code changes `team_room_ids` only in `team_rooms.py`, so every change
    is checked and recorded. Found from the code: a call to either helper, or a call
    that names `team_room_ids` on a policy, anywhere else fails here."""
    import ast
    from pathlib import Path

    packages = Path(__file__).resolve().parents[2]
    writers: set[str] = set()
    for path in packages.glob("**/daimon/**/*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "attr", None) or getattr(node.func, "id", None)
            builds = name in {"TenantAccessPolicy", "model_copy", "_rebuilt"} and (
                any(k.arg == "team_room_ids" for k in node.keywords)
                or '"team_room_ids"' in ast.unparse(node).replace("'", '"')
            )
            if name in {"with_team_room", "without_team_rooms"} or builds:
                writers.add(f"{path.relative_to(packages)}:{name}")
    assert writers == {
        "core/daimon/core/team_rooms.py:with_team_room",
        "core/daimon/core/team_rooms.py:without_team_rooms",
        "core/daimon/core/permissions.py:_rebuilt",
    }
