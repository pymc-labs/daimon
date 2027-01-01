"""Real room facts for a Discord room that belongs to one Space.

Rows only, no stand-in: the Spaces switch, the saved policy, and the server facts the bot
publishes. The code under test reads them the way it does in production.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime, timedelta

from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.audience_facts import RoomFacts
from daimon.core.channel_visibility import DISCORD_READ_HISTORY, DISCORD_VIEW_CHANNEL
from daimon.core.scope import ChannelScopeRef
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.audience_facts import StoredRoom, publish_facts
from daimon.core.stores.discord_raw_facts import Channel, Member, RawFacts, replace_raw_facts
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.spaces import put_named_spaces
from daimon.core.stores.thread_agent_bindings import create_binding
from daimon.testing.access_policy import seed_access_policy
from sqlalchemy import Connection, event, text
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession, async_sessionmaker

TEAM_ROLE = "710000000000000001"


async def put_room_in_space(
    session: AsyncSession,
    *,
    tenant_id: uuid.UUID,
    guild_id: str,
    room: str,
    space: str | None,
    people: Collection[str],
    now: datetime,
    threads: Collection[str] = (),
    fresh_for: timedelta = timedelta(minutes=10),
    team_by_mark: bool = False,
) -> None:
    """Pin `room` to `space`, read by `people`, with only `threads` listed under it.

    `space=None` is a room that is known and has no Space. Call it again to move the room;
    a past `now` with a short `fresh_for` leaves facts that are no longer current.
    `team_by_mark` publishes the room as one an admin marked as the team's.
    """
    await set_feature_value(
        session,
        tenant_id=tenant_id,
        target=FeatureTarget("workspace"),
        key="spaces",
        value="on",
        set_by=None,
        surface="cli",
    )
    spaces = {} if space is None else {space: {"member_roles": [TEAM_ROLE], "rooms": [room]}}
    await seed_access_policy(
        session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy.model_validate(
            {**from_yaml_spaces(spaces), "internal_role_ids": [TEAM_ROLE]}
        ),
    )
    await put_named_spaces(
        session, tenant_id=tenant_id, rooms={} if space is None else {space: (room,)}
    )
    marked = StoredRoom(RoomFacts(contained=False, narrow=False, team_by_mark=True))
    rooms = {room: marked} if team_by_mark else {}
    generation = await publish_facts(
        session, tenant_id=tenant_id, rooms=rooms, now=now, fresh_until=now + fresh_for
    )
    await replace_raw_facts(
        session,
        tenant_id=tenant_id,
        facts=RawFacts(
            guild_id,
            "1",
            {guild_id: 0, TEAM_ROLE: DISCORD_VIEW_CHANNEL | DISCORD_READ_HISTORY},
            (Channel(room, 0), *(Channel(thread, 11, room) for thread in threads)),
            tuple(Member(person, (TEAM_ROLE,)) for person in people),
        ),
        generation=generation,
        now=now,
    )


async def save_space_agents(
    session: AsyncSession, *, tenant_id: uuid.UUID, agents: Mapping[str, str | None]
) -> None:
    """Save one Space per entry, answered by the agent named (None: no agent of its own)."""
    policy = await load_access_policy(session, tenant_id=tenant_id)
    spaces = {
        space: {"member_roles": [TEAM_ROLE], **({"agent": agent} if agent else {})}
        for space, agent in agents.items()
    }
    await seed_access_policy(
        session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy.model_validate({**policy.model_dump(), "spaces": spaces}),
    )


async def save_setup_thread_of_a_ruled_agent(
    session: AsyncSession, *, tenant_id: uuid.UUID, room: str, thread: str, guest_role: str
) -> None:
    """`room-agent` answers `room`, its own rule names it, and `thread` there sets it up.

    Outside people are held, and the room's Space answers `guest_role` with `space-agent`.
    """
    for key in ("spaces", "audience_hold"):
        await set_feature_value(
            session,
            tenant_id=tenant_id,
            target=FeatureTarget("workspace"),
            key=key,
            value="on",
            set_by=None,
            surface="cli",
        )
    space = {"rooms": [room], "guest_roles": [guest_role], "agent": "space-agent"}
    await seed_access_policy(
        session,
        tenant_id=tenant_id,
        policy=TenantAccessPolicy.model_validate(
            {
                **from_yaml_spaces({"acme": space}),
                "internal_role_ids": [TEAM_ROLE],
                "agent_rules": {"room-agent": {"runs_in": [room]}},
            }
        ),
    )
    await set_fields(
        session,
        scope=ChannelScopeRef(tenant_id=tenant_id, channel_id=room),
        tenant_id=tenant_id,
        agent_name="room-agent",
    )
    await create_binding(
        session,
        tenant_id=tenant_id,
        platform="discord",
        parent_channel_id=room,
        thread_id=thread,
        responder_ma_agent_id="ag_daimon",
        responder_name="daimon",
        configuration_target_ma_agent_id="ag_room-agent",
        configuration_target_name="room-agent",
    )


async def save_unreadable_policy(session: AsyncSession, *, tenant_id: uuid.UUID) -> None:
    """Store access settings that no release can read."""
    await session.execute(
        text(
            "INSERT INTO tenant_access_policies (tenant_id, policy) VALUES (:t, 'null'::jsonb) "
            "ON CONFLICT (tenant_id) DO UPDATE SET policy = EXCLUDED.policy"
        ),
        {"t": tenant_id},
    )


_STEPS = (
    ("AS pg_advisory_xact_lock_1", "record store lock"),
    ("pg_advisory_xact_lock(", "name lock"),
    ("pg_try_advisory_xact_lock(", "policy fence"),
    ("FOR NO KEY UPDATE", "tenant row lock"),
    ("FROM tenant_access_policies", "policy read"),
    ("JOIN tenant_access_policies", "policy read"),  # with its revision, to change it
    ("FROM tenant_config", "tenant defaults read"),
    ("FROM channel_config", "channel defaults read"),
    ("FROM selfhosted_agents", "record read"),
    ("UPDATE selfhosted_agents", "record archived"),
)


def _listened(sessions: async_sessionmaker[AsyncSession]) -> object:
    bind = sessions.kw["bind"]
    return bind.sync_connection if isinstance(bind, AsyncConnection) else bind.sync_engine


@contextmanager
def record_steps(
    sessions: async_sessionmaker[AsyncSession], steps: list[str], *, other: str | None = None
) -> Iterator[None]:
    """Append to `steps` each lock `sessions` takes and each read of the access settings, the
    defaults and Daimon's own agent records, so a test can order them against the provider
    requests it appends itself. `other` names every other statement, else they are left out."""
    target = _listened(sessions)

    def on_statement(_conn: Connection, _cursor: object, statement: str, *_: object) -> None:
        step = next((step for marker, step in _STEPS if marker in statement), other)
        if step is not None:
            steps.append(step)

    event.listen(target, "before_cursor_execute", on_statement)
    try:
        yield
    finally:
        event.remove(target, "before_cursor_execute", on_statement)


@contextmanager
def unreadable_after(
    sessions: async_sessionmaker[AsyncSession], *, tenant_id: uuid.UUID, reads: int
) -> Iterator[None]:
    """Make the saved access settings unreadable once they were read `reads` times, as another
    writer would. `sessions` must share one connection (`db_session_factory`)."""
    seen = 0

    def on_statement(conn: Connection, _cursor: object, statement: str, *_: object) -> None:
        nonlocal seen
        if "FROM tenant_access_policies" in statement or "JOIN tenant_access_policies" in statement:
            seen += 1
            if seen == reads + 1:
                conn.exec_driver_sql(
                    "UPDATE tenant_access_policies SET policy = 'null'::jsonb "
                    f"WHERE tenant_id = '{tenant_id}'"
                )

    target = _listened(sessions)
    event.listen(target, "before_cursor_execute", on_statement)
    try:
        yield
    finally:
        event.remove(target, "before_cursor_execute", on_statement)
