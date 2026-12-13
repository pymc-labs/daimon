"""A room pinned to an agent joins that agent's room set after the agent is renamed.

In a workspace prepared for Spaces, `space_place_room` (the room pin trigger's body, from
`0263_named_space_pins_stay`) found a pinned agent in the workspace's listing
(`space_move_agents`) by name and made its room set's id from that name. A rename moves the
room pins to the new name, so the trigger found no listed agent, recorded a stale reason, and
moved the room into a new, empty room set: no Space rule and no key of the agent reached it
until the workspace was prepared again.

Two parts fix it. A rename moves the listing's names first
(`daimon.core.stores.agent_rename`), and this body finds the agent's room set by the agent's
uuid (`space_agents`), not by a name. With no set yet, it takes a set made from the name that
no other agent holds, or makes one; a new set whose name-made id another agent's set has
gets an id made from the agent's uuid. A pin never puts a room in another agent's set: where
the set it would use is another agent's, or was not made (a name collision), it records a
stale reason and leaves the room in no set, rather than failing on the room's foreign key. A
name more than one listed agent holds counts as unlisted. The named-Space rule, the room lock and
the other stale reasons stay as `0263` left them.

Existing rows: no release writes `space_move_agents` or marks a workspace prepared yet, so no
workspace holds a room moved by an earlier rename, and nothing is repaired. A workspace
prepared by hand that was renamed under the earlier body carries its stale reason, which the
check before switching refuses until it is prepared again.

The previous release runs on this body: its pin writes fire it and behave as before. Its
own renames leave the listing's names as they were, so a rename by it still records the stale
reason it records today, and preparing again repairs it. Contract by
the repository's rule (a replaced function). The downgrade puts back `0263`'s body and marks
a prepared workspace whose agent was renamed for preparing again, since that body would find
the renamed agent by name and claim its new rows into a new room set.

Revision ID: 0269_space_pin_follows_rename
Revises: 0268_history_meetings

downgrade: safe
schema: contract
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0269_space_pin_follows_rename"
down_revision: str | None = "0268_history_meetings"
branch_labels: str | None = None
depends_on: str | None = None

# As in `0258_spaces_stage_a`: every function names the migrated schema (`{s}`) and runs with
# a fixed search path, so a caller's `search_path` never changes what it reads or writes.
_HEAD = "LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$"

# As `0263`'s body down to the default agent's early return. Then the room set is the listed
# agent's own (by uuid), else one made from the name that no other agent holds, else a new
# one; never another agent's, and never one that is not there.
_PLACE_ROOM = f"""
CREATE OR REPLACE FUNCTION {{s}}.space_place_room(t uuid, room text, name text) RETURNS void
{_HEAD}
DECLARE
    st {{s}}.space_status;
    agent {{s}}.space_move_agents;
    listed integer;
    set_id uuid;
    named boolean;
BEGIN
    SELECT * INTO st FROM {{s}}.space_status WHERE tenant_id = t;
    IF st.prepared_at IS NULL THEN
        RETURN;
    END IF;
    -- A writer of named pins holding this room: leave the room to it and never wait.
    IF NOT pg_try_advisory_xact_lock({{s}}.space_room_key(t, room)) THEN
        UPDATE {{s}}.space_status
           SET stale_reason = 'room ' || room || ' changed while its Space was being staged'
         WHERE tenant_id = t;
        named := true;
    ELSE
        named := {{s}}.space_room_named(t, room) IS NOT NULL;
        IF NOT named THEN
            DELETE FROM {{s}}.space_rooms WHERE tenant_id = t AND channel_id = room;
        ELSIF name IS NOT NULL AND name IS DISTINCT FROM st.default_agent_name THEN
            UPDATE {{s}}.space_status
               SET stale_reason = 'room ' || room || ' is pinned to a named Space and to agent '
                                  || name
             WHERE tenant_id = t;
        END IF;
    END IF;
    IF name IS NULL OR name = st.default_agent_name THEN
        RETURN;
    END IF;
    SELECT count(*) INTO listed FROM {{s}}.space_move_agents a
     WHERE a.tenant_id = t AND a.agent_name = name;
    IF listed = 1 THEN
        SELECT * INTO agent FROM {{s}}.space_move_agents a
         WHERE a.tenant_id = t AND a.agent_name = name;
        SELECT m.space_id INTO set_id FROM {{s}}.space_agents m
         WHERE m.tenant_id = t AND m.agent_uuid = agent.agent_uuid;
    END IF;
    IF set_id IS NULL THEN
        SELECT x.id INTO set_id FROM {{s}}.spaces x
         WHERE x.tenant_id = t AND x.kind = 'room_set' AND x.pinned_agent_name = name
           AND NOT EXISTS (
               SELECT 1 FROM {{s}}.space_agents m
                WHERE m.tenant_id = t AND m.space_id = x.id
                  AND m.agent_uuid IS DISTINCT FROM agent.agent_uuid);
    END IF;
    IF set_id IS NULL THEN
        set_id := md5('set:' || t || ':name:' || name)::uuid;
        IF agent.agent_uuid IS NOT NULL
           AND EXISTS (SELECT 1 FROM {{s}}.spaces x WHERE x.id = set_id) THEN
            set_id := md5('set:' || t || ':agent:' || agent.agent_uuid)::uuid;
        END IF;
        INSERT INTO {{s}}.spaces (id, tenant_id, kind, label, pinned_agent_name)
        SELECT set_id, t, 'room_set', 'rooms of ' || name,
               CASE WHEN EXISTS (SELECT 1 FROM {{s}}.spaces x
                                  WHERE x.tenant_id = t AND x.pinned_agent_name = name)
                    THEN NULL ELSE name END
        ON CONFLICT DO NOTHING;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM {{s}}.spaces x
                    WHERE x.id = set_id AND x.tenant_id = t AND x.kind = 'room_set')
       OR EXISTS (SELECT 1 FROM {{s}}.space_agents m
                   WHERE m.tenant_id = t AND m.space_id = set_id
                     AND m.agent_uuid IS DISTINCT FROM agent.agent_uuid) THEN
        UPDATE {{s}}.space_status
           SET stale_reason = 'room ' || room || ' pinned to agent ' || name
                              || ', a name another agent''s room set was made from'
         WHERE tenant_id = t;
        RETURN;
    END IF;
    IF NOT named THEN
        INSERT INTO {{s}}.space_rooms (tenant_id, channel_id, space_id) VALUES (t, room, set_id);
    END IF;
    IF agent.agent_uuid IS NULL THEN
        UPDATE {{s}}.space_status
           SET stale_reason = CASE WHEN listed > 1
                   THEN 'room ' || room || ' pinned to agent ' || name
                        || ', a name more than one listed agent holds'
                   ELSE 'room ' || room || ' pinned to unlisted agent ' || name END
         WHERE tenant_id = t;
        RETURN;
    END IF;
    INSERT INTO {{s}}.space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)
    VALUES (t, agent.agent_uuid, agent.ma_agent_id, agent.agent_name, set_id)
    ON CONFLICT DO NOTHING;
    PERFORM {{s}}.space_claim_rows(t, set_id, agent.agent_uuid, agent.ma_agent_id);
END $$
"""

# `0263_named_space_pins_stay`'s body, put back by the downgrade.
_PLACE_ROOM_BEFORE = f"""
CREATE OR REPLACE FUNCTION {{s}}.space_place_room(t uuid, room text, name text) RETURNS void
{_HEAD}
DECLARE
    st {{s}}.space_status;
    agent {{s}}.space_move_agents;
    set_id uuid;
    named boolean;
BEGIN
    SELECT * INTO st FROM {{s}}.space_status WHERE tenant_id = t;
    IF st.prepared_at IS NULL THEN
        RETURN;
    END IF;
    -- A writer of named pins holding this room: leave the room to it and never wait.
    IF NOT pg_try_advisory_xact_lock({{s}}.space_room_key(t, room)) THEN
        UPDATE {{s}}.space_status
           SET stale_reason = 'room ' || room || ' changed while its Space was being staged'
         WHERE tenant_id = t;
        named := true;
    ELSE
        named := {{s}}.space_room_named(t, room) IS NOT NULL;
        IF NOT named THEN
            DELETE FROM {{s}}.space_rooms WHERE tenant_id = t AND channel_id = room;
        ELSIF name IS NOT NULL AND name IS DISTINCT FROM st.default_agent_name THEN
            UPDATE {{s}}.space_status
               SET stale_reason = 'room ' || room || ' is pinned to a named Space and to agent '
                                  || name
             WHERE tenant_id = t;
        END IF;
    END IF;
    IF name IS NULL OR name = st.default_agent_name THEN
        RETURN;
    END IF;
    set_id := md5('set:' || t || ':name:' || name)::uuid;
    INSERT INTO {{s}}.spaces (id, tenant_id, kind, label, pinned_agent_name)
    VALUES (set_id, t, 'room_set', 'rooms of ' || name, name)
    ON CONFLICT DO NOTHING;
    IF NOT named THEN
        INSERT INTO {{s}}.space_rooms (tenant_id, channel_id, space_id) VALUES (t, room, set_id);
    END IF;
    SELECT * INTO agent FROM {{s}}.space_move_agents a
     WHERE a.tenant_id = t AND a.agent_name = name;
    IF agent.agent_uuid IS NULL THEN
        UPDATE {{s}}.space_status
           SET stale_reason = 'room ' || room || ' pinned to unlisted agent ' || name
         WHERE tenant_id = t;
        RETURN;
    END IF;
    INSERT INTO {{s}}.space_agents (tenant_id, agent_uuid, ma_agent_id, agent_name, space_id)
    VALUES (t, agent.agent_uuid, agent.ma_agent_id, agent.agent_name, set_id)
    ON CONFLICT DO NOTHING;
    PERFORM {{s}}.space_claim_rows(t, set_id, agent.agent_uuid, agent.ma_agent_id);
END $$
"""

# The earlier body finds a set by the name it was made from: a prepared workspace whose
# agent's room set was made under another name (a rename since) must be prepared again.
_RENAMED_STALE = """
UPDATE {s}.space_status st
   SET stale_reason = 'agent ' || m.agent_name || ' was renamed after the workspace was prepared'
  FROM {s}.space_agents m JOIN {s}.spaces x ON x.id = m.space_id
 WHERE m.tenant_id = st.tenant_id AND st.prepared_at IS NOT NULL AND st.stale_reason IS NULL
   AND x.pinned_agent_name IS DISTINCT FROM m.agent_name
"""


def _schema() -> str:
    """The schema migrated, named on each function so a test's own schema never reaches
    another's."""
    bind = op.get_bind()
    return bind.dialect.identifier_preparer.quote_schema(
        bind.scalar(sa.text("SELECT current_schema()"))
    )


def upgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.execute(_PLACE_ROOM.format(s=_schema()))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    schema = _schema()
    op.execute(_PLACE_ROOM_BEFORE.format(s=schema))
    op.execute(_RENAMED_STALE.format(s=schema))
