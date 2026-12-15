"""A room pinned to a named Space stays there when an agent's pin on it changes.

`0258_spaces_stage_a`'s room trigger moved a room into an agent's room set, or out of every
Space, whenever its agent pin was made, changed or removed. A room the access policy pins to a
named Space (`daimon spaces apply`, staged before switch day) then lost that pin with no
change to the policy revision, and would have opened the wrong Space once Spaces are On.

One rule, in `space_room_named`: a room pinned to a named Space is governed by that pin. An
agent's pin made, changed or removed there leaves it as it is, and never fails. The agent
still gets its room set, its mapping and its rows as a pin anywhere else gives them, so its
own keys stay its own and never move into the named Space unasked. In a prepared workspace a
pin to an agent other than the default records a stale reason (`space_status.stale_reason`):
only preparing again clears it, and the check before switching refuses while it is set. A
workspace with no named Space behaves exactly as before.

A pin change and a writer of named pins never interleave on one room: the trigger takes the
room's transaction-scoped advisory lock (`space_room_key`) before it reads who holds the room,
and a writer of named pins locks every room it pins or unpins first (`space_lock_rooms`). The
trigger only tries: when the writer holds the room it leaves the room alone and records a stale
reason, so an agent's pin change never waits for staging and never fails.

Function bodies only: `space_place_room` and `space_pin_changed` are replaced and
`space_room_named`, `space_room_key` and `space_lock_rooms` are added. Contract by the
repository's rule (a replaced function); the previous release never calls these functions, and
its writes keep succeeding.

Revision ID: 0263_named_space_pins_stay
Revises: 0262_fire_routine_revision

downgrade: safe
schema: contract
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0263_named_space_pins_stay"
down_revision: str | None = "0262_fire_routine_revision"
branch_labels: str | None = None
depends_on: str | None = None

# As in `0258_spaces_stage_a`: every function names the migrated schema (`{s}`) and runs with
# a fixed search path, so a caller's `search_path` never changes what it reads or writes.
_HEAD = "LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$"

# The one rule for a room with both pins: the named Space it is pinned to, or NULL.
_ROOM_NAMED = """
CREATE FUNCTION {s}.space_room_named(t uuid, room text) RETURNS uuid
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT r.space_id FROM {s}.space_rooms r JOIN {s}.spaces x ON x.id = r.space_id
     WHERE r.tenant_id = t AND r.channel_id = room AND x.kind = 'space'
$$
"""

# As `0258`'s body, but a room kept in a named Space stays there: the agent still gets its
# room set, its mapping and its rows, exactly as a pin elsewhere gives them, and the room is
# neither taken out nor put in. Its agent's own keys never move into the named Space unasked.
# The lock that serializes a room's pin between this trigger and a writer of named pins
# (`daimon spaces apply`): one transaction-scoped advisory lock per room, on this key.
_ROOM_KEY = """
CREATE FUNCTION {s}.space_room_key(t uuid, room text) RETURNS bigint
LANGUAGE sql IMMUTABLE SET search_path = pg_catalog, pg_temp AS $$
    SELECT hashtextextended('space-room:' || t || ':' || room, 0)
$$
"""

# For a writer of named pins: lock every room it will pin or unpin, in one order, before it
# writes. It waits for a pin change that holds one of them to commit; the trigger never waits
# for it (`space_place_room` only tries), so the two never deadlock.
_LOCK_ROOMS = f"""
CREATE FUNCTION {{s}}.space_lock_rooms(t uuid, rooms text[]) RETURNS void
{_HEAD}
DECLARE
    room text;
BEGIN
    FOR room IN SELECT DISTINCT r FROM unnest(rooms) r WHERE r IS NOT NULL ORDER BY r LOOP
        PERFORM pg_advisory_xact_lock({{s}}.space_room_key(t, room));
    END LOOP;
END $$
"""

_PLACE_ROOM = f"""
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

_PIN_CHANGED = f"""
CREATE OR REPLACE FUNCTION {{s}}.space_pin_changed() RETURNS trigger
{_HEAD}
BEGIN
    IF current_setting('daimon.space_agent_deleted', true) = 'on' THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' THEN
        DELETE FROM {{s}}.space_rooms
         WHERE tenant_id = OLD.tenant_id AND channel_id = OLD.channel_id
           AND {{s}}.space_room_named(OLD.tenant_id, OLD.channel_id) IS NULL;
        RETURN NULL;
    END IF;
    PERFORM {{s}}.space_place_room(NEW.tenant_id, NEW.channel_id, NEW.agent_name);
    RETURN NULL;
END $$
"""

# `0258_spaces_stage_a`'s bodies, put back by the downgrade.
_PLACE_ROOM_BEFORE = f"""
CREATE OR REPLACE FUNCTION {{s}}.space_place_room(t uuid, room text, name text) RETURNS void
{_HEAD}
DECLARE
    st {{s}}.space_status;
    agent {{s}}.space_move_agents;
    set_id uuid;
BEGIN
    SELECT * INTO st FROM {{s}}.space_status WHERE tenant_id = t;
    IF st.prepared_at IS NULL THEN
        RETURN;
    END IF;
    DELETE FROM {{s}}.space_rooms WHERE tenant_id = t AND channel_id = room;
    IF name IS NULL OR name = st.default_agent_name THEN
        RETURN;
    END IF;
    set_id := md5('set:' || t || ':name:' || name)::uuid;
    INSERT INTO {{s}}.spaces (id, tenant_id, kind, label, pinned_agent_name)
    VALUES (set_id, t, 'room_set', 'rooms of ' || name, name)
    ON CONFLICT DO NOTHING;
    INSERT INTO {{s}}.space_rooms (tenant_id, channel_id, space_id) VALUES (t, room, set_id);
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

_PIN_CHANGED_BEFORE = f"""
CREATE OR REPLACE FUNCTION {{s}}.space_pin_changed() RETURNS trigger
{_HEAD}
BEGIN
    IF current_setting('daimon.space_agent_deleted', true) = 'on' THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'DELETE' THEN
        DELETE FROM {{s}}.space_rooms
         WHERE tenant_id = OLD.tenant_id AND channel_id = OLD.channel_id;
        RETURN NULL;
    END IF;
    PERFORM {{s}}.space_place_room(NEW.tenant_id, NEW.channel_id, NEW.agent_name);
    RETURN NULL;
END $$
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
    schema = _schema()
    for body in (_ROOM_NAMED, _ROOM_KEY, _LOCK_ROOMS, _PLACE_ROOM, _PIN_CHANGED):
        op.execute(body.format(s=schema))


def downgrade() -> None:
    op.execute("SET LOCAL lock_timeout = '5s'")
    schema = _schema()
    for body in (_PLACE_ROOM_BEFORE, _PIN_CHANGED_BEFORE):
        op.execute(body.format(s=schema))
    for function in (
        "space_lock_rooms(uuid, text[])",
        "space_room_key(uuid, text)",
        "space_room_named(uuid, text)",
    ):
        op.execute(f"DROP FUNCTION {schema}.{function}")
