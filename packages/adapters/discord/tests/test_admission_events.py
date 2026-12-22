from datetime import UTC, datetime, timedelta

import pytest
from daimon.adapters.discord.admission_events import AdmissionEvents

_NOW = datetime(2026, 1, 1, tzinfo=UTC)
_ADD = "GUILD_MEMBER_ADD"
_UPDATE = "GUILD_MEMBER_UPDATE"
_REMOVE = "GUILD_MEMBER_REMOVE"


def test_member_updates_compare_roles_and_active_timeout():
    events = AdmissionEvents(clock=lambda: _NOW)
    payload = {"user": {"id": "42"}, "roles": ["2", "3"]}
    assert events.is_material(_UPDATE, 1, payload)
    assert not events.is_material(_UPDATE, 1, payload | {"roles": ["3", "2"], "nick": "New"})
    assert events.is_material(_UPDATE, 2, payload)
    changed = payload | {"roles": ["3"]}
    assert events.is_material(_UPDATE, 1, changed)
    timed_out = changed | {"communication_disabled_until": (_NOW + timedelta(hours=1)).isoformat()}
    assert events.is_material(_UPDATE, 1, timed_out)
    assert not events.is_material(_UPDATE, 1, timed_out | {"avatar": "new"})
    assert events.is_material(_UPDATE, 1, changed)


def test_removal_and_disconnect_forget_member_state():
    events = AdmissionEvents()
    payload = {"user": {"id": "42"}, "roles": []}
    assert events.is_material(_ADD, 1, payload)
    assert not events.is_material(_UPDATE, 1, payload)
    assert events.is_material(_REMOVE, 1, {"user": payload["user"]})
    assert events.is_material(_UPDATE, 1, payload)
    events.clear()
    assert events.is_material(_UPDATE, 1, payload)


@pytest.mark.parametrize(
    "change", [{"roles": [2]}, {"roles": None}, {"communication_disabled_until": "invalid"}]
)
def test_malformed_member_update_is_material_and_forgets_prior_state(change):
    events = AdmissionEvents()
    payload = {"user": {"id": "42"}, "roles": []}
    assert events.is_material(_ADD, 1, payload)
    assert events.is_material(_UPDATE, 1, payload | change)
    assert events.is_material(_UPDATE, 1, payload)


def test_forget_evacuates_only_the_unavailable_guild():
    events = AdmissionEvents()
    payload = {"user": {"id": "42"}, "roles": []}
    assert events.is_material(_ADD, 1, payload)
    assert events.is_material(_ADD, 2, payload)
    events.forget(1)
    assert events.is_material(_UPDATE, 1, payload)
    assert not events.is_material(_UPDATE, 2, payload)
