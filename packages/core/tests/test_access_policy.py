"""The tenant access policy: its rules, and rows an older build wrote."""

from __future__ import annotations

import pytest
from daimon.core.access_policy import (
    OPEN_ACCESS_POLICY,
    AgentRule,
    ChannelRule,
    TenantAccessPolicy,
    attach_automatic_rules,
    is_invoker_allowed,
    with_public_thread_room,
)
from daimon.core.permissions import agent_permissions, channel_permissions, outside_runs_in
from pydantic import ValidationError


def test_open_policy_admits_everyone_and_limits_nothing() -> None:
    assert is_invoker_allowed(OPEN_ACCESS_POLICY, external_user_id="u1", is_admin=False)
    here = channel_permissions(OPEN_ACCESS_POLICY, channel_id="c1", parent_channel_id="p1")
    assert (here.readers, here.writers) == ("any", "any")


def test_policy_copies_rebuild_a_warmed_room_index() -> None:
    original = TenantAccessPolicy()
    original_index = original.limited_rooms
    assert not original_index

    stored = original.model_copy(
        update={"channel_rules": {"vault": ChannelRule(readers="own", writers="own")}}
    )
    assert stored.limited_rooms.listed == {"vault"}

    automatic = attach_automatic_rules(
        stored,
        {"room": ChannelRule(readers="inside")},
        unknown_narrow=False,
        public_threads={"public": "room"},
    )
    assert automatic.limited_rooms.listed == {"vault", "room", "public"}

    new_thread = with_public_thread_room(automatic, channel_id="room", thread_id="new-thread")
    assert new_thread.limited_rooms.room("new-thread") == "room"
    assert new_thread.limited_rooms.listed == {"vault", "room", "public", "new-thread"}
    assert "new-thread" not in automatic.limited_rooms
    assert "room" not in stored.limited_rooms
    assert original.limited_rooms is original_index
    assert not original.limited_rooms


def test_allowlist_admits_listed_users_and_admins_only() -> None:
    policy = TenantAccessPolicy(invoker_user_ids=("u1",))

    assert is_invoker_allowed(policy, external_user_id="u1", is_admin=False)
    assert not is_invoker_allowed(policy, external_user_id="u2", is_admin=False)
    assert is_invoker_allowed(policy, external_user_id="u2", is_admin=True), (
        "an admin must never be locked out by the allowlist"
    )


@pytest.mark.parametrize(
    ("channel_id", "parent_channel_id", "category_id", "expected"),
    [
        ("client", None, None, "none"),
        ("thread", "client", None, "none"),
        ("other", None, "clients-cat", "none"),
        ("other", "general", "internal-cat", "any"),
    ],
)
def test_writers_none_covers_channel_thread_parent_and_category(
    channel_id: str, parent_channel_id: str | None, category_id: str | None, expected: str
) -> None:
    policy = TenantAccessPolicy(
        channel_rules={"client": ChannelRule(writers="none")},
        category_rules={"clients-cat": ChannelRule(writers="none")},
    )
    here = channel_permissions(
        policy, channel_id=channel_id, parent_channel_id=parent_channel_id, category_id=category_id
    )
    assert here.writers == expected


def test_readers_inside_cover_the_channel_and_threads_under_it() -> None:
    policy = TenantAccessPolicy(channel_rules={"vault": ChannelRule(readers="inside")})

    for channel, parent in (("vault", None), ("thread", "vault")):
        here = channel_permissions(policy, channel_id=channel, parent_channel_id=parent)
        assert here.readers == "inside"
    assert channel_permissions(policy, channel_id="general").readers == "any"


def test_unknown_fields_are_rejected() -> None:
    with pytest.raises(ValidationError):
        TenantAccessPolicy.model_validate({"invoker_user_ids": [], "typo_ids": []})


def test_a_stored_policy_with_the_retired_dm_memory_key_still_loads() -> None:
    """`dm_memory_read_only` is a feature now; an older row carrying it loads without it."""
    policy = TenantAccessPolicy.model_validate(
        {"invoker_user_ids": [], "dm_memory_read_only": True}
    )
    assert policy == OPEN_ACCESS_POLICY
    assert "dm_memory_read_only" not in policy.model_dump()


@pytest.mark.parametrize(
    ("readers", "writers"), [("any", "own"), ("inside", "own"), ("own", "any")]
)
def test_own_goes_on_both_sides(readers: str, writers: str) -> None:
    """Own agents write only a channel they alone read, and read one only they or nobody write."""
    with pytest.raises(ValidationError):
        ChannelRule.model_validate({"readers": readers, "writers": writers})


def test_open_rules_are_not_kept() -> None:
    policy = TenantAccessPolicy(channel_rules={"a": ChannelRule()}, agent_rules={"x": AgentRule()})
    assert policy == OPEN_ACCESS_POLICY


def test_a_row_of_id_lists_reads_as_rules() -> None:
    """A row an older build wrote converts on read; no stored data is rewritten."""
    policy = TenantAccessPolicy.model_validate(
        {
            "protected_channel_ids": ["p", "both"],
            "protected_category_ids": ["cat"],
            "sealed_channel_ids": ["s", "both", "iso"],
            "isolated_channel_ids": ["iso"],
            "agent_channel_pins": {"x": ["iso"], "y": []},
        }
    )
    assert policy == TenantAccessPolicy(
        channel_rules={
            "p": ChannelRule(writers="none"),
            "both": ChannelRule(readers="inside", writers="none"),
            "s": ChannelRule(readers="inside"),
            "iso": ChannelRule(readers="own", writers="own"),
        },
        category_rules={"cat": ChannelRule(writers="none")},
        agent_rules={"x": AgentRule(runs_in=("iso",)), "y": AgentRule(runs_in=())},
    )


def test_a_legacy_row_must_seal_what_it_isolates() -> None:
    with pytest.raises(ValidationError, match="must also be sealed"):
        TenantAccessPolicy.model_validate({"isolated_channel_ids": ["c"]})


def test_a_row_holds_rules_or_lists_not_both() -> None:
    with pytest.raises(ValidationError, match="not both"):
        TenantAccessPolicy.model_validate(
            {"sealed_channel_ids": ["c"], "channel_rules": {"d": {"readers": "inside"}}}
        )


_RULED = TenantAccessPolicy(agent_rules={"daimon-rx": AgentRule(runs_in=("rx-1", "rx-2"))})


@pytest.mark.parametrize(
    ("names", "channel_id", "parent_channel_id", "outside"),
    [
        (("daimon-rx",), "rx-1", None, False),
        (("daimon-rx",), "thr-9", "rx-2", False),
        (("daimon-rx",), "general", None, True),
        (("daimon-rx",), "thr-9", "general", True),
        (("daimon-rx",), None, None, True),
        (("daimon",), "general", None, False),
        ((None, "daimon-rx"), "general", None, True),
        (("daimon", None), None, None, False),
    ],
    ids=[
        "named-channel",
        "thread-under-named",
        "other-channel",
        "thread-under-other",
        "no-channel",
        "agent-without-rule",
        "rule-on-metadata-name",
        "dm-without-rule",
    ],
)
def test_runs_in_limits_only_the_agent_it_is_on(
    names: tuple[str | None, ...],
    channel_id: str | None,
    parent_channel_id: str | None,
    outside: bool,
) -> None:
    agent = agent_permissions(_RULED, names)
    assert outside_runs_in(agent, channel_id, parent_channel_id) is outside


def test_runs_in_nothing_refuses_every_channel() -> None:
    """A rule naming no channel runs the agent nowhere but an exempt surface."""
    agent = agent_permissions(
        TenantAccessPolicy(agent_rules={"acme": AgentRule(runs_in=())}), ["acme"]
    )
    for channel in ("C111", None):
        assert outside_runs_in(agent, channel)


def test_every_named_rule_must_allow_the_channel() -> None:
    policy = TenantAccessPolicy(
        agent_rules={
            "Acme Display": AgentRule(runs_in=("C111",)),
            "acme": AgentRule(runs_in=("C111", "C999")),
        }
    )
    agent = agent_permissions(policy, ("Acme Display", "acme"))
    assert not outside_runs_in(agent, "C111")
    assert outside_runs_in(agent, "C999")


@pytest.mark.parametrize(
    ("user", "roles", "member", "admin", "allowed"),
    [
        ("u1", (), True, False, True),
        ("u2", ("123",), True, False, True),
        ("u2", ("456",), True, False, False),
        ("u2", (), None, True, False),
        ("u2", (), True, True, True),
        ("u1", ("123",), False, False, False),
    ],
)
def test_role_policy_is_verified_user_or_role_union(user, roles, member, admin, allowed):  # type: ignore[no-untyped-def]
    policy = TenantAccessPolicy(invoker_user_ids=("u1",), invoker_role_ids=("123",))
    assert (
        is_invoker_allowed(
            policy,
            external_user_id=user,
            is_admin=admin,
            role_ids=roles,
            verified_membership=member,
        )
        is allowed
    )


def test_role_list_alone_closes_open_user_list() -> None:
    policy = TenantAccessPolicy(invoker_role_ids=("123",))
    assert not is_invoker_allowed(
        policy, external_user_id="u1", is_admin=False, verified_membership=True
    )
    assert is_invoker_allowed(
        policy, external_user_id="u1", is_admin=False, role_ids=("123",), verified_membership=True
    )


@pytest.mark.parametrize("role", ["", "@everyone", "core", "-1", "0", str(2**64), "１２３"])
def test_roles_require_snowflakes(role: str) -> None:
    with pytest.raises(ValidationError):
        TenantAccessPolicy(invoker_role_ids=(role,))


@pytest.mark.parametrize("bypass", [False, True])
@pytest.mark.parametrize(
    "user,roles,restricted,expected",
    [
        ("other", (), True, False),
        ("other", ("123",), True, True),
        ("listed", (), True, True),
        ("other", (), False, True),
    ],
)
def test_admin_invoker_switch(bypass, user, roles, restricted, expected):  # type: ignore[no-untyped-def]
    policy = TenantAccessPolicy(
        invoker_user_ids=("listed",) if restricted else (),
        invoker_role_ids=("123",) if restricted else (),
        invoker_admin_bypass=bypass,
    )
    assert is_invoker_allowed(
        policy,
        external_user_id=user,
        role_ids=roles,
        verified_membership=True,
        is_admin=True,
    ) is (bypass or expected)


def test_admin_switch_old_json_and_round_trip() -> None:
    assert TenantAccessPolicy.model_validate_json(
        '{"invoker_user_ids": ["u1"]}'
    ).invoker_admin_bypass
    policy = TenantAccessPolicy(invoker_admin_bypass=False)
    assert TenantAccessPolicy.model_validate_json(policy.model_dump_json()) == policy


def test_internal_roles_validate_and_deduplicate() -> None:
    policy = TenantAccessPolicy(internal_role_ids=("222", "333", "222"))
    assert policy.internal_role_ids == ("222", "333")
    assert TenantAccessPolicy.model_validate_json(policy.model_dump_json()) == policy
    with pytest.raises(ValueError):
        TenantAccessPolicy(internal_role_ids=("not-a-role",))


def test_team_roles_are_internal_roles_and_default_empty() -> None:
    assert TenantAccessPolicy().team_role_ids == ()
    policy = TenantAccessPolicy(internal_role_ids=("222", "333"), team_role_ids=("333", "333"))
    assert policy.team_role_ids == ("333",)
    assert TenantAccessPolicy.model_validate_json(policy.model_dump_json()) == policy
    with pytest.raises(ValueError, match="internal"):
        TenantAccessPolicy(internal_role_ids=("222",), team_role_ids=("333",))
    with pytest.raises(ValueError):
        TenantAccessPolicy(internal_role_ids=("222",), team_role_ids=("not-a-role",))


def test_team_rooms_validate_deduplicate_round_trip_and_stay_out_of_an_empty_dump() -> None:
    assert TenantAccessPolicy().team_room_ids == ()
    assert "team_room_ids" not in TenantAccessPolicy().model_dump(), (
        "a build before the mark reads it"
    )
    assert "team_room_ids" not in TenantAccessPolicy().model_dump(mode="json")
    policy = TenantAccessPolicy(team_room_ids=("444", "555", "444"))
    assert policy.team_room_ids == ("444", "555")
    assert policy.model_dump()["team_room_ids"] == ("444", "555")
    assert TenantAccessPolicy.model_validate_json(policy.model_dump_json()) == policy
    assert TenantAccessPolicy.model_validate({"invoker_user_ids": []}).team_room_ids == ()
    with pytest.raises(ValidationError):
        TenantAccessPolicy(team_room_ids=("general",))
    with pytest.raises(ValidationError):
        TenantAccessPolicy(team_room_ids=("444", "-1"))
