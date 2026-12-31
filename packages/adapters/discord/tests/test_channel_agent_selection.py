"""A per-person channel lookup preserves an unknown answer for callers."""

from __future__ import annotations

from types import SimpleNamespace
from typing import cast
from unittest.mock import MagicMock

import discord
from daimon.adapters.discord.channel_agent import channel_agent_selection
from daimon.adapters.discord.checks import event_roles, newest_message
from daimon.adapters.discord.runtime import DiscordRuntime
from daimon.core.access_policy import TenantAccessPolicy
from daimon.core.scope import DeploymentDefault
from daimon.core.spaces import from_yaml_spaces
from daimon.core.stores.access_policy import set_access_policy
from daimon.core.stores.domain import FeatureTarget
from daimon.core.stores.feature_values import set_feature_value
from daimon.testing.factories import make_tenant


def test_event_roles_preserves_an_empty_member_list_and_excludes_everyone() -> None:
    member = MagicMock(spec=discord.Member)
    everyone = MagicMock()
    everyone.is_default.return_value = True
    member.roles = [everyone]
    assert event_roles(member) == ()
    role = MagicMock()
    role.id = 42
    role.is_default.return_value = False
    member.roles.append(role)
    assert event_roles(member) == ("42",)
    assert event_roles(MagicMock(spec=discord.User)) is None


def test_a_batch_is_judged_on_its_newest_message_in_whatever_order_they_queued() -> None:
    def sent(message_id: int) -> MagicMock:
        message = MagicMock(spec=discord.Message)
        message.id = message_id
        return message

    older, newest = sent(1001), sent(1002)
    assert newest_message([older]) is older
    assert newest_message([older, newest]) is newest
    assert newest_message([newest, older]) is newest, "a replayed older message can queue later"


async def test_secret_share_lookup_keeps_unknown_membership_reason(
    db_session, db_session_factory
) -> None:
    room = "720000000000000001"
    async with db_session.begin_nested():
        tenant = await make_tenant(
            db_session, platform="discord", workspace_id="700000000000000001"
        )
        await set_access_policy(
            db_session,
            tenant_id=tenant.id,
            policy=TenantAccessPolicy.model_validate(
                from_yaml_spaces(
                    {
                        "outside": {
                            "rooms": [room],
                            "guest_roles": ["710000000000000001"],
                            "agent": "space-agent",
                        }
                    }
                )
            ).model_copy(update={"internal_role_ids": ("710000000000000002",)}),
        )
        for key in ("spaces", "audience_hold"):
            await set_feature_value(
                db_session,
                tenant_id=tenant.id,
                target=FeatureTarget("workspace"),
                key=key,
                value="on",
                set_by=None,
                surface="cli",
            )
    runtime = cast(
        DiscordRuntime,
        SimpleNamespace(
            sessionmaker=db_session_factory,
            deployment_default=DeploymentDefault(agent_name="room-agent"),
            resolver_cache={},
        ),
    )
    assert await channel_agent_selection(
        runtime,
        tenant.id,
        room,
        requester_id="unmirrored-member",
    ) == (None, "not_known")
