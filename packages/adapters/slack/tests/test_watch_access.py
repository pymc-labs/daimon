"""Every Slack watch report rechecks that its owner may still post where it reports."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Literal, cast
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.slack.watch_access import require_watch_post_access
from daimon.core.bot_access import BotAccessUnavailable
from daimon.core.stores.identity import get_or_create_platform_principal
from daimon.core.turn.errors import AdmissionDenied
from daimon.testing.factories import make_tenant
from daimon.testing.watch_fixtures import add_due_report, owner_acts, watch_as_seen
from slack_sdk.errors import SlackApiError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

ROW = cast(Any, SimpleNamespace(requester_external_user_id="U1", parent_channel_id="C1"))


def _client(*, private: bool, members: list[str], **channel: object) -> Any:
    return SimpleNamespace(
        conversations_info=AsyncMock(
            return_value={"channel": {"is_member": True, "is_private": private, **channel}}
        ),
        users_info=AsyncMock(return_value={"user": {}}),
        conversations_members=AsyncMock(return_value={"members": members}),
    )


@pytest.mark.parametrize(
    ("private", "members", "kept", "channel"),
    [
        (False, [], True, {}),
        (True, ["U1"], True, {}),
        (True, [], False, {}),
        # The owner's own DM, and a group DM while they are in it.
        (True, [], True, {"is_im": True, "user": "U1"}),
        (True, [], False, {"is_im": True, "user": "U2"}),
        (True, ["U1"], True, {"is_mpim": True}),
        (True, [], False, {"is_mpim": True}),
    ],
)
async def test_an_owner_who_left_a_private_channel_pauses_the_watch(
    private: bool, members: list[str], kept: bool, channel: dict[str, object]
) -> None:
    pause = AsyncMock(return_value=AdmissionDenied(reason="invoker_not_allowed"))
    with patch("daimon.adapters.slack.watch_access.pause_for_lost_access", pause):
        if kept:
            await require_watch_post_access(
                cast(Any, None), ROW, _client(private=private, members=members, **channel)
            )
        else:
            with pytest.raises(AdmissionDenied):
                await require_watch_post_access(
                    cast(Any, None), ROW, _client(private=private, members=members, **channel)
                )
    assert pause.await_count == (0 if kept else 1)


async def test_a_slack_outage_offers_the_report_again_without_pausing() -> None:
    client = _client(private=False, members=[])
    client.conversations_info.side_effect = SlackApiError(
        "down", cast(Any, SimpleNamespace(data={"error": "ratelimited"}))
    )
    pause = AsyncMock()
    with (
        patch("daimon.adapters.slack.watch_access.pause_for_lost_access", pause),
        pytest.raises(BotAccessUnavailable),
    ):
        await require_watch_post_access(cast(Any, None), ROW, client)
    pause.assert_not_awaited()


@pytest.mark.fresh_schema
@pytest.mark.parametrize(
    ("act", "seen"),
    [
        ("pauses", ("paused", "owner_paused", "Report changes.", 2)),
        ("edits", ("active", None, "Report deletions.", 2)),
    ],
)
async def test_the_watch_its_owner_changed_during_the_check_stays_as_they_left_it(
    db_session_factory: async_sessionmaker[AsyncSession],
    act: Literal["pauses", "edits"],
    seen: tuple[str, str | None, str, int],
) -> None:
    """The owner acts while Slack is asked, and Slack then says they left the channel."""
    async with db_session_factory.begin() as db:
        tenant = await make_tenant(db, platform="slack")
        owner = await get_or_create_platform_principal(
            db, tenant_id=tenant.id, platform="slack", external_id="U1"
        )
        row = await add_due_report(
            db,
            tenant_id=tenant.id,
            owner_account_id=owner.account_id,
            owner_external_id="U1",
            platform="slack",
            parent_channel_id="C1",
            thread_id="42",
            agent_id="ag_target",
            agent_name="target-agent",
            delivery="new_thread",
        )

    async def asked(**_ids: object) -> dict[str, object]:
        async with db_session_factory.begin() as db:
            await owner_acts(db, row, act)
        return {"user": {}}

    client = _client(private=True, members=[])
    client.users_info.side_effect = asked
    with pytest.raises(AdmissionDenied) as refused:
        await require_watch_post_access(db_session_factory, row, client)
    assert refused.value.reason == "invoker_not_allowed"
    async with db_session_factory() as db:
        assert await watch_as_seen(db, row) == seen
