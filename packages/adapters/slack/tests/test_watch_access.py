"""Every Slack watch report rechecks that its owner may still post where it reports."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, patch

import pytest
from daimon.adapters.slack.watch_access import require_watch_post_access
from daimon.core.bot_access import BotAccessUnavailable
from daimon.core.turn.errors import AdmissionDenied
from slack_sdk.errors import SlackApiError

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
