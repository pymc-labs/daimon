"""The Slack REST destination resolver applies the owner's own Slack access."""

from typing import Any

import httpx
import pytest
from daimon.core.channel_post_check import PlatformUnreadable
from daimon.core.routine_service import Placement, PlacementUnchecked, RoutineRefused
from daimon.core.slack_destination import SlackRestDestinationResolver

OWNER = "U1"


async def _token() -> str:
    return "xoxb"


def _resolver(
    channel: dict[str, Any] | None = None,
    *,
    members: tuple[str, ...] = (),
    guest: bool = False,
    replies: tuple[object, ...] = ("m",),
    error: str = "channel_not_found",
) -> SlackRestDestinationResolver:
    """A resolver over canned Slack answers for channel C1."""

    def handle(request: httpx.Request) -> httpx.Response:
        method = request.url.path.rsplit("/", 1)[1]
        if method == "conversations.info":
            if channel is None:
                return httpx.Response(200, json={"ok": False, "error": error})
            return httpx.Response(200, json={"ok": True, "channel": channel})
        if method == "users.info":
            return httpx.Response(200, json={"ok": True, "user": {"is_restricted": guest}})
        if method == "conversations.members":
            page = {"members": list(members), "response_metadata": {"next_cursor": ""}}
            return httpx.Response(200, json={"ok": True} | page)
        if method == "conversations.replies":
            return httpx.Response(200, json={"ok": True, "messages": list(replies)})
        return httpx.Response(404)

    transport = httpx.MockTransport(handle)
    return SlackRestDestinationResolver(_token, owner_id=OWNER, transport=transport)


async def test_a_channel_the_owner_can_post_in_resolves() -> None:
    resolver = _resolver({"is_member": True})
    assert await resolver("channel", "C1") == Placement(channel_id="C1")
    assert await resolver("thread", "C1:1.2") == Placement(channel_id="C1"), "thread found"


@pytest.mark.parametrize(
    ("channel", "kind", "message"),
    [
        ({"is_member": True, "is_private": True}, "channel", "owner can't post in C1"),
        ({"is_member": False}, "channel", "Daimon isn't in C1"),
        ({"is_member": True, "is_archived": True}, "channel", "C1 is archived"),
        (None, "channel", r"could not find C1 here \(channel_not_found\)"),
    ],
)
async def test_a_place_closed_to_the_owner_is_refused(
    channel: dict[str, Any] | None, kind: str, message: str
) -> None:
    with pytest.raises(RoutineRefused, match=message) as refused:
        await _resolver(channel)(kind, "C1")  # pyright: ignore[reportArgumentType]
    assert not isinstance(refused.value, PlacementUnchecked)


async def test_a_private_channel_resolves_for_a_member_and_a_missing_thread_is_refused() -> None:
    assert await _resolver({"is_member": True, "is_private": True}, members=(OWNER,))(
        "channel", "C1"
    )
    with pytest.raises(RoutineRefused, match="no thread 1.2 in C1"):
        await _resolver({"is_member": True}, replies=())("thread", "C1:1.2")


@pytest.mark.parametrize(
    "error", ["ratelimited", "invalid_auth", "token_revoked", "missing_scope", "user_not_found"]
)
async def test_slack_not_answering_about_the_place_leaves_it_unchecked(error: str) -> None:
    with pytest.raises(PlacementUnchecked):
        await _resolver(None, error=error)("channel", "C1")


async def test_slack_not_answering_leaves_the_place_unchecked() -> None:

    async def unreadable() -> str:
        raise PlatformUnreadable("no bot token")

    with pytest.raises(PlacementUnchecked):
        await SlackRestDestinationResolver(unreadable, owner_id=OWNER)("channel", "C1")
