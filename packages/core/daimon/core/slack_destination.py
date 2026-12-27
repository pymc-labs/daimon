"""Check a Slack channel or thread over REST, as a workflow's owner could post there.

For callers with no Slack client (the operator CLI). It reads the facts the chat tool's check
reads, with the workspace's stored bot token, and applies the shared rule
(`slack_may_deliver`) that delivery applies again. Inject an httpx transport for tests.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Final

import httpx
from daimon.core.channel_member_check import slack_reads
from daimon.core.channel_post_check import SLACK_API, PlatformUnreadable, as_dict, response_json
from daimon.core.routine_destinations import slack_may_deliver
from daimon.core.routine_service import Placement, PlacementUnchecked, RoutineRefused
from daimon.core.slack_guest import user_is_guest
from daimon.core.stores.domain import RoutineDestinationKind

#: Slack errors that say the place is gone or closed to Daimon. Any other error, such as a
#: rate limit or a revoked or under-scoped token, says nothing about it: left unchecked.
SLACK_PLACE_GONE: Final = frozenset(
    {"channel_not_found", "thread_not_found", "is_archived", "not_in_channel"}
)


class SlackRestDestinationResolver:
    """A `DestinationResolver` for one Slack workspace and one owner, over its bot token."""

    def __init__(
        self,
        token: Callable[[], Awaitable[str]],
        *,
        owner_id: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        """`token` reads the bot token (`slack_token`); `PlatformUnreadable` leaves it unchecked."""
        self._token, self._owner_id, self._transport = token, owner_id, transport

    async def __call__(self, kind: RoutineDestinationKind | None, destination_id: str) -> Placement:
        try:
            async with asyncio.timeout(15), httpx.AsyncClient(transport=self._transport) as http:
                return await self._resolve(http, await self._token(), kind, destination_id)
        except (PlatformUnreadable, httpx.HTTPError, ValueError, TypeError, TimeoutError) as err:
            raise PlacementUnchecked(
                f"Slack couldn't check {destination_id} just now. Nothing was saved."
            ) from err

    async def _resolve(
        self,
        http: httpx.AsyncClient,
        token: str,
        kind: RoutineDestinationKind | None,
        destination_id: str,
    ) -> Placement:
        async def api(method: str, **params: str) -> dict[str, object]:
            headers = {"Authorization": f"Bearer {token}"}
            got = await http.get(f"{SLACK_API}/{method}", params=params, headers=headers)
            body = as_dict(response_json(got))
            if body.get("ok") is True:
                return body
            if (error := body.get("error")) not in SLACK_PLACE_GONE:
                raise PlatformUnreadable(str(error))
            raise RoutineRefused(
                f"Slack could not find {destination_id} here ({error}). Nothing was saved."
            )

        channel_id, _, thread_ts = destination_id.partition(":")
        channel = as_dict((await api("conversations.info", channel=channel_id)).get("channel"))
        archived, bot_in = bool(channel.get("is_archived")), bool(channel.get("is_member"))
        im = bool(channel.get("is_im") or channel.get("is_mpim"))
        private, guest, owner_in = bool(channel.get("is_private")), False, False
        if bot_in and not archived and not im:
            user = as_dict((await api("users.info", user=self._owner_id)).get("user"))
            guest = user_is_guest(user)
            if private or guest:
                owner_in = await slack_reads(http, token, self._owner_id, channel_id)
        if not slack_may_deliver(
            bot_is_member=bot_in,
            is_archived=archived,
            is_im_or_mpim=im,
            is_private=private,
            is_guest=guest,
            caller_is_member=owner_in,
        ):
            if archived:
                raise RoutineRefused(
                    f"{channel_id} is archived, so a routine can't deliver there. "
                    "Nothing was saved.\n"
                    "Pick another channel, or ask an admin or an owner to unarchive it."
                )
            if not bot_in:
                raise RoutineRefused(
                    f"Daimon isn't in {channel_id}, so a routine can't deliver there. "
                    "Nothing was saved.\n"
                    "Invite it to the channel first, or ask an admin or an owner to."
                )
            raise RoutineRefused(
                f"The owner can't post in {channel_id}, so a routine can't deliver there "
                "for them. Nothing was saved.\n"
                "Pick a channel they can post in, or ask an admin or an owner for access."
            )
        if kind == "thread":
            found = await api("conversations.replies", channel=channel_id, ts=thread_ts, limit="1")
            if not found.get("messages"):
                raise RoutineRefused(f"no thread {thread_ts} in {channel_id}. Nothing was saved.")
        return Placement(channel_id=channel_id)
