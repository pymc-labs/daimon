"""Check a Teams channel or thread over REST, as a workflow's owner could post there.

For callers with no Teams client (the operator CLI). It reads what the chat tool's check
reads: the channel in a team Daimon is in (Bot Framework), the owner on its roster, and a
thread's root (Graph). Inject an httpx transport for tests.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Sequence
from typing import Final

import httpx
from daimon.core.channel_post_check import as_dict, as_dicts
from daimon.core.config import TeamsSettings
from daimon.core.routine_service import Placement, PlacementUnchecked, RoutineRefused
from daimon.core.stores.domain import RoutineDestinationKind, TeamsInstallationRow
from daimon.core.teams_bot_framework import SERVICE_URL
from daimon.core.teams_graph import GraphClient, GraphUnavailable, app_token

BOT_SCOPE: Final = "https://api.botframework.com/.default"
_THREAD: Final = ";messageid="
_PATH_ID: Final = re.compile(r"[\w:@.;=+-]+")


def _id(value: str) -> str:
    """A Teams id for a URL path; anything that could leave its segment is refused."""
    if not _PATH_ID.fullmatch(value) or ".." in value:
        raise ValueError("not a Teams id")
    return value


class TeamsRestDestinationResolver:
    """A `DestinationResolver` for the teams Daimon is in and one owner (their Entra id)."""

    def __init__(
        self,
        settings: TeamsSettings,
        teams: Sequence[TeamsInstallationRow],
        *,
        owner_id: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        self._settings, self._teams = settings, teams
        self._owner_id, self._transport = owner_id, transport

    async def __call__(self, kind: RoutineDestinationKind | None, destination_id: str) -> Placement:
        try:
            async with asyncio.timeout(15), httpx.AsyncClient(transport=self._transport) as http:
                return await self._resolve(http, kind, destination_id)
        except (httpx.HTTPError, ValueError, KeyError, TypeError, TimeoutError) as err:
            raise PlacementUnchecked(
                f"Teams couldn't check {destination_id} just now. Nothing was saved."
            ) from err

    async def _resolve(
        self, http: httpx.AsyncClient, kind: RoutineDestinationKind | None, destination_id: str
    ) -> Placement:
        s = self._settings
        creds = {"tenant_id": s.tenant_id, "client_id": s.client_id}
        creds["client_secret"] = s.client_secret.get_secret_value()
        if (bot := await app_token(http, scope=BOT_SCOPE, **creds)()) is None:
            raise ValueError("no Bot Framework token")
        headers = {"Authorization": f"Bearer {bot}"}
        channel_id, _, root = destination_id.partition(_THREAD)
        found, unread = None, False
        for team in self._teams:
            got = await http.get(
                f"{SERVICE_URL}/v3/teams/{_id(team.team_id)}/conversations", headers=headers
            )
            if got.status_code != 200:
                unread = True  # a team Daimon can no longer list
                continue
            for channel in as_dicts(as_dict(got.json()).get("conversations")):
                if channel.get("id") == channel_id:
                    found = (team, str(channel.get("name") or "General"))
        if found is None:
            if unread:
                raise ValueError("a team's channels could not be listed")
            raise RoutineRefused(
                "Daimon is not in a team with that channel, or the id is wrong. Nothing was saved."
            )
        (team, name), owner = found, self._owner_id
        roster = await http.get(
            f"{SERVICE_URL}/v3/conversations/{_id(channel_id)}/members/{_id(owner)}",
            headers=headers,
        )
        if roster.status_code not in (403, 404):
            roster.raise_for_status()
        on_it = roster.status_code == 200 and (
            str(as_dict(roster.json()).get("aadObjectId") or "").lower() == owner.lower()
        )
        if not on_it:
            raise RoutineRefused(
                f"The owner is not in {name}, so a routine cannot deliver there for them. "
                "Nothing was saved."
            )
        if root:
            graph = GraphClient(http, app_token(http, **creds))
            try:
                await graph.get_message(team.group_id, channel_id, root)
            except GraphUnavailable as err:
                if err.status == 404:
                    raise RoutineRefused(f"no thread {root} in {name}. Nothing was saved.") from err
        return Placement(
            channel_id=destination_id, parent_channel_id=None if kind == "channel" else channel_id
        )
