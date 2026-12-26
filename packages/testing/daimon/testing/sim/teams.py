"""The Bot Framework connector, simulated: posts and edits in one Entra tenant's Teams."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from time import monotonic
from typing import Any, cast
from urllib.parse import unquote

import httpx
from daimon.testing.sim._rate_limit import RollingWindow
from daimon.testing.sim.network import Handler, StrictFake

HOST = "smba.trafficmanager.net"
_CARD = "application/vnd.microsoft.card.adaptive"
_CONVERSATION = r"/[^/]+/v3/conversations/([^/]+)"
#: Documented: an invoke is answered within five seconds, or Teams sends it twice more, then
#: shows an error and drops a later answer. The page is about message extensions; that it holds
#: for a card's buttons and dialogs too is assumed here:
#: https://learn.microsoft.com/microsoftteams/platform/messaging-extensions/how-to/action-commands/respond-to-task-module-submit
INVOKE_ANSWER_S = 5.0


async def answered_in_time[T](invoke: Awaitable[T]) -> T:
    """The bot's answer to a press, which Teams takes only within `INVOKE_ANSWER_S`."""
    try:
        return await asyncio.wait_for(invoke, INVOKE_ANSWER_S)
    except TimeoutError:
        raise AssertionError("Teams shows the presser an error: no answer in 5 s") from None


def roster_member(
    user_id: str,
    *,
    name: str = "",
    role: str | None = "user",
    tenant: str | None = None,
    email: str | None = None,
    login: str | None = None,
) -> dict[str, Any]:
    """One person of a roster, by Entra id. `role` is Teams' `userRole`: documented as the
    person's role in the conversation, "user" or "guest" as Teams answers."""
    member = {"id": f"29:{user_id}", "aadObjectId": user_id, "name": name}
    more = {"userRole": role, "tenantId": tenant, "email": email, "userPrincipalName": login}
    return member | {key: value for key, value in more.items() if value}


def _card_words(card: Any) -> list[str]:  # noqa: ANN401  # Adaptive Card JSON
    """Every text and button title on an Adaptive Card, in order."""
    if isinstance(card, list):
        return [w for c in cast("list[Any]", card) for w in _card_words(c)]
    if not isinstance(card, dict):
        return []
    found: list[str] = []
    for key, value in cast("dict[str, Any]", card).items():
        if key in ("text", "title") and isinstance(value, str):
            found.append(value)
        elif key != "data":
            found.extend(_card_words(value))
    return found


class BotFrameworkAPI(StrictFake):
    """Teams for one Entra tenant, optionally limited to 60 calls per rolling minute."""

    def __init__(
        self,
        *,
        tenant: str,
        rate_limit: bool = False,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        super().__init__(host=HOST)
        self.tenant = tenant
        self._budget = RollingWindow(60, clock) if rate_limit else None
        #: Each post and edit as (activity id, activity), in order.
        self.activities: list[tuple[str, dict[str, Any]]] = []
        self.route("POST", f"{_CONVERSATION}/activities", self._post)
        self.route("POST", f"{_CONVERSATION}/activities/([^/]+)", self._post)
        self.route("PUT", f"{_CONVERSATION}/activities/([^/]+)", self._edit)
        # A reaction is a mark on a message, not an activity the person reads.
        for verb in ("PUT", "DELETE"):
            self.route(verb, f"{_CONVERSATION}/activities/([^/]+)/reactions/([^/]+)", self._react)
        self.route("GET", f"{_CONVERSATION}/members/([^/]+)", self._member)
        #: Each team's or chat's roster, by its id; one not here refuses the read, as Teams does
        #: once the bot is out of it. A 1:1 chat answers as a team does (documented, not observed).
        self.rosters: dict[str, list[dict[str, Any]]] = {}
        self.route("GET", f"{_CONVERSATION}/pagedMembers", self._roster)
        # A team without its Entra group: Graph reads (history, files) are skipped.
        self.route("GET", r"/[^/]+/v3/teams/([^/]+)", self._team)
        self.route("GET", r"/[^/]+/v3/teams/([^/]+)/conversations", self._channels)

    def route(self, method: str, path: str, handler: Handler) -> None:
        if self._budget is not None:
            handler = self._budget.wrap(handler)
        super().route(method, path, handler)

    def _team(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json={"id": match[1], "name": "Sim"})

    def _channels(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        """Documented: the General channel has its team's id and no name:
        https://learn.microsoft.com/microsoftteams/platform/bots/how-to/get-teams-context"""
        general = {"id": unquote(match[1]), "name": None, "type": "standard"}
        return httpx.Response(200, json={"conversations": [general]})

    def refuse(self, status: int, message: str, param: str | None = None) -> httpx.Response:
        return httpx.Response(status, json={"error": {"code": "BadArgument", "message": message}})

    def _post(self, request: httpx.Request, _: re.Match[str]) -> httpx.Response:
        activity_id = f"m-{len(self.activities) + 1}"
        self.activities.append((activity_id, json.loads(request.content)))
        return httpx.Response(201, json={"id": activity_id})

    def _edit(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        self.activities.append((match[2], json.loads(request.content)))
        return httpx.Response(200, json={"id": match[2]})

    def _react(self, _: httpx.Request, __: re.Match[str]) -> httpx.Response:
        return httpx.Response(200, json={})

    def _member(self, _: httpx.Request, match: re.Match[str]) -> httpx.Response:
        roster = self.rosters.get(unquote(match[1]))
        if roster is not None and match[2] not in {m["aadObjectId"] for m in roster}:
            # Documented: 404 `MemberNotFoundInConversation`, for somebody not in it:
            # https://learn.microsoft.com/microsoftteams/platform/bots/how-to/get-teams-context
            return self.refuse(404, "The member is not in the conversation.")
        member = {"id": "29:member", "aadObjectId": match[2], "tenantId": self.tenant}
        return httpx.Response(200, json=member | {"userRole": "user"})

    def _roster(self, request: httpx.Request, match: re.Match[str]) -> httpx.Response:
        """Documented: 50 to 500 people a page and a token while there are more:
        https://learn.microsoft.com/microsoftteams/platform/bots/how-to/get-teams-context"""
        roster = self.rosters.get(unquote(match[1]))
        if roster is None:
            return self.refuse(403, "The bot is not part of the conversation roster.")
        size = max(50, min(500, int(request.url.params.get("pageSize", "200"))))
        start = int(request.url.params.get("continuationToken", "0"))
        page: dict[str, Any] = {"members": roster[start : start + size]}
        if start + size < len(roster):
            page["continuationToken"] = str(start + size)
        return httpx.Response(200, json=page)

    def texts(self, start: int = 0) -> list[str]:
        """What the person sees, activity by activity: the text, else the cards' words."""
        shown: list[str] = []
        for _, activity in self.activities[start:]:
            attached = cast("list[dict[str, Any]]", activity.get("attachments") or [])
            cards = [a["content"] for a in attached if a.get("contentType") == _CARD]
            words = [activity.get("text") or "", *_card_words(cards)]
            shown.append("\n".join(w for w in words if w))
        return shown
