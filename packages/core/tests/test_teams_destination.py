"""The Teams REST destination resolver finds the channel and checks the owner's roster."""

import uuid

import httpx
import pytest
from daimon.core.config import TeamsSettings
from daimon.core.routine_service import Placement, PlacementUnchecked, RoutineRefused
from daimon.core.stores.domain import TeamsInstallationRow
from daimon.core.teams_destination import TeamsRestDestinationResolver
from pydantic import SecretStr

OWNER, CHANNEL, ROOT = "aad-1", "19:c@thread.tacv2", "111"
TEAM = TeamsInstallationRow(tenant_id=uuid.uuid4(), team_id="19:t@thread.tacv2", group_id="g1")
SETTINGS = TeamsSettings(client_id="app", client_secret=SecretStr("s"), tenant_id=str(uuid.uuid4()))


def _resolver(*, listed: int = 200, roster: int = 200, root: int = 200):
    """A resolver over canned token, Bot Framework and Graph answers."""

    def handle(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "oauth2" in url:
            return httpx.Response(200, json={"access_token": "t"})
        if url.endswith(f"/v3/teams/{TEAM.team_id}/conversations"):
            return httpx.Response(listed, json={"conversations": [{"id": CHANNEL, "name": "Ops"}]})
        if url.endswith(f"/v3/conversations/{CHANNEL}/members/{OWNER}"):
            return httpx.Response(roster, json={"aadObjectId": OWNER})
        if "graph.microsoft.com" in url:
            return httpx.Response(root, json={"id": ROOT})
        return httpx.Response(404)

    return TeamsRestDestinationResolver(
        SETTINGS, [TEAM], owner_id=OWNER, transport=httpx.MockTransport(handle)
    )


async def test_a_channel_and_thread_the_owner_is_in_resolve() -> None:
    assert await _resolver()("channel", CHANNEL) == Placement(channel_id=CHANNEL)
    thread = f"{CHANNEL};messageid={ROOT}"
    assert await _resolver()("thread", thread) == Placement(thread, parent_channel_id=CHANNEL)


@pytest.mark.parametrize(
    ("place", "answers", "message"),
    [
        ("19:other@thread.tacv2", {}, "not in a team with that channel"),
        (CHANNEL, {"roster": 404}, "owner is not in Ops"),
        (f"{CHANNEL};messageid={ROOT}", {"root": 404}, f"no thread {ROOT} in Ops"),
    ],
)
async def test_a_place_closed_to_the_owner_is_refused(
    place: str, answers: dict[str, int], message: str
) -> None:
    with pytest.raises(RoutineRefused, match=message) as refused:
        await _resolver(**answers)(None, place)
    assert not isinstance(refused.value, PlacementUnchecked)


@pytest.mark.parametrize("answers", [{"listed": 503}, {"roster": 500}])
async def test_teams_not_answering_leaves_the_place_unchecked(answers: dict[str, int]) -> None:
    with pytest.raises(PlacementUnchecked):
        await _resolver(**answers)("channel", CHANNEL)
