from __future__ import annotations

import aiohttp
import httpx
import pytest
from daimon.testing.sim.network import ProviderNetwork, StrictFake
from daimon.testing.sim.slack import SlackAPI, aiohttp_routed
from daimon.testing.sim.teams import BotFrameworkAPI

_SLACK_HISTORY = "https://slack.com/api/conversations.history"
_SLACK_REPLIES = "https://slack.com/api/conversations.replies"
_TEAMS = "https://smba.trafficmanager.net/sim/v3/conversations/example"


def _assert_no_quota_headers(response: httpx.Response) -> None:
    assert not any("ratelimit" in name or "rate-limit" in name for name in response.headers)


@pytest.mark.parametrize("provider", ["slack", "teams"])
async def test_stand_in_rate_limit_expires_in_a_rolling_window(provider: str) -> None:
    now = 100.0

    def clock() -> float:
        return now

    fake: StrictFake
    if provider == "slack":
        fake = SlackAPI(team="T_SIM", rate_limit=True, clock=clock)
        request = httpx.Request("GET", _SLACK_HISTORY)
        other = httpx.Request("GET", _SLACK_REPLIES)
        budget, success = 50, 200
    else:
        fake = BotFrameworkAPI(tenant="sim", rate_limit=True, clock=clock)
        request = httpx.Request("POST", f"{_TEAMS}/activities", json={"text": "hello"})
        other = httpx.Request("GET", f"{_TEAMS}/members/other")
        budget, success = 60, 201

    async def accept() -> None:
        response = await fake.handle(request)
        assert response.status_code == success
        assert "Retry-After" not in response.headers
        _assert_no_quota_headers(response)

    async def throttle(seconds: str, candidate: httpx.Request = request) -> None:
        response = await fake.handle(candidate)
        assert response.status_code == 429
        assert response.headers["Retry-After"] == seconds
        _assert_no_quota_headers(response)
        if provider == "slack":
            assert response.json() == {"ok": False, "error": "ratelimited"}

    await accept()
    now = 101.25
    for _ in range(budget - 1):
        await accept()
    await throttle("59")
    if provider == "slack":
        assert (await fake.handle(other)).status_code == 200
        await throttle("59", httpx.Request("POST", _SLACK_HISTORY))
    else:
        await throttle("59", other)
        assert isinstance(fake, BotFrameworkAPI)
        assert len(fake.activities) == budget

    now = 159.75
    await throttle("1")
    now = 160.0
    await accept()
    await throttle("2")
    now = 161.25
    await accept()
    assert not fake.violations


async def test_rate_limits_are_off_by_default() -> None:
    slack = SlackAPI(team="T_SIM")
    teams = BotFrameworkAPI(tenant="sim")
    for _ in range(61):
        for fake, url in (
            (slack, _SLACK_HISTORY),
            (teams, f"{_TEAMS}/members/other"),
        ):
            response = await fake.handle(httpx.Request("GET", url))
            assert response.status_code == 200
            assert "Retry-After" not in response.headers
            _assert_no_quota_headers(response)


async def test_slack_aiohttp_relay_preserves_retry_after() -> None:
    slack = SlackAPI(team="T_SIM", rate_limit=True, clock=lambda: 0.0)
    for _ in range(50):
        assert (await slack.handle(httpx.Request("GET", _SLACK_HISTORY))).status_code == 200

    network = ProviderNetwork({slack.host: slack})
    async with (
        aiohttp_routed(network),
        aiohttp.ClientSession() as session,
        session.get(_SLACK_HISTORY) as response,
    ):
        assert response.status == 429
        assert response.headers["Retry-After"] == "60"
        assert await response.json() == {"ok": False, "error": "ratelimited"}
    network.assert_clean()
