"""The scheduler's notebook take-down step past its request cap: the next pass starts one
workspace further on, and a new step starts from the first again.

Its own module, so its database (cloned per module) holds only this test's workspaces and
claims: a pass takes every workspace there in turn, so another test's workspace or open
claim, sorted by a random id, would move where a pass starts and what it sends.
"""

from __future__ import annotations

import asyncio

import httpx
from daimon.adapters.scheduler.take_downs import TakeDowns
from daimon.core.notebooks import take_down as td
from daimon.core.notebooks.host_client import HostAnswer
from daimon.core.stores.tenants import list_all_tenant_ids
from daimon.testing.data_world import DataDb, World
from daimon.testing.sources.chat_world import NOW, person
from pydantic import HttpUrl, SecretStr
from sqlalchemy.ext.asyncio import async_sessionmaker

MAKER = person("alice")


async def _nobody(*_: object) -> None:
    return None


async def _no_answer(_slug: str, _link: str) -> HostAnswer:
    return "no_answer"


async def test_past_the_request_cap_a_later_workspace_is_reached_until_a_restart(
    data_db: DataDb, world: World
) -> None:
    """Eleven workspaces with two open claims each, past the 20 requests of a pass: the next
    pass starts one workspace on and reaches the eleventh. The known limit: a new step, as
    after a restart, starts from the first workspace again."""
    data = data_db.engine(connections=1)  # about 300 transactions: one connection each is slow
    tenants = [world.tenant_id, *[await world.other_workspace() for _ in range(10)]]
    for tenant in tenants:
        for n in range(2):
            link = f"{tenant}/{n}"
            pub = await td.record_publication(data, tenant, MAKER, link, link, NOW)
            await td.press(
                data, td.Ask(tenant, pub, MAKER), now=NOW, io=td.Io(_no_answer, _nobody),
                deadline=asyncio.get_running_loop().time() + 1,
            )  # fmt: skip
    asked: list[str] = []

    def host(request: httpx.Request) -> httpx.Response:
        asked.append(request.headers["If-Match"].split("/")[0])
        return httpx.Response(409)

    clock = [NOW]
    sm = async_sessionmaker(world.owner, expire_on_commit=False)
    async with sm() as session:
        assert await list_all_tenant_ids(session) == set(tenants), "only this test's workspaces"

    def step() -> TakeDowns:
        client = httpx.AsyncClient(transport=httpx.MockTransport(host))
        return TakeDowns(
            data, sm, HttpUrl("http://host"), SecretStr("s"), client,
            now=lambda: clock[0],
        )  # fmt: skip

    async def reached(step: TakeDowns) -> set[str]:
        clock[0] += td.LEASE * 2
        asked.clear()
        await step.run_pass()
        assert len(asked) == td.MAX_SENDS
        return set(asked)

    last = str(sorted(tenants)[-1])
    running = step()
    assert last not in await reached(running)
    assert last in await reached(running), "the next pass starts one workspace on"
    restarted = step()
    assert last not in await reached(restarted), "after a restart: from the first again"
    await running.http.aclose()
    await restarted.http.aclose()
    await data.dispose()
