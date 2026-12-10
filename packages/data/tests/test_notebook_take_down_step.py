"""The scheduler's notebook take-down step: it starts only with a checked data login, takes
workspaces in turn, and tells a chat its result once.

Real here: Postgres with the journal and its row rule, the data store's login, main's login for
the workspaces and the wake, and the step itself. The notebook host answers through a mock
transport. Its own module, so no other test's claims are in its passes.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import replace

import httpx
from daimon.adapters.scheduler.take_downs import TakeDowns, open_take_downs
from daimon.core.config import Settings
from daimon.core.notebooks import take_down as td
from daimon.core.notebooks.host_client import HostAnswer
from daimon.core.stores.tenants import list_all_tenant_ids
from daimon.testing.data_world import DataDb, World
from daimon.testing.sources.chat_world import NOW, person
from pydantic import HttpUrl, SecretStr
from sqlalchemy import text
from sqlalchemy.engine import URL
from sqlalchemy.ext.asyncio import async_sessionmaker
from structlog.testing import capture_logs

MAKER = person("alice")


async def _nobody(*_: object) -> None:
    return None


async def _no_answer(_slug: str, _link: str) -> HostAnswer:
    return "no_answer"


def _scheduler_settings(
    data_db: DataDb, login: URL | None, host: dict[str, str] | None = None
) -> Settings:
    store = {} if login is None else {"url": login.render_as_string(hide_password=False)}
    return Settings.model_validate(
        {
            "database": {"url": "postgresql+asyncpg://u:p@localhost/d"},
            "notebook": {"host_url": "http://host", "admin_secret": "s"} if host is None else host,
            "data_store": {**store, "role_prefix": data_db.template.prefix},
        }
    )


async def test_the_scheduler_step_runs_only_with_a_checked_data_login(
    data_db: DataDb, world: World
) -> None:
    """Main's login would read no claim and a login above the row rules every workspace's:
    each stops the step with one operator error, as an unset login does. A missing notebook
    host or secret stops it with one line that names the setting. A pass's deadline covers
    reading the workspaces too."""
    t = data_db.template
    sm = async_sessionmaker(world.owner)
    superuser = t.server.set(drivername="postgresql+asyncpg", database=data_db.name)
    app = t.url(t.app_role, data_db.name)
    for login in (None, t.url(t.migrate_role, data_db.name), superuser):
        with capture_logs() as logs:
            assert (
                await open_take_downs(_scheduler_settings(data_db, login), world.owner, sm) is None
            )
        [off] = logs
        assert off["event"] == "scheduler.take_downs.off"
        assert login is not None or "DAIMON_DATA_STORE__URL" in off["cause"]
    for host, missing in (
        ({"admin_secret": "s"}, "DAIMON_NOTEBOOK__HOST_URL"),
        ({"host_url": "http://host"}, "DAIMON_NOTEBOOK__ADMIN_SECRET"),
    ):
        with capture_logs() as logs:
            settings = _scheduler_settings(data_db, app, host)
            assert await open_take_downs(settings, world.owner, sm) is None
        [off] = logs
        assert off["event"] == "scheduler.take_downs.off" and missing in off["cause"]
    step = await open_take_downs(_scheduler_settings(data_db, app), world.owner, sm)
    assert step is not None
    step = replace(step, bounds=td.Bounds(budget=0.2))
    async with world.owner.begin() as locked:
        await locked.execute(text("LOCK TABLE tenants IN ACCESS EXCLUSIVE MODE"))
        await asyncio.wait_for(step.run_pass(), 5)
    await step.close()


async def test_the_scheduler_step_takes_workspaces_in_turn_and_tells_the_chat_once(
    world: World,
) -> None:
    """The real step: each pass starts one workspace further round the list, and the chat's
    claim, once the host answers it, settles with one wake however many passes run."""
    account = uuid.uuid4()
    await world.as_owner(
        "INSERT INTO accounts (id, tenant_id, role, created_at) VALUES (:a, :t, 'user', now())",
        {"a": account, "t": world.tenant_id},
    )
    place = td.Place(
        platform="slack", parent_channel_id="C1", thread_id="T1", account_id=account,
        user_id="U1", agent_ma_id="agent_1", agent_name="Dan",
    )  # fmt: skip
    other = await world.other_workspace()
    for tenant, link, where in ((world.tenant_id, "link-1", place), (other, "link-2", None)):
        pub = await td.record_publication(world.engine, tenant, MAKER, link, link, NOW)
        ask = td.Ask(tenant, pub, MAKER, where)
        await td.press(
            world.engine, ask, now=NOW, io=td.Io(_no_answer, _nobody),
            deadline=asyncio.get_running_loop().time() + 1,
        )  # fmt: skip
    asked: list[str] = []

    def host(request: httpx.Request) -> httpx.Response:
        link = request.headers["If-Match"]
        asked.append(link)
        if asked.count("link-1") < 2 or link == "link-2":
            return httpx.Response(409)
        return httpx.Response(200, json={"slug": link, "deleted": True, "link": link})

    clock = [NOW + td.LEASE]
    sm = async_sessionmaker(world.owner, expire_on_commit=False)
    step = TakeDowns(
        world.engine, sm, HttpUrl("http://host"), SecretStr("s"),
        httpx.AsyncClient(transport=httpx.MockTransport(host)), now=lambda: clock[0],
    )  # fmt: skip
    async with sm() as session:
        tenants = sorted(await list_all_tenant_ids(session))
    expected: list[str] = []
    for start in range(3):
        turn = sorted(
            [
                ((tenants.index(world.tenant_id) - start) % len(tenants), "link-1"),
                ((tenants.index(other) - start) % len(tenants), "link-2"),
            ]
        )
        expected += [link for _, link in turn if link == "link-2" or start < 2]
        await step.run_pass()
        clock[0] += td.LEASE * 2
    await step.http.aclose()
    assert asked == expected
    async with world.owner.begin() as conn:
        rows = await conn.execute(
            text(
                "SELECT reason, thread_id, requested_work FROM task_continuations "
                "WHERE tenant_id = :t"
            ),
            {"t": world.tenant_id},
        )
        (reason, thread, work), *more = rows.all()
    assert (reason, thread, more) == ("job_finished", "T1", []) and td.WORDS["removed"] in work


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
