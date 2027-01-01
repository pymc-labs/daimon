"""The agent a routine made on the web is saved with: the place's for a member, a pick for an admin."""

from __future__ import annotations

import re
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import Any

import httpx
import pytest
from daimon.adapters.web.channel_visibility import forget_visibility
from daimon.core.dm_access import sender_admits
from daimon.core.fire.admit import AdmitReads, Refused, admit_place
from daimon.core.fire.subject import routine_subject
from daimon.core.scope import ChannelScopeRef, TenantScopeRef
from daimon.core.stores import dm_access, platform_names, web_agent_grants, web_workspace_settings
from daimon.core.stores.direct_messages import set_dm_agent_name
from daimon.core.stores.domain import RoutineRow
from daimon.core.stores.routines import list_routines_for_tenant
from daimon.core.stores.scoped_config_write import set_fields
from daimon.core.stores.workspace_members import upsert_member
from daimon.testing.builders import new_routine
from daimon.testing.ma_models import ma_agent
from daimon.testing.outsiders import INTERNAL_ROLE, hold_audience
from mux.testing.drivers.anthropic.ma import MARouter
from pydantic import SecretStr
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from .chat_support import own_transactions  # noqa: F401 # pyright: ignore[reportUnusedImport]
from .conftest import FakeUpstream, WebClientFactory, discord_settings
from .test_routines_routes import DAIMON_PICKS, PLACE_AGENT, Rig, discord_guild, link_discord

MIA = "222222222222222222"
ROOM = "123456789012345678"
THREAD = "123456789012345999"
X, D, W = "ag_x", "ag_d", "ag_w"
NAMES = {X: "billing", D: "private", W: "general"}
HELD = (
    "this conversation is held to the channel it runs in, so it can't use routines. "
    "Tell the caller. Do not retry."
)
#: What the web tells a member from outside the team; an owner gets as far as `HELD`.
TEAM_ONLY = "Only this workspace's team can do this. Ask an admin."
BODY: dict[str, Any] = {"cron": "0 9 * * *", "timezone": "UTC", "message": "post the numbers"}
IN_ROOM, IN_DM = {"destination": ROOM}, {"dm": True}
_VIEW_AND_SEND = (1 << 10) | (1 << 11)
_NOW = datetime(2030, 1, 1, tzinfo=UTC)


@dataclass
class Office:
    """A Discord workspace where the room is pinned to X, DMs go to D and the default is W."""

    client: httpx.AsyncClient
    tenant_id: uuid.UUID
    router: MARouter
    factory: async_sessionmaker[AsyncSession]
    #: What happens elsewhere while Discord answers which channels there are.
    meanwhile: list[Callable[[], Awaitable[None]]] = field(
        default_factory=list[Callable[[], Awaitable[None]]]
    )

    def list_agents(self, names: dict[str, str]) -> None:
        """The workspace's agents at Anthropic from here on, oldest first."""
        self.router.routes.clear()
        self.router.add_agent_list(
            *(
                ma_agent(
                    id=agent_id,
                    name=name,
                    tenant_id=self.tenant_id,
                    created_at=datetime(2029, 1, 1 + age, tzinfo=UTC),
                )
                for age, (agent_id, name) in enumerate(names.items())
            )
        )

    async def web_default(self, agent_id: str) -> None:
        async with self.factory.begin() as db:
            await web_workspace_settings.save_settings(
                db, tenant_id=self.tenant_id, default_agent=agent_id, now=_NOW
            )

    async def web_off(self, agent_id: str) -> None:
        async with self.factory.begin() as db:
            await web_agent_grants.set_grant(
                db,
                tenant_id=self.tenant_id,
                agent_id=agent_id,
                web=False,
                who="everyone",
                groups=(),
                now=_NOW,
            )

    async def hold(self, role: str) -> None:
        """Rooms are held to their insiders, and Mia has only `role`."""
        async with self.factory.begin() as db:
            await hold_audience(db, self.tenant_id)
            await upsert_member(
                db,
                tenant_id=self.tenant_id,
                platform_user_id=MIA,
                is_admin=False,
                now=_NOW,
                role_ids=[role],
            )

    async def seed(self, *, owner: str = MIA, **fields: Any) -> RoutineRow:
        """A routine saved with W before this change, under the name W had then."""
        async with self.factory.begin() as db:
            return await new_routine(
                db,
                self.tenant_id,
                created_by_user_id=owner,
                agent_id=W,
                agent_name="general, as it was called",
                cron_expr="0 9 * * *",
                next_fire_at=_NOW,
                **fields,
            )

    async def saved(self) -> list[RoutineRow]:
        async with self.factory() as db:
            return await list_routines_for_tenant(db, tenant_id=self.tenant_id)

    async def create(self, **fields: Any) -> httpx.Response:
        return await self.client.post("/api/routines", json=BODY | fields)


@pytest.fixture
def office(
    web_client: WebClientFactory,
    db_session_factory: async_sessionmaker[AsyncSession],
    tmp_path: Path,
) -> Any:
    rig = Rig(db_session_factory, tmp_path, web_client)

    @asynccontextmanager
    async def opened(as_: str = "member") -> AsyncIterator[Office]:
        forget_visibility()
        router = MARouter()
        guild = discord_guild(_VIEW_AND_SEND)
        meanwhile: list[Callable[[], Awaitable[None]]] = []

        async def discord(request: httpx.Request) -> httpx.Response:
            while meanwhile and request.url.path.endswith("/channels"):
                await meanwhile.pop()()
            return guild.handler(request)

        async with rig.open(
            as_=as_,
            discord_id=MIA if as_ == "member" else None,
            provider=FakeUpstream(discord),  # pyright: ignore[reportArgumentType]
            settings=discord_settings(discord={"bot_token": SecretStr("bot")}),
            router=router,
        ) as (client, ws, _):
            here = Office(client, ws.tenant_id, router, rig.factory, meanwhile)
            here.list_agents(NAMES)
            if as_ != "member":
                await link_discord(rig.factory, ws.person, MIA)
            async with rig.factory.begin() as db:
                await platform_names.upsert_channel_names(
                    db, tenant_id=ws.tenant_id, platform="discord", names={ROOM: "general"}
                )
                # A name is matched as people write it: the pin's case is not the agent's.
                await set_fields(
                    db,
                    scope=ChannelScopeRef(tenant_id=ws.tenant_id, channel_id=ROOM),
                    tenant_id=ws.tenant_id,
                    agent_name="Billing",
                    mode="agent",
                )
                await set_fields(
                    db,
                    scope=TenantScopeRef(tenant_id=ws.tenant_id),
                    tenant_id=ws.tenant_id,
                    agent_name="general",
                    mode="agent",
                )
                await set_dm_agent_name(db, tenant_id=ws.tenant_id, agent_name="private")
            yield here

    return opened


def refused(res: httpx.Response) -> tuple[int, str]:
    return res.status_code, res.json()["detail"]


@pytest.mark.parametrize(
    ("place", "web_default", "agent"),
    [
        (IN_ROOM, None, {"id": "ag_x", "name": "billing"}),
        (IN_DM, None, {"id": "ag_d", "name": "private"}),
        ({}, None, {"id": "ag_w", "name": "general"}),
        ({}, X, {"id": "ag_x", "name": "billing"}),
    ],
    ids=["room", "dm", "nowhere", "nowhere-with-a-web-default"],
)
async def test_a_members_routine_is_saved_with_the_agent_of_where_it_posts(
    office: Any, place: dict[str, Any], web_default: str | None, agent: dict[str, str]
) -> None:
    async with office() as here:
        if web_default is not None:
            await here.web_default(web_default)
        res = await here.create(**place)
        assert res.status_code == 200, res.text
        [row] = await here.saved()
    assert res.json()["agent"] == agent
    assert (row.agent_id, row.agent_name) == (agent["id"], agent["name"])


async def test_a_member_may_name_only_the_places_own_agent(office: Any) -> None:
    async with office() as here:
        other = await here.create(**IN_ROOM, agent_id=W)
        assert await here.saved() == []
        same = await here.create(**IN_ROOM, agent_id=X)
    assert refused(other) == (422, DAIMON_PICKS)
    assert (same.status_code, same.json()["agent"]["id"]) == (200, "ag_x")


async def test_a_thread_is_refused_before_any_agent_is_looked_up(office: Any) -> None:
    async with office() as here:
        # A thread nobody pinned answers with W, so naming X would be the agent refusal.
        res = await here.create(destination=THREAD, agent_id=X)
        assert await here.saved() == []
    assert refused(res) == (422, "Pick a channel from the list.")


@pytest.mark.parametrize("missing", ["not-on-the-web", "archived", "archived-just-now"])
async def test_no_other_agent_is_tried_when_the_places_agent_is_not_the_members(
    office: Any, missing: str
) -> None:
    async with office() as here:
        if missing == "not-on-the-web":
            await here.web_off(D)
        elif missing == "archived":
            here.list_agents({X: "billing", W: "general"})
        else:
            # The app read its list a moment ago; the save asks Anthropic again.
            assert (await here.client.get("/api/routines/choices")).status_code == 200
            here.list_agents({X: "billing", W: "general"})
        res = await here.create(**IN_DM)
        assert await here.saved() == []
    assert refused(res) == (422, PLACE_AGENT)


async def test_a_grant_taken_away_during_the_save_refuses_it(office: Any) -> None:
    async with office() as here:
        here.meanwhile.append(partial(here.web_off, X))
        res = await here.create(**IN_ROOM)
        assert here.meanwhile == [], "Discord was asked, so the grant went in between"
        assert await here.saved() == []
    assert refused(res) == (422, PLACE_AGENT)


async def test_a_web_default_that_is_gone_is_no_answer(office: Any) -> None:
    async with office() as here:
        await here.web_default("ag_gone")
        res = await here.create()
        assert await here.saved() == []
    assert refused(res) == (422, PLACE_AGENT)


async def test_two_agents_with_one_name_never_save_the_wrong_one(office: Any) -> None:
    """The service finds an agent by name and takes the newest, here `ag_x_new`."""
    async with office() as here:
        here.list_agents({**NAMES, "ag_x_new": "billing"})
        by_name = await here.create(**IN_ROOM)
        await here.web_default(X)
        by_id = await here.create()
        assert await here.saved() == []
    assert refused(by_name) == (422, PLACE_AGENT)
    assert refused(by_id) == (422, PLACE_AGENT)


async def test_an_admin_never_gets_a_namesake_of_the_agent_they_picked(office: Any) -> None:
    """A name finds the newest of two, here `ag_x_new`."""
    async with office("owner") as here:
        here.list_agents({**NAMES, "ag_x_new": "billing"})
        older = await here.create(**IN_DM, agent_id=X)
        assert await here.saved() == []
        newer = await here.create(**IN_DM, agent_id="ag_x_new")
        assert newer.status_code == 200, newer.text
        moved = await here.client.patch(f"/api/routines/{newer.json()['id']}", json={"agent_id": X})
        [saved] = await here.saved()
    assert refused(older) == refused(moved) == (422, "Pick an agent from the list.")
    assert saved.agent_id == "ag_x_new"


async def test_a_routine_that_exists_keeps_its_agent_through_a_members_edits(office: Any) -> None:
    async with office() as here:
        row = await here.seed(destination_kind="channel", destination_id=ROOM)
        path = f"/api/routines/{row.id}"
        scheduled = await here.client.patch(path, json={"cron": "30 8 * * 1"})
        moved = await here.client.patch(path, json=IN_DM)
        paused = await here.client.post(f"{path}/pause")
        resumed = await here.client.post(f"{path}/resume")
        [saved] = await here.saved()
    assert [r.status_code for r in (scheduled, moved, paused, resumed)] == [200, 200, 200, 200]
    assert (saved.cron_expr, saved.destination_kind, saved.destination_id) == (
        "30 8 * * 1",
        "dm",
        "222222222222222222",
    )
    assert saved.agent_id == "ag_w", "the room answers with ag_x and the DM with ag_d"


async def test_a_routine_that_posts_to_a_thread_keeps_it_through_a_members_edit(
    office: Any,
) -> None:
    async with office() as here:
        row = await here.seed(destination_kind="thread", destination_id=THREAD)
        res = await here.client.patch(f"/api/routines/{row.id}", json={"cron": "30 8 * * 1"})
        [saved] = await here.saved()
    assert res.status_code == 200, res.text
    assert (saved.agent_id, saved.destination_kind, saved.destination_id) == (
        "ag_w",
        "thread",
        "123456789012345999",
    )


async def test_a_members_edit_cannot_change_the_agent(office: Any) -> None:
    async with office() as here:
        row = await here.seed(destination_kind="channel", destination_id=ROOM)
        path = f"/api/routines/{row.id}"
        changed = await here.client.patch(path, json={"agent_id": X, "message": "new"})
        [untouched] = await here.saved()
        same = await here.client.patch(path, json={"agent_id": W, "message": "new"})
        [saved] = await here.saved()
    assert refused(changed) == (422, "You can't change this routine's agent. Ask an admin.")
    assert untouched.trigger_message == "run"
    assert (same.status_code, saved.trigger_message, saved.agent_id) == (200, "new", "ag_w")
    # Had the agent been sent on, its name today would have replaced this one.
    assert saved.agent_name == "general, as it was called"


@pytest.mark.parametrize("agent_id", [X, W], ids=["another", "its-own"])
async def test_a_routine_a_member_may_not_see_stays_missing(office: Any, agent_id: str) -> None:
    async with office() as here:
        row = await here.seed(owner="someone-else")
        res = await here.client.patch(f"/api/routines/{row.id}", json={"agent_id": agent_id})
    assert refused(res) == (404, "This routine isn't here.")


@pytest.mark.parametrize(
    ("role", "listed", "place", "answer"),
    [
        (INTERNAL_ROLE, True, IN_ROOM, (200, "ag_x")),
        (INTERNAL_ROLE, False, IN_ROOM, (422, PLACE_AGENT)),
        ("9002", True, IN_ROOM, (403, TEAM_ONLY)),
        ("9002", False, IN_ROOM, (403, TEAM_ONLY)),
        ("9002", True, IN_DM, (403, TEAM_ONLY)),
        ("9002", True, {}, (403, TEAM_ONLY)),
    ],
    ids=[
        "internal",
        "internal-unlisted",
        "outside",
        "outside-unlisted",
        "outside-dm",
        "outside-nowhere",
    ],
)
async def test_a_member_with_no_internal_role_saves_no_routine(
    office: Any, role: str, listed: bool, place: dict[str, Any], answer: tuple[int, str]
) -> None:
    """On Discord with `audience_hold` on. So asking the place with no person never gives
    an outside person the staff's agent, even one their web grant lists."""
    async with office() as here:
        await here.hold(role)
        if not listed:
            await here.web_off(X)
        res = await here.create(**place)
        saved = [row.agent_id for row in await here.saved()]
    said = res.json()["agent"]["id"] if res.status_code == 200 else res.json()["detail"]
    assert (res.status_code, said) == answer
    assert saved == (["ag_x"] if answer[0] == 200 else [])


@pytest.mark.parametrize(
    ("who", "answer"),
    [("member", (403, TEAM_ONLY)), ("owner", (422, HELD))],
    ids=["member", "owner"],
)
async def test_a_held_person_learns_nothing_from_the_agent_they_name(
    office: Any, who: str, answer: tuple[int, str]
) -> None:
    """DMs go to D, so naming D, naming another, naming one that does not exist and naming
    none must read the same. An owner on the web can be held on Discord like anyone."""
    async with office(who) as here:
        await here.hold("9002")
        named = [
            await here.create(**IN_DM, **pick)
            for pick in ({"agent_id": D}, {"agent_id": W}, {"agent_id": "ag_none"}, {})
        ]
        assert await here.saved() == []
        row = await here.seed()
        path = f"/api/routines/{row.id}"
        edits = [
            await here.client.patch(path, json={"agent_id": agent}) for agent in (W, X, "ag_none")
        ]
    assert [refused(res) for res in named] == [answer] * 4
    assert [refused(res) for res in edits] == [answer] * 3


@pytest.mark.parametrize(
    ("who", "answer"),
    [("member", (403, TEAM_ONLY)), ("owner", (422, HELD))],
    ids=["member", "owner"],
)
async def test_a_held_person_is_refused_before_any_agent_is_listed(
    office: Any, who: str, answer: tuple[int, str]
) -> None:
    """So the refusal is the same when the agents cannot be listed just now."""
    asked: list[str] = []

    def down(request: httpx.Request, _match: re.Match[str]) -> httpx.Response:
        asked.append(request.url.path)
        return httpx.Response(503)

    async with office(who) as here:
        await here.hold("9002")
        row = await here.seed()
        here.router.routes.clear()
        here.router.add("GET", r"/v1/agents", down)
        made = await here.create(**IN_DM, agent_id=W)
        changed = await here.client.patch(f"/api/routines/{row.id}", json={"agent_id": X})
    assert [refused(made), refused(changed)] == [answer] * 2
    assert asked == []


async def test_an_admin_picks_and_changes_the_agent(office: Any) -> None:
    async with office("owner") as here:
        made = await here.create(**IN_DM, agent_id=W)
        assert made.status_code == 200, made.text
        changed = await here.client.patch(
            f"/api/routines/{made.json()['id']}", json={"agent_id": X}
        )
        [saved] = await here.saved()
    assert made.json()["agent"] == {"id": "ag_w", "name": "general"}
    assert changed.json()["agent"] == {"id": "ag_x", "name": "billing"}
    assert (saved.agent_id, saved.destination_id) == ("ag_x", "222222222222222222")


@pytest.mark.parametrize(
    ("as_", "can_pick", "agents"),
    [
        ("member", False, []),
        (
            "owner",
            True,
            [
                {"id": "ag_x", "name": "billing"},
                {"id": "ag_w", "name": "general"},
                {"id": "ag_d", "name": "private"},
            ],
        ),
    ],
)
async def test_only_an_admin_is_offered_agents(
    office: Any, as_: str, can_pick: bool, agents: list[dict[str, str]]
) -> None:
    async with office(as_) as here:
        res = await here.client.get("/api/routines/choices")
    assert (res.json()["can_pick_agent"], res.json()["agents"]) == (can_pick, agents)


async def test_saving_with_the_dm_agent_does_not_let_it_run_there(office: Any) -> None:
    """The DM agent's own list is still what decides when the routine fires."""

    async def dms_open(*_args: object, **_kwargs: object) -> bool:
        return True

    async def no_roles(_user_id: str, _wanted: frozenset[str]) -> frozenset[str]:
        return frozenset()

    async def owner_granted(
        sm: async_sessionmaker[AsyncSession], _resolver: object, *, tenant: Any, **who: str
    ) -> bool:
        admits = partial(sender_admits, sm, tenant_id=tenant.id, groups=no_roles)
        return await admits(agent_name=who["agent_name"], user_id=who["owner"])

    async with office() as here:
        async with here.factory.begin() as db:
            await dm_access.set_grant(
                db,
                tenant_id=here.tenant_id,
                agent_name="private",
                who="listed",
                user_ids=("someone-else",),
                group_ids=(),
                set_by=None,
                now=_NOW,
            )
        made = await here.create(**IN_DM)
        assert made.status_code == 200, made.text
        [row] = await here.saved()
        reads = AdmitReads(
            here.factory, discord_settings(), None, dm_open=dms_open, owner_granted=owner_granted
        )
        verdict = await admit_place(routine_subject(row), reads)
    assert row.agent_id == "ag_d"
    assert isinstance(verdict, Refused), verdict
    assert verdict.reason == "owner_not_allowed"
