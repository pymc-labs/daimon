"""`/api/routines/*`: a person's routines, and an admin's view of every one.

Every check lives in `daimon.core.routine_service`, the same one the chat tool and the
chat panels use; this module describes who is asking and shapes the answers. Members
manage their own routines, admins all of them.
"""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import replace
from datetime import datetime
from typing import Annotated, Literal

from anthropic import AsyncAnthropic
from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.web.access import is_admin
from daimon.adapters.web.audit import audit
from daimon.adapters.web.caller import WebCaller, requires
from daimon.adapters.web.channel_visibility import postable_channels
from daimon.adapters.web.directory import chattable
from daimon.adapters.web.runtime import WebRuntime
from daimon.core import credit_views, routine_service
from daimon.core.agent_names import same_configured_agent
from daimon.core.authz import Action, Place, Surface, authorize
from daimon.core.cron_words import schedule_words
from daimon.core.db import read_only_snapshot
from daimon.core.defaults.metadata import MA_METADATA_KEY_NAME
from daimon.core.ma_identity import derive_agent_uuid
from daimon.core.platform_names import UNNAMED_CHANNEL
from daimon.core.routine_sandbox import opted_in_by_many
from daimon.core.routine_service import (
    Happened,
    InvalidSchedule,
    NewRoutine,
    Placement,
    RoutineCaller,
    RoutineChange,
    RoutineEnv,
    RoutineNotFound,
    RoutineRefused,
    UnknownAgent,
)
from daimon.core.scope import ChannelConfigRow, ChannelScopeRef, TenantConfigRow, TenantScopeRef
from daimon.core.stores import platform_names as names_store
from daimon.core.stores import routines as routines_store
from daimon.core.stores import web_workspace_settings
from daimon.core.stores.access_policy import load_access_policy
from daimon.core.stores.answering import answering
from daimon.core.stores.direct_messages import get_dm_agent_name
from daimon.core.stores.domain import CatchUpPolicy, RoutineDestinationKind, RoutineRow
from daimon.core.stores.scoped_config_read import get_scope
from daimon.core.stores.tenants import get_tenant
from daimon.core.who_answers import NoAnswer
from daimon.core.who_answers import Place as AnswerPlace
from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

Viewer = Annotated[WebCaller, Depends(requires("routines.view"))]
Manager = Annotated[WebCaller, Depends(requires("routines.manage"))]

GONE = "This routine isn't here."
BAD_SCHEDULE = "That schedule or time zone isn't valid."
PICK_AGENT = "Pick an agent from the list."
DAIMON_PICKS = "Daimon now chooses the agent for a new routine. Reload the page and try again."
KEEPS_AGENT = "You can't change this routine's agent. Ask an admin."
PLACE_AGENT = (
    "Daimon picks the agent for a routine from where it posts, and that agent isn't "
    "available to you here. Ask an admin."
)
PICK_CHANNEL = "Pick a channel from the list."
UNAVAILABLE = "Routines are not available right now."

TITLE_MAX = 80

_ACTIONS: dict[Happened, str] = {
    "created": "Created routine",
    "changed": "Changed routine",
    "paused": "Paused routine",
    "resumed": "Resumed routine",
    "run_now": "Ran routine now",
    "deleted": "Deleted routine",
}


class Choice(BaseModel):
    id: str
    name: str


class Destination(BaseModel):
    id: str
    name: str
    #: How to write it: `channel` gets a `#`, `thread` does not.
    kind: Literal["channel", "thread"] = "channel"


class Routine(BaseModel):
    id: str
    #: The name it was given, or null.
    name: str | None
    #: `name`, or the first line of the prompt.
    title: str
    agent: Choice
    cron: str
    timezone: str
    schedule: str
    message: str
    enabled: bool
    catch_up: CatchUpPolicy
    destination: Destination | None
    dm: bool
    sandbox_tools: bool
    next_run: str | None
    last_run: str | None
    failed: bool
    last_output: str | None
    mine: bool
    owner: str | None
    became_shared_because_owner_changed: bool = False
    #: The workflow it runs as since an admin moved it; it changes there until moved back.
    workflow: Choice | None = None


class Choices(BaseModel):
    #: An admin's; a member's routine gets the agent of the place it posts to.
    can_pick_agent: bool
    #: Empty for a member.
    agents: list[Choice]
    destinations: list[Destination]
    can_create: bool
    can_dm: bool
    platform: str


class NewBody(BaseModel):
    #: An admin's pick. A member's routine gets the agent of the place it posts to.
    agent_id: str | None = None
    name: str | None = Field(default=None, max_length=TITLE_MAX)
    cron: str = Field(min_length=1, max_length=120)
    timezone: str = Field(min_length=1, max_length=64)
    message: str = Field(min_length=1, max_length=20_000)
    catch_up: CatchUpPolicy = "skip"
    enabled: bool = True
    destination: str | None = None
    dm: bool = False


class EditBody(BaseModel):
    agent_id: str | None = None
    name: str | None = Field(default=None, max_length=TITLE_MAX)
    cron: str | None = Field(default=None, min_length=1, max_length=120)
    timezone: str | None = Field(default=None, min_length=1, max_length=64)
    message: str | None = Field(default=None, min_length=1, max_length=20_000)
    catch_up: CatchUpPolicy | None = None
    destination: str | None = None
    dm: bool = False
    clear_destination: bool = False


def routine_title(name: str | None, message: str) -> str:
    """A routine's name, else the first line of its prompt cut to 60 characters."""
    if name:
        return name
    first = next((line.strip() for line in message.splitlines() if line.strip()), "")
    return first if len(first) <= 60 else f"{first[:59].rstrip()}…"


def _iso(moment: datetime | None) -> str | None:
    return moment.isoformat() if moment is not None else None


def _agent_name(agent: BetaManagedAgentsAgent) -> str:
    return str(agent.metadata.get(MA_METADATA_KEY_NAME) or agent.name)


def _kind(dm: bool, destination: str | None) -> RoutineDestinationKind | None:
    if dm:
        return "dm"
    return "channel" if destination else None


def _refusal(error: RoutineRefused) -> HTTPException:
    """The service's refusal in the status the app reads."""
    if isinstance(error, RoutineNotFound):
        return HTTPException(status_code=404, detail=GONE)
    if isinstance(error, InvalidSchedule):
        return HTTPException(status_code=422, detail=BAD_SCHEDULE)
    if isinstance(error, UnknownAgent):
        return HTTPException(status_code=422, detail=PICK_AGENT)
    return HTTPException(status_code=422, detail=str(error))


async def reachable_channels_of(
    runtime: WebRuntime, db: AsyncSession, caller: WebCaller, platform: str
) -> dict[str, str]:
    """The channels a routine of this person may deliver to, by id.

    Every channel the workspace knows that the rules let people write in and where
    the person could post through chat (`postable_channels`, the chat tool's check).
    A member never gets a channel kept to its own agents (the Channels module's check).
    """
    tenant_id = caller.person.tenant_id
    known = {
        row.channel_id: row.name
        for row in await names_store.list_channel_names(db, tenant_id=tenant_id, platform=platform)
    }
    principal = await caller.principal(db)
    policy = await load_access_policy(db, tenant_id=tenant_id)
    tenant = await get_tenant(db, tenant_id)
    postable = await postable_channels(
        runtime,
        tenant_id=tenant_id,
        platform=platform,
        workspace_id=tenant.external_id if tenant is not None else "",
        user_id=principal.external_id if principal.platform == platform else None,
        channel_ids=known.keys(),
    )
    confidential = (
        set[str]()
        if is_admin(caller.role)
        else {cid for cid, rule in policy.channel_rules.items() if rule.readers == "own"}
    )
    known = {
        cid: name for cid, name in known.items() if cid in postable and cid not in confidential
    }
    return {
        cid: name
        for cid, name in sorted(known.items(), key=lambda item: item[1].lower())
        if authorize(
            policy,
            subject=principal.subject,
            action=Action.POST,
            surface=Surface.ROUTINE,
            place=Place(channel_id=cid, category_unresolved=True),
        )
    }


async def place_agent(
    db: AsyncSession,
    runtime: WebRuntime,
    *,
    tenant_id: uuid.UUID,
    platform: str,
    kind: RoutineDestinationKind | None,
    destination_id: str | None,
    agents: Sequence[BetaManagedAgentsAgent],
) -> BetaManagedAgentsAgent | None:
    """The one of the workspace's `agents` that answers where a routine posts, or None.

    With no destination that is the web chat agent an admin chose, else the workspace's
    default. Asked with no person: it is the place's agent, and whether this person may
    use it is the caller's check.
    """
    channel: ChannelConfigRow | None = None
    dm_agent: str | None = None
    web_agent_id: str | None = None
    if kind == "dm":
        place = AnswerPlace("dm", platform)
        dm_agent = await get_dm_agent_name(db, tenant_id=tenant_id)
    elif destination_id is not None:
        place = AnswerPlace("room", platform, destination_id)
        scope = ChannelScopeRef(tenant_id=tenant_id, channel_id=destination_id)
        found = await get_scope(db, scope=scope)
        channel = found if isinstance(found, ChannelConfigRow) else None
    else:
        place = AnswerPlace("web", "web")
        chosen = await web_workspace_settings.get_settings(db, tenant_id=tenant_id)
        web_agent_id = chosen.default_agent or None
    workspace = await get_scope(db, scope=TenantScopeRef(tenant_id=tenant_id))
    default = runtime.turns.deps.deployment_default if runtime.turns else runtime.deployment_default
    answer = await answering(
        db,
        tenant_id=tenant_id,
        place=place,
        person=None,
        channel=channel,
        workspace=workspace if isinstance(workspace, TenantConfigRow) else None,
        deployment_agent=default.agent_name,
        dm_agent=dm_agent,
        web_agent=web_agent_id,
    )
    if isinstance(answer, NoAnswer):
        return None
    if web_agent_id is not None:
        # The web's own default is stored as an agent's id; every other one is a name.
        return next((a for a in agents if a.id == answer.agent_name), None)
    named = [a for a in agents if same_configured_agent(answer.agent_name, _agent_name(a))]
    return named[0] if len(named) == 1 else None


def routines_router(runtime: WebRuntime) -> APIRouter:
    router = APIRouter(prefix="/api/routines")

    def anthropic() -> AsyncAnthropic:
        client = runtime.anthropic or (runtime.turns.deps.anthropic if runtime.turns else None)
        if client is None:
            raise HTTPException(status_code=503, detail=UNAVAILABLE)
        return client

    async def usable_agents(db: AsyncSession, caller: WebCaller) -> list[BetaManagedAgentsAgent]:
        """The agents this person may chat with, which a member may also schedule."""
        tenant_id = caller.person.tenant_id
        listed = await runtime.agents.agents(anthropic(), tenant_id, records=runtime.sessionmaker)
        principal = await caller.principal(db)
        found = await chattable(
            db, listed, person=caller.person, role=caller.role, principal=principal
        )
        return sorted(found, key=lambda a: _agent_name(a).lower())

    async def reachable_channels(
        db: AsyncSession, caller: WebCaller, platform: str
    ) -> dict[str, str]:
        return await reachable_channels_of(runtime, db, caller, platform)

    async def service(
        caller: WebCaller, *, owns: bool = False
    ) -> tuple[RoutineEnv, RoutineCaller, str]:
        """The service's view of this request, with the workspace's chat platform.

        `owns` is for a request that makes or changes a routine. It runs as the person's
        chat account, so that must be linked, and whether they may use routines at all is
        decided before any agent is listed: one who may not hears only that, whatever
        agent they name and whether or not the agents can be listed just now.
        """
        tenant_id = caller.person.tenant_id
        async with runtime.sessionmaker() as db:
            tenant = await get_tenant(db, tenant_id)
            principal = await caller.principal(db)
        if tenant is None:
            raise HTTPException(status_code=404, detail=GONE)
        platform = tenant.platform
        acting = RoutineCaller(
            tenant_id=tenant_id,
            subject=principal.subject,
            platform=platform,
            is_admin=is_admin(caller.role),
            own_agent_ids=frozenset(),
        )
        if owns:
            require_linked(platform, principal.platform)
            try:
                routine_service.require_allowed(acting)
            except RoutineRefused as refused:
                raise _refusal(refused) from refused
        async with runtime.sessionmaker() as db:
            agents = await usable_agents(db, caller)

        async def resolve(kind: RoutineDestinationKind, destination_id: str) -> Placement:
            async with runtime.sessionmaker() as db:
                channels = await reachable_channels(db, caller, platform)
            if kind != "channel" or destination_id not in channels:
                raise RoutineRefused(PICK_CHANNEL)
            return Placement(channel_id=destination_id, category_unresolved=True)

        async def record(db: AsyncSession, happened: Happened, row: RoutineRow) -> None:
            await audit(
                db,
                tenant_id=tenant_id,
                actor_account_id=caller.person.account_id,
                action=_ACTIONS[happened],
                target="Routine",
                detail=row.agent_name,
                at=runtime.now(),
            )

        env = RoutineEnv(
            sessionmaker=runtime.sessionmaker,
            anthropic=anthropic(),
            resolve_destination=resolve,
            load_view=routine_service.isolation_view_loader(
                runtime.sessionmaker, anthropic(), tenant_id
            ),
            on_change=record,
            now=runtime.now,
        )
        acting = replace(
            acting,
            own_agent_ids=frozenset(
                derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=a.id) for a in agents
            ),
        )
        return env, acting, principal.platform

    def require_linked(chat_platform: str, linked_platform: str) -> None:
        """A routine runs as its owner's chat account, so only a linked one can own it."""
        if linked_platform != chat_platform:
            raise HTTPException(
                status_code=409,
                detail=f"Link your {chat_platform.title()} account to schedule routines.",
            )

    async def agent_named(db: AsyncSession, caller: WebCaller, agent_id: str | None) -> str:
        agent = next((a for a in await usable_agents(db, caller) if a.id == agent_id), None)
        if agent is None:
            raise HTTPException(status_code=422, detail=PICK_AGENT)
        return _agent_name(agent)

    async def placed(
        env: RoutineEnv,
        acting: RoutineCaller,
        caller: WebCaller,
        *,
        kind: RoutineDestinationKind | None,
        destination_id: str | None,
        asked: str | None,
    ) -> tuple[str, str, RoutineCaller]:
        """The agent a member's new routine gets from where it posts, its name and ID, and the
        member as the service sees them: allowed to save that one agent, whatever its name finds."""
        tenant_id = acting.tenant_id
        try:
            await routine_service.check_destination(
                env, acting, kind=kind, destination_id=destination_id
            )
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        listed = await runtime.agents.agents(anthropic(), tenant_id, records=runtime.sessionmaker)
        # One snapshot: the channel's and the workspace's settings are read as they stood
        # together, never one from before a change and one from after.
        async with read_only_snapshot(runtime.sessionmaker) as db:
            agent = await place_agent(
                db,
                runtime,
                tenant_id=tenant_id,
                platform=acting.platform,
                kind=kind,
                destination_id=destination_id,
                agents=listed,
            )
        if agent is None:
            raise HTTPException(status_code=422, detail=PLACE_AGENT)
        async with runtime.sessionmaker() as db:
            # Read again: a grant may have been taken away since `acting` was built.
            principal = await caller.principal(db)
            still = await chattable(
                db, [agent], person=caller.person, role=caller.role, principal=principal
            )
        only = frozenset({derive_agent_uuid(tenant_id=tenant_id, ma_agent_id=agent.id)})
        if not still or not only <= acting.own_agent_ids:
            raise HTTPException(status_code=422, detail=PLACE_AGENT)
        if asked not in (None, agent.id):
            raise HTTPException(status_code=422, detail=DAIMON_PICKS)
        return _agent_name(agent), agent.id, replace(acting, own_agent_ids=only)

    async def shown(
        caller: WebCaller, rows: list[RoutineRow], acting: RoutineCaller
    ) -> list[Routine]:
        tenant_id = caller.person.tenant_id
        async with runtime.sessionmaker() as db:
            tenant = await get_tenant(db, tenant_id)
            platform = tenant.platform if tenant is not None else ""
            channels = await names_store.get_channel_names(
                db,
                tenant_id=tenant_id,
                platform=platform,
                channel_ids=[
                    c
                    for r in rows
                    if (
                        c := routine_service.destination_channel_of(
                            platform, r.destination_kind, r.destination_id
                        )
                    )
                    is not None
                ],
            )
            owners = (
                await credit_views.label_people(
                    db,
                    tenant_id=tenant_id,
                    user_ids=[
                        r.created_by_user_id
                        for r in rows
                        if r.created_by_user_id is not None
                        and r.created_by_user_id != acting.user_id
                    ],
                )
                if acting.is_admin
                else {}
            )
            agents = {a.id: _agent_name(a) for a in await usable_agents(db, caller)}
            sandbox = {
                rid: by is not None
                for rid, by in (await opted_in_by_many(db, rows, platform)).items()
            }
            moved = await routines_store.migrated_workflows(db, [r.id for r in rows])
        out: list[Routine] = []
        for row in rows:
            channel = routine_service.destination_channel_of(
                platform, row.destination_kind, row.destination_id
            )
            destination = None
            if row.destination_kind in ("channel", "thread") and row.destination_id is not None:
                name = (
                    channels.get(channel or "", UNNAMED_CHANNEL)
                    if row.destination_kind == "channel"
                    else "Thread"
                )
                destination = Destination(
                    id=row.destination_id,
                    name=name,
                    kind="channel" if row.destination_kind == "channel" else "thread",
                )
            mine = row.created_by_user_id is not None and row.created_by_user_id == acting.user_id
            label = owners.get(row.created_by_user_id or "")
            out.append(
                Routine(
                    id=str(row.id),
                    name=row.name,
                    title=routine_title(row.name, row.trigger_message),
                    agent=Choice(id=row.agent_id, name=agents.get(row.agent_id, row.agent_name)),
                    cron=row.cron_expr,
                    timezone=row.timezone,
                    schedule=schedule_words(row.cron_expr, row.timezone),
                    message=row.trigger_message,
                    enabled=row.enabled,
                    catch_up=row.catch_up_policy,
                    destination=destination,
                    dm=row.destination_kind == "dm",
                    sandbox_tools=sandbox[row.id],
                    next_run=_iso(row.next_fire_at),
                    last_run=_iso(row.last_fired_at),
                    failed=row.last_error is not None,
                    last_output=row.last_error or row.last_result_tail,
                    mine=mine,
                    owner=None if mine else (label.name if label else None),
                    became_shared_because_owner_changed=row.became_shared_because_owner_changed,
                    workflow=Choice(id=str(moved[row.id][0]), name=moved[row.id][1])
                    if row.id in moved
                    else None,
                )
            )
        return out

    async def one(caller: WebCaller, routine_id: uuid.UUID) -> Routine:
        env, acting, _ = await service(caller)
        try:
            row = await routine_service.get_routine(env, acting, routine_id)
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        return (await shown(caller, [row], acting))[0]

    @router.get("")
    async def listing(caller: Viewer) -> list[Routine]:  # pyright: ignore[reportUnusedFunction]
        env, acting, _ = await service(caller)
        try:
            rows = await routine_service.list_routines(env, acting)
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        rows.sort(key=lambda r: (not r.enabled, r.next_fire_at is None, r.next_fire_at, r.id))
        return await shown(caller, rows, acting)

    @router.get("/choices")
    async def choices(caller: Viewer) -> Choices:  # pyright: ignore[reportUnusedFunction]
        _, acting, linked = await service(caller)
        async with runtime.sessionmaker() as db:
            agents = await usable_agents(db, caller) if acting.is_admin else []
            channels = await reachable_channels(db, caller, acting.platform)
        return Choices(
            can_pick_agent=acting.is_admin,
            agents=[Choice(id=a.id, name=_agent_name(a)) for a in agents],
            destinations=[Destination(id=i, name=n) for i, n in channels.items()],
            can_create=linked == acting.platform,
            can_dm=linked == acting.platform and acting.platform in routine_service.DM_PLATFORMS,
            platform=acting.platform,
        )

    @router.post("")
    async def create(body: NewBody, caller: Manager) -> Routine:  # pyright: ignore[reportUnusedFunction]
        env, acting, _ = await service(caller, owns=True)
        kind = _kind(body.dm, body.destination)
        destination_id = None if body.dm else body.destination
        agent_id = body.agent_id
        if acting.is_admin:
            async with runtime.sessionmaker() as db:
                name = await agent_named(db, caller, agent_id)
        else:
            name, agent_id, acting = await placed(
                env, acting, caller, kind=kind, destination_id=destination_id, asked=body.agent_id
            )
        try:
            row = await routine_service.create_routine(
                env,
                acting,
                NewRoutine(
                    agent_name=name,
                    agent_id=agent_id,
                    name=body.name,
                    cron_expr=body.cron,
                    timezone=body.timezone,
                    trigger_message=body.message,
                    enabled=body.enabled,
                    catch_up_policy=body.catch_up,
                    destination_kind=kind,
                    destination_id=destination_id,
                ),
            )
        except UnknownAgent as gone:
            detail = PICK_AGENT if acting.is_admin else PLACE_AGENT
            raise HTTPException(status_code=422, detail=detail) from gone
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        return (await shown(caller, [row], acting))[0]

    @router.patch("/{routine_id}")
    async def edit(routine_id: uuid.UUID, body: EditBody, caller: Manager) -> Routine:  # pyright: ignore[reportUnusedFunction]
        # A changed routine runs as whoever changed it, so that must be a linked account.
        env, acting, _ = await service(caller, owns=True)
        name = None
        if body.agent_id is not None and acting.is_admin:
            async with runtime.sessionmaker() as db:
                name = await agent_named(db, caller, body.agent_id)
        try:
            if body.agent_id is not None and not acting.is_admin:
                # A member's edit keeps the agent; read first, so a hidden routine stays missing.
                current = await routine_service.get_routine(env, acting, routine_id)
                if body.agent_id != current.agent_id:
                    raise HTTPException(status_code=422, detail=KEEPS_AGENT)
            row = await routine_service.update_routine(
                env,
                acting,
                routine_id,
                RoutineChange(
                    agent_name=name,
                    agent_id=None if name is None else body.agent_id,
                    name=body.name,
                    cron_expr=body.cron,
                    timezone=body.timezone,
                    trigger_message=body.message,
                    catch_up_policy=body.catch_up,
                    destination_kind=_kind(body.dm, body.destination),
                    destination_id=None if body.dm else body.destination,
                    clear_destination=body.clear_destination,
                ),
            )
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        return (await shown(caller, [row], acting))[0]

    async def toggled(routine_id: uuid.UUID, caller: WebCaller, *, enabled: bool) -> Routine:
        env, acting, _ = await service(caller)
        try:
            row = await routine_service.set_enabled(env, acting, routine_id, enabled=enabled)
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        return (await shown(caller, [row], acting))[0]

    @router.post("/{routine_id}/pause")
    async def pause(routine_id: uuid.UUID, caller: Manager) -> Routine:  # pyright: ignore[reportUnusedFunction]
        return await toggled(routine_id, caller, enabled=False)

    @router.post("/{routine_id}/resume")
    async def resume(routine_id: uuid.UUID, caller: Manager) -> Routine:  # pyright: ignore[reportUnusedFunction]
        return await toggled(routine_id, caller, enabled=True)

    @router.post("/{routine_id}/run")
    async def run(routine_id: uuid.UUID, caller: Manager) -> Routine:  # pyright: ignore[reportUnusedFunction]
        env, acting, _ = await service(caller)
        try:
            row = await routine_service.run_now(env, acting, routine_id)
        except RoutineRefused as refused:
            raise _refusal(refused) from refused
        return (await shown(caller, [row], acting))[0]

    @router.delete("/{routine_id}", status_code=204)
    async def remove(routine_id: uuid.UUID, caller: Manager) -> None:  # pyright: ignore[reportUnusedFunction]
        env, acting, _ = await service(caller)
        try:
            await routine_service.delete_routine(env, acting, routine_id)
        except RoutineRefused as refused:
            raise _refusal(refused) from refused

    @router.get("/{routine_id}")
    async def detail(routine_id: uuid.UUID, caller: Viewer) -> Routine:  # pyright: ignore[reportUnusedFunction]
        return await one(caller, routine_id)

    return router
