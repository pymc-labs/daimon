"""The web app's people, groups and agent access, from chat."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Annotated, Literal

from anthropic.types.beta import BetaManagedAgentsAgent
from daimon.adapters.mcp.auth.resolver import AuthIdentity
from daimon.adapters.mcp.runtime import McpRuntime
from daimon.adapters.mcp.tools._card import require_card
from daimon.adapters.mcp.tools._ctx import _auth  # pyright: ignore[reportPrivateUsage]
from daimon.adapters.mcp.tools._pagination import paged
from daimon.adapters.mcp.tools._web_admin import (
    PrivateDetails,
    now,
    private_details,
    refused,
    web_admin_of,
)
from daimon.adapters.mcp.tools._web_url import WebUrl, admin_links
from daimon.core import dm_settings, web_admin
from daimon.core.allowances import EVERYONE
from daimon.core.cursor import decode_cursor, encode_cursor
from daimon.core.defaults.ma_index import list_agents_by_tenant
from daimon.core.dm_access import dm_agents_of
from daimon.core.dm_settings import MAX_SUBJECTS, NO_DMS, DmActor, PlatformId
from daimon.core.errors import UserFacingError
from daimon.core.stores import dm_access as dm_store
from daimon.core.stores import web_identities as identities_store
from daimon.core.stores import web_invites
from daimon.core.stores import web_people as people_store
from daimon.core.stores.domain import (
    DmGrantMode,
    WebAgentWho,
    WebIdentityRow,
    WebPersonRow,
    WebPersonStatus,
)
from daimon.core.web_admin import AgentAccess, WebAdminError
from daimon.core.web_roles_rules import Role, role_of, roles_of
from fastmcp import Context, FastMCP
from fastmcp.exceptions import ToolError
from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncSession

_LIMIT = 200
PersonRole = Literal["admin", "member"]


@dataclass(frozen=True)
class WebPerson:
    person_id: str
    name: str
    email: str | None
    role: Role
    status: WebPersonStatus
    groups: list[str]
    last_seen: datetime
    web_url: WebUrl = None
    """Set on the result of a change, not in a list."""


@dataclass(frozen=True)
class WebPeople:
    people: list[WebPerson]
    private_details: PrivateDetails
    next_page: str | None = None
    """Pass as `after` for the next people; null on the last page."""
    web_url: WebUrl = None


@dataclass(frozen=True)
class WebPersonDetail:
    person: WebPerson
    identities: list[str]
    """Where they sign in, as `provider:label`; empty unless `private_details` is `shown`."""
    private_details: PrivateDetails
    invite_id: str | None
    allow_files: bool | None
    """A visitor's invite and whether it lets them attach files; null for everyone else."""
    web_url: WebUrl = None


@dataclass(frozen=True)
class WebGroup:
    group: str
    members: int


@dataclass(frozen=True)
class WebGroups:
    groups: list[WebGroup]


@dataclass(frozen=True)
class AgentWebAccess:
    agent_id: str
    name: str
    web: bool
    who: WebAgentWho
    groups: list[str]
    fixed_to: str | None
    """The channel an agent is kept to, which keeps it off the web."""
    dm: AgentDmAccess | None = None
    """Who may DM the agent; null when the workspace or the agent takes no DMs."""


@dataclass(frozen=True)
class AgentDmAccess:
    who: DmGrantMode
    user_ids: list[str]
    group_ids: list[str]


@dataclass(frozen=True)
class AgentWebAccessList:
    agents: list[AgentWebAccess]
    total: int
    next_page: str | None


def _person(
    person: WebPersonRow, role: Role, groups: list[str], details: PrivateDetails
) -> WebPerson:
    return WebPerson(
        person_id=str(person.id),
        name=person.display_name,
        email=(person.email or "") if details == "shown" else None,
        role=role,
        status=person.status,
        groups=groups,
        last_seen=person.last_seen_at,
    )


def _groups(identities: Sequence[WebIdentityRow]) -> list[str]:
    return sorted({g for i in identities for g in i.groups})


def _uuid(value: str) -> uuid.UUID:
    try:
        return uuid.UUID(value)
    except ValueError as err:
        raise ToolError("person_id is not valid.") from err


def _access(row: AgentAccess, dm: dict[str, AgentDmAccess]) -> AgentWebAccess:
    return AgentWebAccess(
        agent_id=row.agent_id,
        name=row.name,
        web=row.web,
        who=row.who,
        groups=row.groups,
        fixed_to=row.fixed_to,
        dm=dm.get(row.agent_id),
    )


async def _dm_access(
    db: AsyncSession, tenant_id: uuid.UUID, agents: Sequence[BetaManagedAgentsAgent]
) -> dict[str, AgentDmAccess]:
    """Each DM agent's grant by agent id; empty when the workspace has no DMs."""
    if await dm_settings.dm_platform(db, tenant_id) is None:
        return {}
    grants = await dm_store.list_grants(db, tenant_id=tenant_id)
    found: dict[str, AgentDmAccess] = {}
    for agent in dm_agents_of(agents):
        grant = grants.get(agent.name)
        found[agent.ma_agent_id] = (
            AgentDmAccess("members", [], [])
            if grant is None
            else AgentDmAccess(grant.who, list(grant.user_ids), list(grant.group_ids))
        )
    return found


async def _people_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    query: str | None,
    limit: int,
    origin_context_id: str | None = None,
    after: str | None = None,
) -> WebPeople:
    actor = await web_admin_of(runtime, auth)
    details = await private_details(runtime, auth, origin_context_id)
    size = max(1, min(limit, _LIMIT))
    try:
        cursor = decode_cursor(after) if after else None
    except ValueError as err:
        raise ToolError("after must be the next_page of an earlier list.") from err
    async with runtime.session_factory() as db:
        rows = await people_store.list_people(
            db,
            tenant_id=actor.tenant_id,
            limit=size + 1,
            after=cursor,
            search=query.strip() if query else None,
        )
        next_page = (
            encode_cursor((rows[size - 1].created_at, rows[size - 1].id))
            if len(rows) > size
            else None
        )
        rows = rows[:size]
        identities = await identities_store.list_for_people(db, person_ids=[p.id for p in rows])
        roles = await roles_of(db, rows, for_management=True)
    links = await admin_links(runtime, auth, actor)
    return WebPeople(
        [_person(p, roles[p.id], _groups(identities[p.id]), details) for p in rows],
        details,
        next_page,
        links.person_list() if links else None,
    )


async def _person_impl(
    runtime: McpRuntime, auth: AuthIdentity, person_id: str, origin_context_id: str | None = None
) -> WebPersonDetail:
    actor = await web_admin_of(runtime, auth)
    details = await private_details(runtime, auth, origin_context_id)
    async with runtime.session_factory() as db:
        try:
            person = await web_admin.person_in(db, actor.tenant_id, _uuid(person_id))
        except WebAdminError as err:
            raise refused(err) from err
        identities = await identities_store.list_for_person(db, person_id=person.id)
        role = await role_of(db, person, for_management=True)
        invite = (
            await web_invites.get_invite(db, tenant_id=person.tenant_id, invite_id=person.invite_id)
            if role == "visitor" and person.invite_id is not None
            else None
        )
    open_invite = invite if invite is not None and invite.revoked_at is None else None
    links = await admin_links(runtime, auth, actor)
    return WebPersonDetail(
        person=_person(person, role, _groups(identities), details),
        identities=[f"{i.provider}:{i.label}" for i in identities] if details == "shown" else [],
        private_details=details,
        invite_id=None if open_invite is None else str(open_invite.id),
        allow_files=None if open_invite is None else open_invite.allow_files,
        web_url=links.person(str(person.id)) if links else None,
    )


async def _groups_impl(runtime: McpRuntime, auth: AuthIdentity) -> WebGroups:
    actor = await web_admin_of(runtime, auth)
    async with runtime.session_factory() as db:
        counts = await identities_store.count_people_by_group(db, tenant_id=actor.tenant_id)
        members = await people_store.count_members(db, tenant_id=actor.tenant_id)
    return WebGroups(
        [
            WebGroup(EVERYONE, members),
            *(WebGroup(name, n) for name, n in sorted(counts.items()) if name != EVERYONE),
        ]
    )


async def _update_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    person_id: str,
    role: PersonRole | None,
    status: WebPersonStatus | None,
    origin_context_id: str | None = None,
) -> WebPerson:
    actor = await web_admin_of(runtime, auth)
    await require_card(
        runtime, auth, tool_name="update_web_person", origin_context_id=origin_context_id
    )
    details = await private_details(runtime, auth, origin_context_id)
    try:
        async with runtime.session_factory.begin() as db:
            changed = await web_admin.change_person(
                db, actor, now(), _uuid(person_id), role=role, status=status
            )
        async with runtime.session_factory() as db:
            identities = await identities_store.list_for_person(db, person_id=changed.id)
            shown = await role_of(db, changed, for_management=True)
    except WebAdminError as err:
        raise refused(err) from err
    links = await admin_links(runtime, auth, actor)
    return replace(
        _person(changed, shown, _groups(identities), details),
        web_url=links.person(str(changed.id)) if links else None,
    )


async def _access_list_impl(
    runtime: McpRuntime, auth: AuthIdentity, after: str | None = None
) -> AgentWebAccessList:
    actor = await web_admin_of(runtime, auth)
    agents = await list_agents_by_tenant(
        runtime.client, tenant_id=actor.tenant_id, records=runtime.session_factory
    )
    async with runtime.session_factory() as db:
        rows = await web_admin.agent_access_rows(db, actor.tenant_id, agents)
        dm = await _dm_access(db, actor.tenant_id, agents)
    shown, total, next_page = paged(rows, after)
    return AgentWebAccessList([_access(r, dm) for r in shown], total, next_page)


async def _access_set_impl(
    runtime: McpRuntime,
    auth: AuthIdentity,
    agent_id: str,
    web: bool | None,
    who: WebAgentWho | None,
    groups: list[str] | None,
    origin_context_id: str | None = None,
    dm: AgentDmAccess | None = None,
) -> AgentWebAccess:
    actor = await web_admin_of(runtime, auth)
    await require_card(
        runtime, auth, tool_name="set_agent_web_access", origin_context_id=origin_context_id
    )
    agents = [
        a
        for a in await list_agents_by_tenant(
            runtime.client, tenant_id=actor.tenant_id, records=runtime.session_factory
        )
        if a.id == agent_id
    ]
    if not agents:
        raise ToolError("This agent isn't on this team.")
    probe = (
        await dm_settings.slack_groups_probe(
            runtime.session_factory, actor.tenant_id, fernet=runtime.fernet
        )
        if dm is not None
        else None
    )
    try:
        async with runtime.session_factory.begin() as db:
            [current] = await web_admin.agent_access_rows(db, actor.tenant_id, agents)
            if dm is None or (web, who, groups) != (None, None, None):
                current = await web_admin.set_agent_access(
                    db, actor, now(), current, web=web, who=who, groups=groups
                )
            if dm is not None:
                await _set_dm(db, actor, agents[0], dm, probe)
            dm_now = await _dm_access(db, actor.tenant_id, agents)
    except WebAdminError as err:
        raise refused(err) from err
    except UserFacingError as err:
        raise ToolError(str(err)) from err
    return _access(current, dm_now)


async def _set_dm(
    db: AsyncSession,
    admin: web_admin.WebAdmin,
    agent: BetaManagedAgentsAgent,
    dm: AgentDmAccess,
    probe: dm_settings.GroupsProbe | None,
) -> None:
    """Who may DM `agent`, as the web's agent access page sets it."""
    if await dm_settings.dm_platform(db, admin.tenant_id) is None:
        raise ToolError(NO_DMS)
    dm_agents = dm_agents_of([agent])
    if not dm_agents:
        raise ToolError("This agent doesn't take direct messages.")
    await dm_settings.set_grant(
        db,
        DmActor(admin.tenant_id, admin.account_id, now()),
        dm_agents[0],
        agent.name,
        who=dm.who,
        user_ids=dm.user_ids,
        group_ids=dm.group_ids,
        probe=probe,
    )


def register_web_people_tools(mcp: FastMCP, runtime: McpRuntime) -> None:
    @mcp.tool(name="list_web_people", tags={"admin"})
    async def list_people(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        query: str | None = None,
        limit: int = 50,
        origin_context_id: str | None = None,
        after: str | None = None,
    ) -> WebPeople:
        """List the workspace's people, oldest first, with role, status and groups. ``query``
        keeps those whose name or email contains it. Emails show only in a direct message with
        the admin; elsewhere ``private_details`` is ``direct_message`` and they are null. Pass
        this active turn's origin_context_id. ``next_page`` goes back as ``after``."""
        return await _people_impl(runtime, await _auth(ctx), query, limit, origin_context_id, after)

    @mcp.tool(name="get_web_person", tags={"admin"})
    async def get_person(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, person_id: str, origin_context_id: str | None = None
    ) -> WebPersonDetail:
        """Show one person: role, status, groups, sign-ins and, for a visitor, their
        invite. Email and sign-ins show only in a direct message with the admin; elsewhere
        ``private_details`` is ``direct_message``. Pass this active turn's origin_context_id.
        Admin-only."""
        return await _person_impl(runtime, await _auth(ctx), person_id, origin_context_id)

    @mcp.tool(name="list_web_groups", tags={"admin"})
    async def list_groups(ctx: Context) -> WebGroups:  # pyright: ignore[reportUnusedFunction]
        """List everyone and each group people sign in with, with head counts. Admin-only."""
        return await _groups_impl(runtime, await _auth(ctx))

    @mcp.tool(name="update_web_person", tags={"admin"})
    async def update_person(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        person_id: str,
        role: PersonRole | None = None,
        status: WebPersonStatus | None = None,
        *,
        origin_context_id: str,
    ) -> WebPerson:
        """Set a web person's role (web app admin or member, not Daimon admin) or suspend or
        restore them."""
        return await _update_impl(
            runtime, await _auth(ctx), person_id, role, status, origin_context_id
        )

    @mcp.tool(name="list_agent_web_access", tags={"admin"})
    async def list_access(  # pyright: ignore[reportUnusedFunction]
        ctx: Context, after: str | None = None
    ) -> AgentWebAccessList:
        """List each agent's web chat access: on or off, who may use it and the channel it is
        kept to, if any. Admin-only.
        ``next_page`` goes back as ``after``."""
        return await _access_list_impl(runtime, await _auth(ctx), after)

    @mcp.tool(name="set_agent_web_access", tags={"admin"})
    async def set_access(  # pyright: ignore[reportUnusedFunction]
        ctx: Context,
        agent_id: str,
        web: bool | None = None,
        who: WebAgentWho | None = None,
        groups: list[str] | None = None,
        *,
        origin_context_id: str,
        dm_who: DmGrantMode | None = None,
        dm_user_ids: Annotated[list[PlatformId], Field(max_length=MAX_SUBJECTS)] | None = None,
        dm_group_ids: Annotated[list[PlatformId], Field(max_length=MAX_SUBJECTS)] | None = None,
    ) -> AgentWebAccess:
        """Turn an agent's web chat on or off and set who may use it: everyone or up to 100
        groups or invitees. ``dm_who`` sets who may DM it: ``members`` (everyone), ``listed``
        or ``excluded``, with platform user and group ids."""
        dm = (
            None if dm_who is None else AgentDmAccess(dm_who, dm_user_ids or [], dm_group_ids or [])
        )
        return await _access_set_impl(
            runtime, await _auth(ctx), agent_id, web, who, groups, origin_context_id, dm
        )


__all__ = ["register_web_people_tools"]
